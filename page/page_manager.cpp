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
#include <fstream>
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
// The trailing '1' is a historical label; the authoritative format version
// is PageManager::kFuzzyCheckpointVersion (see docs/page_format.md).
constexpr std::array<char, 8> kFuzzyCheckpointMagic = {'T', 'L', 'S', 'M',
                                                       'C', 'K', 'P', '1'};
constexpr uint32_t kColumnarStubSlotTag = 0x80000000U;
constexpr uint32_t kDiskBackedSlotTag = 0x40000000U;
constexpr uint32_t kBlocksFileRecordMagic = 0x544C424BU;    // 'TLBK'
constexpr uint32_t kUncommittedOverlayMagic = 0x5455504FU;  // 'TUPO'
constexpr uint32_t kUncommittedOverlayVersion = 1;
constexpr size_t kMinBlockRecordBytes = 56;
constexpr size_t kStreamingChunkBytes = 1U << 20;       // 1 MiB
constexpr size_t kEvictionBatchTargetBytes = 4U << 20;  // 4 MiB
constexpr size_t kCheckpointPageBatchSize = 256;
constexpr size_t kInlineCheckpointThresholdBytes = 1U << 20;  // 1 MiB
constexpr uint8_t kLsmTreeStorageInline = 0;
constexpr uint8_t kLsmTreeStorageDisk = 1;
constexpr uint8_t kLsmTreeStorageDiskGen = 2;
constexpr size_t kMaxRetainedLsmGenerations = 8;
constexpr auto kTableTailWaitTimeout = std::chrono::milliseconds(5000);
constexpr auto kTableTailWaitSlice = std::chrono::milliseconds(5);

template <typename ShouldKeepFn>
void CleanupStaleCompanionFilesIf(const std::filesystem::path& db_path,
                                  std::string_view extension,
                                  ShouldKeepFn&& should_keep) {
  const std::filesystem::path parent = db_path.parent_path().empty()
                                           ? std::filesystem::path(".")
                                           : db_path.parent_path();
  std::string base = db_path.filename().string();
  base.append(extension);
  const std::string prefix = base + ".";
  std::error_code ec;
  const std::filesystem::directory_iterator end;
  for (std::filesystem::directory_iterator it(parent, ec); !ec && it != end;
       it.increment(ec)) {
    const std::string name = it->path().filename().string();
    uint64_t generation = 0;
    if (name != base) {
      if (!name.starts_with(prefix)) {
        continue;
      }
      const std::string_view suffix =
          std::string_view(name).substr(prefix.size());
      if (suffix.empty()) {
        continue;
      }
      const auto [parsed, error] = std::from_chars(
          suffix.data(), suffix.data() + suffix.size(), generation);
      if (error != std::errc{} || parsed != suffix.data() + suffix.size()) {
        continue;
      }
      // Generation zero uses the unsuffixed path. Companion paths for nonzero
      // generations are emitted with std::to_string, so padded aliases such
      // as `.042` are stale even when they parse to the kept generation.
      if (generation == 0 || suffix != std::to_string(generation)) {
        std::error_code remove_error;
        std::filesystem::remove(it->path(), remove_error);
        continue;
      }
    }
    if (!should_keep(generation)) {
      std::error_code remove_error;
      std::filesystem::remove(it->path(), remove_error);
    }
  }
}

void CleanupStaleCompanionFiles(const std::filesystem::path& db_path,
                                std::string_view extension,
                                uint64_t keep_generation) {
  CleanupStaleCompanionFilesIf(
      db_path, extension, [keep_generation](uint64_t generation) {
        return keep_generation != std::numeric_limits<uint64_t>::max() &&
               generation == keep_generation;
      });
}

void CleanupStaleCompanionFiles(
    const std::filesystem::path& db_path, std::string_view extension,
    const std::unordered_set<uint64_t>& keep_generations) {
  CleanupStaleCompanionFilesIf(db_path, extension,
                               [&keep_generations](uint64_t generation) {
                                 return keep_generations.contains(generation);
                               });
}

void AppendU32(std::string* dst, uint32_t v) {
  std::array<char, sizeof(uint32_t)> buf{};
  std::memcpy(buf.data(), &v, sizeof(uint32_t));
  dst->append(buf.data(), sizeof(uint32_t));
}
void AppendU64(std::string* dst, uint64_t v) {
  std::array<char, sizeof(uint64_t)> buf{};
  std::memcpy(buf.data(), &v, sizeof(uint64_t));
  dst->append(buf.data(), sizeof(uint64_t));
}
bool ConsumeU32(const char* data, size_t size, size_t* off, uint32_t* out) {
  if (*off + sizeof(uint32_t) > size) {
    return false;
  }
  std::memcpy(out, data + *off, sizeof(uint32_t));
  *off += sizeof(uint32_t);
  return true;
}
bool ConsumeU64(const char* data, size_t size, size_t* off, uint64_t* out) {
  if (*off + sizeof(uint64_t) > size) {
    return false;
  }
  std::memcpy(out, data + *off, sizeof(uint64_t));
  *off += sizeof(uint64_t);
  return true;
}

void EncodeUncommittedOverlay(const RowPage& rp, std::string* dst) {
  dst->clear();
  AppendU32(dst, kUncommittedOverlayMagic);
  AppendU32(dst, kUncommittedOverlayVersion);
  AppendU64(dst, static_cast<uint64_t>(rp.prev_page_id_));
  AppendU64(dst, static_cast<uint64_t>(rp.next_page_id_));
  AppendU32(dst, static_cast<uint32_t>(rp.row_count_));
  AppendU32(dst, rp.columnar_row_count_);
  AppendU64(dst, static_cast<uint64_t>(rp.hole_sizes_.size()));
  for (size_t hs : rp.hole_sizes_) {
    AppendU64(dst, static_cast<uint64_t>(hs));
  }
  const PackedSlots& live = rp.LivePacked();
  AppendU64(dst, static_cast<uint64_t>(live.ends.size()));
  if (!live.ends.empty()) {
    // Copy the integer array through an explicit byte buffer instead of
    // reinterpreting its storage as char*: same native-endian bytes, but no
    // reliance on pointer aliasing or on the vector's alignment.
    std::string ends_bytes(live.ends.size() * sizeof(uint32_t), '\0');
    std::memcpy(ends_bytes.data(), live.ends.data(), ends_bytes.size());
    dst->append(ends_bytes);
  }
  AppendU64(dst, static_cast<uint64_t>(live.blob.size()));
  if (!live.blob.empty()) {
    dst->append(live.blob);
  }
  const uint32_t crc = Crc32C(dst->data(), dst->size());
  AppendU32(dst, crc);
}

Status DecodeUncommittedOverlay(std::string_view raw, RowPage* rp) {
  if (raw.size() < sizeof(uint32_t) * 5) {
    return Status::kCorrupt;
  }
  uint32_t stored_crc = 0;
  std::memcpy(&stored_crc, raw.data() + raw.size() - sizeof(uint32_t),
              sizeof(uint32_t));
  const uint32_t calc_crc = Crc32C(raw.data(), raw.size() - sizeof(uint32_t));
  if (stored_crc != calc_crc) {
    return Status::kCorrupt;
  }
  const char* p = raw.data();
  const size_t body_len = raw.size() - sizeof(uint32_t);
  size_t off = 0;
  uint32_t magic = 0;
  uint32_t version = 0;
  uint64_t prev_pid = 0;
  uint64_t next_pid = 0;
  uint32_t row_count = 0;
  uint32_t columnar_rows = 0;
  uint64_t hole_count = 0;
  if (!ConsumeU32(p, body_len, &off, &magic) ||
      !ConsumeU32(p, body_len, &off, &version) ||
      magic != kUncommittedOverlayMagic ||
      version != kUncommittedOverlayVersion ||
      !ConsumeU64(p, body_len, &off, &prev_pid) ||
      !ConsumeU64(p, body_len, &off, &next_pid) ||
      !ConsumeU32(p, body_len, &off, &row_count) ||
      !ConsumeU32(p, body_len, &off, &columnar_rows) ||
      !ConsumeU64(p, body_len, &off, &hole_count)) {
    return Status::kCorrupt;
  }
  // A hydrated columnar stub keeps every former columnar row as a live slot
  // (up to kMaxColumnarRows), so the overlay shares the committed-record
  // bound rather than the 4096-slot insert cap.
  if (hole_count > RowPage::kMaxColumnarRows ||
      hole_count > (body_len - off) / sizeof(uint64_t) ||
      row_count > RowPage::kMaxColumnarRows ||
      columnar_rows > RowPage::kMaxColumnarRows) {
    return Status::kCorrupt;
  }
  std::vector<size_t> hole_sizes;
  hole_sizes.reserve(static_cast<size_t>(hole_count));
  for (uint64_t i = 0; i < hole_count; ++i) {
    uint64_t hs = 0;
    if (!ConsumeU64(p, body_len, &off, &hs)) {
      return Status::kCorrupt;
    }
    hole_sizes.push_back(static_cast<size_t>(hs));
  }
  uint64_t ends_count = 0;
  if (!ConsumeU64(p, body_len, &off, &ends_count) ||
      ends_count > RowPage::kMaxColumnarRows ||
      ends_count > (body_len - off) / sizeof(uint32_t)) {
    return Status::kCorrupt;
  }
  const size_t ends_bytes = static_cast<size_t>(ends_count) * sizeof(uint32_t);
  std::vector<uint32_t> ends(static_cast<size_t>(ends_count));
  if (ends_bytes > 0) {
    std::memcpy(ends.data(), p + off, ends_bytes);
    off += ends_bytes;
  }
  uint64_t blob_len = 0;
  if (!ConsumeU64(p, body_len, &off, &blob_len) || blob_len != body_len - off) {
    return Status::kCorrupt;
  }
  // Same contract DecodePackedSlots enforces on the committed image: ends
  // must be non-decreasing and inside the blob, or PackedSlots::Set/View
  // would compute wrapped offsets on a corrupt overlay.
  {
    uint32_t prev_end = 0;
    for (uint32_t e : ends) {
      if (e < prev_end || e > blob_len) {
        return Status::kCorrupt;
      }
      prev_end = e;
    }
  }
  rp->live_clean_ref_.reset();
  rp->live_packed_.ends = std::move(ends);
  rp->live_packed_.blob.assign(p + off, static_cast<size_t>(blob_len));
  rp->prev_page_id_ = static_cast<page_id_t>(prev_pid);
  rp->next_page_id_ = static_cast<page_id_t>(next_pid);
  rp->row_count_ = static_cast<slot_t>(row_count);
  rp->columnar_row_count_ = columnar_rows;
  rp->hole_sizes_ = std::move(hole_sizes);
  ++rp->live_seq_;
  return Status::kSuccess;
}

Status PwriteAllFd(int fd, const void* data, size_t len, uint64_t offset) {
  const char* ptr = static_cast<const char*>(data);
  size_t done = 0;
  while (done < len) {
    const ssize_t n = platform::Pwrite(fd, ptr + done, len - done,
                                       static_cast<int64_t>(offset + done));
    if (n <= 0) {
      if (n < 0 && errno == EINTR) {
        continue;
      }
      // errno is not guaranteed to be updated when pwrite returns 0
      // (disk full / file-size limit / invalid fd); never print "Success"
      // or spin forever on a stale EINTR from an earlier syscall.
      const std::string reason =
          n == 0 ? "no progress (disk full or invalid fd)"
                 : std::string(::tinylamb::platform::StrError(errno));
      return StatusError(StatusCode::kIOError, "pwrite failed: " + reason);
    }
    done += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

Status PreadAllFd(int fd, void* dst, size_t len, uint64_t offset) {
  char* ptr = static_cast<char*>(dst);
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
          "pread failed: " +
              std::string(::tinylamb::platform::StrError(errno)));
    }
    done += static_cast<size_t>(n);
  }
  return Status::kSuccess;
}

class BufferedCheckpointWriter {
 public:
  explicit BufferedCheckpointWriter(int fd) : fd_(fd) {
    buf_.reserve(kStreamingChunkBytes);
  }

  Status Append(const void* data, size_t len) {
    const char* ptr = static_cast<const char*>(data);
    while (len > 0) {
      const size_t space = kStreamingChunkBytes - buf_.size();
      if (space == 0) {
        RETURN_IF_FAIL(FlushChunk());
      }
      const size_t take = std::min(len, kStreamingChunkBytes - buf_.size());
      buf_.append(ptr, take);
      ptr += take;
      len -= take;
    }
    return Status::kSuccess;
  }

  Status AppendU32(uint32_t v) { return Append(&v, sizeof(v)); }
  Status AppendU64(uint64_t v) { return Append(&v, sizeof(v)); }
  Status AppendString(std::string_view sv) {
    RETURN_IF_FAIL(AppendU32(static_cast<uint32_t>(sv.size())));
    return Append(sv.data(), sv.size());
  }

  Status Finalize() {
    RETURN_IF_FAIL(FlushChunk());
    const uint32_t finalized_crc = crc_ ^ 0xffffffffU;
    RETURN_IF_FAIL(PwriteAllFd(fd_, &finalized_crc, sizeof(finalized_crc),
                               written_offset_));
    written_offset_ += sizeof(crc_);
    return Status::kSuccess;
  }

 private:
  Status FlushChunk() {
    if (buf_.empty()) {
      return Status::kSuccess;
    }
    crc_ = Crc32CExtend(crc_, buf_.data(), buf_.size());
    RETURN_IF_FAIL(PwriteAllFd(fd_, buf_.data(), buf_.size(), written_offset_));
    written_offset_ += buf_.size();
    buf_.clear();
    return Status::kSuccess;
  }

  int fd_{-1};
  std::string buf_;
  uint64_t written_offset_{0};
  uint32_t crc_{0xffffffffU};
};

class StreamingCheckpointReader {
 public:
  StreamingCheckpointReader(int fd, uint64_t payload_size)
      : fd_(fd), payload_size_(payload_size) {
    buf_.resize(kStreamingChunkBytes);
  }

  [[nodiscard]] uint64_t Offset() const noexcept { return pos_; }
  [[nodiscard]] uint64_t Remaining() const noexcept {
    return pos_ <= payload_size_ ? payload_size_ - pos_ : 0;
  }

  static Status VerifyFileCrc(int fd, uint64_t payload_size) {
    std::string chunk;
    chunk.resize(std::min<uint64_t>(kStreamingChunkBytes, payload_size));
    uint32_t crc = 0xffffffffU;
    // Older snapshots used the raw register with a zero seed. Keep accepting
    // those files while writing the documented standard CRC-32C going
    // forward.
    uint32_t legacy_crc = 0;
    uint64_t off = 0;
    while (off < payload_size) {
      const size_t to_read = static_cast<size_t>(
          std::min<uint64_t>(chunk.size(), payload_size - off));
      RETURN_IF_FAIL(PreadAllFd(fd, chunk.data(), to_read, off));
      crc = Crc32CExtend(crc, chunk.data(), to_read);
      legacy_crc = Crc32CExtend(legacy_crc, chunk.data(), to_read);
      off += to_read;
    }
    uint32_t stored_crc = 0;
    // The caller derives payload_size from the file length after ensuring the
    // CRC trailer is present. A short payload fails the CRC check; any bytes
    // left after decoding are rejected by the reader's complete-consumption
    // check at the end of LoadFuzzyCheckpoint.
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
    size_t done = 0;
    while (done < len) {
      if (buf_pos_ == buf_valid_) {
        if (!Refill()) {
          return false;
        }
      }
      const size_t avail = buf_valid_ - buf_pos_;
      const size_t copy_n = std::min(avail, len - done);
      std::memcpy(out + done, buf_.data() + buf_pos_, copy_n);
      buf_pos_ += copy_n;
      pos_ += copy_n;
      done += copy_n;
    }
    return true;
  }

  bool ReadU32(uint32_t* out) { return ReadBytes(out, sizeof(*out)); }
  bool ReadU16(uint16_t* out) { return ReadBytes(out, sizeof(*out)); }
  bool ReadU64(uint64_t* out) { return ReadBytes(out, sizeof(*out)); }

  bool ReadString(std::string* out) {
    uint32_t len = 0;
    if (!ReadU32(&len) || len > Remaining()) {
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
    if (!packed.EmptySlot(i)) {
      ++non_empty;
    }
  }
  AppendU32(dst, kBlocksFileRecordMagic);
  AppendU64(dst, pid);
  AppendU64(dst, rp.committed_prev_page_id_);
  AppendU64(dst, rp.committed_next_page_id_);
  AppendU64(dst, rp.committed_link_lsn_);
  AppendU64(dst, max_lsn);
  AppendU32(dst, nslots);
  for (uint32_t i = 0; i < nslots; ++i) {
    const lsn_t slsn =
        i < rp.committed_lsns_.size() ? rp.committed_lsns_[i] : 0;
    AppendU64(dst, slsn);
  }
  if (nslots > 0) {
    // Match DecodeCommittedBlockRecord's memcpy-based reads without casting
    // the uint32_t array to char*: byte layout is unchanged.
    std::string ends_bytes(nslots * sizeof(uint32_t), '\0');
    std::memcpy(ends_bytes.data(), packed.ends.data(), ends_bytes.size());
    dst->append(ends_bytes);
  }
  AppendU32(dst, static_cast<uint32_t>(packed.blob.size()));
  dst->append(packed.blob);
  const uint32_t crc = Crc32C(dst->data() + start, dst->size() - start);
  AppendU32(dst, crc);
  *len_out = static_cast<uint32_t>(dst->size() - start);
  if (row_count_out != nullptr) {
    *row_count_out = non_empty;
  }
  if (max_lsn_out != nullptr) {
    *max_lsn_out = max_lsn;
  }
}

Status DecodeCommittedBlockRecord(std::string_view buf, page_id_t expected_pid,
                                  page_id_t* prev_out, page_id_t* next_out,
                                  lsn_t* link_lsn_out, lsn_t* max_lsn_out,
                                  std::shared_ptr<PackedSlots>* packed_out,
                                  std::vector<lsn_t>* lsns_out,
                                  slot_t* row_count_out) {
  if (buf.size() < kMinBlockRecordBytes) {
    return Status::kCorrupt;
  }
  const size_t payload_size = buf.size() - sizeof(uint32_t);
  uint32_t stored_crc = 0;
  std::memcpy(&stored_crc, buf.data() + payload_size, sizeof(uint32_t));
  if (stored_crc != Crc32C(buf.data(), payload_size)) {
    return Status::kCorrupt;
  }
  size_t off = 0;
  uint32_t magic = 0;
  page_id_t pid = 0;
  uint32_t nslots = 0;
  // NOLINTBEGIN(bugprone-suspicious-stringview-data-usage)
  if (!ConsumeU32(buf.data(), payload_size, &off, &magic) ||
      magic != kBlocksFileRecordMagic ||
      !ConsumeU64(buf.data(), payload_size, &off, &pid) ||
      pid != expected_pid ||
      !ConsumeU64(buf.data(), payload_size, &off, prev_out) ||
      !ConsumeU64(buf.data(), payload_size, &off, next_out) ||
      !ConsumeU64(buf.data(), payload_size, &off, link_lsn_out) ||
      !ConsumeU64(buf.data(), payload_size, &off, max_lsn_out) ||
      // Hydrated columnar stub pages legitimately hold up to kMaxColumnarRows
      // (32768) slots before being evicted to the blocks file.
      !ConsumeU32(buf.data(), payload_size, &off, &nslots) ||
      nslots > RowPage::kMaxColumnarRows) {
    return Status::kCorrupt;
  }
  const size_t arrays_bytes =
      (static_cast<size_t>(nslots) * (sizeof(uint64_t) + sizeof(uint32_t))) +
      sizeof(uint32_t);
  if (off + arrays_bytes > payload_size) {
    return Status::kCorrupt;
  }
  lsns_out->resize(nslots);
  if (nslots > 0) {
    std::memcpy(lsns_out->data(), buf.data() + off, nslots * sizeof(uint64_t));
    off += nslots * sizeof(uint64_t);
  }
  auto packed = std::make_shared<PackedSlots>();
  packed->ends.resize(nslots);
  if (nslots > 0) {
    std::memcpy(packed->ends.data(), buf.data() + off,
                nslots * sizeof(uint32_t));
    off += nslots * sizeof(uint32_t);
  }
  uint32_t blob_size = 0;
  if (!ConsumeU32(buf.data(), payload_size, &off, &blob_size) ||
      off + blob_size != payload_size) {
    return Status::kCorrupt;
  }
  // NOLINTEND(bugprone-suspicious-stringview-data-usage)
  uint32_t prev_end = 0;
  slot_t non_empty = 0;
  for (uint32_t i = 0; i < nslots; ++i) {
    if (packed->ends[i] < prev_end || packed->ends[i] > blob_size) {
      return Status::kCorrupt;
    }
    if (packed->ends[i] > prev_end) {
      ++non_empty;
    }
    prev_end = packed->ends[i];
  }
  packed->blob.assign(buf.data() + off, blob_size);
  *packed_out = std::move(packed);
  *row_count_out = non_empty;
  return Status::kSuccess;
}
// Restoring a previously admitted image is not a new space reservation.
// Another transaction may have consumed bytes released by a shrink/delete.
// The dynamically sized row block can exceed its admission budget during
// rollback, just as replay can; dropping the old image would lose data.
void RestoreAbortedRow(RowPage& page, slot_t slot, const std::string& image) {
  page.RestoreLiveSlot(slot, image);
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

bool TryDecodeIndexEntryList(std::string_view encoded, bool deleted,
                             std::vector<LsmIndexEntry>* out) {
  if (deleted) {
    out->clear();
    return encoded.empty();
  }
  constexpr size_t kPosOnlySize = RowPosition::Size() + sizeof(uint64_t);
  if (encoded.size() < sizeof(uint64_t) + kPosOnlySize) {
    return false;
  }
  uint64_t count = 0;
  DeserializeU64(
      encoded.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
      &count);
  if (count == 0 || count > (1U << 20U) ||
      count > (encoded.size() - sizeof(uint64_t)) / kPosOnlySize) {
    return false;
  }
  const std::string_view entries = encoded.substr(sizeof(uint64_t));
  if (count * kPosOnlySize == entries.size()) {
    std::vector<LsmIndexEntry> parsed(static_cast<size_t>(count));
    bool all_pos_only = true;
    for (size_t i = 0; i < parsed.size(); ++i) {
      const std::string_view chunk =
          entries.substr(i * kPosOnlySize, kPosOnlySize);
      uint64_t cols = 0;
      DeserializeU64(chunk.data() + RowPosition::Size(), &cols);
      if (cols != 0) {
        all_pos_only = false;
        break;
      }
      parsed[i].pos.Deserialize(
          chunk.data());  // NOLINT(bugprone-suspicious-stringview-data-usage)
      if (!parsed[i].pos.IsValid()) {
        all_pos_only = false;
        break;
      }
    }
    if (all_pos_only) {
      *out = std::move(parsed);
      return true;
    }
  }
  std::istringstream ss{std::string(encoded)};
  Decoder dec(ss);
  std::vector<LsmIndexEntry> parsed;
  dec >> parsed;
  if (!ss || !dec.AtEnd() || parsed.empty()) {
    return false;
  }
  for (const LsmIndexEntry& e : parsed) {
    if (!e.pos.IsValid() || e.include.Size() > 1024) {
      return false;
    }
  }
  *out = std::move(parsed);
  return true;
}

bool IsValidPosOnlyIndexEntryList(std::string_view encoded) {
  constexpr size_t kPosOnlySize = RowPosition::Size() + sizeof(uint64_t);
  if (encoded.size() < sizeof(uint64_t) + kPosOnlySize) {
    return false;
  }
  uint64_t count = 0;
  DeserializeU64(
      encoded.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
      &count);
  if (count == 0 || count > (1U << 20U) ||
      count > (encoded.size() - sizeof(uint64_t)) / kPosOnlySize) {
    return false;
  }
  const std::string_view entries = encoded.substr(sizeof(uint64_t));
  if (count * kPosOnlySize != entries.size()) {
    return false;
  }
  for (size_t i = 0; i < count; ++i) {
    const std::string_view chunk =
        entries.substr(i * kPosOnlySize, kPosOnlySize);
    uint64_t cols = 0;
    DeserializeU64(chunk.data() + RowPosition::Size(), &cols);
    if (cols != 0) {
      return false;
    }
    RowPosition pos;
    pos.Deserialize(
        chunk.data());  // NOLINT(bugprone-suspicious-stringview-data-usage)
    if (!pos.IsValid()) {
      return false;
    }
  }
  return true;
}

std::string EncodeIndexEntryList(const std::vector<LsmIndexEntry>& entries) {
  const bool all_pos_only = std::ranges::all_of(
      entries, [](const LsmIndexEntry& e) { return e.include.Size() == 0; });
  if (!all_pos_only) {
    return Encode(entries);
  }
  constexpr size_t kPosOnlySize = RowPosition::Size() + sizeof(uint64_t);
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

// Matches LsmIndex::EncodeSqlCompositeKey (index/lsm_index.hpp):
//   memcomparable_key || kSqlCompositePosTag (0xFE) || BE64(page_id) ||
//   BE16(slot)
// Composite keys map 1-to-1 to a single RowPosition (value is empty or an
// encoded INCLUDE Row, never a legacy multi-value LsmIndexEntry list).
constexpr uint8_t kSqlCompositePosTag = 0xFE;

bool IsSqlCompositeIndexKey(std::string_view key) {
  constexpr size_t kSuffixSize = 1 + RowPosition::Size();
  if (key.size() <= kSuffixSize ||
      static_cast<uint8_t>(key[key.size() - kSuffixSize]) !=
          kSqlCompositePosTag) {
    return false;
  }
  std::string_view rest = key.substr(0, key.size() - kSuffixSize);
  while (!rest.empty()) {
    Value value;
    const StatusOr<size_t> advanced = value.TryDecodeMemcomparableFormat(rest);
    if (!advanced.HasValue() || advanced.Value() == 0) {
      return false;
    }
    rest.remove_prefix(advanced.Value());
  }
  return true;
}

bool TryApplyIndexListDelta(std::string_view key, std::string_view before_bytes,
                            bool before_deleted, std::string_view after_bytes,
                            bool after_deleted, std::string* target_value,
                            bool* target_deleted) {
  if (before_deleted && after_deleted) {
    return false;
  }
  // Skip list-delta merging on composite SQL keys so a 1-column INCLUDE Row
  // whose serialized bytes collide with LsmIndexEntry framing is never
  // rewritten or merged as a legacy position list.
  if (IsSqlCompositeIndexKey(key)) {
    return false;
  }
  // Common single-writer / sequential replay fast path: when target matches
  // before identically, applying the delta (before -> after) produces after
  // directly once both before and after validate as index entry lists.
  if (*target_deleted == before_deleted &&
      (before_deleted || *target_value == before_bytes)) {
    std::vector<LsmIndexEntry> scratch;
    const bool before_ok =
        before_deleted || IsValidPosOnlyIndexEntryList(before_bytes) ||
        TryDecodeIndexEntryList(before_bytes, false, &scratch);
    if (!before_ok) {
      return false;
    }
    const bool after_ok = after_deleted ||
                          IsValidPosOnlyIndexEntryList(after_bytes) ||
                          TryDecodeIndexEntryList(after_bytes, false, &scratch);
    if (!after_ok) {
      return false;
    }
    if (after_deleted) {
      target_value->clear();
      *target_deleted = true;
    } else {
      target_value->assign(after_bytes.data(), after_bytes.size());
      *target_deleted = false;
    }
    return true;
  }
  std::vector<LsmIndexEntry> before;
  std::vector<LsmIndexEntry> after;
  std::vector<LsmIndexEntry> target;
  if (!TryDecodeIndexEntryList(before_bytes, before_deleted, &before) ||
      !TryDecodeIndexEntryList(after_bytes, after_deleted, &after) ||
      !TryDecodeIndexEntryList(*target_value, *target_deleted, &target)) {
    return false;
  }
  std::unordered_set<RowPosition> after_pos;
  after_pos.reserve(after.size());
  for (const LsmIndexEntry& new_entry : after) {
    after_pos.insert(new_entry.pos);
  }
  std::unordered_set<RowPosition> removed_pos;
  removed_pos.reserve(before.size());
  std::unordered_map<RowPosition, const LsmIndexEntry*> before_map;
  before_map.reserve(before.size());
  for (const LsmIndexEntry& old_entry : before) {
    before_map.emplace(old_entry.pos, &old_entry);
    if (!after_pos.contains(old_entry.pos)) {
      removed_pos.insert(old_entry.pos);
    }
  }
  if (!removed_pos.empty()) {
    std::erase_if(target, [&](const LsmIndexEntry& cur) {
      return removed_pos.contains(cur.pos);
    });
  }
  std::unordered_map<RowPosition, size_t> target_idx;
  target_idx.reserve(target.size() + after.size());
  for (size_t i = 0; i < target.size(); ++i) {
    target_idx.emplace(target[i].pos, i);
  }
  for (const LsmIndexEntry& new_entry : after) {
    const auto old_it = before_map.find(new_entry.pos);
    if (old_it != before_map.end() &&
        old_it->second->include == new_entry.include) {
      continue;
    }
    const auto it = target_idx.find(new_entry.pos);
    if (it != target_idx.end()) {
      target[it->second].include = new_entry.include;
    } else {
      target_idx.emplace(new_entry.pos, target.size());
      target.push_back(new_entry);
    }
  }
  if (target.empty()) {
    target_value->clear();
    *target_deleted = true;
  } else {
    *target_value = EncodeIndexEntryList(target);
    *target_deleted = false;
  }
  return true;
}

// T4580: these helpers used to also write owners' "latest txn" back into
// MemEntry::uncommitted_txn; the field was read nowhere and is gone, so the
// helpers are pure owner-vector maintenance now.
void RemoveOneOwnerFromBack(std::vector<txn_id_t>* owners, txn_id_t txn_id) {
  for (auto it = owners->rbegin(); it != owners->rend(); ++it) {
    if (*it == txn_id) {
      owners->erase(std::next(it).base());
      break;
    }
  }
}

void RemoveOneOwnerFromFront(std::vector<txn_id_t>* owners, txn_id_t txn_id) {
  for (auto it = owners->begin(); it != owners->end(); ++it) {
    if (*it == txn_id) {
      owners->erase(it);
      break;
    }
  }
}

struct CompactionRange {
  size_t start{0};
  size_t count{0};
};

// Size-tiered compaction range selection over `runs` (ordered oldest ->
// newest). Extends leftward from the newest run while the next older run is at
// most 2x the cumulative size of the newer runs being merged, so large base
// runs are not rewritten on every small L0 flush. Falls back to full compaction
// only once run count reaches a hard cap to bound read amplification.
CompactionRange SelectCompactionRange(const std::vector<LsmSortedRun>& runs) {
  const size_t n = runs.size();
  if (n < LsmTreeState::kCompactionThreshold) {
    return {};
  }
  constexpr size_t kMaxRunsBeforeFullCompaction = 12;
  if (n >= kMaxRunsBeforeFullCompaction) {
    return CompactionRange{.start = 0, .count = n};
  }
  auto run_size = [](const LsmSortedRun& r) -> uint64_t {
    return std::max<uint64_t>(1, r.DiskBytes());
  };
  size_t start = n - 1;
  uint64_t merged_bytes = run_size(runs[start]);
  while (start > 0) {
    const uint64_t older_bytes = run_size(runs[start - 1]);
    if (older_bytes > merged_bytes * 2) {
      break;
    }
    merged_bytes += older_bytes;
    --start;
  }
  const size_t count = n - start;
  if (count < 2) {
    return {};
  }
  return CompactionRange{.start = start, .count = count};
}

bool TreeEligibleForFlushLocked(const LsmTreeState& tree, size_t threshold,
                                size_t limit) noexcept {
  const size_t cbytes = tree.EstimateCommittedMemBytesLocked();
  if (cbytes < threshold) {
    return false;
  }
  const size_t min_muts = std::max<size_t>(1, cbytes / 256);
  if (tree.committed_mutations_since_flush >= min_muts) {
    return true;
  }
  // A small number of large hot keys (e.g. a non-unique secondary index
  // posting list) can exceed `per_tree_flush` on a single mutation right after
  // a flush. Keep them in `committed_mem` to absorb in-place updates until
  // enough mutations accumulate or memory genuinely approaches the hard cap.
  const size_t hard_cap = std::max<size_t>(limit * 4, size_t{4} << 20);
  if (cbytes >= hard_cap) {
    return true;
  }
  return tree.committed_mem.size() >= 4 && cbytes >= limit;
}

}  // namespace

size_t PageManager::EffectiveLsmWriteBufferLimit() const noexcept {
  return std::max<size_t>(size_t{64} << 10, EffectiveBufferPoolLimit() / 8);
}

size_t PageManager::EffectiveLsmBlockCacheLimit() const noexcept {
  return std::max<size_t>(size_t{64} << 10, EffectiveBufferPoolLimit() / 8);
}

std::string PageManager::LsmFilePath(uint64_t generation) const {
  if (generation == 0) {
    return db_name_ + ".lsm";
  }
  return db_name_ + ".lsm." + std::to_string(generation);
}

ManagedLsmFile::~ManagedLsmFile() {
  if (fd >= 0) {
    platform::CloseFile(fd);
    fd = -1;
  }
}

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

// Despite being `const`, this helper refreshes the shared cached LSM fd /
// generation / append offset (declared `mutable` in the header). Callers MUST
// hold lsm_file_mu_; any cursor holding the previous fd can be invalidated by
// a generation change, so treat this as a mutating operation on the LSM cache.
Status PageManager::OpenOrCreateLsmFileLocked(uint64_t generation,
                                              bool truncate,
                                              uint64_t* file_size_out) const {
  if (active_lsm_file_ != nullptr && lsm_generation_ == generation &&
      !truncate) {
    if (file_size_out != nullptr) {
      *file_size_out = lsm_append_offset_;
    }
    return Status::kSuccess;
  }
  active_lsm_file_.reset();
  lsm_fd_ = -1;
  lsm_append_offset_ = 0;
  auto handle = std::make_shared<ManagedLsmFile>(-1, generation);
  const std::string path = LsmFilePath(generation);
  const int fd = platform::OpenFile(path,
                                    {.mode = platform::OpenMode::kReadWrite,
                                     .create = true,
                                     .truncate = truncate},
                                    0644);
  if (fd < 0) {
    return StatusError(StatusCode::kIOError,
                       "open failed on LSM file " + path + ": " +
                           ::tinylamb::platform::StrError(errno));
  }
  handle->fd = fd;
  std::error_code ec;
  const auto fsize = std::filesystem::file_size(path, ec);
  if (ec) {
    return StatusError(StatusCode::kIOError,
                       "stat failed on LSM file " + path + ": " + ec.message());
  }
  retained_lsm_files_[generation] = handle;
  active_lsm_file_ = std::move(handle);
  lsm_fd_ = fd;
  lsm_generation_ = generation;
  lsm_append_offset_ = fsize;
  if (file_size_out != nullptr) {
    *file_size_out = fsize;
  }
  return Status::kSuccess;
}

void PageManager::AccountTreeMemoryLocked(LsmTreeState& tree) noexcept {
  const size_t committed_target = tree.EstimateCommittedMemBytesLocked();
  const size_t committed_prev = tree.accounted_committed_bytes;
  if (committed_target != committed_prev) {
    tree.accounted_committed_bytes = committed_target;
    if (committed_target > committed_prev) {
      total_committed_lsm_mem_bytes_.fetch_add(
          committed_target - committed_prev, std::memory_order_relaxed);
    } else {
      total_committed_lsm_mem_bytes_.fetch_sub(
          committed_prev - committed_target, std::memory_order_relaxed);
    }
  }
  const size_t target = tree.EstimateTotalMemoryBytesLocked();
  const size_t prev = tree.accounted_bytes;
  if (target == prev) {
    return;
  }
  tree.accounted_bytes = target;
  if (target > prev) {
    const size_t delta = target - prev;
    total_lsm_mem_bytes_.fetch_add(delta, std::memory_order_relaxed);
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kStorage, delta, /*respect_soft_limit=*/false)) {
      // T1835: ReserveEmergency is centrally capped; a rejected reserve
      // stays real-but-untracked, so record untracked bytes separately and
      // never refund them to the normal pool ledger on shrink.
      if (ProcessMemoryBudget::Global().ReserveEmergency(
              MemoryPoolKind::kStorage, delta)) {
        tree.accounted_emergency_bytes += delta;
        total_lsm_mem_emergency_bytes_.fetch_add(delta,
                                                 std::memory_order_relaxed);
      } else {
        tree.accounted_untracked_bytes += delta;
        total_lsm_mem_untracked_bytes_.fetch_add(delta,
                                                 std::memory_order_relaxed);
      }
    }
  } else {
    const size_t delta = prev - target;
    total_lsm_mem_bytes_.fetch_sub(delta, std::memory_order_relaxed);
    const size_t em_rel = std::min(delta, tree.accounted_emergency_bytes);
    if (em_rel > 0) {
      tree.accounted_emergency_bytes -= em_rel;
      total_lsm_mem_emergency_bytes_.fetch_sub(em_rel,
                                               std::memory_order_relaxed);
      ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                     em_rel);
    }
    const size_t rem_after_em = delta - em_rel;
    const size_t untracked_rel =
        std::min(rem_after_em, tree.accounted_untracked_bytes);
    if (untracked_rel > 0) {
      tree.accounted_untracked_bytes -= untracked_rel;
      total_lsm_mem_untracked_bytes_.fetch_sub(untracked_rel,
                                               std::memory_order_relaxed);
    }
    const size_t norm_rel = rem_after_em - untracked_rel;
    if (norm_rel > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage, norm_rel);
    }
  }
}

void PageManager::ReleaseAllTreeMemoryLocked() noexcept {
  total_committed_lsm_mem_bytes_.store(0, std::memory_order_release);
  const size_t bytes =
      total_lsm_mem_bytes_.exchange(0, std::memory_order_acq_rel);
  const size_t em_bytes = std::min(
      bytes,
      total_lsm_mem_emergency_bytes_.exchange(0, std::memory_order_acq_rel));
  if (em_bytes > 0) {
    ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                   em_bytes);
  }
  const size_t rem_after_em = bytes > em_bytes ? bytes - em_bytes : 0;
  const size_t untracked_bytes = std::min(
      rem_after_em,
      total_lsm_mem_untracked_bytes_.exchange(0, std::memory_order_acq_rel));
  const size_t norm_bytes =
      rem_after_em > untracked_bytes ? rem_after_em - untracked_bytes : 0;
  if (norm_bytes > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage, norm_bytes);
  }
}

StatusOr<bool> PageManager::LsmLookupLiveLocked(const LsmTreeState& tree,
                                                std::string_view key,
                                                std::string* value_out,
                                                bool ignore_pending_destroy,
                                                bool* touched_disk_out) const {
  if (touched_disk_out != nullptr) {
    *touched_disk_out = false;
  }
  if (tree.destroyed && !ignore_pending_destroy) {
    return false;
  }
  if (auto mit = tree.memtable.find(key); mit != tree.memtable.end()) {
    if (mit->second.deleted) {
      return false;
    }
    if (value_out != nullptr) {
      *value_out = mit->second.value;
    }
    return true;
  }
  if (auto cit = tree.committed_mem.find(key);
      cit != tree.committed_mem.end()) {
    if (cit->second.deleted) {
      return false;
    }
    if (value_out != nullptr) {
      *value_out = cit->second.value;
    }
    return true;
  }
  if (auto iit = tree.immutable_mem.find(key);
      iit != tree.immutable_mem.end()) {
    if (iit->second.deleted) {
      return false;
    }
    if (value_out != nullptr) {
      *value_out = iit->second.value;
    }
    return true;
  }
  const size_t cache_lim = EffectiveLsmBlockCacheLimit();
  for (const auto& run : std::ranges::reverse_view(tree.runs)) {
    auto bit =
        std::lower_bound(run.blocks.begin(), run.blocks.end(), key,
                         [](const LsmRunBlockMeta& b, std::string_view k) {
                           return b.last_key < k;
                         });
    if (bit == run.blocks.end() || !bit->MayContain(key)) {
      continue;
    }
    const auto bidx =
        static_cast<uint32_t>(std::distance(run.blocks.begin(), bit));
    const int run_fd =
        run.file ? run.file->fd : lsm_fd_.load(std::memory_order_acquire);
    if (touched_disk_out != nullptr) {
      *touched_disk_out = true;
    }
    StatusOr<std::shared_ptr<const DecodedLsmBlock>> blk_or =
        lsm_cache_.GetOrLoad(run_fd, lsm_file_mu_, run.run_id, bidx, *bit,
                             cache_lim, /*populate_cache=*/true);
    if (!blk_or.HasValue()) {
      return blk_or.GetStatus();
    }
    // GetOrLoad must never publish a null value, but a cache bug must not
    // turn a lookup into a null dereference (#10872).
    if (blk_or.Value() == nullptr) {
      return Status::kCorrupt;
    }
    if (const LsmRunEntry* e = blk_or.Value()->Find(key)) {
      if (e->deleted) {
        return false;
      }
      if (value_out != nullptr) {
        *value_out = e->value;
      }
      return true;
    }
  }
  return false;
}

StatusOr<bool> PageManager::LsmLookupCommittedLocked(const LsmTreeState& tree,
                                                     std::string_view key,
                                                     std::string* value_out,
                                                     lsn_t* lsn_out) const {
  if (tree.committed_destroyed) {
    if (lsn_out != nullptr) {
      *lsn_out = tree.committed_destroy_lsn;
    }
    return false;
  }
  if (auto cit = tree.committed_mem.find(key);
      cit != tree.committed_mem.end()) {
    if (lsn_out != nullptr) {
      *lsn_out = cit->second.committed_lsn;
    }
    if (cit->second.deleted) {
      return false;
    }
    if (value_out != nullptr) {
      *value_out = cit->second.value;
    }
    return true;
  }
  if (auto iit = tree.immutable_mem.find(key);
      iit != tree.immutable_mem.end()) {
    if (lsn_out != nullptr) {
      *lsn_out = iit->second.committed_lsn;
    }
    if (iit->second.deleted) {
      return false;
    }
    if (value_out != nullptr) {
      *value_out = iit->second.value;
    }
    return true;
  }
  const size_t cache_lim = EffectiveLsmBlockCacheLimit();
  for (const auto& run : std::ranges::reverse_view(tree.runs)) {
    auto bit =
        std::lower_bound(run.blocks.begin(), run.blocks.end(), key,
                         [](const LsmRunBlockMeta& b, std::string_view k) {
                           return b.last_key < k;
                         });
    if (bit == run.blocks.end() || !bit->MayContain(key)) {
      continue;
    }
    const auto bidx =
        static_cast<uint32_t>(std::distance(run.blocks.begin(), bit));
    const int run_fd =
        run.file ? run.file->fd : lsm_fd_.load(std::memory_order_acquire);
    StatusOr<std::shared_ptr<const DecodedLsmBlock>> blk_or =
        lsm_cache_.GetOrLoad(run_fd, lsm_file_mu_, run.run_id, bidx, *bit,
                             cache_lim, /*populate_cache=*/true);
    if (!blk_or.HasValue()) {
      return blk_or.GetStatus();
    }
    // GetOrLoad must never publish a null value, but a cache bug must not
    // turn a lookup into a null dereference (#10872).
    if (blk_or.Value() == nullptr) {
      return Status::kCorrupt;
    }
    if (const LsmRunEntry* e = blk_or.Value()->Find(key)) {
      if (lsn_out != nullptr) {
        *lsn_out = e->committed_lsn;
      }
      if (e->deleted) {
        return false;
      }
      if (value_out != nullptr) {
        *value_out = e->value;
      }
      return true;
    }
  }
  if (lsn_out != nullptr) {
    *lsn_out = 0;
  }
  return false;
}

StatusOr<bool> PageManager::LsmLookupCommittedBaselineLocked(
    const LsmTreeState& tree, std::string_view key, std::string* value_out,
    bool* deleted_out) const {
  // Mirrors the committed-source half of the merged view exposed by
  // OpenLsmScanCursor: newest committed source wins, tombstones included.
  if (auto cit = tree.committed_mem.find(key);
      cit != tree.committed_mem.end()) {
    if (value_out != nullptr) {
      *value_out = cit->second.value;
    }
    if (deleted_out != nullptr) {
      *deleted_out = cit->second.deleted;
    }
    return true;
  }
  if (auto iit = tree.immutable_mem.find(key);
      iit != tree.immutable_mem.end()) {
    if (value_out != nullptr) {
      *value_out = iit->second.value;
    }
    if (deleted_out != nullptr) {
      *deleted_out = iit->second.deleted;
    }
    return true;
  }
  const size_t cache_lim = EffectiveLsmBlockCacheLimit();
  for (const auto& run : std::ranges::reverse_view(tree.runs)) {
    auto bit =
        std::lower_bound(run.blocks.begin(), run.blocks.end(), key,
                         [](const LsmRunBlockMeta& b, std::string_view k) {
                           return b.last_key < k;
                         });
    if (bit == run.blocks.end() || !bit->MayContain(key)) {
      continue;
    }
    const auto bidx =
        static_cast<uint32_t>(std::distance(run.blocks.begin(), bit));
    const int run_fd =
        run.file ? run.file->fd : lsm_fd_.load(std::memory_order_acquire);
    StatusOr<std::shared_ptr<const DecodedLsmBlock>> blk_or =
        lsm_cache_.GetOrLoad(run_fd, lsm_file_mu_, run.run_id, bidx, *bit,
                             cache_lim, /*populate_cache=*/true);
    if (!blk_or.HasValue()) {
      return blk_or.GetStatus();
    }
    // GetOrLoad must never publish a null value, but a cache bug must not
    // turn a lookup into a null dereference (#10872).
    if (blk_or.Value() == nullptr) {
      return Status::kCorrupt;
    }
    if (const LsmRunEntry* e = blk_or.Value()->Find(key)) {
      if (value_out != nullptr) {
        *value_out = e->value;
      }
      if (deleted_out != nullptr) {
        *deleted_out = e->deleted;
      }
      return true;
    }
  }
  return false;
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
  if (open_st != Status::kSuccess) {
    // Roll the tree back under its own mutex only: `tree->mutex` may never be
    // acquired while `lsm_file_mu_` is held (the canonical order is
    // tree->mutex -> lsm_file_mu_, see docs/lock_order.md).
    std::unique_lock tree_lk(tree->mutex);
    if (tree->destroy_epoch == epoch_snap) {
      tree->RestoreImmutableToCommittedLocked();
    } else {
      tree->ClearImmutableLocked();
    }
    tree->flushing_immutable = false;
    AccountTreeMemoryLocked(*tree);
    return open_st;
  }

  // Stream `immutable_mem` sequentially under shared_lock into `<db>.lsm`
  // blocks.
  std::vector<LsmRunBlockMeta> out_blocks;
  uint64_t entry_count = 0;
  bool has_tombstones = false;
  Status write_st = Status::kSuccess;
  // Keep the append interval exclusive across all block writes. If a stream
  // fails partway through, its bytes are then a removable tail rather than
  // interleaved with another tree's successful run.
  std::unique_lock append_lk(lsm_append_mu_);
  uint64_t append_start = 0;
  std::shared_ptr<const ManagedLsmFile> run_file;
  {
    std::scoped_lock file_lk(lsm_file_mu_);
    append_start = lsm_append_offset_;
    run_file = active_lsm_file_;
  }
  {
    std::shared_lock read_lk(tree->mutex);
    auto it = tree->immutable_mem.begin();
    const auto end = tree->immutable_mem.end();
    write_st = WriteLsmRunStream(
        run_file ? run_file->fd : -1, lsm_file_mu_, &lsm_append_offset_,
        [&](LsmRunEntry* out) -> bool {
          if (it == end) {
            return false;
          }
          out->key = it->first;
          out->value = it->second.value;
          out->deleted = it->second.deleted;
          out->committed_lsn = it->second.committed_lsn;
          ++it;
          return true;
        },
        &out_blocks, &entry_count, &has_tombstones);
  }

  if (write_st != Status::kSuccess) {
    {
      std::scoped_lock file_lk(lsm_file_mu_);
      const int fd = lsm_fd_.load(std::memory_order_acquire);
      if (fd >= 0 &&
          append_start <=
              static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) &&
          platform::Truncate(fd, static_cast<int64_t>(append_start)) == 0) {
        lsm_append_offset_ = append_start;
      } else if (fd >= 0) {
        int64_t file_size = 0;
        if (platform::FileSize(fd, &file_size) == 0 && file_size >= 0) {
          lsm_append_offset_ = static_cast<uint64_t>(file_size);
        }
      }
    }
    append_lk.unlock();
    std::unique_lock tree_lk(tree->mutex);
    if (tree->destroy_epoch == epoch_snap) {
      tree->RestoreImmutableToCommittedLocked();
    } else {
      tree->ClearImmutableLocked();
    }
    tree->flushing_immutable = false;
    AccountTreeMemoryLocked(*tree);
    return write_st;
  }
  LsmSortedRun flushed{
      .generation = run_gen,
      .run_id = next_lsm_run_id_.fetch_add(1, std::memory_order_relaxed),
      .entry_count = entry_count,
      .has_tombstones = has_tombstones,
      .blocks = std::move(out_blocks),
      .file = run_file,
  };

  size_t num_runs = 0;
  bool published = false;
  {
    // Lock order (docs/lock_order.md): lsm_append_mu_ -> tree->mutex.
    // Keep append_lk across the publish check so a discarded flush can
    // truncate its unreferenced tail back to append_start without racing with
    // another tree's append.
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
    const int fd = lsm_fd_.load(std::memory_order_acquire);
    if (fd >= 0 && run_file && active_lsm_file_ == run_file &&
        lsm_append_offset_ > append_start) {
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
  }
  append_lk.unlock();
  // Release the flush's stream slot before entering CompactTreeRunsToDisk,
  // which acquires its own LsmStreamGuard; holding two nested guards deadlocks
  // if a concurrent checkpoint sets lsm_rotating_ in between.
  stream_guard.reset();
  if (num_runs >= LsmTreeState::kCompactionThreshold) {
    return CompactTreeRunsToDisk(0, tree, /*drop_tombstones=*/true);
  }
  return Status::kSuccess;
}

Status PageManager::CompactTreeRunsToDisk(page_id_t /*tree_id*/,
                                          LsmTreeState* tree,
                                          bool drop_tombstones) {
  LsmStreamGuard stream_guard(this);
  std::vector<LsmSortedRun> runs_snap;
  size_t start_idx = 0;
  uint64_t epoch_snap = 0;
  uint64_t compact_gen = 0;
  {
    std::unique_lock tree_lk(tree->mutex);
    if (tree->compacting || tree->runs.size() < 2) {
      return Status::kSuccess;
    }
    const CompactionRange range = SelectCompactionRange(tree->runs);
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
  // Tombstones may only be dropped when the oldest run (index 0) is part of
  // this compaction; otherwise keys in older runs below `start_idx` would be
  // resurrected.
  const bool effective_drop_tombstones = drop_tombstones && (start_idx == 0);

  bool lsm_closed = false;
  {
    std::scoped_lock lk(lsm_file_mu_);
    lsm_closed = lsm_fd_ < 0;
  }
  if (lsm_closed) {
    // `tree->mutex` may never be acquired while `lsm_file_mu_` is held (the
    // canonical order is tree->mutex -> lsm_file_mu_, see
    // docs/lock_order.md), so the flag reset happens after release.
    std::unique_lock tree_lk(tree->mutex);
    tree->compacting = false;
    return Status::kSuccess;
  }

  std::vector<LsmRunSpec> specs;
  specs.reserve(runs_snap.size());
  for (const LsmSortedRun& r : runs_snap) {
    specs.push_back(LsmRunSpec{
        .run_id = r.run_id,
        .blocks = r.blocks,
        .fd = r.file ? r.file->fd : -1,
    });
  }
  std::vector<LsmRunBlockMeta> out_blocks;
  uint64_t entry_count = 0;
  bool has_tombstones = false;
  Status merge_st = Status::kSuccess;
  std::shared_ptr<const ManagedLsmFile> run_file;
  // Hold lsm_append_mu_ across the merge AND the publish-guard check below
  // (lock order: lsm_append_mu_ -> tree->mutex -> lsm_file_mu_) so that if
  // the publish guard rejects the compacted run (concurrent DDL/epoch change),
  // its appended bytes remain a removable tail and are truncated back to
  // append_start instead of leaking until the next .lsm generation roll.
  std::unique_lock append_lk(lsm_append_mu_);
  uint64_t append_start = 0;
  {
    std::scoped_lock file_lk(lsm_file_mu_);
    append_start = lsm_append_offset_;
    run_file = active_lsm_file_;
  }
  const int compact_fd = run_file ? run_file->fd : -1;
  merge_st = MergeLsmSourcesToFd(compact_fd, lsm_file_mu_, compact_fd,
                                 lsm_file_mu_, &lsm_append_offset_, lsm_cache_,
                                 specs, nullptr, effective_drop_tombstones,
                                 &out_blocks, &entry_count, &has_tombstones);
  const auto truncate_discarded_tail = [&]() {
    std::scoped_lock file_lk(lsm_file_mu_);
    const int fd = lsm_fd_.load(std::memory_order_acquire);
    if (fd >= 0 && run_file && active_lsm_file_ == run_file &&
        append_start <=
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) &&
        platform::Truncate(fd, static_cast<int64_t>(append_start)) == 0) {
      lsm_append_offset_ = append_start;
    } else if (fd >= 0) {
      int64_t file_size = 0;
      if (platform::FileSize(fd, &file_size) == 0 && file_size >= 0) {
        lsm_append_offset_ = static_cast<uint64_t>(file_size);
      }
    }
  };
  if (merge_st != Status::kSuccess) {
    truncate_discarded_tail();
    append_lk.unlock();
    std::unique_lock tree_lk(tree->mutex);
    tree->compacting = false;
    return merge_st;
  }

  LsmSortedRun compacted{
      .generation = compact_gen,
      .run_id = next_lsm_run_id_.fetch_add(1, std::memory_order_relaxed),
      .entry_count = entry_count,
      .has_tombstones = has_tombstones,
      .blocks = std::move(out_blocks),
      .file = run_file,
  };

  bool published = false;
  {
    std::unique_lock tree_lk(tree->mutex);
    if (tree->destroy_epoch == epoch_snap && !tree->committed_destroyed &&
        tree->runs.size() >= start_idx + runs_snap.size()) {
      bool range_matches = true;
      for (size_t i = 0; i < runs_snap.size(); ++i) {
        if (tree->runs[start_idx + i].run_id != runs_snap[i].run_id) {
          range_matches = false;
          break;
        }
      }
      if (range_matches) {
        tree->ReplaceRunRangeLocked(start_idx, runs_snap.size(),
                                    std::move(compacted));
        for (const LsmSortedRun& old_r : runs_snap) {
          lsm_cache_.InvalidateRun(old_r.run_id);
        }
        published = true;
      }
    }
    tree->compacting = false;
    AccountTreeMemoryLocked(*tree);
  }
  if (!published && lsm_append_offset_ > append_start) {
    truncate_discarded_tail();
  }
  return Status::kSuccess;
}

void PageManager::MaybeFlushLsmWriteBuffers(page_id_t hint_tree_id) {
  const size_t limit = EffectiveLsmWriteBufferLimit();
  const size_t per_tree_flush = std::max<size_t>(size_t{64} << 10, limit / 4);
  if (hint_tree_id != 0) {
    LsmTreeState* hint = nullptr;
    {
      std::scoped_lock lk(trees_mu_);
      hint = FindTreeLocked(hint_tree_id);
    }
    if (hint != nullptr) {
      bool eligible = false;
      {
        std::shared_lock tree_lk(hint->mutex);
        eligible = TreeEligibleForFlushLocked(*hint, per_tree_flush, limit);
      }
      if (eligible) {
        std::ignore = FlushTreeCommittedMemToDisk(hint_tree_id, hint);
      }
    }
  }
  if (total_committed_lsm_mem_bytes_.load(std::memory_order_relaxed) <= limit) {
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
      if (TreeEligibleForFlushLocked(*ptr, /*threshold=*/1, limit)) {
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
    if (total_committed_lsm_mem_bytes_.load(std::memory_order_relaxed) <=
        target) {
      break;
    }
    std::ignore = FlushTreeCommittedMemToDisk(tid, tptr);
  }
}

StatusOr<std::unique_ptr<PageManager>> PageManager::Create(
    std::string_view db_name, size_t capacity, bool /*initialize_meta*/) {
  const std::string path(db_name);
#ifdef TINYLAMB_OS_WINDOWS
  // On Windows, renaming a checkpoint temp file over db_name_ requires no open
  // handle on db_name_. Hold the exclusive cross-process DB lock on a dedicated
  // sidecar `.lock` file so the lock is never released across checkpoint
  // renames, while still ensuring db_name_ itself exists on disk.
  const std::string lock_path = path + ".lock";
  const int fd = platform::OpenFile(
      lock_path, {.mode = platform::OpenMode::kReadWrite, .create = true},
      0644);
  if (fd < 0) {
    return StatusError(StatusCode::kIOError,
                       "failed to open database lock file " + lock_path + ": " +
                           ::tinylamb::platform::StrError(errno));
  }
  if (platform::TryLockExclusive(fd) != 0) {
    const int err = errno;
    platform::CloseFile(fd);
    if (err == EWOULDBLOCK || err == EAGAIN) {
      return StatusError(StatusCode::kConflicts,
                         "database file is already open: " + path);
    }
    return StatusError(StatusCode::kIOError,
                       "failed to lock database file " + path + ": " +
                           ::tinylamb::platform::StrError(err));
  }
  const int db_fd = platform::OpenFile(
      path, {.mode = platform::OpenMode::kReadWrite, .create = true}, 0644);
  if (db_fd < 0) {
    const int err = errno;
    (void)platform::UnlockFile(fd);
    platform::CloseFile(fd);
    return StatusError(StatusCode::kIOError,
                       "failed to open database file " + path + ": " +
                           ::tinylamb::platform::StrError(err));
  }
  platform::CloseFile(db_fd);
#else
  const int fd = platform::OpenFile(
      path, {.mode = platform::OpenMode::kReadWrite, .create = true}, 0644);
  if (fd < 0) {
    return StatusError(StatusCode::kIOError,
                       "failed to open database file " + path + ": " +
                           ::tinylamb::platform::StrError(errno));
  }
  if (platform::TryLockExclusive(fd) != 0) {
    const int err = errno;
    platform::CloseFile(fd);
    if (err == EWOULDBLOCK || err == EAGAIN) {
      return StatusError(StatusCode::kConflicts,
                         "database file is already open: " + path);
    }
    return StatusError(StatusCode::kIOError,
                       "failed to lock database file " + path + ": " +
                           ::tinylamb::platform::StrError(err));
  }
#endif
  // The constructor still allocates (ReclaimBridge / reclaim hook). If that
  // throws, the partially-constructed PageManager's destructor never runs, so
  // the locked database fd would leak and a retry would hit EMFILE. Mirror
  // Logger::Create: close the fd at this boundary and map to a Status.
  try {
    auto pm = std::unique_ptr<PageManager>(new PageManager(path, fd));
    // A non-zero capacity is an explicit buffer-pool limit from the caller
    // (tests/benchmarks use it to control spilling); honor it instead of
    // silently falling back to the process-wide storage budget.
    if (capacity != 0) {
      pm->SetBufferPoolLimitBytesForTest(capacity);
    }
    return pm;
  } catch (const std::bad_alloc&) {
    platform::CloseFile(fd);
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "failed to allocate page manager for " + path);
  } catch (...) {
    // The constructor can also throw non-allocation exceptions (e.g. the
    // ReclaimBridge registration's std::system_error). The fd is already
    // exclusively locked, so it must be closed on every failure path.
    platform::CloseFile(fd);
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

PageManager::ManagedBlockFile::~ManagedBlockFile() {
  if (fd >= 0) {
    platform::CloseFile(fd);
    fd = -1;
  }
}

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
  const size_t override_bytes =
      test_buffer_pool_limit_bytes_.load(std::memory_order_acquire);
  if (override_bytes > 0) {
    return override_bytes;
  }
  const auto& budget = ProcessMemoryBudget::Global();
  return std::min(budget.StoragePoolLimit(),
                  budget.EffectivePoolMaxBytes(MemoryPoolKind::kStorage));
}

std::string PageManager::BlocksFilePath(uint64_t generation) const {
  if (generation == 0) {
    return db_name_ + ".blocks";
  }
  return db_name_ + ".blocks." + std::to_string(generation);
}

void PageManager::AccountPageMemoryLocked(Page& p) noexcept {
  const size_t target = (p.Type() == PageType::kRowPage && !p.IsEvicted())
                            ? (sizeof(Page) + p.body.row_page.ApproxHeapBytes())
                            : sizeof(Page);
  const size_t prev = p.accounted_bytes_;
  if (target == prev) {
    return;
  }
  p.accounted_bytes_ = target;
  if (target > prev) {
    const size_t delta = target - prev;
    resident_bytes_.fetch_add(delta, std::memory_order_relaxed);
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kStorage, delta, /*respect_soft_limit=*/false)) {
      // T1835: pairing flag tracks granted reserves only; rejected emergency
      // reserves stay real-but-untracked so they are skipped on release.
      if (ProcessMemoryBudget::Global().ReserveEmergency(
              MemoryPoolKind::kStorage, delta)) {
        p.accounted_emergency_bytes_ += delta;
        resident_emergency_bytes_.fetch_add(delta, std::memory_order_relaxed);
      } else {
        p.accounted_untracked_bytes_ += delta;
        resident_untracked_bytes_.fetch_add(delta, std::memory_order_relaxed);
      }
    }
  } else {
    const size_t delta = prev - target;
    resident_bytes_.fetch_sub(delta, std::memory_order_relaxed);
    const size_t em_rel = std::min(delta, p.accounted_emergency_bytes_);
    if (em_rel > 0) {
      p.accounted_emergency_bytes_ -= em_rel;
      resident_emergency_bytes_.fetch_sub(em_rel, std::memory_order_relaxed);
      ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                     em_rel);
    }
    const size_t rem_after_em = delta - em_rel;
    const size_t untracked_rel =
        std::min(rem_after_em, p.accounted_untracked_bytes_);
    if (untracked_rel > 0) {
      p.accounted_untracked_bytes_ -= untracked_rel;
      resident_untracked_bytes_.fetch_sub(untracked_rel,
                                          std::memory_order_relaxed);
    }
    const size_t norm_rel = rem_after_em - untracked_rel;
    if (norm_rel > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage, norm_rel);
    }
  }
}

void PageManager::ReleasePageMemoryOnEraseLocked(Page& p) noexcept {
  const size_t prev = p.accounted_bytes_;
  if (prev == 0) {
    return;
  }
  p.accounted_bytes_ = 0;
  resident_bytes_.fetch_sub(prev, std::memory_order_relaxed);
  const size_t em_rel = std::min(prev, p.accounted_emergency_bytes_);
  if (em_rel > 0) {
    p.accounted_emergency_bytes_ -= em_rel;
    resident_emergency_bytes_.fetch_sub(em_rel, std::memory_order_relaxed);
    ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                   em_rel);
  }
  const size_t rem_after_em = prev - em_rel;
  const size_t untracked_rel =
      std::min(rem_after_em, p.accounted_untracked_bytes_);
  if (untracked_rel > 0) {
    p.accounted_untracked_bytes_ -= untracked_rel;
    resident_untracked_bytes_.fetch_sub(untracked_rel,
                                        std::memory_order_relaxed);
  }
  const size_t norm_rel = rem_after_em - untracked_rel;
  if (norm_rel > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage, norm_rel);
  }
}

void PageManager::AccountEvictedDirDeltaLocked(ssize_t bytes_delta) noexcept {
  if (bytes_delta > 0) {
    const auto add = static_cast<size_t>(bytes_delta);
    if (!ProcessMemoryBudget::Global().TryReserveNoFault(
            MemoryPoolKind::kStorage, add, /*respect_soft_limit=*/false)) {
      // T1835: pairing flag tracks granted reserves only; rejected reserves
      // are recorded as untracked and skipped on release.
      if (ProcessMemoryBudget::Global().ReserveEmergency(
              MemoryPoolKind::kStorage, add)) {
        evicted_dir_emergency_bytes_ += add;
      } else {
        evicted_dir_untracked_bytes_ += add;
      }
    }
  } else if (bytes_delta < 0) {
    const auto sub = static_cast<size_t>(-bytes_delta);
    const size_t em_rel = std::min(sub, evicted_dir_emergency_bytes_);
    if (em_rel > 0) {
      evicted_dir_emergency_bytes_ -= em_rel;
      ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                     em_rel);
    }
    const size_t rem_after_em = sub - em_rel;
    const size_t untracked_rel =
        std::min(rem_after_em, evicted_dir_untracked_bytes_);
    if (untracked_rel > 0) {
      evicted_dir_untracked_bytes_ -= untracked_rel;
    }
    const size_t norm_rel = rem_after_em - untracked_rel;
    if (norm_rel > 0) {
      ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage, norm_rel);
    }
  }
}

void PageManager::ReleaseAllAccountedMemory() noexcept {
  const size_t bytes = resident_bytes_.exchange(0, std::memory_order_acq_rel);
  const size_t em_bytes = std::min(
      bytes, resident_emergency_bytes_.exchange(0, std::memory_order_acq_rel));
  if (em_bytes > 0) {
    ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                   em_bytes);
  }
  const size_t rem_after_em = bytes > em_bytes ? bytes - em_bytes : 0;
  const size_t untracked_bytes = std::min(
      rem_after_em,
      resident_untracked_bytes_.exchange(0, std::memory_order_acq_rel));
  const size_t norm_bytes =
      rem_after_em > untracked_bytes ? rem_after_em - untracked_bytes : 0;
  if (norm_bytes > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage, norm_bytes);
  }
  const size_t dir_bytes = evicted_pages_.Bytes();
  const size_t dir_em = std::exchange(evicted_dir_emergency_bytes_, 0);
  const size_t dir_em_rel = std::min(dir_bytes, dir_em);
  if (dir_em_rel > 0) {
    ProcessMemoryBudget::Global().ReleaseEmergency(MemoryPoolKind::kStorage,
                                                   dir_em_rel);
  }
  const size_t dir_rem_after_em =
      dir_bytes > dir_em_rel ? dir_bytes - dir_em_rel : 0;
  const size_t dir_untracked = std::exchange(evicted_dir_untracked_bytes_, 0);
  const size_t dir_untracked_rel = std::min(dir_rem_after_em, dir_untracked);
  const size_t dir_norm_rel = dir_rem_after_em > dir_untracked_rel
                                  ? dir_rem_after_em - dir_untracked_rel
                                  : 0;
  if (dir_norm_rel > 0) {
    ProcessMemoryBudget::Global().Release(MemoryPoolKind::kStorage,
                                          dir_norm_rel);
  }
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
  if (generation > std::numeric_limits<uint32_t>::max()) {
    return Status::kCorrupt;
  }
  if (blocks_fd_ >= 0 && blocks_generation_ == generation && !truncate) {
    if (file_size_out != nullptr) {
      *file_size_out = blocks_append_offset_;
    }
    return Status::kSuccess;
  }
  CloseBlocksFileLocked();
  auto handle = std::make_shared<ManagedBlockFile>(-1, generation);
  const std::string path = BlocksFilePath(generation);
  const int fd = platform::OpenFile(path,
                                    {.mode = platform::OpenMode::kReadWrite,
                                     .create = true,
                                     .truncate = truncate},
                                    0644);
  if (fd < 0) {
    return StatusError(StatusCode::kIOError,
                       "open failed on blocks file " + path + ": " +
                           std::string(::tinylamb::platform::StrError(errno)));
  }
  handle->fd = fd;
  std::error_code ec;
  const auto fsize = std::filesystem::file_size(path, ec);
  if (ec) {
    return StatusError(StatusCode::kIOError, "stat failed on blocks file " +
                                                 path + ": " + ec.message());
  }
  retained_block_files_[generation] = handle;
  active_block_file_ = std::move(handle);
  blocks_fd_ = fd;
  blocks_generation_ = generation;
  blocks_append_offset_ = fsize;
  if (file_size_out != nullptr) {
    *file_size_out = fsize;
  }
  return Status::kSuccess;
}

void PageManager::NoteCommitReflected(lsn_t commit_end) noexcept {
  lsn_t cur = max_reflected_commit_end_.load(std::memory_order_relaxed);
  // Publish before the committed state changes: the page latch / blocks_mu_
  // that orders the change before an image capture then also orders this
  // store before the capturer's ReflectedCommitDurableTarget() load.
  while (commit_end > cur && !max_reflected_commit_end_.compare_exchange_weak(
                                 cur, commit_end, std::memory_order_acq_rel,
                                 std::memory_order_relaxed)) {
  }
}

Status PageManager::WaitForDurableLSN(lsn_t lsn) {
  if (lsn == 0) {
    // No WAL record stands behind the data about to be persisted (e.g. an
    // embedded PageManager that has no logger at all). There is no durability
    // frontier to prove, so this is a genuine no-op.
    return Status::kSuccess;
  }
  std::function<Status(lsn_t)> waiter;
  {
    std::scoped_lock lk(durable_waiter_mu_);
    waiter = durable_waiter_;
  }
  if (!waiter) {
    // A positive LSN means committed WAL records exist and the caller is
    // about to persist a page image or a committed block record to
    // `.db`/`.blocks`. Without a connected durability waiter we cannot prove
    // WAL-before-data (docs/recovery_invariants.md), so failing open here
    // would silently persist data before its WAL reached the durable LSN.
    // Fail closed instead of claiming success; callers with no WAL take the
    // lsn == 0 path above.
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
      if (auto it = shard.blocks.find(pid);
          it != shard.blocks.end() && it->second != nullptr) {
        return it->second;
      }
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (const auto uit = uncommitted_spills_.find(pid);
          uit != uncommitted_spills_.end()) {
        uncommitted_seg_id = uit->second;
      }
      if (const EvictedPageDesc* latest = evicted_pages_.Find(pid)) {
        desc = *latest;
      }
    }
    const bool has_committed_disk = desc.HasCommittedDiskBlock();
    if (!has_committed_disk && !uncommitted_seg_id.has_value()) {
      return Status::kCorrupt;
    }
    if (has_committed_disk && desc.disk_length < kMinBlockRecordBytes) {
      return Status::kCorrupt;
    }

    auto fresh = std::make_shared<Page>(pid, PageType::kRowPage);
    if (has_committed_disk) {
      std::shared_ptr<const ManagedBlockFile> bf =
          GetBlockFileHandle(desc.file_gen);
      if (bf == nullptr) {
        {
          std::scoped_lock lk(shard.mu);
          if (auto it = shard.blocks.find(pid);
              it != shard.blocks.end() && it->second != nullptr) {
            return it->second;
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
          std::error_code blk_ec;
          if (!std::filesystem::exists(BlocksFilePath(desc.file_gen), blk_ec) ||
              blk_ec) {
            return Status::kCorrupt;
          }
          std::scoped_lock blk_lk(blocks_file_mu_);
          RETURN_IF_FAIL(
              OpenOrCreateBlocksFileLocked(desc.file_gen, /*truncate=*/false));
          bf = active_block_file_;
        }
        if (bf == nullptr) {
          return Status::kIOError;
        }
      }

      std::string raw(desc.disk_length, '\0');
      RETURN_IF_FAIL(
          PreadAllFd(bf->fd, raw.data(), desc.disk_length, desc.disk_offset));

      page_id_t prev_pid = 0;
      page_id_t next_pid = 0;
      lsn_t link_lsn = 0;
      lsn_t max_lsn = 0;
      std::shared_ptr<PackedSlots> packed;
      std::vector<lsn_t> lsns;
      slot_t non_empty = 0;
      RETURN_IF_FAIL(DecodeCommittedBlockRecord(raw, pid, &prev_pid, &next_pid,
                                                &link_lsn, &max_lsn, &packed,
                                                &lsns, &non_empty));

      RowPage& rp = fresh->body.row_page;
      rp.prev_page_id_ = prev_pid;
      rp.next_page_id_ = next_pid;
      rp.columnar_row_count_ = 0;
      rp.committed_allocated_ = true;
      rp.committed_prev_page_id_ = prev_pid;
      rp.committed_next_page_id_ = next_pid;
      rp.committed_link_lsn_ = link_lsn;
      rp.committed_max_lsn_ = max_lsn;
      rp.committed_columnar_row_count_ = 0;
      rp.committed_lsns_ = std::move(lsns);
      rp.SetSharedCleanSnapshot(std::move(packed), non_empty);
      rp.evicted_ = false;
      rp.disk_dirty_ = false;
      rp.disk_offset_ = desc.disk_offset;
      rp.disk_length_ = desc.disk_length;
      rp.disk_file_gen_ = desc.file_gen;
      fresh->SetPageLSN(max_lsn);
    } else {
      RowPage& rp = fresh->body.row_page;
      rp.Initialize();
    }

    if (uncommitted_seg_id.has_value()) {
      std::shared_ptr<SpillStore> sp_store = GetOrCreateUncommittedSpillStore();
      auto check_concurrent_reload =
          [&]() -> std::pair<bool, std::shared_ptr<Page>> {
        std::scoped_lock lk(shard.mu);
        if (auto it = shard.blocks.find(pid);
            it != shard.blocks.end() && it->second != nullptr) {
          return {true, it->second};
        }
        std::scoped_lock meta_lk(blocks_meta_mu_);
        const auto uit = uncommitted_spills_.find(pid);
        if (uit == uncommitted_spills_.end() ||
            uit->second != *uncommitted_seg_id) {
          return {true, nullptr};
        }
        return {false, nullptr};
      };
      StatusOr<uint64_t> overlay_bytes_or =
          sp_store->SegmentSize(*uncommitted_seg_id);
      if (!overlay_bytes_or.HasValue()) {
        if (overlay_bytes_or.GetStatus().GetCode() == StatusCode::kNotExists) {
          auto [retry_or_hit, hit] = check_concurrent_reload();
          if (hit != nullptr) {
            return hit;
          }
          if (retry_or_hit) {
            continue;
          }
        }
        return overlay_bytes_or.GetStatus();
      }
      const uint64_t overlay_bytes = overlay_bytes_or.Value();
      std::string overlay_raw(static_cast<size_t>(overlay_bytes), '\0');
      if (overlay_bytes > 0) {
        Status read_st = sp_store->Read(*uncommitted_seg_id, 0,
                                        overlay_raw.data(), overlay_raw.size());
        if (!read_st.ok()) {
          if (read_st.GetCode() == StatusCode::kNotExists) {
            auto [retry_or_hit, hit] = check_concurrent_reload();
            if (hit != nullptr) {
              return hit;
            }
            if (retry_or_hit) {
              continue;
            }
          }
          return read_st;
        }
      }
      // DecodeUncommittedOverlay returns kCorrupt for a bad CRC/length; keep
      // propagating it so a corrupt spill segment never becomes a valid page.
      RETURN_IF_FAIL(
          DecodeUncommittedOverlay(overlay_raw, &fresh->body.row_page));
    }

    fresh->SetEvicted(false);
    fresh->MarkReferenced();

    uint64_t seg_to_drop = kInvalidSpillSegmentId;
    bool retry_stale_overlay = false;
    {
      std::scoped_lock lk(shard.mu);
      if (auto it = shard.blocks.find(pid);
          it != shard.blocks.end() && it->second != nullptr) {
        return it->second;
      }
      std::scoped_lock meta_lk(blocks_meta_mu_);
      const auto uit = uncommitted_spills_.find(pid);
      const bool overlay_changed = uncommitted_seg_id.has_value()
                                       ? (uit == uncommitted_spills_.end() ||
                                          uit->second != *uncommitted_seg_id)
                                       : (uit != uncommitted_spills_.end());
      if (overlay_changed) {
        retry_stale_overlay = true;
      } else {
        const EvictedPageDesc* latest = evicted_pages_.Find(pid);
        if (latest == nullptr) {
          return Status::kNotExists;
        }
        const bool desc_changed =
            latest->HasCommittedDiskBlock() != has_committed_disk ||
            (has_committed_disk && (latest->disk_offset != desc.disk_offset ||
                                    latest->disk_length != desc.disk_length ||
                                    latest->file_gen != desc.file_gen));
        if (desc_changed) {
          desc = *latest;
          retry_stale_overlay = true;
        } else {
          if (latest->HasCommittedDiskBlock()) {
            fresh->body.row_page.disk_offset_ = latest->disk_offset;
            fresh->body.row_page.disk_length_ = latest->disk_length;
            fresh->body.row_page.disk_file_gen_ = latest->file_gen;
          } else {
            fresh->body.row_page.disk_offset_ = RowPage::kInvalidDiskOffset;
            fresh->body.row_page.disk_length_ = 0;
            fresh->body.row_page.disk_file_gen_ = 0;
          }
          const auto [erased, dir_delta] = evicted_pages_.Erase(pid);
          if (erased) {
            evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
            AccountEvictedDirDeltaLocked(dir_delta);
          }
          if (checkpoint_tracking_faultins_) {
            checkpoint_faulted_pids_.push_back(pid);
          }
          if (uit != uncommitted_spills_.end()) {
            seg_to_drop = uit->second;
            uncommitted_spills_.erase(uit);
            uncommitted_spill_faults_.fetch_add(1, std::memory_order_relaxed);
          }
          max_page_id_ = std::max(max_page_id_, pid);
          if (has_committed_disk) {
            AdvanceCommittedMaxPageId(pid);
          }
          shard.blocks[pid] = fresh;
          NotePageTouchedLocked(shard, *fresh);
          AccountPageMemoryLocked(*fresh);
        }
      }
    }
    if (retry_stale_overlay) {
      continue;
    }
    DropUncommittedSpillSegment(seg_to_drop);
    return fresh;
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
  if (resident_bytes_.load(std::memory_order_relaxed) <=
      EffectiveBufferPoolLimit()) {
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
      const size_t before = resident_bytes_.load(std::memory_order_relaxed);
      if (before > 0) {
        const size_t target = before > rem ? before - rem : 0;
        // A try-lock miss returns kSuccess (nothing to report), but real
        // I/O/WAL failures must not be silently dropped just because the
        // reclaimed byte count is measured from resident_bytes_ below.
        const Status evict_status = EvictBatch(target, /*try_locks_only=*/true);
        if (evict_status != Status::kSuccess) {
          LOG(WARN) << "TryEvictForReclaim: EvictBatch(" << target
                    << " bytes) failed: " << evict_status;
        }
        const size_t after = resident_bytes_.load(std::memory_order_relaxed);
        if (before > after) {
          freed_total += (before - after);
        }
      }
    }
  } catch (...) {
    // This reclaim path is noexcept and may run while memory is tight; an
    // allocation failure in EvictBatch or diagnostics must degrade cleanly
    // rather than calling std::terminate.
  }
  // NOLINTEND(bugprone-empty-catch)
  return freed_total;
}

Status PageManager::EvictBatch(size_t target_bytes, bool try_locks_only) {
  std::unique_lock<std::mutex> evict_lk(eviction_mu_, std::try_to_lock);
  if (!evict_lk.owns_lock()) {
    return Status::kSuccess;
  }
  auto requeue_page_locked = [&](BlockShard& shard, Page& p) {
    if (p.Type() == PageType::kRowPage && !p.IsEvicted() &&
        !p.in_eviction_queue_) {
      // Push directly under shard.mu without taking Page::Latch(); the
      // consumer re-validates type/evicted/stub after taking the latch.
      p.in_eviction_queue_ = true;
      shard.eviction_fifo.push_back(p.PageID());
    }
  };
  if (!deferred_eviction_pids_.empty()) {
    uint64_t failed_shard_mask = 0;
    for (auto it = deferred_eviction_pids_.begin();
         it != deferred_eviction_pids_.end();) {
      const page_id_t pid = *it;
      const size_t s_idx = BlockShardIndex(pid);
      if (try_locks_only &&
          ((failed_shard_mask & (uint64_t{1} << s_idx)) != 0)) {
        ++it;
        continue;
      }
      bool locked = false;
      {
        BlockShard& shard = block_shards_[s_idx];
        std::unique_lock<std::mutex> lk(shard.mu, std::defer_lock);
        locked = try_locks_only ? lk.try_lock() : (lk.lock(), true);
        if (locked) {
          if (auto bit = shard.blocks.find(pid);
              bit != shard.blocks.end() && bit->second != nullptr) {
            requeue_page_locked(shard, *bit->second);
          }
        }
      }
      if (!locked) {
        failed_shard_mask |= (uint64_t{1} << s_idx);
        ++it;
        continue;
      }
      it = deferred_eviction_pids_.erase(it);
    }
  }
  struct DirtyCandidate {
    std::shared_ptr<Page> page;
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
    std::string live_overlay;
    uint64_t uncommitted_seg_id{kInvalidSpillSegmentId};
    bool spill_failed{false};
  };

  for (const bool allow_uncommitted : {false, true}) {
    if (allow_uncommitted &&
        (try_locks_only ||
         resident_bytes_.load(std::memory_order_relaxed) <= target_bytes)) {
      break;
    }
    size_t passes = 0;
    while (resident_bytes_.load(std::memory_order_relaxed) > target_bytes &&
           passes < 3) {
      ++passes;
      std::vector<std::shared_ptr<Page>> batch_pages;
      {
        size_t scanned_bytes = 0;
        for (size_t s_step = 0; s_step < kNumBlockShards &&
                                (scanned_bytes < kEvictionBatchTargetBytes ||
                                 batch_pages.size() < 64);
             ++s_step) {
          const size_t s_idx =
              (eviction_shard_cursor_ + s_step) & kBlockShardMask;
          BlockShard& shard = block_shards_[s_idx];
          std::unique_lock<std::mutex> lk(shard.mu, std::defer_lock);
          if (try_locks_only) {
            if (!lk.try_lock()) {
              continue;
            }
          } else {
            lk.lock();
          }
          const size_t qlen = shard.eviction_fifo.size();
          size_t inspected = 0;
          while (inspected < qlen &&
                 (scanned_bytes < kEvictionBatchTargetBytes ||
                  batch_pages.size() < 64)) {
            const page_id_t pid = shard.eviction_fifo.front();
            shard.eviction_fifo.pop_front();
            ++inspected;
            auto it = shard.blocks.find(pid);
            if (it == shard.blocks.end() || it->second == nullptr ||
                it->second->Type() != PageType::kRowPage ||
                it->second->IsEvicted()) {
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
      }
      if (batch_pages.empty()) {
        break;
      }

      std::string io_buf;
      std::vector<DirtyCandidate> dirty_items;
      dirty_items.reserve(batch_pages.size());
      std::vector<std::shared_ptr<Page>> retry_later;
      lsn_t max_batch_lsn = 0;
      size_t clean_evicted_bytes = 0;
      bool any_committed_io = false;

      size_t batch_idx = 0;
      for (; batch_idx < batch_pages.size(); ++batch_idx) {
        std::shared_ptr<Page> page_sp = batch_pages[batch_idx];
        const page_id_t pid = page_sp->PageID();
        BlockShard& shard = BlockShardFor(pid);
        // Acquire Page::Latch() BEFORE shard.mu (docs/lock_order.md) to
        // never invert lock order with callers holding a PageRef.
        std::unique_lock<std::shared_mutex> page_lk(*page_sp->Latch(),
                                                    std::try_to_lock);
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
        bool disk_dirty = false;
        uint64_t disk_offset = RowPage::kInvalidDiskOffset;
        uint32_t disk_length = 0;
        uint32_t disk_file_gen = 0;
        {
          // Snapshot RowPage::disk_* under Page::Latch() -> shard.mu
          // (docs/lock_order.md) to synchronize with WriteFuzzyCheckpoint,
          // which updates rp.disk_* under shard.mu.
          std::unique_lock<std::mutex> lk(shard.mu, std::defer_lock);
          if (try_locks_only) {
            if (!lk.try_lock()) {
              retry_later.push_back(std::move(page_sp));
              continue;
            }
          } else {
            lk.lock();
          }
          disk_dirty = rp.disk_dirty_;
          disk_offset = rp.disk_offset_;
          disk_length = rp.disk_length_;
          disk_file_gen = rp.disk_file_gen_;
          if (clean_match && !disk_dirty &&
              disk_offset != RowPage::kInvalidDiskOffset) {
            // Check generation liveness in strict lock order
            // Page::Latch() -> shard.mu -> blocks_meta_mu_ -> blocks_file_mu_.
            std::unique_lock<std::mutex> meta_lk(blocks_meta_mu_,
                                                 std::defer_lock);
            if (try_locks_only) {
              if (!meta_lk.try_lock()) {
                retry_later.push_back(std::move(page_sp));
                continue;
              }
            } else {
              meta_lk.lock();
            }
            bool gen_check_contended = false;
            bool gen_alive = false;
            if (try_locks_only) {
              std::unique_lock<std::mutex> blk_lk(blocks_file_mu_,
                                                  std::try_to_lock);
              if (!blk_lk.owns_lock()) {
                gen_check_contended = true;
              } else {
                gen_alive = (active_block_file_ != nullptr &&
                             active_block_file_->generation == disk_file_gen) ||
                            retained_block_files_.contains(disk_file_gen);
              }
            } else {
              gen_alive = (GetBlockFileHandle(disk_file_gen) != nullptr);
            }
            if (gen_check_contended) {
              retry_later.push_back(std::move(page_sp));
              continue;
            }
            if (gen_alive) {
              auto cur_it = shard.blocks.find(pid);
              if (cur_it != shard.blocks.end() && cur_it->second == page_sp &&
                  page_sp->Type() == PageType::kRowPage && !rp.evicted_ &&
                  !rp.IsColumnarStub()) {
                const size_t before_b = page_sp->accounted_bytes_;
                const EvictedPageDesc desc{
                    .disk_offset = disk_offset,
                    .disk_length = disk_length,
                    .file_gen = disk_file_gen,
                };
                rp.EvictPayloadsLocked();
                page_sp->SetEvicted(true);
                ReleasePageMemoryOnEraseLocked(*page_sp);
                AccountEvictedDirDeltaLocked(evicted_pages_.Set(pid, desc));
                evicted_page_count_.fetch_add(1, std::memory_order_relaxed);
                shard.blocks.erase(cur_it);
                clean_evicted_bytes += before_b;
              }
              continue;
            }
            rp.disk_dirty_ = true;
            rp.disk_offset_ = RowPage::kInvalidDiskOffset;
            rp.disk_length_ = 0;
            rp.disk_file_gen_ = 0;
            disk_dirty = true;
            disk_offset = RowPage::kInvalidDiskOffset;
            disk_length = 0;
            disk_file_gen = 0;
          }
        }
        if (try_locks_only) {
          retry_later.push_back(std::move(page_sp));
          continue;
        }
        DirtyCandidate cand;
        cand.pid = pid;
        cand.seq = rp.committed_seq_;
        cand.live_seq = rp.live_seq_;
        cand.committed_allocated = rp.committed_allocated_;
        cand.existing_desc = EvictedPageDesc{
            .disk_offset = disk_offset,
            .disk_length = disk_length,
            .file_gen = disk_file_gen,
        };
        if (rp.committed_allocated_ &&
            (disk_dirty || disk_offset == RowPage::kInvalidDiskOffset)) {
          const size_t rec_start = io_buf.size();
          uint32_t rec_len = 0;
          lsn_t rec_max_lsn = 0;
          AppendCommittedBlockRecord(pid, rp, &io_buf, &rec_len, nullptr,
                                     &rec_max_lsn);
          max_batch_lsn = std::max(max_batch_lsn, rec_max_lsn);
          cand.has_committed_io = true;
          cand.max_lsn = rec_max_lsn;
          cand.length = rec_len;
          cand.buf_offset = rec_start;
          any_committed_io = true;
        }
        if (!clean_match) {
          cand.has_uncommitted = true;
          EncodeUncommittedOverlay(rp, &cand.live_overlay);
        }
        cand.page = std::move(page_sp);
        dirty_items.push_back(std::move(cand));
      }

      if (!retry_later.empty() || batch_idx < batch_pages.size()) {
        auto requeue_one = [&](const std::shared_ptr<Page>& sp) {
          const page_id_t pid = sp->PageID();
          BlockShard& shard = BlockShardFor(pid);
          std::unique_lock<std::mutex> lk(shard.mu, std::defer_lock);
          const bool locked =
              try_locks_only ? lk.try_lock() : (lk.lock(), true);
          if (locked) {
            if (auto it = shard.blocks.find(pid);
                it != shard.blocks.end() && it->second.get() == sp.get()) {
              requeue_page_locked(shard, *sp);
            }
          } else {
            // Record under eviction_mu_ (already held) so the next EvictBatch
            // restores pid into shard.eviction_fifo without blocking here.
            deferred_eviction_pids_.insert(pid);
          }
        };
        for (const auto& sp : retry_later) {
          requeue_one(sp);
        }
        for (size_t i = batch_idx; i < batch_pages.size(); ++i) {
          requeue_one(batch_pages[i]);
        }
      }

      if (!dirty_items.empty()) {
        auto requeue_dirty_items = [&] {
          for (const DirtyCandidate& item : dirty_items) {
            BlockShard& shard = BlockShardFor(item.pid);
            std::scoped_lock lk(shard.mu);
            if (auto it = shard.blocks.find(item.pid);
                it != shard.blocks.end() && it->second != nullptr) {
              requeue_page_locked(shard, *it->second);
            }
          }
        };

        if (any_committed_io) {
          Status wait_st = WaitForDurableLSN(
              std::max(max_batch_lsn, ReflectedCommitDurableTarget()));
          if (wait_st != Status::kSuccess) {
            requeue_dirty_items();
            return wait_st;
          }
        }
        for (DirtyCandidate& item : dirty_items) {
          if (!item.has_uncommitted) {
            continue;
          }
          std::shared_ptr<SpillStore> sp_store =
              GetOrCreateUncommittedSpillStore();
          StatusOr<SpillSegmentId> allocated = sp_store->AllocateSegment();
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

        auto drop_all_pending_spills = [&] {
          for (DirtyCandidate& item : dirty_items) {
            if (item.uncommitted_seg_id != kInvalidSpillSegmentId) {
              DropUncommittedSpillSegment(item.uncommitted_seg_id);
              item.uncommitted_seg_id = kInvalidSpillSegmentId;
            }
          }
          requeue_dirty_items();
        };

        uint64_t write_base = 0;
        uint32_t write_gen = 0;
        if (any_committed_io) {
          std::scoped_lock blk_lk(blocks_file_mu_);
          Status open_st = OpenOrCreateBlocksFileLocked(blocks_generation_,
                                                        /*truncate=*/false);
          if (open_st != Status::kSuccess) {
            drop_all_pending_spills();
            return open_st;
          }
          write_base = blocks_append_offset_;
          write_gen = static_cast<uint32_t>(blocks_generation_);
          Status pw_st =
              PwriteAllFd(blocks_fd_, io_buf.data(), io_buf.size(), write_base);
          if (pw_st != Status::kSuccess) {
            drop_all_pending_spills();
            return pw_st;
          }
          if (platform::DataSync(blocks_fd_) != 0) {
            drop_all_pending_spills();
            return StatusError(
                StatusCode::kIOError,
                "fdatasync failed on blocks file: " +
                    std::string(::tinylamb::platform::StrError(errno)));
          }
          blocks_append_offset_ = write_base + io_buf.size();
        }

        for (DirtyCandidate& item : dirty_items) {
          BlockShard& shard = BlockShardFor(item.pid);
          if (item.spill_failed) {
            DropUncommittedSpillSegment(item.uncommitted_seg_id);
            item.uncommitted_seg_id = kInvalidSpillSegmentId;
            std::scoped_lock lk(shard.mu);
            if (shard.blocks.contains(item.pid)) {
              NotePageTouchedLocked(shard, *item.page);
            }
            continue;
          }
          bool dropped_in_race = false;
          {
            // Acquire Page::Latch() BEFORE shard.mu -> blocks_meta_mu_
            // (docs/lock_order.md).
            std::unique_lock<std::shared_mutex> page_lk(*item.page->Latch(),
                                                        std::try_to_lock);
            std::scoped_lock lk(shard.mu);
            if (!page_lk.owns_lock()) {
              if (auto it = shard.blocks.find(item.pid);
                  it != shard.blocks.end() && it->second == item.page) {
                requeue_page_locked(shard, *item.page);
              }
              dropped_in_race = true;
            } else {
              auto cur_it = shard.blocks.find(item.pid);
              if (cur_it == shard.blocks.end() ||
                  cur_it->second.get() != item.page.get()) {
                dropped_in_race = true;
              } else {
                RowPage& rp = item.page->body.row_page;
                const bool clean_ok = !item.has_uncommitted &&
                                      rp.committed_allocated_ &&
                                      rp.LiveEqualsCommittedLocked();
                const bool uncomm_ok =
                    item.has_uncommitted && rp.live_seq_ == item.live_seq;
                if (item.page->Type() != PageType::kRowPage || rp.evicted_ ||
                    rp.committed_seq_ != item.seq ||
                    (!clean_ok && !uncomm_ok)) {
                  NotePageTouchedLocked(shard, *item.page);
                  dropped_in_race = true;
                } else {
                  EvictedPageDesc desc{};
                  if (item.has_committed_io) {
                    desc = EvictedPageDesc{
                        .disk_offset = write_base + item.buf_offset,
                        .disk_length = item.length,
                        .file_gen = write_gen,
                    };
                    rp.disk_offset_ = desc.disk_offset;
                    rp.disk_length_ = desc.disk_length;
                    rp.disk_file_gen_ = desc.file_gen;
                    rp.disk_dirty_ = false;
                  } else if (item.committed_allocated) {
                    if (!rp.disk_dirty_ &&
                        rp.disk_offset_ != RowPage::kInvalidDiskOffset) {
                      desc = EvictedPageDesc{
                          .disk_offset = rp.disk_offset_,
                          .disk_length = rp.disk_length_,
                          .file_gen = rp.disk_file_gen_,
                      };
                    } else {
                      desc = item.existing_desc;
                    }
                  } else {
                    desc = EvictedPageDesc{
                        .disk_offset =
                            EvictedPageDesc::kUncommittedOnlyDiskOffset,
                        .disk_length = 0,
                        .file_gen = 0,
                    };
                  }
                  std::scoped_lock meta_lk(blocks_meta_mu_);
                  if (desc.HasCommittedDiskBlock() &&
                      GetBlockFileHandle(desc.file_gen) == nullptr) {
                    rp.disk_dirty_ = true;
                    NotePageTouchedLocked(shard, *item.page);
                    dropped_in_race = true;
                  } else {
                    if (item.has_uncommitted) {
                      uncommitted_spills_[item.pid] = item.uncommitted_seg_id;
                      uncommitted_spill_evictions_.fetch_add(
                          1, std::memory_order_relaxed);
                      item.uncommitted_seg_id = kInvalidSpillSegmentId;
                    }
                    rp.EvictPayloadsLocked();
                    item.page->SetEvicted(true);
                    ReleasePageMemoryOnEraseLocked(*item.page);
                    AccountEvictedDirDeltaLocked(
                        evicted_pages_.Set(item.pid, desc));
                    evicted_page_count_.fetch_add(1, std::memory_order_relaxed);
                    shard.blocks.erase(cur_it);
                  }
                }
              }
            }
          }
          if (dropped_in_race) {
            DropUncommittedSpillSegment(item.uncommitted_seg_id);
            item.uncommitted_seg_id = kInvalidSpillSegmentId;
          }
        }
      }
      if (dirty_items.empty() && clean_evicted_bytes == 0 &&
          retry_later.size() == batch_pages.size()) {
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
    platform::CloseFile(lock_fd_);
    lock_fd_ = -1;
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
  if (fit == recovery_destroy_floors_.end() || lsn > fit->second) {
    return false;  // NOLINT(readability-simplify-boolean-expr)
  }
  // A later committed destroy makes every earlier image of this page
  // obsolete, even when the checkpoint still contains its old incarnation.
  // In particular, DROP may already have removed a stub's backing TLCS file.
  // NOLINTNEXTLINE(readability-simplify-boolean-expr) explicit boolean result
  return true;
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
    const auto it = shard.blocks.find(pid);
    if (it == shard.blocks.end() || it->second == nullptr ||
        it->second->Type() != PageType::kRowPage) {
      return Status::kSuccess;
    }
    const RowPage& rp = it->second->body.row_page;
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
  max_committed_txn_id_.store(0, std::memory_order_release);
  unpersisted_committed_ops_.store(0, std::memory_order_relaxed);
  max_reflected_commit_end_.store(0, std::memory_order_release);
  std::scoped_lock evict_lk(eviction_mu_);
  lsm_cache_.Clear();
  {
    std::scoped_lock blk_lk(blocks_file_mu_);
    CloseBlocksFileLocked();
  }
  {
    std::scoped_lock lsm_lk(lsm_file_mu_);
    CloseLsmFileLocked();
    lsm_generation_ = 0;
  }
  {
    AllBlockShardsLock all_shards(block_shards_);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    ReleaseAllAccountedMemory();
    eviction_shard_cursor_ = 0;
    deferred_eviction_pids_.clear();
    evicted_page_count_.store(0, std::memory_order_relaxed);
    for (BlockShard& shard : block_shards_) {
      shard.blocks.clear();
      shard.eviction_fifo.clear();
    }
    uncommitted_spills_.clear();
    free_ids_.Clear();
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
    std::scoped_lock lk(trees_mu_);
    lsm_trees_.clear();
    ReleaseAllTreeMemoryLocked();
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
      auto it = shard.blocks.find(page_id);
      if (it != shard.blocks.end() && it->second != nullptr) {
        if (it->second->Type() != PageType::kRowPage) {
          cache_misses_.fetch_add(1, std::memory_order_relaxed);
          return Status::kNotExists;
        }
        cache_hits_.fetch_add(1, std::memory_order_relaxed);
        page_sp = it->second;
      } else {
        std::scoped_lock meta_lk(blocks_meta_mu_);
        if (const EvictedPageDesc* found = evicted_pages_.Find(page_id)) {
          cache_misses_.fetch_add(1, std::memory_order_relaxed);
          evicted_faultins_.fetch_add(1, std::memory_order_relaxed);
          ev_desc = *found;
        } else {
          cache_misses_.fetch_add(1, std::memory_order_relaxed);
          return Status::kNotExists;
        }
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
      // Refresh byte accounting / eviction FIFO under Page::Latch() ->
      // shard.mu (docs/lock_order.md); skip non-blockingly if contended.
      std::unique_lock<std::mutex> lk(shard.mu, std::try_to_lock);
      if (lk.owns_lock()) {
        if (auto it = shard.blocks.find(page_id); it != shard.blocks.end() &&
                                                  it->second == page_sp &&
                                                  !page_sp->IsEvicted()) {
          AccountPageMemoryLocked(*page_sp);
          NotePageTouchedLocked(shard, *page_sp);
        }
      }
      page_sp->MarkReferenced();
      return ref;
    }
    ref.PageUnlock();
  }
}

StatusOr<PageRef> PageManager::AllocateNewPage(Transaction& txn,
                                               PageType new_page_type) {
  // A recycled id may still be listed in a cached chain; see RowChainEpoch.
  struct EpochBump {
    explicit EpochBump(PageManager* p) : pm(p) {}
    EpochBump(const EpochBump&) = delete;
    EpochBump& operator=(const EpochBump&) = delete;
    EpochBump(EpochBump&&) = delete;
    EpochBump& operator=(EpochBump&&) = delete;
    ~EpochBump() { pm->NoteRowChainChange(); }
    PageManager* pm;
  } epoch_bump(this);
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
      while (free_ids_.TryPop(&pid)) {
        if (pid == 0) {
          continue;
        }
        if (evicted_pages_.Contains(pid)) {
          skipped_free_ids.push_back(pid);
          pid = 0;
          continue;
        }
        recycled = true;
        break;
      }
      if (pid == 0) {
        for (page_id_t skipped : skipped_free_ids) {
          free_ids_.Insert(skipped);
        }
        skipped_free_ids.clear();
        ASSIGN_OR_RETURN(page_id_t, fresh_pid, AllocateNextPageIdLocked());
        pid = fresh_pid;
      }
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
      for (page_id_t skipped : skipped_free_ids) {
        free_ids_.Insert(skipped);
      }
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
  // Hold the exclusive page latch (`initialized`) across PageInit and the
  // subsequent shard.mu publish so lock order is strictly Page::Latch() ->
  // shard.mu (docs/lock_order.md).
  {
    std::scoped_lock lk(shard.mu);
    if (page_sp->IsEvicted()) {
      evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
    }
    initialized->PageInit(pid, new_page_type);
    // PageInit resets generation-local state, but initialized still holds
    // the exclusive latch that is returned to the caller.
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
  struct EpochBump {
    explicit EpochBump(PageManager* p) : pm(p) {}
    EpochBump(const EpochBump&) = delete;
    EpochBump& operator=(const EpochBump&) = delete;
    EpochBump(EpochBump&&) = delete;
    EpochBump& operator=(EpochBump&&) = delete;
    ~EpochBump() { pm->NoteRowChainChange(); }
    PageManager* pm;
  } epoch_bump(this);
  const page_id_t pid = target->PageID();
  BlockShard& shard = BlockShardFor(pid);
  ASSIGN_OR_RETURN(lsn_t, lsn, txn.DestroyPageLog(pid));
  std::shared_ptr<Page> live_holder;
  while (true) {
    const bool caller_owns_page = target->IsExclusivelyOwnedByCurrentThread();
    std::unique_lock<std::shared_mutex> page_lk;
    if (!caller_owns_page) {
      page_lk = std::unique_lock(*target->Latch());
    }
    // Page::Latch() -> shard.mu -> blocks_meta_mu_ (docs/lock_order.md).
    std::scoped_lock lk(shard.mu);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    auto it = shard.blocks.find(pid);
    if (it != shard.blocks.end() && it->second != nullptr) {
      if (it->second.get() != target) {
        // |target| was evicted and reloaded into a replacement Page while the
        // caller dropped its latch; acquire the live Page's latch outside
        // shard.mu and retry.
        live_holder = it->second;
        target = live_holder.get();
        continue;
      }
      target->SetPageLSN(lsn);
      target->type_ = PageType::kUnknown;
      target->SetEvicted(false);
      target->body.row_page.ClearLiveState();
      AccountPageMemoryLocked(*target);
      pending_destroyed_pages_[txn.ID()].push_back(pid);
      break;
    }
    // |pid| was evicted into evicted_pages_ before DestroyPage ran: leave the
    // evicted descriptor intact for ApplyTransactionCommitRecord to retire once
    // on commit without touching detached |target| accounting.
    pending_destroyed_pages_[txn.ID()].push_back(pid);
    break;
  }
  return Status::kSuccess;
}

StatusOr<page_id_t> PageManager::AllocateNextPageIdLocked() {
  // UINT64_MAX is the invalid-page sentinel (RowPosition::IsValid() == false),
  // so max_page_id_ must never reach it on increment.
  if (max_page_id_ >= std::numeric_limits<page_id_t>::max() - 1) {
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

PageManager::ColumnarStubInstallGuard::ColumnarStubInstallGuard(
    ColumnarStubInstallGuard&& o) noexcept
    : pm_(std::exchange(o.pm_, nullptr)),
      stub_install_lk_(std::move(o.stub_install_lk_)),
      first_pid_(std::exchange(o.first_pid_, 0)),
      commit_lsn_(std::exchange(o.commit_lsn_, 0)),
      has_prev_table_tail_(std::exchange(o.has_prev_table_tail_, false)),
      prev_table_tail_(std::exchange(o.prev_table_tail_, 0)),
      old_pids_(std::move(o.old_pids_)),
      old_pages_(std::move(o.old_pages_)),
      evicted_descs_(std::move(o.evicted_descs_)),
      installed_pids_(std::move(o.installed_pids_)),
      added_pids_(std::move(o.added_pids_)),
      retired_old_pids_(std::move(o.retired_old_pids_)),
      retired_overlays_(std::move(o.retired_overlays_)),
      active_(std::exchange(o.active_, false)) {}

PageManager::ColumnarStubInstallGuard&
PageManager::ColumnarStubInstallGuard::operator=(
    ColumnarStubInstallGuard&& o) noexcept {
  if (this != &o) {
    if (active_) {
      std::ignore = Rollback();
    }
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
  return *this;
}

PageManager::ColumnarStubInstallGuard::~ColumnarStubInstallGuard() {
  if (active_) {
    std::ignore = Rollback();
  }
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
  old_pids_.clear();
  old_pages_.clear();
  evicted_descs_.clear();
  installed_pids_.clear();
  added_pids_.clear();
  retired_old_pids_.clear();
  retired_overlays_.clear();
  first_pid_ = 0;
  commit_lsn_ = 0;
  has_prev_table_tail_ = false;
  prev_table_tail_ = 0;
  pm_ = nullptr;
  active_ = false;
  if (stub_install_lk_.owns_lock()) {
    stub_install_lk_.unlock();
  }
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

      while (true) {
        std::vector<std::shared_ptr<Page>> stub_pages(installed_pids_.size());
        {
          AllBlockShardsLock all_shards(pm_->block_shards_);
          for (size_t i = 0; i < installed_pids_.size(); ++i) {
            const page_id_t pid = installed_pids_[i];
            auto& blocks = pm_->BlockShardFor(pid).blocks;
            if (auto it = blocks.find(pid); it != blocks.end()) {
              stub_pages[i] = it->second;
            }
          }
        }

        // Lock order (docs/lock_order.md): stub_install_mu_ -> Page::Latch()
        // -> block_shards_[0..63].mu -> blocks_meta_mu_.
        std::vector<std::pair<page_id_t, Page*>> to_lock;
        to_lock.reserve(installed_pids_.size());
        for (size_t i = 0; i < installed_pids_.size(); ++i) {
          if (stub_pages[i] != nullptr &&
              !stub_pages[i]->IsExclusivelyOwnedByCurrentThread()) {
            to_lock.emplace_back(installed_pids_[i], stub_pages[i].get());
          }
        }
        std::ranges::sort(to_lock, [](const auto& a, const auto& b) {
          return a.first < b.first;
        });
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
          for (size_t i = 0; i < installed_pids_.size(); ++i) {
            const page_id_t pid = installed_pids_[i];
            auto& blocks = pm_->BlockShardFor(pid).blocks;
            auto it = blocks.find(pid);
            const std::shared_ptr<Page> cur =
                (it != blocks.end()) ? it->second : nullptr;
            if (cur != stub_pages[i]) {
              retry = true;
              break;
            }
          }
          if (!retry) {
            for (const page_id_t pid : installed_pids_) {
              auto& blocks = pm_->BlockShardFor(pid).blocks;
              if (auto it = blocks.find(pid); it != blocks.end()) {
                if (it->second != nullptr) {
                  pm_->ReleasePageMemoryOnEraseLocked(*it->second);
                }
                blocks.erase(it);
              }
              if (const auto [erased, dir_delta] =
                      pm_->evicted_pages_.Erase(pid);
                  erased) {
                pm_->evicted_page_count_.fetch_sub(1,
                                                   std::memory_order_relaxed);
                pm_->AccountEvictedDirDeltaLocked(dir_delta);
              }
            }
            for (size_t i = 0; i < old_pids_.size(); ++i) {
              const page_id_t pid = old_pids_[i];
              if (old_pages_[i] != nullptr) {
                BlockShard& shard = pm_->BlockShardFor(pid);
                shard.blocks[pid] = old_pages_[i];
                old_pages_[i]->in_eviction_queue_ = false;
                pm_->NotePageTouchedLocked(shard, *old_pages_[i]);
              } else if (const auto evit = evicted_map.find(pid);
                         evit != evicted_map.end()) {
                BlockShard& shard = pm_->BlockShardFor(pid);
                if (auto bit = shard.blocks.find(pid);
                    bit != shard.blocks.end()) {
                  if (bit->second != nullptr) {
                    pm_->ReleasePageMemoryOnEraseLocked(*bit->second);
                  }
                  shard.blocks.erase(bit);
                }
                const ssize_t delta =
                    pm_->evicted_pages_.Set(pid, evit->second);
                pm_->evicted_page_count_.fetch_add(1,
                                                   std::memory_order_relaxed);
                pm_->AccountEvictedDirDeltaLocked(delta);
              }
            }
            for (const page_id_t pid : added_pids_) {
              pm_->free_ids_.Insert(pid);
            }
            for (const auto& [pid, seg_id] : retired_overlays_) {
              pm_->uncommitted_spills_[pid] = seg_id;
            }
            pm_->NoteRowChainChange();
          }
        }
        // Unlock stub_locks before stub_pages goes out of scope.
        stub_locks.clear();
        if (!retry) {
          break;
        }
      }

      {
        std::scoped_lock lk(pm_->table_tails_mu_);
        if (has_prev_table_tail_) {
          pm_->table_tails_[first_pid_] = prev_table_tail_;
        } else {
          pm_->table_tails_.erase(first_pid_);
        }
      }
    } catch (...) {
      result = StatusFromCurrentException("ColumnarStubInstallGuard::Rollback");
    }
  }

  old_pids_.clear();
  old_pages_.clear();
  evicted_descs_.clear();
  installed_pids_.clear();
  added_pids_.clear();
  retired_old_pids_.clear();
  retired_overlays_.clear();
  first_pid_ = 0;
  commit_lsn_ = 0;
  has_prev_table_tail_ = false;
  prev_table_tail_ = 0;
  pm_ = nullptr;
  active_ = false;
  if (stub_install_lk_.owns_lock()) {
    stub_install_lk_.unlock();
  }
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

  // Prevent a concurrent fuzzy checkpoint from straddling this chain rewrite
  // and emitting a mixed row-page/columnar-stub snapshot. Acquired strictly
  // before Page::Latch(), block_shards_, and blocks_meta_mu_, and moved into
  // the returned guard so the checkpoint exclusion spans until Commit/Rollback.
  std::unique_lock<std::shared_mutex> stub_install_lk(stub_install_mu_);

  std::vector<std::shared_ptr<Page>> old_pages(old_pids.size());
  {
    AllBlockShardsLock all_shards(block_shards_);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    for (size_t i = 0; i < old_pids.size(); ++i) {
      const page_id_t pid = old_pids[i];
      auto& blocks = BlockShardFor(pid).blocks;
      auto it = blocks.find(pid);
      if (it != blocks.end() && it->second != nullptr) {
        if (it->second->Type() != PageType::kRowPage) {
          return Status::kNotExists;
        }
        old_pages[i] = it->second;
      } else if (!evicted_pages_.Contains(pid) && i < target_count) {
        return Status::kNotExists;
      }
    }
  }
  // Acquire Page::Latch() BEFORE block_shards_ -> blocks_meta_mu_.
  std::vector<std::unique_lock<std::shared_mutex>> held_locks(old_pids.size());
  for (size_t i = 0; i < old_pages.size(); ++i) {
    if (old_pages[i] == nullptr ||
        old_pages[i]->IsExclusivelyOwnedByCurrentThread()) {
      continue;
    }
    std::unique_lock<std::shared_mutex> page_lk(*old_pages[i]->Latch(),
                                                std::try_to_lock);
    if (!page_lk.owns_lock()) {
      return Status::kConflicts;
    }
    held_locks[i] = std::move(page_lk);
  }
  {
    AllBlockShardsLock all_shards(block_shards_);
    std::scoped_lock meta_lk(blocks_meta_mu_);
    lsn_t max_chain_lsn = commit_lsn;
    for (size_t i = 0; i < old_pids.size(); ++i) {
      const page_id_t pid = old_pids[i];
      auto& blocks = BlockShardFor(pid).blocks;
      auto it = blocks.find(pid);
      if (old_pages[i] != nullptr) {
        if (it == blocks.end() || it->second != old_pages[i] ||
            old_pages[i]->Type() != PageType::kRowPage ||
            old_pages[i]->IsEvicted()) {
          return Status::kConflicts;
        }
        max_chain_lsn = std::max(max_chain_lsn, old_pages[i]->PageLSN());
        max_chain_lsn = std::max(
            max_chain_lsn, old_pages[i]->body.row_page.committed_max_lsn_);
      } else if ((it != blocks.end() && it->second != nullptr) ||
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
        if (candidate != 0 && candidate != kMetaPageId &&
            candidate != std::numeric_limits<page_id_t>::max() &&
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
        while (free_ids_.TryPop(&pid)) {
          if (pid != 0 && !used_pids.contains(pid) &&
              !BlockShardFor(pid).blocks.contains(pid) &&
              !evicted_pages_.Contains(pid)) {
            return_on_fail_ids.push_back(pid);
            break;
          }
          if (pid != 0) {
            skipped_free_ids.push_back(pid);
          }
          pid = 0;
        }
      }
      if (pid == 0) {
        StatusOr<page_id_t> fresh_or = AllocateNextPageIdLocked();
        if (!fresh_or.HasValue()) {
          for (page_id_t skipped : skipped_free_ids) {
            free_ids_.Insert(skipped);
          }
          for (page_id_t ret_id : return_on_fail_ids) {
            free_ids_.Insert(ret_id);
          }
          return fresh_or.GetStatus();
        }
        pid = fresh_or.Value();
        return_on_fail_ids.push_back(pid);
      }
      used_pids.insert(pid);
      pids.push_back(pid);
      added_pids.push_back(pid);
    }
    for (page_id_t skipped : skipped_free_ids) {
      free_ids_.Insert(skipped);
    }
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
          const auto [erased, dir_delta] = evicted_pages_.Erase(pid);
          if (erased) {
            evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
            AccountEvictedDirDeltaLocked(dir_delta);
          }
        }
      }
      RowPage& rp = stub_sp->body.row_page;
      rp.Initialize();
      rp.disk_offset_ = RowPage::kInvalidDiskOffset;
      rp.disk_length_ = 0;
      rp.disk_file_gen_ = 0;
      rp.disk_dirty_ = false;
      rp.prev_page_id_ = prev_pid;
      rp.next_page_id_ = next_pid;
      const uint32_t col_rows =
          block_row_counts.empty() ? 0U : block_row_counts[i];
      rp.columnar_row_count_ = col_rows;
      rp.committed_allocated_ = true;
      rp.committed_prev_page_id_ = prev_pid;
      rp.committed_next_page_id_ = next_pid;
      rp.committed_link_lsn_ = max_chain_lsn;
      rp.committed_max_lsn_ = max_chain_lsn;
      rp.committed_columnar_row_count_ = col_rows;
      stub_sp->SetPageLSN(max_chain_lsn);
      AccountPageMemoryLocked(*stub_sp);
      BlockShardFor(pid).blocks[pid] = std::move(stub_sp);
    }

    for (size_t j = target_count; j < old_pids.size(); ++j) {
      const page_id_t pid = old_pids[j];
      if (old_pages[j] != nullptr) {
        BlockShardFor(pid).blocks.erase(pid);
      } else if (const EvictedPageDesc* found = evicted_pages_.Find(pid);
                 found != nullptr) {
        evicted_descs.emplace_back(pid, *found);
        const auto [erased, dir_delta] = evicted_pages_.Erase(pid);
        if (erased) {
          evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
          AccountEvictedDirDeltaLocked(dir_delta);
        }
      }
      retired_old_pids.push_back(pid);
    }
    for (page_id_t pid : old_pids) {
      const auto it = uncommitted_spills_.find(pid);
      if (it != uncommitted_spills_.end()) {
        retired_overlays.emplace_back(pid, it->second);
        uncommitted_spills_.erase(it);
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
    auto it = shard.blocks.find(page_id);
    if (it == shard.blocks.end() || it->second == nullptr ||
        it->second->Type() != PageType::kRowPage) {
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
      auto it = shard.blocks.find(page_id);
      if (it == shard.blocks.end() || it->second == nullptr ||
          it->second->Type() != PageType::kRowPage) {
        return Status::kNotExists;
      }
      cur_sp = it->second;
    }
    const bool caller_owns_page = cur_sp->IsExclusivelyOwnedByCurrentThread();
    std::unique_lock<std::shared_mutex> page_lk;
    if (!caller_owns_page) {
      page_lk = std::unique_lock(*cur_sp->Latch());
    }
    std::scoped_lock lk(shard.mu);
    auto it = shard.blocks.find(page_id);
    if (it == shard.blocks.end() || it->second != cur_sp) {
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

Status PageManager::LsmInsert(Transaction& txn, page_id_t tree_id,
                              std::string_view key, std::string_view value) {
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = GetOrCreateTreeLocked(tree_id);
  }
  // P3834/386: the duplicate probe falls through to the LSM block cache and
  // pread()s `<db>.lsm` on a cold miss.  The old code held tree->mutex
  // EXCLUSIVE across that I/O, serializing every reader (LsmRead shares the
  // same probe under the shared latch) and every other writer behind one
  // cold block.  Probe under the SHARED latch and capture the tree's
  // mutation epoch, then revalidate under the exclusive latch before
  // logging/mutating.  An unchanged epoch proves no lookup-visible
  // transition happened in between; a changed one re-runs the probe there
  // (the contended path only).  A duplicate reported from the shared probe
  // is sound without revalidation: the conflict was real when observed, and
  // early rejection never invents one.
  bool found = false;
  uint64_t epoch = 0;
  {
    std::shared_lock tree_lk(tree->mutex);
    ASSIGN_OR_RETURN(bool, probe, LsmLookupLiveLocked(*tree, key, nullptr));
    found = probe;
    epoch = tree->next_generation;
  }
  if (found) {
    return Status::kDuplicates;
  }
  std::unique_lock tree_lk(tree->mutex);
  const bool prev_destroyed = tree->destroyed;
  const txn_id_t prev_destroyed_by_txn = tree->destroyed_by_txn;
  const uint64_t prev_generation = tree->next_generation;
  bool reopened_destroyed = false;
  if (tree->destroyed) {
    if (tree->destroyed_by_txn != 0 && tree->destroyed_by_txn != txn.ID()) {
      return Status::kConflicts;
    }
    tree->destroyed = false;
    tree->destroyed_by_txn = 0;
    ++tree->next_generation;
    reopened_destroyed = true;
  }
  auto restore_destroyed_on_error = [&]() {
    if (reopened_destroyed) {
      tree->destroyed = prev_destroyed;
      tree->destroyed_by_txn = prev_destroyed_by_txn;
      tree->next_generation = prev_generation;
    }
  };
  if (reopened_destroyed || tree->next_generation != epoch) {
    StatusOr<bool> probe_or = LsmLookupLiveLocked(*tree, key, nullptr);
    if (!probe_or.HasValue()) {
      restore_destroyed_on_error();
      return probe_or.GetStatus();
    }
    if (probe_or.Value()) {
      restore_destroyed_on_error();
      return Status::kDuplicates;
    }
  }
  StatusOr<lsn_t> lsn_or =
      txn.LsmPutLog(tree_id, key, value, {}, /*had_prev=*/false);
  if (!lsn_or.HasValue()) {
    restore_destroyed_on_error();
    return lsn_or.GetStatus();
  }
  const lsn_t lsn = lsn_or.Value();
  tree->MutateMemtableEntryLocked(key, [&](LsmTreeState::MemEntry& entry) {
    entry.value.assign(value.data(), value.size());
    entry.deleted = false;
    entry.generation = tree->next_generation++;
    entry.write_lsn = lsn;
    entry.uncommitted_owners.push_back(txn.ID());
  });
  ++tree->active_uncommitted_ops;
  AccountTreeMemoryLocked(*tree);
  return Status::kSuccess;
}

size_t PageManager::LsmUncommittedStateForTest(page_id_t tree_id) const {
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = FindTreeLocked(tree_id);
  }
  if (tree == nullptr) {
    return 0;
  }
  std::shared_lock tree_lk(tree->mutex);
  return tree->memtable.size() + tree->active_uncommitted_ops;
}

namespace {
// Live (not tombstoned) in the memtable or a committed/immutable overlay;
// sorted runs are not consulted. Requires the tree latch (either mode).
bool LiveInMemoryLocked(const LsmTreeState& tree, std::string_view key) {
  if (tree.destroyed) {
    return false;
  }
  if (auto it = tree.memtable.find(key); it != tree.memtable.end()) {
    return !it->second.deleted;
  }
  if (auto it = tree.committed_mem.find(key); it != tree.committed_mem.end()) {
    return !it->second.deleted;
  }
  if (auto it = tree.immutable_mem.find(key); it != tree.immutable_mem.end()) {
    return !it->second.deleted;
  }
  return false;
}
}  // namespace

Status PageManager::LsmInsertBatch(Transaction& txn, page_id_t tree_id,
                                   std::string_view suffix,
                                   const std::vector<std::string>& prefixes,
                                   size_t* inserted) {
  if (inserted != nullptr) {
    *inserted = 0;
  }
  if (prefixes.empty()) {
    return Status::kSuccess;
  }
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
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = GetOrCreateTreeLocked(tree_id);
  }
  // Same two-phase probe as LsmInsert, over the whole set: probe under the
  // shared latch, then re-probe under the exclusive latch only if a
  // lookup-visible transition happened in between.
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
      // Only the in-memory layers are consulted. Every batch key carries the
      // empty value, so writing a key that a sorted run already holds is an
      // idempotent overwrite (commit, abort and replay all leave the same
      // committed image), while probing every run per key would dominate
      // ingest cost.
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
  const bool prev_destroyed = tree->destroyed;
  const txn_id_t prev_destroyed_by_txn = tree->destroyed_by_txn;
  const uint64_t prev_generation = tree->next_generation;
  bool reopened_destroyed = false;
  if (tree->destroyed) {
    if (tree->destroyed_by_txn != 0 && tree->destroyed_by_txn != txn.ID()) {
      return Status::kConflicts;
    }
    tree->destroyed = false;
    tree->destroyed_by_txn = 0;
    ++tree->next_generation;
    reopened_destroyed = true;
  }
  auto restore_destroyed_on_error = [&]() {
    if (reopened_destroyed) {
      tree->destroyed = prev_destroyed;
      tree->destroyed_by_txn = prev_destroyed_by_txn;
      tree->next_generation = prev_generation;
    }
  };
  if (reopened_destroyed || tree->next_generation != epoch) {
    if (const Status reprobe = probe(); reprobe != Status::kSuccess) {
      restore_destroyed_on_error();
      return reprobe;
    }
  }
  if (fresh.empty()) {
    restore_destroyed_on_error();
    return Status::kSuccess;
  }
  StatusOr<lsn_t> lsn_or = txn.LsmPutBatchLog(tree_id, suffix, fresh);
  if (!lsn_or.HasValue()) {
    restore_destroyed_on_error();
    return lsn_or.GetStatus();
  }
  const lsn_t lsn = lsn_or.Value();
  for (const std::string& prefix : fresh) {
    full.assign(prefix);
    full.append(suffix);
    tree->MutateMemtableEntryLocked(full, [&](LsmTreeState::MemEntry& entry) {
      entry.value.clear();
      entry.deleted = false;
      entry.generation = tree->next_generation++;
      entry.write_lsn = lsn;
      entry.uncommitted_owners.push_back(txn.ID());
    });
    ++tree->active_uncommitted_ops;
  }
  AccountTreeMemoryLocked(*tree);
  if (inserted != nullptr) {
    *inserted = fresh.size();
  }
  return Status::kSuccess;
}

Status PageManager::LsmUpdate(Transaction& txn, page_id_t tree_id,
                              std::string_view key, std::string_view value) {
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = GetOrCreateTreeLocked(tree_id);
  }
  // P3834/386: two-phase probe (see LsmInsert).  The WAL record embeds the
  // pre-image, so after an epoch move the probe MUST be re-run under the
  // exclusive latch and the WAL written from the revalidated value; the
  // log stays inside the exclusive section exactly like the old code.
  std::string existing;
  uint64_t epoch = 0;
  {
    std::shared_lock tree_lk(tree->mutex);
    ASSIGN_OR_RETURN(bool, found, LsmLookupLiveLocked(*tree, key, &existing));
    if (!found) {
      return Status::kNotExists;
    }
    epoch = tree->next_generation;
  }
  std::unique_lock tree_lk(tree->mutex);
  if (tree->next_generation != epoch) {
    ASSIGN_OR_RETURN(bool, found, LsmLookupLiveLocked(*tree, key, &existing));
    if (!found) {
      return Status::kNotExists;
    }
  }
  ASSIGN_OR_RETURN(
      lsn_t, lsn,
      txn.LsmPutLog(tree_id, key, value, existing, /*had_prev=*/true));
  tree->MutateMemtableEntryLocked(key, [&](LsmTreeState::MemEntry& entry) {
    entry.value.assign(value.data(), value.size());
    entry.deleted = false;
    entry.generation = tree->next_generation++;
    entry.write_lsn = lsn;
    entry.uncommitted_owners.push_back(txn.ID());
  });
  ++tree->active_uncommitted_ops;
  AccountTreeMemoryLocked(*tree);
  return Status::kSuccess;
}

Status PageManager::LsmDelete(Transaction& txn, page_id_t tree_id,
                              std::string_view key) {
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = GetOrCreateTreeLocked(tree_id);
  }
  // P3834/386: two-phase probe; the WAL pre-image is written from the
  // revalidated value (see LsmUpdate).
  std::string existing;
  uint64_t epoch = 0;
  {
    std::shared_lock tree_lk(tree->mutex);
    ASSIGN_OR_RETURN(bool, found, LsmLookupLiveLocked(*tree, key, &existing));
    if (!found) {
      return Status::kNotExists;
    }
    epoch = tree->next_generation;
  }
  std::unique_lock tree_lk(tree->mutex);
  if (tree->next_generation != epoch) {
    ASSIGN_OR_RETURN(bool, found, LsmLookupLiveLocked(*tree, key, &existing));
    if (!found) {
      return Status::kNotExists;
    }
  }
  ASSIGN_OR_RETURN(lsn_t, lsn, txn.LsmDeleteLog(tree_id, key, existing));
  tree->MutateMemtableEntryLocked(key, [&](LsmTreeState::MemEntry& entry) {
    entry.value.clear();
    entry.deleted = true;
    entry.generation = tree->next_generation++;
    entry.write_lsn = lsn;
    entry.uncommitted_owners.push_back(txn.ID());
  });
  ++tree->active_uncommitted_ops;
  AccountTreeMemoryLocked(*tree);
  return Status::kSuccess;
}

StatusOr<std::string> PageManager::LsmRead(page_id_t tree_id,
                                           std::string_view key,
                                           const Transaction* reader) const {
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = FindTreeLocked(tree_id);
  }
  if (tree == nullptr) {
    cache_misses_.fetch_add(1, std::memory_order_relaxed);
    return Status::kNotExists;
  }
  std::shared_lock tree_lk(tree->mutex);
  const txn_id_t reader_id = reader != nullptr ? reader->ID() : 0;
  if (tree->DestroyVisibleTo(reader_id)) {
    cache_misses_.fetch_add(1, std::memory_order_relaxed);
    return Status::kNotExists;
  }
  // LsmRead is the live/head lookup (used by unique-index conflict detection
  // and resolve_head_ iterators; snapshot-filtered reads use
  // OpenLsmScanCursor / LsmIndex::ReadVisible). Callers need to see foreign
  // uncommitted entries so concurrent unique inserts wait on the writer's
  // write-intent instead of colliding immediately in LsmInsert.
  std::string value;
  bool touched_disk = false;
  ASSIGN_OR_RETURN(
      bool, found,
      LsmLookupLiveLocked(*tree, key, &value,
                          /*ignore_pending_destroy=*/true, &touched_disk));
  if (touched_disk) {
    cache_misses_.fetch_add(1, std::memory_order_relaxed);
  } else {
    cache_hits_.fetch_add(1, std::memory_order_relaxed);
  }
  if (!found) {
    return Status::kNotExists;
  }
  return value;
}

namespace {

// Copies the [begin, end]-bounded slice of a sorted LSM memory map into a
// flat snapshot vector. Both bounds are inclusive; an empty `end` is
// unbounded above. The snapshot is what lets a lazy scan cursor iterate
// without holding the tree latch.
template <typename EntryT>
void CopyLsmSnapshotRange(const std::map<std::string, EntryT, std::less<>>& src,
                          std::string_view begin, std::string_view end,
                          std::vector<std::pair<std::string, EntryT>>* out) {
  auto it = begin.empty() ? src.begin() : src.lower_bound(begin);
  for (; it != src.end(); ++it) {
    if (!end.empty() && end < it->first) {
      break;
    }
    out->emplace_back(it->first, it->second);
  }
}

// Lazy ascending range scan over one LSM-Tree's visible entries; implements
// LsmScanCursor (see page_lsm_store.hpp). PageManager::OpenLsmScanCursor
// snapshots the tree's committed memory overlays, run metadata and — after
// resolving foreign-owned uncommitted memtable keys — the memtable under the
// tree's shared latch, so later writes by any transaction cannot leak into
// the scan. Disk runs stream through per-run LsmRunCursors on a duplicated
// LSM file descriptor, which keeps the exact file generation the snapshot
// was taken from readable even across checkpoint-driven fd rotation.
//
// Emits strictly ascending unique keys, newest-source-wins value resolution,
// tombstones hidden, inclusive bounds.
class
    PageManagerLsmScanCursor final  // NOLINT(cppcoreguidelines-special-member-functions):
                                    // scope-owned cleanup.
    : public LsmScanCursor {
 public:
  using CommittedSnap =
      std::vector<std::pair<std::string, LsmTreeState::CommittedEntry>>;
  using MemSnap = std::vector<std::pair<std::string, LsmTreeState::MemEntry>>;

  PageManagerLsmScanCursor(int fd, std::mutex& file_mu, LsmBlockCache& cache,
                           size_t cache_limit, CommittedSnap committed,
                           CommittedSnap immutable, MemSnap memtable,
                           std::vector<std::unique_ptr<LsmSortedRun>> runs,
                           std::vector<uint32_t> run_first_blocks,
                           std::string begin, std::string end, bool ascending,
                           Status status)
      : fd_(fd),
        file_mu_(file_mu),
        cache_(cache),
        cache_limit_(cache_limit),
        committed_(std::move(committed)),
        immutable_(std::move(immutable)),
        memtable_(std::move(memtable)),
        runs_(std::move(runs)),
        run_first_blocks_(std::move(run_first_blocks)),
        begin_(std::move(begin)),
        end_(std::move(end)),
        ascending_(ascending),
        heap_(HeapCmp{ascending}),
        status_(std::move(status)) {
    run_cursors_.reserve(runs_.size());
    for (size_t i = 0; i < runs_.size(); ++i) {
      const auto& run = runs_[i];
      // runs_ elements are heap-allocated, so the blocks span and run->file
      // stay valid for the cursor's lifetime regardless of vector moves.
      const int run_fd = run->file ? run->file->fd : fd_.fd;
      run_cursors_.emplace_back(
          run_fd, file_mu_, cache_, run->run_id,
          std::span<const LsmRunBlockMeta>(run->blocks), cache_limit_,
          /*populate_cache=*/true,
          i < run_first_blocks_.size() ? run_first_blocks_[i] : 0);
    }
    SeedHeap();
  }

  ~PageManagerLsmScanCursor() override = default;

  bool Next(std::pair<std::string, std::string>* out) override {
    if (status_ != Status::kSuccess || out == nullptr) {
      return false;
    }
    while (!heap_.empty()) {
      const HeapItem top = heap_.top();
      heap_.pop();
      // `key`/`value` view the winner's source storage and stay valid until
      // AdvanceSource(top.src) runs; loser advances below touch only other
      // sources' storage.
      const std::string_view key = top.key;
      std::string_view value;
      bool deleted = true;
      CurrentPayload(top.src, &value, &deleted);
      const bool emit = !deleted;
      // Drain equal-key losers: `top` had the smallest src id (highest
      // precedence), so its payload is the one that survives — but every
      // duplicate source must still advance past this key.
      while (!heap_.empty() && heap_.top().key == key) {
        const HeapItem loser = heap_.top();
        heap_.pop();
        AdvanceSource(loser.src);
        if (status_ != Status::kSuccess) {
          return false;
        }
      }
      if (emit) {
        out->first.assign(key);
        out->second.assign(value);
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
    committed_pos_ = kExhausted;
    immutable_pos_ = kExhausted;
    memtable_pos_ = kExhausted;
    if (!begin_.empty() && key <= std::string_view(begin_)) {
      return false;
    }
    auto seek_map_before = [this, key](uint32_t src, size_t* pos,
                                       const auto& vec) {
      auto it = std::lower_bound(vec.begin(), vec.end(), key,
                                 [](const auto& entry, std::string_view k) {
                                   return entry.first < k;
                                 });
      if (it == vec.begin()) {
        *pos = kExhausted;
        return;
      }
      --it;
      *pos = static_cast<size_t>(std::distance(vec.begin(), it));
      heap_.push(
          HeapItem{.key = std::string_view(vec[*pos].first), .src = src});
    };
    seek_map_before(kSrcMemtable, &memtable_pos_, memtable_);
    seek_map_before(kSrcCommitted, &committed_pos_, committed_);
    seek_map_before(kSrcImmutable, &immutable_pos_, immutable_);

    const bool clamp_to_end = !end_.empty() && std::string_view(end_) < key;
    for (size_t i = 0; i < run_cursors_.size(); ++i) {
      Status st = clamp_to_end ? run_cursors_[i].SeekForPrev(end_)
                               : run_cursors_[i].SeekForPrev(key);
      if (st == Status::kSuccess && !clamp_to_end && run_cursors_[i].Valid() &&
          run_cursors_[i].Current().key == key) {
        st = run_cursors_[i].Prev();
      }
      if (st != Status::kSuccess) {
        status_ = st;
        return false;
      }
      if (run_cursors_[i].Valid()) {
        const std::string_view k = run_cursors_[i].Current().key;
        if (!BeforeBegin(k)) {
          heap_.push(HeapItem{.key = k, .src = RunSrc(i)});
        }
      }
    }
    return Next(out);
  }

  [[nodiscard]] Status status() const override { return status_; }

 private:
  static constexpr size_t kExhausted = std::numeric_limits<size_t>::max();
  // Source ids double as precedence ranks: lower wins a key tie, matching
  // the merged-map overwrite order memtable > committed_mem > immutable_mem
  // > runs(newest -> oldest).
  static constexpr uint32_t kSrcMemtable = 0;
  static constexpr uint32_t kSrcCommitted = 1;
  static constexpr uint32_t kSrcImmutable = 2;
  static constexpr uint32_t kSrcRunBase = 3;

  [[nodiscard]] uint32_t RunSrc(size_t run_index) const {
    // runs_ is ordered oldest -> newest; the newest run must win ties, so
    // it receives the smallest run src id.
    return kSrcRunBase + static_cast<uint32_t>(runs_.size() - 1 - run_index);
  }
  [[nodiscard]] size_t RunIndex(uint32_t src) const {
    return runs_.size() - 1 - static_cast<size_t>(src - kSrcRunBase);
  }
  [[nodiscard]] bool PastEnd(std::string_view k) const {
    return !end_.empty() && std::string_view(end_) < k;
  }
  [[nodiscard]] bool BeforeBegin(std::string_view k) const {
    return !begin_.empty() && k < std::string_view(begin_);
  }

  struct HeapItem {
    std::string_view key;
    uint32_t src;
  };
  struct HeapCmp {
    bool ascending{true};
    bool operator()(const HeapItem& a, const HeapItem& b) const {
      const int c = a.key.compare(b.key);
      if (c != 0) {
        return ascending ? (c > 0) : (c < 0);
      }
      return a.src > b.src;
    }
  };
  using Heap = std::priority_queue<HeapItem, std::vector<HeapItem>, HeapCmp>;

  void SeedHeap() {
    if (status_ != Status::kSuccess) {
      return;
    }
    auto seed_map = [this](uint32_t src, size_t* pos, const auto& vec) {
      if (vec.empty()) {
        *pos = kExhausted;
        return;
      }
      *pos = ascending_ ? 0 : (vec.size() - 1);
      heap_.push(
          HeapItem{.key = std::string_view(vec[*pos].first), .src = src});
    };
    seed_map(kSrcMemtable, &memtable_pos_, memtable_);
    seed_map(kSrcCommitted, &committed_pos_, committed_);
    seed_map(kSrcImmutable, &immutable_pos_, immutable_);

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
      if (run_cursors_[i].Valid()) {
        const std::string_view k = run_cursors_[i].Current().key;
        const bool in_bounds = ascending_ ? !PastEnd(k) : !BeforeBegin(k);
        if (in_bounds) {
          heap_.push(HeapItem{.key = k, .src = RunSrc(i)});
        }
      }
    }
  }

  template <typename EntryT>
  void AdvanceMapSource(
      uint32_t src, size_t* pos,
      const std::vector<std::pair<std::string, EntryT>>& vec) {
    if (*pos == kExhausted) {
      return;
    }
    if (ascending_) {
      ++(*pos);
      if (*pos < vec.size()) {
        heap_.push(
            HeapItem{.key = std::string_view(vec[*pos].first), .src = src});
      } else {
        *pos = kExhausted;
      }
      return;
    }
    if (*pos > 0) {
      --(*pos);
      heap_.push(
          HeapItem{.key = std::string_view(vec[*pos].first), .src = src});
    } else {
      *pos = kExhausted;
    }
  }

  void AdvanceSource(uint32_t src) {
    if (src == kSrcMemtable) {
      AdvanceMapSource(src, &memtable_pos_, memtable_);
      return;
    }
    if (src == kSrcCommitted) {
      AdvanceMapSource(src, &committed_pos_, committed_);
      return;
    }
    if (src == kSrcImmutable) {
      AdvanceMapSource(src, &immutable_pos_, immutable_);
      return;
    }
    const size_t ri = RunIndex(src);
    const Status st =
        ascending_ ? run_cursors_[ri].Next() : run_cursors_[ri].Prev();
    if (st != Status::kSuccess) {
      status_ = st;
      return;
    }
    if (run_cursors_[ri].Valid()) {
      const std::string_view k = run_cursors_[ri].Current().key;
      const bool in_bounds = ascending_ ? !PastEnd(k) : !BeforeBegin(k);
      if (in_bounds) {
        heap_.push(HeapItem{.key = k, .src = src});
      }
    }
  }

  void CurrentPayload(uint32_t src, std::string_view* value,
                      bool* deleted) const {
    if (src == kSrcMemtable) {
      const auto& e = memtable_[memtable_pos_].second;
      *value = e.value;
      *deleted = e.deleted;
      return;
    }
    if (src == kSrcCommitted) {
      const auto& e = committed_[committed_pos_].second;
      *value = e.value;
      *deleted = e.deleted;
      return;
    }
    if (src == kSrcImmutable) {
      const auto& e = immutable_[immutable_pos_].second;
      *value = e.value;
      *deleted = e.deleted;
      return;
    }
    const LsmRunEntry& e = run_cursors_[RunIndex(src)].Current();
    *value = e.value;
    *deleted = e.deleted;
  }

  // RAII wrapper so a constructor throw (e.g. run_cursors_.reserve / SeedHeap
  // OOM) still closes the duplicated LSM fd instead of leaking it.
  struct OwnedFd {
    int fd{-1};
    explicit OwnedFd(int f) noexcept : fd(f) {}
    OwnedFd(const OwnedFd&) = delete;
    OwnedFd& operator=(const OwnedFd&) = delete;
    OwnedFd(OwnedFd&&) = delete;
    OwnedFd& operator=(OwnedFd&&) = delete;
    ~OwnedFd() {
      if (fd >= 0) {
        platform::CloseFile(fd);
      }
    }
  };
  OwnedFd fd_;
  std::mutex& file_mu_;
  LsmBlockCache& cache_;
  size_t cache_limit_{0};
  CommittedSnap committed_;
  CommittedSnap immutable_;
  MemSnap memtable_;
  // Heap-allocated so LsmRunCursor block spans stay valid for the cursor's
  // whole lifetime.
  std::vector<std::unique_ptr<LsmSortedRun>> runs_;
  // Index of runs_[i]->blocks.front() in the run's own block list.
  std::vector<uint32_t> run_first_blocks_;
  std::vector<LsmRunCursor> run_cursors_;
  std::string begin_;
  std::string end_;
  bool ascending_{true};
  size_t committed_pos_{kExhausted};
  size_t immutable_pos_{kExhausted};
  size_t memtable_pos_{kExhausted};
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
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = FindTreeLocked(tree_id);
  }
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
    const std::vector<LsmRunBlockMeta>& blocks = run.blocks;
    // Blocks are ordered by last key; the first one whose last key reaches
    // `begin` is the first that can hold an entry of the range.
    const auto first = std::ranges::lower_bound(
        blocks, begin, std::less<>{},
        [](const LsmRunBlockMeta& meta) -> std::string_view {
          return meta.last_key;
        });
    for (auto it = first; it != blocks.end(); ++it) {
      const bool last = !end.empty() && std::string_view(it->last_key) >= end;
      const bool partial = it == first || last;
      total += partial ? (it->entry_count + 1) / 2 : it->entry_count;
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
  Cursor::CommittedSnap committed_snap;
  Cursor::CommittedSnap immutable_snap;
  Cursor::MemSnap memtable_snap;
  std::vector<std::unique_ptr<LsmSortedRun>> runs_snap;
  std::vector<uint32_t> run_first_blocks;
  int fd_copy = -1;
  Status status = Status::kSuccess;

  const bool degenerate = !begin.empty() && !end.empty() && end < begin;
  LsmTreeState* tree = nullptr;
  if (!degenerate) {
    {
      std::scoped_lock lk(trees_mu_);
      tree = FindTreeLocked(tree_id);
    }
  }
  if (tree != nullptr) {
    std::shared_lock tree_lk(tree->mutex);
    if (!tree->DestroyVisibleTo(reader_txn_id)) {
      // Snapshot only the in-range slice of each memory overlay; runs carry
      // only block fence metadata, never entry payloads.
      CopyLsmSnapshotRange(tree->committed_mem, begin, end, &committed_snap);
      CopyLsmSnapshotRange(tree->immutable_mem, begin, end, &immutable_snap);
      CopyLsmSnapshotRange(tree->memtable, begin, end, &memtable_snap);
      runs_snap.reserve(tree->runs.size());
      run_first_blocks.reserve(tree->runs.size());
      for (const LsmSortedRun& run : tree->runs) {
        // Copy only the blocks that can hold a key of [begin, end]: a run
        // of a large tree has thousands of fence keys, and copying them all
        // dominated short scans (search-index postings, 2026-12-06).
        auto first = run.blocks.begin();
        if (!begin.empty()) {
          first = std::ranges::lower_bound(
              run.blocks, begin, std::less<>{},
              [](const LsmRunBlockMeta& meta) -> std::string_view {
                return meta.last_key;
              });
        }
        auto last = run.blocks.end();
        if (!end.empty()) {
          last = std::ranges::lower_bound(
              first, run.blocks.end(), end, std::less<>{},
              [](const LsmRunBlockMeta& meta) -> std::string_view {
                return meta.last_key;
              });
          if (last != run.blocks.end()) {
            ++last;  // the block whose last key reaches `end` may hold it
          }
        }
        // Only the final fence can straddle the upper bound. Dropping it
        // preserves contiguous block IDs for the cursor and block cache.
        if (first == last) {
          continue;
        }
        if (!end.empty() && !(last - 1)->MayContainRange(begin, end)) {
          if (--last == first) {
            continue;
          }
        }
        auto slice = std::make_unique<LsmSortedRun>();
        slice->generation = run.generation;
        slice->run_id = run.run_id;
        slice->entry_count = run.entry_count;
        slice->has_tombstones = run.has_tombstones;
        slice->file = run.file;
        slice->blocks.assign(first, last);
        run_first_blocks.push_back(
            static_cast<uint32_t>(first - run.blocks.begin()));
        runs_snap.push_back(std::move(slice));
      }
      const bool needs_shared_fd = std::ranges::any_of(
          runs_snap, [](const auto& r) { return r->file == nullptr; });
      if (needs_shared_fd) {
        // Duplicate the LSM fd so the cursor keeps reading the file
        // generation this snapshot came from even if checkpoint rotation
        // later swaps or closes lsm_fd_.
        std::scoped_lock flk(lsm_file_mu_);
        if (lsm_fd_ >= 0) {
          fd_copy = platform::Dup(lsm_fd_);
        }
      }
      if (needs_shared_fd && fd_copy < 0) {
        status = StatusError(StatusCode::kIOError,
                             "failed to duplicate LSM file descriptor");
      } else {
        // Resolve foreign-owned uncommitted memtable keys in a single batch —
        // the same baseline + own-pending-writes computation the merged-map
        // path performed, at the same point in the scan's lifetime, without
        // rescanning the reader's WAL / staged records per key.
        struct ForeignBaseline {
          size_t memtable_idx{0};
          std::string value;
          bool deleted{true};
          bool found{false};
          bool has_own{false};
        };
        std::vector<std::string_view> foreign_keys;
        std::vector<ForeignBaseline> baselines;
        for (size_t idx = 0; idx < memtable_snap.size(); ++idx) {
          const auto& [key, me] = memtable_snap[idx];
          const auto& owners = me.uncommitted_owners;
          const bool has_foreign_uncommitted =
              reader_txn_id != 0 &&
              std::ranges::any_of(owners, [&](txn_id_t owner) {
                return owner != reader_txn_id;
              });
          if (!has_foreign_uncommitted) {
            continue;
          }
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
                const std::string_view key = foreign_keys[pos];
                const bool is_del = r.type == LogType::kLsmDelete;
                const bool before_del = !is_del && !r.lsm_had_prev;
                const std::string_view before_bytes =
                    before_del ? std::string_view{}
                               : std::string_view(r.undo_data);
                const std::string_view after_bytes =
                    is_del ? std::string_view{} : std::string_view(r.redo_data);
                if (!TryApplyIndexListDelta(key, before_bytes, before_del,
                                            after_bytes, is_del, &base.value,
                                            &base.deleted)) {
                  base.deleted = is_del;
                  base.value = is_del ? std::string() : r.redo_data;
                }
              });
          if (pending_st != Status::kSuccess) {
            status = pending_st;
          } else {
            for (ForeignBaseline& base : baselines) {
              auto& me = memtable_snap[base.memtable_idx].second;
              if (base.has_own || base.found) {
                me.value = std::move(base.value);
                me.deleted = base.deleted;
              } else {
                // No committed baseline and no own writes: the key stays
                // invisible, represented as a resolved tombstone.
                me.value.clear();
                me.deleted = true;
              }
              me.uncommitted_owners.clear();
            }
          }
        }
      }
    }
  }

  const bool has_disk_runs = std::ranges::any_of(
      runs_snap, [](const auto& r) { return r && !r->blocks.empty(); });
  if (tree == nullptr || has_disk_runs) {
    cache_misses_.fetch_add(1, std::memory_order_relaxed);
  } else {
    cache_hits_.fetch_add(1, std::memory_order_relaxed);
  }

  struct ScopedDupFd {
    int fd{-1};
    explicit ScopedDupFd(int f) noexcept : fd(f) {}
    ScopedDupFd(const ScopedDupFd&) = delete;
    ScopedDupFd& operator=(const ScopedDupFd&) = delete;
    ScopedDupFd(ScopedDupFd&&) = delete;
    ScopedDupFd& operator=(ScopedDupFd&&) = delete;
    ~ScopedDupFd() {
      if (fd >= 0) {
        platform::CloseFile(fd);
      }
    }
    int Release() noexcept { return std::exchange(fd, -1); }
  } scoped_fd(fd_copy);

  std::string begin_str(begin);
  std::string end_str(end);
  return std::unique_ptr<LsmScanCursor>(
      new Cursor(scoped_fd.Release(), lsm_file_mu_, lsm_cache_,
                 EffectiveLsmBlockCacheLimit(), std::move(committed_snap),
                 std::move(immutable_snap), std::move(memtable_snap),
                 std::move(runs_snap), std::move(run_first_blocks),
                 std::move(begin_str), std::move(end_str), ascending, status));
}

Status PageManager::LsmDestroy(Transaction& txn, page_id_t tree_id) {
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = FindTreeLocked(tree_id);
  }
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
  // What one kLsmPut commit per key would do, under one tree latch. Every key
  // is an empty-valued put with no pre-image, so the committed image is
  // "live, empty" whatever else committed on the key; only the in-memory
  // overlays are consulted for the newer committed LSN. A sorted run cannot
  // hold a different value for a key of a tree written by LsmInsertBatch
  // (see page_manager.hpp), so it is not probed per key.
  NoteCommitReflected(commit_lsn);
  const lsn_t rec_lsn =
      r.record_lsn == LogRecord::kUnknownRecordLsn ? commit_lsn : r.record_lsn;
  const std::vector<std::string> keys = r.LsmBatchKeys();
  if (keys.empty()) {
    return StatusError(StatusCode::kCorrupt, "malformed kLsmPutBatch record");
  }
  LsmTreeState* tree = nullptr;
  {
    std::scoped_lock lk(trees_mu_);
    tree = GetOrCreateTreeLocked(r.pid);
  }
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
  txn_id_t cur_max = max_committed_txn_id_.load(std::memory_order_relaxed);
  while (txn_id > cur_max && !max_committed_txn_id_.compare_exchange_weak(
                                 cur_max, txn_id, std::memory_order_release,
                                 std::memory_order_relaxed)) {
  }
}

Status PageManager::ApplyTransactionCommitRecord(
    txn_id_t txn_id, lsn_t commit_lsn, const LogRecord& r,
    TransactionCommitState* state) {
  if (r.type == LogType::kLsmPutBatch) {
    return ApplyLsmPutBatchCommit(txn_id, commit_lsn, r, state);
  }
  // Lock-order note: every switch case acquires Page::Latch() BEFORE
  // blocks_mu_ (docs/lock_order.md) and releases blocks_mu_ before faulting an
  // evicted page back in.
  NoteCommitReflected(commit_lsn);
  const lsn_t rec_lsn =
      r.record_lsn == LogRecord::kUnknownRecordLsn ? commit_lsn : r.record_lsn;
  auto with_committed_page = [&](page_id_t pid, bool track_max_pid,
                                 auto&& fn) -> Status {
    BlockShard& shard = BlockShardFor(pid);
    if (track_max_pid) {
      AdvanceCommittedMaxPageId(pid);
    }
    while (true) {
      std::shared_ptr<Page> page_sp;
      std::optional<EvictedPageDesc> ev_desc;
      {
        std::scoped_lock lk(shard.mu);
        auto it = shard.blocks.find(pid);
        if (it != shard.blocks.end() && it->second != nullptr) {
          page_sp = it->second;
        } else {
          std::scoped_lock meta_lk(blocks_meta_mu_);
          if (const EvictedPageDesc* found = evicted_pages_.Find(pid)) {
            ev_desc = *found;
          } else {
            return Status::kSuccess;
          }
        }
      }
      if (ev_desc.has_value()) {
        auto resident = EnsureEvictedPageResident(pid, *ev_desc);
        // Retry a transient read failure once; publication cannot skip a
        // committed WAL record when its page is temporarily unavailable.
        if (resident.GetStatus() == Status::kIOError) {
          resident = EnsureEvictedPageResident(pid, *ev_desc);
        }
        RETURN_IF_FAIL(resident.GetStatus());
        continue;
      }
      const bool caller_owns_page =
          page_sp->IsExclusivelyOwnedByCurrentThread();
      std::unique_lock<std::shared_mutex> page_lk;
      if (!caller_owns_page) {
        page_lk = std::unique_lock(*page_sp->Latch());
      }
      std::scoped_lock lk(shard.mu);
      auto it = shard.blocks.find(pid);
      if (it == shard.blocks.end() || it->second != page_sp) {
        continue;
      }
      fn(shard, *page_sp, caller_owns_page);
      return Status::kSuccess;
    }
  };
  switch (r.type) {
    case LogType::kValueChunk:
    case LogType::kValueSeal:
      return Status::kSuccess;
    case LogType::kSystemAllocPage: {
      RETURN_IF_FAIL(with_committed_page(
          r.pid, /*track_max_pid=*/true,
          [&](BlockShard& shard, Page& page, bool caller_owns_page) {
            if (page.Type() != PageType::kRowPage &&
                rec_lsn >= page.PageLSN()) {
              if (page.IsEvicted()) {
                evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
              }
              page.PageInit(r.pid, PageType::kRowPage);
              if (caller_owns_page) {
                page.SetExclusiveOwner(std::this_thread::get_id());
              }
              AccountPageMemoryLocked(page);
            }
            RowPage& rp = page.body.row_page;
            rp.committed_allocated_ = true;
            rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, rec_lsn);
            rp.disk_dirty_ = true;
            ++rp.committed_seq_;
            page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
            AccountPageMemoryLocked(page);
            NotePageTouchedLocked(shard, page);
          }));
      break;
    }
    case LogType::kSystemDestroyPage: {
      uint64_t seg_to_drop = kInvalidSpillSegmentId;
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        std::shared_ptr<Page> page_sp;
        {
          std::scoped_lock lk(shard.mu);
          auto it = shard.blocks.find(r.pid);
          if (it != shard.blocks.end() && it->second != nullptr) {
            page_sp = it->second;
          } else {
            std::scoped_lock meta_lk(blocks_meta_mu_);
            if (const auto [erased, dir_delta] = evicted_pages_.Erase(r.pid);
                erased) {
              evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
              AccountEvictedDirDeltaLocked(dir_delta);
            }
            if (const auto uit = uncommitted_spills_.find(r.pid);
                uit != uncommitted_spills_.end()) {
              seg_to_drop = uit->second;
              uncommitted_spills_.erase(uit);
            }
            break;
          }
        }
        const bool caller_owns_page =
            page_sp->IsExclusivelyOwnedByCurrentThread();
        std::unique_lock<std::shared_mutex> page_lk;
        if (!caller_owns_page) {
          page_lk = std::unique_lock(*page_sp->Latch());
        }
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        auto it = shard.blocks.find(r.pid);
        if (it != shard.blocks.end() && it->second != nullptr &&
            it->second != page_sp) {
          continue;
        }
        if (it != shard.blocks.end() && it->second == page_sp) {
          const bool was_evicted = page_sp->IsEvicted();
          RowPage& rp = page_sp->body.row_page;
          rp.ClearCommittedState(rec_lsn);
          page_sp->SetEvicted(false);
          if (was_evicted) {
            evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
          }
          page_sp->SetPageLSN(std::max(page_sp->PageLSN(), rec_lsn));
          AccountPageMemoryLocked(*page_sp);
        } else if (const auto [erased, dir_delta] = evicted_pages_.Erase(r.pid);
                   erased) {
          evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
          AccountEvictedDirDeltaLocked(dir_delta);
        }
        if (const auto uit = uncommitted_spills_.find(r.pid);
            uit != uncommitted_spills_.end()) {
          seg_to_drop = uit->second;
          uncommitted_spills_.erase(uit);
        }
        break;
      }
      DropUncommittedSpillSegment(seg_to_drop);
      break;
    }
    case LogType::kInsertRow:
    case LogType::kUpdateRow:
    case LogType::kCompensateUpdate: {
      RETURN_IF_FAIL(with_committed_page(
          r.pid, /*track_max_pid=*/true,
          [&](BlockShard& shard, Page& page, bool) {
            RowPage& rp = page.body.row_page;
            rp.ApplyCommittedSlot(r.slot, r.redo_data, rec_lsn);
            page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
            AccountPageMemoryLocked(page);
            NotePageTouchedLocked(shard, page);
          }));
      break;
    }
    case LogType::kDeleteRow: {
      RETURN_IF_FAIL(with_committed_page(
          r.pid, /*track_max_pid=*/false,
          [&](BlockShard& shard, Page& page, bool) {
            RowPage& rp = page.body.row_page;
            rp.ApplyCommittedSlot(r.slot, {}, rec_lsn);
            page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
            AccountPageMemoryLocked(page);
            NotePageTouchedLocked(shard, page);
          }));
      break;
    }
    case LogType::kSetRowPageNext: {
      RETURN_IF_FAIL(with_committed_page(
          r.pid, /*track_max_pid=*/false, [&](BlockShard&, Page& page, bool) {
            RowPage& rp = page.body.row_page;
            if (rec_lsn >= rp.committed_link_lsn_) {
              rp.committed_next_page_id_ = r.redo_pid;
              rp.committed_link_lsn_ = rec_lsn;
              rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, rec_lsn);
              rp.disk_dirty_ = true;
              ++rp.committed_seq_;
            }
            page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
          }));
      break;
    }
    case LogType::kSetRowPagePrev: {
      RETURN_IF_FAIL(with_committed_page(
          r.pid, /*track_max_pid=*/false, [&](BlockShard&, Page& page, bool) {
            RowPage& rp = page.body.row_page;
            if (rec_lsn >= rp.committed_link_lsn_) {
              rp.committed_prev_page_id_ = r.redo_pid;
              rp.committed_link_lsn_ = rec_lsn;
              rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, rec_lsn);
              rp.disk_dirty_ = true;
              ++rp.committed_seq_;
            }
            page.SetPageLSN(std::max(page.PageLSN(), rec_lsn));
          }));
      break;
    }
    case LogType::kLsmPut:
    case LogType::kLsmDelete: {
      const bool is_delete = r.type == LogType::kLsmDelete;
      LsmTreeState* tree = nullptr;
      {
        std::scoped_lock lk(trees_mu_);
        tree = GetOrCreateTreeLocked(r.pid);
      }
      bool applied_committed = false;
      {
        std::unique_lock tree_lk(tree->mutex);
        if (rec_lsn >= tree->committed_destroy_lsn) {
          applied_committed = true;
          if (!is_delete) {
            tree->committed_destroyed = false;
          }
          lsn_t existing_lsn = 0;
          std::string committed_val;
          ASSIGN_OR_RETURN(bool, committed_found,
                           LsmLookupCommittedLocked(
                               *tree, r.key, &committed_val, &existing_lsn));
          bool committed_del = !committed_found;
          const bool before_del = !is_delete && !r.lsm_had_prev;
          const std::string_view before_bytes =
              before_del ? std::string_view{} : std::string_view(r.undo_data);
          const std::string_view after_bytes =
              is_delete ? std::string_view{} : std::string_view(r.redo_data);
          // Multi-value index lists can be mutated concurrently by disjoint
          // transactions on the same secondary-index key; a later-logged
          // transaction may commit first and advance existing_lsn above an
          // earlier-logged transaction's rec_lsn. Always merge index-list
          // deltas regardless of existing_lsn so out-of-order commits neither
          // drop an insert nor leave a deleted RowPosition behind.
          if (TryApplyIndexListDelta(r.key, before_bytes, before_del,
                                     after_bytes, is_delete, &committed_val,
                                     &committed_del)) {
            tree->SetCommittedEntryLocked(
                r.key, LsmTreeState::CommittedEntry{
                           .value = std::move(committed_val),
                           .deleted = committed_del,
                           .committed_lsn = std::max(rec_lsn, existing_lsn),
                       });
          } else if (rec_lsn >= existing_lsn) {
            tree->SetCommittedEntryLocked(
                r.key, LsmTreeState::CommittedEntry{
                           .value = is_delete ? std::string() : r.redo_data,
                           .deleted = is_delete,
                           .committed_lsn = rec_lsn,
                       });
          }
        }
        tree->UpdateOrEraseMemtableEntryLocked(
            r.key, [&](LsmTreeState::MemEntry& me) {
              RemoveOneOwnerFromFront(&me.uncommitted_owners, txn_id);
              return !me.uncommitted_owners.empty();
            });
        if (tree->active_uncommitted_ops > 0) {
          --tree->active_uncommitted_ops;
        }
        AccountTreeMemoryLocked(*tree);
      }
      if (applied_committed && state != nullptr) {
        state->any_lsm_commit = true;
        state->last_lsm_tree = r.pid;
      }
      break;
    }
    case LogType::kLsmDestroy: {
      LsmTreeState* tree = nullptr;
      {
        std::scoped_lock lk(trees_mu_);
        tree = FindTreeLocked(r.pid);
      }
      if (tree != nullptr) {
        std::unique_lock tree_lk(tree->mutex);
        if (rec_lsn >= tree->committed_destroy_lsn) {
          ++tree->destroy_epoch;
          tree->committed_destroyed = true;
          tree->committed_destroy_lsn = rec_lsn;
          for (const LsmSortedRun& old_r : tree->runs) {
            lsm_cache_.InvalidateRun(old_r.run_id);
          }
          tree->ClearAllEntriesLocked();
        }
        if (tree->destroyed_by_txn == txn_id) {
          tree->destroyed_by_txn = 0;
        }
        if (tree->active_uncommitted_ops > 0) {
          --tree->active_uncommitted_ops;
        }
        AccountTreeMemoryLocked(*tree);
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
      if (resident_bytes_.load(std::memory_order_relaxed) >
          EffectiveBufferPoolLimit()) {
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
  if (resident_bytes_.load(std::memory_order_relaxed) >
      EffectiveBufferPoolLimit()) {
    MaybeEvictIfOverBudget(EffectiveBufferPoolLimit() * 7 / 8);
  }
  if (state.applied_count > 0) {
    const size_t ops = unpersisted_committed_ops_.fetch_add(
                           state.applied_count, std::memory_order_relaxed) +
                       state.applied_count;
    if (ops >= kCompactionPersistOpsThreshold) {
      unpersisted_committed_ops_.store(0, std::memory_order_relaxed);
      // Invoke the callback while holding compaction_cb_mu_: Stop() clears the
      // callback under the same lock, so once SetCompactionCallback({}) returns
      // no callback can be in flight against a partially torn-down owner.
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
    const Status s =
        ApplyTransactionCommitRecord(txn_id, commit_lsn, r, &state);
    if (s != Status::kSuccess) {
      FinishTransactionCommit(txn_id, state);
      return s;
    }
  }
  // max_committed_txn_id_ is the seed for the next transaction id (and for
  // recovery). Publish it only after every record applied: advancing it
  // first would make a partially applied commit permanently look committed.
  BeginTransactionCommit(txn_id);
  FinishTransactionCommit(txn_id, state);
  return Status::kSuccess;
}

void PageManager::BeginTransactionAbort(txn_id_t txn_id) {
  txn_id_t cur_max = max_committed_txn_id_.load(std::memory_order_relaxed);
  while (txn_id > cur_max && !max_committed_txn_id_.compare_exchange_weak(
                                 cur_max, txn_id, std::memory_order_release,
                                 std::memory_order_relaxed)) {
  }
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
  // Lock-order note: each switch case acquires Page::Latch() BEFORE
  // blocks_mu_ (docs/lock_order.md) and releases blocks_mu_ before faulting an
  // evicted page back in.
  // D2 (docs/design.md): only kNotExists is a benign no-op; corruption or I/O
  // errors during fault-in must surface rather than be swallowed.
  auto acquire_resident =
      [&](page_id_t pid) -> StatusOr<std::shared_ptr<Page>> {
    BlockShard& shard = BlockShardFor(pid);
    {
      std::scoped_lock lk(shard.mu);
      auto bit = shard.blocks.find(pid);
      if (bit != shard.blocks.end() && bit->second != nullptr) {
        return bit->second;
      }
    }
    const Status fault_status = EnsurePidResident(pid);
    if (fault_status == Status::kSuccess) {
      std::scoped_lock lk(shard.mu);
      auto bit = shard.blocks.find(pid);
      if (bit != shard.blocks.end()) {
        return bit->second;
      }
      return std::shared_ptr<Page>{};
    }
    if (fault_status.GetCode() == StatusCode::kNotExists) {
      return std::shared_ptr<Page>{};
    }
    return fault_status;
  };
  auto with_resident_page_locked = [&](page_id_t pid, auto&& fn) -> Status {
    BlockShard& shard = BlockShardFor(pid);
    while (true) {
      StatusOr<std::shared_ptr<Page>> p_or = acquire_resident(pid);
      if (!p_or.HasValue()) {
        return p_or.GetStatus();
      }
      std::shared_ptr<Page> p = p_or.MoveValue();
      if (p == nullptr) {
        return Status::kSuccess;
      }
      std::unique_lock<std::shared_mutex> page_lk;
      if (!p->IsExclusivelyOwnedByCurrentThread()) {
        page_lk = std::unique_lock(*p->Latch());
      }
      std::scoped_lock lk(shard.mu);
      auto bit = shard.blocks.find(pid);
      if (bit == shard.blocks.end() || bit->second != p || p->IsEvicted()) {
        continue;
      }
      fn(*p);
      return Status::kSuccess;
    }
  };
  switch (r.type) {
    case LogType::kValueChunk:
    case LogType::kValueSeal:
      return Status::kSuccess;
    case LogType::kInsertRow: {
      return with_resident_page_locked(r.pid, [&](Page& page) {
        // Aborting an INSERT must restore the empty slot it came from, not
        // DELETE a pre-existing row: DeleteRow records the removed row length
        // in hole_sizes_ as an undo reservation, leaving a phantom locked hole
        // that makes later inserts report kNoSpace on a full page.
        page.body.row_page.RestoreLiveSlot(r.slot, {});
      });
    }
    case LogType::kUpdateRow:
    case LogType::kDeleteRow: {
      return with_resident_page_locked(r.pid, [&](Page& page) {
        RestoreAbortedRow(page.body.row_page, r.slot, r.undo_data);
      });
    }
    case LogType::kSetRowPageNext: {
      const Status s = with_resident_page_locked(r.pid, [&](Page& page) {
        page.body.row_page.SetNextPageImpl(r.undo_pid);
        ++page.body.row_page.live_seq_;
      });
      if (s == Status::kSuccess) {
        NoteRowChainChange();
      }
      return s;
    }
    case LogType::kSetRowPagePrev: {
      const Status s = with_resident_page_locked(r.pid, [&](Page& page) {
        page.body.row_page.SetPrevPageImpl(r.undo_pid);
        ++page.body.row_page.live_seq_;
      });
      if (s == Status::kSuccess) {
        NoteRowChainChange();
      }
      return s;
    }
    case LogType::kSystemAllocPage: {
      uint64_t seg_to_drop = kInvalidSpillSegmentId;
      BlockShard& shard = BlockShardFor(r.pid);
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
            if (bit != shard.blocks.end() && bit->second != nullptr) {
              if (bit->second->IsEvicted()) {
                evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
              }
              ReleasePageMemoryOnEraseLocked(*bit->second);
              shard.blocks.erase(bit);
            } else if (const EvictedPageDesc* found =
                           evicted_pages_.Find(r.pid);
                       found != nullptr && !found->HasCommittedDiskBlock()) {
              const auto [erased, dir_delta] = evicted_pages_.Erase(r.pid);
              if (erased) {
                evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
                AccountEvictedDirDeltaLocked(dir_delta);
              }
            }
            if (const auto uit = uncommitted_spills_.find(r.pid);
                uit != uncommitted_spills_.end()) {
              seg_to_drop = uit->second;
              uncommitted_spills_.erase(uit);
            }
            free_ids_.Insert(r.pid);
            break;
          }
        }
        const bool caller_owns_page =
            page_sp->IsExclusivelyOwnedByCurrentThread();
        std::unique_lock<std::shared_mutex> page_lk;
        if (!caller_owns_page) {
          page_lk = std::unique_lock(*page_sp->Latch());
        }
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        auto bit = shard.blocks.find(r.pid);
        if (bit != shard.blocks.end() && bit->second != nullptr &&
            bit->second != page_sp) {
          continue;
        }
        if (bit != shard.blocks.end() && bit->second == page_sp) {
          if (page_sp->IsEvicted()) {
            evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
          }
          page_sp->PageInit(r.pid, PageType::kUnknown);
          if (caller_owns_page) {
            page_sp->SetExclusiveOwner(std::this_thread::get_id());
          }
          AccountPageMemoryLocked(*page_sp);
        } else if (const EvictedPageDesc* found = evicted_pages_.Find(r.pid);
                   found != nullptr && !found->HasCommittedDiskBlock()) {
          const auto [erased, dir_delta] = evicted_pages_.Erase(r.pid);
          if (erased) {
            evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
            AccountEvictedDirDeltaLocked(dir_delta);
          }
        }
        if (const auto uit = uncommitted_spills_.find(r.pid);
            uit != uncommitted_spills_.end()) {
          seg_to_drop = uit->second;
          uncommitted_spills_.erase(uit);
        }
        free_ids_.Insert(r.pid);
        break;
      }
      DropUncommittedSpillSegment(seg_to_drop);
      break;
    }
    case LogType::kSystemDestroyPage: {
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        StatusOr<std::shared_ptr<Page>> p_or = acquire_resident(r.pid);
        if (!p_or.HasValue()) {
          return p_or.GetStatus();
        }
        std::shared_ptr<Page> p = p_or.MoveValue();
        if (p == nullptr) {
          break;
        }
        std::unique_lock<std::shared_mutex> page_lk;
        if (!p->IsExclusivelyOwnedByCurrentThread()) {
          page_lk = std::unique_lock(*p->Latch());
        }
        std::scoped_lock lk(shard.mu);
        auto bit = shard.blocks.find(r.pid);
        if (bit == shard.blocks.end() || bit->second != p) {
          continue;
        }
        p->type_ = PageType::kRowPage;
        p->body.row_page.ResetLiveToCommitted();
        AccountPageMemoryLocked(*p);
        NotePageTouchedLocked(shard, *p);
        break;
      }
      break;
    }
    case LogType::kLsmPut:
    case LogType::kLsmDelete: {
      const bool is_delete = r.type == LogType::kLsmDelete;
      LsmTreeState* tree = nullptr;
      {
        std::scoped_lock lk(trees_mu_);
        tree = FindTreeLocked(r.pid);
      }
      if (tree != nullptr) {
        std::unique_lock tree_lk(tree->mutex);
        tree->UpdateOrEraseMemtableEntryLocked(
            r.key, [&](LsmTreeState::MemEntry& me) {
              RemoveOneOwnerFromBack(&me.uncommitted_owners, txn_id);
              if (me.uncommitted_owners.empty()) {
                return false;
              }
              const bool undo_del = !is_delete && !r.lsm_had_prev;
              const std::string_view redo_bytes =
                  is_delete ? std::string_view{}
                            : std::string_view(r.redo_data);
              const std::string_view undo_bytes =
                  undo_del ? std::string_view{} : std::string_view(r.undo_data);
              if (TryApplyIndexListDelta(r.key, redo_bytes, is_delete,
                                         undo_bytes, undo_del, &me.value,
                                         &me.deleted)) {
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
        if (tree->active_uncommitted_ops > 0) {
          --tree->active_uncommitted_ops;
        }
        AccountTreeMemoryLocked(*tree);
      }
      break;
    }
    case LogType::kLsmDestroy: {
      LsmTreeState* tree = nullptr;
      {
        std::scoped_lock lk(trees_mu_);
        tree = FindTreeLocked(r.pid);
      }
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

Status PageManager::WriteFuzzyCheckpoint(lsn_t replay_start_lsn) {
  // Hold shared across the fuzzy checkpoint scan + block emission so
  // ReplaceTableChainWithColumnarStubs cannot interleave between pid batches
  // and split a table chain into mixed row pages and columnar stubs.
  std::shared_lock<std::shared_mutex> stub_install_lk(stub_install_mu_);
  const size_t prior_unpersisted_ops =
      unpersisted_committed_ops_.exchange(0, std::memory_order_relaxed);
  ScopeExit restore_unpersisted_ops([&] {
    if (prior_unpersisted_ops > 0) {
      unpersisted_committed_ops_.fetch_add(prior_unpersisted_ops,
                                           std::memory_order_relaxed);
    }
  });
  const txn_id_t persisted_max_txn =
      max_committed_txn_id_.load(std::memory_order_acquire);

  // Lightweight streaming classification scan over blocks_ + evicted_pages_ in
  // bounded cursor steps (no whole-DB BlockMeta vector allocation).
  page_id_t max_pid_snap = 10;
  std::vector<std::pair<page_id_t, page_id_t>> free_ranges_snap;
  size_t total_inline_bytes = 0;
  bool any_evicted = false;
  lsn_t max_dirty_lsn = 0;
  uint64_t live_clean_disk_bytes = 0;
  size_t dirty_count = 0;
  size_t blocks_entry_count = 0;
  size_t evicted_entry_count = 0;

  {
    page_id_t evicted_cursor = 0;
    bool first_batch = true;
    std::vector<std::pair<page_id_t, EvictedPageDesc>> ev_chunk;
    while (true) {
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (first_batch) {
        first_batch = false;
        max_pid_snap =
            std::max(max_page_id_,
                     committed_max_page_id_.load(std::memory_order_acquire));
        const auto& ranges = free_ids_.Ranges();
        free_ranges_snap.assign(ranges.begin(), ranges.end());
        evicted_entry_count = evicted_pages_.Count();
      }
      evicted_pages_.NextBatchAfter(evicted_cursor, 1024, &ev_chunk);
      for (const auto& [pid, desc] : ev_chunk) {
        if (desc.HasCommittedDiskBlock()) {
          any_evicted = true;
          live_clean_disk_bytes += desc.disk_length;
        }
        evicted_cursor = pid;
      }
      if (ev_chunk.size() < 1024) {
        break;
      }
    }
    for (size_t s = 0; s < kNumBlockShards; ++s) {
      std::scoped_lock lk(block_shards_[s].mu);
      blocks_entry_count += block_shards_[s].blocks.size();
      for (const auto& [bpid, page_sp] : block_shards_[s].blocks) {
        (void)bpid;
        if (page_sp == nullptr) {
          continue;
        }
        const RowPage& rp = page_sp->body.row_page;
        if (!rp.committed_allocated_) {
          continue;
        }
        const bool is_stub = rp.committed_columnar_row_count_ != 0 &&
                             rp.CommittedPacked().empty();
        if (is_stub) {
          continue;
        }
        if (rp.evicted_) {
          any_evicted = true;
          live_clean_disk_bytes += rp.disk_length_;
          continue;
        }
        const PackedSlots& cp = rp.CommittedPacked();
        total_inline_bytes += (cp.size() * 12) + cp.blob.size();
        const bool needs_write =
            rp.disk_dirty_ || rp.disk_offset_ == RowPage::kInvalidDiskOffset;
        if (needs_write) {
          ++dirty_count;
          max_dirty_lsn = std::max(
              {max_dirty_lsn, rp.committed_link_lsn_, rp.committed_max_lsn_});
        } else {
          live_clean_disk_bytes += rp.disk_length_;
        }
      }
    }
  }
  (void)blocks_entry_count;
  (void)evicted_entry_count;

  // The blocks_mu_ classification loop has ended. checkpoint_io_mu_ ->
  // blocks_file_mu_ / trees_mu_ below are separate sequential scopes, and the
  // later emission blocks_mu_ scopes are entered with no companion-file lock
  // held, so no lock-order inversion is possible here (see lock_order.md).
  std::scoped_lock io_lk(checkpoint_io_mu_);
  if (lock_fd_ < 0) {
    return Status::kIOError;
  }

  bool has_open_blocks_file = false;
  uint64_t current_gen = 0;
  uint64_t current_blocks_size = 0;
  {
    std::scoped_lock blk_lk(blocks_file_mu_);
    has_open_blocks_file = blocks_fd_ >= 0;
    current_gen = blocks_generation_;
    current_blocks_size = blocks_append_offset_;
  }

  const bool use_disk_blocks =
      any_evicted || has_open_blocks_file ||
      total_inline_bytes > kInlineCheckpointThresholdBytes;
  // Once disk blocks are in use, the header must always advertise a blocks
  // file. The old classification `live_clean_disk_bytes == 0 && dirty_count ==
  // 0` was taken before emission; a commit during emission can mark a page
  // disk-dirty and make us emit kDiskBackedSlotTag with has_blocks_flag == 0,
  // which makes the just-written snapshot unloadable (and the cleanup below
  // deletes the blocks file that holds those records). Keeping the flag set
  // is conservative: an unused blocks file is harmless, a missing one is not.
  // Consequently a used blocks file is never dropped here, even if it ends
  // up empty after emission; the next checkpoint can still clean it up.
  const bool compacted_blocks =
      use_disk_blocks && has_open_blocks_file &&
      current_gen < std::numeric_limits<uint32_t>::max() &&
      current_blocks_size > (uint64_t{64} << 20) &&
      (live_clean_disk_bytes * 2 < current_blocks_size);
  const uint64_t target_blocks_gen =
      compacted_blocks ? (current_gen + 1) : current_gen;

  // WAL-before-data: the snapshot must not reach disk before the WAL
  // records of every committed page image it captures are durable. The
  // classification scan above runs after the caller's outer wait, so a
  // commit racing the scan can raise max_dirty_lsn past the durable point;
  // inline pages need the same re-wait the blocks-file path performs.
  max_dirty_lsn = std::max(max_dirty_lsn, ReflectedCommitDurableTarget());
  if (max_dirty_lsn > 0) {
    RETURN_IF_FAIL(WaitForDurableLSN(max_dirty_lsn));
  }

  // Snapshot and stream-compact LSM trees before serializing `.db.tmp`.
  struct TreeCkptState {
    page_id_t tree_id{0};
    LsmTreeState* tree{nullptr};
    uint8_t storage_mode{kLsmTreeStorageInline};
    std::vector<LsmSortedRun> snap_runs;
    uint64_t epoch_snap{0};
    bool frozen_immutable{false};
    bool reused_existing_run{false};
    uint64_t reused_file_gen{0};
    LsmSortedRun compacted_run;
    std::vector<LsmRunEntry> inline_entries;
  };

  std::vector<std::pair<page_id_t, LsmTreeState*>> raw_trees;
  {
    std::scoped_lock lk(trees_mu_);
    raw_trees.reserve(lsm_trees_.size());
    for (const auto& [tid, ptr] : lsm_trees_) {
      if (ptr != nullptr) {
        raw_trees.emplace_back(tid, ptr.get());
      }
    }
  }

  // Serialize flushes/compactions against this checkpoint's LSM window
  // (P411): acquire the guard *before* reading `any_lsm_runs`,
  // `total_lsm_inline_bytes`, and `lsm_generation_` so an in-flight flush
  // cannot open generation 1 (`lsm_generation_ == 0 -> 1`) after we already
  // computed `target_lsm_gen = 1` and cause us to truncate the live LSM file.
  LsmRotationGuard lsm_rotation(this);

  auto is_clean_reusable_tree_locked = [](const LsmTreeState& tree) -> bool {
    return !tree.dirty_since_checkpoint && !tree.committed_destroyed &&
           tree.committed_mem.empty() && tree.immutable_mem.empty() &&
           tree.runs.size() == 1 && !tree.runs[0].has_tombstones &&
           !tree.runs[0].blocks.empty() && tree.runs[0].file != nullptr &&
           tree.runs[0].file->generation > 0;
  };

  bool any_lsm_runs = false;
  bool any_dirty_lsm_tree = false;
  size_t total_lsm_inline_bytes = 0;
  std::unordered_map<uint64_t, uint64_t> clean_live_bytes_by_gen;
  for (auto [tid, t] : raw_trees) {
    (void)tid;
    std::shared_lock tlk(t->mutex);
    if (t->committed_destroyed && t->committed_mem.empty() &&
        t->immutable_mem.empty() && t->runs.empty()) {
      continue;
    }
    if (!t->runs.empty()) {
      any_lsm_runs = true;
    }
    total_lsm_inline_bytes += t->EstimateCommittedMemBytesLocked();
    for (const auto& [k, c] : t->immutable_mem) {
      total_lsm_inline_bytes += k.size() + c.value.size() + 64;
    }
    if (is_clean_reusable_tree_locked(*t)) {
      clean_live_bytes_by_gen[t->runs[0].file->generation] +=
          t->runs[0].DiskBytes();
    } else {
      any_dirty_lsm_tree = true;
    }
  }

  uint64_t current_lsm_gen = 0;
  bool has_active_lsm_file = false;
  {
    std::scoped_lock llk(lsm_file_mu_);
    current_lsm_gen = lsm_generation_;
    has_active_lsm_file = active_lsm_file_ != nullptr;
  }
  const bool use_lsm_disk =
      any_lsm_runs || total_lsm_inline_bytes > kInlineCheckpointThresholdBytes;

  // Decide which older `.lsm.<gen>` files are worth retaining vs reclaiming.
  // Any generation with < 25% live bytes (high dead space) or exceeding the
  // bounded retained-generation count is folded into `target_lsm_gen`.
  std::unordered_set<uint64_t> force_rewrite_gens;
  if (use_lsm_disk) {
    std::vector<uint64_t> healthy_gens;
    healthy_gens.reserve(clean_live_bytes_by_gen.size());
    for (const auto& [gen, live_bytes] : clean_live_bytes_by_gen) {
      std::error_code fsz_ec;
      const auto fsize = std::filesystem::file_size(LsmFilePath(gen), fsz_ec);
      if (fsz_ec || fsize == 0 || (live_bytes * 4 < fsize)) {
        force_rewrite_gens.insert(gen);
      } else {
        healthy_gens.push_back(gen);
      }
    }
    if (healthy_gens.size() > kMaxRetainedLsmGenerations) {
      std::ranges::sort(healthy_gens);
      const size_t excess = healthy_gens.size() - kMaxRetainedLsmGenerations;
      for (size_t i = 0; i < excess; ++i) {
        force_rewrite_gens.insert(healthy_gens[i]);
      }
    }
  }

  const bool need_initial_lsm_file =
      use_lsm_disk && (any_dirty_lsm_tree || !force_rewrite_gens.empty() ||
                       current_lsm_gen == 0 || !has_active_lsm_file);
  uint64_t target_lsm_gen =
      use_lsm_disk
          ? (need_initial_lsm_file ? (current_lsm_gen + 1) : current_lsm_gen)
          : 0;
  int compacted_lsm_fd = -1;
  std::mutex compacted_lsm_mu;
  uint64_t compacted_lsm_offset = 0;
  std::vector<TreeCkptState> tree_ckpts;
  tree_ckpts.reserve(raw_trees.size());
  size_t lsm_trees_rewritten = 0;
  size_t lsm_trees_skipped = 0;

  auto cleanup_compacted_lsm = [&]() {
    if (compacted_lsm_fd >= 0) {
      platform::CloseFile(compacted_lsm_fd);
      compacted_lsm_fd = -1;
      std::error_code ec;
      std::filesystem::remove(LsmFilePath(target_lsm_gen), ec);
    }
    for (TreeCkptState& tc : tree_ckpts) {
      if (tc.tree != nullptr && !tc.reused_existing_run &&
          (tc.storage_mode == kLsmTreeStorageDisk || tc.frozen_immutable ||
           tc.compacted_run.run_id != 0)) {
        std::unique_lock tlk(tc.tree->mutex);
        if (tc.frozen_immutable) {
          if (tc.tree->destroy_epoch == tc.epoch_snap) {
            tc.tree->RestoreImmutableToCommittedLocked();
          } else {
            tc.tree->ClearImmutableLocked();
          }
          tc.tree->flushing_immutable = false;
        }
        tc.frozen_immutable = false;
        tc.tree->compacting = false;
        AccountTreeMemoryLocked(*tc.tree);
      }
    }
  };
  bool checkpoint_committed = false;
  struct CheckpointCleanupGuard {
    std::function<void()> fn;
    explicit CheckpointCleanupGuard(std::function<void()> f)
        : fn(std::move(f)) {}
    CheckpointCleanupGuard(const CheckpointCleanupGuard&) = delete;
    CheckpointCleanupGuard& operator=(const CheckpointCleanupGuard&) = delete;
    CheckpointCleanupGuard(CheckpointCleanupGuard&&) = delete;
    CheckpointCleanupGuard& operator=(CheckpointCleanupGuard&&) = delete;
    ~CheckpointCleanupGuard() {
      if (fn) {
        fn();
      }
    }
  };
  CheckpointCleanupGuard lsm_cleanup_guard([&]() {
    if (!checkpoint_committed) {
      cleanup_compacted_lsm();
    }
  });

  auto ensure_compacted_lsm_open = [&]() -> Status {
    if (compacted_lsm_fd >= 0) {
      return Status::kSuccess;
    }
    target_lsm_gen = current_lsm_gen + 1;
    const std::string new_lsm_path = LsmFilePath(target_lsm_gen);
    compacted_lsm_fd =
        platform::OpenFile(new_lsm_path,
                           {.mode = platform::OpenMode::kReadWrite,
                            .create = true,
                            .truncate = true},
                           0644);
    if (compacted_lsm_fd < 0) {
      return StatusError(StatusCode::kIOError,
                         "open failed on compacted LSM file " + new_lsm_path +
                             ": " + ::tinylamb::platform::StrError(errno));
    }
    return Status::kSuccess;
  };

  if (need_initial_lsm_file) {
    RETURN_IF_FAIL(ensure_compacted_lsm_open());
  }

  for (auto [tid, t] : raw_trees) {
    TreeCkptState tc;
    tc.tree_id = tid;
    tc.tree = t;
    bool skip_clean_tree = false;
    {
      std::unique_lock tlk(t->mutex);
      if (t->committed_destroyed && t->committed_mem.empty() &&
          t->immutable_mem.empty() && t->runs.empty()) {
        continue;
      }
      if (!use_lsm_disk) {
        tc.storage_mode = kLsmTreeStorageInline;
        for (const auto& [k, c] : t->immutable_mem) {
          if (!c.deleted) {
            tc.inline_entries.push_back(LsmRunEntry{
                .key = k,
                .value = c.value,
                .deleted = false,
                .committed_lsn = c.committed_lsn,
            });
          }
        }
        for (const auto& [k, c] : t->committed_mem) {
          if (!c.deleted) {
            tc.inline_entries.push_back(LsmRunEntry{
                .key = k,
                .value = c.value,
                .deleted = false,
                .committed_lsn = c.committed_lsn,
            });
          }
        }
        if (!tc.inline_entries.empty()) {
          tree_ckpts.push_back(std::move(tc));
        }
        continue;
      }
      tc.storage_mode = kLsmTreeStorageDisk;
      // Never clobber an in-flight background compaction's ownership of
      // `compacting`: its completion handler would clear the checkpoint's
      // flag mid-window and a follow-on compaction could then rewrite the
      // run prefix under this checkpoint.  Wait it out instead (bounded by
      // the merge's IO), then take a fresh snapshot.
      while (t->compacting) {
        tlk.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        tlk.lock();
      }
      if (is_clean_reusable_tree_locked(*t) &&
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
      ++lsm_trees_skipped;
      tree_ckpts.push_back(std::move(tc));
      continue;
    }

    if (const Status open_st = ensure_compacted_lsm_open();
        open_st != Status::kSuccess) {
      tree_ckpts.push_back(std::move(tc));
      cleanup_compacted_lsm();
      return open_st;
    }

    std::vector<LsmRunSpec> specs;
    specs.reserve(tc.snap_runs.size());
    for (const LsmSortedRun& r : tc.snap_runs) {
      specs.push_back(LsmRunSpec{
          .run_id = r.run_id,
          .blocks = r.blocks,
          .fd = r.file ? r.file->fd : -1,
      });
    }
    std::vector<LsmRunBlockMeta> out_blocks;
    uint64_t out_entries = 0;
    bool out_tombs = false;
    Status merge_st = Status::kSuccess;
    {
      std::shared_lock read_lk(t->mutex);
      auto iit = t->immutable_mem.begin();
      auto cmit = t->committed_mem.begin();
      const auto iend = t->immutable_mem.end();
      const auto cmend = t->committed_mem.end();
      auto mem_producer = [&](LsmRunEntry* out) -> bool {
        const bool have_i = (iit != iend);
        const bool have_c = (!tc.frozen_immutable && cmit != cmend);
        if (!have_i && !have_c) {
          return false;
        }
        if (have_i && have_c) {
          const int c = iit->first.compare(cmit->first);
          if (c < 0) {
            out->key = iit->first;
            out->value = iit->second.value;
            out->deleted = iit->second.deleted;
            out->committed_lsn = iit->second.committed_lsn;
            ++iit;
          } else {
            if (c == 0) {
              ++iit;
            }
            out->key = cmit->first;
            out->value = cmit->second.value;
            out->deleted = cmit->second.deleted;
            out->committed_lsn = cmit->second.committed_lsn;
            ++cmit;
          }
          return true;
        }
        if (have_i) {
          out->key = iit->first;
          out->value = iit->second.value;
          out->deleted = iit->second.deleted;
          out->committed_lsn = iit->second.committed_lsn;
          ++iit;
          return true;
        }
        out->key = cmit->first;
        out->value = cmit->second.value;
        out->deleted = cmit->second.deleted;
        out->committed_lsn = cmit->second.committed_lsn;
        ++cmit;
        return true;
      };
      merge_st = MergeLsmSourcesToFd(
          lsm_fd_, lsm_file_mu_, compacted_lsm_fd, compacted_lsm_mu,
          &compacted_lsm_offset, lsm_cache_, specs, mem_producer,
          /*drop_tombstones=*/true, &out_blocks, &out_entries, &out_tombs);
    }
    if (merge_st != Status::kSuccess) {
      tree_ckpts.push_back(std::move(tc));
      cleanup_compacted_lsm();
      return merge_st;
    }
    tc.compacted_run = LsmSortedRun{
        .generation = target_lsm_gen,
        .run_id = next_lsm_run_id_.fetch_add(1, std::memory_order_relaxed),
        .entry_count = out_entries,
        .has_tombstones = out_tombs,
        .blocks = std::move(out_blocks),
        .file = nullptr,
    };
    ++lsm_trees_rewritten;
    tree_ckpts.push_back(std::move(tc));
  }

  if (compacted_lsm_fd >= 0 && platform::DataSync(compacted_lsm_fd) != 0) {
    const int err = errno;
    cleanup_compacted_lsm();
    return StatusError(StatusCode::kIOError,
                       "fdatasync failed on compacted lsm: " +
                           std::string(::tinylamb::platform::StrError(err)));
  }

  int compacted_fd = -1;
  std::string compacted_io_buf;
  uint64_t compacted_write_off = 0;
  auto close_compacted_on_err = [&]() {
    if (compacted_fd >= 0) {
      platform::CloseFile(compacted_fd);
      compacted_fd = -1;
      std::error_code ec;
      std::filesystem::remove(BlocksFilePath(target_blocks_gen), ec);
    }
  };
  CheckpointCleanupGuard blocks_cleanup_guard{[&]() {
    if (!checkpoint_committed) {
      close_compacted_on_err();
    }
  }};
  lsn_t unflushed_compacted_lsn = 0;
  auto flush_compacted_buf = [&]() -> Status {
    if (compacted_io_buf.empty()) {
      return Status::kSuccess;
    }
    if (unflushed_compacted_lsn > 0) {
      RETURN_IF_FAIL(WaitForDurableLSN(
          std::max(unflushed_compacted_lsn, ReflectedCommitDurableTarget())));
      unflushed_compacted_lsn = 0;
    }
    RETURN_IF_FAIL(PwriteAllFd(compacted_fd, compacted_io_buf.data(),
                               compacted_io_buf.size(), compacted_write_off));
    compacted_write_off += compacted_io_buf.size();
    compacted_io_buf.clear();
    return Status::kSuccess;
  };

  if (compacted_blocks) {
    const std::string new_path = BlocksFilePath(target_blocks_gen);
    compacted_fd = platform::OpenFile(new_path,
                                      {.mode = platform::OpenMode::kReadWrite,
                                       .create = true,
                                       .truncate = true},
                                      0644);
    if (compacted_fd < 0) {
      cleanup_compacted_lsm();
      return StatusError(
          StatusCode::kIOError,
          "open failed on compacted blocks " + new_path + ": " +
              std::string(::tinylamb::platform::StrError(errno)));
    }
    compacted_io_buf.reserve(kEvictionBatchTargetBytes);
  }

  const std::string tmp_path = db_name_ + ".tmp";
  int tmp_fd = platform::OpenFile(tmp_path,
                                  {.mode = platform::OpenMode::kReadWrite,
                                   .create = true,
                                   .truncate = true},
                                  0644);
  if (tmp_fd < 0) {
    close_compacted_on_err();
    cleanup_compacted_lsm();
    return StatusError(StatusCode::kIOError,
                       "open failed on checkpoint temp: " +
                           std::string(::tinylamb::platform::StrError(errno)));
  }
  CheckpointCleanupGuard tmp_cleanup_guard{[&]() {
    if (!checkpoint_committed && tmp_fd >= 0) {
      platform::CloseFile(tmp_fd);
      tmp_fd = -1;
      std::error_code ec;
      std::filesystem::remove(tmp_path, ec);
    }
  }};
  auto cleanup_tmp = [&](int& fd_to_close) {
    if (fd_to_close >= 0) {
      platform::CloseFile(fd_to_close);
      fd_to_close = -1;
    }
    std::error_code ec;
    std::filesystem::remove(tmp_path, ec);
    close_compacted_on_err();
    cleanup_compacted_lsm();
  };

  const uint32_t has_blocks_flag = use_disk_blocks ? 1U : 0U;
  const uint32_t has_lsm_flag = use_lsm_disk ? 1U : 0U;

  BufferedCheckpointWriter writer(tmp_fd);
  Status write_status = Status::kSuccess;
  write_status =
      writer.Append(kFuzzyCheckpointMagic.data(), kFuzzyCheckpointMagic.size());
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU32(kFuzzyCheckpointVersion);
  }
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU64(replay_start_lsn);
  }
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU64(persisted_max_txn);
  }
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU32(has_blocks_flag);
  }
  if (write_status == Status::kSuccess) {
    write_status =
        writer.AppendU64(has_blocks_flag != 0U ? target_blocks_gen : 0ULL);
  }
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU32(has_lsm_flag);
  }
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU64(target_lsm_gen);
  }
  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU64(max_pid_snap);
  }
  if (write_status == Status::kSuccess) {
    write_status =
        writer.AppendU32(static_cast<uint32_t>(free_ranges_snap.size()));
  }
  for (const auto& [lo, hi] : free_ranges_snap) {
    if (write_status != Status::kSuccess) {
      break;
    }
    write_status = writer.AppendU64(lo);
    if (write_status == Status::kSuccess) {
      write_status = writer.AppendU64(hi);
    }
  }
  free_ranges_snap.clear();

  // Stream pages in bounded batches of up to 256 ascending page IDs.
  struct BatchItem {
    page_id_t pid{0};
    bool is_evicted{false};
    EvictedPageDesc ev_desc{};
    std::shared_ptr<Page> page;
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

  page_id_t page_cursor = 0;
  std::vector<BatchItem> batch;
  std::vector<std::pair<page_id_t, EvictedPageDesc>> ev_batch;
  std::string inline_page;
  batch.reserve(kCheckpointPageBatchSize);
  // Pages can turn dirty after the classification scan, so batches may
  // persist records whose LSNs exceed the scan-time `max_dirty_lsn` — or
  // write to blocks_fd_ at all when the scan saw zero dirty pages.  The
  // final WAL-durability / fsync gate below must use what the stream
  // actually persisted, not just what the scan predicted.
  lsn_t streamed_dirty_lsn = 0;
  bool streamed_dirty_write = false;
  // Disk-backed records written into a compacted blocks file carry their new
  // block-file offsets plus the source descriptor/committed_seq identity they
  // were copied from, so fixup never overwrites a newer image evicted or
  // updated concurrently before the generation swap. Per ADR 0009 stage 1,
  // fixups never grow an unbounded all-pages vector in RAM: once a batch of
  // `kCheckpointPageBatchSize` entries fills, it is serialized into a local
  // `SpillStore` segment and cleared, then streamed back in bounded batches
  // after `target_blocks_gen` is installed.
  struct CheckpointDiskFixup {
    page_id_t pid{0};
    uint64_t new_offset{0};
    uint32_t new_length{0};
    bool has_src_desc{false};
    EvictedPageDesc src_desc{};
    bool has_src_seq{false};
    uint64_t src_seq{0};
  };
  constexpr size_t kEncodedCheckpointFixupBytes = 45;
  auto encode_fixup_batch = [](const std::vector<CheckpointDiskFixup>& fixups,
                               std::string* out) {
    out->clear();
    out->reserve(fixups.size() * kEncodedCheckpointFixupBytes);
    for (const CheckpointDiskFixup& f : fixups) {
      AppendU64(out, f.pid);
      AppendU64(out, f.new_offset);
      AppendU32(out, f.new_length);
      const auto flags = static_cast<uint8_t>((f.has_src_desc ? 1U : 0U) |
                                              (f.has_src_seq ? 2U : 0U));
      out->push_back(static_cast<char>(flags));
      AppendU64(out, f.src_desc.disk_offset);
      AppendU32(out, f.src_desc.disk_length);
      AppendU32(out, f.src_desc.file_gen);
      AppendU64(out, f.src_seq);
    }
  };
  auto decode_fixup_batch = [](std::string_view raw,
                               std::vector<CheckpointDiskFixup>* out) {
    out->clear();
    const size_t count = raw.size() / kEncodedCheckpointFixupBytes;
    out->reserve(count);
    auto read_u32 = [&](size_t off) -> uint32_t {
      uint32_t v = 0;
      std::memcpy(&v, raw.data() + off, sizeof(v));
      return v;
    };
    auto read_u64 = [&](size_t off) -> uint64_t {
      uint64_t v = 0;
      std::memcpy(&v, raw.data() + off, sizeof(v));
      return v;
    };
    for (size_t i = 0; i < count; ++i) {
      const size_t base = i * kEncodedCheckpointFixupBytes;
      CheckpointDiskFixup f;
      f.pid = read_u64(base);
      f.new_offset = read_u64(base + 8);
      f.new_length = read_u32(base + 16);
      const auto flags = static_cast<uint8_t>(raw[base + 20]);
      f.has_src_desc = (flags & 1U) != 0U;
      f.has_src_seq = (flags & 2U) != 0U;
      f.src_desc.disk_offset = read_u64(base + 21);
      f.src_desc.disk_length = read_u32(base + 29);
      f.src_desc.file_gen = read_u32(base + 33);
      f.src_seq = read_u64(base + 37);
      out->push_back(f);
    }
  };
  std::vector<CheckpointDiskFixup> checkpoint_disk_fixups;
  std::unique_ptr<SpillStore> fixup_spill;
  SpillSegmentId fixup_spill_seg = kInvalidSpillSegmentId;
  uint64_t spilled_fixup_count = 0;
  size_t peak_fixup_entries = 0;
  std::string fixup_io_buf;
  auto flush_fixups_to_spill = [&]() -> Status {
    if (checkpoint_disk_fixups.empty()) {
      return Status::kSuccess;
    }
    if (fixup_spill == nullptr) {
      fixup_spill = std::make_unique<SpillStore>();
      ASSIGN_OR_RETURN(SpillSegmentId, seg, fixup_spill->AllocateSegment());
      fixup_spill_seg = seg;
    }
    encode_fixup_batch(checkpoint_disk_fixups, &fixup_io_buf);
    RETURN_IF_FAIL(fixup_spill->Append(fixup_spill_seg, fixup_io_buf.data(),
                                       fixup_io_buf.size()));
    spilled_fixup_count += checkpoint_disk_fixups.size();
    checkpoint_disk_fixups.clear();
    return Status::kSuccess;
  };

  // Track any page that faults back in (evicted_pages_ -> shard.blocks) during
  // this fuzzy checkpoint so the streaming ascending cursor never misses a page
  // that leaves evicted_pages_ after resident_pids was snapshotted.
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
  size_t resident_idx = 0;
  std::set<page_id_t> extra_resident_pids;
  std::vector<page_id_t> candidate_pids;
  candidate_pids.reserve(kCheckpointPageBatchSize);

  while (write_status == Status::kSuccess) {
    batch.clear();
    candidate_pids.clear();
    {
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (!checkpoint_faulted_pids_.empty()) {
        for (const page_id_t fpid : checkpoint_faulted_pids_) {
          if (fpid > page_cursor) {
            extra_resident_pids.insert(fpid);
          }
        }
        checkpoint_faulted_pids_.clear();
      }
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
    size_t ei = 0;
    while (candidate_pids.size() < kCheckpointPageBatchSize) {
      // Refill the evicted stream before advancing beyond its last key.
      // Otherwise a higher resident key skips the next evicted batch.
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
      page_id_t next_pid = std::numeric_limits<page_id_t>::max();
      if (have_ev) {
        next_pid = std::min(next_pid, ev_batch[ei].first);
      }
      if (have_res) {
        next_pid = std::min(next_pid, resident_pids[resident_idx]);
      }
      if (have_extra) {
        next_pid = std::min(next_pid, *extra_resident_pids.begin());
      }
      if (have_ev && ev_batch[ei].first == next_pid) {
        ++ei;
      }
      if (have_res && resident_pids[resident_idx] == next_pid) {
        ++resident_idx;
      }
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
      auto bit = shard.blocks.find(cpid);
      if (bit != shard.blocks.end() && bit->second != nullptr) {
        if (bit->second->body.row_page.committed_allocated_) {
          batch.push_back(BatchItem{
              .pid = cpid,
              .is_evicted = false,
              .page = bit->second,
          });
        }
        continue;
      }
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (const EvictedPageDesc* ev = evicted_pages_.Find(cpid);
          ev != nullptr && ev->HasCommittedDiskBlock()) {
        batch.push_back(BatchItem{
            .pid = cpid,
            .is_evicted = true,
            .ev_desc = *ev,
            .page = nullptr,
        });
      }
    }
    if (batch.empty()) {
      continue;
    }

    std::vector<PendingBlockWrite> out_records;
    out_records.reserve(batch.size());
    std::string dirty_io_buf;
    struct DirtyMeta {
      size_t out_idx;
      page_id_t pid;
      uint64_t seq;
      size_t rel_off;
      uint32_t length;
      bool is_evicted_copy{false};
      EvictedPageDesc src_desc{};
    };
    std::vector<DirtyMeta> dirty_metas;
    dirty_metas.reserve(batch.size());
    lsn_t batch_dirty_lsn = 0;

    auto copy_evicted_to_target_gen =
        [&](page_id_t pid, const EvictedPageDesc& ev_desc) -> Status {
      std::shared_ptr<const ManagedBlockFile> bf =
          GetBlockFileHandle(ev_desc.file_gen);
      if (bf == nullptr) {
        return Status::kIOError;
      }
      std::string raw(ev_desc.disk_length, '\0');
      Status st = PreadAllFd(bf->fd, raw.data(), ev_desc.disk_length,
                             ev_desc.disk_offset);
      if (st != Status::kSuccess) {
        return st;
      }
      const size_t rel = dirty_io_buf.size();
      dirty_io_buf.append(raw);
      dirty_metas.push_back(DirtyMeta{
          .out_idx = out_records.size(),
          .pid = pid,
          .seq = 0,
          .rel_off = rel,
          .length = ev_desc.disk_length,
          .is_evicted_copy = true,
          .src_desc = ev_desc,
      });
      out_records.push_back(PendingBlockWrite{
          .pid = pid,
          .disk_length = ev_desc.disk_length,
          .disk_offset = 0,
      });
      return Status::kSuccess;
    };

    for (BatchItem& item : batch) {
      if (item.is_evicted) {
        if (compacted_blocks) {
          std::shared_ptr<const ManagedBlockFile> bf =
              GetBlockFileHandle(item.ev_desc.file_gen);
          if (bf == nullptr) {
            write_status = Status::kIOError;
            break;
          }
          std::string raw(item.ev_desc.disk_length, '\0');
          write_status =
              PreadAllFd(bf->fd, raw.data(), item.ev_desc.disk_length,
                         item.ev_desc.disk_offset);
          if (write_status != Status::kSuccess) {
            break;
          }
          const uint64_t new_off =
              compacted_write_off + compacted_io_buf.size();
          compacted_io_buf.append(raw);
          out_records.push_back(PendingBlockWrite{
              .pid = item.pid,
              .disk_length = item.ev_desc.disk_length,
              .disk_offset = new_off,
              .has_src_desc = true,
              .src_desc = item.ev_desc,
          });
          if (compacted_io_buf.size() >= kEvictionBatchTargetBytes) {
            write_status = flush_compacted_buf();
            if (write_status != Status::kSuccess) {
              break;
            }
          }
        } else {
          if (!use_disk_blocks) {
            // Unexpected concurrent eviction before inline decision; fault in.
            auto p_or = EnsureEvictedPageResident(item.pid, item.ev_desc);
            if (!p_or.HasValue()) {
              write_status = p_or.GetStatus();
              break;
            }
            item.is_evicted = false;
            item.page = p_or.MoveValue();
          } else if (item.ev_desc.file_gen != target_blocks_gen) {
            // Checkpoint header records a single blocks generation
            // (`target_blocks_gen`); copy retained old-generation records into
            // `target_blocks_gen` so recovery never reads them from the wrong
            // blocks file.
            write_status = copy_evicted_to_target_gen(item.pid, item.ev_desc);
            if (write_status != Status::kSuccess) {
              break;
            }
          } else {
            out_records.push_back(PendingBlockWrite{
                .pid = item.pid,
                .disk_length = item.ev_desc.disk_length,
                .disk_offset = item.ev_desc.disk_offset,
            });
          }
        }
      }
      if (!item.is_evicted && item.page != nullptr) {
        BlockShard& item_shard = BlockShardFor(item.pid);
        std::shared_ptr<const ManagedBlockFile> read_bf;
        uint32_t read_dlen = 0;
        uint64_t read_doff = 0;
        uint32_t read_fgen = 0;
        uint64_t read_seq = 0;
        bool try_disk_copy = false;
        if (compacted_blocks) {
          std::scoped_lock lk(item_shard.mu);
          const RowPage& rp = item.page->body.row_page;
          if (rp.committed_allocated_ && !rp.evicted_ &&
              (rp.committed_columnar_row_count_ == 0 ||
               !rp.CommittedPacked().empty()) &&
              !rp.disk_dirty_ &&
              rp.disk_offset_ != RowPage::kInvalidDiskOffset) {
            read_bf = GetBlockFileHandle(rp.disk_file_gen_);
            if (read_bf != nullptr) {
              read_dlen = rp.disk_length_;
              read_doff = rp.disk_offset_;
              read_fgen = rp.disk_file_gen_;
              read_seq = rp.committed_seq_;
              try_disk_copy = true;
            }
          }
        }
        if (try_disk_copy) {
          // docs/lock_order.md: never hold shard.mu across blocking
          // PreadAllFd disk I/O during fuzzy-checkpoint compaction.
          std::string raw(read_dlen, '\0');
          if (PreadAllFd(read_bf->fd, raw.data(), read_dlen, read_doff) ==
              Status::kSuccess) {
            const uint64_t new_off =
                compacted_write_off + compacted_io_buf.size();
            compacted_io_buf.append(raw);
            out_records.push_back(PendingBlockWrite{
                .pid = item.pid,
                .disk_length = read_dlen,
                .disk_offset = new_off,
                .has_src_desc = true,
                .src_desc = EvictedPageDesc{.disk_offset = read_doff,
                                            .disk_length = read_dlen,
                                            .file_gen = read_fgen},
                .has_src_seq = true,
                .src_seq = read_seq,
            });
            continue;
          }
        }
        std::scoped_lock lk(item_shard.mu);
        const RowPage& rp = item.page->body.row_page;
        if (!rp.committed_allocated_) {
          continue;
        }
        const bool is_stub = rp.committed_columnar_row_count_ != 0 &&
                             rp.CommittedPacked().empty();
        if (is_stub) {
          out_records.push_back(PendingBlockWrite{
              .pid = item.pid,
              .is_stub = true,
              .columnar_rows = rp.committed_columnar_row_count_,
              .prev_pid = rp.committed_prev_page_id_,
              .next_pid = rp.committed_next_page_id_,
              .link_lsn = rp.committed_link_lsn_,
          });
          continue;
        }
        if (rp.evicted_) {
          if (compacted_blocks ||
              (use_disk_blocks && rp.disk_file_gen_ != target_blocks_gen)) {
            // Rare race: copy evicted payload into target_blocks_gen after
            // releasing blocks_mu_.
            item.is_evicted = true;
            item.ev_desc = EvictedPageDesc{
                .disk_offset = rp.disk_offset_,
                .disk_length = rp.disk_length_,
                .file_gen = rp.disk_file_gen_,
            };
          } else {
            out_records.push_back(PendingBlockWrite{
                .pid = item.pid,
                .disk_length = rp.disk_length_,
                .disk_offset = rp.disk_offset_,
            });
            continue;
          }
        }
        if (!item.is_evicted && compacted_blocks) {
          const size_t rel = compacted_io_buf.size();
          uint32_t rlen = 0;
          lsn_t rlsn = 0;
          AppendCommittedBlockRecord(item.pid, rp, &compacted_io_buf, &rlen,
                                     nullptr, &rlsn);
          batch_dirty_lsn = std::max(batch_dirty_lsn, rlsn);
          unflushed_compacted_lsn = std::max(unflushed_compacted_lsn, rlsn);
          out_records.push_back(PendingBlockWrite{
              .pid = item.pid,
              .disk_length = rlen,
              .disk_offset = compacted_write_off + rel,
              .has_src_seq = true,
              .src_seq = rp.committed_seq_,
          });
        } else if (!item.is_evicted && use_disk_blocks) {
          const bool needs_write =
              rp.disk_dirty_ ||
              rp.disk_offset_ == RowPage::kInvalidDiskOffset ||
              rp.disk_file_gen_ != target_blocks_gen;
          if (!needs_write) {
            out_records.push_back(PendingBlockWrite{
                .pid = item.pid,
                .disk_length = rp.disk_length_,
                .disk_offset = rp.disk_offset_,
            });
          } else {
            const size_t rel = dirty_io_buf.size();
            uint32_t rlen = 0;
            lsn_t rlsn = 0;
            AppendCommittedBlockRecord(item.pid, rp, &dirty_io_buf, &rlen,
                                       nullptr, &rlsn);
            batch_dirty_lsn = std::max(batch_dirty_lsn, rlsn);
            dirty_metas.push_back(DirtyMeta{
                .out_idx = out_records.size(),
                .pid = item.pid,
                .seq = rp.committed_seq_,
                .rel_off = rel,
                .length = rlen,
            });
            out_records.push_back(PendingBlockWrite{
                .pid = item.pid,
                .disk_length = rlen,
                .disk_offset = 0,
            });
          }
        } else if (!item.is_evicted) {
          out_records.push_back(PendingBlockWrite{
              .pid = item.pid,
              .prev_pid = rp.committed_prev_page_id_,
              .next_pid = rp.committed_next_page_id_,
              .link_lsn = rp.committed_link_lsn_,
          });
        }
      }
      if (item.is_evicted &&
          (compacted_blocks ||
           (use_disk_blocks && item.ev_desc.file_gen != target_blocks_gen)) &&
          write_status == Status::kSuccess &&
          out_records.size() <= batch.size()) {
        // Handle the race branch above if item became evicted under blocks_mu_.
        if (out_records.empty() || out_records.back().pid != item.pid) {
          if (compacted_blocks) {
            std::shared_ptr<const ManagedBlockFile> bf =
                GetBlockFileHandle(item.ev_desc.file_gen);
            if (bf == nullptr) {
              write_status = Status::kIOError;
              break;
            }
            std::string raw(item.ev_desc.disk_length, '\0');
            write_status =
                PreadAllFd(bf->fd, raw.data(), item.ev_desc.disk_length,
                           item.ev_desc.disk_offset);
            if (write_status != Status::kSuccess) {
              break;
            }
            const uint64_t new_off =
                compacted_write_off + compacted_io_buf.size();
            compacted_io_buf.append(raw);
            out_records.push_back(PendingBlockWrite{
                .pid = item.pid,
                .disk_length = item.ev_desc.disk_length,
                .disk_offset = new_off,
                .has_src_desc = true,
                .src_desc = item.ev_desc,
            });
          } else {
            write_status = copy_evicted_to_target_gen(item.pid, item.ev_desc);
            if (write_status != Status::kSuccess) {
              break;
            }
          }
        }
      }
    }

    if (write_status == Status::kSuccess && !dirty_metas.empty()) {
      write_status = WaitForDurableLSN(
          std::max(batch_dirty_lsn, ReflectedCommitDurableTarget()));
      if (write_status == Status::kSuccess) {
        uint64_t write_base = 0;
        uint32_t write_gen = 0;
        {
          std::scoped_lock blk_lk(blocks_file_mu_);
          write_status =
              OpenOrCreateBlocksFileLocked(current_gen, /*truncate=*/false);
          if (write_status == Status::kSuccess) {
            write_base = blocks_append_offset_;
            write_gen = static_cast<uint32_t>(blocks_generation_);
            write_status = PwriteAllFd(blocks_fd_, dirty_io_buf.data(),
                                       dirty_io_buf.size(), write_base);
            if (write_status == Status::kSuccess) {
              blocks_append_offset_ = write_base + dirty_io_buf.size();
            }
          }
        }
        if (write_status == Status::kSuccess) {
          for (const DirtyMeta& dm : dirty_metas) {
            const uint64_t off = write_base + dm.rel_off;
            out_records[dm.out_idx].disk_offset = off;
            BlockShard& shard = BlockShardFor(dm.pid);
            std::scoped_lock lk(shard.mu);
            if (dm.is_evicted_copy) {
              std::scoped_lock meta_lk(blocks_meta_mu_);
              if (const EvictedPageDesc* cur = evicted_pages_.Find(dm.pid);
                  cur != nullptr && cur->file_gen == dm.src_desc.file_gen &&
                  cur->disk_offset == dm.src_desc.disk_offset &&
                  cur->disk_length == dm.src_desc.disk_length) {
                evicted_pages_.Set(dm.pid,
                                   EvictedPageDesc{.disk_offset = off,
                                                   .disk_length = dm.length,
                                                   .file_gen = write_gen});
              } else if (auto bit = shard.blocks.find(dm.pid);
                         bit != shard.blocks.end() && bit->second != nullptr) {
                RowPage& rp = bit->second->body.row_page;
                if (!rp.evicted_ && rp.committed_allocated_ &&
                    !rp.disk_dirty_ &&
                    rp.disk_file_gen_ == dm.src_desc.file_gen &&
                    rp.disk_offset_ == dm.src_desc.disk_offset &&
                    rp.disk_length_ == dm.src_desc.disk_length) {
                  rp.disk_offset_ = off;
                  rp.disk_length_ = dm.length;
                  rp.disk_file_gen_ = write_gen;
                }
              }
              continue;
            }
            auto bit = shard.blocks.find(dm.pid);
            if (bit != shard.blocks.end() && bit->second != nullptr) {
              RowPage& rp = bit->second->body.row_page;
              if (!rp.evicted_ && rp.committed_allocated_ &&
                  rp.committed_seq_ == dm.seq) {
                rp.disk_offset_ = off;
                rp.disk_length_ = dm.length;
                rp.disk_file_gen_ = write_gen;
                rp.disk_dirty_ = false;
              }
            }
          }
        }
      }
    }

    // Fold this batch into the stream-level totals before any intermediate
    // compacted-blocks flush so an earlier batch's dirty LSN is never skipped.
    streamed_dirty_lsn = std::max(streamed_dirty_lsn, batch_dirty_lsn);
    streamed_dirty_write = streamed_dirty_write || !dirty_metas.empty();

    if (write_status == Status::kSuccess && compacted_blocks &&
        compacted_io_buf.size() >= kEvictionBatchTargetBytes) {
      const lsn_t flush_wait_lsn = std::max(
          {max_dirty_lsn, streamed_dirty_lsn, ReflectedCommitDurableTarget()});
      if (flush_wait_lsn > 0) {
        write_status = WaitForDurableLSN(flush_wait_lsn);
      }
      if (write_status == Status::kSuccess) {
        write_status = flush_compacted_buf();
      }
    }

    if (write_status == Status::kSuccess && !out_records.empty()) {
      write_status =
          writer.AppendU32(static_cast<uint32_t>(out_records.size()));
      for (const PendingBlockWrite& rec : out_records) {
        if (compacted_blocks && !rec.is_stub) {
          checkpoint_disk_fixups.push_back(CheckpointDiskFixup{
              .pid = rec.pid,
              .new_offset = rec.disk_offset,
              .new_length = rec.disk_length,
              .has_src_desc = rec.has_src_desc,
              .src_desc = rec.src_desc,
              .has_src_seq = rec.has_src_seq,
              .src_seq = rec.src_seq,
          });
          peak_fixup_entries =
              std::max(peak_fixup_entries, checkpoint_disk_fixups.size());
          if (checkpoint_disk_fixups.size() >= kCheckpointPageBatchSize) {
            write_status = flush_fixups_to_spill();
          }
        }
        if (write_status != Status::kSuccess) {
          break;
        }
        write_status = writer.AppendU64(rec.pid);
        if (write_status != Status::kSuccess) {
          break;
        }
        if (rec.is_stub) {
          write_status =
              writer.AppendU32(kColumnarStubSlotTag | rec.columnar_rows);
          if (write_status == Status::kSuccess) {
            write_status = writer.AppendU64(rec.prev_pid);
          }
          if (write_status == Status::kSuccess) {
            write_status = writer.AppendU64(rec.next_pid);
          }
          if (write_status == Status::kSuccess) {
            write_status = writer.AppendU64(rec.link_lsn);
          }
        } else if (use_disk_blocks) {
          write_status = writer.AppendU32(kDiskBackedSlotTag);
          if (write_status == Status::kSuccess) {
            write_status = writer.AppendU64(rec.disk_offset);
          }
          if (write_status == Status::kSuccess) {
            write_status = writer.AppendU32(rec.disk_length);
          }
        } else {
          inline_page.clear();
          bool emitted_or_missing = false;
          while (!emitted_or_missing) {
            std::shared_ptr<Page> page;
            std::optional<EvictedPageDesc> ev_desc;
            {
              BlockShard& shard = BlockShardFor(rec.pid);
              std::scoped_lock lk(shard.mu);
              if (auto it = shard.blocks.find(rec.pid);
                  it != shard.blocks.end() && it->second != nullptr) {
                page = it->second;
              } else {
                std::scoped_lock meta_lk(blocks_meta_mu_);
                if (const EvictedPageDesc* found =
                        evicted_pages_.Find(rec.pid)) {
                  ev_desc = *found;
                }
              }
            }
            if (page == nullptr && ev_desc.has_value()) {
              // Classification saw this page live; a concurrent EvictBatch may
              // have evicted it before emit (blocks_.erase). Fault it back in
              // and emit the resident committed image. blocks_mu_ must not be
              // held here: EnsureEvictedPageResident takes it itself.
              // Only kNotExists is benign (concurrently destroyed); any real
              // I/O, corruption, or memory error must fail the checkpoint
              // rather than silently persisting a zero-slot inline page image.
              auto p_or = EnsureEvictedPageResident(rec.pid, *ev_desc);
              if (p_or.HasValue()) {
                page = p_or.MoveValue();
              } else if (p_or.GetStatus() != Status::kNotExists) {
                write_status = p_or.GetStatus();
                break;
              }
            }
            if (page == nullptr) {
              break;
            }
            // committed_* are written under the page content latch by commit
            // and eviction; blocks_mu_ alone does not order them. Take the
            // shared latch with no other lock held — page latch -> blocks_mu_
            // would be the forbidden inner->outer order.
            std::shared_lock<std::shared_mutex> page_lk(*page->Latch());
            const RowPage& rp = page->body.row_page;
            if (rp.evicted_) {
              // EvictBatch evicted this page between our blocks_mu_ lookup
              // (or EnsureEvictedPageResident) and acquiring page_lk, clearing
              // CommittedPacked() while leaving committed_allocated_ set.
              // Release page_lk and re-resolve via blocks_ / evicted_pages_
              // rather than persisting a zero-slot inline image.
              continue;
            }
            if (rp.committed_allocated_) {
              const PackedSlots& cp = rp.CommittedPacked();
              const auto nslots = static_cast<uint32_t>(cp.size());
              AppendU32(&inline_page, nslots);
              AppendU64(&inline_page, rp.committed_prev_page_id_);
              AppendU64(&inline_page, rp.committed_next_page_id_);
              AppendU64(&inline_page, rp.committed_link_lsn_);
              streamed_dirty_lsn =
                  std::max({streamed_dirty_lsn, rp.committed_link_lsn_,
                            rp.committed_max_lsn_});
              for (uint32_t s = 0; s < nslots; ++s) {
                const lsn_t slsn =
                    s < rp.committed_lsns_.size() ? rp.committed_lsns_[s] : 0;
                streamed_dirty_lsn = std::max(streamed_dirty_lsn, slsn);
                const std::string_view row = cp.View(s);
                AppendU64(&inline_page, slsn);
                AppendU32(&inline_page, static_cast<uint32_t>(row.size()));
                inline_page.append(row);
              }
            }
            emitted_or_missing = true;
          }
          if (write_status != Status::kSuccess) {
            break;
          }
          if (inline_page.empty()) {
            // Unresolvable (concurrently destroyed): fall back to the
            // classification-time chain links with no slots. A tag-0 record
            // with zero links would silently drop the page AND break the
            // recovered chain.
            AppendU32(&inline_page, 0);
            AppendU64(&inline_page, rec.prev_pid);
            AppendU64(&inline_page, rec.next_pid);
            AppendU64(&inline_page, rec.link_lsn);
          }
          // Append may flush a full checkpoint buffer to disk.
          write_status = writer.Append(inline_page.data(), inline_page.size());
        }
      }
    }
  }

  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU32(0U);  // End-of-pages batch sentinel.
  }

  if (write_status == Status::kSuccess && compacted_blocks) {
    const lsn_t wait_lsn = std::max(
        {max_dirty_lsn, streamed_dirty_lsn, ReflectedCommitDurableTarget()});
    if (wait_lsn > 0) {
      write_status = WaitForDurableLSN(wait_lsn);
    }
    if (write_status == Status::kSuccess) {
      write_status = flush_compacted_buf();
    }
    if (write_status == Status::kSuccess &&
        platform::DataSync(compacted_fd) != 0) {
      write_status =
          StatusError(StatusCode::kIOError,
                      "fdatasync failed on compacted blocks: " +
                          std::string(::tinylamb::platform::StrError(errno)));
    }
  } else if (write_status == Status::kSuccess && use_disk_blocks &&
             (dirty_count > 0 || streamed_dirty_write)) {
    std::scoped_lock blk_lk(blocks_file_mu_);
    if (blocks_fd_ >= 0 && platform::DataSync(blocks_fd_) != 0) {
      write_status =
          StatusError(StatusCode::kIOError,
                      "fdatasync failed on blocks file: " +
                          std::string(::tinylamb::platform::StrError(errno)));
    }
  }

  if (write_status == Status::kSuccess) {
    write_status = writer.AppendU32(static_cast<uint32_t>(tree_ckpts.size()));
  }
  for (const TreeCkptState& tc : tree_ckpts) {
    if (write_status != Status::kSuccess) {
      break;
    }
    const uint8_t wire_storage_mode =
        (tc.storage_mode == kLsmTreeStorageDisk && tc.reused_existing_run &&
         tc.reused_file_gen != target_lsm_gen)
            ? kLsmTreeStorageDiskGen
            : tc.storage_mode;
    write_status = writer.AppendU64(tc.tree_id);
    if (write_status == Status::kSuccess) {
      write_status =
          writer.Append(&wire_storage_mode, sizeof(wire_storage_mode));
    }
    if (write_status != Status::kSuccess) {
      break;
    }
    if (wire_storage_mode == kLsmTreeStorageDisk ||
        wire_storage_mode == kLsmTreeStorageDiskGen) {
      if (wire_storage_mode == kLsmTreeStorageDiskGen) {
        write_status = writer.AppendU64(tc.reused_file_gen);
      }
      if (write_status == Status::kSuccess) {
        write_status = writer.AppendU64(tc.compacted_run.entry_count);
      }
      if (write_status == Status::kSuccess) {
        write_status = writer.AppendU32(
            static_cast<uint32_t>(tc.compacted_run.blocks.size()));
      }
      for (const LsmRunBlockMeta& bm : tc.compacted_run.blocks) {
        if (write_status != Status::kSuccess) {
          break;
        }
        write_status = writer.AppendU64(bm.offset);
        if (write_status == Status::kSuccess) {
          write_status = writer.AppendU32(bm.length);
        }
        if (write_status == Status::kSuccess) {
          write_status = writer.AppendU32(bm.entry_count);
        }
        if (write_status == Status::kSuccess) {
          write_status = writer.AppendString(bm.last_key);
        }
      }
    } else {
      write_status =
          writer.AppendU32(static_cast<uint32_t>(tc.inline_entries.size()));
      for (const LsmRunEntry& e : tc.inline_entries) {
        if (write_status != Status::kSuccess) {
          break;
        }
        write_status = writer.AppendU64(e.committed_lsn);
        if (write_status == Status::kSuccess) {
          write_status = writer.AppendString(e.key);
        }
        if (write_status == Status::kSuccess) {
          write_status = writer.AppendString(e.value);
        }
      }
    }
  }

  // Final gate: emission above is fuzzy, so commits reflected after the
  // earlier waits may be in this snapshot (row images, LSM entries, freed or
  // allocated pages). Wait for WAL durability BEFORE packing committed
  // out-of-line blobs and finalizing the checkpoint so every committed blob
  // referenced by any captured row is packed and synced before <db>.db publish.
  const lsn_t final_wait_lsn = std::max(
      {max_dirty_lsn, streamed_dirty_lsn, ReflectedCommitDurableTarget()});
  if (write_status == Status::kSuccess) {
    write_status = WaitForDurableLSN(final_wait_lsn);
  }
  if (write_status == Status::kSuccess) {
    write_status = ool_store_.PackCommittedToSegments();
  }
  if (write_status == Status::kSuccess) {
    std::string ool_dir;
    write_status = ool_store_.SerializeDirectory(&ool_dir);
    if (write_status == Status::kSuccess) {
      write_status = writer.AppendString(ool_dir);
    }
  }

  if (write_status == Status::kSuccess) {
    write_status = writer.Finalize();
  }
  if (write_status != Status::kSuccess) {
    cleanup_tmp(tmp_fd);
    return write_status;
  }
  if (platform::DataSync(tmp_fd) != 0) {
    const int err = errno;
    cleanup_tmp(tmp_fd);
    return StatusError(StatusCode::kIOError,
                       "fdatasync failed on checkpoint: " +
                           std::string(::tinylamb::platform::StrError(err)));
  }
#ifdef TINYLAMB_OS_WINDOWS
  // On Windows, lock_fd_ holds an exclusive lock on the sidecar `db_name_.lock`
  // file rather than `db_name_`, so we keep `lock_fd_` locked continuously
  // across the rename (preventing any second process from racing in). We only
  // close `tmp_fd` before renaming `tmp_path` over `db_name_`.
  platform::CloseFile(tmp_fd);
  tmp_fd = -1;
  std::error_code rename_ec;
  std::filesystem::rename(tmp_path, db_name_, rename_ec);
  if (rename_ec) {
    std::error_code rm_ec;
    std::filesystem::remove(tmp_path, rm_ec);
    return StatusError(StatusCode::kIOError,
                       "rename failed on checkpoint: " + rename_ec.message());
  }
  // The rename succeeded: db_name_ now points to the new snapshot referencing
  // target_lsm_gen / target_blocks_gen, so never let the error cleanup guards
  // delete those companion files.
  checkpoint_committed = true;
  Status relock_status = Status::kSuccess;
  const std::filesystem::path parent_dir =
      std::filesystem::path(db_name_).parent_path();
  const int dir_sync_rc = platform::SyncDirectory(
      parent_dir.empty() ? std::filesystem::path(".") : parent_dir);
  const int dir_sync_errno = errno;
#else
  Status relock_status = Status::kSuccess;
  if (platform::TryLockExclusive(tmp_fd) != 0) {
    const int err = errno;
    cleanup_tmp(tmp_fd);
    return StatusError(StatusCode::kIOError,
                       "lock failed on checkpoint temp: " +
                           std::string(::tinylamb::platform::StrError(err)));
  }
  std::error_code rename_ec;
  std::filesystem::rename(tmp_path, db_name_, rename_ec);
  if (rename_ec) {
    (void)platform::UnlockFile(tmp_fd);
    cleanup_tmp(tmp_fd);
    return StatusError(StatusCode::kIOError,
                       "rename failed on checkpoint: " + rename_ec.message());
  }
  const std::filesystem::path parent_dir =
      std::filesystem::path(db_name_).parent_path();
  // The renamed entry must be durable before the caller recycles WAL;
  // a failed directory fsync must surface as a checkpoint error.
  const int dir_sync_rc = platform::SyncDirectory(
      parent_dir.empty() ? std::filesystem::path(".") : parent_dir);
  // Capture the fsync errno now; the unlock/close/file_size calls below can
  // overwrite errno and would otherwise produce a misleading
  // ::tinylamb::platform::StrError().
  const int dir_sync_errno = errno;
  (void)platform::UnlockFile(lock_fd_);
  platform::CloseFile(lock_fd_);
  // The checkpoint file now owns the database lock.
  lock_fd_ = tmp_fd;
  tmp_fd = -1;
  checkpoint_committed = true;
#endif

  last_checkpoint_lsm_trees_rewritten_.store(lsm_trees_rewritten,
                                             std::memory_order_relaxed);
  last_checkpoint_lsm_trees_skipped_.store(lsm_trees_skipped,
                                           std::memory_order_relaxed);

  // Durable checkpoint committed on disk: switch LSM & blocks files safely.
  if (use_lsm_disk) {
    std::unordered_set<uint64_t> live_lsm_gens;
    live_lsm_gens.insert(target_lsm_gen);
    for (const TreeCkptState& tc : tree_ckpts) {
      if (tc.reused_existing_run && tc.reused_file_gen > 0) {
        live_lsm_gens.insert(tc.reused_file_gen);
      }
    }
    if (compacted_lsm_fd >= 0) {
      std::error_code ec;
      const auto new_size =
          std::filesystem::file_size(LsmFilePath(target_lsm_gen), ec);
      auto new_lsm_file =
          std::make_shared<ManagedLsmFile>(compacted_lsm_fd, target_lsm_gen);
      compacted_lsm_fd = -1;
      std::shared_ptr<const ManagedLsmFile> stale_lsm_file;
      {
        // Streams are already drained by `lsm_rotation`; swap the active file
        // handle while keeping any previous generation still referenced by
        // skipped trees open in `retained_lsm_files_`.
        std::scoped_lock lsm_lk(lsm_file_mu_);
        stale_lsm_file = std::move(active_lsm_file_);
        active_lsm_file_ = new_lsm_file;
        retained_lsm_files_[target_lsm_gen] = new_lsm_file;
        lsm_fd_ = new_lsm_file->fd;
        lsm_generation_ = target_lsm_gen;
        lsm_append_offset_ = ec ? 0 : new_size;
      }
      for (TreeCkptState& tc : tree_ckpts) {
        if (tc.tree == nullptr || tc.storage_mode != kLsmTreeStorageDisk ||
            tc.reused_existing_run) {
          continue;
        }
        tc.compacted_run.file = new_lsm_file;
        const uint64_t new_run_id = tc.compacted_run.run_id;
        std::unique_lock tlk(tc.tree->mutex);
        bool replaced_cleanly = false;
        if (tc.tree->destroy_epoch == tc.epoch_snap &&
            !tc.tree->committed_destroyed) {
          bool prefix_matches = tc.tree->runs.size() >= tc.snap_runs.size();
          for (size_t i = 0; prefix_matches && i < tc.snap_runs.size(); ++i) {
            if (tc.tree->runs[i].run_id != tc.snap_runs[i].run_id) {
              prefix_matches = false;
            }
          }
          if (prefix_matches) {
            tc.tree->ReplaceRunPrefixLocked(tc.snap_runs.size(),
                                            std::move(tc.compacted_run));
            for (const LsmSortedRun& old_r : tc.snap_runs) {
              lsm_cache_.InvalidateRun(old_r.run_id);
            }
            replaced_cleanly = true;
          }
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
      stale_lsm_file.reset();
    }
    // Retain every generation still referenced by any live run in `raw_trees`.
    for (auto [tid, t] : raw_trees) {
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
      for (auto it = retained_lsm_files_.begin();
           it != retained_lsm_files_.end();) {
        if (!live_lsm_gens.contains(it->first)) {
          dropped_lsm_files.push_back(std::move(it->second));
          it = retained_lsm_files_.erase(it);
        } else {
          ++it;
        }
      }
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
      CleanupStaleLsmFiles(std::numeric_limits<uint64_t>::max());
    }
  }

  if (use_disk_blocks) {
    // The blocks file is always retained once in use (see the header-flag
    // comment above): an unused file is harmless, a missing one is not.
    if (compacted_blocks && compacted_fd >= 0) {
      // Serialize the generation swap, fixup pass, and old-generation
      // retirement against EvictBatch so an eviction cannot publish a
      // descriptor for an old generation between the fixup pass and
      // retained_block_files_ erasure (which would leave a zombie descriptor
      // after CleanupStaleBlocksFiles unlinks that file).
      // Lock order: eviction_mu_ -> blocks_mu_ / blocks_file_mu_
      // (docs/lock_order.md).
      std::scoped_lock evict_lk(eviction_mu_);
      std::error_code ec;
      const auto new_size =
          std::filesystem::file_size(BlocksFilePath(target_blocks_gen), ec);
      {
        std::scoped_lock blk_lk(blocks_file_mu_);
        auto new_handle = std::make_shared<ManagedBlockFile>();
        new_handle->fd = compacted_fd;
        new_handle->generation = target_blocks_gen;
        active_block_file_ = new_handle;
        retained_block_files_[target_blocks_gen] = std::move(new_handle);
        blocks_fd_ = compacted_fd;
        blocks_generation_ = target_blocks_gen;
        blocks_append_offset_ = ec ? 0 : new_size;
      }
      // Apply the disk-backed fixups gathered while writing the checkpoint.
      // Every (pid, offset, length) was already known there, so the old
      // full-file re-read/re-parse of <db>.db is neither needed nor wanted:
      // it added checkpoint latency and evicted the just-warmed page cache.
      last_checkpoint_disk_fixup_peak_entries_.store(peak_fixup_entries,
                                                     std::memory_order_relaxed);
      std::unordered_set<uint64_t> pinned_resident_gens;
      auto apply_fixup_batch =
          [&](const std::vector<CheckpointDiskFixup>& fixups) {
            if (fixups.empty()) {
              return;
            }
            for (const CheckpointDiskFixup& fixup : fixups) {
              BlockShard& shard = BlockShardFor(fixup.pid);
              std::scoped_lock lk(shard.mu);
              std::scoped_lock meta_lk(blocks_meta_mu_);
              if (const EvictedPageDesc* cur = evicted_pages_.Find(fixup.pid);
                  cur != nullptr) {
                if (fixup.has_src_desc &&
                    cur->file_gen == fixup.src_desc.file_gen &&
                    cur->disk_offset == fixup.src_desc.disk_offset &&
                    cur->disk_length == fixup.src_desc.disk_length) {
                  evicted_pages_.Set(
                      fixup.pid,
                      EvictedPageDesc{.disk_offset = fixup.new_offset,
                                      .disk_length = fixup.new_length,
                                      .file_gen = static_cast<uint32_t>(
                                          target_blocks_gen)});
                }
              } else if (auto it = shard.blocks.find(fixup.pid);
                         it != shard.blocks.end() && it->second != nullptr) {
                RowPage& rp = it->second->body.row_page;
                if (!rp.evicted_ && rp.committed_allocated_) {
                  const bool seq_matches =
                      fixup.has_src_seq && rp.committed_seq_ == fixup.src_seq;
                  const bool desc_matches =
                      fixup.has_src_desc && !rp.disk_dirty_ &&
                      rp.disk_file_gen_ == fixup.src_desc.file_gen &&
                      rp.disk_offset_ == fixup.src_desc.disk_offset &&
                      rp.disk_length_ == fixup.src_desc.disk_length;
                  if (seq_matches || desc_matches) {
                    rp.disk_offset_ = fixup.new_offset;
                    rp.disk_length_ = fixup.new_length;
                    rp.disk_file_gen_ =
                        static_cast<uint32_t>(target_blocks_gen);
                    rp.disk_dirty_ = false;
                  } else if (!rp.disk_dirty_ &&
                             rp.disk_offset_ != RowPage::kInvalidDiskOffset &&
                             rp.disk_file_gen_ != target_blocks_gen) {
                    pinned_resident_gens.insert(rp.disk_file_gen_);
                  }
                }
              }
            }
          };
      Status fixup_read_status = Status::kSuccess;
      if (spilled_fixup_count > 0 && fixup_spill != nullptr &&
          fixup_spill_seg != kInvalidSpillSegmentId) {
        std::vector<CheckpointDiskFixup> spilled_batch;
        spilled_batch.reserve(kCheckpointPageBatchSize);
        uint64_t read_offset = 0;
        uint64_t remaining = spilled_fixup_count;
        while (remaining > 0) {
          const uint64_t chunk_entries =
              std::min<uint64_t>(remaining, kCheckpointPageBatchSize);
          const size_t chunk_bytes =
              static_cast<size_t>(chunk_entries) * kEncodedCheckpointFixupBytes;
          fixup_io_buf.resize(chunk_bytes);
          const Status read_st = fixup_spill->Read(
              fixup_spill_seg, read_offset, fixup_io_buf.data(), chunk_bytes);
          if (read_st != Status::kSuccess) {
            LOG(WARN) << "WriteFuzzyCheckpoint: failed to read spilled fixups: "
                      << read_st;
            fixup_read_status = read_st;
            break;
          }
          read_offset += chunk_bytes;
          remaining -= chunk_entries;
          decode_fixup_batch(fixup_io_buf, &spilled_batch);
          apply_fixup_batch(spilled_batch);
        }
        fixup_spill->DropSegment(fixup_spill_seg);
        fixup_spill.reset();
      }
      apply_fixup_batch(checkpoint_disk_fixups);
      checkpoint_disk_fixups.clear();
      if (dir_sync_rc == 0) {
        // Any page evicted to an older generation after the checkpoint scan
        // passed its pid is not in checkpoint_disk_fixups (or skipped fixup
        // because a newer image superseded it); keep its generation live until
        // a subsequent checkpoint compacts it.
        std::unordered_set<uint64_t> pinned_gens =
            std::move(pinned_resident_gens);
        {
          page_id_t ev_cursor = 0;
          std::vector<std::pair<page_id_t, EvictedPageDesc>> ev_chunk;
          while (true) {
            std::scoped_lock meta_lk(blocks_meta_mu_);
            evicted_pages_.NextBatchAfter(ev_cursor, 1024, &ev_chunk);
            if (ev_chunk.empty()) {
              break;
            }
            for (const auto& [pid, desc] : ev_chunk) {
              if (desc.HasCommittedDiskBlock() &&
                  desc.file_gen != target_blocks_gen) {
                pinned_gens.insert(desc.file_gen);
              }
              ev_cursor = pid;
            }
          }
        }
        for (size_t s = 0; s < kNumBlockShards; ++s) {
          std::scoped_lock lk(block_shards_[s].mu);
          for (const auto& [bpid, page_sp] : block_shards_[s].blocks) {
            (void)bpid;
            if (page_sp != nullptr && page_sp->Type() == PageType::kRowPage) {
              const RowPage& rp = page_sp->body.row_page;
              if (!rp.evicted_ && rp.committed_allocated_ && !rp.disk_dirty_ &&
                  rp.disk_offset_ != RowPage::kInvalidDiskOffset &&
                  rp.disk_file_gen_ != target_blocks_gen) {
                pinned_gens.insert(rp.disk_file_gen_);
              }
            }
          }
        }
        {
          std::scoped_lock blk_lk(blocks_file_mu_);
          for (auto it = retained_block_files_.begin();
               it != retained_block_files_.end();) {
            if (it->first != target_blocks_gen &&
                !pinned_gens.contains(it->first)) {
              it = retained_block_files_.erase(it);
            } else {
              ++it;
            }
          }
        }
        if (pinned_gens.empty()) {
          CleanupStaleBlocksFiles(target_blocks_gen);
        }
      }
      if (fixup_read_status != Status::kSuccess) {
        return fixup_read_status;
      }
    }
  }
  if (relock_status != Status::kSuccess) {
    return relock_status;
  }
  if (dir_sync_rc != 0) {
    return StatusError(
        StatusCode::kIOError,
        "directory fsync failed after checkpoint rename: " +
            std::string(::tinylamb::platform::StrError(dir_sync_errno)));
  }
  restore_unpersisted_ops.Release();
  return Status::kSuccess;
}

Status PageManager::LoadFuzzyCheckpoint(lsn_t* replay_start_lsn_out,
                                        bool* loaded_out) try {
  if (replay_start_lsn_out != nullptr) {
    *replay_start_lsn_out = 0;
  }
  if (loaded_out != nullptr) {
    *loaded_out = false;
  }
  std::error_code ec;
  const auto fsize = std::filesystem::file_size(db_name_, ec);
  if (ec || fsize == 0) {
    max_reflected_commit_end_.store(0, std::memory_order_release);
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
  struct FdCloser {
    int fd;
    explicit FdCloser(int f) : fd(f) {}
    FdCloser(const FdCloser&) = delete;
    FdCloser& operator=(const FdCloser&) = delete;
    FdCloser(FdCloser&&) = delete;
    FdCloser& operator=(FdCloser&&) = delete;
    ~FdCloser() {
      if (fd >= 0) {
        platform::CloseFile(fd);
      }
    }
  } fd_guard(fd);

  const uint64_t payload_size = fsize - sizeof(uint32_t);
  RETURN_IF_FAIL(StreamingCheckpointReader::VerifyFileCrc(fd, payload_size));

  StreamingCheckpointReader reader(fd, payload_size);
  std::array<char, 8> magic{};
  if (!reader.ReadBytes(magic.data(), magic.size()) ||
      magic != kFuzzyCheckpointMagic) {
    return Status::kCorrupt;
  }
  uint32_t version = 0;
  if (!reader.ReadU32(&version)) {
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
  uint32_t has_blocks_file = 0;
  uint64_t ckpt_blocks_gen = 0;
  uint32_t has_lsm_file = 0;
  uint64_t ckpt_lsm_gen = 0;
  page_id_t max_pid = 10;
  uint32_t free_range_count = 0;
  if (!reader.ReadU64(&replay_lsn) || !reader.ReadU64(&persisted_max_txn) ||
      !reader.ReadU32(&has_blocks_file) || !reader.ReadU64(&ckpt_blocks_gen) ||
      ckpt_blocks_gen > std::numeric_limits<uint32_t>::max() ||
      has_blocks_file > 1U || !reader.ReadU32(&has_lsm_file) ||
      !reader.ReadU64(&ckpt_lsm_gen) || has_lsm_file > 1U ||
      !reader.ReadU64(&max_pid) || !reader.ReadU32(&free_range_count) ||
      free_range_count > BoundedFreeIdSet::kMaxRanges ||
      free_range_count > reader.Remaining() / (2 * sizeof(uint64_t))) {
    return Status::kCorrupt;
  }

  uint64_t blocks_file_size = 0;
  if (has_blocks_file != 0) {
    const std::string blk_path = BlocksFilePath(ckpt_blocks_gen);
    std::error_code blk_ec;
    blocks_file_size = std::filesystem::file_size(blk_path, blk_ec);
    if (blk_ec) {
      return StatusError(StatusCode::kCorrupt,
                         "missing checkpoint companion file " + blk_path +
                             ": " + blk_ec.message());
    }
  }
  uint64_t lsm_file_size = 0;
  if (has_lsm_file != 0) {
    const std::string lsm_path = LsmFilePath(ckpt_lsm_gen);
    std::error_code lsm_ec;
    lsm_file_size = std::filesystem::file_size(lsm_path, lsm_ec);
    if (lsm_ec) {
      return StatusError(StatusCode::kCorrupt,
                         "missing checkpoint companion file " + lsm_path +
                             ": " + lsm_ec.message());
    }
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
  struct LoadRollbackGuard {
    std::function<void()> fn;
    explicit LoadRollbackGuard(std::function<void()> f) : fn(std::move(f)) {}
    LoadRollbackGuard(const LoadRollbackGuard&) = delete;
    LoadRollbackGuard& operator=(const LoadRollbackGuard&) = delete;
    LoadRollbackGuard(LoadRollbackGuard&&) = delete;
    LoadRollbackGuard& operator=(LoadRollbackGuard&&) = delete;
    ~LoadRollbackGuard() {
      if (fn) {
        fn();
      }
    }
  };
  lsm_cache_.Clear();
  CloseBlocksFileLocked();
  if (has_blocks_file != 0) {
    RETURN_IF_FAIL(OpenOrCreateBlocksFileLocked(ckpt_blocks_gen,
                                                /*truncate=*/false,
                                                &blocks_file_size));
  } else {
    blocks_generation_ = 0;
  }
  CloseLsmFileLocked();
  if (has_lsm_file != 0) {
    RETURN_IF_FAIL(OpenOrCreateLsmFileLocked(ckpt_lsm_gen,
                                             /*truncate=*/false,
                                             &lsm_file_size));
  } else {
    lsm_generation_ = 0;
  }

  ReleaseAllAccountedMemory();
  eviction_shard_cursor_ = 0;
  deferred_eviction_pids_.clear();
  evicted_page_count_.store(0, std::memory_order_relaxed);
  for (BlockShard& shard : block_shards_) {
    shard.blocks.clear();
    shard.eviction_fifo.clear();
  }
  lsm_trees_.clear();
  ReleaseAllTreeMemoryLocked();
  free_ids_.Clear();
  LoadRollbackGuard load_rollback([&]() {
    if (!load_committed) {
      lsm_cache_.Clear();
      CloseBlocksFileLocked();
      CloseLsmFileLocked();
      ReleaseAllAccountedMemory();
      eviction_shard_cursor_ = 0;
      deferred_eviction_pids_.clear();
      evicted_page_count_.store(0, std::memory_order_relaxed);
      for (BlockShard& shard : block_shards_) {
        shard.blocks.clear();
        shard.eviction_fifo.clear();
      }
      lsm_trees_.clear();
      ReleaseAllTreeMemoryLocked();
      free_ids_.Clear();
      max_page_id_ = 10;
      committed_max_page_id_.store(10, std::memory_order_release);
      max_committed_txn_id_.store(0, std::memory_order_release);
      max_reflected_commit_end_.store(0, std::memory_order_release);
    }
  });
  max_committed_txn_id_.store(persisted_max_txn, std::memory_order_release);
  unpersisted_committed_ops_.store(0, std::memory_order_relaxed);
  if (max_pid == std::numeric_limits<page_id_t>::max()) {
    return Status::kCorrupt;
  }
  max_page_id_ = std::max<page_id_t>(10, max_pid);
  committed_max_page_id_.store(max_page_id_, std::memory_order_release);

  std::vector<std::pair<page_id_t, page_id_t>> loaded_ranges(free_range_count);
  for (uint32_t i = 0; i < free_range_count; ++i) {
    if (!reader.ReadU64(&loaded_ranges[i].first) ||
        !reader.ReadU64(&loaded_ranges[i].second) ||
        loaded_ranges[i].first == 0 ||
        loaded_ranges[i].second == std::numeric_limits<page_id_t>::max() ||
        loaded_ranges[i].first > loaded_ranges[i].second ||
        (i > 0 && loaded_ranges[i].first <= loaded_ranges[i - 1].second)) {
      return Status::kCorrupt;
    }
  }
  free_ids_.LoadRanges(loaded_ranges);
  loaded_ranges.clear();

  const auto block_file_gen_u32 = static_cast<uint32_t>(ckpt_blocks_gen);
  uint32_t chunk_count = 0;
  while (true) {
    if (!reader.ReadU32(&chunk_count)) {
      return Status::kCorrupt;
    }
    if (chunk_count == 0) {
      break;
    }
    if (chunk_count >
        reader.Remaining() / (sizeof(uint64_t) + sizeof(uint32_t))) {
      return Status::kCorrupt;
    }
    for (uint32_t ci = 0; ci < chunk_count; ++ci) {
      page_id_t pid = 0;
      uint32_t tag = 0;
      if (!reader.ReadU64(&pid) || !reader.ReadU32(&tag) ||
          pid == kMetaPageId || pid == std::numeric_limits<page_id_t>::max() ||
          BlockShardFor(pid).blocks.contains(pid) ||
          evicted_pages_.Contains(pid)) {
        return Status::kCorrupt;
      }
      if ((tag & kColumnarStubSlotTag) != 0) {
        page_id_t prev_pid = 0;
        page_id_t next_pid = 0;
        lsn_t link_lsn = 0;
        const uint32_t col_rows = tag & 0x7FFFFFFFU;
        if (!reader.ReadU64(&prev_pid) || !reader.ReadU64(&next_pid) ||
            !reader.ReadU64(&link_lsn) || col_rows == 0 ||
            col_rows > RowPage::kMaxColumnarRows) {
          return Status::kCorrupt;
        }
        auto page = std::make_shared<Page>(pid, PageType::kRowPage);
        RowPage& rp = page->body.row_page;
        rp.committed_allocated_ = true;
        rp.prev_page_id_ = prev_pid;
        rp.next_page_id_ = next_pid;
        rp.committed_prev_page_id_ = prev_pid;
        rp.committed_next_page_id_ = next_pid;
        rp.committed_link_lsn_ = link_lsn;
        rp.committed_max_lsn_ = link_lsn;
        rp.columnar_row_count_ = col_rows;
        rp.committed_columnar_row_count_ = col_rows;
        page->SetPageLSN(link_lsn);
        max_page_id_ = std::max(max_page_id_, pid);
        committed_max_page_id_.store(max_page_id_, std::memory_order_release);
        AccountPageMemoryLocked(*page);
        BlockShardFor(pid).blocks[pid] = std::move(page);
        continue;
      }
      if (tag == kDiskBackedSlotTag) {
        uint64_t disk_off = 0;
        uint32_t disk_len = 0;
        if (!reader.ReadU64(&disk_off) || !reader.ReadU32(&disk_len) ||
            has_blocks_file == 0 || disk_len < kMinBlockRecordBytes ||
            disk_off > blocks_file_size ||
            disk_len > blocks_file_size - disk_off) {
          return Status::kCorrupt;
        }
        AccountEvictedDirDeltaLocked(evicted_pages_.Set(
            pid, EvictedPageDesc{.disk_offset = disk_off,
                                 .disk_length = disk_len,
                                 .file_gen = block_file_gen_u32}));
        free_ids_.Erase(pid);
        evicted_page_count_.fetch_add(1, std::memory_order_relaxed);
        max_page_id_ = std::max(max_page_id_, pid);
        committed_max_page_id_.store(max_page_id_, std::memory_order_release);
        continue;
      }

      const uint32_t nslots = tag;
      page_id_t prev_pid = 0;
      page_id_t next_pid = 0;
      lsn_t link_lsn = 0;
      if (!reader.ReadU64(&prev_pid) || !reader.ReadU64(&next_pid) ||
          !reader.ReadU64(&link_lsn) || nslots > RowPage::kMaxColumnarRows ||
          nslots > reader.Remaining() / (sizeof(uint64_t) + sizeof(uint32_t))) {
        return Status::kCorrupt;
      }
      auto page = std::make_shared<Page>(pid, PageType::kRowPage);
      RowPage& rp = page->body.row_page;
      rp.committed_allocated_ = true;
      rp.prev_page_id_ = prev_pid;
      rp.next_page_id_ = next_pid;
      rp.committed_prev_page_id_ = prev_pid;
      rp.committed_next_page_id_ = next_pid;
      rp.committed_link_lsn_ = link_lsn;
      rp.committed_max_lsn_ = link_lsn;

      auto snap = std::make_shared<PackedSlots>();
      snap->ends.reserve(nslots);
      rp.committed_lsns_.resize(nslots, 0);
      lsn_t max_slot_lsn = link_lsn;
      slot_t non_empty = 0;
      std::string val;
      for (uint32_t s = 0; s < nslots; ++s) {
        lsn_t slsn = 0;
        if (!reader.ReadU64(&slsn) || !reader.ReadString(&val)) {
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
      max_page_id_ = std::max(max_page_id_, pid);
      committed_max_page_id_.store(max_page_id_, std::memory_order_release);
      AccountPageMemoryLocked(*page);
      BlockShard& shard = BlockShardFor(pid);
      NotePageTouchedLocked(shard, *page);
      shard.blocks[pid] = std::move(page);
    }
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

  uint32_t num_trees = 0;
  if (!reader.ReadU32(&num_trees) ||
      num_trees > reader.Remaining() / (sizeof(uint64_t) + sizeof(uint8_t))) {
    return Status::kCorrupt;
  }
  for (uint32_t i = 0; i < num_trees; ++i) {
    page_id_t tid = 0;
    uint8_t storage_mode = 0;
    if (!reader.ReadU64(&tid) ||
        !reader.ReadBytes(&storage_mode, sizeof(storage_mode)) ||
        lsm_trees_.contains(tid)) {
      return Status::kCorrupt;
    }
    auto tree = std::make_unique<LsmTreeState>();
    if (storage_mode == kLsmTreeStorageDisk ||
        storage_mode == kLsmTreeStorageDiskGen) {
      if (has_lsm_file == 0) {
        return Status::kCorrupt;
      }
      uint64_t run_file_gen = ckpt_lsm_gen;
      if (storage_mode == kLsmTreeStorageDiskGen) {
        if (!reader.ReadU64(&run_file_gen) || run_file_gen == 0) {
          return Status::kCorrupt;
        }
      }
      std::shared_ptr<const ManagedLsmFile> run_file;
      uint64_t run_file_size = 0;
      if (const auto rit = retained_lsm_files_.find(run_file_gen);
          rit != retained_lsm_files_.end() && rit->second != nullptr) {
        run_file = rit->second;
        run_file_size = lsm_gen_sizes[run_file_gen];
      } else {
        const std::string gen_path = LsmFilePath(run_file_gen);
        std::error_code gen_ec;
        const auto gen_fsize = std::filesystem::file_size(gen_path, gen_ec);
        if (gen_ec) {
          return StatusError(StatusCode::kCorrupt,
                             "missing checkpoint companion file " + gen_path +
                                 ": " + gen_ec.message());
        }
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
        lsm_gen_sizes[run_file_gen] = gen_fsize;
        loaded_lsm_gens.insert(run_file_gen);
        lsm_generation_ = std::max(lsm_generation_, run_file_gen);
        run_file = std::move(handle);
        run_file_size = gen_fsize;
      }
      uint64_t entry_count = 0;
      uint32_t blk_count = 0;
      if (!reader.ReadU64(&entry_count) || !reader.ReadU32(&blk_count) ||
          blk_count >
              reader.Remaining() / (sizeof(uint64_t) + 3 * sizeof(uint32_t))) {
        return Status::kCorrupt;
      }
      LsmSortedRun run;
      run.generation = tree->next_generation++;
      run.run_id = next_lsm_run_id_.fetch_add(1, std::memory_order_relaxed);
      run.entry_count = entry_count;
      // lsm_file_mu_ is already held by lsm_file_lk above.
      run.file = std::move(run_file);
      run.blocks.resize(blk_count);
      for (uint32_t b = 0; b < blk_count; ++b) {
        LsmRunBlockMeta& bm = run.blocks[b];
        if (!reader.ReadU64(&bm.offset) || !reader.ReadU32(&bm.length) ||
            !reader.ReadU32(&bm.entry_count) ||
            !reader.ReadString(&bm.last_key) || bm.offset > run_file_size ||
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
      if (!reader.ReadU32(&nentries) ||
          nentries >
              reader.Remaining() / (sizeof(uint64_t) + 2 * sizeof(uint32_t))) {
        return Status::kCorrupt;
      }
      for (uint32_t e = 0; e < nentries; ++e) {
        lsn_t elsn = 0;
        std::string key;
        std::string val;
        if (!reader.ReadU64(&elsn) || !reader.ReadString(&key) ||
            !reader.ReadString(&val)) {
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

  std::string ool_dir;
  if (!reader.ReadString(&ool_dir)) {
    return Status::kCorrupt;
  }
  if (reader.Remaining() != 0) {
    return Status::kCorrupt;
  }
  RETURN_IF_FAIL(ool_store_.LoadDirectory(ool_dir));
  load_committed = true;
  if (has_blocks_file != 0) {
    CleanupStaleBlocksFiles(ckpt_blocks_gen);
  } else {
    CleanupStaleBlocksFiles(std::numeric_limits<uint64_t>::max());
  }
  if (has_lsm_file != 0) {
    CleanupStaleLsmFiles(loaded_lsm_gens);
  } else {
    CleanupStaleLsmFiles(std::numeric_limits<uint64_t>::max());
  }
  if (replay_start_lsn_out != nullptr) {
    *replay_start_lsn_out = replay_lsn;
  }
  if (loaded_out != nullptr) {
    *loaded_out = true;
  }
  max_reflected_commit_end_.store(replay_lsn, std::memory_order_release);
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
  // Single-threaded Pass 2 recovery invariant: ReplayCommittedRecord is
  // invoked sequentially in LSN order before the database opens to concurrent
  // traffic, so page content latches are not acquired here.
  // Lock-order note: replay cases are mutually exclusive. Each blocks_mu_ /
  // trees_mu_ acquisition below belongs to exactly one case and is released
  // before the next record, so no two of these scopes are ever nested.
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
    case LogType::kSystemAllocPage: {
      bool need_fault_in = IsRecoveryDestroyFloorCandidate(r.pid);
      if (!need_fault_in) {
        std::scoped_lock meta_lk(blocks_meta_mu_);
        need_fault_in = evicted_pages_.Find(r.pid) != nullptr;
      }
      if (need_fault_in) {
        if (const Status s = EnsurePidResident(r.pid);
            s != Status::kSuccess && s != Status::kNotExists) {
          return s;
        }
      }
      BlockShard& shard = BlockShardFor(r.pid);
      std::scoped_lock lk(shard.mu);
      std::scoped_lock meta_lk(blocks_meta_mu_);
      if (ShouldSkipRecoveryByDestroyFloorLocked(r.pid, lsn)) {
        break;
      }
      max_page_id_ = std::max(max_page_id_, r.pid);
      AdvanceCommittedMaxPageId(r.pid);
      free_ids_.Erase(r.pid);
      if (const auto [erased, dir_delta] = evicted_pages_.Erase(r.pid);
          erased) {
        evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
        AccountEvictedDirDeltaLocked(dir_delta);
      }
      auto& slot = shard.blocks[r.pid];
      if (slot == nullptr) {
        slot = std::make_shared<Page>(r.pid, PageType::kRowPage);
        slot->body.row_page.committed_allocated_ = true;
        slot->body.row_page.committed_max_lsn_ = lsn;
        slot->body.row_page.disk_dirty_ = true;
        ++slot->body.row_page.committed_seq_;
        slot->SetPageLSN(lsn);
      } else if (slot->Type() != PageType::kRowPage && lsn >= slot->PageLSN()) {
        if (slot->IsEvicted()) {
          evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
        }
        slot->PageInit(r.pid, PageType::kRowPage);
        slot->body.row_page.committed_allocated_ = true;
        slot->body.row_page.committed_max_lsn_ = lsn;
        slot->body.row_page.disk_dirty_ = true;
        ++slot->body.row_page.committed_seq_;
        slot->SetPageLSN(lsn);
      } else if (slot->Type() == PageType::kRowPage) {
        slot->body.row_page.committed_allocated_ = true;
      }
      AccountPageMemoryLocked(*slot);
      NotePageTouchedLocked(shard, *slot);
      break;
    }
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
          if (it->second->IsEvicted()) {
            evicted_page_count_.fetch_sub(1, std::memory_order_relaxed);
          }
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
    case LogType::kCompensateUpdate: {
      // Verify that every out-of-line reference in a replayed committed row
      // resolves to a sealed/persisted value with matching logical length.
      if (r.redo_data.size() >= sizeof(slot_t)) {
        slot_t sentinel = 0;
        DeserializeSlot(r.redo_data.data(), &sentinel);
        if (sentinel == kRowExtHeaderSentinel) {
          size_t off = sizeof(slot_t);
          if (r.redo_data.size() < off + 1 + sizeof(slot_t) + sizeof(slot_t)) {
            return StatusError(StatusCode::kCorrupt,
                               "truncated out-of-line row in WAL replay");
          }
          const auto ver = static_cast<uint8_t>(r.redo_data[off++]);
          if (ver != kRowOutOfLineFormatVersion) {
            return StatusError(StatusCode::kCorrupt,
                               "unsupported out-of-line row version in WAL");
          }
          slot_t enc_cnt = 0;
          off += DeserializeSlot(r.redo_data.data() + off, &enc_cnt);
          const bool has_null = (enc_cnt & kRowNullBitmapFlag) != 0;
          const auto col_cnt =
              static_cast<slot_t>(enc_cnt & kRowColumnCountMask);
          if (has_null) {
            const size_t bmp = (static_cast<size_t>(col_cnt) + 7) / 8;
            if (r.redo_data.size() - off < bmp) {
              return StatusError(StatusCode::kCorrupt,
                                 "truncated nullmap in out-of-line WAL row");
            }
            off += bmp;
          }
          if (r.redo_data.size() - off < sizeof(slot_t)) {
            return StatusError(StatusCode::kCorrupt,
                               "truncated ref_count in out-of-line WAL row");
          }
          slot_t ref_cnt = 0;
          off += DeserializeSlot(r.redo_data.data() + off, &ref_cnt);
          if (ref_cnt == 0 ||
              r.redo_data.size() - off <
                  static_cast<size_t>(ref_cnt) * OutOfLineRef::kWireBytes) {
            return StatusError(StatusCode::kCorrupt,
                               "truncated ref table in out-of-line WAL row");
          }
          for (slot_t i = 0; i < ref_cnt; ++i) {
            off += sizeof(slot_t);  // column
            OutOfLineValueId id;
            std::memcpy(id.bytes.data(), r.redo_data.data() + off,
                        OutOfLineValueId::kByteSize);
            off += OutOfLineValueId::kByteSize;
            uint64_t logical_len = 0;
            off += DeserializeU64(r.redo_data.data() + off, &logical_len);
            if (!ool_store_.HasCommittedValue(id, logical_len)) {
              return StatusError(
                  StatusCode::kCorrupt,
                  "replayed row references missing out-of-line value: " +
                      id.ToHex());
            }
          }
        }
      }
      // Only kNotExists is benign (no evicted descriptor; a fresh page will
      // be created below). Any other failure -- notably kIOError from a
      // pread of the evicted image -- must abort recovery: continuing would
      // apply the redo to a new empty page and silently lose the other
      // committed rows of that page.
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        if (const Status s = EnsurePidResident(r.pid);
            s != Status::kSuccess && s != Status::kNotExists) {
          return s;
        }
        bool skip = false;
        RETURN_IF_FAIL(EnsureRecoveryStubHydrated(r.pid, lsn, &skip));
        if (skip) {
          break;
        }
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        auto it = shard.blocks.find(r.pid);
        if ((it == shard.blocks.end() || it->second == nullptr) &&
            evicted_pages_.Contains(r.pid)) {
          continue;
        }
        max_page_id_ = std::max(max_page_id_, r.pid);
        AdvanceCommittedMaxPageId(r.pid);
        free_ids_.Erase(r.pid);
        auto& page = shard.blocks[r.pid];
        if (page == nullptr) {
          page = std::make_shared<Page>(r.pid, PageType::kRowPage);
        }
        page->type_ = PageType::kRowPage;
        RowPage& rp = page->body.row_page;
        if (rp.ApplyCommittedSlot(r.slot, r.redo_data, lsn)) {
          rp.RestoreLiveSlot(r.slot, r.redo_data);
          page->SetPageLSN(std::max(page->PageLSN(), lsn));
        }
        AccountPageMemoryLocked(*page);
        NotePageTouchedLocked(shard, *page);
        break;
      }
      break;
    }
    case LogType::kDeleteRow: {
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        if (const Status s = EnsurePidResident(r.pid);
            s != Status::kSuccess && s != Status::kNotExists) {
          return s;
        }
        bool skip = false;
        RETURN_IF_FAIL(EnsureRecoveryStubHydrated(r.pid, lsn, &skip));
        if (skip) {
          break;
        }
        std::scoped_lock lk(shard.mu);
        auto it = shard.blocks.find(r.pid);
        if (it == shard.blocks.end() || it->second == nullptr) {
          std::scoped_lock meta_lk(blocks_meta_mu_);
          if (evicted_pages_.Contains(r.pid)) {
            continue;
          }
          break;
        }
        Page* page = it->second.get();
        RowPage& rp = page->body.row_page;
        if (rp.ApplyCommittedSlot(r.slot, {}, lsn)) {
          rp.RestoreLiveSlot(r.slot, {});
          page->SetPageLSN(std::max(page->PageLSN(), lsn));
        }
        AccountPageMemoryLocked(*page);
        NotePageTouchedLocked(shard, *page);
        break;
      }
      break;
    }
    case LogType::kSetRowPageNext: {
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        if (const Status s = EnsurePidResident(r.pid);
            s != Status::kSuccess && s != Status::kNotExists) {
          return s;
        }
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        if (ShouldSkipRecoveryByDestroyFloorLocked(r.pid, lsn)) {
          break;
        }
        auto it = shard.blocks.find(r.pid);
        if ((it == shard.blocks.end() || it->second == nullptr) &&
            evicted_pages_.Contains(r.pid)) {
          continue;
        }
        max_page_id_ = std::max(max_page_id_, r.pid);
        AdvanceCommittedMaxPageId(r.pid);
        free_ids_.Erase(r.pid);
        auto& page = shard.blocks[r.pid];
        if (page == nullptr) {
          page = std::make_shared<Page>(r.pid, PageType::kRowPage);
          page->body.row_page.committed_allocated_ = true;
        }
        RowPage& rp = page->body.row_page;
        if (lsn >= rp.committed_link_lsn_) {
          rp.committed_allocated_ = true;
          rp.next_page_id_ = r.redo_pid;
          rp.committed_next_page_id_ = r.redo_pid;
          rp.committed_link_lsn_ = lsn;
          rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, lsn);
          rp.disk_dirty_ = true;
          ++rp.committed_seq_;
          page->SetPageLSN(std::max(page->PageLSN(), lsn));
        }
        AccountPageMemoryLocked(*page);
        NotePageTouchedLocked(shard, *page);
        break;
      }
      break;
    }
    case LogType::kSetRowPagePrev: {
      BlockShard& shard = BlockShardFor(r.pid);
      while (true) {
        if (const Status s = EnsurePidResident(r.pid);
            s != Status::kSuccess && s != Status::kNotExists) {
          return s;
        }
        std::scoped_lock lk(shard.mu);
        std::scoped_lock meta_lk(blocks_meta_mu_);
        if (ShouldSkipRecoveryByDestroyFloorLocked(r.pid, lsn)) {
          break;
        }
        auto it = shard.blocks.find(r.pid);
        if ((it == shard.blocks.end() || it->second == nullptr) &&
            evicted_pages_.Contains(r.pid)) {
          continue;
        }
        max_page_id_ = std::max(max_page_id_, r.pid);
        AdvanceCommittedMaxPageId(r.pid);
        free_ids_.Erase(r.pid);
        auto& page = shard.blocks[r.pid];
        if (page == nullptr) {
          page = std::make_shared<Page>(r.pid, PageType::kRowPage);
          page->body.row_page.committed_allocated_ = true;
        }
        RowPage& rp = page->body.row_page;
        if (lsn >= rp.committed_link_lsn_) {
          rp.committed_allocated_ = true;
          rp.prev_page_id_ = r.redo_pid;
          rp.committed_prev_page_id_ = r.redo_pid;
          rp.committed_link_lsn_ = lsn;
          rp.committed_max_lsn_ = std::max(rp.committed_max_lsn_, lsn);
          rp.disk_dirty_ = true;
          ++rp.committed_seq_;
          page->SetPageLSN(std::max(page->PageLSN(), lsn));
        }
        AccountPageMemoryLocked(*page);
        NotePageTouchedLocked(shard, *page);
        break;
      }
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
      LsmTreeState* tree = nullptr;
      {
        std::scoped_lock lk(trees_mu_);
        tree = GetOrCreateTreeLocked(r.pid);
      }
      bool should_maybe_flush = false;
      {
        std::unique_lock tlk(tree->mutex);
        if (lsn >= tree->committed_destroy_lsn) {
          if (!is_delete) {
            tree->destroyed = false;
            tree->committed_destroyed = false;
          }
          lsn_t existing_lsn = 0;
          std::string committed_val;
          // LsmLookupCommittedLocked returns StatusOr<bool>: `!` on it tests
          // "the lookup failed", not "the key is absent". That read every
          // missing key as a live empty entry, so the delta merge below
          // failed and the whole post-image (including positions inserted
          // by uncommitted loser transactions) became the committed list.
          ASSIGN_OR_RETURN(bool, committed_found,
                           LsmLookupCommittedLocked(
                               *tree, r.key, &committed_val, &existing_lsn));
          bool committed_del = !committed_found;
          const bool before_del = !is_delete && !r.lsm_had_prev;
          const std::string_view before_bytes =
              before_del ? std::string_view{} : std::string_view(r.undo_data);
          const std::string_view after_bytes =
              is_delete ? std::string_view{} : std::string_view(r.redo_data);
          // Fuzzy checkpoints can persist a later-LSN transaction's commit on
          // a shared index-list key while an earlier-LSN transaction commits
          // after the checkpoint. Recovery replays in strict LSN order, so
          // applying index-list deltas regardless of existing_lsn preserves
          // both commits while letting any subsequent record for the same
          // RowPosition overwrite in LSN order.
          if (TryApplyIndexListDelta(r.key, before_bytes, before_del,
                                     after_bytes, is_delete, &committed_val,
                                     &committed_del)) {
            tree->SetCommittedEntryLocked(
                r.key, LsmTreeState::CommittedEntry{
                           .value = std::move(committed_val),
                           .deleted = committed_del,
                           .committed_lsn = std::max(lsn, existing_lsn),
                       });
          } else if (lsn >= existing_lsn) {
            tree->SetCommittedEntryLocked(
                r.key, LsmTreeState::CommittedEntry{
                           .value = is_delete ? std::string() : r.redo_data,
                           .deleted = is_delete,
                           .committed_lsn = lsn,
                       });
          }
          AccountTreeMemoryLocked(*tree);
          const size_t lsm_limit = EffectiveLsmWriteBufferLimit();
          const size_t per_tree_flush =
              std::max<size_t>(size_t{64} << 10, lsm_limit / 4);
          should_maybe_flush =
              TreeEligibleForFlushLocked(*tree, per_tree_flush, lsm_limit) ||
              total_committed_lsm_mem_bytes_.load(std::memory_order_relaxed) >
                  lsm_limit;
        }
      }
      if (should_maybe_flush) {
        MaybeFlushLsmWriteBuffers(r.pid);
      }
      break;
    }
    case LogType::kLsmDestroy: {
      LsmTreeState* tree = nullptr;
      {
        std::scoped_lock lk(trees_mu_);
        tree = GetOrCreateTreeLocked(r.pid);
      }
      std::unique_lock tlk(tree->mutex);
      if (lsn >= tree->committed_destroy_lsn) {
        ++tree->destroy_epoch;
        tree->destroyed = true;
        tree->committed_destroyed = true;
        tree->committed_destroy_lsn = lsn;
        for (const LsmSortedRun& old_r : tree->runs) {
          lsm_cache_.InvalidateRun(old_r.run_id);
        }
        tree->ClearAllEntriesLocked();
        AccountTreeMemoryLocked(*tree);
      }
      break;
    }
    default:
      break;
  }
  txn_id_t cur_max = max_committed_txn_id_.load(std::memory_order_relaxed);
  while (r.owner > cur_max && !max_committed_txn_id_.compare_exchange_weak(
                                  cur_max, r.owner, std::memory_order_release,
                                  std::memory_order_relaxed)) {
  }
  const bool switched_page = (r.pid != last_replay_pid_);
  last_replay_pid_ = r.pid;
  const size_t limit = EffectiveBufferPoolLimit();
  const size_t resident = resident_bytes_.load(std::memory_order_relaxed);
  if (switched_page) {
    same_page_replay_streak_ = 0;
  } else if (resident > limit) {
    ++same_page_replay_streak_;
  }
  constexpr uint32_t kMaxSamePageReplayStreak = 64;
  if (resident > limit &&
      (switched_page || same_page_replay_streak_ >= kMaxSamePageReplayStreak ||
       (resident - limit) > (limit / 2))) {
    same_page_replay_streak_ = 0;
    MaybeEvictIfOverBudget(limit * 7 / 8);
  }
  return Status::kSuccess;
}

page_id_t PageManager::GetTableTail(page_id_t first_page,
                                    page_id_t catalog_hint) {
  std::scoped_lock lock(table_tails_mu_);
  auto [it, inserted] = table_tails_.try_emplace(
      first_page, catalog_hint != 0 ? catalog_hint : first_page);
  if (!inserted && it->second == 0) {
    it->second = catalog_hint != 0 ? catalog_hint : first_page;
  }
  return it->second;
}

page_id_t PageManager::GetTableTailFor(txn_id_t viewer, page_id_t first_page,
                                       page_id_t catalog_hint) {
  std::scoped_lock lock(table_tails_mu_);
  const auto res = tail_reservations_.find(first_page);
  if (res != tail_reservations_.end() && res->second.owner == viewer &&
      res->second.new_tail != 0) {
    return res->second.new_tail;
  }
  auto [it, inserted] = table_tails_.try_emplace(
      first_page, catalog_hint != 0 ? catalog_hint : first_page);
  if (!inserted && it->second == 0) {
    it->second = catalog_hint != 0 ? catalog_hint : first_page;
  }
  return it->second;
}

Status PageManager::TryReserveTableTail(txn_id_t owner, page_id_t first_page,
                                        page_id_t expected) {
  std::scoped_lock lock(table_tails_mu_);
  if (expected == 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "table tail reservation predecessor must be non-zero");
  }
  const auto res = tail_reservations_.find(first_page);
  if (res != tail_reservations_.end()) {
    if (res->second.owner == owner) {
      const page_id_t visible_tail = res->second.new_tail != 0
                                         ? res->second.new_tail
                                         : res->second.predecessor;
      return visible_tail == expected ? Status::kSuccess : Status::kConflicts;
    }
    return Status::kConflicts;
  }
  const auto tail = table_tails_.find(first_page);
  if (tail != table_tails_.end() && tail->second != expected) {
    return Status::kConflicts;
  }
  table_tails_[first_page] = expected;
  tail_reservations_[first_page] =
      TailReservation{.owner = owner, .predecessor = expected, .new_tail = 0};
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

Status PageManager::ReserveTableTailImpl(txn_id_t owner, page_id_t first_page,
                                         page_id_t expected,
                                         const Transaction* watcher) {
  txn_id_t recorded_holder = 0;
  struct WaitCleanup {
    WaitCleanup(const Transaction* transaction, txn_id_t* holder)
        : watcher(transaction), recorded_holder(holder) {}
    WaitCleanup(const WaitCleanup&) = delete;
    WaitCleanup& operator=(const WaitCleanup&) = delete;
    WaitCleanup(WaitCleanup&&) = delete;
    WaitCleanup& operator=(WaitCleanup&&) = delete;
    const Transaction* watcher;
    txn_id_t* recorded_holder;
    // P144: exception-unwind fallback only. Destroyed after |lock| unlocks
    // table_tails_mu_ because ClearWaitForHolder takes transaction-manager
    // latches that docs/lock_order.md forbids acquiring under table_tails_mu_.
    ~WaitCleanup() {
      if (watcher != nullptr && *recorded_holder != 0) {
        watcher->ClearWaitForHolder();
        watcher->DebugSetPhase(nullptr);
      }
    }
  } cleanup{watcher, &recorded_holder};
  std::unique_lock lock(table_tails_mu_);
  // A transaction may grow several tables (multi-table INSERT ... SELECT
  // chains, bulk loads that touch two tables before committing).  Holding
  // one tail while *waiting* for another could close a wait-for cycle, so
  // the no-wait rule below applies only when the wanted tail is held by a
  // different transaction; an uncontended tail is always granted.
  const auto holds_other_tail = [&]() {
    return std::ranges::any_of(tail_reservations_, [&](const auto& entry) {
      return entry.second.owner == owner && entry.first != first_page;
    });
  };
  const auto start = std::chrono::steady_clock::now();
  const auto deadline = start + kTableTailWaitTimeout;
  bool waited = false;
  std::optional<Status> early_result;
  for (;;) {
    if (watcher != nullptr && watcher->IsWounded()) {
      early_result =
          StatusError(StatusCode::kConflicts,
                      "wounded while waiting for table tail reservation");
      break;
    }
    const auto res = tail_reservations_.find(first_page);
    if (res == tail_reservations_.end()) {
      if (watcher != nullptr && recorded_holder != 0) {
        // Clear the wait-for edge with table_tails_mu_ released, then re-check
        // tail_reservations_ after relocking so a concurrent waiter that
        // installed a reservation during the unlock gap is never overwritten.
        lock.unlock();
        watcher->ClearWaitForHolder();
        watcher->DebugSetPhase(nullptr);
        recorded_holder = 0;
        lock.lock();
        continue;
      }
      break;
    }
    if (res->second.owner == owner) {
      const page_id_t visible_tail = res->second.new_tail != 0
                                         ? res->second.new_tail
                                         : res->second.predecessor;
      early_result =
          visible_tail == expected ? Status::kSuccess : Status::kConflicts;
      break;
    }
    if (watcher != nullptr && watcher->NoWaitForConflicts()) {
      early_result =
          StatusError(StatusCode::kConflicts,
                      "table tail reservation held by another transaction");
      break;
    }
    if (holds_other_tail()) {
      early_result =
          StatusError(StatusCode::kConflicts,
                      "table tail is reserved by another transaction while "
                      "this transaction holds a different table tail");
      break;
    }
    if (watcher != nullptr && res->second.owner != recorded_holder) {
      recorded_holder = res->second.owner;
      watcher->DebugSetPhase("tail-reservation-wait");
      // P144: register the wait-for edge with the tail lock released; the
      // loop-top re-check below keeps the reservation state fresh (no lost
      // wakeup: publication before we sleep is observed on the next pass).
      const txn_id_t notify = recorded_holder;
      lock.unlock();
      watcher->NoteWaitForHolder(notify, RowPosition(first_page, 0));
      lock.lock();
      continue;
    }
    waited = true;
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      early_result = StatusError(StatusCode::kConflicts,
                                 "table tail reservation wait timed out");
      break;
    }
    table_tails_cv_.wait_for(
        lock, std::min(kTableTailWaitSlice,
                       std::chrono::duration_cast<std::chrono::milliseconds>(
                           deadline - now)));
  }
  if (watcher != nullptr && recorded_holder != 0) {
    lock.unlock();
    watcher->ClearWaitForHolder();
    watcher->DebugSetPhase(nullptr);
    recorded_holder = 0;
    lock.lock();
  }
  if (early_result) {
    return *early_result;
  }
  if (waited) {
    const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - start)
                        .count();
    if (ns >= 1'000'000) {
      tail_wait_count_.fetch_add(1, std::memory_order_relaxed);
      tail_wait_ns_.fetch_add(static_cast<uint64_t>(ns),
                              std::memory_order_relaxed);
    }
  }
  const auto tail = table_tails_.find(first_page);
  if (tail != table_tails_.end() && tail->second != expected) {
    return Status::kConflicts;
  }
  table_tails_[first_page] = expected;
  tail_reservations_[first_page] =
      TailReservation{.owner = owner, .predecessor = expected, .new_tail = 0};
  return Status::kSuccess;
}

Status PageManager::LinkReservedTableTail(txn_id_t owner, page_id_t first_page,
                                          page_id_t predecessor,
                                          page_id_t successor) {
  std::scoped_lock lock(table_tails_mu_);
  const auto res = tail_reservations_.find(first_page);
  if (res == tail_reservations_.end() || res->second.owner != owner) {
    return Status::kConflicts;
  }
  const page_id_t current_tail = res->second.new_tail != 0
                                     ? res->second.new_tail
                                     : res->second.predecessor;
  if (current_tail != predecessor) {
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
  txn_id_t recorded_holder = 0;
  struct WaitCleanup {
    WaitCleanup(const Transaction* transaction, txn_id_t* holder)
        : watcher(transaction), recorded_holder(holder) {}
    WaitCleanup(const WaitCleanup&) = delete;
    WaitCleanup& operator=(const WaitCleanup&) = delete;
    WaitCleanup(WaitCleanup&&) = delete;
    WaitCleanup& operator=(WaitCleanup&&) = delete;
    const Transaction* watcher;
    txn_id_t* recorded_holder;
    // P144: exception-unwind fallback only; destroyed after |lock| unlocks
    // table_tails_mu_ (transaction-manager latches are forbidden under the
    // tail lock, docs/lock_order.md).
    ~WaitCleanup() {
      if (watcher != nullptr && *recorded_holder != 0) {
        watcher->ClearWaitForHolder();
        watcher->DebugSetPhase(nullptr);
      }
    }
  } cleanup{watcher, &recorded_holder};
  std::unique_lock lock(table_tails_mu_);
  const auto deadline =
      std::chrono::steady_clock::now() + kTableTailWaitTimeout;
  std::optional<Status> early_result;
  for (;;) {
    const auto it = unpublished_tail_pages_.find(page_id);
    if (it == unpublished_tail_pages_.end()) {
      early_result = Status::kSuccess;
      break;
    }
    if (it->second.first_page != first_page || it->second.poisoned) {
      early_result = Status::kCorrupt;
      break;
    }
    if (it->second.owner == viewer) {
      early_result = Status::kSuccess;
      break;
    }
    if (watcher != nullptr && watcher->NoWaitForConflicts()) {
      early_result =
          StatusError(StatusCode::kConflicts, "table tail is unpublished");
      break;
    }
    if (watcher != nullptr && watcher->IsWounded()) {
      early_result =
          StatusError(StatusCode::kConflicts,
                      "wounded while waiting for unpublished table tail");
      break;
    }
    if (watcher != nullptr && it->second.owner != recorded_holder) {
      recorded_holder = it->second.owner;
      watcher->DebugSetPhase("tail-page-wait");
      // P144: register with the tail lock released (see ReserveTableTailImpl).
      const txn_id_t notify = recorded_holder;
      lock.unlock();
      watcher->NoteWaitForHolder(notify, RowPosition(first_page, 0));
      lock.lock();
      continue;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      early_result = StatusError(StatusCode::kConflicts,
                                 "unpublished table tail wait timed out");
      break;
    }
    table_tails_cv_.wait_for(
        lock, std::min(kTableTailWaitSlice,
                       std::chrono::duration_cast<std::chrono::milliseconds>(
                           deadline - now)));
  }
  if (watcher != nullptr && recorded_holder != 0) {
    lock.unlock();
    watcher->ClearWaitForHolder();
    watcher->DebugSetPhase(nullptr);
    recorded_holder = 0;
    lock.lock();
  }
  return *early_result;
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
  // Table-tail helpers take table_tails_mu_ (a documented leaf lock) alone:
  // the adjacent helpers' scoped_locks are sequential, never nested, so their
  // proximity in this file cannot create an acquisition-order cycle.
  std::scoped_lock lock(table_tails_mu_);
  for (auto it = tail_reservations_.begin(); it != tail_reservations_.end();) {
    if (it->second.owner != owner) {
      ++it;
      continue;
    }
    if (resolution == TableTailResolution::kPublish &&
        it->second.new_tail != 0) {
      try {
        table_tails_[it->first] = it->second.new_tail;
      } catch (...) {
        // table_tails_ is a hint cache; erasing any stale entry forces a
        // fresh chain walk on the next lookup without leaking an exception.
        table_tails_.erase(it->first);
      }
    } else if (resolution == TableTailResolution::kDiscard) {
      try {
        table_tails_[it->first] = it->second.predecessor;
      } catch (...) {
        table_tails_.erase(it->first);
      }
    }
    it = tail_reservations_.erase(it);
  }
  for (auto it = unpublished_tail_pages_.begin();
       it != unpublished_tail_pages_.end();) {
    if (it->second.owner != owner) {
      ++it;
      continue;
    }
    if (resolution == TableTailResolution::kPoison) {
      it->second.poisoned = true;
      ++it;
      continue;
    }
    it = unpublished_tail_pages_.erase(it);
  }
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
  for (auto it = unpublished_tail_pages_.begin();
       it != unpublished_tail_pages_.end();) {
    if (it->second.first_page == first_page) {
      it = unpublished_tail_pages_.erase(it);
    } else {
      ++it;
    }
  }
  table_tails_cv_.notify_all();
}

void PageManager::NotifyTableTailWaiters() {
  std::scoped_lock lock(table_tails_mu_);
  table_tails_cv_.notify_all();
}

}  // namespace tinylamb
