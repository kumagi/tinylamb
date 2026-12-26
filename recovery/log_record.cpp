/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "recovery/log_record.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "common/crc32c.hpp"
#include "common/log_message.hpp"
#include "common/serdes.hpp"
#include "type/out_of_line_ref.hpp"

namespace tinylamb {

namespace {
constexpr size_t kHeaderBytes = 26, kTrailerBytes = 4, kValueIdBytes = 16,
                 kSealBytes = 20;
static_assert(OutOfLineValueId::kByteSize == kValueIdBytes);

template <typename... Ts>
void WritePods(char* dst, size_t* off, Ts... vals) {
  ((std::memcpy(dst + *off, &vals, sizeof(vals)), *off += sizeof(vals)), ...);
}
template <typename... Ts>
void ReadPods(const char* src, size_t* off, Ts*... outs) {
  ((std::memcpy(outs, src + *off, sizeof(*outs)), *off += sizeof(*outs)), ...);
}

constexpr uint8_t P = 1, L = 2, S = 4, K = 8, R = 16, U = 32;
static_assert(static_cast<uint8_t>(LogType::kValueSeal) == 19);
static_assert(static_cast<uint8_t>(LogType::kTableLayoutMeta) == 20);
constexpr std::array<uint8_t, 21> kMasks = {
    0,     0, P | S | R, P | S | R | U, P | S | U, P | S | R, P | L,
    P | L, P, P,         P | K | R | U, P | K | U, P,         0,
    0,     0, 0,         P | K | R,     P | K | R, K | R,     P | L | S | R};
constexpr std::array<const char*, 21> kNames = {
    "kUnknown",           "kBegin",          "kInsertRow",
    "kUpdateRow",         "kDeleteRow",      "kCompensateUpdate",
    "kSetRowPageNext",    "kSetRowPagePrev", "kSystemAllocPage",
    "kSystemDestroyPage", "kLsmPut",         "kLsmDelete",
    "kLsmDestroy",        "kCommit",         "kAbort",
    "kBeginCheckpoint",   "kEndCheckpoint",  "kLsmPutBatch",
    "kValueChunk",        "kValueSeal",      "kTableLayoutMeta"};

constexpr uint8_t LayoutMask(LogType t) noexcept {
  const auto i = static_cast<size_t>(t);
  return i < kMasks.size() ? kMasks[i] : 0;
}
constexpr size_t FixedFieldBytes(uint8_t m) noexcept {
  return ((m & P) != 0 ? sizeof(page_id_t) : 0) +
         ((m & L) != 0 ? sizeof(page_id_t) * 2 : 0) +
         ((m & S) != 0 ? sizeof(slot_t) : 0);
}

void WriteStr32(char* dst, size_t* off, std::string_view sv) {
  if (sv.size() > std::numeric_limits<uint32_t>::max()) {
    LOG(FATAL) << "WAL string payload exceeds 4GiB: " << sv.size();
  }
  const auto n = static_cast<uint32_t>(sv.size());
  WritePods(dst, off, n);
  if (n > 0) {
    std::memcpy(dst + *off, sv.data(), n);
    *off += n;
  }
}

bool ReadStr32(const char* src, size_t end, size_t* off, std::string* out) {
  if (end - *off < sizeof(uint32_t)) {
    return false;
  }
  uint32_t n = 0;
  ReadPods(src, off, &n);
  if (n > end - *off) {
    return false;
  }
  out->assign(src + *off, n);
  *off += n;
  return true;
}

LogRecord MakeRow(lsn_t p, txn_id_t t, LogType ty, page_id_t pid, slot_t sl,
                  std::string_view r, std::string_view u) {
  LogRecord rec(p, t, ty);
  rec.pid = pid;
  rec.slot = sl;
  rec.redo_data.assign(r);
  rec.undo_data.assign(u);
  return rec;
}
LogRecord MakeLinks(lsn_t p, txn_id_t t, LogType ty, page_id_t pid, page_id_t r,
                    page_id_t u) {
  LogRecord rec(p, t, ty);
  rec.pid = pid;
  rec.redo_pid = r;
  rec.undo_pid = u;
  return rec;
}
LogRecord MakeLsm(lsn_t p, txn_id_t t, LogType ty, page_id_t pid,
                  std::string_view k, std::string_view r, std::string_view u,
                  bool hp = false) {
  LogRecord rec(p, t, ty);
  rec.pid = pid;
  rec.key.assign(k);
  rec.redo_data.assign(r);
  rec.undo_data.assign(u);
  rec.lsm_had_prev = hp;
  return rec;
}

void RequireValueId(std::string_view id, const char* caller) {
  if (id.size() != kValueIdBytes) {
    LOG(FATAL) << caller << " requires " << kValueIdBytes
               << "-byte value_id, got " << id.size();
  }
}

// kLsmPutBatch prefix list: u32 count, then per key LE u16 length + bytes.
template <typename Fn>
bool VisitBatchPrefixes(std::string_view packed, std::string_view suffix,
                        Fn&& on_prefix) {
  size_t off = 0;
  uint32_t count = 0;
  if (packed.size() < sizeof(count)) {
    return false;
  }
  std::memcpy(&count, packed.data(), sizeof(count));
  off = sizeof(count);
  if (count == 0 || count > LogRecord::kMaxLsmBatchKeys) {
    return false;
  }
  std::string prev_key, cur_key;
  for (uint32_t i = 0; i < count; ++i) {
    if (packed.size() - off < sizeof(uint16_t)) {
      return false;
    }
    const size_t len =
        static_cast<uint8_t>(packed[off]) |
        (static_cast<size_t>(static_cast<uint8_t>(packed[off + 1])) << 8U);
    off += sizeof(uint16_t);
    if (len > packed.size() - off) {
      return false;
    }
    const std::string_view pfx = packed.substr(off, len);
    off += len;
    cur_key.assign(pfx).append(suffix);
    if (i > 0 && !(prev_key < cur_key)) {
      return false;
    }
    prev_key.swap(cur_key);
    on_prefix(pfx);
  }
  return off == packed.size();
}
}  // namespace

LogRecord::LogRecord(lsn_t prev, txn_id_t txn, LogType log_type)
    : prev_lsn(prev), owner(txn), type(log_type) {}
LogRecord LogRecord::InsertingLogRecord(lsn_t p, txn_id_t t, page_id_t pid,
                                        slot_t sl, std::string_view r) {
  return MakeRow(p, t, LogType::kInsertRow, pid, sl, r, {});
}
LogRecord LogRecord::UpdatingLogRecord(lsn_t p, txn_id_t t, page_id_t pid,
                                       slot_t sl, std::string_view r,
                                       std::string_view u) {
  return MakeRow(p, t, LogType::kUpdateRow, pid, sl, r, u);
}
LogRecord LogRecord::CompensateUpdatingLogRecord(lsn_t p, txn_id_t t,
                                                 page_id_t pid, slot_t sl,
                                                 std::string_view r) {
  return MakeRow(p, t, LogType::kCompensateUpdate, pid, sl, r, {});
}
LogRecord LogRecord::DeletingLogRecord(lsn_t p, txn_id_t t, page_id_t pid,
                                       slot_t sl, std::string_view u) {
  return MakeRow(p, t, LogType::kDeleteRow, pid, sl, {}, u);
}
LogRecord LogRecord::SetRowPageNextLogRecord(lsn_t p, txn_id_t t, page_id_t pid,
                                             page_id_t r, page_id_t u) {
  return MakeLinks(p, t, LogType::kSetRowPageNext, pid, r, u);
}
LogRecord LogRecord::SetRowPagePrevLogRecord(lsn_t p, txn_id_t t, page_id_t pid,
                                             page_id_t r, page_id_t u) {
  return MakeLinks(p, t, LogType::kSetRowPagePrev, pid, r, u);
}
LogRecord LogRecord::AllocatePageLogRecord(lsn_t prev, txn_id_t txn,
                                           page_id_t page_id,
                                           PageType new_page_type) {
  LogRecord r(prev, txn, LogType::kSystemAllocPage);
  r.pid = page_id;
  r.allocated_page_type = new_page_type;
  return r;
}
LogRecord LogRecord::DestroyPageLogRecord(lsn_t prev, txn_id_t txn,
                                          page_id_t page_id) {
  return MakeLsm(prev, txn, LogType::kSystemDestroyPage, page_id, {}, {}, {});
}
LogRecord LogRecord::LsmPutLogRecord(lsn_t prev, txn_id_t txn,
                                     page_id_t tree_id, std::string_view key,
                                     std::string_view value,
                                     std::string_view prev_value,
                                     bool had_prev) {
  return MakeLsm(prev, txn, LogType::kLsmPut, tree_id, key, value, prev_value,
                 had_prev);
}
LogRecord LogRecord::LsmDeleteLogRecord(lsn_t prev, txn_id_t txn,
                                        page_id_t tree_id, std::string_view key,
                                        std::string_view prev_value) {
  return MakeLsm(prev, txn, LogType::kLsmDelete, tree_id, key, {}, prev_value,
                 true);
}
LogRecord LogRecord::LsmDestroyLogRecord(lsn_t prev, txn_id_t txn,
                                         page_id_t tree_id) {
  return MakeLsm(prev, txn, LogType::kLsmDestroy, tree_id, {}, {}, {});
}
LogRecord LogRecord::LsmPutBatchLogRecord(
    lsn_t prev, txn_id_t txn, page_id_t tree_id, std::string_view suffix,
    const std::vector<std::string>& prefixes) {
  LogRecord ret =
      MakeLsm(prev, txn, LogType::kLsmPutBatch, tree_id, suffix, {}, {});
  size_t bytes = sizeof(uint32_t);
  for (const std::string& pfx : prefixes) {
    bytes += sizeof(uint16_t) + pfx.size();
  }
  ret.redo_data.resize(bytes);
  size_t off = 0;
  char* out = ret.redo_data.data();
  WritePods(out, &off, static_cast<uint32_t>(prefixes.size()));
  for (const std::string& pfx : prefixes) {
    out[off++] = static_cast<char>(pfx.size() & 0xFFU);
    out[off++] = static_cast<char>((pfx.size() >> 8U) & 0xFFU);
    if (!pfx.empty()) {
      std::copy(pfx.begin(), pfx.end(), out + off);
      off += pfx.size();
    }
  }
  return ret;
}

std::vector<std::string> LogRecord::LsmBatchKeys() const {
  std::vector<std::string> keys;
  if (type == LogType::kLsmPutBatch &&
      !VisitBatchPrefixes(redo_data, key, [&](std::string_view prefix) {
        keys.emplace_back(prefix).append(key);
      })) {
    keys.clear();
  }
  return keys;
}

bool LogRecord::LsmBatchContainsKey(std::string_view full_key) const {
  if (type != LogType::kLsmPutBatch || full_key.size() < key.size() ||
      full_key.substr(full_key.size() - key.size()) != key) {
    return false;
  }
  const std::string_view wanted =
      full_key.substr(0, full_key.size() - key.size());
  bool found = false;
  return VisitBatchPrefixes(
             redo_data, key,
             [&](std::string_view p) { found = found || (p == wanted); }) &&
         found;
}

std::vector<LogRecord> LogRecord::ExpandLsmPutBatch() const {
  std::vector<LogRecord> records;
  for (std::string& full : LsmBatchKeys()) {
    LogRecord put = LsmPutLogRecord(prev_lsn, owner, pid, full, {});
    put.record_lsn = record_lsn;
    records.push_back(std::move(put));
  }
  return records;
}

LogRecord LogRecord::ValueChunkLogRecord(lsn_t prev, txn_id_t txn,
                                         std::string_view value_id_bytes,
                                         uint32_t chunk_no,
                                         std::string_view payload) {
  RequireValueId(value_id_bytes, "ValueChunkLogRecord");
  return MakeLsm(prev, txn, LogType::kValueChunk, chunk_no, value_id_bytes,
                 payload, {});
}
LogRecord LogRecord::ValueSealLogRecord(lsn_t prev, txn_id_t txn,
                                        std::string_view value_id_bytes,
                                        uint64_t total_length,
                                        uint32_t chunk_size,
                                        uint32_t chunk_count,
                                        uint32_t whole_crc32c) {
  RequireValueId(value_id_bytes, "ValueSealLogRecord");
  LogRecord ret =
      MakeLsm(prev, txn, LogType::kValueSeal,
              std::numeric_limits<page_id_t>::max(), value_id_bytes, {}, {});
  ret.redo_data.resize(kSealBytes);
  size_t off = 0;
  WritePods(ret.redo_data.data(), &off, total_length, chunk_size, chunk_count,
            whole_crc32c);
  return ret;
}
bool LogRecord::DecodeValueSeal(uint64_t* total_length, uint32_t* chunk_size,
                                uint32_t* chunk_count,
                                uint32_t* whole_crc32c) const {
  if (type != LogType::kValueSeal || key.size() != kValueIdBytes ||
      redo_data.size() != kSealBytes || total_length == nullptr ||
      chunk_size == nullptr || chunk_count == nullptr ||
      whole_crc32c == nullptr) {
    return false;
  }
  size_t off = 0;
  ReadPods(redo_data.data(), &off, total_length, chunk_size, chunk_count,
           whole_crc32c);
  return true;
}

namespace {
bool DecodeDeletedDeltaPayload(std::string_view redo_data,
                               uint64_t* out) noexcept {
  if (redo_data.empty()) {
    *out = 0;
    return true;
  }
  if (redo_data.size() != sizeof(uint64_t)) {
    return false;
  }
  uint64_t val = 0;
  DeserializeU64(redo_data.data(), &val);
  if (val == 0) {
    return false;
  }
  *out = val;
  return true;
}
}  // namespace

bool LogRecord::DecodeTableLayoutMetaDeletedDelta(
    uint64_t* deleted_delta_out) const noexcept {
  return type == LogType::kTableLayoutMeta && deleted_delta_out != nullptr &&
         DecodeDeletedDeltaPayload(redo_data, deleted_delta_out);
}

bool LogRecord::IsValidTableLayoutMeta(page_id_t first_pid,
                                       uint64_t layout_epoch,
                                       uint64_t mutation_delta,
                                       uint16_t meta_flags,
                                       std::string_view redo_data) noexcept {
  if (first_pid == 0 || first_pid == std::numeric_limits<page_id_t>::max()) {
    return false;
  }
  if ((meta_flags & ~kLayoutMetaValidMask) != 0) {
    return false;
  }
  uint64_t deleted_delta = 0;
  if (!DecodeDeletedDeltaPayload(redo_data, &deleted_delta)) {
    return false;
  }
  if ((meta_flags & kLayoutMetaDrop) != 0) {
    return meta_flags == kLayoutMetaDrop && layout_epoch == 0 &&
           mutation_delta == 0 && deleted_delta == 0;
  }
  return layout_epoch != 0 && deleted_delta <= mutation_delta;
}

LogRecord LogRecord::TableLayoutMetaLogRecord(lsn_t prev, txn_id_t txn,
                                              page_id_t first_pid,
                                              uint64_t layout_epoch,
                                              uint64_t mutation_delta,
                                              uint16_t meta_flags,
                                              uint64_t deleted_mutation_delta) {
  LogRecord rec(prev, txn, LogType::kTableLayoutMeta);
  rec.pid = first_pid;
  rec.redo_pid = layout_epoch;
  rec.undo_pid = mutation_delta;
  rec.slot = meta_flags;
  if (deleted_mutation_delta != 0) {
    rec.redo_data.resize(sizeof(uint64_t));
    SerializeU64(rec.redo_data.data(), deleted_mutation_delta);
  }
  return rec;
}

size_t LogRecord::Size() const {
  const uint8_t m = LayoutMask(type);
  return kHeaderBytes + FixedFieldBytes(m) +
         ((m & K) != 0 ? 4 + key.size() : 0) +
         ((m & R) != 0 ? 4 + redo_data.size() : 0) +
         ((m & U) != 0 ? 4 + undo_data.size() : 0) + kTrailerBytes;
}

void LogRecord::SerializeTo(std::string* dst) const {
  const size_t total = Size();
  dst->resize(total);
  char* buf = dst->data();
  size_t off = 0;
  WritePods(buf, &off, kLogRecordMagic, kCurrentVersion,
            static_cast<uint32_t>(total));
  off += SerializePID(buf + off, prev_lsn);
  off += SerializeU64(buf + off, owner);
  buf[off++] = static_cast<char>(type);
  buf[off++] = static_cast<char>(
      (lsm_had_prev ? 1U : 0U) |
      (static_cast<unsigned>(static_cast<uint8_t>(allocated_page_type)) << 1U));
  const uint8_t m = LayoutMask(type);
  for (const auto [bit, v] :
       {std::pair{P, pid}, {L, redo_pid}, {L, undo_pid}}) {
    if ((m & bit) != 0) {
      off += SerializePID(buf + off, v);
    }
  }
  if ((m & S) != 0) {
    off += SerializeSlot(buf + off, slot);
  }
  for (const auto [bit, s] :
       {std::pair{K, &key}, {R, &redo_data}, {U, &undo_data}}) {
    if ((m & bit) != 0) {
      WriteStr32(buf, &off, *s);
    }
  }
  size_t crc_off = total - kTrailerBytes;
  WritePods(buf, &crc_off, Crc32C(buf, crc_off));
}

std::string LogRecord::Serialize() const {
  std::string out;
  SerializeTo(&out);
  return out;
}

size_t LogRecord::Deserialize(const char* src, size_t max_bytes) {
  const auto fail = [this]() -> size_t {
    *this = LogRecord{};
    // Reset record_lsn to 0 so failed decode is not mistaken for live record.
    record_lsn = 0;
    return 0;
  };
  *this = LogRecord{};
  constexpr size_t kMinBytes = kHeaderBytes + kTrailerBytes;
  if (src == nullptr || max_bytes < kMinBytes) {
    return fail();
  }
  size_t off = 0;
  uint16_t magic = 0, version = 0;
  uint32_t total = 0;
  ReadPods(src, &off, &magic, &version, &total);
  if (magic != kLogRecordMagic || version != kCurrentVersion ||
      total < kMinBytes || total > max_bytes) {
    return fail();
  }
  const size_t body_end = total - kTrailerBytes;
  uint32_t stored_crc = 0;
  std::memcpy(&stored_crc, src + body_end, sizeof(stored_crc));
  if (stored_crc != Crc32C(src, body_end)) {
    return fail();
  }
  off += DeserializePID(src + off, &prev_lsn);
  off += DeserializeU64(src + off, &owner);
  uint8_t raw_type = 0, flags = 0;
  ReadPods(src, &off, &raw_type, &flags);
  lsm_had_prev = (flags & 1U) != 0;
  const uint8_t raw_page_type = flags >> 1U;
  if (raw_type == 0 ||
      raw_type > static_cast<uint8_t>(LogType::kTableLayoutMeta) ||
      raw_page_type > static_cast<uint8_t>(PageType::kRowPage)) {
    return fail();
  }
  type = static_cast<LogType>(raw_type);
  allocated_page_type = static_cast<PageType>(raw_page_type);
  const uint8_t m = LayoutMask(type);
  if (FixedFieldBytes(m) > body_end - off) {
    return fail();
  }
  for (const auto [bit, p] :
       {std::pair{P, &pid}, {L, &redo_pid}, {L, &undo_pid}}) {
    if ((m & bit) != 0) {
      off += DeserializePID(src + off, p);
    }
  }
  if ((m & S) != 0) {
    off += DeserializeSlot(src + off, &slot);
  }
  for (const auto [bit, s] :
       {std::pair{K, &key}, {R, &redo_data}, {U, &undo_data}}) {
    if ((m & bit) != 0 && !ReadStr32(src, body_end, &off, s)) {
      return fail();
    }
  }
  if (off != body_end ||
      (type == LogType::kLsmPutBatch &&
       (lsm_had_prev ||
        !VisitBatchPrefixes(redo_data, key, [](std::string_view) {}))) ||
      (type == LogType::kValueChunk && key.size() != kValueIdBytes) ||
      (type == LogType::kValueSeal &&
       (key.size() != kValueIdBytes || redo_data.size() != kSealBytes)) ||
      (type == LogType::kTableLayoutMeta &&
       (lsm_had_prev || allocated_page_type != PageType::kUnknown ||
        !IsValidTableLayoutMeta(pid, redo_pid, undo_pid, slot, redo_data)))) {
    return fail();
  }
  return total;
}

const char* LogTypeName(LogType type) {
  const auto idx = static_cast<size_t>(type);
  return idx < kNames.size() ? kNames[idx] : "kInvalid";
}

std::ostream& operator<<(std::ostream& o, const LogRecord& r) {
  // Render symbolic type name and omit sentinel pid/slot values.
  o << "{prev:" << r.prev_lsn << " txn:" << r.owner
    << " type:" << LogTypeName(r.type);
  if (r.pid != std::numeric_limits<page_id_t>::max()) {
    o << " pid:" << r.pid;
  }
  if (r.slot != std::numeric_limits<slot_t>::max()) {
    o << " slot:" << r.slot;
  }
  return o << "}";
}

}  // namespace tinylamb
