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

#ifndef TINYLAMB_LOG_RECORD_HPP
#define TINYLAMB_LOG_RECORD_HPP

#include <cstddef>
#include <cstdint>
#include <limits>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "page/page_type.hpp"

namespace tinylamb {

enum class LogType : uint8_t {
  kUnknown = 0,
  kBegin,
  kInsertRow,
  kUpdateRow,
  kDeleteRow,
  kCompensateUpdate,
  kSetRowPageNext,
  kSetRowPagePrev,
  kSystemAllocPage,
  kSystemDestroyPage,
  kLsmPut,
  kLsmDelete,
  kLsmDestroy,
  kCommit,
  kAbort,
  kBeginCheckpoint,
  kEndCheckpoint,
  // One row's new, empty-valued LSM keys (search-index postings), all with
  // the record's LSN. Equivalent to one kLsmPut per key with had_prev=false;
  // every consumer expands it (LogRecord::ExpandLsmPutBatch).
  kLsmPutBatch,
  // Out-of-line BYTES/VARCHAR value chunk (key=16B value_id, pid=chunk_no,
  // redo_data=chunk payload).
  kValueChunk,
  // Out-of-line BYTES/VARCHAR value seal (key=16B value_id, redo_data=20B
  // packed {total_length:u64, chunk_size:u32, chunk_count:u32, crc32c:u32}).
  kValueSeal,
};

// T2115: symbolic name for dumps / DEBUG logs.  A raw uint8 left every
// `type:13` in a WAL trace dependent on the enum ordering above; an
// out-of-range value (corrupt record) renders "kInvalid" instead of
// silently aliasing some name (the numeric type value is not included).
[[nodiscard]] const char* LogTypeName(LogType type);

// Logical LSM & block mutation record for WAL persistence and fuzzy recovery.
struct LogRecord {
  static constexpr uint16_t kLogRecordMagic = 0x4C53;  // "LS"
  static constexpr uint16_t kCurrentVersion = 9;
  // Upper bound on keys in one kLsmPutBatch record; writers split above it.
  static constexpr size_t kMaxLsmBatchKeys = 4096;

  LogRecord() = default;
  LogRecord(lsn_t prev, txn_id_t txn, LogType log_type);

  [[nodiscard]] static LogRecord BeginLogRecord(lsn_t prev, txn_id_t txn) {
    return {prev, txn, LogType::kBegin};
  }
  [[nodiscard]] static LogRecord CommitLogRecord(lsn_t prev, txn_id_t txn) {
    return {prev, txn, LogType::kCommit};
  }
  [[nodiscard]] static LogRecord AbortLogRecord(lsn_t prev, txn_id_t txn) {
    return {prev, txn, LogType::kAbort};
  }
  [[nodiscard]] static LogRecord BeginCheckpointLogRecord() {
    return {0, 0, LogType::kBeginCheckpoint};
  }
  [[nodiscard]] static LogRecord InsertingLogRecord(lsn_t prev, txn_id_t txn,
                                                    page_id_t pid, slot_t slot,
                                                    std::string_view redo);
  [[nodiscard]] static LogRecord UpdatingLogRecord(lsn_t prev, txn_id_t txn,
                                                   page_id_t pid, slot_t slot,
                                                   std::string_view redo,
                                                   std::string_view undo);
  [[nodiscard]] static LogRecord CompensateUpdatingLogRecord(
      lsn_t prev, txn_id_t txn, page_id_t pid, slot_t slot,
      std::string_view redo);
  [[nodiscard]] static LogRecord DeletingLogRecord(lsn_t prev, txn_id_t txn,
                                                   page_id_t pid, slot_t slot,
                                                   std::string_view undo);
  [[nodiscard]] static LogRecord SetRowPageNextLogRecord(
      lsn_t prev, txn_id_t txn, page_id_t pid, page_id_t redo, page_id_t undo);
  [[nodiscard]] static LogRecord SetRowPagePrevLogRecord(
      lsn_t prev, txn_id_t txn, page_id_t pid, page_id_t redo, page_id_t undo);
  [[nodiscard]] static LogRecord AllocatePageLogRecord(lsn_t prev, txn_id_t txn,
                                                       page_id_t page_id,
                                                       PageType new_page_type);
  [[nodiscard]] static LogRecord DestroyPageLogRecord(lsn_t prev, txn_id_t txn,
                                                      page_id_t page_id);
  [[nodiscard]] static LogRecord LsmPutLogRecord(
      lsn_t prev, txn_id_t txn, page_id_t tree_id, std::string_view key,
      std::string_view value, std::string_view prev_value = {},
      bool had_prev = false);
  [[nodiscard]] static LogRecord LsmDeleteLogRecord(
      lsn_t prev, txn_id_t txn, page_id_t tree_id, std::string_view key,
      std::string_view prev_value = {});
  [[nodiscard]] static LogRecord LsmDestroyLogRecord(lsn_t prev, txn_id_t txn,
                                                     page_id_t tree_id);
  // kLsmPutBatch: every key is prefixes[i] + suffix. `prefixes` must make
  // the full keys strictly ascending, hold 1..kMaxLsmBatchKeys entries, and
  // each prefix must be <= kMaxLsmBatchPrefixBytes (16-bit length prefix).
  // The suffix travels in `key`, the length-prefixed prefixes in
  // `redo_data`.
  static constexpr size_t kMaxLsmBatchPrefixBytes = 65535;
  [[nodiscard]] static LogRecord LsmPutBatchLogRecord(
      lsn_t prev, txn_id_t txn, page_id_t tree_id, std::string_view suffix,
      const std::vector<std::string>& prefixes);
  // Full keys of a kLsmPutBatch record in ascending order; empty when the
  // record is not a well-formed batch.
  [[nodiscard]] std::vector<std::string> LsmBatchKeys() const;
  [[nodiscard]] bool LsmBatchContainsKey(std::string_view full_key) const;
  // The equivalent kLsmPut records (same owner, prev_lsn, record_lsn, tree).
  [[nodiscard]] std::vector<LogRecord> ExpandLsmPutBatch() const;
  [[nodiscard]] static LogRecord ValueChunkLogRecord(
      lsn_t prev, txn_id_t txn, std::string_view value_id_bytes,
      uint32_t chunk_no, std::string_view payload);
  [[nodiscard]] static LogRecord ValueSealLogRecord(
      lsn_t prev, txn_id_t txn, std::string_view value_id_bytes,
      uint64_t total_length, uint32_t chunk_size, uint32_t chunk_count,
      uint32_t whole_crc32c);
  [[nodiscard]] bool DecodeValueSeal(uint64_t* total_length,
                                     uint32_t* chunk_size,
                                     uint32_t* chunk_count,
                                     uint32_t* whole_crc32c) const;

  [[nodiscard]] size_t Size() const;
  [[nodiscard]] std::string Serialize() const;
  void SerializeTo(std::string* dst) const;
  void SerializeTo(std::string& dst) const { SerializeTo(&dst); }
  size_t Deserialize(const char* src,
                     size_t max_bytes = std::numeric_limits<size_t>::max());

  bool operator==(const LogRecord& rhs) const = default;
  friend std::ostream& operator<<(std::ostream& o, const LogRecord& r);

  // In-memory position. The first physical WAL record can be at offset 0.
  static constexpr lsn_t kUnknownRecordLsn = std::numeric_limits<lsn_t>::max();
  lsn_t record_lsn{kUnknownRecordLsn};
  lsn_t prev_lsn{0};
  txn_id_t owner{0};
  LogType type{LogType::kUnknown};
  page_id_t pid{std::numeric_limits<page_id_t>::max()};
  slot_t slot{std::numeric_limits<slot_t>::max()};
  bool lsm_had_prev{false};
  std::string key{};
  std::string redo_data{};
  std::string undo_data{};
  page_id_t redo_pid{std::numeric_limits<page_id_t>::max()};
  page_id_t undo_pid{std::numeric_limits<page_id_t>::max()};
  PageType allocated_page_type{PageType::kUnknown};
};

}  // namespace tinylamb

#endif  // TINYLAMB_LOG_RECORD_HPP
