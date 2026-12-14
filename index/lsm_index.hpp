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

#ifndef TINYLAMB_LSM_INDEX_HPP
#define TINYLAMB_LSM_INDEX_HPP

#include <cstddef>
#include <cstdint>
#include <deque>
#include <iosfwd>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "page/row_position.hpp"

namespace tinylamb {

class Transaction;
class LsmIndex;
class LsmScanCursor;

class LsmIndexIterator {
 public:
  // Bounded sliding window kept for O(1) short backward steps (`--` on
  // ascending scans, `++` on descending scans). Older entries are evicted as
  // the scan streams forward so peak iterator RAM stays O(1) across huge
  // ranges in both ascending and descending directions.
  static constexpr size_t kMaxWindowEntries = 64;
  static constexpr size_t kMaxWindowBytes = size_t{256} << 10;  // 256 KiB

  LsmIndexIterator(const LsmIndexIterator&) = delete;
  LsmIndexIterator& operator=(const LsmIndexIterator&) = delete;
  LsmIndexIterator() = default;
  LsmIndexIterator(LsmIndex* tree, Transaction* txn,
                   std::string_view begin = "", std::string_view end = "",
                   bool ascending = true);
  ~LsmIndexIterator();
  LsmIndexIterator(LsmIndexIterator&& /*other*/) noexcept;
  LsmIndexIterator& operator=(LsmIndexIterator&& /*other*/) noexcept;

  // A cursor error is sticky: once status_ is set, buffered entries are stale
  // and Key()/Value() report no key/value. Do not keep advertising the iterator
  // as valid in that state -- callers that only check IsValid() would decode an
  // empty key as a real index entry.
  [[nodiscard]] bool IsValid() const {
    return valid_ && status_ == Status::kSuccess;
  }
  [[nodiscard]] Status GetStatus() const { return status_; }
  [[nodiscard]] std::string Key() const;
  [[nodiscard]] std::string Value() const;
  // Reads the live entry value (re-probing LsmRead when !stable_leaf_cache_).
  // Returns true and writes `*out` when present. On kNotExists, sets
  // `*vanished = true` and returns false cleanly without a zero-sentinel
  // payload; on read errors records status_ and returns false.
  [[nodiscard]] bool TryReadLiveValue(std::string* out,
                                      bool* vanished = nullptr) const;
  // Zero-copy view of the current key (empty when invalid or errored).
  [[nodiscard]] std::string_view KeyView() const;
  // Decodes the current composite non-unique key (see
  // LsmIndex::EncodeNonUniqueKey). Returns false if invalid, errored, or not
  // encoded as a composite non-unique key.
  [[nodiscard]] bool DecodeCompositeKey(std::string* key_out,
                                        RowPosition* pos_out) const;
  [[nodiscard]] size_t BufferedEntriesForTest() const noexcept {
    return window_.size();
  }
  [[nodiscard]] size_t BufferedBytesForTest() const noexcept {
    return window_bytes_;
  }

  // Defined out-of-line: resetting scan_cursor_ needs the complete
  // LsmScanCursor type, which lives in page/page_lsm_store.hpp.
  void Clear();

  void EnableStableLeafCache() { stable_leaf_cache_ = true; }
  void DisableStableLeafCache() { stable_leaf_cache_ = false; }
  [[nodiscard]] bool StableLeafCacheEnabled() const {
    return stable_leaf_cache_;
  }
  // Pure predicate: reports whether the current entry is materialized in cache.
  [[nodiscard]] bool HasCachedEntry() const {
    return IsValid() && EntryAt(idx_) != nullptr;
  }
  [[nodiscard]] std::string_view CachedKey(size_t i) const {
    if (status_ != Status::kSuccess) {
      return std::string_view{};
    }
    const auto* e = EntryAt(i);
    return e != nullptr ? std::string_view(e->first) : std::string_view{};
  }
  [[nodiscard]] std::string_view CachedValue(size_t i) const {
    if (status_ != Status::kSuccess) {
      return std::string_view{};
    }
    const auto* e = EntryAt(i);
    return e != nullptr ? std::string_view(e->second) : std::string_view{};
  }

  LsmIndexIterator& operator++();
  LsmIndexIterator& operator--();
  // Reposition a descending streaming cursor to the greatest live key strictly
  // below `key` within [begin, end], without walking intervening entries.
  [[nodiscard]] bool SeekBefore(std::string_view key);

  friend std::ostream& operator<<(std::ostream& o, const LsmIndexIterator& it);

  bool stable_leaf_cache_{true};
  size_t idx_{0};

 private:
  // Absolute logical-step accessor into the bounded sliding window; returns
  // nullptr when `i` has been evicted or has not been pulled yet.
  [[nodiscard]] const std::pair<std::string, std::string>* EntryAt(
      size_t i) const;
  [[nodiscard]] size_t EntryCount() const;
  // Pulls the next resolved entry from scan_cursor_ into window_, evicting
  // oldest entries above kMaxWindowEntries / kMaxWindowBytes.
  bool PullNext();
  void StepForwardInScanDirection();
  void StepBackwardInScanDirection();

  LsmIndex* tree_{nullptr};
  Transaction* txn_{nullptr};
  std::string begin_;
  std::string end_;
  bool ascending_{true};
  std::deque<std::pair<std::string, std::string>> window_;
  size_t window_base_{0};
  size_t window_bytes_{0};
  std::unique_ptr<LsmScanCursor> scan_cursor_;
  bool valid_{false};
  // Value() re-reads the live entry and records a read failure here; it is
  // const because callers reach it through const iterators.
  mutable Status status_{Status::kSuccess};
};

// Unbounded LSM-Tree index over PageManager's MemTable + immutable sorted runs.
// No key-size or value-size limits exist.
class LsmIndex {
 public:
  static StatusOr<LsmIndex> Open(Transaction& txn, page_id_t root = 0);

  LsmIndex() = default;
  explicit LsmIndex(page_id_t root) : root_(root) {}

  bool operator==(const LsmIndex& rhs) const = default;
  [[nodiscard]] page_id_t Root() const { return root_; }

  // Read the committed baseline plus this transaction's own staged writes.
  [[nodiscard]] StatusOr<std::string> ReadVisible(Transaction& txn,
                                                  std::string_view key) const;

  Status Insert(Transaction& txn, std::string_view key,
                std::string_view value) const;
  Status Update(Transaction& txn, std::string_view key,
                std::string_view value) const;
  Status Delete(Transaction& txn, std::string_view key) const;
  [[nodiscard]] StatusOr<std::string> Read(Transaction& txn,
                                           std::string_view key) const;

  [[nodiscard]] LsmIndexIterator Begin(Transaction& txn,
                                       std::string_view begin = "",
                                       std::string_view end = "",
                                       bool ascending = true);

  // O(log N) non-unique duplicate-key storage via composite `(key,
  // RowPosition)` keys, eliminating O(K^2) whole-blob read-modify-write when K
  // rows share the same index key. General byte-stuffed layout:
  //   EscapeZeros(key) || 0x00 0x00 || BE64(page_id) || BE16(slot)
  // which is strictly order-preserving and prefix-free for arbitrary byte
  // strings (including embedded NULs, 0xFF bytes, and empty keys).
  static std::string EncodeNonUniqueKey(std::string_view key, RowPosition pos);
  static bool DecodeNonUniqueKey(std::string_view composite_key,
                                 std::string* key_out, RowPosition* pos_out);
  static std::string NonUniqueRangeBegin(std::string_view key);
  static std::string NonUniqueRangeEnd(std::string_view key);

  // SQL self-delimiting memcomparable composite key suffix (compatible with
  // IndexScanIterator dual-format scans over mixed legacy/composite trees):
  //   memcomparable_key || kSqlCompositePosTag || BE64(page_id) || BE16(slot)
  static constexpr uint8_t kSqlCompositePosTag = 0xFE;
  static std::string EncodeSqlCompositeKey(std::string_view memcomparable_key,
                                           RowPosition pos);
  static bool DecodeSqlCompositePos(std::string_view trailing_bytes,
                                    RowPosition* pos_out);

  Status InsertNonUnique(Transaction& txn, std::string_view key,
                         RowPosition pos, std::string_view value = {}) const;
  Status UpdateNonUnique(Transaction& txn, std::string_view key,
                         RowPosition pos, std::string_view value) const;
  Status DeleteNonUnique(Transaction& txn, std::string_view key,
                         RowPosition pos) const;
  [[nodiscard]] StatusOr<std::string> ReadNonUnique(Transaction& txn,
                                                    std::string_view key,
                                                    RowPosition pos) const;
  [[nodiscard]] LsmIndexIterator BeginNonUnique(Transaction& txn,
                                                std::string_view begin = "",
                                                std::string_view end = "",
                                                bool ascending = true);
  [[nodiscard]] LsmIndexIterator BeginNonUniqueKey(Transaction& txn,
                                                   std::string_view key,
                                                   bool ascending = true);

  [[nodiscard]] StatusOr<std::vector<std::string>> ScanPartitionBoundaries(
      Transaction& txn, std::string_view begin = "", std::string_view end = "",
      size_t leaves_per_partition = 4) const;

  Status Destroy(Transaction& txn) const;

  void Dump(std::ostream& o, int indent = 0) const;

 private:
  page_id_t root_{0};
};

using BPlusTree = LsmIndex;
using BPlusTreeIterator = LsmIndexIterator;

}  // namespace tinylamb

#endif  // TINYLAMB_LSM_INDEX_HPP
