/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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

class PageManager;
class Transaction;
class LsmIndex;
class LsmScanCursor;

class LsmIndexIterator {
 public:
  // Bounded sliding window for O(1) short backward steps while keeping RAM
  // O(1).
  static constexpr size_t kMaxWindowEntries = 64;
  static constexpr size_t kMaxWindowBytes = size_t{256} << 10;

  LsmIndexIterator(const LsmIndexIterator&) = delete;
  LsmIndexIterator& operator=(const LsmIndexIterator&) = delete;
  LsmIndexIterator() = default;
  LsmIndexIterator(LsmIndex* tree, Transaction* txn,
                   std::string_view begin = "", std::string_view end = "",
                   bool ascending = true);
  ~LsmIndexIterator();
  LsmIndexIterator(LsmIndexIterator&& other) noexcept;
  LsmIndexIterator& operator=(LsmIndexIterator&& other) noexcept;

  // Sticky error: once status_ != kSuccess, IsValid() is false and Key/Value
  // are empty.
  [[nodiscard]] bool IsValid() const {
    return valid_ && status_ == Status::kSuccess;
  }
  [[nodiscard]] Status GetStatus() const { return status_; }
  [[nodiscard]] std::string Key() const;
  [[nodiscard]] std::string Value() const;
  // Reads the live entry (re-probing LsmRead when !stable_leaf_cache_).
  // Sets *vanished=true on kNotExists; records status_ on other read errors.
  [[nodiscard]] bool TryReadLiveValue(std::string* out,
                                      bool* vanished = nullptr) const;
  [[nodiscard]] std::string_view KeyView() const;
  [[nodiscard]] bool DecodeCompositeKey(std::string* key_out,
                                        RowPosition* pos_out) const;
  [[nodiscard]] size_t BufferedEntriesForTest() const noexcept {
    return window_.size();
  }
  [[nodiscard]] size_t BufferedBytesForTest() const noexcept {
    return window_bytes_;
  }

  // Out-of-line: LsmScanCursor is incomplete here.
  void Clear();

  void EnableStableLeafCache() { stable_leaf_cache_ = true; }
  void DisableStableLeafCache() { stable_leaf_cache_ = false; }
  [[nodiscard]] bool StableLeafCacheEnabled() const {
    return stable_leaf_cache_;
  }
  [[nodiscard]] bool HasCachedEntry() const {
    return IsValid() && EntryAt(idx_) != nullptr;
  }
  [[nodiscard]] std::string_view CachedKey(size_t i) const {
    const auto* e = status_ == Status::kSuccess ? EntryAt(i) : nullptr;
    return e != nullptr ? std::string_view(e->first) : std::string_view{};
  }
  [[nodiscard]] std::string_view CachedValue(size_t i) const {
    const auto* e = status_ == Status::kSuccess ? EntryAt(i) : nullptr;
    return e != nullptr ? std::string_view(e->second) : std::string_view{};
  }

  LsmIndexIterator& operator++();
  LsmIndexIterator& operator--();
  [[nodiscard]] bool SeekBefore(std::string_view key);

  friend std::ostream& operator<<(std::ostream& o, const LsmIndexIterator& it);

  bool stable_leaf_cache_{true};
  size_t idx_{0};

 private:
  [[nodiscard]] const std::pair<std::string, std::string>* EntryAt(
      size_t i) const;
  [[nodiscard]] size_t EntryCount() const;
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
  // Mutable because Value()/TryReadLiveValue() are const and record read errors
  // here.
  mutable Status status_{Status::kSuccess};
};

class LsmIndex {
 public:
  static StatusOr<LsmIndex> Open(Transaction& txn, page_id_t root = 0);

  LsmIndex() = default;
  explicit LsmIndex(page_id_t root) : root_(root) {}

  bool operator==(const LsmIndex& rhs) const = default;
  [[nodiscard]] page_id_t Root() const { return root_; }

  // O(1) approximate entry count across memtables and flushed runs (may
  // overcount overwritten keys or tombstones). Returns 0 if absent/destroyed.
  [[nodiscard]] uint64_t ApproximateEntryCount(const PageManager& pm) const;
  // O(1) number of flushed immutable SSTable runs for this index tree.
  [[nodiscard]] size_t RunCount(const PageManager& pm) const;
  // O(1) estimated leaf page count across memtables and flushed SSTable runs.
  [[nodiscard]] uint64_t EstimateLeafPages(const PageManager& pm) const;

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

  // Byte-stuffed non-unique composite key:
  //   EscapeZeros(key) || 0x00 0x00 || BE64(page_id) || BE16(slot)
  static std::string EncodeNonUniqueKey(std::string_view key, RowPosition pos);
  static bool DecodeNonUniqueKey(std::string_view composite_key,
                                 std::string* key_out, RowPosition* pos_out);
  static std::string NonUniqueRangeBegin(std::string_view key);
  static std::string NonUniqueRangeEnd(std::string_view key);

  // Self-delimiting SQL composite key suffix:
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

  Status Destroy(Transaction& txn) const;
  void Dump(std::ostream& o, int indent = 0) const;

 private:
  page_id_t root_{0};
};

using BPlusTree = LsmIndex;
using BPlusTreeIterator = LsmIndexIterator;

}  // namespace tinylamb

#endif  // TINYLAMB_LSM_INDEX_HPP
