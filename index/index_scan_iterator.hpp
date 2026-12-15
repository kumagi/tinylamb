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

#ifndef TINYLAMB_INDEX_SCAN_ITERATOR_HPP
#define TINYLAMB_INDEX_SCAN_ITERATOR_HPP

#include <cstdint>
#include <limits>
#include <vector>

#include "common/incarnation.hpp"
#include "index/index_schema.hpp"
#include "index/lsm_index.hpp"
#include "page/out_of_line_store.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator_base.hpp"
#include "transaction/transaction_manager.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
class Index;
class Table;
class Transaction;

class IndexScanIterator : public IteratorBase {
 public:
  // resolve_head marks a DML source scan: ResolveRow then serves the
  // position's newest committed version when the transaction holds an
  // unstaged write intent on it.  Plain scans keep the default (pure
  // snapshot read) so an intent left by an earlier DML statement cannot
  // leak a post-snapshot commit into a SELECT.
  IndexScanIterator(
      const Table& table, const Index& index, Transaction& txn,
      const Value& begin = Value(), const Value& end = Value(),
      bool ascending = true, bool resolve_head = false,
      TransactionManager::IndexReadGuard* index_read_guard = nullptr);
  IndexScanIterator(
      const Table& table, const Index& index, Transaction& txn,
      const std::vector<Value>& begin_key, const std::vector<Value>& end_key,
      bool ascending = true, bool resolve_head = false,
      TransactionManager::IndexReadGuard* index_read_guard = nullptr);
  IndexScanIterator(const IndexScanIterator&) = delete;
  IndexScanIterator(IndexScanIterator&&) = delete;
  IndexScanIterator& operator=(const IndexScanIterator&) = delete;
  IndexScanIterator& operator=(IndexScanIterator&&) = delete;
  ~IndexScanIterator() override = default;
  bool operator==(const IndexScanIterator& rhs) const {
    // Two cursors are interchangeable only when their observable positioning
    // and output state matches: identity/bounds/direction, the current key and
    // value-list offset, and the key/INCLUDE/resolved-row images. Comparing
    // just the root page, txn and row would call an exhausted or oppositely
    // directed cursor "equal" at the same row, and two cursors at the same
    // position with different projections or integer peeks are not
    // interchangeable either. Purely internal memoisation (heap-image copies,
    // last-checked page ids, decode counters, ...) is deliberately excluded:
    // it cannot change what the iterator yields.
    return bpt_ == rhs.bpt_ && &table_ == &rhs.table_ &&
           &index_ == &rhs.index_ && &txn_ == &rhs.txn_ &&
           ascending_ == rhs.ascending_ && resolve_head_ == rhs.resolve_head_ &&
           stores_single_value_ == rhs.stores_single_value_ &&
           invalidated_ == rhs.invalidated_ && status_ == rhs.status_ &&
           value_offset_ == rhs.value_offset_ && begin_key_ == rhs.begin_key_ &&
           end_key_ == rhs.end_key_ && entry_loaded_ == rhs.entry_loaded_ &&
           distinct_keys_mode_ == rhs.distinct_keys_mode_ &&
           cache_heap_images_ == rhs.cache_heap_images_ &&
           integer_peeks_ == rhs.integer_peeks_ &&
           projection_ == rhs.projection_ &&
           sparse_projection_ == rhs.sparse_projection_ && pos_ == rhs.pos_ &&
           keys_ == rhs.keys_ && include_ == rhs.include_ &&
           current_row_ == rhs.current_row_;
  }
  [[nodiscard]] bool IsValid() const override;
  [[nodiscard]] Status GetStatus() const override { return status_; }
  [[nodiscard]] bool IsUnique() const;
  [[nodiscard]] const Row& GetKey() const { return keys_; }
  [[nodiscard]] const Row& Include() const { return include_; }
  [[nodiscard]] std::string GetValue() const;
  [[nodiscard]] RowPosition Position() const override;
  [[nodiscard]] size_t ValueListsDecoded() const {
    return value_lists_decoded_;
  }
  [[nodiscard]] size_t ValueEntriesDecoded() const {
    return value_entries_decoded_;
  }
  [[nodiscard]] size_t HeapPageImagesCopied() const {
    return heap_page_images_copied_;
  }
  [[nodiscard]] size_t RowsDecoded() const { return rows_decoded_; }
  // Index-only visibility fast path (the MVCC visibility-map equivalent of
  // full_scan_iterator.cpp's PhysicalReadEligible): when the index does not
  // retain deleted entries and the entry's row page carries no version
  // chains, the index entry itself -- key columns plus INCLUDE payload --
  // is the committed image every snapshot sees, so a covering consumer can
  // be served without the heap fetch.  Returns true and fills |dst| when
  // the entry qualifies; false means the caller must dereference the
  // iterator for the MVCC-resolved row.  Callers must hold the scan's
  // stale-key gate (see IndexOnlyScanPlan::EmitExecutor) and the index read
  // guard (held for the iterator's lifetime).
  [[nodiscard]] bool TryReadIndexOnly(Row* dst) const;
  // RangePartitionedScan support: the key-count-based virtual-leaf partition
  // boundaries of [begin_key, end_key], decoded to key images (strictly
  // ascending, each strictly greater than |begin_key|).  See
  // LsmIndex::ScanPartitionBoundaries; an empty result means one partition
  // covers the whole range.
  static StatusOr<std::vector<Row>> PartitionBoundaries(
      const Index& index, Transaction& txn, const std::vector<Value>& begin_key,
      const std::vector<Value>& end_key, size_t leaves_per_partition);
  // Uses exactly the cursor's inclusive/prefix bound encoding. Unknown/null
  // bounds deliberately overlap everything, keeping stale-key fallbacks safe.
  static bool EncodedKeyMayOverlap(const Index& index,
                                   std::string_view encoded_key,
                                   const std::vector<Value>& begin_key,
                                   const std::vector<Value>& end_key);
  // Decodes either a legacy key (`expected_cols` self-delimiting memcomparable
  // Values) or a composite SQL non-unique key
  // (`memcomparable_key || 0xFE || BE64(page_id) || BE16(slot)`).
  static Status DecodeIndexKeyOrComposite(std::string_view raw_key,
                                          size_t expected_cols, Row* keys_out,
                                          std::string* key_prefix_out,
                                          bool* is_composite_out,
                                          RowPosition* composite_pos_out);
  // Snapshot-only projected decoding. Retained indexes require full rows to
  // revalidate their historical key images and deliberately decline this.
  [[nodiscard]] Status SetProjection(const std::vector<slot_t>& columns);
  // Sparse projected decoding: decodes only `columns` into their original
  // full-schema offsets (unprojected slots stay NULL). Allowed on retained
  // indexes as long as `columns` includes every index key column.
  [[nodiscard]] Status SetSparseProjection(const std::vector<slot_t>& columns);
  void Clear();
  IteratorBase& operator++() override;
  IteratorBase& operator--() override;
  const Row& operator*() const override;
  Row& operator*() override;

  void Dump(std::ostream& o, int indent) const override;

 private:
  friend class Table;
  friend class IndexScan;
  friend class IndexOnlyScan;
  friend class
      IndexScanIteratorTest_DistinctKeysModeFastPathDoesNotDuplicateSingleEntry_Test;
  // Skip the remainder of this encoded key's value list. The covering scan
  // calls this only after finding a visible representative for a key-only
  // DISTINCT consumer; invisible candidates must still advance row by row.
  void AdvanceToNextKey();
  void SetDistinctKeysMode(bool enable) { distinct_keys_mode_ = enable; }
  IteratorBase& StepDirection(bool forward);
  void UpdateIteratorState(bool step_backward = false,
                           bool list_already_reloaded = false);
  bool ReloadResolveHeadValueList();
  void ResolveRow() const;
  void DecodeVisibleRow(std::string_view image) const;
  // kUnique entries normally hold a single position per key, but a key
  // carrying a NULL is stored (and must be decoded/navigated) as a
  // multi-value list: SQL says NULL != NULL, so several rows can share one
  // NULL key (see Table::IndexInsert).
  [[nodiscard]] bool StoredAsSingleValue() const;

  const Table& table_;
  const Index& index_;
  Transaction& txn_;
  std::vector<Value> begin_key_;
  std::vector<Value> end_key_;
  bool ascending_;
  bool resolve_head_;
  bool stores_single_value_;
  // Set by Clear(): once cleared the iterator must never report valid again
  // even though the underlying LsmIndexIterator may still iterate.
  bool invalidated_{false};
  // The mutable members in this class are lazy caches filled by the const
  // resolve paths (ResolveRow / DecodeVisibleRow / TryReadIndexOnly) and by
  // operator* const: sticky status, the resolved row, and the heap-image
  // cache.  They are per-iterator state: copy
  // and move constructors are deleted above, and callers are expected to use
  // each iterator from a single thread (one iterator per scan/partition).  No
  // mutex or atomic is required -- `mutable` only lets these caches be written
  // from const methods without casting away constness at each call site.
  mutable Status status_{Status::kSuccess};
  // -1 means "not positioned"; otherwise an index into the non-unique
  // value list of the current key. Signed so the sentinel cannot wrap.
  int64_t value_offset_{-1};
  // Owned images, valid until the index cursor changes keys. Snapshot scans
  // hold an index read gate; DML resolve-head scans reload before each step.
  std::vector<IndexValueType> value_list_;
  bool entry_loaded_{false};
  bool current_entry_composite_{false};
  bool has_last_composite_prefix_{false};
  std::string current_key_prefix_;
  std::string last_composite_key_prefix_;
  bool distinct_keys_mode_{false};
  size_t value_lists_decoded_{0};
  size_t value_entries_decoded_{0};
  TableLease table_lease_;
  std::shared_ptr<const OutOfLineGenerationPin> ool_pin_;
  mutable TransactionManager::IndexReadGuard index_read_lock_;
  BPlusTree bpt_;
  BPlusTreeIterator iter_;
  RowPosition pos_;
  Row keys_;
  Row include_;
  mutable Row current_row_;
  mutable bool current_row_resolved_{false};
  // Snapshot range scans own one chain-free heap page's row images: the cache
  // below keeps owned std::string copies plus the source page ids, so no page
  // latch survives a call. A later writer cannot change the image this fixed
  // read-only snapshot must see.
  bool cache_heap_images_{false};
  mutable page_id_t last_heap_page_{~page_id_t{0}};
  mutable page_id_t heap_image_page_{~page_id_t{0}};
  mutable std::string heap_images_;
  mutable std::vector<std::pair<size_t, size_t>> heap_image_slots_;
  mutable size_t heap_page_images_copied_{0};
  mutable size_t rows_decoded_{0};
  // Pre-decode integer filters. Not filled by this class' constructors or
  // SetProjection(): the friend IndexScan compiles them from its residual
  // predicate (IndexScan::CompileIntegerPeeks in executor/index_scan.cpp)
  // after each (re)open. Plain iterator users therefore legitimately see an
  // empty list here; the SQL scan path does not.
  std::vector<IntegerPeekCompare> integer_peeks_;
  std::optional<std::vector<slot_t>> projection_;
  std::optional<std::vector<slot_t>> sparse_projection_;
  uint64_t advance_steps_{0};
  [[nodiscard]] bool CheckTimeoutOnStep();
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCAN_ITERATOR_HPP
