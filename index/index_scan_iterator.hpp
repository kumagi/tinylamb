/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_INDEX_SCAN_ITERATOR_HPP
#define TINYLAMB_INDEX_SCAN_ITERATOR_HPP

#include <cstdint>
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
  // resolve_head=true marks a DML source scan so ResolveRow serves newest
  // committed versions when the txn holds an unstaged write intent.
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

  // Index-only fast path: serves key+INCLUDE when the index doesn't retain
  // deleted entries and the row page has no version chains.
  [[nodiscard]] bool TryReadIndexOnly(Row* dst) const;
  static StatusOr<std::vector<Row>> PartitionBoundaries(
      const Index& index, Transaction& txn, const std::vector<Value>& begin_key,
      const std::vector<Value>& end_key, size_t leaves_per_partition);
  static bool EncodedKeyMayOverlap(const Index& index,
                                   std::string_view encoded_key,
                                   const std::vector<Value>& begin_key,
                                   const std::vector<Value>& end_key);
  static Status DecodeIndexKeyOrComposite(std::string_view raw_key,
                                          size_t expected_cols, Row* keys_out,
                                          std::string* key_prefix_out,
                                          bool* is_composite_out,
                                          RowPosition* composite_pos_out);
  [[nodiscard]] Status SetProjection(const std::vector<slot_t>& columns);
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
  void AdvanceToNextKey();
  void SetDistinctKeysMode(bool enable) { distinct_keys_mode_ = enable; }
  void Fail(Status st) const;
  Status ApplyProjection(const std::vector<slot_t>& columns, bool sparse);
  IteratorBase& StepDirection(bool forward);
  void UpdateIteratorState(bool step_backward = false,
                           bool list_already_reloaded = false);
  bool ReloadResolveHeadValueList();
  void ResolveRow() const;
  void DecodeVisibleRow(std::string_view image) const;
  [[nodiscard]] bool StoredAsSingleValue() const;
  [[nodiscard]] bool CheckTimeoutOnStep();

  const Table& table_;
  const Index& index_;
  Transaction& txn_;
  std::vector<Value> begin_key_;
  std::vector<Value> end_key_;
  bool ascending_;
  bool resolve_head_;
  bool stores_single_value_;
  bool invalidated_{false};
  // Per-iterator lazy resolution caches updated from const ResolveRow/Decode
  // paths.
  mutable Status status_{Status::kSuccess};
  // -1 means "not positioned"; signed so sentinel cannot wrap.
  int64_t value_offset_{-1};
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
  bool cache_heap_images_{false};
  mutable page_id_t last_heap_page_{~page_id_t{0}};
  mutable page_id_t heap_image_page_{~page_id_t{0}};
  mutable std::string heap_images_;
  mutable std::vector<std::pair<size_t, size_t>> heap_image_slots_;
  mutable size_t heap_page_images_copied_{0};
  mutable size_t rows_decoded_{0};
  // Compiled by friend IndexScan from its residual predicate after (re)open.
  std::vector<IntegerPeekCompare> integer_peeks_;
  std::optional<std::vector<slot_t>> projection_;
  std::optional<std::vector<slot_t>> sparse_projection_;
  uint64_t advance_steps_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_INDEX_SCAN_ITERATOR_HPP
