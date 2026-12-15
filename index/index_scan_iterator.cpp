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

#include "index_scan_iterator.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "index/index.hpp"
#include "index/lsm_index.hpp"
#include "index_schema.hpp"
#include "page/page_manager.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::string EncodeParts(const Index& index, const std::vector<Value>& parts,
                        size_t* encoded_count = nullptr) {
  std::string encoded;
  size_t count = 0;
  for (size_t i = 0; i < parts.size(); ++i) {
    const Value& value = parts[i];
    if (value.IsNull()) {
      break;
    }
    if (index.sc_.KeyCollation(i) == Collation::kCaseInsensitive &&
        value.type == ValueType::kVarChar && !value.IsInterval()) {
      encoded += Value(FoldCaseForCollation(value.value.varchar_value))
                     .EncodeMemcomparableFormat();
    } else {
      encoded += value.EncodeMemcomparableFormat();
    }
    ++count;
  }
  if (encoded_count != nullptr) {
    *encoded_count = count;
  }
  return encoded;
}

std::string EncodeEndParts(const Index& index,
                           const std::vector<Value>& parts) {
  size_t encoded_count = 0;
  std::string encoded = EncodeParts(index, parts, &encoded_count);
  // Append 0xFF when matching a prefix OR a non-unique / versioned index so
  // composite `(memcomparable_key || 0xFE || RowPosition)` entries share the
  // exact inclusive range with legacy entries of the same key arity.
  if (!encoded.empty() &&
      (encoded_count < index.sc_.key_.size() || !index.StoresSingleValue())) {
    encoded.push_back(static_cast<char>(0xff));
  }
  return encoded;
}

// The decoded key image holds exactly the index key columns in key order;
// any NULL part means the entry was stored through the multi-value list
// encoding (see Table::IndexInsert), even on a kUnique index.
bool KeyImageHasNull(const Row& key_image) {
  return std::ranges::any_of(key_image.values_,
                             [](const Value& value) { return value.IsNull(); });
}

TableLease AcquireTableLease(const Table& table, Transaction& txn,
                             Status* failure) {
  StatusOr<TableLease> lease = table.AcquireLease(txn.ID());
  if (!lease.HasValue()) {
    // Preserve the real cause (kNoSpace/kIOError/...) instead of letting the
    // caller flatten every lease failure into kConflicts.
    *failure = lease.GetStatus();
    return {};
  }
  return lease.MoveValue();
}

TransactionManager::IndexReadGuard AcquireIteratorIndexReadGuard(
    Transaction& txn, const Index& index, bool resolve_head,
    TransactionManager::IndexReadGuard* external_guard) {
  if (resolve_head ||
      (external_guard != nullptr && external_guard->HoldsLock())) {
    return {};
  }
  return txn.AcquireIndexReadGuard(index.Root());
}

// The common no-INCLUDE entry is a fixed-width RowPosition followed by the
// empty Row's uint64 element count. Preserve the general decoder for payloads
// with INCLUDE values (and malformed/truncated records).
bool DecodePositionOnly(std::string_view encoded, IndexValueType* value) {
  constexpr size_t kSize = RowPosition::Size() + sizeof(uint64_t);
  if (encoded.size() != kSize) {
    return false;
  }
  uint64_t columns = 0;
  DeserializeU64(encoded.data() + RowPosition::Size(), &columns);
  if (columns != 0) {
    return false;
  }
  value->pos.Deserialize(
      encoded.data());  // NOLINT(bugprone-suspicious-stringview-data-usage)
  value->include.Clear();
  return true;
}

StatusOr<IndexValueType> DecodeIndexValue(std::string_view encoded) {
  IndexValueType value;
  if (DecodePositionOnly(encoded, &value)) {
    return value;
  }
  return Decode<IndexValueType>(encoded);
}

StatusOr<std::vector<IndexValueType>> DecodeIndexValues(
    std::string_view encoded) {
  constexpr size_t kSize = RowPosition::Size() + sizeof(uint64_t);
  if (encoded.size() >= sizeof(uint64_t)) {
    uint64_t count = 0;
    DeserializeU64(
        encoded.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
        &count);
    const std::string_view entries = encoded.substr(sizeof(uint64_t));
    if (count <= (1 << 20) && count == entries.size() / kSize &&
        entries.size() % kSize == 0) {
      std::vector<IndexValueType> values(static_cast<size_t>(count));
      bool positions_only = true;
      for (size_t i = 0; i < values.size(); ++i) {
        if (!DecodePositionOnly(entries.substr(i * kSize, kSize), &values[i])) {
          positions_only = false;
          break;
        }
      }
      if (positions_only) {
        return values;
      }
    }
  }
  return Decode<std::vector<IndexValueType>>(encoded);
}

Status ValidateSortedColumns(const std::vector<slot_t>& columns,
                             slot_t col_count) {
  for (size_t i = 0; i < columns.size(); ++i) {
    if (columns[i] >= col_count || (i > 0 && columns[i] <= columns[i - 1])) {
      return Status::kInvalidArgument;
    }
  }
  return Status::kSuccess;
}

template <typename Fn>
struct ScopeGuard {
  Fn fn;
  explicit ScopeGuard(Fn f) : fn(std::move(f)) {}
  ScopeGuard(const ScopeGuard&) = delete;
  ScopeGuard& operator=(const ScopeGuard&) = delete;
  ScopeGuard(ScopeGuard&&) = delete;
  ScopeGuard& operator=(ScopeGuard&&) = delete;
  ~ScopeGuard() { fn(); }
};

void PrintSlotList(std::ostream& o, const Schema& schema,
                   const std::vector<slot_t>& slots) {
  o << "{";
  for (size_t i = 0; i < slots.size(); ++i) {
    if (0 < i) {
      o << ", ";
    }
    const slot_t slot = slots[i];
    if (slot < schema.ColumnCount()) {
      o << slot << ":" << schema.GetColumn(slot).Name();
    } else {
      o << slot;
    }
  }
  o << "},";
}

}  // namespace

Status IndexScanIterator::DecodeIndexKeyOrComposite(
    std::string_view raw_key, size_t expected_cols, Row* keys_out,
    std::string* key_prefix_out, bool* is_composite_out,
    RowPosition* composite_pos_out) {
  *is_composite_out = false;
  if (expected_cols == 0) {
    if (key_prefix_out != nullptr) {
      key_prefix_out->assign(raw_key);
    }
    return keys_out->TryDecodeMemcomparableFormat(raw_key);
  }
  keys_out->values_.clear();
  keys_out->values_.reserve(expected_cols);
  std::string_view rest = raw_key;
  for (size_t i = 0; i < expected_cols; ++i) {
    Value v;
    ASSIGN_OR_RETURN(size_t, advanced, v.TryDecodeMemcomparableFormat(rest));
    rest.remove_prefix(advanced);
    keys_out->values_.push_back(std::move(v));
  }
  const size_t prefix_len = raw_key.size() - rest.size();
  if (rest.empty()) {
    if (key_prefix_out != nullptr) {
      *key_prefix_out = std::string(raw_key.substr(0, prefix_len));
    }
    return Status::kSuccess;
  }
  if (LsmIndex::DecodeSqlCompositePos(rest, composite_pos_out)) {
    *is_composite_out = true;
    if (key_prefix_out != nullptr) {
      *key_prefix_out = std::string(raw_key.substr(0, prefix_len));
    }
    return Status::kSuccess;
  }
  keys_out->Clear();
  return StatusError(StatusCode::kCorrupt,
                     "unexpected trailing bytes in index key");
}

bool IndexScanIterator::IsUnique() const { return index_.IsUnique(); }

bool IndexScanIterator::StoredAsSingleValue() const {
  return stores_single_value_ && !KeyImageHasNull(keys_);
}

IndexScanIterator::IndexScanIterator(
    const Table& table, const Index& index, Transaction& txn,
    const Value& begin, const Value& end, bool ascending, bool resolve_head,
    TransactionManager::IndexReadGuard* index_read_guard)
    : IndexScanIterator(
          table, index, txn,
          begin.IsNull() ? std::vector<Value>{} : std::vector<Value>{begin},
          end.IsNull() ? std::vector<Value>{} : std::vector<Value>{end},
          ascending, resolve_head, index_read_guard) {}

IndexScanIterator::IndexScanIterator(
    const Table& table, const Index& index, Transaction& txn,
    const std::vector<Value>& begin_key, const std::vector<Value>& end_key,
    bool ascending, bool resolve_head,
    TransactionManager::IndexReadGuard* index_read_guard)
    : table_(table),
      index_(index),
      txn_(txn),
      begin_key_(begin_key),
      end_key_(end_key),
      ascending_(ascending),
      resolve_head_(resolve_head),
      stores_single_value_(index.StoresSingleValue()),
      table_lease_(AcquireTableLease(table, txn, &status_)),
      index_read_lock_(AcquireIteratorIndexReadGuard(txn, index, resolve_head,
                                                     index_read_guard)),
      bpt_(index.Root()),
      iter_() {
  if (!table_lease_.Valid()) {
    if (status_ == Status::kSuccess) {
      status_ = Status::kConflicts;
    }
    return;
  }
  const bool has_index_read_guard =
      index_read_lock_.HoldsLock() ||
      (index_read_guard != nullptr && index_read_guard->HoldsLock());
  if (!resolve_head_ && txn_.HasTransactionManager() && !has_index_read_guard) {
    status_ = Status::kConflicts;
    return;
  }
  if (OutOfLineStore* store = txn_.OutOfLineStorePtr(); store != nullptr) {
    ool_pin_ = store->AcquirePin();
  }
  iter_ = BPlusTreeIterator(&bpt_, &txn, EncodeParts(index, begin_key),
                            EncodeEndParts(index, end_key), ascending);
  if (!iter_.IsValid()) {
    status_ = iter_.GetStatus();
    if (status_ == Status::kSuccess) {
      txn_.RecordPublishedCommitDurabilityDependence();
    }
    return;
  }
  // LSM construction already took a transaction-filtered snapshot. Ordinary
  // point reads must use it too: rereading the live memtable exposes foreign
  // pending updates/deletes. Heap-image caching is still range-only.
  const bool exact_point =
      begin_key.size() == index.sc_.key_.size() && begin_key == end_key;
  if (!resolve_head_) {
    iter_.EnableStableLeafCache();
  } else {
    // Descending LsmIndexIterator enables stable_leaf_cache_ by default;
    // resolve-head DML scans must perform live reads so vanished keys are
    // detected and skipped via the empty-list sentinel.
    iter_.DisableStableLeafCache();
  }
  if (!resolve_head_ && !exact_point &&
      (index_read_lock_.HoldsLock() ||
       ((index_read_guard != nullptr) && index_read_guard->HoldsLock()))) {
    cache_heap_images_ = txn_.IsReadOnly();
  }
  UpdateIteratorState();
  if (!IndexScanIterator::IsValid() && status_ == Status::kSuccess) {
    txn_.RecordPublishedCommitDurabilityDependence();
  }
}

bool IndexScanIterator::IsValid() const {
  return !invalidated_ && iter_.IsValid();
}

bool IndexScanIterator::CheckTimeoutOnStep() {
  // Mirrors FullScanIterator::operator++: check the statement budget every
  // 256 steps so a long index range scan cannot pin MVCC state indefinitely.
  if ((++advance_steps_ & 255U) == 0 && txn_.HasStatementTimeout()) {
    const Status ts = txn_.CheckStatementTimeout();
    if (ts != Status::kSuccess) {
      status_ = ts;
      Clear();
      return true;
    }
  }
  return false;
}

std::string IndexScanIterator::GetValue() const { return iter_.Value(); }

RowPosition IndexScanIterator::Position() const {
  if (!IsValid()) {
    return {};
  }
  return pos_;
}

StatusOr<std::vector<Row>> IndexScanIterator::PartitionBoundaries(
    const Index& index, Transaction& txn, const std::vector<Value>& begin_key,
    const std::vector<Value>& end_key, size_t leaves_per_partition) {
  BPlusTree tree(index.Root());
  ASSIGN_OR_RETURN(std::vector<std::string>, encoded,
                   tree.ScanPartitionBoundaries(
                       txn, EncodeParts(index, begin_key),
                       EncodeEndParts(index, end_key), leaves_per_partition));
  std::vector<Row> boundaries;
  boundaries.reserve(encoded.size());
  for (std::string& key : encoded) {
    Row row;
    bool is_composite = false;
    RowPosition unused_pos;
    // Partition boundaries come from the index, so a malformed key must be
    // reported as a corrupt scan rather than escaping as a shim exception.
    if (const Status decoded =
            DecodeIndexKeyOrComposite(key, index.sc_.key_.size(), &row, nullptr,
                                      &is_composite, &unused_pos);
        decoded != Status::kSuccess) {
      return decoded;
    }
    if (boundaries.empty() || boundaries.back() != row) {
      boundaries.push_back(std::move(row));
    }
  }
  return boundaries;
}

bool IndexScanIterator::EncodedKeyMayOverlap(
    const Index& index, std::string_view key,
    const std::vector<Value>& begin_key, const std::vector<Value>& end_key) {
  if (key.empty() || begin_key.size() > index.sc_.key_.size() ||
      end_key.size() > index.sc_.key_.size() ||
      std::ranges::any_of(begin_key, &Value::IsNull) ||
      std::ranges::any_of(end_key, &Value::IsNull)) {
    return true;
  }
  // T52: a collation-tagged endpoint ('a' COLLATE 'und:ci') matches keys the
  // raw byte order places outside the range ('A' < 'a'). The byte verdict
  // can only prove disjointness for binary endpoints; stay conservative.
  const auto collated = [](const Value& v) {
    return v.Collation() != static_cast<uint8_t>(Collation::kNone) &&
           v.Collation() != static_cast<uint8_t>(Collation::kBinary);
  };
  if (std::ranges::any_of(begin_key, collated) ||
      std::ranges::any_of(end_key, collated)) {
    return true;
  }
  const std::string begin = EncodeParts(index, begin_key);
  const std::string end = EncodeEndParts(index, end_key);
  return (begin.empty() || key >= begin) && (end.empty() || key <= end);
}

Status IndexScanIterator::SetProjection(const std::vector<slot_t>& columns) {
  if (resolve_head_ || index_.RetainsDeletedEntries() || columns.empty()) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(
      ValidateSortedColumns(columns, table_.GetSchema().ColumnCount()));
  projection_ = columns;
  sparse_projection_.reset();
  if (IsValid()) {
    current_row_resolved_ = false;
  }
  current_row_.Clear();
  return Status::kSuccess;
}

Status IndexScanIterator::SetSparseProjection(
    const std::vector<slot_t>& columns) {
  if (resolve_head_) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(
      ValidateSortedColumns(columns, table_.GetSchema().ColumnCount()));
  if (index_.RetainsDeletedEntries()) {
    for (const slot_t key_col : index_.sc_.key_) {
      if (!std::ranges::binary_search(columns, key_col)) {
        return Status::kInvalidArgument;
      }
    }
  }
  sparse_projection_ = columns;
  projection_.reset();
  if (IsValid()) {
    current_row_resolved_ = false;
  }
  current_row_.Clear();
  return Status::kSuccess;
}

void IndexScanIterator::Clear() {
  invalidated_ = true;
  pos_ = RowPosition();
  keys_.Clear();
  include_.Clear();
  current_row_.Clear();
  value_list_.clear();
  entry_loaded_ = false;
  current_entry_composite_ = false;
  has_last_composite_prefix_ = false;
  current_key_prefix_.clear();
  last_composite_key_prefix_.clear();
  current_row_resolved_ = true;
  cache_heap_images_ = false;
  last_heap_page_ = ~page_id_t{0};
  heap_image_page_ = ~page_id_t{0};
  heap_images_.clear();
  heap_image_slots_.clear();
}

void IndexScanIterator::UpdateIteratorState(bool step_backward,
                                            bool list_already_reloaded) {
  const auto fail_state = [&](Status st) {
    if (st != Status::kSuccess) {
      status_ = std::move(st);
    }
    Clear();
  };
  if (!iter_.IsValid()) {
    fail_state(iter_.GetStatus());
    return;
  }
  if (!entry_loaded_ || (resolve_head_ && !list_already_reloaded)) {
    RowPosition composite_pos;
    const auto reload_current_key = [&]() -> bool {
      std::string key_copy;
      const std::string_view encoded_key =
          iter_.stable_leaf_cache_
              ? (iter_.HasCachedEntry() ? iter_.CachedKey(iter_.idx_)
                                        : std::string_view{})
              : std::string_view(key_copy = iter_.Key());
      if (iter_.GetStatus() != Status::kSuccess) {
        fail_state(iter_.GetStatus());
        return false;
      }
      const Status decoded = DecodeIndexKeyOrComposite(
          encoded_key, index_.sc_.key_.size(), &keys_, &current_key_prefix_,
          &current_entry_composite_, &composite_pos);
      if (decoded != Status::kSuccess) {
        fail_state(decoded);
        return false;
      }
      return true;
    };
    if (!reload_current_key()) {
      return;
    }
    std::string value_copy;
    bool entry_vanished = false;
    const auto read_current_value = [&]() -> std::string_view {
      entry_vanished = false;
      if (iter_.stable_leaf_cache_) {
        return iter_.HasCachedEntry() ? iter_.CachedValue(iter_.idx_)
                                      : std::string_view{};
      }
      if (!iter_.TryReadLiveValue(&value_copy, &entry_vanished)) {
        return std::string_view{};
      }
      return std::string_view(value_copy);
    };
    std::string_view encoded_value = read_current_value();
    if (iter_.GetStatus() != Status::kSuccess) {
      fail_state(iter_.GetStatus());
      return;
    }
    static constexpr std::array<char, sizeof(uint64_t)> kEmptyList{};
    while (entry_vanished ||
           (encoded_value.size() == sizeof(uint64_t) &&
            encoded_value ==
                std::string_view(kEmptyList.data(), kEmptyList.size()))) {
      if (CheckTimeoutOnStep()) {
        return;
      }
      if (ascending_ && !step_backward) {
        ++iter_;
      } else {
        --iter_;
      }
      if (!iter_.IsValid()) {
        fail_state(iter_.GetStatus());
        return;
      }
      encoded_value = read_current_value();
      if (iter_.GetStatus() != Status::kSuccess) {
        fail_state(iter_.GetStatus());
        return;
      }
      if (!reload_current_key()) {
        return;
      }
    }
    if (current_entry_composite_) {
      value_offset_ = -1;
      value_list_.clear();
      pos_ = composite_pos;
      if (encoded_value.empty()) {
        include_.Clear();
      } else {
        auto decoded_include = Decode<Row>(encoded_value);
        if (!decoded_include.HasValue()) {
          fail_state(decoded_include.GetStatus());
          return;
        }
        include_ = decoded_include.MoveValue();
      }
      if (!has_last_composite_prefix_ ||
          last_composite_key_prefix_ != current_key_prefix_) {
        ++value_lists_decoded_;
        last_composite_key_prefix_ = current_key_prefix_;
        has_last_composite_prefix_ = true;
      }
      ++value_entries_decoded_;
      entry_loaded_ = true;
      return;
    }
    has_last_composite_prefix_ = false;
    if (StoredAsSingleValue()) {
      auto value = DecodeIndexValue(encoded_value);
      if (!value.HasValue()) {
        fail_state(value.GetStatus());
        return;
      }
      value_offset_ = -1;
      value_list_.clear();
      pos_ = value.Value().pos;
      include_ = value.Value().include;
    } else {
      constexpr size_t kSize = RowPosition::Size() + sizeof(uint64_t);
      if (distinct_keys_mode_ && ascending_ && !resolve_head_ &&
          !index_.RetainsDeletedEntries() &&
          encoded_value.size() >= sizeof(uint64_t) + kSize) {
        uint64_t count = 0;
        DeserializeU64(
            encoded_value
                .data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
            &count);
        const std::string_view entries = encoded_value.substr(sizeof(uint64_t));
        if (count == 1 && entries.size() == kSize) {
          IndexValueType first_val;
          if (DecodePositionOnly(entries.substr(0, kSize), &first_val) &&
              !txn_.HasPageVersionChains(first_val.pos.page_id)) {
            value_list_.resize(1);
            value_list_[0] = first_val;
            value_offset_ = 0;
            pos_ = first_val.pos;
            include_.Clear();
            ++value_lists_decoded_;
            value_entries_decoded_ += static_cast<size_t>(count);
            entry_loaded_ = true;
            return;
          }
        }
      }
      auto values = DecodeIndexValues(encoded_value);
      if (!values.HasValue()) {
        fail_state(values.GetStatus());
        return;
      }
      value_list_ = values.MoveValue();
      ++value_lists_decoded_;
      value_entries_decoded_ += value_list_.size();
    }
    entry_loaded_ = true;
  }
  if (StoredAsSingleValue() || current_entry_composite_) {
    return;
  }
  if (value_offset_ < 0) {
    value_offset_ = (ascending_ && !step_backward)
                        ? 0
                        : static_cast<int64_t>(value_list_.size()) - 1;
  }
  if (value_list_.empty() || value_offset_ < 0 ||
      static_cast<size_t>(value_offset_) >= value_list_.size()) {
    Clear();
    return;
  }
  const auto& value = value_list_[static_cast<size_t>(value_offset_)];
  pos_ = value.pos;
  include_ = value.include;
}

void IndexScanIterator::ResolveRow() const {
  if (cache_heap_images_ && heap_image_page_ == pos_.page_id &&
      pos_.slot < heap_image_slots_.size()) {
    const auto [offset, size] = heap_image_slots_[pos_.slot];
    DecodeVisibleRow(std::string_view(heap_images_).substr(offset, size));
    return;
  }
  bool pause_guard_active = false;
  if (index_read_lock_.HoldsLock()) {
    pause_guard_active = true;
    index_read_lock_ = TransactionManager::IndexReadGuard{};
  }
  ScopeGuard reacquire_guard([&] {
    if (!pause_guard_active || invalidated_ || status_ != Status::kSuccess) {
      return;
    }
    index_read_lock_ = txn_.AcquireIndexReadGuard(index_.Root());
    if (!index_read_lock_.HoldsLock() && txn_.HasTransactionManager()) {
      status_ = Status::kConflicts;
      const_cast<IndexScanIterator*>(this)->Clear();
    }
  });
  const auto fail_resolve = [&](Status st) {
    status_ = std::move(st);
    const_cast<IndexScanIterator*>(this)->Clear();
  };
  StatusOr<PageRef> ref = txn_.GetPageManager()->GetPage(pos_.page_id, true);
  if (!ref.HasValue()) {
    fail_resolve(ref.GetStatus());
    return;
  }
  if (!ref.Value().IsValid() || ref.Value().IsNull() ||
      ref.Value()->Type() != PageType::kRowPage) {
    fail_resolve(Status::kCorrupt);
    return;
  }
  const auto serve_stub = [&]() {
    ref.Value().PageUnlock();
    std::string stub_image;
    if (const Status st = table_.ReadEncodedFromStub(pos_, &stub_image);
        st != Status::kSuccess) {
      fail_resolve(st);
      return;
    }
    last_heap_page_ = pos_.page_id;
    DecodeVisibleRow(stub_image);
  };
  if (ref.Value()->body.row_page.IsColumnarStub()) {
    const page_id_t stub_pid = pos_.page_id;
    if (txn_.IsReadOnly() && !txn_.HasPageVersionChains(stub_pid)) {
      serve_stub();
      return;
    }
    ref.Value().PageUnlock();
    if (const Status h = table_.EnsurePageHydratedIfStub(txn_, stub_pid);
        h != Status::kSuccess) {
      fail_resolve(h);
      return;
    }
    StatusOr<PageRef> again = txn_.GetPageManager()->GetPage(stub_pid, true);
    if (!again.HasValue()) {
      fail_resolve(again.GetStatus());
      return;
    }
    ref = again.MoveValue();
    if (ref.Value().IsNull() || ref.Value()->Type() != PageType::kRowPage) {
      fail_resolve(Status::kCorrupt);
      return;
    }
    if (ref.Value()->body.row_page.IsColumnarStub()) {
      serve_stub();
      return;
    }
  }
  const bool repeated_page = last_heap_page_ == pos_.page_id;
  last_heap_page_ = pos_.page_id;
  if (cache_heap_images_ && repeated_page &&
      !txn_.HasPageVersionChains(pos_.page_id)) {
    const RowPage& page = ref.Value()->body.row_page;
    heap_images_.clear();
    heap_images_.reserve(kPageBodySize);
    heap_image_slots_.resize(page.RowMax());
    for (slot_t slot = 0; slot < page.RowMax(); ++slot) {
      const std::string_view image = page.GetRow(slot);
      heap_image_slots_[slot] = {heap_images_.size(), image.size()};
      heap_images_.append(image);
    }
    heap_image_page_ = pos_.page_id;
    ++heap_page_images_copied_;
    if (pos_.slot < heap_image_slots_.size()) {
      const auto [offset, size] = heap_image_slots_[pos_.slot];
      DecodeVisibleRow(std::string_view(heap_images_).substr(offset, size));
      return;
    }
  }
  StatusOr<std::string_view> row =
      ref.Value()->Read(txn_, pos_.slot, resolve_head_);
  if (!row.HasValue()) {
    if (row.GetStatus() != Status::kNotExists) {
      fail_resolve(row.GetStatus());
      return;
    }
    current_row_.Clear();
    current_row_resolved_ = true;
    return;
  }
  DecodeVisibleRow(row.Value());
}

void IndexScanIterator::DecodeVisibleRow(std::string_view image) const {
  current_row_resolved_ = true;
  if (image.empty()) {
    current_row_.Clear();
    return;
  }
  const auto fail_decode = [&](Status st) {
    status_ = std::move(st);
    const_cast<IndexScanIterator*>(this)->Clear();
  };
  if (cache_heap_images_ && heap_image_page_ == pos_.page_id) {
    auto visible = txn_.ReadVersion(pos_, image, false);
    if (!visible.HasValue()) {
      if (visible.GetStatus() != Status::kNotExists) {
        fail_decode(visible.GetStatus());
        return;
      }
      current_row_.Clear();
      return;
    }
    image = visible.Value();
  }
  txn_.AddReadSet(pos_);
  for (const IntegerPeekCompare& peek : integer_peeks_) {
    const auto peeked = Row::TryPeekInteger(
        image.data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
        table_.schema_, peek.column);
    if (!peeked.HasValue()) {
      fail_decode(peeked.GetStatus());
      return;
    }
    const std::optional<int64_t> val = peeked.Value();
    if (!val.has_value() ||
        !MatchIntegerCompare(*val, peek.op, peek.constant)) {
      current_row_.Clear();
      return;
    }
  }
  StatusOr<size_t> st = Status::kCorrupt;
  const TxnOutOfLineResolver* resolver_ptr = nullptr;
  std::optional<TxnOutOfLineResolver> resolver_holder;
  if (Row::HasOutOfLineRefs(image)) [[unlikely]] {
    resolver_holder.emplace(txn_.MakeOutOfLineResolver());
    resolver_ptr = &*resolver_holder;
  }
  const char* img_ptr =
      image.data();  // NOLINT(bugprone-suspicious-stringview-data-usage)
  if (resolver_ptr != nullptr) {
    st = projection_ ? current_row_.TryDeserializeProjectedWithResolver(
                           image, table_.schema_, *projection_, resolver_ptr)
         : sparse_projection_
             ? current_row_.TryDeserializeSparseWithResolver(
                   image, table_.schema_, *sparse_projection_, resolver_ptr)
             : current_row_.TryDeserializeWithResolver(image, table_.schema_,
                                                       resolver_ptr);
  } else {
    st = projection_ ? current_row_.TryDeserializeProjected(
                           img_ptr, table_.schema_, *projection_)
         : sparse_projection_
             ? current_row_.TryDeserializeSparse(img_ptr, table_.schema_,
                                                 *sparse_projection_)
             : current_row_.TryDeserialize(img_ptr, table_.schema_);
  }
  if (!st.HasValue()) {
    fail_decode(st.GetStatus());
    return;
  }
  ++rows_decoded_;
  if (index_.RetainsDeletedEntries() &&
      index_.GenerateKey(current_row_) != current_key_prefix_) {
    current_row_.Clear();
  }
  current_row_resolved_ = true;
}

bool IndexScanIterator::ReloadResolveHeadValueList() {
  // A streaming DML consumer may have removed the current entry. Read its
  // new length before stepping, without rejecting the old offset: an emptied
  // list must advance to the next key rather than end the scan. Check
  // iter_.GetStatus() before decoding so a failed live re-read propagates its
  // original I/O or corruption status.
  std::string raw;
  bool vanished = false;
  if (!iter_.TryReadLiveValue(&raw, &vanished)) {
    if (iter_.GetStatus() != Status::kSuccess) {
      status_ = iter_.GetStatus();
      Clear();
      return false;
    }
    if (vanished) {
      value_list_.clear();
      return true;
    }
    Clear();
    return false;
  }
  auto values = DecodeIndexValues(raw);
  if (!values.HasValue()) {
    status_ = values.GetStatus();
    Clear();
    return false;
  }
  value_list_ = values.MoveValue();
  ++value_lists_decoded_;
  value_entries_decoded_ += value_list_.size();
  return true;
}

IteratorBase& IndexScanIterator::StepDirection(bool forward) {
  if (!IsValid()) {
    return *this;
  }
  current_row_resolved_ = false;
  if (forward && !ascending_) {
    return operator--();
  }
  if (CheckTimeoutOnStep()) {
    return *this;
  }
  bool list_already_reloaded = false;
  if (StoredAsSingleValue() || current_entry_composite_) {
    if (forward) {
      ++iter_;
    } else {
      --iter_;
    }
    entry_loaded_ = false;
  } else {
    if (resolve_head_) {
      const RowPosition previous_pos = pos_;
      if (!ReloadResolveHeadValueList()) {
        return *this;
      }
      list_already_reloaded = true;
      const auto it = std::ranges::find_if(
          value_list_, [&](const auto& v) { return v.pos == previous_pos; });
      if (it != value_list_.end()) {
        value_offset_ = static_cast<int64_t>((it - value_list_.begin()) +
                                             (forward ? 1 : 0));
      }
    } else if (forward) {
      ++value_offset_;
    }
    if (forward) {
      if (std::cmp_less_equal(value_list_.size(), value_offset_)) {
        ++iter_;
        entry_loaded_ = false;
        value_offset_ = -1;
        list_already_reloaded = false;
      }
    } else if (0 < value_offset_) {
      --value_offset_;
      if (std::cmp_less_equal(value_list_.size(), value_offset_)) {
        if (value_list_.empty()) {
          --iter_;
          entry_loaded_ = false;
          value_offset_ = -1;
          list_already_reloaded = false;
        } else {
          value_offset_ = static_cast<int64_t>(value_list_.size()) - 1;
        }
      }
    } else {
      --iter_;
      entry_loaded_ = false;
      value_offset_ = -1;
      list_already_reloaded = false;
    }
  }
  UpdateIteratorState(/*step_backward=*/!forward, list_already_reloaded);
  return *this;
}

IteratorBase& IndexScanIterator::operator++() {
  return StepDirection(/*forward=*/true);
}

void IndexScanIterator::AdvanceToNextKey() {
  if (!IsValid() || CheckTimeoutOnStep()) {
    return;
  }
  current_row_resolved_ = false;
  if (current_entry_composite_) {
    const std::string prev_prefix = current_key_prefix_;
    auto at_same_prefix = [&]() {
      const std::string_view kv = iter_.KeyView();
      return iter_.IsValid() && kv.starts_with(prev_prefix) &&
             kv.size() == prev_prefix.size() + 1 + RowPosition::Size() &&
             static_cast<uint8_t>(kv[prev_prefix.size()]) ==
                 LsmIndex::kSqlCompositePosTag;
    };
    if (ascending_) {
      constexpr int kLinearSkipLimit = 8;
      int skipped = 0;
      do {
        ++iter_;
        ++skipped;
      } while (skipped < kLinearSkipLimit && at_same_prefix());
      if (at_same_prefix()) {
        const bool keep_cache = iter_.StableLeafCacheEnabled();
        std::string seek_after = prev_prefix;
        seek_after.push_back(static_cast<char>(0xff));
        iter_ = BPlusTreeIterator(&bpt_, &txn_, seek_after,
                                  EncodeEndParts(index_, end_key_),
                                  /*ascending=*/true);
        if (keep_cache) {
          iter_.EnableStableLeafCache();
        } else {
          iter_.DisableStableLeafCache();
        }
      }
    } else {
      std::ignore = iter_.SeekBefore(prev_prefix);
    }
  } else if (ascending_) {
    ++iter_;
  } else {
    --iter_;
  }
  entry_loaded_ = false;
  value_offset_ = -1;
  UpdateIteratorState();
}

IteratorBase& IndexScanIterator::operator--() {
  // operator-- on a descending scan steps toward smaller keys (same direction
  // as operator++).
  return StepDirection(/*forward=*/false);
}

const Row& IndexScanIterator::operator*() const {
  if (!current_row_resolved_ && IsValid()) {
    ResolveRow();
  }
  return current_row_;
}

Row& IndexScanIterator::operator*() {
  if (!current_row_resolved_ && IsValid()) {
    ResolveRow();
  }
  return current_row_;
}

bool IndexScanIterator::TryReadIndexOnly(Row* dst) const {
  if (IsValid() && !index_.RetainsDeletedEntries() &&
      !index_.sc_.HasCaseInsensitiveKey()) {
    static const bool visibility_map_disabled =
        ::tinylamb::platform::GetEnv(
            "TINYLAMB_DISABLE_INDEX_ONLY_VISIBILITY_MAP") != nullptr;
    if (visibility_map_disabled || txn_.HasPageVersionChains(pos_.page_id)) {
      return false;
    }
    const size_t columns = keys_.Count() + include_.Count();
    if (columns == 0) {
      return false;
    }
    dst->values_.resize(columns);
    std::copy(keys_.values_.begin(), keys_.values_.end(), dst->values_.begin());
    std::copy(include_.values_.begin(), include_.values_.end(),
              dst->values_.begin() + static_cast<ptrdiff_t>(keys_.Count()));
    txn_.RecordPublishedCommitDurabilityDependence();
    txn_.RecordIndexOnlyVisibleServe();
    return true;
  }
  return false;
}

void IndexScanIterator::Dump(std::ostream& o, int /*indent*/) const {
  const Schema& schema = table_.GetSchema();
  o << index_.sc_.name_ << " (" << index_.sc_.mode_ << ") on " << schema.Name()
    << ": ";
  PrintSlotList(o, schema, index_.sc_.key_);
  if (!index_.sc_.include_.empty()) {
    o << " Include: ";
    PrintSlotList(o, schema, index_.sc_.include_);
  }
  const auto print_bound = [&o](const std::vector<Value>& parts) {
    if (parts.empty()) {
      o << Value();
    } else if (parts.size() == 1) {
      o << parts.front();
    } else {
      o << "(";
      for (size_t i = 0; i < parts.size(); ++i) {
        if (0 < i) {
          o << ", ";
        }
        o << parts[i];
      }
      o << ")";
    }
  };
  o << " [";
  if (begin_key_ == end_key_) {
    print_bound(begin_key_);
  } else if (ascending_) {
    print_bound(begin_key_);
    o << " -> ";
    print_bound(end_key_);
  } else {
    print_bound(end_key_);
    o << " -> ";
    print_bound(begin_key_);
  }
  o << "]";
}

}  // namespace tinylamb
