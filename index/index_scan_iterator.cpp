/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "index_scan_iterator.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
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
  for (size_t i = 0; i < parts.size() && !parts[i].IsNull(); ++i) {
    encoded += IndexSchema::EncodeKeyValue(parts[i], index.sc_.KeyCollation(i));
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
  if (!encoded.empty() &&
      (encoded_count < index.sc_.key_.size() || !index.StoresSingleValue())) {
    encoded.push_back(static_cast<char>(0xff));
  }
  return encoded;
}

bool KeyImageHasNull(const Row& key_image) {
  return std::ranges::any_of(key_image.values_,
                             [](const Value& v) { return v.IsNull(); });
}

TableLease AcquireTableLease(const Table& table, Transaction& txn,
                             Status* failure) {
  StatusOr<TableLease> lease = table.AcquireLease(txn.ID());
  if (!lease.HasValue()) {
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
      bool ok = true;
      for (size_t i = 0; i < values.size(); ++i) {
        if (!DecodePositionOnly(entries.substr(i * kSize, kSize), &values[i])) {
          ok = false;
          break;
        }
      }
      if (ok) {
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
      external_index_read_lock_(!index_read_lock_.HoldsLock() &&
                                        index_read_guard != nullptr &&
                                        index_read_guard->HoldsLock()
                                    ? index_read_guard
                                    : nullptr),
      bpt_(index.Root()),
      iter_() {
  if (!table_lease_.Valid()) {
    if (status_ == Status::kSuccess) {
      status_ = Status::kConflicts;
    }
    Clear();
    return;
  }
  const bool has_guard =
      index_read_lock_.HoldsLock() ||
      (index_read_guard != nullptr && index_read_guard->HoldsLock());
  if (!resolve_head_ && txn_.HasTransactionManager() && !has_guard) {
    status_ = Status::kConflicts;
    Clear();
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
    Clear();
    return;
  }
  if (!resolve_head_) {
    iter_.EnableStableLeafCache();
  } else {
    // Resolve-head DML scans perform live reads to skip vanished keys cleanly.
    iter_.DisableStableLeafCache();
  }
  const bool exact_point =
      begin_key.size() == index.sc_.key_.size() && begin_key == end_key;
  if (!resolve_head_ && !exact_point && has_guard) {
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
  if ((++advance_steps_ & 255U) == 0 && txn_.HasStatementTimeout()) {
    if (const Status ts = txn_.CheckStatementTimeout();
        ts != Status::kSuccess) {
      Fail(ts);
      return true;
    }
  }
  return false;
}

std::string IndexScanIterator::GetValue() const { return iter_.Value(); }

RowPosition IndexScanIterator::Position() const {
  return IsValid() ? pos_ : RowPosition{};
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

Status IndexScanIterator::ApplyProjection(const std::vector<slot_t>& columns,
                                          bool sparse) {
  if (resolve_head_) {
    return Status::kInvalidArgument;
  }
  if (!sparse && (index_.RetainsDeletedEntries() || columns.empty())) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(
      ValidateSortedColumns(columns, table_.GetSchema().ColumnCount()));
  if (sparse && index_.RetainsDeletedEntries()) {
    for (const slot_t key_col : index_.sc_.key_) {
      if (!std::ranges::binary_search(columns, key_col)) {
        return Status::kInvalidArgument;
      }
    }
  }
  if (sparse) {
    sparse_projection_ = columns;
    projection_.reset();
  } else {
    projection_ = columns;
    sparse_projection_.reset();
  }
  if (IsValid()) {
    current_row_resolved_ = false;
  }
  current_row_.Clear();
  return Status::kSuccess;
}

Status IndexScanIterator::SetProjection(const std::vector<slot_t>& columns) {
  return ApplyProjection(columns, /*sparse=*/false);
}

Status IndexScanIterator::SetSparseProjection(
    const std::vector<slot_t>& columns) {
  return ApplyProjection(columns, /*sparse=*/true);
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
  index_read_lock_ = TransactionManager::IndexReadGuard{};
}

void IndexScanIterator::Fail(Status st) const {
  if (st != Status::kSuccess) {
    status_ = std::move(st);
  }
  const_cast<IndexScanIterator*>(this)->Clear();
}

void IndexScanIterator::UpdateIteratorState(bool step_backward,
                                            bool list_already_reloaded) {
  if (!iter_.IsValid()) {
    Fail(iter_.GetStatus());
    return;
  }
  if (!entry_loaded_ || (resolve_head_ && !list_already_reloaded)) {
    RowPosition composite_pos;
    std::string value_copy;
    std::string_view encoded_value;
    static constexpr std::array<char, sizeof(uint64_t)> kEmptyList{};
    for (;;) {
      if (!iter_.IsValid()) {
        Fail(iter_.GetStatus());
        return;
      }
      std::string key_copy;
      const std::string_view encoded_key =
          iter_.stable_leaf_cache_
              ? (iter_.HasCachedEntry() ? iter_.CachedKey(iter_.idx_)
                                        : std::string_view{})
              : std::string_view(key_copy = iter_.Key());
      if (iter_.GetStatus() != Status::kSuccess) {
        Fail(iter_.GetStatus());
        return;
      }
      if (const Status d = DecodeIndexKeyOrComposite(
              encoded_key, index_.sc_.key_.size(), &keys_, &current_key_prefix_,
              &current_entry_composite_, &composite_pos);
          d != Status::kSuccess) {
        Fail(d);
        return;
      }
      for (size_t i = 0; i < keys_.values_.size(); ++i) {
        if (!keys_.values_[i].IsNull() &&
            keys_.values_[i].type == ValueType::kVarChar &&
            !keys_.values_[i].IsJson() &&
            index_.sc_.KeyCollation(i) == Collation::kBinary) {
          keys_.values_[i].SetCollation(
              static_cast<uint8_t>(Collation::kBinary));
        }
      }
      bool entry_vanished = false;
      if (iter_.stable_leaf_cache_) {
        encoded_value = iter_.HasCachedEntry() ? iter_.CachedValue(iter_.idx_)
                                               : std::string_view{};
      } else if (iter_.TryReadLiveValue(&value_copy, &entry_vanished)) {
        encoded_value = value_copy;
      } else {
        encoded_value = {};
      }
      if (iter_.GetStatus() != Status::kSuccess) {
        Fail(iter_.GetStatus());
        return;
      }
      const bool empty_list =
          encoded_value.size() == sizeof(uint64_t) &&
          encoded_value ==
              std::string_view(kEmptyList.data(), kEmptyList.size());
      if (!entry_vanished && !empty_list) {
        break;
      }
      if (CheckTimeoutOnStep()) {
        return;
      }
      if (ascending_ && !step_backward) {
        ++iter_;
      } else {
        --iter_;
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
          Fail(decoded_include.GetStatus());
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
        Fail(value.GetStatus());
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
          encoded_value.size() == sizeof(uint64_t) + kSize) {
        uint64_t count = 0;
        DeserializeU64(
            encoded_value
                .data(),  // NOLINT(bugprone-suspicious-stringview-data-usage)
            &count);
        IndexValueType first_val;
        if (count == 1 &&
            DecodePositionOnly(encoded_value.substr(sizeof(uint64_t), kSize),
                               &first_val) &&
            !txn_.HasPageVersionChains(first_val.pos.page_id)) {
          value_list_.assign(1, first_val);
          value_offset_ = 0;
          pos_ = first_val.pos;
          include_.Clear();
          ++value_lists_decoded_;
          ++value_entries_decoded_;
          entry_loaded_ = true;
          return;
        }
      }
      auto values = DecodeIndexValues(encoded_value);
      if (!values.HasValue()) {
        Fail(values.GetStatus());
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
  // Release the owning index read guard (internal or caller-owned) before
  // latching heap pages to preserve lock order (L2 Page::Latch before L3
  // IndexReadGuard).
  TransactionManager::IndexReadGuard* active_guard = nullptr;
  if (index_read_lock_.IsSoleOwner()) {
    active_guard = &index_read_lock_;
  } else if (external_index_read_lock_ != nullptr &&
             external_index_read_lock_->IsSoleOwner()) {
    active_guard = external_index_read_lock_;
  } else if (txn_.HasTransactionManager() &&
             (index_read_lock_.HoldsLock() ||
              (external_index_read_lock_ != nullptr &&
               external_index_read_lock_->HoldsLock()) ||
              TransactionManager::ThreadHoldsIndexReadGuard())) {
    // A nested/same-thread IndexReadGuard holds L3 (on this or another shard),
    // so pausing only our handle (or holding none, e.g. resolve_head=true)
    // cannot drop L3 before latching a heap page (L2).
    Fail(Status::kConflicts);
    return;
  }
  const bool was_stale =
      active_guard != nullptr && txn_.IndexKeysMayBeStale(index_.Root());
  bool pause_guard_active = false;
  if (active_guard != nullptr) {
    pause_guard_active = true;
    *active_guard = TransactionManager::IndexReadGuard{};
  }
  ScopeGuard reacquire_guard([&] {
    if (!pause_guard_active) {
      return;
    }
    if (active_guard != external_index_read_lock_ &&
        (invalidated_ || status_ != Status::kSuccess)) {
      return;
    }
    *active_guard = txn_.AcquireIndexReadGuard(index_.Root());
    if (invalidated_ || status_ != Status::kSuccess) {
      return;
    }
    if ((!active_guard->HoldsLock() && txn_.HasTransactionManager()) ||
        (!was_stale && txn_.IndexKeysMayBeStale(index_.Root()))) {
      Fail(Status::kConflicts);
    }
  });
  const auto get_row_page = [&](page_id_t pid) -> StatusOr<PageRef> {
    StatusOr<PageRef> ref = txn_.GetPageManager()->GetPage(pid, true);
    if (!ref.HasValue()) {
      return ref.GetStatus();
    }
    if (!ref.Value().IsValid() || ref.Value().IsNull() ||
        ref.Value()->Type() != PageType::kRowPage) {
      return Status::kCorrupt;
    }
    return ref;
  };
  StatusOr<PageRef> ref = get_row_page(pos_.page_id);
  if (!ref.HasValue()) {
    Fail(ref.GetStatus());
    return;
  }
  if (ref.Value()->body.row_page.IsColumnarStub()) {
    const page_id_t stub_pid = pos_.page_id;
    if (!txn_.IsReadOnly() || txn_.HasPageVersionChains(stub_pid)) {
      ref.Value().PageUnlock();
      if (const Status h = table_.EnsurePageHydratedIfStub(txn_, stub_pid);
          h != Status::kSuccess) {
        Fail(h);
        return;
      }
      ref = get_row_page(stub_pid);
      if (!ref.HasValue()) {
        Fail(ref.GetStatus());
        return;
      }
    }
    if (ref.Value()->body.row_page.IsColumnarStub()) {
      ref.Value().PageUnlock();
      std::string stub_image;
      if (const Status st = table_.ReadEncodedFromStub(pos_, &stub_image);
          st != Status::kSuccess) {
        Fail(st);
        return;
      }
      last_heap_page_ = pos_.page_id;
      DecodeVisibleRow(stub_image);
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
      Fail(row.GetStatus());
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
  if (cache_heap_images_ && heap_image_page_ == pos_.page_id) {
    auto visible = txn_.ReadVersion(pos_, image, false);
    if (!visible.HasValue()) {
      if (visible.GetStatus() != Status::kNotExists) {
        Fail(visible.GetStatus());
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
      Fail(peeked.GetStatus());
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
  std::optional<TxnOutOfLineResolver> resolver_holder;
  const TxnOutOfLineResolver* resolver_ptr = nullptr;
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
    Fail(st.GetStatus());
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
  std::string raw;
  bool vanished = false;
  if (!iter_.TryReadLiveValue(&raw, &vanished)) {
    if (iter_.GetStatus() != Status::kSuccess) {
      Fail(iter_.GetStatus());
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
    Fail(values.GetStatus());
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
  const auto reset_to_next_entry = [&]() {
    if (forward) {
      ++iter_;
    } else {
      --iter_;
    }
    entry_loaded_ = false;
    value_offset_ = -1;
    list_already_reloaded = false;
  };
  if (StoredAsSingleValue() || current_entry_composite_) {
    reset_to_next_entry();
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
        reset_to_next_entry();
      }
    } else if (0 < value_offset_) {
      --value_offset_;
      if (std::cmp_less_equal(value_list_.size(), value_offset_)) {
        if (value_list_.empty()) {
          reset_to_next_entry();
        } else {
          value_offset_ = static_cast<int64_t>(value_list_.size()) - 1;
        }
      }
    } else {
      reset_to_next_entry();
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
  return StepDirection(/*forward=*/false);
}

const Row& IndexScanIterator::operator*() const {
  if (!current_row_resolved_ && IsValid()) {
    ResolveRow();
  }
  return current_row_;
}

Row& IndexScanIterator::operator*() {
  return const_cast<Row&>(*std::as_const(*this));
}

bool IndexScanIterator::TryReadIndexOnly(Row* dst) const {
  if (!IsValid() || index_.RetainsDeletedEntries() ||
      index_.sc_.HasCaseInsensitiveKey()) {
    return false;
  }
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
        o << (i > 0 ? ", " : "") << parts[i];
      }
      o << ")";
    }
  };
  o << " [";
  if (begin_key_ == end_key_) {
    print_bound(begin_key_);
  } else {
    print_bound(ascending_ ? begin_key_ : end_key_);
    o << " -> ";
    print_bound(ascending_ ? end_key_ : begin_key_);
  }
  o << "]";
}

}  // namespace tinylamb
