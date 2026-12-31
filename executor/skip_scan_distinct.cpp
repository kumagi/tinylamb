/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/skip_scan_distinct.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/decoder.hpp"
#include "common/exception_status.hpp"
#include "common/scope_exit.hpp"
#include "common/status_or.hpp"
#include "expression/data_chunk.hpp"
#include "expression/expression.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "index/lsm_index.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

std::string EncodeParts(const std::vector<Value>& parts) {
  std::string encoded;
  encoded.reserve(parts.size() * 16);
  for (const Value& value : parts) {
    // Keep NULL markers intact so composite prefixes are never truncated.
    encoded += value.EncodeMemcomparableFormat();
  }
  return encoded;
}

std::string EncodeEndParts(const Index& index,
                           const std::vector<Value>& parts) {
  std::string encoded = EncodeParts(parts);
  const bool may_have_composite =
      !index.StoresSingleValue() ||
      std::ranges::any_of(parts, [](const Value& v) { return v.IsNull(); });
  if (!encoded.empty() &&
      (parts.size() < index.sc_.key_.size() || may_have_composite)) {
    encoded.push_back(static_cast<char>(0xff));
  }
  return encoded;
}

bool KeyImageHasNull(const Row& key_image) {
  return std::ranges::any_of(key_image.values_,
                             [](const Value& v) { return v.IsNull(); });
}

void StepIter(LsmIndexIterator* it, bool ascending) {
  if (ascending) {
    ++(*it);
  } else {
    --(*it);
  }
}

Status IgnoreNotExists(const Status& s) {
  return s == Status::kNotExists ? Status(Status::kSuccess) : s;
}

std::string EncodePrefix(const Row& key, size_t prefix_cols) {
  std::vector<Value> parts;
  parts.reserve(prefix_cols);
  for (size_t col = 0; col < prefix_cols && col < key.Count(); ++col) {
    parts.push_back(key[col]);
  }
  return EncodeParts(parts);
}

}  // namespace

SkipScanDistinct::SkipScanDistinct(
    Transaction& txn, const Table& table, const Index& index,
    const Value& begin, const Value& end, bool ascending, Expression where,
    Schema sc, size_t prefix_cols,
    TransactionManager::IndexReadGuard index_read_guard)
    : SkipScanDistinct(
          txn, table, index,
          begin.IsNull() ? std::vector<Value>{} : std::vector<Value>{begin},
          end.IsNull() ? std::vector<Value>{} : std::vector<Value>{end},
          ascending, std::move(where), std::move(sc), prefix_cols,
          std::move(index_read_guard)) {}

SkipScanDistinct::SkipScanDistinct(
    Transaction& txn, const Table& table, const Index& index,
    const std::vector<Value>& begin_key, const std::vector<Value>& end_key,
    bool ascending, Expression where, Schema sc, size_t prefix_cols,
    TransactionManager::IndexReadGuard index_read_guard)
    : txn_(txn),
      table_(table),
      index_(index),
      begin_key_(begin_key),
      end_key_(end_key),
      ascending_(ascending),
      where_(std::move(where)),
      schema_(std::move(sc)),
      prefix_cols_(prefix_cols),
      is_unique_(index.StoresSingleValue()),
      index_read_guard_(index_read_guard.HoldsLock()
                            ? std::move(index_read_guard)
                            : txn.AcquireIndexReadGuard(index.Root())),
      bpt_(index.Root()),
      iter_() {
  if (txn_.HasTransactionManager() && !index_read_guard_.HoldsLock()) {
    finished_ = true;
    FailWith(Status::kConflicts);
    return;
  }
  was_stale_ = txn_.IndexKeysMayBeStale(index_.Root());
  initial_mutation_epoch_ = txn_.IndexMutationEpoch(index_.Root());
  iter_ = BPlusTreeIterator(&bpt_, &txn_, EncodeParts(begin_key_),
                            EncodeEndParts(index_, end_key_), ascending_);
  index_read_guard_ = TransactionManager::IndexReadGuard();
}

Status SkipScanDistinct::ResolveCurrentRow() {
  current_row_.Clear();
  bool paused_guard = false;
  bool reacquire_conflict = false;
  Status read_status = Status::kSuccess;
  {
    // Release the owning index read guard (L3) before latching heap pages (L2)
    // to preserve docs/lock_order.md (L2 Page::Latch before L3 IndexReadGuard).
    if (index_read_guard_.HoldsLock()) {
      if (!index_read_guard_.IsSoleOwner()) {
        if (txn_.HasTransactionManager()) {
          return Status::kConflicts;
        }
      } else {
        paused_guard = true;
        index_read_guard_ = TransactionManager::IndexReadGuard{};
      }
    }
    const ScopeExit reacquire([&] {
      if (!paused_guard) {
        return;
      }
      index_read_guard_ = txn_.AcquireIndexReadGuard(index_.Root());
      if ((!index_read_guard_.HoldsLock() && txn_.HasTransactionManager()) ||
          txn_.IndexMutationEpoch(index_.Root()) != initial_mutation_epoch_ ||
          (!was_stale_ && txn_.IndexKeysMayBeStale(index_.Root()))) {
        reacquire_conflict = true;
      }
    });
    // Keep PageRef in an inner scope so L2 is released before `reacquire`
    // takes L3 again.
    read_status = [&]() -> Status {
      const auto decode = [this](std::string_view image) -> Status {
        try {
          if (current_row_.DeserializeBounded(image.data(), image.size(),
                                              table_.GetSchema()) !=
              image.size()) {
            current_row_.Clear();
            return StatusError(StatusCode::kCorrupt,
                               "trailing bytes in row image");
          }
        } catch (const std::runtime_error& error) {
          current_row_.Clear();
          return StatusError(StatusCode::kCorrupt, error.what());
        } catch (...) {
          current_row_.Clear();
          return StatusFromCurrentException("could not decode DISTINCT row");
        }
        return Status::kSuccess;
      };
      ASSIGN_OR_RETURN(
          PageRef, ref,
          txn_.GetPageManager()->GetPage(current_pos_.page_id, true));
      if (!ref.IsValid()) {
        return Status::kSuccess;
      }
      if (ref->Type() != PageType::kRowPage) {
        return StatusError(StatusCode::kCorrupt,
                           "DISTINCT index entry points to a non-row page");
      }
      if (ref->body.row_page.IsColumnarStub()) {
        ref.PageUnlock();
        std::string stub_image;
        if (const Status ds =
                table_.ReadEncodedFromStub(current_pos_, &stub_image);
            ds != Status::kSuccess) {
          return IgnoreNotExists(ds);
        }
        const StatusOr<std::string_view> visible = txn_.ReadVersion(
            current_pos_, std::string_view(stub_image), /*resolve_head=*/false);
        return visible.HasValue() ? decode(visible.Value())
                                  : IgnoreNotExists(visible.GetStatus());
      }
      StatusOr<std::string_view> row =
          ref->Read(txn_, current_pos_.slot, /*resolve_head=*/false);
      return row.HasValue() ? decode(row.Value())
                            : IgnoreNotExists(row.GetStatus());
    }();
  }
  if (read_status.GetCode() == StatusCode::kQueryCanceled ||
      read_status.GetCode() == StatusCode::kMemoryLimitExceeded) {
    current_row_.Clear();
    return read_status;
  }
  if (reacquire_conflict) {
    current_row_.Clear();
    return Status::kConflicts;
  }
  return read_status;
}

void SkipScanDistinct::SeekNextDistinct(const std::string& prev_encoded_key,
                                        const Row& prev_key) {
  auto seek_after_key = [&](std::string prefix) {
    prefix.push_back(static_cast<char>(0xff));
    iter_ = BPlusTreeIterator(&bpt_, &txn_, prefix,
                              EncodeEndParts(index_, end_key_),
                              /*ascending=*/true);
  };
  if (prefix_cols_ == 0 || prefix_cols_ >= index_.sc_.key_.size()) {
    if (prev_encoded_key.empty()) {
      StepIter(&iter_, ascending_);
      return;
    }
    if (!ascending_) {
      (void)iter_.SeekBefore(prev_encoded_key);
      return;
    }
    auto same_sibling = [&](std::string_view k) {
      return k.size() == prev_encoded_key.size() + 1 + RowPosition::Size() &&
             k.starts_with(prev_encoded_key) &&
             static_cast<uint8_t>(k[prev_encoded_key.size()]) ==
                 LsmIndex::kSqlCompositePosTag;
    };
    int skipped = 0;
    do {
      ++iter_;
      ++skipped;
    } while (iter_.IsValid() && same_sibling(iter_.KeyView()) && skipped < 8);
    if (iter_.IsValid() && same_sibling(iter_.KeyView())) {
      seek_after_key(prev_encoded_key);
    }
    return;
  }

  if (!ascending_) {
    (void)iter_.SeekBefore(EncodePrefix(prev_key, prefix_cols_));
    return;
  }
  ++iter_;
  while (iter_.IsValid()) {
    Row next_key;
    bool next_is_composite = false;
    RowPosition next_composite_pos;
    if (const Status decoded = IndexScanIterator::DecodeIndexKeyOrComposite(
            iter_.KeyView(), index_.sc_.key_.size(), &next_key, nullptr,
            &next_is_composite, &next_composite_pos);
        decoded != Status::kSuccess) {
      finished_ = true;
      FailWith(decoded);
      return;
    }
    bool prefix_equal = true;
    for (size_t col = 0;
         col < prefix_cols_ && col < prev_key.Count() && col < next_key.Count();
         ++col) {
      if (prev_key[col] != next_key[col]) {
        prefix_equal = false;
        break;
      }
    }
    if (!prefix_equal) {
      break;
    }
    seek_after_key(EncodePrefix(prev_key, prefix_cols_));
  }
}

size_t SkipScanDistinct::NextBatch(DataChunk* destination, size_t max_rows) {
  if (destination == nullptr || max_rows == 0) {
    return 0;
  }
  destination->Reset();
  auto fail = [&](const Status& s) -> size_t {
    index_read_guard_ = TransactionManager::IndexReadGuard();
    finished_ = true;
    FailWith(s);
    // Error => void batch so early-stopping parents never observe partial rows.
    destination->Reset();
    return 0;
  };
  if (finished_ || !ok()) {
    index_read_guard_ = TransactionManager::IndexReadGuard();
    return 0;
  }
  // Acquire L3 only for the duration of this batch so idle sibling scans on
  // the same thread never hold shared guards across each other.
  const bool need_guard =
      !index_read_guard_.HoldsLock() && txn_.HasTransactionManager();
  if (need_guard) {
    index_read_guard_ = txn_.AcquireIndexReadGuard(index_.Root());
    if (!index_read_guard_.HoldsLock() ||
        txn_.IndexMutationEpoch(index_.Root()) != initial_mutation_epoch_ ||
        (!was_stale_ && txn_.IndexKeysMayBeStale(index_.Root()))) {
      return fail(Status::kConflicts);
    }
  }
  const ScopeExit release_on_exit([&] {
    if (need_guard) {
      index_read_guard_ = TransactionManager::IndexReadGuard();
    }
  });
  auto check_candidate = [&](const RowPosition& pos) -> StatusOr<bool> {
    current_pos_ = pos;
    RETURN_IF_FAIL(ResolveCurrentRow());
    if (!current_row_.IsValid()) {
      return false;
    }
    if (where_) {
      ASSIGN_OR_RETURN(Value, res, where_->TryEvaluate(current_row_, schema_));
      return res.Truthy();
    }
    return true;
  };
  static constexpr std::array<char, sizeof(uint64_t)> kEmptyList{};
  size_t iter_steps = 0;
  while (destination->Size() < max_rows && !finished_ && iter_.IsValid()) {
    if ((iter_steps++ & 1023U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        return fail(ts);
      }
    }
    const std::string raw_key = iter_.Key();
    const std::string raw_value = iter_.Value();
    if (iter_.GetStatus() != Status::kSuccess) {
      return fail(iter_.GetStatus());
    }
    current_index_key_.Clear();
    std::string key_prefix;
    bool is_composite = false;
    RowPosition composite_pos;
    if (const Status decoded = IndexScanIterator::DecodeIndexKeyOrComposite(
            raw_key, index_.sc_.key_.size(), &current_index_key_, &key_prefix,
            &is_composite, &composite_pos);
        decoded != Status::kSuccess) {
      return fail(decoded);
    }
    const bool vanished_composite =
        is_composite && raw_value.size() == kEmptyList.size() &&
        raw_value == std::string_view(kEmptyList.data(), kEmptyList.size());
    if ((!is_composite && raw_value.empty()) || vanished_composite) {
      StepIter(&iter_, ascending_);
      continue;
    }
    const auto probe_entry = [&]() -> StatusOr<bool> {
      if (is_composite) {
        if (!raw_value.empty()) {
          RETURN_IF_FAIL(Decode<Row>(raw_value).GetStatus());
        }
        return check_candidate(composite_pos);
      }
      if (is_unique_ && !KeyImageHasNull(current_index_key_)) {
        ASSIGN_OR_RETURN(Table::IndexValueType, val,
                         Decode<Table::IndexValueType>(raw_value));
        return check_candidate(val.pos);
      }
      ASSIGN_OR_RETURN(std::vector<Table::IndexValueType>, vals,
                       Decode<std::vector<Table::IndexValueType>>(raw_value));
      for (const Table::IndexValueType& entry : vals) {
        ASSIGN_OR_RETURN(bool, ok, check_candidate(entry.pos));
        if (ok) {
          return true;
        }
      }
      return false;
    };
    const StatusOr<bool> found = probe_entry();
    if (!found.HasValue()) {
      return fail(found.GetStatus());
    }
    if (found.Value()) {
      const bool need_composite_skip =
          is_composite ||
          (ascending_ && (!is_unique_ || KeyImageHasNull(current_index_key_)));
      const Row prev_key = current_index_key_;
      destination->Append(current_row_, current_pos_);
      SeekNextDistinct(need_composite_skip ? key_prefix : std::string{},
                       prev_key);
    } else {
      StepIter(&iter_, ascending_);
    }
  }
  if (GetStatus() != Status::kSuccess) {
    finished_ = true;
    destination->Reset();
    return 0;
  }
  if (!iter_.IsValid()) {
    finished_ = true;
    if (iter_.GetStatus() != Status::kSuccess) {
      return fail(iter_.GetStatus());
    }
  }
  return destination->Size();
}

void SkipScanDistinct::Dump(std::ostream& o, int /*indent*/) const {
  o << "SkipScanDistinct on " << table_.GetSchema().Name() << " using "
    << index_.sc_.name_ << " (prefix_cols=" << prefix_cols_ << ")";
}

void SkipScanDistinct::Explain(std::ostream& o, int indent) const {
  Dump(o, indent);
}

}  // namespace tinylamb
