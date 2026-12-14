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

#include "index/lsm_index.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <ostream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/serdes.hpp"
#include "common/status_or.hpp"
#include "page/page_lsm_store.hpp"
#include "page/page_manager.hpp"
#include "page/page_ref.hpp"
#include "page/page_type.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {
namespace {

std::string EncodeNonUniquePrefix(std::string_view key) {
  size_t zeros = 0;
  for (const char c : key) {
    if (c == '\0') {
      ++zeros;
    }
  }
  std::string out;
  out.reserve(key.size() + zeros + 2);
  for (const char c : key) {
    if (c == '\0') {
      out.push_back('\0');
      out.push_back('\x01');
    } else {
      out.push_back(c);
    }
  }
  out.push_back('\0');
  out.push_back('\0');
  return out;
}

}  // namespace

void LsmIndexIterator::Clear() {
  valid_ = false;
  window_.clear();
  window_base_ = 0;
  window_bytes_ = 0;
  scan_cursor_.reset();
  idx_ = 0;
  status_ = Status::kSuccess;
  stable_leaf_cache_ = true;
  begin_.clear();
  end_.clear();
  ascending_ = true;
  // A cleared iterator must return to the same state as a default-constructed
  // one; leaving the tree/txn bound would let a later misuse read through a
  // stale transaction after the cursor was reset.
  tree_ = nullptr;
  txn_ = nullptr;
}

LsmIndexIterator::~LsmIndexIterator() = default;
LsmIndexIterator::LsmIndexIterator(LsmIndexIterator&& other) noexcept
    : stable_leaf_cache_(other.stable_leaf_cache_),
      idx_(other.idx_),
      tree_(other.tree_),
      txn_(other.txn_),
      begin_(std::move(other.begin_)),
      end_(std::move(other.end_)),
      ascending_(other.ascending_),
      window_(std::move(other.window_)),
      window_base_(other.window_base_),
      window_bytes_(other.window_bytes_),
      scan_cursor_(std::move(other.scan_cursor_)),
      valid_(other.valid_),
      status_(std::move(other.status_)) {
  other.Clear();
}
LsmIndexIterator& LsmIndexIterator::operator=(
    LsmIndexIterator&& other) noexcept {
  if (this == &other) {
    return *this;
  }
  stable_leaf_cache_ = other.stable_leaf_cache_;
  idx_ = other.idx_;
  tree_ = other.tree_;
  txn_ = other.txn_;
  begin_ = std::move(other.begin_);
  end_ = std::move(other.end_);
  ascending_ = other.ascending_;
  window_ = std::move(other.window_);
  window_base_ = other.window_base_;
  window_bytes_ = other.window_bytes_;
  scan_cursor_ = std::move(other.scan_cursor_);
  valid_ = other.valid_;
  status_ = std::move(other.status_);
  other.Clear();
  return *this;
}

LsmIndexIterator::LsmIndexIterator(LsmIndex* tree, Transaction* txn,
                                   std::string_view begin, std::string_view end,
                                   bool ascending)
    // OpenLsmScanCursor produces a transaction-filtered snapshot into the
    // bounded sliding window without pinning pages or leaves; resolve_head
    // callers (IndexScanIterator) call DisableStableLeafCache() explicitly.
    : stable_leaf_cache_(true),
      tree_(tree),
      txn_(txn),
      begin_(begin),
      end_(end),
      ascending_(ascending) {
  if (tree_ == nullptr || txn_ == nullptr ||
      txn_->GetPageManager() == nullptr) {
    valid_ = false;
    return;
  }
  PageManager* pm = txn_->GetPageManager();
  // Both ascending and descending scans stream lazily through PageManager's
  // bounded-memory LsmScanCursor (~32 KiB per SSTable run) and keep only a
  // bounded sliding window in RAM, so early-terminating scans (LIMIT pushdown,
  // DESC LIMIT 1) never materialize O(N) entries.
  scan_cursor_ =
      pm->OpenLsmScanCursor(tree_->Root(), begin_, end_, txn_, ascending_);
  if (PullNext()) {
    valid_ = true;
    idx_ = 0;
    return;
  }
  valid_ = false;
}

const std::pair<std::string, std::string>* LsmIndexIterator::EntryAt(
    size_t i) const {
  if (i < window_base_) {
    return nullptr;
  }
  const size_t rel = i - window_base_;
  return rel < window_.size() ? &window_[rel] : nullptr;
}

size_t LsmIndexIterator::EntryCount() const {
  return window_base_ + window_.size();
}

bool LsmIndexIterator::PullNext() {
  std::pair<std::string, std::string> entry;
  if (scan_cursor_ == nullptr || !scan_cursor_->Next(&entry)) {
    if (scan_cursor_ != nullptr) {
      status_ = scan_cursor_->status();
    }
    return false;
  }
  const size_t entry_bytes = entry.first.size() + entry.second.size();
  window_.push_back(std::move(entry));
  window_bytes_ += entry_bytes;
  // Evict oldest entries once the window exceeds the entry or byte cap,
  // preserving the current entry plus at least one predecessor so a single
  // backward step stays O(1) without reopening a cursor.
  while (
      window_.size() > 2 &&
      (window_.size() > kMaxWindowEntries || window_bytes_ > kMaxWindowBytes) &&
      window_base_ < idx_) {
    const size_t front_bytes =
        window_.front().first.size() + window_.front().second.size();
    window_bytes_ =
        window_bytes_ >= front_bytes ? window_bytes_ - front_bytes : 0;
    window_.pop_front();
    ++window_base_;
  }
  return true;
}

std::string_view LsmIndexIterator::KeyView() const {
  // A lazy cursor may have failed while previous entries are still buffered
  // (e.g. after backward step). Never hand back one of those stale keys as if
  // it were current -- Key() must agree with GetStatus()/Value(), so report no
  // key once the cursor has recorded an error.
  if (status_ != Status::kSuccess) {
    return {};
  }
  const auto* e = valid_ ? EntryAt(idx_) : nullptr;
  return e != nullptr ? std::string_view(e->first) : std::string_view{};
}

std::string LsmIndexIterator::Key() const { return std::string(KeyView()); }

bool LsmIndexIterator::DecodeCompositeKey(std::string* key_out,
                                          RowPosition* pos_out) const {
  if (!IsValid()) {
    return false;
  }
  return LsmIndex::DecodeNonUniqueKey(KeyView(), key_out, pos_out);
}

bool LsmIndexIterator::TryReadLiveValue(std::string* out,
                                        bool* vanished) const {
  if (vanished != nullptr) {
    *vanished = false;
  }
  if (out != nullptr) {
    out->clear();
  }
  // Mirror Key(): a lazy cursor may have failed while older entries are still
  // buffered. Returning one of those while Key() reports no key would hand
  // callers an inconsistent (empty key, non-empty value) entry and hide the
  // error, so once status_ is set both accessors report no data.
  if (status_ != Status::kSuccess) {
    return false;
  }
  const auto* e = valid_ ? EntryAt(idx_) : nullptr;
  if (e == nullptr) {
    return false;
  }
  if (!stable_leaf_cache_ && txn_ != nullptr && tree_ != nullptr &&
      txn_->GetPageManager() != nullptr) {
    StatusOr<std::string> live =
        txn_->GetPageManager()->LsmRead(tree_->Root(), e->first, txn_);
    if (live.HasValue()) {
      if (out != nullptr) {
        *out = live.MoveValue();
      }
      return true;
    }
    if (live.GetStatus() == Status::kNotExists) {
      // The key vanished between cursor creation and this live re-read. Do not
      // leak a fake payload to generic callers; signal *vanished so
      // resolve-head index scans can advance past the deleted entry cleanly.
      if (vanished != nullptr) {
        *vanished = true;
      }
      return false;
    }
    // A real read failure (I/O error, corruption, ...) must reach GetStatus()
    // instead of silently falling through to the stale snapshot value.
    status_ = live.GetStatus();
    return false;
  }
  if (out != nullptr) {
    *out = e->second;
  }
  return true;
}

std::string LsmIndexIterator::Value() const {
  std::string out;
  if (!TryReadLiveValue(&out, nullptr)) {
    return {};
  }
  return out;
}

void LsmIndexIterator::StepForwardInScanDirection() {
  // IsValid() also checks the sticky cursor status; do not advance past an
  // entry once an error has been recorded.
  if (!IsValid()) {
    return;
  }
  ++idx_;
  if (idx_ < EntryCount()) {
    // Revisiting an already-pulled entry after a backward step. The cursor can
    // fail while such buffered entries remain (PullNext has not been called
    // again yet), so surface that error now instead of letting GetStatus()
    // keep reporting a clean exhaustion.
    if (scan_cursor_ != nullptr && status_ == Status::kSuccess) {
      const Status cursor_status = scan_cursor_->status();
      if (cursor_status != Status::kSuccess) {
        status_ = cursor_status;
      }
    }
    return;
  }
  if (scan_cursor_ != nullptr && PullNext()) {
    // The pulled entry now sits at logical position idx_.
    return;
  }
  valid_ = false;
}

void LsmIndexIterator::StepBackwardInScanDirection() {
  if (!IsValid()) {
    return;
  }
  if (scan_cursor_ != nullptr && status_ == Status::kSuccess) {
    const Status cursor_status = scan_cursor_->status();
    if (cursor_status != Status::kSuccess) {
      status_ = cursor_status;
      valid_ = false;
      return;
    }
  }
  if (idx_ == 0) {
    valid_ = false;
    return;
  }
  if (idx_ > window_base_) {
    --idx_;
    return;
  }
  // Rare fallback: caller retreated further back than the bounded sliding
  // window. Locate the exact predecessor of `window_.front().first` within
  // [begin_, end_] without materializing the full range.
  if (tree_ == nullptr || txn_ == nullptr ||
      txn_->GetPageManager() == nullptr || window_.empty()) {
    valid_ = false;
    return;
  }
  PageManager* pm = txn_->GetPageManager();
  const std::string cur_key = window_.front().first;
  std::pair<std::string, std::string> prev_entry;
  bool found = false;
  if (ascending_) {
    auto rev = pm->OpenLsmScanCursor(tree_->Root(), begin_, end_, txn_,
                                     /*ascending=*/false);
    found = rev->SeekBefore(cur_key, &prev_entry);
    if (rev->status() != Status::kSuccess) {
      status_ = rev->status();
      valid_ = false;
      return;
    }
  } else {
    auto fwd = pm->OpenLsmScanCursor(tree_->Root(), cur_key, end_, txn_,
                                     /*ascending=*/true);
    while (fwd->Next(&prev_entry)) {
      if (prev_entry.first > cur_key) {
        found = true;
        break;
      }
    }
    if (fwd->status() != Status::kSuccess) {
      status_ = fwd->status();
      valid_ = false;
      return;
    }
  }
  if (!found) {
    valid_ = false;
    return;
  }
  const size_t entry_bytes = prev_entry.first.size() + prev_entry.second.size();
  window_.push_front(std::move(prev_entry));
  window_bytes_ += entry_bytes;
  --window_base_;
  --idx_;
}

LsmIndexIterator& LsmIndexIterator::operator++() {
  if (ascending_) {
    StepForwardInScanDirection();
  } else {
    StepBackwardInScanDirection();
  }
  return *this;
}

LsmIndexIterator& LsmIndexIterator::operator--() {
  if (ascending_) {
    StepBackwardInScanDirection();
  } else {
    StepForwardInScanDirection();
  }
  return *this;
}

bool LsmIndexIterator::SeekBefore(std::string_view key) {
  if (ascending_ || scan_cursor_ == nullptr || status_ != Status::kSuccess) {
    return false;
  }
  window_.clear();
  window_base_ = 0;
  window_bytes_ = 0;
  idx_ = 0;
  std::pair<std::string, std::string> entry;
  if (!scan_cursor_->SeekBefore(key, &entry)) {
    status_ = scan_cursor_->status();
    valid_ = false;
    return false;
  }
  window_bytes_ = entry.first.size() + entry.second.size();
  window_.push_back(std::move(entry));
  valid_ = true;
  idx_ = 0;
  return true;
}

std::ostream& operator<<(std::ostream& o, const LsmIndexIterator& it) {
  if (!it.IsValid()) {
    o << "<invalid LsmIndexIterator>";
  } else {
    o << "LsmIndexIterator(idx=" << it.idx_ << "/" << it.EntryCount() << ")";
  }
  return o;
}

StatusOr<LsmIndex> LsmIndex::Open(Transaction& txn, page_id_t root) {
  if (root == 0) {
    ASSIGN_OR_RETURN(
        PageRef, page,
        txn.GetPageManager()->AllocateNewPage(txn, PageType::kRowPage));
    root = page->PageID();
  }
  return LsmIndex(root);
}

Status LsmIndex::Insert(Transaction& txn, std::string_view key,
                        std::string_view value) const {
  return txn.GetPageManager()->LsmInsert(txn, root_, key, value);
}

Status LsmIndex::Update(Transaction& txn, std::string_view key,
                        std::string_view value) const {
  return txn.GetPageManager()->LsmUpdate(txn, root_, key, value);
}

Status LsmIndex::Delete(Transaction& txn, std::string_view key) const {
  return txn.GetPageManager()->LsmDelete(txn, root_, key);
}

StatusOr<std::string> LsmIndex::Read(Transaction& txn,
                                     std::string_view key) const {
  return txn.GetPageManager()->LsmRead(root_, key, &txn);
}

StatusOr<std::string> LsmIndex::ReadVisible(Transaction& txn,
                                            std::string_view key) const {
  // Use the streaming cursor so even `key == ""` (where an empty `end` bound is
  // unbounded above) inspects at most one entry in O(1) memory instead of
  // materializing the entire LSM tree.
  auto cursor = txn.GetPageManager()->OpenLsmScanCursor(root_, key, key, &txn,
                                                        /*ascending=*/true);
  std::pair<std::string, std::string> entry;
  const bool found = cursor->Next(&entry);
  RETURN_IF_FAIL(cursor->status());
  if (!found || entry.first != key) {
    return Status::kNotExists;
  }
  return std::move(entry.second);
}

LsmIndexIterator LsmIndex::Begin(Transaction& txn, std::string_view begin,
                                 std::string_view end, bool ascending) {
  return {this, &txn, begin, end, ascending};
}

std::string LsmIndex::EncodeNonUniqueKey(std::string_view key,
                                         RowPosition pos) {
  std::string out = EncodeNonUniquePrefix(key);
  std::array<char, RowPosition::Size()> pos_buf{};
  SerializePID(pos_buf.data(), pos.page_id);
  SerializeSlot(pos_buf.data() + sizeof(page_id_t), pos.slot);
  out.append(pos_buf.data(), pos_buf.size());
  return out;
}

bool LsmIndex::DecodeNonUniqueKey(std::string_view composite_key,
                                  std::string* key_out, RowPosition* pos_out) {
  if (composite_key.size() < 2 + RowPosition::Size()) {
    return false;
  }
  const size_t body_len = composite_key.size() - RowPosition::Size();
  std::string decoded;
  decoded.reserve(body_len >= 2 ? body_len - 2 : 0);
  size_t i = 0;
  bool terminated = false;
  while (i < body_len) {
    if (composite_key[i] == '\0') {
      if (i + 1 >= body_len) {
        return false;
      }
      if (composite_key[i + 1] == '\0') {
        if (i + 2 != body_len) {
          return false;
        }
        terminated = true;
        break;
      }
      if (composite_key[i + 1] == '\x01') {
        decoded.push_back('\0');
        i += 2;
        continue;
      }
      return false;
    }
    decoded.push_back(composite_key[i]);
    ++i;
  }
  if (!terminated) {
    return false;
  }
  if (key_out != nullptr) {
    *key_out = std::move(decoded);
  }
  if (pos_out != nullptr) {
    const char* p = composite_key.data() + body_len;
    DeserializePID(p, &pos_out->page_id);
    DeserializeSlot(p + sizeof(page_id_t), &pos_out->slot);
  }
  return true;
}

std::string LsmIndex::NonUniqueRangeBegin(std::string_view key) {
  return EncodeNonUniquePrefix(key);
}

std::string LsmIndex::NonUniqueRangeEnd(std::string_view key) {
  std::string out = EncodeNonUniquePrefix(key);
  out.append(RowPosition::Size(), static_cast<char>(0xFF));
  return out;
}

std::string LsmIndex::EncodeSqlCompositeKey(std::string_view memcomparable_key,
                                            RowPosition pos) {
  std::string out;
  out.reserve(memcomparable_key.size() + 1 + RowPosition::Size());
  out.append(memcomparable_key);
  out.push_back(static_cast<char>(kSqlCompositePosTag));
  std::array<char, RowPosition::Size()> pos_buf{};
  SerializePID(pos_buf.data(), pos.page_id);
  SerializeSlot(pos_buf.data() + sizeof(page_id_t), pos.slot);
  out.append(pos_buf.data(), pos_buf.size());
  return out;
}

bool LsmIndex::DecodeSqlCompositePos(std::string_view trailing_bytes,
                                     RowPosition* pos_out) {
  if (trailing_bytes.size() != 1 + RowPosition::Size() ||
      static_cast<uint8_t>(trailing_bytes[0]) != kSqlCompositePosTag) {
    return false;
  }
  if (pos_out != nullptr) {
    const char* p = trailing_bytes.data() + 1;
    DeserializePID(p, &pos_out->page_id);
    DeserializeSlot(p + sizeof(page_id_t), &pos_out->slot);
  }
  return true;
}

Status LsmIndex::InsertNonUnique(Transaction& txn, std::string_view key,
                                 RowPosition pos,
                                 std::string_view value) const {
  return Insert(txn, EncodeNonUniqueKey(key, pos), value);
}

Status LsmIndex::UpdateNonUnique(Transaction& txn, std::string_view key,
                                 RowPosition pos,
                                 std::string_view value) const {
  return Update(txn, EncodeNonUniqueKey(key, pos), value);
}

Status LsmIndex::DeleteNonUnique(Transaction& txn, std::string_view key,
                                 RowPosition pos) const {
  return Delete(txn, EncodeNonUniqueKey(key, pos));
}

StatusOr<std::string> LsmIndex::ReadNonUnique(Transaction& txn,
                                              std::string_view key,
                                              RowPosition pos) const {
  return ReadVisible(txn, EncodeNonUniqueKey(key, pos));
}

LsmIndexIterator LsmIndex::BeginNonUnique(Transaction& txn,
                                          std::string_view begin,
                                          std::string_view end,
                                          bool ascending) {
  const std::string raw_begin =
      begin.empty() ? std::string{} : NonUniqueRangeBegin(begin);
  const std::string raw_end =
      end.empty() ? std::string{} : NonUniqueRangeEnd(end);
  return Begin(txn, raw_begin, raw_end, ascending);
}

LsmIndexIterator LsmIndex::BeginNonUniqueKey(Transaction& txn,
                                             std::string_view key,
                                             bool ascending) {
  return Begin(txn, NonUniqueRangeBegin(key), NonUniqueRangeEnd(key),
               ascending);
}

StatusOr<std::vector<std::string>> LsmIndex::ScanPartitionBoundaries(
    Transaction& txn, std::string_view begin, std::string_view end,
    size_t leaves_per_partition) const {
  constexpr size_t kKeysPerVirtualLeaf = 128;
  const size_t clamped_leaves =
      std::min(std::max<size_t>(1, leaves_per_partition),
               std::numeric_limits<size_t>::max() / kKeysPerVirtualLeaf);
  const size_t step = clamped_leaves * kKeysPerVirtualLeaf;
  // Stream through the bounded-memory cursor instead of materializing all O(N)
  // keys and values via LsmScanRange.
  auto cursor = txn.GetPageManager()->OpenLsmScanCursor(root_, begin, end, &txn,
                                                        /*ascending=*/true);
  std::vector<std::string> boundaries;
  std::pair<std::string, std::string> entry;
  size_t index = 0;
  while (cursor->Next(&entry)) {
    if (index >= step && (index % step) == 0) {
      if (begin.empty() || entry.first > begin) {
        if (boundaries.empty() || entry.first > boundaries.back()) {
          boundaries.push_back(std::move(entry.first));
        }
      }
    }
    ++index;
  }
  RETURN_IF_FAIL(cursor->status());
  return boundaries;
}

Status LsmIndex::Destroy(Transaction& txn) const {
  return txn.GetPageManager()->LsmDestroy(txn, root_);
}

void LsmIndex::Dump(std::ostream& o, int indent) const {
  o << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
    << "LsmIndex(root=" << root_ << ")";
}

}  // namespace tinylamb
