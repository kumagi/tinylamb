/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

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
  const size_t zeros = static_cast<size_t>(std::ranges::count(key, '\0'));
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

void AppendRowPosition(std::string& out, RowPosition pos) {
  std::array<char, RowPosition::Size()> pos_buf{};
  SerializePID(pos_buf.data(), pos.page_id);
  SerializeSlot(pos_buf.data() + sizeof(page_id_t), pos.slot);
  out.append(pos_buf.data(), pos_buf.size());
}

void DecodeRowPosition(const char* p, RowPosition* pos_out) {
  if (pos_out != nullptr) {
    DeserializePID(p, &pos_out->page_id);
    DeserializeSlot(p + sizeof(page_id_t), &pos_out->slot);
  }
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
  // Clear tree_/txn_ so a reset iterator cannot read through a stale txn.
  tree_ = nullptr;
  txn_ = nullptr;
}

LsmIndexIterator::~LsmIndexIterator() = default;

LsmIndexIterator::LsmIndexIterator(LsmIndexIterator&& other) noexcept {
  *this = std::move(other);
}

LsmIndexIterator& LsmIndexIterator::operator=(
    LsmIndexIterator&& other) noexcept {
  if (this != &other) {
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
  }
  return *this;
}

LsmIndexIterator::LsmIndexIterator(LsmIndex* tree, Transaction* txn,
                                   std::string_view begin, std::string_view end,
                                   bool ascending)
    : tree_(tree), txn_(txn), begin_(begin), end_(end), ascending_(ascending) {
  if (tree_ == nullptr || txn_ == nullptr ||
      txn_->GetPageManager() == nullptr) {
    return;
  }
  scan_cursor_ = txn_->GetPageManager()->OpenLsmScanCursor(
      tree_->Root(), begin_, end_, txn_, ascending_);
  valid_ = PullNext();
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
  window_bytes_ += entry.first.size() + entry.second.size();
  window_.push_back(std::move(entry));
  // Keep at least one predecessor so a single backward step stays O(1).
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
  if (status_ != Status::kSuccess || !valid_) {
    return {};
  }
  const auto* e = EntryAt(idx_);
  return e != nullptr ? std::string_view(e->first) : std::string_view{};
}

std::string LsmIndexIterator::Key() const { return std::string(KeyView()); }

bool LsmIndexIterator::DecodeCompositeKey(std::string* key_out,
                                          RowPosition* pos_out) const {
  return IsValid() && LsmIndex::DecodeNonUniqueKey(KeyView(), key_out, pos_out);
}

bool LsmIndexIterator::TryReadLiveValue(std::string* out,
                                        bool* vanished) const {
  if (vanished != nullptr) {
    *vanished = false;
  }
  if (out != nullptr) {
    out->clear();
  }
  if (status_ != Status::kSuccess || !valid_) {
    return false;
  }
  const auto* e = EntryAt(idx_);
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
      if (vanished != nullptr) {
        *vanished = true;
      }
      return false;
    }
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
  return TryReadLiveValue(&out, nullptr) ? out : std::string{};
}

void LsmIndexIterator::StepForwardInScanDirection() {
  if (!IsValid()) {
    return;
  }
  ++idx_;
  if (idx_ < EntryCount()) {
    if (scan_cursor_ != nullptr && status_ == Status::kSuccess &&
        scan_cursor_->status() != Status::kSuccess) {
      status_ = scan_cursor_->status();
    }
    return;
  }
  if (scan_cursor_ != nullptr && PullNext()) {
    return;
  }
  valid_ = false;
}

void LsmIndexIterator::StepBackwardInScanDirection() {
  if (!IsValid()) {
    return;
  }
  const auto fail_step = [&](const Status& st) {
    if (st != Status::kSuccess) {
      status_ = st;
      valid_ = false;
      return true;
    }
    return false;
  };
  if (scan_cursor_ != nullptr && status_ == Status::kSuccess &&
      fail_step(scan_cursor_->status())) {
    return;
  }
  if (idx_ == 0) {
    valid_ = false;
    return;
  }
  if (idx_ > window_base_) {
    --idx_;
    return;
  }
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
    auto rev = pm->OpenLsmScanCursor(tree_->Root(), begin_, end_, txn_, false);
    found = rev->SeekBefore(cur_key, &prev_entry);
    if (fail_step(rev->status())) {
      return;
    }
  } else {
    auto fwd = pm->OpenLsmScanCursor(tree_->Root(), cur_key, end_, txn_, true);
    while (fwd->Next(&prev_entry)) {
      if (prev_entry.first > cur_key) {
        found = true;
        break;
      }
    }
    if (fail_step(fwd->status())) {
      return;
    }
  }
  if (!found) {
    valid_ = false;
    return;
  }
  window_bytes_ += prev_entry.first.size() + prev_entry.second.size();
  window_.push_front(std::move(prev_entry));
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
  return true;
}

std::ostream& operator<<(std::ostream& o, const LsmIndexIterator& it) {
  if (!it.IsValid()) {
    return o << "<invalid LsmIndexIterator>";
  }
  return o << "LsmIndexIterator(idx=" << it.idx_ << "/" << it.EntryCount()
           << ")";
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
  AppendRowPosition(out, pos);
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
      if (composite_key[i + 1] != '\x01') {
        return false;
      }
      decoded.push_back('\0');
      i += 2;
    } else {
      decoded.push_back(composite_key[i++]);
    }
  }
  if (!terminated) {
    return false;
  }
  if (key_out != nullptr) {
    *key_out = std::move(decoded);
  }
  DecodeRowPosition(composite_key.data() + body_len, pos_out);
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
  AppendRowPosition(out, pos);
  return out;
}

bool LsmIndex::DecodeSqlCompositePos(std::string_view trailing_bytes,
                                     RowPosition* pos_out) {
  if (trailing_bytes.size() != 1 + RowPosition::Size() ||
      static_cast<uint8_t>(trailing_bytes[0]) != kSqlCompositePosTag) {
    return false;
  }
  DecodeRowPosition(trailing_bytes.data() + 1, pos_out);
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
  return Begin(txn, begin.empty() ? std::string{} : NonUniqueRangeBegin(begin),
               end.empty() ? std::string{} : NonUniqueRangeEnd(end), ascending);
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
  auto cursor = txn.GetPageManager()->OpenLsmScanCursor(root_, begin, end, &txn,
                                                        /*ascending=*/true);
  std::vector<std::string> boundaries;
  std::pair<std::string, std::string> entry;
  for (size_t index = 0; cursor->Next(&entry); ++index) {
    if (index >= step && (index % step) == 0 &&
        (begin.empty() || entry.first > begin) &&
        (boundaries.empty() || entry.first > boundaries.back())) {
      boundaries.push_back(std::move(entry.first));
    }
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
