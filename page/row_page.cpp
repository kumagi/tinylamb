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

#include "page/row_page.hpp"

#include <algorithm>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "page/page_manager.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"

namespace tinylamb {

namespace {
thread_local uint64_t g_hole_acquire_probes{0};

size_t HoleAt(const std::vector<size_t>& holes, slot_t s) {
  return s < holes.size() ? holes[s] : 0;
}
void SetHole(std::vector<size_t>& holes, slot_t s, size_t v) {
  if (s < holes.size()) {
    holes[s] = v;
  }
}
void AdjustRowCount(slot_t& count, bool was_occ, bool now_occ) {
  if (was_occ != now_occ) {
    count = now_occ ? count + 1 : (count > 0 ? count - 1 : 0);
  }
}
size_t ShrinkReserve(size_t prev_size, size_t prev_hole, size_t new_size) {
  const size_t max_undo = prev_size + prev_hole;
  return new_size < max_undo ? max_undo - new_size : 0;
}
Status AcquireExisting(const RowPage& page, page_id_t pid, Transaction& txn,
                       slot_t slot, size_t new_size, std::string* prev) {
  if (page.LivePacked().EmptySlot(slot)) {
    return Status::kNotExists;
  }
  prev->assign(page.GetRow(slot));
  if (new_size > prev->size() && page.FreeSize() < new_size - prev->size()) {
    return Status::kNoSpace;
  }
  const RowPosition pos(pid, slot);
  if (!txn.AddWriteSet(pos, *prev)) {
    return txn.LastWriteSetFailureStatus();
  }
  const StatusOr<std::string_view> head = txn.ReadVersion(pos, *prev, true);
  Status s = !head.HasValue()        ? head.GetStatus()
             : head.Value() != *prev ? Status::kConflicts
                                     : Status::kSuccess;
  if (s != Status::kSuccess) {
    txn.ReleaseWriteIntent(pos);
  }
  return s;
}
Status RegisterAndLog(Transaction& txn, RowPosition pos, const auto& before,
                      const auto& after, auto&& log_fn, auto&& rollback_fn,
                      bool check_cancel) {
  Status err = txn.RegisterVersionWrite(pos, before, after);
  const bool staged = err == Status::kSuccess;
  if (staged) {
    err = log_fn();
  }
  if (err == Status::kSuccess) {
    return Status::kSuccess;
  }
  Status rb = rollback_fn();
  const bool ok = staged ? txn.CancelStagedVersion(pos)
                         : (txn.ReleaseWriteIntent(pos), true);
  txn.MarkFailed();
  if (rb != Status::kSuccess) {
    return rb;
  }
  if (staged && check_cancel && !ok) {
    return StatusError(StatusCode::kCorrupt,
                       "failed to cancel staged MVCC version on WAL error");
  }
  return err;
}
}  // namespace

void RowPage::ResetHoleAcquireProbesForTest() { g_hole_acquire_probes = 0; }
uint64_t RowPage::HoleAcquireProbesForTest() { return g_hole_acquire_probes; }

StatusOr<std::string_view> RowPage::Read(page_id_t page_id, Transaction& txn,
                                         slot_t slot, bool resolve_head) const {
  const RowPosition pos(page_id, slot);
  if (LivePacked().EmptySlot(slot)) {
    return txn.ReadVersion(pos, std::nullopt, resolve_head);
  }
  return txn.ReadVersion(pos, GetRow(slot), resolve_head);
}

StatusOr<slot_t> RowPage::Insert(page_id_t page_id, Transaction& txn,
                                 std::string_view record) {
  const size_t free_bytes = FreeSize();
  if (IsColumnarStub() || free_bytes < record.size()) {
    return Status::kNoSpace;
  }
  const PackedSlots& live = LivePacked();
  if (live.size() > kMaxColumnarRows) {
    return Status::kCorrupt;
  }
  const size_t fit_margin = free_bytes - record.size();
  const auto row_max = static_cast<slot_t>(live.size());
  const bool scan = row_count_ < row_max || !hole_sizes_.empty();
  size_t locked_bytes = 0;
  slot_t hole_slot = row_max;
  for (slot_t i = 0; scan && i < row_max; ++i) {
    const RowPosition hole(page_id, i);
    bool foreign_locked = false;
    if (!live.EmptySlot(i)) {
      foreign_locked =
          HoleAt(hole_sizes_, i) != 0 && txn.WriteIntentUnavailable(hole);
    } else if (hole_slot == row_max && (++g_hole_acquire_probes, true) &&
               txn.TryAddWriteSet(hole)) {
      if (!txn.SnapshotSeesRow(hole)) {
        hole_slot = i;
      } else {
        txn.ReleaseWriteIntent(hole);
      }
      continue;
    } else {
      foreign_locked = hole_slot == row_max || txn.WriteIntentUnavailable(hole);
    }
    if (foreign_locked) {
      locked_bytes += HoleAt(hole_sizes_, i);
      if (locked_bytes > fit_margin) {
        break;
      }
    }
  }
  const size_t avail =
      free_bytes >= locked_bytes ? free_bytes - locked_bytes : 0;
  const RowPosition pos(page_id, hole_slot);
  if (hole_slot != row_max) {
    if (avail < record.size()) {
      txn.ReleaseWriteIntent(pos);
      return Status::kNoSpace;
    }
  } else {
    if (live.size() >= kMaxSlotsPerBlock ||
        avail < record.size() + kSlotEntryBytes) {
      return Status::kNoSpace;
    }
    if (!txn.TryAddWriteSet(pos)) {
      return txn.LastWriteSetFailureStatus();
    }
  }
  const StatusOr<slot_t> ins = InsertRowAt(hole_slot, record);
  if (!ins.HasValue()) {
    txn.ReleaseWriteIntent(pos);
    return ins.GetStatus();
  }
  const slot_t slot = ins.Value();
  RETURN_IF_FAIL(RegisterAndLog(
      txn, pos, std::nullopt, record,
      [&] { return txn.InsertLog(page_id, slot, record).GetStatus(); },
      [&] { return RestoreLiveSlot(slot, {}), Status::kSuccess; }, false));
  return slot;
}

StatusOr<slot_t> RowPage::InsertRow(std::string_view new_row) {
  const PackedSlots& live = LivePacked();
  slot_t slot = row_count_ < live.size() ? 0 : static_cast<slot_t>(live.size());
  while (slot < live.size() && !live.EmptySlot(slot)) {
    ++slot;
  }
  return InsertRowAt(slot, new_row);
}

StatusOr<slot_t> RowPage::InsertRowAt(slot_t slot, std::string_view new_row) {
  if (new_row.size() > kBlockBudgetBytes || slot >= kMaxSlotsPerBlock) {
    return Status::kNoSpace;
  }
  EnsureLiveMutable();
  if (!live_packed_.EmptySlot(slot)) {
    return Status::kConflicts;
  }
  RETURN_IF_FAIL(UpdateRow(slot, new_row));
  SetHole(hole_sizes_, slot, 0);
  return slot;
}

Status RowPage::Update(page_id_t page_id, Transaction& txn, slot_t slot,
                       std::string_view record) {
  std::string prev;
  RETURN_IF_FAIL(
      AcquireExisting(*this, page_id, txn, slot, record.size(), &prev));
  const RowPosition pos(page_id, slot);
  const size_t prev_hole = HoleAt(hole_sizes_, slot);
  if (Status s = UpdateRow(slot, record); s != Status::kSuccess) {
    txn.ReleaseWriteIntent(pos);
    return s;
  }
  return RegisterAndLog(
      txn, pos, prev, record,
      [&] { return txn.UpdateLog(page_id, slot, record, prev).GetStatus(); },
      [&] {
        Status rb = UpdateRow(slot, prev);
        return SetHole(hole_sizes_, slot, prev_hole), rb;
      },
      true);
}

StatusOr<lsn_t> RowPage::RestorePhysicalUpdate(page_id_t page_id,
                                               Transaction& txn, slot_t slot,
                                               std::string_view record) {
  if (LivePacked().EmptySlot(slot)) {
    return Status::kNotExists;
  }
  const size_t old_size = LivePacked().View(slot).size();
  if (record.size() > old_size && FreeSize() < record.size() - old_size) {
    return Status::kNoSpace;
  }
  ASSIGN_OR_RETURN(lsn_t, lsn,
                   txn.AppendPhysicalUpdateCompensation(page_id, slot, record));
  RETURN_IF_FAIL(UpdateRow(slot, record));
  return lsn;
}

Status RowPage::UpdateRow(slot_t slot, std::string_view record) {
  if (slot >= kMaxSlotsPerBlock) {
    return Status::kNoSpace;
  }
  const PackedSlots& cur = LivePacked();
  const size_t slot_oh =
      (slot >= cur.size() ? slot + 1 - cur.size() : 0) * kSlotEntryBytes;
  const size_t prev_size = slot < cur.size() ? cur.View(slot).size() : 0;
  const size_t free_bytes = FreeSize();
  if (slot_oh > free_bytes ||
      (record.size() > prev_size &&
       record.size() - prev_size > free_bytes - slot_oh)) {
    return Status::kNoSpace;
  }
  EnsureLiveMutable();
  live_packed_.ResizeSlots(slot + 1);
  const size_t prev_hole = HoleAt(hole_sizes_, slot);
  AdjustRowCount(row_count_, !live_packed_.EmptySlot(slot), !record.empty());
  live_packed_.Set(slot, record);
  const size_t reserve = ShrinkReserve(prev_size, prev_hole, record.size());
  if (reserve != 0 && slot >= hole_sizes_.size()) {
    hole_sizes_.resize(live_packed_.size(), 0);
  }
  SetHole(hole_sizes_, slot, reserve);
  return Status::kSuccess;
}

Status RowPage::Delete(page_id_t page_id, Transaction& txn, slot_t slot) {
  std::string prev;
  RETURN_IF_FAIL(AcquireExisting(*this, page_id, txn, slot, 0, &prev));
  RETURN_IF_FAIL(RegisterAndLog(
      txn, RowPosition(page_id, slot), prev, std::nullopt,
      [&] { return txn.DeleteLog(page_id, slot, prev).GetStatus(); },
      [] { return Status::kSuccess; }, false));
  DeleteRow(slot);
  return Status::kSuccess;
}

void RowPage::DeleteRow(slot_t slot) {
  EnsureLiveMutable();
  if (const size_t old_len = live_packed_.View(slot).size(); old_len > 0) {
    if (hole_sizes_.size() < live_packed_.size()) {
      hole_sizes_.resize(live_packed_.size(), 0);
    }
    hole_sizes_[slot] += old_len;
    live_packed_.Set(slot, {});
    --row_count_;
  }
}

void RowPage::RestoreLiveSlot(slot_t slot, std::string_view image) {
  EnsureLiveMutable();
  const size_t prev_size = live_packed_.View(slot).size();
  const size_t prev_hole = HoleAt(hole_sizes_, slot);
  AdjustRowCount(row_count_, !live_packed_.EmptySlot(slot), !image.empty());
  live_packed_.Set(slot, image);
  SetHole(hole_sizes_, slot,
          image.empty() || prev_hole == 0
              ? 0
              : ShrinkReserve(prev_size, prev_hole, image.size()));
}

Status RowPage::SetNextPage(page_id_t page_id, Transaction& txn,
                            page_id_t next) {
  if (next_page_id_ == next) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(
      txn.SetRowPageNextLog(page_id, next, next_page_id_).GetStatus());
  next_page_id_ = next;
  ++live_seq_;
  if (PageManager* pm = txn.GetPageManager(); pm != nullptr) {
    pm->NoteRowChainChange();
  }
  return Status::kSuccess;
}

Status RowPage::SetPrevPage(page_id_t page_id, Transaction& txn,
                            page_id_t prev) {
  if (prev_page_id_ == prev) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(
      txn.SetRowPagePrevLog(page_id, prev, prev_page_id_).GetStatus());
  prev_page_id_ = prev;
  ++live_seq_;
  return Status::kSuccess;
}

void RowPage::Dump(std::ostream& o, int indent) const {
  o << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
    << "[RowCount: " << row_count_ << " PrevPage: " << prev_page_id_
    << " NextPage: " << next_page_id_
    << " ColumnarRows: " << columnar_row_count_ << " Evicted: " << evicted_
    << " DiskOffset: " << disk_offset_ << " DiskLength: " << disk_length_
    << "]";
}

}  // namespace tinylamb
