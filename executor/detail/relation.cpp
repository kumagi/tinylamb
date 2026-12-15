/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relation.hpp"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <utility>

#include "common/container_util.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/string_util.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"

namespace tinylamb::relational_detail {
namespace {

using SpillPtr = std::shared_ptr<SpillFile>;

QueryMemoryBudget& Budget() noexcept { return QueryMemoryBudget::Global(); }
void LatchErr(Status& dst, const Status& st) { dst = dst.ok() ? st : dst; }
void DropPending(size_t& c, size_t& p) noexcept {
  c -= std::min(c, std::exchange(p, 0));
}

template <typename Fn>
Status RunRanges(size_t workers, size_t n, Fn&& fn) {
  if (workers <= 1) {
    fn(0, n);
    return Status::kSuccess;
  }
  return RunParallelTasks(
      workers, [&](size_t w) { fn(n * w / workers, n * (w + 1) / workers); });
}

void ClearRelationRows(std::vector<Row>& rows) noexcept {
  if (rows.size() >= 16384 && query_parallelism_budget.outstanding != nullptr &&
      query_parallelism_budget.cpu_slots > 1 &&
      std::uncaught_exceptions() == 0) {
    try {
      const size_t nw = ParallelWorkerCount(rows.size() / 4096);
      if (nw > 1) {
        // Serial clear below finishes any unstarted range on failure.
        const Status st = RunRanges(nw, rows.size(), [&](size_t lo, size_t hi) {
          for (size_t r = lo; r < hi; ++r) {
            std::vector<Value>().swap(rows[r].values_);
          }
        });
        (void)st;
      }
    } catch (...) {  // NOLINT(bugprone-empty-catch)
    }
  }
  rows.clear();
}

void ClearResident(Relation& r) noexcept {
  ClearRelationRows(r.rows);
  r.shared_rows.reset();
  r.virtual_null_rows = 0;
  r.ReleaseCharge();
}

void AttachSpill(Relation& r, SpillPtr f, size_t* count) {
  if (!f || f->Count() == 0) {
    return;
  }
  if (count != nullptr) {
    *count += f->Count();
  }
  if (!r.spill && r.extra_spills.empty()) {
    r.spill = std::move(f);
  } else {
    r.extra_spills.push_back(std::move(f));
  }
}

Row MakeNullRow(const Schema& s) {
  return Row(std::vector<Value>(s.ColumnCount(), Value()));
}

template <typename WriteFn>
StatusOr<SpillPtr> WriteSpill(WriteFn&& write) {
  auto f = std::make_shared<SpillFile>();
  RETURN_IF_FAIL(write(*f));
  RETURN_IF_FAIL(f->FinishWriting());
  return f;
}

void CopyRowsInto(Relation& dst, std::span<const Row> src, bool uniform) {
  dst.rows.reserve(src.size());
  for (const Row& row : src) {
    dst.AddRow(row);
  }
  dst.uniform_cell_types |= uniform && !dst.HasSpill();
}

}  // namespace

std::shared_ptr<QueryMemoryCharge> TryReserveQueryMemory(size_t bytes) {
  if (!Budget().TryReserve(bytes)) {
    return nullptr;
  }
  try {
    return std::make_shared<QueryMemoryCharge>(
        QueryMemoryCharge::kAlreadyReserved{}, bytes);
  } catch (...) {
    Budget().Release(bytes);
    throw;
  }
}

std::optional<size_t> LocalColumnOffset(const Schema& schema,
                                        const ColumnName& name) {
  auto scan = [&](auto pred) -> std::optional<size_t> {
    std::optional<size_t> match;
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (!pred(schema.GetColumn(i).Name())) {
        continue;
      }
      if (match) {
        return std::nullopt;
      }
      match = i;
    }
    return match;
  };
  if (auto hit = scan([&](const ColumnName& c) {
        return IdentifierEquals(c.name, name.name) &&
               (name.schema.empty() || IdentifierEquals(c.schema, name.schema));
      })) {
    return hit;
  }
  if (name.schema.empty()) {
    return scan([&](const ColumnName& c) {
      return IdentifierEquals(c.schema, name.name);
    });
  }
  return std::nullopt;
}

SharedRowBuffer::~SharedRowBuffer() noexcept {
  ClearRelationRows(rows);
  if (const size_t b = std::exchange(reserved_bytes, 0); b != 0) {
    Budget().Release(b);
  }
}

void Relation::MoveScalarStateFrom(Relation& o) noexcept {
  virtual_null_rows = std::exchange(o.virtual_null_rows, 0);
  charged_bytes_ = std::exchange(o.charged_bytes_, 0);
  pending_charge_ = std::exchange(o.pending_charge_, 0);
  local_spills_ = std::exchange(o.local_spills_, 0);
  hash_joins = std::exchange(o.hash_joins, 0);
  hybrid_hash_joins = std::exchange(o.hybrid_hash_joins, 0);
  in_memory_hash_joins = std::exchange(o.in_memory_hash_joins, 0);
  nested_loop_joins = std::exchange(o.nested_loop_joins, 0);
  join_comparisons = std::exchange(o.join_comparisons, 0);
  peak_intermediate_rows = std::exchange(o.peak_intermediate_rows, 0);
  spilled_rows_ = std::exchange(o.spilled_rows_, 0);
  uniform_cell_types = std::exchange(o.uniform_cell_types, false);
  spill_error_ = std::move(o.spill_error_);
  runtime_ = o.runtime_;
}

void Relation::LatchSpillError(const Status& st) { LatchErr(spill_error_, st); }

Status Relation::MaterializeIfBacked() {
  if (virtual_null_rows == 0 && !HasSharedRowsOnly()) {
    return Status::kSuccess;
  }
  const Status ms = EnsureRowsMaterializedChecked();
  virtual_null_rows = 0;
  shared_rows.reset();
  return ms;
}

void Relation::ClearRowBuffer() noexcept {
  ClearRelationRows(rows);
  std::vector<Row>().swap(rows);
}

Relation::Relation(Relation&& o) noexcept
    : schema(std::move(o.schema)),
      rows(std::move(o.rows)),
      shared_rows(std::move(o.shared_rows)),
      spill(std::move(o.spill)),
      extra_spills(std::move(o.extra_spills)),
      spill_tail_(std::move(o.spill_tail_)),
      using_columns(std::move(o.using_columns)) {
  MoveScalarStateFrom(o);
}

Relation& Relation::operator=(Relation&& o) noexcept {
  if (this != &o) {
    ClearResident(*this);
    schema = std::move(o.schema);
    rows = std::move(o.rows);
    shared_rows = std::move(o.shared_rows);
    spill = std::move(o.spill);
    extra_spills = std::move(o.extra_spills);
    spill_tail_ = std::move(o.spill_tail_);
    using_columns = std::move(o.using_columns);
    MoveScalarStateFrom(o);
  }
  return *this;
}

Relation::~Relation() { ClearResident(*this); }

void Relation::FreezeSharedRows() {
  if (HasSpill() || virtual_null_rows > 0 || rows.empty() ||
      shared_rows != nullptr) {
    return;
  }
  if (!FlushPendingCharge()) {
    DropPending(charged_bytes_, pending_charge_);
  }
  auto created =
      std::make_shared<SharedRowBuffer>(std::vector<Row>{}, charged_bytes_);
  created->rows = std::move(rows);
  rows.clear();
  charged_bytes_ = pending_charge_ = 0;
  shared_rows = std::move(created);
}

void Relation::SetSharedRows(std::shared_ptr<SharedRowBuffer> buf,
                             bool uniform_types) {
  ClearResident(*this);
  shared_rows = std::move(buf);
  uniform_cell_types = uniform_types;
  if (shared_rows != nullptr) {
    peak_intermediate_rows =
        std::max(peak_intermediate_rows, shared_rows->rows.size());
  }
}

void Relation::SetVirtualNullRows(size_t count) {
  ClearResident(*this);
  virtual_null_rows = count;
  uniform_cell_types = false;
  peak_intermediate_rows = std::max(peak_intermediate_rows, count);
}

Status Relation::EnsureRowsMaterializedChecked() {
  if (HasSharedRowsOnly()) {
    auto buf = std::move(shared_rows);
    if (buf.use_count() == 1) {
      rows = std::move(buf->rows);
      charged_bytes_ += std::exchange(buf->reserved_bytes, 0);
      peak_intermediate_rows = std::max(peak_intermediate_rows, rows.size());
    } else {
      CopyRowsInto(*this, buf->rows, uniform_cell_types);
    }
    return spill_error_;
  }
  if (shared_rows != nullptr && shared_rows->rows.empty()) {
    shared_rows.reset();
  }
  if (!HasVirtualNullRowsOnly()) {
    return spill_error_;
  }
  const size_t n = std::exchange(virtual_null_rows, 0);
  const Row null_row = MakeNullRow(schema);
  const size_t row_bytes = EstimateRowBytes(null_row) + sizeof(RowPosition);
  const size_t cap = std::min((row_bytes > 512 && !HasAmpleMemoryBudget())
                                  ? kMaxResidentRelationBytes
                                  : MaxResidentRelationBytes(),
                              Budget().Remaining());
  uniform_cell_types = false;
  peak_intermediate_rows = std::max(peak_intermediate_rows, n);
  if (row_bytes > 0 && n > cap / row_bytes) {
    NoteRelationSpill(runtime_);
    auto direct = WriteSpill([&](SpillFile& f) -> Status {
      for (size_t i = 0; i < n; ++i) {
        RETURN_IF_FAIL(f.Append(null_row));
      }
      return Status::kSuccess;
    });
    if (!direct.HasValue()) {
      LatchSpillError(direct.GetStatus());
      return direct.GetStatus();
    }
    ReleaseCharge();
    spill = direct.MoveValue();
    spilled_rows_ += n;
    spill_tail_ = std::make_shared<SpillFile>();
    return Status::kSuccess;
  }
  rows.assign(n, null_row);
  ReleaseCharge();
  charged_bytes_ = pending_charge_ = n * row_bytes;
  if ((pending_charge_ >= ChargeFlushGranularity() && !FlushPendingCharge()) ||
      (!HasSpill() && charged_bytes_ > MaxResidentRelationBytes())) {
    EnsureSpill();
    return spill_error_;
  }
  return Status::kSuccess;
}

Status Relation::EnsureRowsMaterialized() {
  return EnsureRowsMaterializedChecked();
}
size_t Relation::ChargeFlushGranularity() {
  return Budget().Unlimited()
             ? (size_t{4} << 20)
             : std::clamp(Budget().Limit() / 64, size_t{4096}, size_t{262144});
}
bool Relation::HasAmpleMemoryBudget() {
  return Budget().Remaining() >= (size_t{512} << 20);
}
size_t Relation::MaxResidentRelationBytes() noexcept {
  const size_t rem = Budget().Remaining();
  return rem == std::numeric_limits<size_t>::max()
             ? (size_t{2} << 30)
             : (rem <= (size_t{256} << 20)
                    ? kMaxResidentRelationBytes
                    : std::clamp<size_t>(rem / 2, kMaxResidentRelationBytes,
                                         size_t{4} << 30));
}
bool Relation::FlushPendingCharge() {
  if (pending_charge_ != 0 && !Budget().TryReserve(pending_charge_)) {
    return false;
  }
  pending_charge_ = 0;
  return true;
}
void Relation::ReleaseCharge() {
  DropPending(charged_bytes_, pending_charge_);
  if (const size_t b = std::exchange(charged_bytes_, 0); b != 0) {
    Budget().Release(b);
  }
}

void Relation::EnsureSpill() {
  if (!spill_error_.ok() || !MaterializeIfBacked().ok()) {
    return;
  }
  auto flush_rows = [&](SpillPtr* out) {
    auto f = WriteSpill([&](SpillFile& sf) -> Status {
      for (const Row& row : rows) {
        RETURN_IF_FAIL(sf.Append(row));
      }
      return Status::kSuccess;
    });
    if (!f.HasValue()) {
      LatchSpillError(f.GetStatus());
      return false;
    }
    *out = f.MoveValue();
    spilled_rows_ += rows.size();
    ClearRowBuffer();
    ReleaseCharge();
    return true;
  };
  if (HasSpill() && !rows.empty()) {
    SpillPtr gen;
    if (!SealSpillTail().ok() || !flush_rows(&gen)) {
      return;
    }
    extra_spills.push_back(std::move(gen));
  }
  if (spill || !extra_spills.empty()) {
    spill_tail_ = spill_tail_ ? spill_tail_ : std::make_shared<SpillFile>();
    return;
  }
  ++local_spills_;
  NoteRelationSpill(runtime_);
  if (flush_rows(&spill)) {
    spill_tail_ = std::make_shared<SpillFile>();
  }
}

void Relation::AddRow(Row row) {
  const size_t bytes = EstimateRowBytes(row);
  AddRowWithKnownBytes(std::move(row), bytes, ChargeFlushGranularity());
}

void Relation::AddRowSlowWithBytes(Row row, size_t bytes,
                                   size_t flush_granularity) {
  if (!spill_error_.ok()) {
    return;
  }
  if (virtual_null_rows > 0 || shared_rows != nullptr) {
    if (!EnsureRowsMaterialized().ok()) {
      return;
    }
    shared_rows.reset();
  }
  uniform_cell_types = false;
  if (HasSpill() || charged_bytes_ + bytes > MaxResidentRelationBytes() ||
      !Budget().CanReserve(bytes + pending_charge_)) {
    if (!spill_tail_) {
      EnsureSpill();
    }
    if (!spill_tail_) {
      LatchSpillError(
          StatusError(StatusCode::kNoSpace, "relation spill failed"));
      return;
    }
    if (const Status a = spill_tail_->Append(row); !a.ok()) {
      LatchSpillError(a);
      return;
    }
    ++spilled_rows_;
    peak_intermediate_rows =
        std::max(peak_intermediate_rows, rows.size() + spilled_rows_);
    return;
  }
  charged_bytes_ += bytes;
  pending_charge_ += bytes;
  rows.push_back(std::move(row));
  peak_intermediate_rows = std::max(peak_intermediate_rows, rows.size());
  if (pending_charge_ >= flush_granularity && !FlushPendingCharge()) {
    EnsureSpill();
  }
}

Status Relation::MergeShardsInto(std::vector<Relation>& shards, Relation* out) {
  Status first{Status::kSuccess};
  bool any_spilled = out->HasSpill(), any_shared = out->HasSharedRowsOnly(),
       any_virtual = out->HasVirtualNullRowsOnly();
  size_t in_mem = 0;
  for (Relation& s : shards) {
    LatchErr(first, s.FinishSpill());
    LatchErr(first, s.GetStatus());
    out->LatchSpillError(s.spill_error_);
    any_spilled |= s.HasSpill();
    any_shared |= s.HasSharedRowsOnly();
    any_virtual |= s.HasVirtualNullRowsOnly();
    in_mem += s.HasSpill() ? 0 : s.rows.size();
  }
  if (!any_spilled && !any_shared && any_virtual && in_mem == 0 &&
      out->rows.empty()) {
    size_t total = out->virtual_null_rows;
    for (Relation& s : shards) {
      total += s.virtual_null_rows;
      s.ResetContents();
    }
    out->SetVirtualNullRows(total);
    return first;
  }
  LatchErr(first, out->MaterializeIfBacked());
  any_spilled |= out->HasSpill();
  size_t total_charged = out->charged_bytes_,
         flush_total = out->pending_charge_;
  in_mem = 0;
  for (Relation& s : shards) {
    LatchErr(first, s.MaterializeIfBacked());
    any_spilled |= s.HasSpill();
    total_charged += s.charged_bytes_;
    flush_total += s.pending_charge_;
    in_mem += s.HasSpill() ? 0 : s.rows.size();
  }
  const bool over_cap = total_charged > MaxResidentRelationBytes();
  if (!any_spilled && !over_cap && in_mem > 0 &&
      (flush_total == 0 || Budget().TryReserve(flush_total))) {
    bool keep_uniform = out->rows.empty() || out->uniform_cell_types;
    size_t cursor = out->rows.size();
    std::vector<size_t> offsets(shards.size());
    for (size_t w = 0; w < shards.size(); ++w) {
      Relation& s = shards[w];
      keep_uniform &= s.rows.empty() || s.uniform_cell_types;
      out->charged_bytes_ += std::exchange(s.charged_bytes_, 0);
      s.pending_charge_ = 0;
      offsets[w] = std::exchange(cursor, cursor + s.rows.size());
    }
    out->pending_charge_ = 0;
    out->rows.resize(cursor);
    const size_t nw =
        in_mem >= 16384
            ? std::min(ParallelWorkerCount(in_mem / 8192), shards.size())
            : 1;
    LatchErr(first, RunRanges(nw, shards.size(), [&](size_t lo, size_t hi) {
               for (size_t w = lo; w < hi; ++w) {
                 auto& src = shards[w].rows;
                 if (!src.empty()) {
                   std::move(src.begin(), src.end(),
                             out->rows.begin() +
                                 static_cast<std::ptrdiff_t>(offsets[w]));
                   std::vector<Row>().swap(src);
                 }
               }
             }));
    out->uniform_cell_types = keep_uniform;
    out->peak_intermediate_rows =
        std::max(out->peak_intermediate_rows, out->rows.size());
    for (Relation& s : shards) {
      s.ResetContents();
    }
    return first;
  }
  auto spill_if_over = [&](Relation& r) {
    if (over_cap && !r.rows.empty()) {
      r.EnsureSpill();
      LatchErr(first, r.GetStatus());
    }
  };
  spill_if_over(*out);
  if (!over_cap && !any_spilled && !out->HasSpill() && in_mem > 0) {
    ReserveGeometric(out->rows, in_mem);
  }
  for (Relation& s : shards) {
    spill_if_over(s);
    if (s.HasSpill()) {
      LatchErr(first, out->AdoptSpilledShard(std::move(s)));
    } else {
      out->MergeInMemoryShard(std::move(s));
      LatchErr(first, out->GetStatus());
      s.ResetContents();  // NOLINT(bugprone-use-after-move)
    }
  }
  LatchErr(first, out->GetStatus());
  return first;
}

Status Relation::AdoptSpilledShard(Relation&& shard) {
  Status first{Status::kSuccess};
  auto latch = [&](const Status& st) {
    LatchSpillError(st);
    LatchErr(first, st);
  };
  latch(shard.spill_error_);
  latch(shard.FinishSpill());
  latch(MaterializeIfBacked());
  if (!shard.HasSpill()) {
    MergeInMemoryShard(std::move(shard));
    latch(spill_error_);
    return first;
  }
  uniform_cell_types = false;
  if (!rows.empty()) {
    EnsureSpill();
    if (!rows.empty()) {
      return spill_error_;
    }
  }
  if (const Status sealed = SealSpillTail(); !sealed.ok()) {
    return first.ok() ? sealed : first;
  }
  AttachSpill(*this, std::move(shard.spill), &spilled_rows_);
  for (auto& extra : shard.extra_spills) {
    AttachSpill(*this, std::move(extra), &spilled_rows_);
  }
  AttachSpill(*this, std::move(shard.spill_tail_), &spilled_rows_);
  for (Row& row : shard.rows) {
    AddRow(std::move(row));
  }
  peak_intermediate_rows = std::max(peak_intermediate_rows, TotalRows());
  shard.ResetContents();
  latch(spill_error_);
  return first;
}

void Relation::MergeInMemoryShard(Relation&& shard) {
  LatchSpillError(shard.spill_error_);
  if (shard.HasVirtualNullRowsOnly()) {
    const size_t n = shard.virtual_null_rows;
    if (!HasSpill() && rows.empty() && !HasSharedRowsOnly()) {
      SetVirtualNullRows(virtual_null_rows + n);
    } else {
      LatchSpillError(MaterializeIfBacked());
      const Row null_row = MakeNullRow(schema);
      for (size_t i = 0; i < n; ++i) {
        AddRow(null_row);
      }
    }
    shard.ResetContents();
    return;
  }
  if (shard.HasSharedRowsOnly()) {
    if (!HasSpill() && rows.empty() && virtual_null_rows == 0 &&
        !HasSharedRowsOnly()) {
      SetSharedRows(std::move(shard.shared_rows), shard.uniform_cell_types);
    } else {
      LatchSpillError(MaterializeIfBacked());
      uniform_cell_types &= !HasSpill() && shard.uniform_cell_types;
      for (const Row& row : shard.shared_rows->rows) {
        AddRow(row);
      }
    }
    shard.ResetContents();
    return;
  }
  if (shard.rows.empty() && !shard.HasSpill()) {
    shard.ReleaseCharge();
    return;
  }
  LatchSpillError(MaterializeIfBacked());
  if (shard.HasSpill()) {
    LatchSpillError(AdoptSpilledShard(std::move(shard)));
    return;
  }
  uniform_cell_types &= !HasSpill() && shard.uniform_cell_types;
  const size_t flush = shard.pending_charge_ + pending_charge_;
  if (!HasSpill() &&
      charged_bytes_ + shard.charged_bytes_ <= MaxResidentRelationBytes() &&
      (flush == 0 || Budget().TryReserve(flush))) {
    charged_bytes_ += std::exchange(shard.charged_bytes_, 0);
    pending_charge_ = shard.pending_charge_ = 0;
    if (rows.empty() && rows.capacity() <= shard.rows.capacity()) {
      rows = std::move(shard.rows);
    } else {
      rows.insert(rows.end(), std::make_move_iterator(shard.rows.begin()),
                  std::make_move_iterator(shard.rows.end()));
      shard.rows.clear();
    }
    peak_intermediate_rows = std::max(peak_intermediate_rows, rows.size());
    return;
  }
  for (Row& row : shard.rows) {
    AddRow(std::move(row));
  }
  shard.rows.clear();
  shard.ReleaseCharge();
}

Status Relation::SealSpillTail() {
  if (!spill_tail_) {
    return Status::kSuccess;
  }
  if (const Status st = spill_tail_->FinishWriting(); !st.ok()) {
    LatchSpillError(st);
    return st;
  }
  AttachSpill(*this, std::move(spill_tail_), nullptr);
  return Status::kSuccess;
}

Status Relation::FinishSpill() {
  if (spill_tail_) {
    LatchSpillError(spill_tail_->FinishWriting());
  }
  return spill_error_;
}

Status Relation::TakeRowAndSpillBacking(
    std::vector<Row>* out_rows,
    std::vector<std::shared_ptr<SpillFile>>* out_spills) {
  RETURN_IF_FAIL(MaterializeIfBacked());
  if (HasSpill() && !rows.empty()) {
    EnsureSpill();
  }
  RETURN_IF_FAIL(FinishSpill());
  out_rows->swap(rows);
  ClearRowBuffer();
  out_spills->clear();
  auto take = [&](SpillPtr& f) {
    if (f && f->Count() > 0) {
      out_spills->push_back(std::move(f));
    } else {
      f.reset();
    }
  };
  take(spill);
  for (auto& extra : extra_spills) {
    take(extra);
  }
  extra_spills.clear();
  take(spill_tail_);
  spilled_rows_ = 0;
  uniform_cell_types = false;
  ReleaseCharge();
  return Status::kSuccess;
}

void Relation::ResetContents() {
  uniform_cell_types = false;
  ClearResident(*this);
  std::vector<Row>().swap(rows);
  spill.reset();
  extra_spills.clear();
  spill_tail_.reset();
  spilled_rows_ = 0;
}

void NoteRelationSpill(ExecutionRuntime* runtime) {
  if (runtime != nullptr) {
    ++runtime->relation_spills;
  }
}

StatusOr<Relation> MaterializeRelation(const Relation& source) {
  RETURN_IF_FAIL(source.GetStatus());
  Relation out(source.runtime());
  out.schema = source.schema;
  out.using_columns = source.using_columns;
  if (source.HasVirtualNullRowsOnly()) {
    out.SetVirtualNullRows(source.virtual_null_rows);
    return out;
  }
  if (source.HasSharedRowsOnly()) {
    out.SetSharedRows(source.shared_rows, source.uniform_cell_types);
    return out;
  }
  Status st = Status::kSuccess;
  if (!source.HasSpill() && !source.rows.empty()) {
    const size_t n = source.rows.size();
    const size_t nw = ParallelWorkerCount(n / 4096);
    if (nw > 1) {
      std::vector<Relation> shards(nw);
      st = RunParallelTasks(nw, [&](size_t w) {
        const size_t lo = n * w / nw;
        CopyRowsInto(
            shards[w],
            std::span(source.rows).subspan(lo, (n * (w + 1) / nw) - lo),
            source.uniform_cell_types);
      });
      if (st.ok()) {
        if (out.runtime() != nullptr) {
          for (const Relation& s : shards) {
            out.runtime()->relation_spills += s.LocalSpills();
          }
        }
        st = Relation::MergeShardsInto(shards, &out);
        out.uniform_cell_types |= source.uniform_cell_types && !out.HasSpill();
      }
    } else {
      CopyRowsInto(out, source.rows, source.uniform_cell_types);
    }
  } else {
    st = source.ForEachRow([&](const Row& row) { out.AddRow(row); });
  }
  LatchErr(st, source.GetStatus());
  LatchErr(st, out.FinishSpill());
  LatchErr(st, out.GetStatus());
  RETURN_IF_FAIL(st);
  return out;
}

void CopyExecutionStats(Relation* destination, const Relation& source) {
  destination->set_runtime(source.runtime());
  destination->hash_joins = source.hash_joins;
  destination->hybrid_hash_joins = source.hybrid_hash_joins;
  destination->in_memory_hash_joins = source.in_memory_hash_joins;
  destination->nested_loop_joins = source.nested_loop_joins;
  destination->join_comparisons = source.join_comparisons;
  destination->peak_intermediate_rows = source.peak_intermediate_rows;
  destination->using_columns = source.using_columns;
}

bool ColumnTypeTracker::FinalizeColumns(
    std::span<const std::vector<ColumnTypeTracker>> per_worker,
    std::vector<Column>& columns) {
  bool all_uniform = !columns.empty();
  for (size_t i = 0; i < columns.size(); ++i) {
    ColumnTypeTracker merged;
    for (const auto& worker : per_worker) {
      if (i < worker.size()) {
        merged.MergeFrom(worker[i]);
      }
    }
    if (merged.mixed) {
      columns[i] = Column(columns[i].Name(), ValueType::kNull);
      all_uniform = false;
      continue;
    }
    if (merged.seen_non_null) {
      columns[i].SetType(merged.type);
      columns[i].SetInterval(merged.is_interval);
      columns[i].SetUnsigned(merged.is_unsigned);
    }
    const ValueType t = columns[i].Type();
    all_uniform &= !merged.saw_unsafe && t != ValueType::kNull &&
                   t != ValueType::kArray && t != ValueType::kStruct &&
                   t != ValueType::kNumeric;
  }
  return all_uniform;
}

}  // namespace tinylamb::relational_detail
