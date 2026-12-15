/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/relation.hpp"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#include "common/container_util.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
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
      if (nw > 1 && !RunRanges(nw, rows.size(), [&](size_t lo, size_t hi) {
                       // NOLINTNEXTLINE(bugprone-inc-dec-in-conditions)
                       for (size_t r = lo; r < hi; ++r) {
                         std::vector<Value>().swap(rows[r].values_);
                       }
                     }).ok()) {
        // Serial clear below finishes any unstarted range.
      }
    } catch (...) {  // NOLINT(bugprone-empty-catch)
    }
  }
  rows.clear();
}

void ClearResident(Relation& r) noexcept {
  ClearRelationRows(r.rows);
  r.shared_rows.reset();
  r.columnar.reset();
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

void CopyRowsInto(Relation& dst, std::span<const Row> src, bool uniform) {
  dst.rows.reserve(src.size());
  for (const Row& row : src) {
    dst.AddRow(row);
  }
  dst.uniform_cell_types |= uniform && !dst.HasSpill();
}

void AppendColumnar(ColumnarTable& dst, const ColumnarTable& src) {
  for (const auto& owner : src.keepalives) {
    dst.AppendKeepalive(owner);
  }
  for (const ColumnarChunk& ch : src.chunks) {
    dst.total_rows += ch.rows;
    dst.chunks.push_back(ch);
  }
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

SharedRowBuffer::~SharedRowBuffer() noexcept {
  ClearRelationRows(rows);
  if (const size_t b = std::exchange(reserved_bytes, 0); b != 0) {
    Budget().Release(b);
  }
}

void Relation::MoveScalarStateFrom(Relation& o) noexcept {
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
  if (!HasColumnarOnly() && !HasSharedRowsOnly()) {
    return Status::kSuccess;
  }
  const Status ms = EnsureRowsMaterializedChecked();
  columnar.reset();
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
      columnar(std::move(o.columnar)),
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
    columnar = std::move(o.columnar);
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
  if (HasSpill() || HasColumnarOnly() || rows.empty() ||
      shared_rows != nullptr) {
    return;
  }
  columnar.reset();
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

void Relation::SetColumnarTable(std::shared_ptr<const ColumnarTable> table,
                                bool uniform_types) {
  ClearResident(*this);
  columnar = std::move(table);
  uniform_cell_types = uniform_types;
  if (columnar == nullptr) {
    return;
  }
  peak_intermediate_rows =
      std::max(peak_intermediate_rows, columnar->total_rows);
  if (columnar->memory_charge == nullptr) {
    charged_bytes_ = pending_charge_ = columnar->EstimatedBytes();
    if (pending_charge_ >= ChargeFlushGranularity() && !FlushPendingCharge()) {
      ReleaseCharge();
    }
  }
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
  if (!HasColumnarOnly()) {
    return spill_error_;
  }
  size_t sampled = 0, sampled_bytes = 0;
  Row scratch;
  for (const ColumnarChunk& ch : columnar->chunks) {
    const size_t step = std::max<size_t>(1, ch.rows / 4);
    for (size_t r = 0; r < ch.rows && sampled < 8; r += step, ++sampled) {
      ch.MaterializeRowInto(r, &scratch);
      sampled_bytes += EstimateRowBytes(scratch) + sizeof(RowPosition);
    }
  }
  const size_t avg = sampled > 0 ? sampled_bytes / sampled : 0;
  const size_t cap = std::min((avg > 512 && !HasAmpleMemoryBudget())
                                  ? kMaxResidentRelationBytes
                                  : MaxResidentRelationBytes(),
                              Budget().Remaining());
  if (avg > 0 && columnar->total_rows > cap / avg) {
    NoteRelationSpill(runtime_);
    auto direct = std::make_shared<SpillFile>();
    size_t written = 0;
    const Status st = [&]() -> Status {
      for (const ColumnarChunk& ch : columnar->chunks) {
        for (size_t r = 0; r < ch.rows; ++r, ++written) {
          ch.MaterializeRowInto(r, &scratch);
          RETURN_IF_FAIL(direct->Append(scratch));
        }
      }
      return direct->FinishWriting();
    }();
    if (st != Status::kSuccess) {
      LatchSpillError(st);
      return st;  // NOLINT(performance-no-automatic-move)
    }
    uniform_cell_types = false;
    peak_intermediate_rows = std::max(peak_intermediate_rows, written);
    columnar.reset();
    ReleaseCharge();
    spill = std::move(direct);
    spilled_rows_ += written;
    spill_tail_ = std::make_shared<SpillFile>();
    return Status::kSuccess;
  }
  bool uniform_ok = false;
  const Status st =
      MaterializeColumnarTableToRows(*columnar, schema, &rows, &uniform_ok);
  if (st != Status::kSuccess) {
    LatchSpillError(st);
    uniform_cell_types = false;
    ClearRelationRows(rows);
    return st;  // NOLINT(performance-no-automatic-move)
  }
  uniform_cell_types = uniform_ok;
  peak_intermediate_rows = std::max(peak_intermediate_rows, rows.size());
  columnar.reset();
  size_t bytes = 0;
  for (const Row& row : rows) {
    bytes += EstimateRowBytes(row) + sizeof(RowPosition);
  }
  ReleaseCharge();
  charged_bytes_ = pending_charge_ = bytes;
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
    auto f = std::make_shared<SpillFile>();
    const Status st = [&]() -> Status {
      for (const Row& row : rows) {
        RETURN_IF_FAIL(f->Append(row));
      }
      return f->FinishWriting();
    }();
    if (!st.ok()) {
      LatchSpillError(st);
      return false;
    }
    *out = std::move(f);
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
  if (spill_error_ != Status::kSuccess) {
    return;
  }
  if (columnar != nullptr || shared_rows != nullptr) {
    if (EnsureRowsMaterialized() != Status::kSuccess) {
      return;
    }
    columnar.reset();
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
    if (const Status a = spill_tail_->Append(row); a != Status::kSuccess) {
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
       any_columnar = out->HasColumnarOnly();
  size_t in_mem = 0;
  for (Relation& s : shards) {
    LatchErr(first, s.FinishSpill());
    LatchErr(first, s.GetStatus());
    out->LatchSpillError(s.spill_error_);
    any_spilled |= s.HasSpill();
    any_shared |= s.HasSharedRowsOnly();
    any_columnar |= s.HasColumnarOnly();
    in_mem += s.HasSpill() ? 0 : s.rows.size();
  }
  if (!any_spilled && !any_shared && any_columnar && in_mem == 0 &&
      out->rows.empty()) {
    auto merged = std::make_shared<ColumnarTable>();
    bool keep_uniform = (out->columnar == nullptr || out->uniform_cell_types);
    if (out->columnar != nullptr) {
      AppendColumnar(*merged, *out->columnar);
    }
    for (Relation& s : shards) {
      if (s.columnar != nullptr) {
        keep_uniform &= s.uniform_cell_types;
        AppendColumnar(*merged, *s.columnar);
      }
      s.ResetContents();
    }
    out->SetColumnarTable(std::move(merged), keep_uniform);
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
  if (const Status sealed = SealSpillTail(); sealed != Status::kSuccess) {
    return first == Status::kSuccess ? sealed : first;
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
  if (shard.HasSharedRowsOnly()) {
    if (!HasSpill() && rows.empty() && !HasColumnarOnly() &&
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
  if (const Status st = spill_tail_->FinishWriting(); st != Status::kSuccess) {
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
  auto take = [&](std::shared_ptr<SpillFile>& f) {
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
  if (source.HasColumnarOnly()) {
    out.SetColumnarTable(source.columnar, source.uniform_cell_types);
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
  Relation* dst = destination;
  const Relation& src = source;
  dst->set_runtime(src.runtime());
  dst->hash_joins = src.hash_joins;
  dst->hybrid_hash_joins = src.hybrid_hash_joins;
  dst->in_memory_hash_joins = src.in_memory_hash_joins;
  dst->nested_loop_joins = src.nested_loop_joins;
  dst->join_comparisons = src.join_comparisons;
  dst->peak_intermediate_rows = src.peak_intermediate_rows;
  dst->using_columns = src.using_columns;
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
