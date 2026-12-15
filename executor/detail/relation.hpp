/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_RELATION_HPP
#define TINYLAMB_EXECUTOR_DETAIL_RELATION_HPP

#include <algorithm>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <type_traits>
#include <vector>

#include "common/exc_shim.hpp"
#include "common/status_or.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {
class QueryMemoryCharge;
}

namespace tinylamb::relational_detail {

constexpr size_t kSpillPartitions = 32;
struct ExecutionRuntime;

// Shared lifetime for non-spillable auxiliary state; nullptr keeps caller on
// its ordinary spill-capable route.
std::shared_ptr<QueryMemoryCharge> TryReserveQueryMemory(size_t bytes);

[[nodiscard]] std::optional<size_t> LocalColumnOffset(const Schema& schema,
                                                      const ColumnName& name);

struct SharedRowBuffer {
  std::vector<Row> rows;
  size_t reserved_bytes{0};

  SharedRowBuffer(std::vector<Row> rows_in, size_t reserved_bytes_in) noexcept
      : rows(std::move(rows_in)), reserved_bytes(reserved_bytes_in) {}
  SharedRowBuffer(const SharedRowBuffer&) = delete;
  SharedRowBuffer& operator=(const SharedRowBuffer&) = delete;
  SharedRowBuffer(SharedRowBuffer&&) = delete;
  SharedRowBuffer& operator=(SharedRowBuffer&&) = delete;
  ~SharedRowBuffer() noexcept;
};

struct Relation {
  Schema schema;
  std::vector<Row> rows;
  // Immutable shared row buffer (CoW-detached in
  // EnsureRowsMaterializedChecked).
  std::shared_ptr<SharedRowBuffer> shared_rows;
  // Constant-NULL virtual rows (used by count-only equijoins); disjoint from
  // `rows`, `shared_rows`, and spill files.
  size_t virtual_null_rows{0};
  // Spill generations oldest-first; `rows` holds any newer in-memory suffix.
  std::shared_ptr<SpillFile> spill;
  std::vector<std::shared_ptr<SpillFile>> extra_spills;
  std::shared_ptr<SpillFile> spill_tail_;
  std::shared_ptr<const std::vector<std::string>> using_columns;
  size_t charged_bytes_{0};
  size_t hash_joins{0};
  size_t hybrid_hash_joins{0};
  size_t in_memory_hash_joins{0};
  size_t nested_loop_joins{0};
  size_t join_comparisons{0};
  size_t peak_intermediate_rows{0};
  size_t spilled_rows_{0};
  // True only when !HasSpill(), every row matches schema.ColumnCount(), and
  // every non-NULL cell matches its declared ValueType (no array/struct/
  // numeric/CI).
  bool uniform_cell_types{false};

  static constexpr size_t kMaxResidentRelationBytes = size_t{64} << 20;

  explicit Relation(ExecutionRuntime* runtime = nullptr) : runtime_(runtime) {}
  Relation(const Relation&) = delete;
  Relation& operator=(const Relation&) = delete;
  Relation(Relation&& other) noexcept;
  Relation& operator=(Relation&& other) noexcept;
  ~Relation();

  [[nodiscard]] bool HasSpill() const noexcept {
    return spill != nullptr || !extra_spills.empty() || spill_tail_ != nullptr;
  }
  [[nodiscard]] bool HasSharedRows() const noexcept {
    return !HasSpill() && shared_rows != nullptr;
  }
  [[nodiscard]] bool HasSharedRowsOnly() const noexcept {
    return !HasSpill() && rows.empty() && shared_rows != nullptr &&
           !shared_rows->rows.empty();
  }
  [[nodiscard]] bool HasVirtualNullRowsOnly() const noexcept {
    return !HasSpill() && rows.empty() && shared_rows == nullptr &&
           virtual_null_rows > 0;
  }
  [[nodiscard]] std::span<const Row> InMemoryRows() const noexcept {
    return HasSharedRowsOnly() ? std::span<const Row>(shared_rows->rows)
                               : std::span<const Row>(rows);
  }

  void FreezeSharedRows();
  void SetSharedRows(std::shared_ptr<SharedRowBuffer> buf, bool uniform_types);
  void SetVirtualNullRows(size_t count);
  [[nodiscard]] Status EnsureRowsMaterializedChecked();
  [[nodiscard]] Status EnsureRowsMaterialized();

  void ReleaseCharge();
  [[nodiscard]] static bool HasAmpleMemoryBudget();
  [[nodiscard]] static size_t MaxResidentRelationBytes() noexcept;
  [[nodiscard]] static size_t ChargeFlushGranularity();
  void EnsureSpill();

  void AddRow(Row row);
  void AddRowWithKnownBytes(Row row, size_t bytes, size_t flush_granularity) {
    if (spill_error_.ok() && virtual_null_rows == 0 && shared_rows == nullptr &&
        !HasSpill() &&
        (charged_bytes_ + bytes <= kMaxResidentRelationBytes ||
         charged_bytes_ + bytes <= MaxResidentRelationBytes()) &&
        QueryMemoryBudget::Global().CanReserve(bytes + pending_charge_) &&
        pending_charge_ + bytes < flush_granularity) [[likely]] {
      uniform_cell_types = false;
      charged_bytes_ += bytes;
      pending_charge_ += bytes;
      rows.push_back(std::move(row));
      peak_intermediate_rows = std::max(peak_intermediate_rows, rows.size());
      return;
    }
    AddRowSlowWithBytes(std::move(row), bytes, flush_granularity);
  }
  void MergeInMemoryShard(Relation&& shard);
  Status AdoptSpilledShard(Relation&& shard);
  static Status MergeShardsInto(std::vector<Relation>& shards, Relation* out);
  Status FinishSpill();
  Status TakeRowAndSpillBacking(
      std::vector<Row>* out_rows,
      std::vector<std::shared_ptr<SpillFile>>* out_spills);
  void ResetContents();

  void set_runtime(ExecutionRuntime* runtime) noexcept { runtime_ = runtime; }
  [[nodiscard]] ExecutionRuntime* runtime() const noexcept { return runtime_; }
  [[nodiscard]] size_t LocalSpills() const noexcept { return local_spills_; }
  [[nodiscard]] Status GetStatus() const { return spill_error_; }
  [[nodiscard]] size_t ChargedBytes() const noexcept { return charged_bytes_; }

  template <typename Fn>
  bool ForEachMutableRow(Fn&& fn) {
    if (virtual_null_rows > 0 || HasSharedRowsOnly() || HasSpill()) {
      return false;
    }
    for (Row& row : rows) {
      fn(row);
    }
    return true;
  }

  template <typename Fn>
  Status ForEachRow(Fn&& fn) const {
    return ForEachRowBounded(std::numeric_limits<size_t>::max(),
                             std::forward<Fn>(fn));
  }

  template <typename Fn>
  [[nodiscard]] Status ForEachRowBounded(size_t max_rows, Fn&& fn) const {
    Status first{Status::kSuccess};
    size_t seen = 0;
    const auto visit = [&](auto& row) {
      ++seen;
      if constexpr (std::is_same_v<std::invoke_result_t<Fn&, decltype(row)>,
                                   bool>) {
        if (!fn(row)) {
          seen = max_rows;
        }
      } else {
        fn(row);
      }
    };
    const auto visit_span = [&](std::span<const Row> src) {
      for (const Row& row : src) {
        if (seen >= max_rows) {
          break;
        }
        visit(row);
      }
    };
    const auto latch = [&](Status st) {
      if (!st.ok() && first.ok()) {
        first = std::move(st);
      }
    };
    if (HasVirtualNullRowsOnly()) {
      Row null_row(std::vector<Value>(schema.ColumnCount(), Value()));
      while (seen < max_rows && seen < virtual_null_rows) {
        visit(null_row);
      }
      latch(spill_error_);
      return first;
    }
    if (HasSharedRowsOnly()) {
      visit_span(shared_rows->rows);
      latch(spill_error_);
      return first;
    }
    const auto drain = [&](const std::shared_ptr<SpillFile>& file) -> Status {
      if (file == nullptr || seen >= max_rows) {
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(SpillFile::RowReader, reader, file->OpenRowReader());
      Row row;
      bool has_row = false;
      while (seen < max_rows) {
        RETURN_IF_FAIL(reader.Next(&row, &has_row));
        if (!has_row) {
          break;
        }
        visit(row);
      }
      return Status::kSuccess;
    };
    latch(drain(spill));
    for (const auto& extra : extra_spills) {
      latch(drain(extra));
    }
    if (spill_tail_ && seen < max_rows) {
      // Seal lazily on read so an early exit does not block future appends.
      latch(const_cast<Relation*>(this)->FinishSpill());
      latch(drain(spill_tail_));
    }
    visit_span(rows);
    latch(spill_error_);
    return first;
  }

  [[nodiscard]] size_t EstimatedMemoryBytes() const noexcept {
    if (HasSharedRowsOnly()) {
      return std::max(shared_rows->reserved_bytes,
                      shared_rows->rows.size() * 64);
    }
    return std::max(charged_bytes_, rows.size() * 64);
  }

  [[nodiscard]] size_t TotalRows() const {
    size_t total = rows.size() + virtual_null_rows +
                   (shared_rows ? shared_rows->rows.size() : 0) +
                   (spill ? spill->Count() : 0) +
                   (spill_tail_ ? spill_tail_->Count() : 0);
    for (const auto& extra : extra_spills) {
      if (extra) {
        total += extra->Count();
      }
    }
    return total;
  }

 private:
  [[nodiscard]] bool FlushPendingCharge();
  Status SealSpillTail();
  void AddRowSlowWithBytes(Row row, size_t bytes, size_t flush_granularity);
  void MoveScalarStateFrom(Relation& other) noexcept;
  void LatchSpillError(const Status& st);
  Status MaterializeIfBacked();
  void ClearRowBuffer() noexcept;

  ExecutionRuntime* runtime_{nullptr};
  Status spill_error_{Status::kSuccess};
  size_t pending_charge_{0};
  size_t local_spills_{0};
};

struct ColumnTypeTracker {
  bool seen_non_null{false};
  bool mixed{false};
  bool saw_unsafe{false};
  ValueType type{ValueType::kNull};
  bool is_unsigned{false};
  bool is_interval{false};

  void Record(ValueType t, bool u, bool iv) noexcept {
    if (!seen_non_null) {
      seen_non_null = true;
      type = t;
      is_unsigned = u;
      is_interval = iv;
    } else if (type != t || is_unsigned != u || is_interval != iv) {
      mixed = true;
    }
  }
  void Observe(const Value& cell) noexcept {
    if (cell.type == ValueType::kArray || cell.type == ValueType::kStruct ||
        cell.type == ValueType::kNumeric || cell.IsCaseInsensitive()) {
      saw_unsafe = true;
    }
    if (!cell.IsNull()) {
      Record(cell.type, cell.IsUnsigned(), cell.IsInterval());
    }
  }
  void MergeFrom(const ColumnTypeTracker& other) noexcept {
    saw_unsafe |= other.saw_unsafe;
    if (other.mixed) {
      mixed = true;
    } else if (other.seen_non_null) {
      Record(other.type, other.is_unsigned, other.is_interval);
    }
  }

  [[nodiscard]] static bool FinalizeColumns(
      std::span<const std::vector<ColumnTypeTracker>> per_worker,
      std::vector<Column>& columns);
};

using RelationPtr = std::shared_ptr<Relation>;

StatusOr<Relation> MaterializeRelation(const Relation& source);
void CopyExecutionStats(Relation* destination, const Relation& source);
void NoteRelationSpill(ExecutionRuntime* runtime);

}  // namespace tinylamb::relational_detail

#endif  // TINYLAMB_EXECUTOR_DETAIL_RELATION_HPP
