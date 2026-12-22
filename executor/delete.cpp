/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/delete.hpp"

#include <cstddef>
#include <cstdint>
#include <ostream>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/string_util.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

Status CheckTimeoutStep(Transaction& txn, uint64_t* steps) {
  if ((++(*steps) & 255U) == 0 && txn.HasStatementTimeout()) {
    return txn.CheckStatementTimeout();
  }
  return Status::kSuccess;
}

}  // namespace

bool DeleteExecutor::Execute(Row* dst, RowPosition* rp) {
  if (finished_ || GetStatus() != Status::kSuccess) {
    return false;
  }
  const std::string target_name = std::string(target_->GetSchema().Name());
  int64_t count = 0;
  auto run = [&]() -> Status {
    uint64_t pull_steps = 0;
    SpillableRowPositionList pending;
    DataChunk batch;
    while (source_->NextBatch(&batch) != 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &pull_steps));
        RETURN_IF_FAIL(pending.PushBack(batch.PositionAt(i)));
      }
    }
    RETURN_IF_FAIL(source_->GetStatus());

    uint64_t check_steps = 0;
    if (!ref_checks_.empty() && !pending.Empty()) {
      for (const ReferencedByCheck& check : ref_checks_) {
        const auto poffs =
            EffectiveFkOffsets(check.parent_offset, check.parent_offsets);
        const auto coffs =
            EffectiveFkOffsets(check.child_offset, check.child_offsets);
        auto emit_keys =
            [&](const std::function<Status(const Value&)>& emit,
                const std::unordered_map<std::string, int64_t>* vac) -> Status {
          return pending.ForEach([&](const RowPosition& pos) -> Status {
            RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &check_steps));
            ASSIGN_OR_RETURN(Row, old_row,
                             target_->Read(*txn_, pos, /*resolve_head=*/true));
            if (FkOffsetsInRange(poffs, old_row.Count())) {
              const Value pk = ForeignKeyTupleValue(old_row, poffs);
              if (!pk.IsNull() &&
                  (vac == nullptr || vac->contains(ForeignKeyString(pk)))) {
                return emit(pk);
              }
            }
            return Status::kSuccess;
          });
        };
        auto emit_ignore =
            [&](const std::function<Status(const RowPosition&)>& emit)
            -> Status {
          if (check.child != target_ &&
              !IdentifierEquals(check.child->GetSchema().Name(), target_name)) {
            return Status::kSuccess;
          }
          return pending.ForEach([&](const RowPosition& pos) -> Status {
            RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &check_steps));
            return emit(pos);
          });
        };
        auto probe = [&](const std::unordered_map<std::string, int64_t>* vac) {
          return FindReferencedParentKey(
              *check.child, *txn_, coffs,
              [&](const std::function<Status(const Value&)>& emit) {
                return emit_keys(emit, vac);
              },
              emit_ignore);
        };
        auto fk_err = [&]() {
          return StatusError(StatusCode::kConflicts,
                             "delete on table " + target_name +
                                 " violates foreign key constraint "
                                 "(referenced by " +
                                 std::string(check.child->GetSchema().Name()) +
                                 ")");
        };
        ASSIGN_OR_RETURN(std::optional<std::string>, ref, probe(nullptr));
        if (!ref.has_value()) {
          continue;
        }
        const Schema& ts = target_->GetSchema();
        if (!FkOffsetsInRange(poffs, ts.ColumnCount())) {
          return StatusError(StatusCode::kCorrupt,
                             "foreign key parent_offset out of range for "
                             "table " +
                                 target_name);
        }
        if (ParentKeyIsUnique(*target_, poffs)) {
          return fk_err();
        }
        std::unordered_map<std::string, int64_t> vacated;
        ProcessMemoryCharge vac_charge(MemoryPoolKind::kQuery);
        RETURN_IF_FAIL(pending.ForEach([&](const RowPosition& pos) -> Status {
          RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &check_steps));
          ASSIGN_OR_RETURN(Row, old_row,
                           target_->Read(*txn_, pos, /*resolve_head=*/true));
          if (FkOffsetsInRange(poffs, old_row.Count())) {
            const Value ok = ForeignKeyTupleValue(old_row, poffs);
            if (!ok.IsNull()) {
              auto [it, ins] = vacated.try_emplace(ForeignKeyString(ok), 0);
              if (ins && !vac_charge.TryAdd(it->first.size() + 48)) {
                vacated.erase(it);
                return StatusError(StatusCode::kMemoryLimitExceeded,
                                   "query memory limit exceeded in DELETE FK "
                                   "check");
              }
              ++it->second;
            }
          }
          return Status::kSuccess;
        }));
        RETURN_IF_FAIL(
            CancelVacatedKeysByTableScan(*target_, *txn_, poffs, &vacated));
        if (vacated.empty()) {
          continue;
        }
        ASSIGN_OR_RETURN(std::optional<std::string>, still_ref,
                         probe(&vacated));
        if (still_ref.has_value()) {
          return fk_err();
        }
      }
    }
    uint64_t apply_steps = 0;
    RETURN_IF_FAIL(pending.ForEach([&](const RowPosition& pos) -> Status {
      RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &apply_steps));
      const Status fail = target_->Delete(*txn_, pos);
      if (fail != Status::kSuccess) {
        return StatusError(
            fail.GetCode(),
            "delete failed on table " + target_name + ": " + ToString(fail));
      }
      ++count;
      return Status::kSuccess;
    }));
    if (assert_rows_modified_ >= 0 && count != assert_rows_modified_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ASSERT_ROWS_MODIFIED was specified with " +
                             std::to_string(assert_rows_modified_) +
                             " rows, but " + std::to_string(count) +
                             " rows were modified");
    }
    return Status::kSuccess;
  };
  if (const Status st = run(); st != Status::kSuccess) {
    if (count > 0) {
      txn_->MarkFailed();
    }
    return FailWith(st);
  }
  *dst = Row({Value("Delete Rows"), Value(count)});
  if (rp != nullptr) {
    *rp = RowPosition();
  }
  finished_ = true;
  return true;
}

size_t DeleteExecutor::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }
  Row row;
  RowPosition rp;
  if (!Execute(&row, &rp)) {
    return 0;
  }
  destination->Append(std::move(row), rp);
  return 1;
}

void DeleteExecutor::Dump(std::ostream& output, int indent) const {
  output << "Delete: " << target_->GetSchema().Name() << "\n"
         << Indent(static_cast<size_t>(indent) + 2);
  source_->Dump(output, indent + 2);
}

}  // namespace tinylamb
