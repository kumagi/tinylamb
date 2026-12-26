/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "update.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <ostream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/memory_budget.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/row_block_codec.hpp"
#include "type/value.hpp"

namespace tinylamb {

namespace {

std::string UpdateKeyString(const Value& value) {
  if (value.IsNull()) {
    return "\x01NULL";
  }
  const Value canonical = relational_detail::CanonicalDistinctValue(value);
  if (canonical.type == ValueType::kInterval) {
    const IntervalValue& iv = canonical.AsInterval();
    return "\x01I:" + std::to_string(iv.months) + "/" +
           std::to_string(iv.days) + "/" + std::to_string(iv.nanos);
  }
  std::string out = canonical.AsString();
  if (!out.empty() && out[0] == '\x01') {
    out.insert(out.begin(), '\x01');
  }
  return out;
}

Status CheckTimeoutStep(Transaction& txn, uint64_t* steps) {
  if ((++(*steps) & 255U) == 0 && txn.HasStatementTimeout()) {
    return txn.CheckStatementTimeout();
  }
  return Status::kSuccess;
}

class UpdatePreimageCache {
 public:
  UpdatePreimageCache() = default;
  UpdatePreimageCache(const UpdatePreimageCache&) = delete;
  UpdatePreimageCache& operator=(const UpdatePreimageCache&) = delete;
  UpdatePreimageCache(UpdatePreimageCache&&) = delete;
  UpdatePreimageCache& operator=(UpdatePreimageCache&&) = delete;
  ~UpdatePreimageCache() = default;

  StatusOr<const Row*> Get(const Table& target, Transaction& txn,
                           const RowPosition& pos, Row* scratch) {
    if (const auto found = entries_.find(pos); found != entries_.end()) {
      return &found->second;
    }
    ASSIGN_OR_RETURN(Row, image, target.Read(txn, pos, /*resolve_head=*/true));
    if (!charge_.TryAdd(EstimateRowMemoryBytes(image))) {
      *scratch = std::move(image);
      return scratch;
    }
    return &entries_.emplace(pos, std::move(image)).first->second;
  }

  bool Take(const RowPosition& pos, Row* out) {
    const auto found = entries_.find(pos);
    if (found == entries_.end()) {
      return false;
    }
    *out = std::move(found->second);
    charge_.Release(EstimateRowMemoryBytes(*out));
    entries_.erase(found);
    return true;
  }

 private:
  std::unordered_map<RowPosition, Row> entries_;
  ProcessMemoryCharge charge_{MemoryPoolKind::kQuery, 0, false};
};

Status MemLimitErr(const char* scope) {
  return StatusError(
      StatusCode::kMemoryLimitExceeded,
      std::string("query memory limit exceeded in UPDATE ") + scope);
}

bool HasNestedCollation(const Column& col,  // NOLINT(misc-no-recursion)
                        size_t depth = 0) {
  if (depth >= Column::kMaxNestingDepth || !col.HasNestedType()) {
    return false;
  }
  for (const Column& kid : col.NestedColumns()) {
    if (kid.Type() == ValueType::kVarChar && kid.GetCollation() != 0) {
      return true;
    }
    if (HasNestedCollation(kid, depth + 1)) {
      return true;
    }
  }
  return false;
}

void ApplyNestedColumnCollations(  // NOLINT(misc-no-recursion)
    const Column& col, Value* val, size_t depth = 0) {
  if (val == nullptr || val->IsNull() || depth >= Column::kMaxNestingDepth) {
    return;
  }
  if (!col.HasNestedType()) {
    if (col.Type() == ValueType::kVarChar && val->type == ValueType::kVarChar &&
        !val->IsJson() && col.GetCollation() != 0) {
      val->SetCollation(col.GetCollation());
    }
    return;
  }
  const auto& kids = col.NestedColumns();
  if (col.Type() == ValueType::kArray && val->type == ValueType::kArray &&
      kids.size() == 1) {
    std::vector<Value> elems = val->ArrayElements();
    for (Value& elem : elems) {
      ApplyNestedColumnCollations(kids[0], &elem, depth + 1);
    }
    *val = Value::Array(std::move(elems), val->ArrayElementSqlType());
    return;
  }
  if (col.Type() == ValueType::kStruct && val->type == ValueType::kStruct) {
    auto fields = val->StructFields();
    if (fields.size() != kids.size()) {
      return;
    }
    for (size_t i = 0; i < kids.size(); ++i) {
      ApplyNestedColumnCollations(kids[i], &fields[i].second, depth + 1);
    }
    *val = Value::Struct(std::move(fields));
  }
}

Status FkErr(const std::string& target_name, const char* rel,
             const Table* other) {
  return StatusError(StatusCode::kConflicts,
                     "update on table " + target_name +
                         " violates foreign key constraint (" + rel + " " +
                         std::string(other->GetSchema().Name()) + ")");
}

}  // namespace

bool Update::Execute(Row* dst, RowPosition* rp) {
  if (finished_ || GetStatus() != Status::kSuccess) {
    return false;
  }
  const std::string target_name = std::string(target_->GetSchema().Name());
  auto is_self_ref = [&](const Table* t) {
    return t == target_ || IdentifierEquals(t->GetSchema().Name(), target_name);
  };
  int64_t update_count = 0;
  auto run = [&]() -> Status {
    uint64_t pull_steps = 0;
    SpillablePendingUpdateList pending;
    UpdatePreimageCache preimages;
    const auto for_each_old =
        [&](const std::function<Status(const Row&, const RowPosition&,
                                       const Row*)>& fn) -> Status {
      uint64_t steps = 0;
      return pending.ForEach(
          [&](const Row& upd, const RowPosition& pos) -> Status {
            RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &steps));
            Row scratch;
            ASSIGN_OR_RETURN(const Row*, old,
                             preimages.Get(*target_, *txn_, pos, &scratch));
            return fn(upd, pos, old);
          });
    };
    DataChunk batch;
    const Schema& target_schema = target_->GetSchema();
    while (src_->NextBatch(&batch) != 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &pull_steps));
        const RowPosition pos = batch.PositionAt(i);
        if (!pos.IsValid()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "UPDATE source produced an invalid row position");
        }
        Row updated_row = batch.RowAt(i);
        const size_t n =
            std::min(updated_row.values_.size(),
                     static_cast<size_t>(target_schema.ColumnCount()));
        for (size_t c = 0; c < n; ++c) {
          const Column& col = target_schema.GetColumn(c);
          if (updated_row.values_[c].type == ValueType::kStruct &&
              col.Type() == ValueType::kVarChar) {
            updated_row.values_[c] = Value(updated_row.values_[c].AsString());
          } else if (col.HasNestedType()) {
            // ARRAY / STRUCT columns check their parts as INSERT does.
            RETURN_IF_FAIL(col.ValidateAndCoerceValue(&updated_row.values_[c]));
            if (HasNestedCollation(col)) {
              ApplyNestedColumnCollations(col, &updated_row.values_[c]);
            }
          }
        }
        if (!check_constraints_.empty()) {
          RETURN_IF_FAIL(EvaluateCheckConstraints(
              check_constraints_, updated_row, target_schema, target_name));
        }
        RETURN_IF_FAIL(pending.PushBack(std::move(updated_row), pos));
      }
      RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &pull_steps));
    }
    RETURN_IF_FAIL(src_->GetStatus());

    std::unordered_map<std::string, int64_t> live_keys;
    ProcessMemoryCharge pk_charge(MemoryPoolKind::kQuery);
    if (enforce_primary_key_ && !pending.Empty()) {
      const std::vector<slot_t> pk_proj = {0};
      auto it = target_schema.ColumnCount() > 0
                    ? target_->BeginFullScan(*txn_, pk_proj)
                    : target_->BeginFullScan(*txn_);
      uint64_t steps = 0;
      for (; it.IsValid(); ++it) {
        RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &steps));
        if (it->values_.empty()) {
          continue;
        }
        auto [hit, ins] = live_keys.try_emplace(UpdateKeyString((*it)[0]), 0);
        if (ins && !pk_charge.TryAdd(hit->first.size() + 48)) {
          live_keys.erase(hit);
          return MemLimitErr("PK check");
        }
        ++hit->second;
      }
      RETURN_IF_FAIL(it.GetStatus());
      RETURN_IF_FAIL(for_each_old(
          [&](const Row&, const RowPosition&, const Row* cur) -> Status {
            if (cur->values_.empty()) {
              return StatusError(StatusCode::kCorrupt,
                                 "primary-key update read an empty row");
            }
            if (auto it2 = live_keys.find(UpdateKeyString((*cur)[0]));
                it2 != live_keys.end() && --it2->second == 0) {
              live_keys.erase(it2);
            }
            return Status::kSuccess;
          }));
      uint64_t act_steps = 0;
      std::unordered_set<std::string> claimed;
      RETURN_IF_FAIL(pending.ForEach([&](const Row& r,
                                         const RowPosition&) -> Status {
        RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &act_steps));
        if (r.values_.empty()) {
          return Status::kSuccess;
        }
        const std::string nk = UpdateKeyString(r[0]);
        if (claimed.contains(nk) || live_keys.contains(nk)) {
          return StatusError(
              StatusCode::kDuplicates,
              "Modification resulted in duplicate primary key (" + nk + ")");
        }
        if (!pk_charge.TryAdd(nk.size() + 40)) {
          return MemLimitErr("PK check");
        }
        claimed.insert(nk);
        return Status::kSuccess;
      }));
    }

    if (!pending.Empty() && (!fk_checks_.empty() || !ref_checks_.empty())) {
      if (!fk_checks_.empty()) {
        std::vector<std::optional<ForeignKeyCounts>> fk_counts(
            fk_checks_.size());
        const auto ensure_fc = [&](size_t c) -> Status {
          if (fk_counts[c].has_value()) {
            return Status::kSuccess;
          }
          const ForeignKeyCheck& chk = fk_checks_[c];
          const auto poffs =
              EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
          const bool self_ref = is_self_ref(chk.parent);
          ASSIGN_OR_RETURN(
              ForeignKeyCounts, counts,
              self_ref
                  ? BuildForeignKeyCounts(*chk.parent, *txn_, poffs)
                  : BuildForeignKeyLookup(*chk.parent, *txn_, poffs, true));
          fk_counts[c] = std::move(counts);
          if (self_ref) {
            RETURN_IF_FAIL(for_each_old([&](const Row& upd, const RowPosition&,
                                            const Row* old) -> Status {
              if (!FkOffsetsInRange(poffs, old->Count()) ||
                  !FkOffsetsInRange(poffs, upd.Count())) {
                return Status::kSuccess;
              }
              RETURN_IF_FAIL(fk_counts[c]->DecrementKey(
                  ForeignKeyTupleValue(*old, poffs)));
              return fk_counts[c]->IncrementKey(
                  ForeignKeyTupleValue(upd, poffs));
            }));
          }
          return Status::kSuccess;
        };
        RETURN_IF_FAIL(for_each_old(
            [&](const Row& upd, const RowPosition&, const Row* old) -> Status {
              for (size_t c = 0; c < fk_checks_.size(); ++c) {
                const ForeignKeyCheck& chk = fk_checks_[c];
                const auto coffs =
                    EffectiveFkOffsets(chk.child_offset, chk.child_offsets);
                if (!FkOffsetsInRange(coffs, upd.Count()) ||
                    !FkOffsetsInRange(coffs, old->Count())) {
                  continue;
                }
                const Value nk = ForeignKeyTupleValue(upd, coffs);
                if (nk == ForeignKeyTupleValue(*old, coffs) || nk.IsNull()) {
                  continue;
                }
                RETURN_IF_FAIL(ensure_fc(c));
                ASSIGN_OR_RETURN(bool, viol,
                                 IsForeignKeyViolation(*fk_counts[c], nk));
                if (viol) {
                  return FkErr(target_name, "references", chk.parent);
                }
              }
              return Status::kSuccess;
            }));
      }
      for (const ReferencedByCheck& chk : ref_checks_) {
        const auto poffs =
            EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
        const auto coffs =
            EffectiveFkOffsets(chk.child_offset, chk.child_offsets);
        std::unordered_set<std::string> supplied;
        std::unordered_map<std::string, int64_t> vacated;
        ProcessMemoryCharge fk_charge(MemoryPoolKind::kQuery);
        RETURN_IF_FAIL(for_each_old(
            [&](const Row& upd, const RowPosition&, const Row* old) -> Status {
              if (FkOffsetsInRange(poffs, upd.Count())) {
                const Value uk = ForeignKeyTupleValue(upd, poffs);
                if (!uk.IsNull()) {
                  std::string sk = ForeignKeyString(uk);
                  if (!supplied.contains(sk)) {
                    if (!fk_charge.TryAdd(sk.size() + 40)) {
                      return MemLimitErr("FK check");
                    }
                    supplied.insert(std::move(sk));
                  }
                }
              }
              if (!FkOffsetsInRange(poffs, upd.Count()) ||
                  !FkOffsetsInRange(poffs, old->Count())) {
                return Status::kSuccess;
              }
              const Value ok = ForeignKeyTupleValue(*old, poffs);
              if (ForeignKeyTupleValue(upd, poffs) == ok || ok.IsNull()) {
                return Status::kSuccess;
              }
              auto [vit, ins] = vacated.try_emplace(ForeignKeyString(ok), 0);
              if (ins && !fk_charge.TryAdd(vit->first.size() + 48)) {
                vacated.erase(vit);
                return MemLimitErr("FK check");
              }
              ++vit->second;
              return Status::kSuccess;
            }));
        std::erase_if(vacated, [&](const auto& kv) {
          return supplied.contains(kv.first);
        });
        if (!vacated.empty() &&
            !FkOffsetsInRange(poffs, target_schema.ColumnCount())) {
          return StatusError(
              StatusCode::kCorrupt,
              "referenced key offset exceeds target schema width");
        }
        if (!vacated.empty() && !ParentKeyIsUnique(*target_, poffs)) {
          RETURN_IF_FAIL(
              CancelVacatedKeysByTableScan(*target_, *txn_, poffs, &vacated));
        }
        if (vacated.empty()) {
          continue;
        }
        const bool self_ref = is_self_ref(chk.child);
        ASSIGN_OR_RETURN(
            std::optional<std::string>, referenced,
            FindReferencedParentKey(
                *chk.child, *txn_, coffs,
                [&](const std::function<Status(const Value&)>& emit) -> Status {
                  return pending.ForEach(
                      [&](const Row& upd, const RowPosition& pos) -> Status {
                        Row scratch;
                        ASSIGN_OR_RETURN(
                            const Row*, old,
                            preimages.Get(*target_, *txn_, pos, &scratch));
                        if (!FkOffsetsInRange(poffs, upd.Count()) ||
                            !FkOffsetsInRange(poffs, old->Count())) {
                          return Status::kSuccess;
                        }
                        const Value ok = ForeignKeyTupleValue(*old, poffs);
                        if (ok.IsNull() ||
                            !vacated.contains(ForeignKeyString(ok))) {
                          return Status::kSuccess;
                        }
                        return emit(ok);
                      });
                },
                [&](const std::function<Status(const RowPosition&)>& emit)
                    -> Status {
                  if (!self_ref) {
                    return Status::kSuccess;
                  }
                  return pending.ForEach([&](const Row&, const RowPosition& p) {
                    return emit(p);
                  });
                }));
        if (referenced.has_value()) {
          return FkErr(target_name, "referenced by", chk.child);
        }
        if (self_ref) {
          uint64_t post_steps = 0;
          RETURN_IF_FAIL(pending.ForEach(
              [&](const Row& upd, const RowPosition&) -> Status {
                RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &post_steps));
                if (FkOffsetsInRange(coffs, upd.Count())) {
                  const Value ck = ForeignKeyTupleValue(upd, coffs);
                  if (!ck.IsNull() && vacated.contains(ForeignKeyString(ck))) {
                    return FkErr(target_name, "referenced by", chk.child);
                  }
                }
                return Status::kSuccess;
              }));
        }
      }
    }

    if (txn_->HasStatementTimeout()) {
      RETURN_IF_FAIL(txn_->CheckStatementTimeout());
    }
    uint64_t apply_steps = 0;
    RETURN_IF_FAIL(pending.ForEach([&](const Row& row,
                                       const RowPosition& row_pos) -> Status {
      RETURN_IF_FAIL(CheckTimeoutStep(*txn_, &apply_steps));
      Row preimage;
      StatusOr<RowPosition> p =
          preimages.Take(row_pos, &preimage)
              ? target_->Update(*txn_, row_pos, row, std::move(preimage))
              : target_->Update(*txn_, row_pos, row);
      if (p.GetStatus() != Status::kSuccess) {
        const Status failure = p.GetStatus();
        return StatusError(
            failure.GetCode(),
            "update failed on table " + target_name + ": " + ToString(failure));
      }
      ++update_count;
      return Status::kSuccess;
    }));
    if (assert_rows_modified_ >= 0 && update_count != assert_rows_modified_) {
      return StatusError(StatusCode::kInvalidArgument,
                         "ASSERT_ROWS_MODIFIED was specified with " +
                             std::to_string(assert_rows_modified_) +
                             " rows, but " + std::to_string(update_count) +
                             " rows were modified");
    }
    return Status::kSuccess;
  };
  if (const Status st = run(); st != Status::kSuccess) {
    if (update_count > 0) {
      txn_->MarkFailed();
    }
    return FailWith(st);
  }
  *dst = Row({Value("Update Rows"), Value(update_count)});
  if (rp != nullptr) {
    *rp = RowPosition();
  }
  finished_ = true;
  return true;
}

size_t Update::NextBatch(DataChunk* destination, size_t max_rows) {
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

void Update::Dump(std::ostream& o, int indent) const {
  o << "Update: " << target_->GetSchema().Name() << "\n"
    << Indent(static_cast<size_t>(indent) + 2);
  src_->Dump(o, indent + 2);
}

}  // namespace tinylamb
