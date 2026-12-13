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

//
// Created by kumagi on 22/05/11.
//

#include "executor/insert.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/query_memory.hpp"
#include "expression/function_call_expression.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

// Primary-key duplicate detection stringifies the key value.  A NULL key
// gets its own sentinel: the reference engine treats two NULL primary keys
// as duplicates of each other (dml_insert.test
// insert_duplicate_new_null_row_error / insert_ignore_two_new_rows_with_null_
// primary_key), so NULLs must NOT behave as pairwise-distinct here.
std::string KeyString(const Value& value) {
  if (value.IsNull()) {
    // Sentinel starts with 0x01. Real strings whose first byte is 0x01 are
    // escaped below, so this exact byte sequence cannot be produced by a
    // non-NULL value (a VARCHAR literally equal to "\x01NULL" must not
    // masquerade as a NULL key).
    return "\x01NULL";
  }
  const Value canonical = relational_detail::CanonicalDistinctValue(value);
  std::string text;
  if (canonical.type == ValueType::kVarChar && canonical.IsInterval()) {
    text = "\x01I:" + canonical.AsString();
    return text;
  }
  text = canonical.AsString();
  if (!text.empty() && text[0] == '\x01') {
    text.insert(text.begin(), '\x01');
  }
  return text;
}

const Index* FindFastUniqueIndex(const Table& target, const Transaction& txn,
                                 const std::vector<size_t>& offsets) {
  if (offsets.empty()) {
    return nullptr;
  }
  const Schema& target_schema = target.GetSchema();
  const bool simple_types = std::ranges::all_of(offsets, [&](size_t offset) {
    if (offset >= target_schema.ColumnCount()) {
      return false;
    }
    const Column& col = target_schema.GetColumn(offset);
    return col.Type() == ValueType::kInt64 || col.Type() == ValueType::kDate ||
           (col.Type() == ValueType::kVarChar && !col.IsInterval() &&
            col.GetCollation() == 0);
  });
  if (!simple_types) {
    return nullptr;
  }
  const Index* versioned_match = nullptr;
  for (size_t idx_i = 0; idx_i < target.IndexCount(); ++idx_i) {
    const Index& idx = target.GetIndex(idx_i);
    if (!idx.IsUnique() || idx.IsSearch() ||
        idx.sc_.key_.size() != offsets.size()) {
      continue;
    }
    bool match = true;
    for (size_t k = 0; k < offsets.size(); ++k) {
      if (idx.sc_.key_[k] != offsets[k]) {
        match = false;
        break;
      }
    }
    if (!match || txn.IndexKeysMayBeStale(idx.Root())) {
      continue;
    }
    if (idx.StoresSingleValue() && !idx.RetainsDeletedEntries()) {
      return &idx;
    }
    if (versioned_match == nullptr) {
      versioned_match = &idx;
    }
  }
  return versioned_match;
}

bool BuildKeyProjection(const Schema& schema,
                        const std::vector<size_t>& offsets,
                        std::vector<slot_t>* projection,
                        std::vector<size_t>* mapped_offsets) {
  projection->clear();
  mapped_offsets->clear();
  if (offsets.empty()) {
    return false;
  }
  const size_t col_count = schema.ColumnCount();
  std::vector<slot_t> unique_slots;
  unique_slots.reserve(offsets.size());
  for (const size_t off : offsets) {
    if (off >= col_count) {
      return false;
    }
    unique_slots.push_back(static_cast<slot_t>(off));
  }
  std::sort(unique_slots.begin(), unique_slots.end());
  unique_slots.erase(std::unique(unique_slots.begin(), unique_slots.end()),
                     unique_slots.end());
  mapped_offsets->reserve(offsets.size());
  for (const size_t off : offsets) {
    const auto it = std::lower_bound(unique_slots.begin(), unique_slots.end(),
                                     static_cast<slot_t>(off));
    mapped_offsets->push_back(
        static_cast<size_t>(std::distance(unique_slots.begin(), it)));
  }
  *projection = std::move(unique_slots);
  return true;
}

std::string EncodeRowKeyByOffsets(const Row& row,
                                  const std::vector<size_t>& offsets) {
  if (offsets.size() == 1) {
    return KeyString(row[offsets[0]]);
  }
  std::string key;
  for (const size_t offset : offsets) {
    const std::string part = KeyString(row[offset]);
    key += std::to_string(part.size());
    key.push_back(':');
    key += part;
  }
  return key;
}

std::vector<size_t> SortedOffsets(std::vector<size_t> offsets) {
  std::sort(offsets.begin(), offsets.end());
  return offsets;
}

const Index* FindAnyUniqueIndex(const Table& target,
                                const std::vector<size_t>& offsets) {
  if (offsets.empty()) {
    return nullptr;
  }
  const std::vector<size_t> sorted_target = SortedOffsets(offsets);
  for (size_t idx_i = 0; idx_i < target.IndexCount(); ++idx_i) {
    const Index& idx = target.GetIndex(idx_i);
    if (!idx.IsUnique() || idx.sc_.key_.size() != offsets.size()) {
      continue;
    }
    std::vector<size_t> idx_offsets;
    idx_offsets.reserve(idx.sc_.key_.size());
    for (const slot_t slot : idx.sc_.key_) {
      idx_offsets.push_back(static_cast<size_t>(slot));
    }
    if (SortedOffsets(std::move(idx_offsets)) == sorted_target) {
      return &idx;
    }
  }
  return nullptr;
}

struct UniqueKeyTracker {
  std::vector<size_t> key_offsets;
  bool is_primary_key{false};
  const Index* index{nullptr};
  const Index* unique_index{nullptr};
  std::unordered_map<std::string, RowPosition> existing_positions;
  bool full_table_scanned{false};

  [[nodiscard]] bool HasKeyColumns(const Row& row) const {
    if (key_offsets.empty() || row.values_.empty()) {
      return false;
    }
    // SQL says NULL != NULL for secondary UNIQUE constraints/indexes;
    // PRIMARY KEY preserves tinylamb's sentinel-based NULL conflict rule.
    return std::ranges::all_of(key_offsets, [&](size_t offset) {
      return offset < row.values_.size() &&
             (is_primary_key || !row[offset].IsNull());
    });
  }

  [[nodiscard]] std::string RowKey(const Row& row) const {
    if (key_offsets.size() == 1) {
      return KeyString(row[key_offsets[0]]);
    }
    std::string key;
    for (const size_t offset : key_offsets) {
      const std::string part = KeyString(row[offset]);
      key += std::to_string(part.size());
      key.push_back(':');
      key += part;
    }
    return key;
  }

  Status Record(std::string key, RowPosition pos, QueryMemoryCharge* charge) {
    if (existing_positions.contains(key)) {
      existing_positions[key] = pos;
      return Status::kSuccess;
    }
    const size_t entry_bytes = key.size() + sizeof(RowPosition) + 48;
    if (!charge->TryAdd(entry_bytes)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "Insert unique-key state exceeds query memory budget");
    }
    existing_positions.emplace(std::move(key), pos);
    return Status::kSuccess;
  }

  void Erase(const std::string& key) { existing_positions.erase(key); }

  Status EnsureFullTableScanned(Table& target, Transaction& txn,
                                QueryMemoryCharge* charge) {
    if (full_table_scanned || key_offsets.empty()) {
      return Status::kSuccess;
    }
    full_table_scanned = true;
    std::vector<slot_t> projection;
    std::vector<size_t> mapped_offsets;
    const bool use_projection = BuildKeyProjection(
        target.GetSchema(), key_offsets, &projection, &mapped_offsets);
    auto it = use_projection ? target.BeginFullScan(txn, projection)
                             : target.BeginFullScan(txn);
    const std::vector<size_t>& active_offsets =
        use_projection ? mapped_offsets : key_offsets;
    uint64_t scan_steps = 0;
    for (; it.IsValid(); ++it) {
      if ((++scan_steps & 255U) == 0 && txn.HasStatementTimeout()) {
        RETURN_IF_FAIL(txn.CheckStatementTimeout());
      }
      const Row& current = *it;
      if (current.values_.empty() ||
          !std::ranges::all_of(active_offsets, [&](size_t offset) {
            return offset < current.values_.size() &&
                   (is_primary_key || !current[offset].IsNull());
          })) {
        continue;
      }
      RETURN_IF_FAIL(Record(EncodeRowKeyByOffsets(current, active_offsets),
                            it.Position(), charge));
    }
    if (it.GetStatus() != Status::kSuccess) {
      return it.GetStatus();
    }
    return Status::kSuccess;
  }

  Status Lookup(Table& target, Transaction& txn, const Row& row,
                const std::string& key, QueryMemoryCharge* charge,
                std::optional<RowPosition>* found) {
    *found = std::nullopt;
    if (const auto it = existing_positions.find(key);
        it != existing_positions.end()) {
      *found = it->second;
      return Status::kSuccess;
    }
    if (full_table_scanned || key_offsets.empty()) {
      return Status::kSuccess;
    }
    const bool has_null_or_unindexed =
        index == nullptr || txn.IndexKeysMayBeStale(index->Root()) ||
        std::ranges::any_of(key_offsets, [&](size_t offset) {
          const Value& v = row[offset];
          const Column& col = target.GetSchema().GetColumn(offset);
          return v.IsNull() || v.IsCaseInsensitive() || v.IsInterval() ||
                 v.type != col.Type() || v.IsUnsigned() != col.IsUnsigned();
        });
    if (has_null_or_unindexed) {
      RETURN_IF_FAIL(EnsureFullTableScanned(target, txn, charge));
      if (const auto it = existing_positions.find(key);
          it != existing_positions.end()) {
        *found = it->second;
      }
      return Status::kSuccess;
    }
    std::vector<Value> probe_vals;
    probe_vals.reserve(key_offsets.size());
    for (const size_t offset : key_offsets) {
      probe_vals.push_back(row[offset]);
    }
    std::optional<RowPosition> found_pos;
    {
      auto idx_it =
          target.BeginIndexScan(txn, *index, probe_vals, probe_vals, true);
      for (; idx_it.IsValid(); ++idx_it) {
        const Row& current = *idx_it;
        if (HasKeyColumns(current) && RowKey(current) == key) {
          found_pos = idx_it.Position();
          break;
        }
      }
      if (idx_it.GetStatus() != Status::kSuccess) {
        return idx_it.GetStatus();
      }
    }
    if (found_pos.has_value()) {
      RETURN_IF_FAIL(Record(key, *found_pos, charge));
      *found = *found_pos;
    }
    return Status::kSuccess;
  }
};

Status CoerceColumnValue(const Column& col, Value* val) {
  const ValueType expected = col.Type();
  if (!val->IsNull() && expected == ValueType::kDate &&
      val->type == ValueType::kVarChar) {
    StatusOr<Value> parsed = Value::TryDate(val->value.varchar_value);
    if (!parsed.HasValue()) {
      std::string msg = "invalid DATE value for column " + col.Name().name;
      if (!parsed.GetStatus().GetMessage().empty()) {
        msg += ": " + parsed.GetStatus().GetMessage();
      }
      return StatusError(StatusCode::kInvalidArgument, std::move(msg));
    }
    *val = parsed.MoveValue();
  }
  RETURN_IF_FAIL(col.ValidateAndCoerceValue(val));
  if (!val->IsNull() && val->type != expected) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "ON CONFLICT DO UPDATE type mismatch for column " + col.Name().name);
  }
  return Status::kSuccess;
}

}  // namespace

bool Insert::Execute(Row* dst, RowPosition* rp) {
  if (finished_ || GetStatus() != Status::kSuccess) {
    return false;
  }
  // Duplicate detection keys: compliance mode mocks the primary key on
  // column 0; otherwise a declared PRIMARY KEY uses its own columns (in
  // declaration order). Conflict handling stays undefined for tables with
  // neither.
  std::vector<size_t> key_offsets;
  if (enforce_primary_key_) {
    key_offsets.push_back(0);
  } else {
    const Schema& schema = target_->GetSchema();
    for (size_t i = 0; i < schema.ColumnCount(); ++i) {
      if (schema.GetColumn(i).GetConstraint().ctype ==
          Constraint::kPrimaryKey) {
        key_offsets.push_back(i);
      }
    }
  }
  if (mode_ != InsertExecutionMode::kDefault && key_offsets.empty()) {
    // Conflict handling is only defined for tables with a primary key. This
    // is a malformed-statement error, not a uniqueness violation: like the
    // other input-shape checks in this function it must map to kInvalidArgument
    // (42601), not kDuplicates (23505 unique_violation).
    return FailWith(StatusError(
        StatusCode::kInvalidArgument,

        "INSERT conflict clause is not allowed because the table does not "
        "have a primary key"));
  }
  int64_t insertion_count = 0;
  Row new_row;
  std::unordered_map<std::string, RowPosition> existing_positions;
  QueryMemoryCharge pk_charge;
  // Keys inserted by this statement: a later row of the same statement
  // colliding with them modifies the same logical row once. Only needed for
  // UPSERT/REPLACE (kDefault fails on duplicate, kIgnore skips it).
  const bool track_batch_keys = mode_ == InsertExecutionMode::kUpsert ||
                                mode_ == InsertExecutionMode::kReplace;
  std::unordered_set<std::string> batch_keys;
  const auto record_batch_key = [&](const std::string& key) -> Status {
    if (!track_batch_keys || batch_keys.contains(key)) {
      return Status::kSuccess;
    }
    const size_t entry_bytes = key.size() + 40;
    if (!pk_charge.TryAdd(entry_bytes)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "Insert batch-key state exceeds query memory budget");
    }
    batch_keys.insert(key);
    return Status::kSuccess;
  };
  // Length-prefixed composite so ("ab", "c") and ("a", "bc") cannot collide;
  // a single-column key stays the bare value (the kDefault diagnostic
  // prints it verbatim).
  const auto row_key = [&key_offsets](const Row& row) -> std::string {
    return EncodeRowKeyByOffsets(row, key_offsets);
  };
  // A PRIMARY KEY can reference any column (a composite key's later columns,
  // or a column not filled in by a narrow/listed INSERT source row). Only a
  // row that actually carries every key column may be passed to row_key();
  // checking values_.empty() alone lets row[offset] read past the end.
  const auto has_key_columns = [&key_offsets](const Row& row) {
    if (key_offsets.empty() || row.values_.empty()) {
      return false;
    }
    return std::ranges::all_of(key_offsets, [&row](size_t offset) {
      return offset < row.values_.size();
    });
  };
  const Index* pk_index = FindFastUniqueIndex(*target_, *txn_, key_offsets);
  bool full_table_scanned = false;
  const auto record_existing_key = [&](std::string key,
                                       RowPosition pos) -> Status {
    auto existing_it = existing_positions.find(key);
    if (existing_it != existing_positions.end()) {
      existing_it->second = pos;
      return Status::kSuccess;
    }
    const size_t entry_bytes = key.size() + sizeof(RowPosition) + 48;
    if (!pk_charge.TryAdd(entry_bytes)) {
      return StatusError(
          StatusCode::kMemoryLimitExceeded,
          "Insert primary-key state exceeds query memory budget");
    }
    existing_positions.emplace(std::move(key), pos);
    return Status::kSuccess;
  };
  const auto ensure_full_table_scanned = [&]() -> Status {
    if (full_table_scanned || key_offsets.empty()) {
      return Status::kSuccess;
    }
    full_table_scanned = true;
    std::vector<slot_t> projection;
    std::vector<size_t> mapped_offsets;
    const bool use_projection = BuildKeyProjection(
        target_->GetSchema(), key_offsets, &projection, &mapped_offsets);
    auto it = use_projection ? target_->BeginFullScan(*txn_, projection)
                             : target_->BeginFullScan(*txn_);
    const std::vector<size_t>& active_offsets =
        use_projection ? mapped_offsets : key_offsets;
    uint64_t scan_steps = 0;
    for (; it.IsValid(); ++it) {
      if ((++scan_steps & 255U) == 0 && txn_->HasStatementTimeout()) {
        RETURN_IF_FAIL(txn_->CheckStatementTimeout());
      }
      const Row& current = *it;
      if (current.values_.empty() ||
          !std::ranges::all_of(active_offsets, [&](size_t offset) {
            return offset < current.values_.size();
          })) {
        continue;
      }
      RETURN_IF_FAIL(record_existing_key(
          EncodeRowKeyByOffsets(current, active_offsets), it.Position()));
    }
    // IsValid() is false both at the end and after a read failure; judging
    // uniqueness against a prefix of the table would admit duplicates.
    if (it.GetStatus() != Status::kSuccess) {
      return it.GetStatus();
    }
    return Status::kSuccess;
  };
  const auto lookup_existing = [&](const Row& row, const std::string& key,
                                   bool* exists) -> Status {
    *exists = false;
    if (existing_positions.contains(key)) {
      *exists = true;
      return Status::kSuccess;
    }
    if (full_table_scanned || key_offsets.empty()) {
      return Status::kSuccess;
    }
    const bool has_null_or_unindexed =
        pk_index == nullptr || txn_->IndexKeysMayBeStale(pk_index->Root()) ||
        std::ranges::any_of(key_offsets, [&](size_t offset) {
          const Value& v = row[offset];
          const Column& col = target_->GetSchema().GetColumn(offset);
          return v.IsNull() || v.IsCaseInsensitive() || v.IsInterval() ||
                 v.type != col.Type() || v.IsUnsigned() != col.IsUnsigned();
        });
    if (has_null_or_unindexed) {
      RETURN_IF_FAIL(ensure_full_table_scanned());
      *exists = existing_positions.contains(key);
      return Status::kSuccess;
    }
    std::vector<Value> probe_vals;
    probe_vals.reserve(key_offsets.size());
    for (size_t offset : key_offsets) {
      probe_vals.push_back(row[offset]);
    }
    std::optional<RowPosition> found_pos;
    {
      auto idx_it = target_->BeginIndexScan(*txn_, *pk_index, probe_vals,
                                            probe_vals, true);
      for (; idx_it.IsValid(); ++idx_it) {
        const Row& current = *idx_it;
        if (has_key_columns(current) && row_key(current) == key) {
          found_pos = idx_it.Position();
          break;
        }
      }
      if (idx_it.GetStatus() != Status::kSuccess) {
        return idx_it.GetStatus();
      }
    }
    if (found_pos.has_value()) {
      RETURN_IF_FAIL(record_existing_key(key, *found_pos));
      *exists = true;
    }
    return Status::kSuccess;
  };
  if (!key_offsets.empty() &&
      (pk_index == nullptr ||
       (!ref_checks_.empty() && (mode_ == InsertExecutionMode::kUpsert ||
                                 mode_ == InsertExecutionMode::kReplace)))) {
    if (const Status scan_st = ensure_full_table_scanned();
        scan_st != Status::kSuccess) {
      return FailWith(scan_st);
    }
  }
  // Table handles resolved through the txn cache may be distinct objects
  // for the same table (case-variant lookups), so self-references compare
  // by canonical schema name, not pointer.
  const std::string target_name = std::string(target_->GetSchema().Name());
  const auto is_self_reference = [&](const Table* other) {
    if (other == target_) {
      return true;
    }
    const std::string_view other_name = other->GetSchema().Name();
    if (other_name.size() != target_name.size()) {
      return false;
    }
    for (size_t i = 0; i < other_name.size(); ++i) {
      if (std::tolower(static_cast<unsigned char>(other_name[i])) !=
          std::tolower(static_cast<unsigned char>(target_name[i]))) {
        return false;
      }
    }
    return true;
  };
  // FOREIGN KEY child-side state: non-self-referencing parents use the O(log N)
  // index point-lookup fast path when a clean single-column index exists on
  // parent_offset; self-referencing edges materialize counts from the snapshot
  // so rows inserted by this statement extend the multiset precisely.
  std::vector<ForeignKeyCounts> fk_counts;
  if (!fk_checks_.empty()) {
    fk_counts.reserve(fk_checks_.size());
    for (const ForeignKeyCheck& check : fk_checks_) {
      const bool self_ref = is_self_reference(check.parent);
      StatusOr<ForeignKeyCounts> counts =
          self_ref
              ? BuildForeignKeyCounts(*check.parent, *txn_, check.parent_offset)
              : BuildForeignKeyLookup(*check.parent, *txn_, check.parent_offset,
                                      /*allow_index_lookup=*/true);
      if (!counts.HasValue()) {
        return FailWith(counts.GetStatus());
      }
      fk_counts.push_back(counts.MoveValue());
    }
  }
  const auto check_child_row = [&](const Row& row) -> Status {
    for (size_t c = 0; c < fk_checks_.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks_[c];
      if (check.child_offset >= row.values_.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "foreign key child column outside input row");
      }
      const Value& child_key = row[check.child_offset];
      // A self-referencing row that supplies its own parent key satisfies the
      // FK at statement end, matching UPDATE's and MERGE INSERT's self-key
      // handling.
      if (is_self_reference(check.parent) && !child_key.IsNull() &&
          check.parent_offset < row.values_.size() &&
          !row[check.parent_offset].IsNull() &&
          ForeignKeyString(row[check.parent_offset]) ==
              ForeignKeyString(child_key)) {
        continue;
      }
      StatusOr<bool> viol = IsForeignKeyViolation(fk_counts[c], child_key);
      if (!viol.HasValue()) {
        return viol.GetStatus();
      }
      if (viol.Value()) {
        return StatusError(StatusCode::kConflicts,
                           "insert on table " + target_name +
                               " violates foreign key constraint (references " +
                               std::string(check.parent->GetSchema().Name()) +
                               ")");
      }
    }
    return Status::kSuccess;
  };
  const auto note_inserted_row = [&](const Row& row) -> Status {
    for (size_t c = 0; c < fk_checks_.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks_[c];
      if (!is_self_reference(check.parent) ||
          check.parent_offset >= row.values_.size()) {
        continue;
      }
      const Value& key = row[check.parent_offset];
      if (!key.IsNull()) {
        RETURN_IF_FAIL(fk_counts[c].IncrementKey(key));
      }
    }
    return Status::kSuccess;
  };
  const bool has_self_ref_fk = std::ranges::any_of(
      fk_checks_,
      [&](const ForeignKeyCheck& c) { return is_self_reference(c.parent); });
  const auto update_self_counts = [&](const Row& old_row,
                                      const Row& updated_row) -> Status {
    for (size_t c = 0; c < fk_checks_.size(); ++c) {
      const ForeignKeyCheck& check = fk_checks_[c];
      if (!is_self_reference(check.parent)) {
        continue;
      }
      if (check.parent_offset < old_row.values_.size() &&
          !old_row[check.parent_offset].IsNull()) {
        RETURN_IF_FAIL(fk_counts[c].DecrementKey(old_row[check.parent_offset]));
      }
      if (check.parent_offset < updated_row.values_.size() &&
          !updated_row[check.parent_offset].IsNull()) {
        RETURN_IF_FAIL(
            fk_counts[c].IncrementKey(updated_row[check.parent_offset]));
      }
    }
    return Status::kSuccess;
  };
  // Reverse-FK checks (parent -> child NO ACTION) for UPSERT/REPLACE/ON
  // CONFLICT DO UPDATE must use statement-end semantics matching
  // UPDATE::Execute: a parent key vacated by one row and re-supplied by a later
  // row in the same statement (e.g. a swap or replace+insert) is still present
  // at statement end and must not be falsely rejected. Materialize the source
  // only when reverse-FK checks can actually trigger on a referenced table.
  struct ReverseFkUpdate {
    RowPosition pos;
    const Row* old_row{nullptr};
    const Row* final_row{nullptr};
  };
  const auto verify_reverse_fk_checks =
      [&](const std::vector<ReverseFkUpdate>& updates,
          const std::vector<const Row*>& post_rows) -> Status {
    if (updates.empty()) {
      return Status::kSuccess;
    }
    for (const ReferencedByCheck& check : ref_checks_) {
      std::unordered_set<std::string> supplied_keys;
      for (const Row* post_row : post_rows) {
        if (check.parent_offset < post_row->values_.size() &&
            !(*post_row)[check.parent_offset].IsNull()) {
          supplied_keys.insert(
              ForeignKeyString((*post_row)[check.parent_offset]));
        }
      }
      std::unordered_map<std::string, std::pair<Value, size_t>> vacated_keys;
      for (const ReverseFkUpdate& upd : updates) {
        if (check.parent_offset >= upd.old_row->values_.size() ||
            check.parent_offset >= upd.final_row->values_.size()) {
          continue;
        }
        const Value& old_key = (*upd.old_row)[check.parent_offset];
        const Value& new_key = (*upd.final_row)[check.parent_offset];
        if (old_key.IsNull() || old_key == new_key) {
          continue;
        }
        const std::string old_key_str = ForeignKeyString(old_key);
        if (supplied_keys.contains(old_key_str)) {
          continue;
        }
        auto [it, _] = vacated_keys.emplace(old_key_str,
                                            std::make_pair(old_key, size_t{0}));
        ++it->second.second;
      }
      if (vacated_keys.empty()) {
        continue;
      }
      if (check.parent_offset >= target_->GetSchema().ColumnCount()) {
        return StatusError(StatusCode::kCorrupt,
                           "referenced key offset exceeds target schema width");
      }
      // A non-unique referenced column may still have untouched rows with
      // the same key; a snapshot occurrence beyond the number being changed
      // proves the key still exists at statement end.
      if (!target_->GetSchema()
               .GetColumn(check.parent_offset)
               .GetConstraint()
               .IsUnique()) {
        const std::vector<slot_t> projection{
            static_cast<slot_t>(check.parent_offset)};
        auto current = target_->BeginFullScan(*txn_, projection);
        size_t steps = 0;
        for (; current.IsValid(); ++current) {
          if ((++steps & 255U) == 0 && txn_->HasStatementTimeout()) {
            RETURN_IF_FAIL(txn_->CheckStatementTimeout());
          }
          const Row& parent = *current;
          if (parent.values_.empty() || parent[0].IsNull()) {
            continue;
          }
          auto found = vacated_keys.find(ForeignKeyString(parent[0]));
          if (found == vacated_keys.end()) {
            continue;
          }
          if (found->second.second > 0) {
            --found->second.second;
            continue;
          }
          vacated_keys.erase(found);
          if (vacated_keys.empty()) {
            break;
          }
        }
        RETURN_IF_FAIL(current.GetStatus());
      }
      if (vacated_keys.empty()) {
        continue;
      }
      const bool self_ref = is_self_reference(check.child);
      ASSIGN_OR_RETURN(
          std::optional<std::string>, referenced,
          FindReferencedParentKey(
              *check.child, *txn_, check.child_offset,
              [&](const std::function<Status(const Value&)>& emit) -> Status {
                for (const auto& [_, val_and_count] : vacated_keys) {
                  RETURN_IF_FAIL(emit(val_and_count.first));
                }
                return Status::kSuccess;
              },
              [&](const std::function<Status(const RowPosition&)>& emit)
                  -> Status {
                if (!self_ref) {
                  return Status::kSuccess;
                }
                for (const ReverseFkUpdate& upd : updates) {
                  RETURN_IF_FAIL(emit(upd.pos));
                }
                return Status::kSuccess;
              }));
      if (referenced.has_value()) {
        return StatusError(
            StatusCode::kConflicts,
            "insert on table " + target_name +
                " violates foreign key constraint (referenced by " +
                std::string(check.child->GetSchema().Name()) + ")");
      }
      if (self_ref) {
        for (const Row* post_row : post_rows) {
          if (check.child_offset < post_row->values_.size()) {
            const Value& child_key = (*post_row)[check.child_offset];
            if (!child_key.IsNull() &&
                vacated_keys.contains(ForeignKeyString(child_key))) {
              return StatusError(
                  StatusCode::kConflicts,
                  "insert on table " + target_name +
                      " violates foreign key constraint (referenced by " +
                      std::string(check.child->GetSchema().Name()) + ")");
            }
          }
        }
      }
    }
    return Status::kSuccess;
  };
  std::vector<Row> materialized_rows;
  QueryMemoryCharge materialized_charge;
  bool use_materialized_rows = false;
  const auto materialize_source_rows = [&]() -> Status {
    if (use_materialized_rows) {
      return Status::kSuccess;
    }
    uint64_t mat_steps = 0;
    DataChunk mat_batch;
    while (src_->NextBatch(&mat_batch) != 0) {
      for (size_t i = 0; i < mat_batch.Size(); ++i) {
        if ((++mat_steps & 255U) == 0 && txn_->HasStatementTimeout()) {
          RETURN_IF_FAIL(txn_->CheckStatementTimeout());
        }
        Row row = mat_batch.RowAt(i);
        const size_t row_bytes = EstimateRowMemoryBytes(row) + sizeof(Row);
        if (!materialized_charge.TryAdd(row_bytes)) {
          return StatusError(
              StatusCode::kMemoryLimitExceeded,
              "Insert source materialization exceeds query memory budget");
        }
        materialized_rows.push_back(std::move(row));
      }
    }
    RETURN_IF_FAIL(src_->GetStatus());
    use_materialized_rows = true;
    return Status::kSuccess;
  };
  if (!ref_checks_.empty() && (mode_ == InsertExecutionMode::kUpsert ||
                               mode_ == InsertExecutionMode::kReplace)) {
    if (const Status mat_st = materialize_source_rows();
        mat_st != Status::kSuccess) {
      return FailWith(mat_st);
    }
    QueryMemoryCharge sim_charge;
    std::unordered_map<std::string, Row> simulated_rows;
    std::unordered_map<std::string, std::pair<RowPosition, Row>>
        updated_existing;
    std::vector<Row> new_without_key;
    for (const Row& src_row : materialized_rows) {
      const bool has_key = has_key_columns(src_row);
      const std::string key = has_key ? row_key(src_row) : std::string();
      const auto apply_upsert = [&](const Row& base_row) -> StatusOr<Row> {
        if (mode_ == InsertExecutionMode::kReplace || upsert_offsets_.empty()) {
          return src_row;
        }
        Row updated = base_row;
        for (const size_t offset : upsert_offsets_) {
          if (offset >= updated.values_.size() ||
              offset >= src_row.values_.size()) {
            return StatusError(StatusCode::kInvalidArgument,
                               "upsert column outside input row");
          }
          updated[offset] = src_row[offset];
        }
        return updated;
      };
      if (has_key && existing_positions.contains(key)) {
        const Row* base_row = nullptr;
        auto sim_it = simulated_rows.find(key);
        if (sim_it != simulated_rows.end()) {
          base_row = &sim_it->second;
        } else {
          const RowPosition& pos = existing_positions[key];
          StatusOr<Row> existing = target_->Read(*txn_, pos);
          if (!existing.HasValue()) {
            return FailWith(existing.GetStatus());
          }
          Row existing_row = existing.MoveValue();
          const size_t upd_bytes = EstimateRowMemoryBytes(existing_row) +
                                   key.size() + sizeof(RowPosition) + 64;
          if (!sim_charge.TryAdd(upd_bytes)) {
            return FailWith(StatusError(
                StatusCode::kMemoryLimitExceeded,
                "Insert upsert simulation exceeds query memory budget"));
          }
          auto [it, _] = updated_existing.emplace(
              key, std::make_pair(pos, std::move(existing_row)));
          base_row = &it->second.second;
        }
        StatusOr<Row> post = apply_upsert(*base_row);
        if (!post.HasValue()) {
          return FailWith(post.GetStatus());
        }
        Row post_row = post.MoveValue();
        if (sim_it == simulated_rows.end()) {
          const size_t post_bytes =
              EstimateRowMemoryBytes(post_row) + key.size() + 64;
          if (!sim_charge.TryAdd(post_bytes)) {
            return FailWith(StatusError(
                StatusCode::kMemoryLimitExceeded,
                "Insert upsert simulation exceeds query memory budget"));
          }
        }
        simulated_rows.insert_or_assign(key, std::move(post_row));
      } else if (has_key) {
        auto sim_it = simulated_rows.find(key);
        if (sim_it != simulated_rows.end()) {
          StatusOr<Row> post = apply_upsert(sim_it->second);
          if (!post.HasValue()) {
            return FailWith(post.GetStatus());
          }
          sim_it->second = post.MoveValue();
        } else {
          const size_t post_bytes =
              EstimateRowMemoryBytes(src_row) + key.size() + 64;
          if (!sim_charge.TryAdd(post_bytes)) {
            return FailWith(StatusError(
                StatusCode::kMemoryLimitExceeded,
                "Insert upsert simulation exceeds query memory budget"));
          }
          simulated_rows.emplace(key, src_row);
        }
      } else {
        const size_t row_bytes = EstimateRowMemoryBytes(src_row) + sizeof(Row);
        if (!sim_charge.TryAdd(row_bytes)) {
          return FailWith(StatusError(
              StatusCode::kMemoryLimitExceeded,
              "Insert upsert simulation exceeds query memory budget"));
        }
        new_without_key.push_back(src_row);
      }
    }
    if (!updated_existing.empty()) {
      std::vector<ReverseFkUpdate> updates;
      updates.reserve(updated_existing.size());
      for (const auto& [key, pos_and_old] : updated_existing) {
        updates.push_back(ReverseFkUpdate{
            .pos = pos_and_old.first,
            .old_row = &pos_and_old.second,
            .final_row = &simulated_rows.at(key),
        });
      }
      std::vector<const Row*> post_rows;
      post_rows.reserve(simulated_rows.size() + new_without_key.size());
      for (const auto& [_, post_row] : simulated_rows) {
        post_rows.push_back(&post_row);
      }
      for (const Row& post_row : new_without_key) {
        post_rows.push_back(&post_row);
      }
      if (const Status ref_st = verify_reverse_fk_checks(updates, post_rows);
          ref_st != Status::kSuccess) {
        return FailWith(ref_st);
      }
    }
  }
  const bool has_on_conflict =
      on_conflict_.action != OnConflictExecAction::kNone;
  const Schema target_qualified_schema =
      (on_conflict_.action == OnConflictExecAction::kDoUpdate ||
       !returning_projections_.empty())
          ? relational_detail::QualifySchema(target_->GetSchema(),
                                             target_->GetSchema().Name())
          : Schema();
  const Schema excluded_qualified_schema =
      (on_conflict_.action == OnConflictExecAction::kDoUpdate)
          ? relational_detail::QualifySchema(target_->GetSchema(), "excluded")
          : Schema();
  std::vector<UniqueKeyTracker> conflict_trackers;
  std::vector<const Index*> non_target_unique_indexes;
  bool pk_covered_by_conflict_trackers = false;
  if (has_on_conflict) {
    const std::vector<size_t> sorted_pk = SortedOffsets(key_offsets);
    if (!on_conflict_.target_offsets.empty()) {
      UniqueKeyTracker tracker;
      tracker.key_offsets = on_conflict_.target_offsets;
      tracker.is_primary_key = on_conflict_.target_is_primary_key;
      tracker.index = FindFastUniqueIndex(*target_, *txn_, tracker.key_offsets);
      tracker.unique_index = FindAnyUniqueIndex(*target_, tracker.key_offsets);
      if (!sorted_pk.empty() &&
          SortedOffsets(tracker.key_offsets) == sorted_pk) {
        pk_covered_by_conflict_trackers = true;
      }
      if (tracker.index == nullptr) {
        if (const Status st =
                tracker.EnsureFullTableScanned(*target_, *txn_, &pk_charge);
            st != Status::kSuccess) {
          return FailWith(st);
        }
      }
      conflict_trackers.push_back(std::move(tracker));
    } else {
      // ON CONFLICT DO NOTHING without target columns: monitor every PK and
      // UNIQUE constraint/index on the target table.
      std::vector<std::vector<size_t>> seen_sorted_sets;
      const auto add_tracker = [&](std::vector<size_t> offsets,
                                   bool is_pk) -> Status {
        if (offsets.empty()) {
          return Status::kSuccess;
        }
        const std::vector<size_t> sorted = SortedOffsets(offsets);
        if (std::ranges::find(seen_sorted_sets, sorted) !=
            seen_sorted_sets.end()) {
          return Status::kSuccess;
        }
        seen_sorted_sets.push_back(sorted);
        UniqueKeyTracker tracker;
        tracker.key_offsets = std::move(offsets);
        tracker.is_primary_key = is_pk;
        tracker.index =
            FindFastUniqueIndex(*target_, *txn_, tracker.key_offsets);
        tracker.unique_index =
            FindAnyUniqueIndex(*target_, tracker.key_offsets);
        if (tracker.index == nullptr) {
          RETURN_IF_FAIL(
              tracker.EnsureFullTableScanned(*target_, *txn_, &pk_charge));
        }
        conflict_trackers.push_back(std::move(tracker));
        return Status::kSuccess;
      };
      if (!key_offsets.empty()) {
        if (const Status st = add_tracker(key_offsets, /*is_pk=*/true);
            st != Status::kSuccess) {
          return FailWith(st);
        }
        pk_covered_by_conflict_trackers = true;
      }
      const Schema& target_schema = target_->GetSchema();
      for (size_t i = 0; i < target_schema.ColumnCount(); ++i) {
        if (target_schema.GetColumn(i).GetConstraint().ctype ==
            Constraint::kUnique) {
          if (const Status st = add_tracker({i}, /*is_pk=*/false);
              st != Status::kSuccess) {
            return FailWith(st);
          }
        }
      }
      for (size_t idx_i = 0; idx_i < target_->IndexCount(); ++idx_i) {
        const Index& idx = target_->GetIndex(idx_i);
        if (!idx.IsUnique()) {
          continue;
        }
        std::vector<size_t> idx_offsets;
        idx_offsets.reserve(idx.sc_.key_.size());
        for (const slot_t slot : idx.sc_.key_) {
          idx_offsets.push_back(static_cast<size_t>(slot));
        }
        if (const Status st =
                add_tracker(std::move(idx_offsets), /*is_pk=*/false);
            st != Status::kSuccess) {
          return FailWith(st);
        }
      }
    }
    for (size_t idx_i = 0; idx_i < target_->IndexCount(); ++idx_i) {
      const Index& idx = target_->GetIndex(idx_i);
      if (!idx.IsUnique()) {
        continue;
      }
      std::vector<size_t> idx_offsets;
      idx_offsets.reserve(idx.sc_.key_.size());
      for (const slot_t slot : idx.sc_.key_) {
        idx_offsets.push_back(static_cast<size_t>(slot));
      }
      const std::vector<size_t> sorted_idx =
          SortedOffsets(std::move(idx_offsets));
      const bool covered = std::ranges::any_of(
          conflict_trackers, [&](const UniqueKeyTracker& tracker) {
            return SortedOffsets(tracker.key_offsets) == sorted_idx;
          });
      if (!covered) {
        non_target_unique_indexes.push_back(&idx);
      }
    }
  }
  if (!ref_checks_.empty() &&
      on_conflict_.action == OnConflictExecAction::kDoUpdate &&
      !conflict_trackers.empty()) {
    if (const Status mat_st = materialize_source_rows();
        mat_st != Status::kSuccess) {
      return FailWith(mat_st);
    }
    struct SimOnConflictRow {
      std::optional<RowPosition> existing_pos;
      Row old_row;
      Row current_row;
      bool modified{false};
    };
    UniqueKeyTracker& target_tracker = conflict_trackers.front();
    QueryMemoryCharge sim_charge;
    std::vector<SimOnConflictRow> sim_rows;
    std::unordered_map<std::string, size_t> sim_key_to_slot;
    std::unordered_set<std::string> sim_vacated_keys;
    const Schema& target_schema = target_->GetSchema();
    for (const Row& src_row : materialized_rows) {
      const bool has_conflict_key = target_tracker.HasKeyColumns(src_row);
      const std::string conflict_key =
          has_conflict_key ? target_tracker.RowKey(src_row) : std::string();
      std::optional<size_t> matched_slot;
      if (has_conflict_key) {
        if (const auto sim_it = sim_key_to_slot.find(conflict_key);
            sim_it != sim_key_to_slot.end()) {
          matched_slot = sim_it->second;
        } else if (!sim_vacated_keys.contains(conflict_key)) {
          std::optional<RowPosition> found_pos;
          if (const Status lk_st =
                  target_tracker.Lookup(*target_, *txn_, src_row, conflict_key,
                                        &pk_charge, &found_pos);
              lk_st != Status::kSuccess) {
            return FailWith(lk_st);
          }
          if (found_pos.has_value()) {
            StatusOr<Row> existing = target_->Read(*txn_, *found_pos);
            if (!existing.HasValue()) {
              return FailWith(existing.GetStatus());
            }
            const Row existing_row = existing.MoveValue();
            const size_t sim_bytes =
                (EstimateRowMemoryBytes(existing_row) * 2) +
                sizeof(SimOnConflictRow) + conflict_key.size() + 64;
            if (!sim_charge.TryAdd(sim_bytes)) {
              return FailWith(StatusError(
                  StatusCode::kMemoryLimitExceeded,
                  "ON CONFLICT simulation exceeds query memory budget"));
            }
            const size_t slot = sim_rows.size();
            sim_rows.push_back(SimOnConflictRow{
                .existing_pos = found_pos,
                .old_row = existing_row,
                .current_row = existing_row,
                .modified = false,
            });
            sim_key_to_slot[conflict_key] = slot;
            matched_slot = slot;
          }
        }
      }
      if (!matched_slot.has_value()) {
        const size_t sim_bytes = EstimateRowMemoryBytes(src_row) +
                                 sizeof(SimOnConflictRow) +
                                 conflict_key.size() + 64;
        if (!sim_charge.TryAdd(sim_bytes)) {
          return FailWith(StatusError(
              StatusCode::kMemoryLimitExceeded,
              "ON CONFLICT simulation exceeds query memory budget"));
        }
        const size_t slot = sim_rows.size();
        sim_rows.push_back(SimOnConflictRow{
            .existing_pos = std::nullopt,
            .old_row = Row(),
            .current_row = src_row,
            .modified = false,
        });
        if (has_conflict_key) {
          sim_vacated_keys.erase(conflict_key);
          sim_key_to_slot[conflict_key] = slot;
        }
        continue;
      }
      if (on_conflict_.eval_ctx == nullptr) {
        return FailWith(StatusError(
            StatusCode::kInvalidArgument,
            "ON CONFLICT DO UPDATE requires an evaluation context"));
      }
      SimOnConflictRow& entry = sim_rows[*matched_slot];
      relational_detail::Scope excluded_scope;
      excluded_scope.row = &src_row;
      excluded_scope.schema = &excluded_qualified_schema;
      relational_detail::Scope eval_scope;
      eval_scope.row = &entry.current_row;
      eval_scope.schema = &target_qualified_schema;
      eval_scope.outer = &excluded_scope;
      if (on_conflict_.where_clause) {
        StatusOr<Value> where_val = relational_detail::TryEvaluate(
            on_conflict_.where_clause, eval_scope, nullptr,
            *on_conflict_.eval_ctx, {});
        if (!where_val.HasValue()) {
          return FailWith(where_val.GetStatus());
        }
        if (!relational_detail::Truthy(where_val.Value())) {
          continue;
        }
      }
      Row updated = entry.current_row;
      for (const auto& [col_offset, value_expr] : on_conflict_.updates) {
        if (col_offset >= updated.values_.size() ||
            col_offset >= target_schema.ColumnCount()) {
          return FailWith(
              StatusError(StatusCode::kInvalidArgument,
                          "ON CONFLICT DO UPDATE column out of range"));
        }
        const Column& col = target_schema.GetColumn(col_offset);
        Value val;
        if (value_expr && value_expr->Type() == TypeTag::kFunctionCallExp &&
            value_expr->AsFunctionCallExpression().FuncName() ==
                "__column_default") {
          val = col.DefaultValue().value_or(Value());
        } else {
          StatusOr<Value> evaluated = relational_detail::TryEvaluate(
              value_expr, eval_scope, nullptr, *on_conflict_.eval_ctx, {});
          if (!evaluated.HasValue()) {
            return FailWith(evaluated.GetStatus());
          }
          val = evaluated.MoveValue();
        }
        if (const Status coerce_st = CoerceColumnValue(col, &val);
            coerce_st != Status::kSuccess) {
          return FailWith(coerce_st);
        }
        updated[col_offset] = std::move(val);
      }
      entry.current_row = std::move(updated);
      entry.modified = true;
      if (has_conflict_key) {
        if (target_tracker.HasKeyColumns(entry.current_row)) {
          const std::string updated_ckey =
              target_tracker.RowKey(entry.current_row);
          if (updated_ckey != conflict_key) {
            sim_key_to_slot.erase(conflict_key);
            sim_vacated_keys.insert(conflict_key);
            sim_vacated_keys.erase(updated_ckey);
            sim_key_to_slot[updated_ckey] = *matched_slot;
          }
        } else {
          sim_key_to_slot.erase(conflict_key);
          sim_vacated_keys.insert(conflict_key);
        }
      }
    }
    std::vector<ReverseFkUpdate> updates;
    std::vector<const Row*> post_rows;
    post_rows.reserve(sim_rows.size());
    for (const SimOnConflictRow& entry : sim_rows) {
      post_rows.push_back(&entry.current_row);
      if (entry.existing_pos.has_value() && entry.modified) {
        updates.push_back(ReverseFkUpdate{
            .pos = *entry.existing_pos,
            .old_row = &entry.old_row,
            .final_row = &entry.current_row,
        });
      }
    }
    if (const Status ref_st = verify_reverse_fk_checks(updates, post_rows);
        ref_st != Status::kSuccess) {
      return FailWith(ref_st);
    }
  }
  const auto emit_returning = [&](const Row& final_row) -> Status {
    if (returning_projections_.empty()) {
      return Status::kSuccess;
    }
    if (on_conflict_.eval_ctx == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INSERT RETURNING requires an evaluation context");
    }
    relational_detail::Scope ret_scope;
    ret_scope.row = &final_row;
    ret_scope.schema = &target_qualified_schema;
    std::vector<Value> projected;
    projected.reserve(returning_projections_.size());
    for (const NamedExpression& item : returning_projections_) {
      StatusOr<Value> val = relational_detail::TryEvaluate(
          item.expression, ret_scope, nullptr, *on_conflict_.eval_ctx, {});
      if (!val.HasValue()) {
        return val.GetStatus();
      }
      projected.push_back(val.MoveValue());
    }
    returning_rows_.emplace_back(std::move(projected));
    return Status::kSuccess;
  };
  uint64_t step_count = 0;
  bool wrote_any = false;
  const auto process_row = [&](Row&& row_input) -> bool {
    if ((++step_count & 255U) == 0 && txn_->HasStatementTimeout()) {
      const Status ts = txn_->CheckStatementTimeout();
      if (ts != Status::kSuccess) {
        return FailWith(ts);
      }
    }
    new_row = std::move(row_input);
    const bool has_key = has_key_columns(new_row);
    const std::string key = has_key ? row_key(new_row) : std::string();
    if (has_on_conflict) {
      constexpr int kMaxOnConflictRetries = 64;
      if (on_conflict_.action == OnConflictExecAction::kDoNothing) {
        for (int attempt = 0;; ++attempt) {
          for (UniqueKeyTracker& tracker : conflict_trackers) {
            if (!tracker.HasKeyColumns(new_row)) {
              continue;
            }
            const std::string ckey = tracker.RowKey(new_row);
            std::optional<RowPosition> found_pos;
            if (const Status lk_st = tracker.Lookup(
                    *target_, *txn_, new_row, ckey, &pk_charge, &found_pos);
                lk_st != Status::kSuccess) {
              return FailWith(lk_st);
            }
            if (found_pos.has_value()) {
              return true;
            }
          }
          if (!pk_covered_by_conflict_trackers && has_key) {
            bool pk_exists = false;
            if (const Status lk_st = lookup_existing(new_row, key, &pk_exists);
                lk_st != Status::kSuccess) {
              return FailWith(lk_st);
            }
            if (pk_exists) {
              return FailWith(StatusError(
                  StatusCode::kDuplicates,
                  "insert failed on table: duplicate primary key (" + key +
                      ") due to previously existing row"));
            }
          }
          if (const Status fk_status = check_child_row(new_row);
              fk_status != Status::kSuccess) {
            return FailWith(fk_status);
          }
          StatusOr<RowPosition> inserted = target_->Insert(*txn_, new_row);
          if (inserted.GetStatus() != Status::kSuccess) {
            const Status failure = inserted.GetStatus();
            if (failure.GetCode() == StatusCode::kDuplicates) {
              // A concurrent transaction may have committed a conflicting row
              // after our snapshot probe. Check each conflict target at the
              // latest committed head before surfacing kDuplicates.
              for (UniqueKeyTracker& tracker : conflict_trackers) {
                if (tracker.unique_index == nullptr ||
                    !tracker.HasKeyColumns(new_row)) {
                  continue;
                }
                StatusOr<std::optional<RowPosition>> latest =
                    target_->FindLatestUniqueConflict(
                        *txn_, *tracker.unique_index, new_row);
                if (!latest.HasValue()) {
                  return FailWith(latest.GetStatus());
                }
                if (latest.Value().has_value()) {
                  if (const Status rec_st = tracker.Record(
                          tracker.RowKey(new_row), *latest.Value(), &pk_charge);
                      rec_st != Status::kSuccess) {
                    return FailWith(rec_st);
                  }
                  return true;
                }
              }
              bool non_target_conflict = false;
              for (const Index* non_target_idx : non_target_unique_indexes) {
                StatusOr<std::optional<RowPosition>> latest =
                    target_->FindLatestUniqueConflict(*txn_, *non_target_idx,
                                                      new_row);
                if (!latest.HasValue()) {
                  return FailWith(latest.GetStatus());
                }
                if (latest.Value().has_value()) {
                  non_target_conflict = true;
                  break;
                }
              }
              if (!non_target_conflict && attempt < kMaxOnConflictRetries) {
                continue;
              }
            }
            std::string message = "insert failed on table " +
                                  std::string(target_->GetSchema().Name());
            if (!failure.GetMessage().empty()) {
              message += ": " + failure.GetMessage();
            }
            return FailWith(StatusError(failure.GetCode(), std::move(message)));
          }
          wrote_any = true;
          for (UniqueKeyTracker& tracker : conflict_trackers) {
            if (!tracker.HasKeyColumns(new_row)) {
              continue;
            }
            if (const Status rec_st = tracker.Record(
                    tracker.RowKey(new_row), inserted.Value(), &pk_charge);
                rec_st != Status::kSuccess) {
              return FailWith(rec_st);
            }
          }
          if (!pk_covered_by_conflict_trackers && has_key) {
            if (const Status rec_st =
                    record_existing_key(key, inserted.Value());
                rec_st != Status::kSuccess) {
              return FailWith(rec_st);
            }
            existing_positions[key] = inserted.Value();
          }
          if (const Status note_st = note_inserted_row(new_row);
              note_st != Status::kSuccess) {
            return FailWith(note_st);
          }
          ++insertion_count;
          if (const Status ret_st = emit_returning(new_row);
              ret_st != Status::kSuccess) {
            return FailWith(ret_st);
          }
          return true;
        }
      }
      // OnConflictExecAction::kDoUpdate
      UniqueKeyTracker& target_tracker = conflict_trackers.front();
      const bool has_conflict_key = target_tracker.HasKeyColumns(new_row);
      const std::string conflict_key =
          has_conflict_key ? target_tracker.RowKey(new_row) : std::string();
      std::optional<RowPosition> found_pos;
      if (has_conflict_key) {
        if (const Status lk_st = target_tracker.Lookup(
                *target_, *txn_, new_row, conflict_key, &pk_charge, &found_pos);
            lk_st != Status::kSuccess) {
          return FailWith(lk_st);
        }
      }
      for (int attempt = 0;; ++attempt) {
        if (found_pos.has_value()) {
          if (on_conflict_.eval_ctx == nullptr) {
            return FailWith(StatusError(
                StatusCode::kInvalidArgument,
                "ON CONFLICT DO UPDATE requires an evaluation context"));
          }
          const RowPosition pos = *found_pos;
          const bool need_intent = !txn_->HasWriteSet(pos);
          if (need_intent && !txn_->AddWriteSet(pos)) {
            return FailWith(txn_->LastWriteSetFailureStatus());
          }
          StatusOr<Row> existing = target_->Read(*txn_, pos);
          if (!existing.HasValue()) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            if (existing.GetStatus() == Status::kNotExists &&
                attempt < kMaxOnConflictRetries) {
              // The conflicting row was concurrently deleted before we locked
              // it; drop the stale tracker entry and retry insert/probe.
              if (has_conflict_key) {
                target_tracker.Erase(conflict_key);
              }
              found_pos.reset();
              continue;
            }
            return FailWith(existing.GetStatus());
          }
          const Row old_row = existing.MoveValue();
          if (has_conflict_key &&
              (!target_tracker.HasKeyColumns(old_row) ||
               target_tracker.RowKey(old_row) != conflict_key)) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            if (attempt < kMaxOnConflictRetries) {
              // The conflicting row's key was concurrently updated before we
              // locked it; drop the stale tracker entry and retry.
              target_tracker.Erase(conflict_key);
              found_pos.reset();
              continue;
            }
            return FailWith(StatusError(
                StatusCode::kConflicts,
                "ON CONFLICT DO UPDATE target row changed concurrently"));
          }
          relational_detail::Scope excluded_scope;
          excluded_scope.row = &new_row;
          excluded_scope.schema = &excluded_qualified_schema;
          relational_detail::Scope eval_scope;
          eval_scope.row = &old_row;
          eval_scope.schema = &target_qualified_schema;
          eval_scope.outer = &excluded_scope;
          if (on_conflict_.where_clause) {
            StatusOr<Value> where_val = relational_detail::TryEvaluate(
                on_conflict_.where_clause, eval_scope, nullptr,
                *on_conflict_.eval_ctx, {});
            if (!where_val.HasValue()) {
              if (need_intent) {
                txn_->ReleaseWriteIntent(pos);
              }
              return FailWith(where_val.GetStatus());
            }
            if (!relational_detail::Truthy(where_val.Value())) {
              if (need_intent) {
                txn_->ReleaseWriteIntent(pos);
              }
              return true;
            }
          }
          Row updated = old_row;
          const Schema& target_schema = target_->GetSchema();
          for (const auto& [col_offset, value_expr] : on_conflict_.updates) {
            if (col_offset >= updated.values_.size() ||
                col_offset >= target_schema.ColumnCount()) {
              if (need_intent) {
                txn_->ReleaseWriteIntent(pos);
              }
              return FailWith(
                  StatusError(StatusCode::kInvalidArgument,
                              "ON CONFLICT DO UPDATE column out of range"));
            }
            const Column& col = target_schema.GetColumn(col_offset);
            Value val;
            if (value_expr && value_expr->Type() == TypeTag::kFunctionCallExp &&
                value_expr->AsFunctionCallExpression().FuncName() ==
                    "__column_default") {
              val = col.DefaultValue().value_or(Value());
            } else {
              StatusOr<Value> evaluated = relational_detail::TryEvaluate(
                  value_expr, eval_scope, nullptr, *on_conflict_.eval_ctx, {});
              if (!evaluated.HasValue()) {
                if (need_intent) {
                  txn_->ReleaseWriteIntent(pos);
                }
                return FailWith(evaluated.GetStatus());
              }
              val = evaluated.MoveValue();
            }
            if (const Status coerce_st = CoerceColumnValue(col, &val);
                coerce_st != Status::kSuccess) {
              if (need_intent) {
                txn_->ReleaseWriteIntent(pos);
              }
              return FailWith(coerce_st);
            }
            updated[col_offset] = std::move(val);
          }
          if (const Status fk_status = check_child_row(updated);
              fk_status != Status::kSuccess) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            return FailWith(fk_status);
          }
          std::string old_pk;
          std::string new_pk;
          bool pk_changed = false;
          if (!pk_covered_by_conflict_trackers && has_key_columns(old_row) &&
              has_key_columns(updated)) {
            old_pk = row_key(old_row);
            new_pk = row_key(updated);
            if (old_pk != new_pk) {
              pk_changed = true;
              bool pk_exists = false;
              if (const Status lk_st =
                      lookup_existing(updated, new_pk, &pk_exists);
                  lk_st != Status::kSuccess) {
                if (need_intent) {
                  txn_->ReleaseWriteIntent(pos);
                }
                return FailWith(lk_st);
              }
              if (pk_exists) {
                if (need_intent) {
                  txn_->ReleaseWriteIntent(pos);
                }
                return FailWith(StatusError(
                    StatusCode::kDuplicates,
                    "ON CONFLICT DO UPDATE duplicate primary key (" + new_pk +
                        ")"));
              }
            }
          }
          StatusOr<RowPosition> updated_pos =
              target_->Update(*txn_, pos, updated);
          if (!updated_pos.HasValue()) {
            const Status failure = updated_pos.GetStatus();
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            return FailWith(
                StatusError(failure.GetCode(),
                            "insert failed on table " +
                                std::string(target_->GetSchema().Name()) +
                                ": " + ToString(failure)));
          }
          const RowPosition final_pos = updated_pos.Value();
          if (target_tracker.HasKeyColumns(updated)) {
            const std::string updated_ckey = target_tracker.RowKey(updated);
            if (updated_ckey != conflict_key) {
              target_tracker.Erase(conflict_key);
              if (const Status rec_st = target_tracker.Record(
                      updated_ckey, final_pos, &pk_charge);
                  rec_st != Status::kSuccess) {
                return FailWith(rec_st);
              }
            } else if (final_pos != pos) {
              if (const Status rec_st = target_tracker.Record(
                      conflict_key, final_pos, &pk_charge);
                  rec_st != Status::kSuccess) {
                return FailWith(rec_st);
              }
            }
          } else {
            target_tracker.Erase(conflict_key);
          }
          if (pk_changed) {
            existing_positions.erase(old_pk);
            if (const Status rec_st = record_existing_key(new_pk, final_pos);
                rec_st != Status::kSuccess) {
              return FailWith(rec_st);
            }
            existing_positions[new_pk] = final_pos;
          } else if (!pk_covered_by_conflict_trackers && final_pos != pos &&
                     has_key_columns(updated)) {
            existing_positions[row_key(updated)] = final_pos;
          }
          wrote_any = true;
          if (has_self_ref_fk) {
            if (const Status count_st = update_self_counts(old_row, updated);
                count_st != Status::kSuccess) {
              return FailWith(count_st);
            }
          }
          ++insertion_count;
          if (const Status ret_st = emit_returning(updated);
              ret_st != Status::kSuccess) {
            return FailWith(ret_st);
          }
          return true;
        }
        // No conflict on target constraint: insert the new row.
        if (!pk_covered_by_conflict_trackers && has_key) {
          bool pk_exists = false;
          if (const Status lk_st = lookup_existing(new_row, key, &pk_exists);
              lk_st != Status::kSuccess) {
            return FailWith(lk_st);
          }
          if (pk_exists) {
            return FailWith(
                StatusError(StatusCode::kDuplicates,
                            "insert failed on table: duplicate primary key (" +
                                key + ") due to previously existing row"));
          }
        }
        if (const Status fk_status = check_child_row(new_row);
            fk_status != Status::kSuccess) {
          return FailWith(fk_status);
        }
        StatusOr<RowPosition> inserted = target_->Insert(*txn_, new_row);
        if (inserted.GetStatus() != Status::kSuccess) {
          const Status failure = inserted.GetStatus();
          if (failure.GetCode() == StatusCode::kDuplicates &&
              has_conflict_key && target_tracker.unique_index != nullptr) {
            // A concurrent transaction may have committed the same conflict
            // key after our snapshot probe. Probe the conflict index at the
            // latest committed head (waiting for any in-flight writer) and
            // re-enter the DO UPDATE arm if the key is now present.
            StatusOr<std::optional<RowPosition>> latest =
                target_->FindLatestUniqueConflict(
                    *txn_, *target_tracker.unique_index, new_row);
            if (!latest.HasValue()) {
              return FailWith(latest.GetStatus());
            }
            if (latest.Value().has_value()) {
              if (attempt < kMaxOnConflictRetries) {
                found_pos = *latest.Value();
                if (const Status rec_st = target_tracker.Record(
                        conflict_key, *found_pos, &pk_charge);
                    rec_st != Status::kSuccess) {
                  return FailWith(rec_st);
                }
                continue;
              }
              return FailWith(StatusError(
                  StatusCode::kConflicts,
                  "ON CONFLICT DO UPDATE exceeded concurrent retry limit"));
            }
            bool non_target_conflict = false;
            for (const Index* non_target_idx : non_target_unique_indexes) {
              StatusOr<std::optional<RowPosition>> other =
                  target_->FindLatestUniqueConflict(*txn_, *non_target_idx,
                                                    new_row);
              if (!other.HasValue()) {
                return FailWith(other.GetStatus());
              }
              if (other.Value().has_value()) {
                non_target_conflict = true;
                break;
              }
            }
            if (!non_target_conflict && attempt < kMaxOnConflictRetries) {
              continue;
            }
          }
          std::string message = "insert failed on table " +
                                std::string(target_->GetSchema().Name());
          if (!failure.GetMessage().empty()) {
            message += ": " + failure.GetMessage();
          }
          return FailWith(StatusError(failure.GetCode(), std::move(message)));
        }
        wrote_any = true;
        if (has_conflict_key) {
          if (const Status rec_st = target_tracker.Record(
                  conflict_key, inserted.Value(), &pk_charge);
              rec_st != Status::kSuccess) {
            return FailWith(rec_st);
          }
        }
        if (!pk_covered_by_conflict_trackers && has_key) {
          if (const Status rec_st = record_existing_key(key, inserted.Value());
              rec_st != Status::kSuccess) {
            return FailWith(rec_st);
          }
          existing_positions[key] = inserted.Value();
        }
        if (const Status note_st = note_inserted_row(new_row);
            note_st != Status::kSuccess) {
          return FailWith(note_st);
        }
        ++insertion_count;
        if (const Status ret_st = emit_returning(new_row);
            ret_st != Status::kSuccess) {
          return FailWith(ret_st);
        }
        return true;
      }
    }
    bool exists = false;
    if (has_key) {
      if (const Status lk_st = lookup_existing(new_row, key, &exists);
          lk_st != Status::kSuccess) {
        return FailWith(lk_st);
      }
    }
    // Rows arrive in full schema layout; listed columns keep their
    // destination offsets.
    const bool in_batch = has_key && batch_keys.contains(key);
    if (exists) {
      switch (mode_) {
        case InsertExecutionMode::kIgnore:
          return true;
        case InsertExecutionMode::kUpsert: {
          const RowPosition& pos = existing_positions[key];
          // Acquire the write-intent lock BEFORE reading the pre-existing row
          // so old_row is the locked head image and a concurrent writer cannot
          // slip a commit in before Table::Update runs.
          const bool need_intent = !txn_->HasWriteSet(pos);
          if (need_intent && !txn_->AddWriteSet(pos)) {
            return FailWith(txn_->LastWriteSetFailureStatus());
          }
          StatusOr<Row> existing = target_->Read(*txn_, pos);
          if (!existing.HasValue()) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            return FailWith(existing.GetStatus());
          }
          const Row old_row = existing.MoveValue();
          Row updated = old_row;
          if (!upsert_offsets_.empty()) {
            for (const size_t offset : upsert_offsets_) {
              // Guard both sides: a narrow source row must not read past
              // its end, and a narrow stored row must not be grown.
              if (offset >= updated.values_.size() ||
                  offset >= new_row.values_.size()) {
                if (need_intent) {
                  txn_->ReleaseWriteIntent(pos);
                }
                return FailWith(StatusError(StatusCode::kInvalidArgument,
                                            "upsert column outside input row"));
              }
              updated[offset] = new_row[offset];
            }
          } else {
            updated = new_row;
          }
          if (const Status fk_status = check_child_row(updated);
              fk_status != Status::kSuccess) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            return FailWith(fk_status);
          }
          if (const Status failure =
                  target_->Update(*txn_, pos, updated).GetStatus();
              failure != Status::kSuccess) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            return FailWith(
                StatusError(failure.GetCode(),
                            "insert failed on table " +
                                std::string(target_->GetSchema().Name()) +
                                ": " + ToString(failure)));
          }
          wrote_any = true;
          if (has_self_ref_fk) {
            if (const Status count_st = update_self_counts(old_row, updated);
                count_st != Status::kSuccess) {
              return FailWith(count_st);
            }
          }
          if (!in_batch) {
            ++insertion_count;
            if (const Status bk_st = record_batch_key(key);
                bk_st != Status::kSuccess) {
              return FailWith(bk_st);
            }
          }
          if (const Status ret_st = emit_returning(updated);
              ret_st != Status::kSuccess) {
            return FailWith(ret_st);
          }
          return true;
        }
        case InsertExecutionMode::kReplace: {
          const RowPosition& pos = existing_positions[key];
          if (const Status fk_status = check_child_row(new_row);
              fk_status != Status::kSuccess) {
            return FailWith(fk_status);
          }
          const bool need_intent = !txn_->HasWriteSet(pos);
          if (need_intent && !txn_->AddWriteSet(pos)) {
            return FailWith(txn_->LastWriteSetFailureStatus());
          }
          Row old_row;
          if (has_self_ref_fk) {
            StatusOr<Row> existing = target_->Read(*txn_, pos);
            if (!existing.HasValue()) {
              if (need_intent) {
                txn_->ReleaseWriteIntent(pos);
              }
              return FailWith(existing.GetStatus());
            }
            old_row = existing.MoveValue();
          }
          if (const Status failure =
                  target_->Update(*txn_, pos, new_row).GetStatus();
              failure != Status::kSuccess) {
            if (need_intent) {
              txn_->ReleaseWriteIntent(pos);
            }
            return FailWith(
                StatusError(failure.GetCode(),
                            "insert failed on table " +
                                std::string(target_->GetSchema().Name()) +
                                ": " + ToString(failure)));
          }
          wrote_any = true;
          if (has_self_ref_fk) {
            if (const Status count_st = update_self_counts(old_row, new_row);
                count_st != Status::kSuccess) {
              return FailWith(count_st);
            }
          }
          if (!in_batch) {
            ++insertion_count;
            if (const Status bk_st = record_batch_key(key);
                bk_st != Status::kSuccess) {
              return FailWith(bk_st);
            }
          }
          if (const Status ret_st = emit_returning(new_row);
              ret_st != Status::kSuccess) {
            return FailWith(ret_st);
          }
          return true;
        }
        case InsertExecutionMode::kDefault:
          return FailWith(
              StatusError(StatusCode::kDuplicates,

                          "insert failed on table: duplicate primary key (" +
                              key + ") due to previously existing row"));
      }
    }
    if (const Status fk_status = check_child_row(new_row);
        fk_status != Status::kSuccess) {
      return FailWith(fk_status);
    }
    StatusOr<RowPosition> inserted = target_->Insert(*txn_, new_row);
    if (inserted.GetStatus() != Status::kSuccess) {
      // A failed insert (e.g. UNIQUE violation) must not be counted as
      // inserted; surface the failure instead of reporting success. The
      // original message rides along when the failure carried one, so a
      // table-tail timeout is not flattened into a bare "Conflicts".
      const Status failure = inserted.GetStatus();
      std::string message =
          "insert failed on table " + std::string(target_->GetSchema().Name());
      if (!failure.GetMessage().empty()) {
        message += ": " + failure.GetMessage();
      }
      return FailWith(StatusError(failure.GetCode(), std::move(message)));
    }
    wrote_any = true;
    if (has_key) {
      if (const Status bk_st = record_batch_key(key);
          bk_st != Status::kSuccess) {
        return FailWith(bk_st);
      }
      if (const Status rec_st = record_existing_key(key, inserted.Value());
          rec_st != Status::kSuccess) {
        return FailWith(rec_st);
      }
    }
    const Status note_st = note_inserted_row(new_row);
    if (note_st != Status::kSuccess) {
      return FailWith(note_st);
    }
    insertion_count++;
    if (const Status ret_st = emit_returning(new_row);
        ret_st != Status::kSuccess) {
      return FailWith(ret_st);
    }
    return true;
  };
  if (use_materialized_rows) {
    for (Row& row_input : materialized_rows) {
      if (!process_row(std::move(row_input))) {
        if (wrote_any) {
          txn_->MarkFailed();
        }
        return false;
      }
    }
  } else {
    const bool allow_parallel_prep = mode_ == InsertExecutionMode::kDefault &&
                                     !has_on_conflict && !has_self_ref_fk &&
                                     returning_projections_.empty();
    const bool parallel_fk_ready =
        !fk_checks_.empty() &&
        std::ranges::all_of(fk_counts, [](const ForeignKeyCounts& fc) {
          return fc.IsThreadSafeReadOnly();
        });
    DataChunk src_batch;
    while (src_->NextBatch(&src_batch) != 0) {
      const size_t batch_size = src_batch.Size();
      const size_t prep_workers =
          allow_parallel_prep && batch_size >= 512 &&
                  (!key_offsets.empty() || parallel_fk_ready)
              ? ParallelWorkerCount((batch_size + 255) / 256)
              : 1;
      if (prep_workers > 1) {
        // Parallelize read-only row extraction, PK string encoding, and
        // immutable in-memory FK checks across the batch; keep heap/index
        // writes and error order 100% deterministic and sequential.
        std::vector<Row> batch_rows(batch_size);
        std::vector<uint8_t> batch_has_key(batch_size, 0);
        std::vector<std::string> batch_keys_pre(batch_size);
        std::vector<Status> batch_fk_status(parallel_fk_ready ? batch_size : 0,
                                            Status::kSuccess);
        RunParallelTasks(prep_workers, [&](size_t w) {
          const size_t begin = (batch_size * w) / prep_workers;
          const size_t end = (batch_size * (w + 1)) / prep_workers;
          for (size_t i = begin; i < end; ++i) {
            Row r = src_batch.RowAt(i);
            if (!key_offsets.empty() && has_key_columns(r)) {
              batch_has_key[i] = 1;
              batch_keys_pre[i] = row_key(r);
            }
            if (parallel_fk_ready) {
              batch_fk_status[i] = check_child_row(r);
            }
            batch_rows[i] = std::move(r);
          }
        });
        for (size_t row_idx = 0; row_idx < batch_size; ++row_idx) {
          if ((++step_count & 255U) == 0 && txn_->HasStatementTimeout()) {
            const Status ts = txn_->CheckStatementTimeout();
            if (ts != Status::kSuccess) {
              if (wrote_any) {
                txn_->MarkFailed();
              }
              return FailWith(ts);
            }
          }
          new_row = std::move(batch_rows[row_idx]);
          const bool has_key = batch_has_key[row_idx] != 0;
          std::string& key = batch_keys_pre[row_idx];
          if (has_key) {
            bool exists = false;
            if (const Status lk_st = lookup_existing(new_row, key, &exists);
                lk_st != Status::kSuccess) {
              if (wrote_any) {
                txn_->MarkFailed();
              }
              return FailWith(lk_st);
            }
            if (exists) {
              if (wrote_any) {
                txn_->MarkFailed();
              }
              return FailWith(StatusError(
                  StatusCode::kDuplicates,
                  "insert failed on table: duplicate primary key (" + key +
                      ") due to previously existing row"));
            }
          }
          const Status fk_status = parallel_fk_ready ? batch_fk_status[row_idx]
                                                     : check_child_row(new_row);
          if (fk_status != Status::kSuccess) {
            if (wrote_any) {
              txn_->MarkFailed();
            }
            return FailWith(fk_status);
          }
          StatusOr<RowPosition> inserted = target_->Insert(*txn_, new_row);
          if (inserted.GetStatus() != Status::kSuccess) {
            const Status failure = inserted.GetStatus();
            std::string message = "insert failed on table " +
                                  std::string(target_->GetSchema().Name());
            if (!failure.GetMessage().empty()) {
              message += ": " + failure.GetMessage();
            }
            if (wrote_any) {
              txn_->MarkFailed();
            }
            return FailWith(StatusError(failure.GetCode(), std::move(message)));
          }
          wrote_any = true;
          if (has_key) {
            if (const Status rec_st =
                    record_existing_key(std::move(key), inserted.Value());
                rec_st != Status::kSuccess) {
              if (wrote_any) {
                txn_->MarkFailed();
              }
              return FailWith(rec_st);
            }
          }
          insertion_count++;
        }
        continue;
      }
      for (size_t row_idx = 0; row_idx < batch_size; ++row_idx) {
        if (!process_row(src_batch.RowAt(row_idx))) {
          if (wrote_any) {
            txn_->MarkFailed();
          }
          return false;
        }
      }
    }
    if (src_->GetStatus() != Status::kSuccess) {
      if (wrote_any) {
        txn_->MarkFailed();
      }
      return FailWith(src_->GetStatus());
    }
  }
  if (assert_rows_modified_ >= 0 && insertion_count != assert_rows_modified_) {
    if (wrote_any) {
      txn_->MarkFailed();
    }
    return FailWith(StatusError(
        StatusCode::kInvalidArgument,

        "ASSERT_ROWS_MODIFIED was specified with " +
            std::to_string(assert_rows_modified_) + " rows, but " +
            std::to_string(insertion_count) + " rows were modified"));
  }
  *dst = Row({Value("Insert Rows"), Value(insertion_count)});
  if (rp != nullptr) {
    *rp = RowPosition();  // Fill with an invalid data.
  }
  finished_ = true;
  return true;
}

size_t Insert::NextBatch(DataChunk* destination, size_t max_rows) {
  destination->Reset();
  if (max_rows == 0) {
    return 0;
  }
  if (!returning_projections_.empty()) {
    if (!finished_) {
      Row summary;
      RowPosition summary_rp;
      if (!Execute(&summary, &summary_rp)) {
        return 0;
      }
    }
    if (GetStatus() != Status::kSuccess ||
        returning_cursor_ >= returning_rows_.size()) {
      return 0;
    }
    const size_t remaining = returning_rows_.size() - returning_cursor_;
    const size_t emit_count = std::min(remaining, max_rows);
    for (size_t i = 0; i < emit_count; ++i) {
      destination->Append(std::move(returning_rows_[returning_cursor_++]),
                          RowPosition());
    }
    return emit_count;
  }
  Row row;
  RowPosition rp;
  if (!Execute(&row, &rp)) {
    return 0;
  }
  destination->Append(std::move(row), rp);
  return 1;
}

void Insert::Dump(std::ostream& o, int indent) const {
  o << "Insert: " << target_->GetSchema().Name() << "\n"
    << Indent(static_cast<size_t>(indent) + 2);
  src_->Dump(o, indent + 2);
}

}  // namespace tinylamb
