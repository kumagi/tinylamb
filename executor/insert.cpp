/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/insert.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/query_memory.hpp"
#include "expression/function_call_expression.hpp"
#include "table/table.hpp"
#include "transaction/transaction.hpp"
#include "type/column.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using VT = ValueType;
using SC = StatusCode;

Status Err(SC c, std::string msg) { return StatusError(c, std::move(msg)); }

// Primary-key duplicate detection treats two NULL primary keys as duplicates
// of each other; sentinel starts with 0x01 and real strings starting with 0x01
// are escaped.
std::string KeyString(const Value& value) {
  if (value.IsNull()) {
    return "\x01NULL";
  }
  const Value canonical = relational_detail::CanonicalDistinctValue(value);
  if (canonical.type == ValueType::kInterval) {
    const IntervalValue& iv = canonical.AsInterval();
    return "\x01I:" + std::to_string(iv.months) + "/" +
           std::to_string(iv.days) + "/" + std::to_string(iv.nanos);
  }
  std::string text = canonical.AsString();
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
           col.Type() == ValueType::kTimestamp ||
           col.Type() == ValueType::kDatetime ||
           col.Type() == ValueType::kTime ||
           (col.Type() == ValueType::kVarChar && col.GetCollation() == 0);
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

// Borrow the physical row only while a worker prepares key columns.
// Logical selections may repeat or reorder the same physical row.
struct KeyColumns {
  const DataChunk& input;
  size_t physical;
  size_t Count() const { return input.ColumnCount(); }
  Value operator[](size_t slot) const {
    return input.ColumnAt(slot).ValueAt(physical);
  }
};

bool RowHasKey(const auto& row, const std::vector<size_t>& offsets,
               bool is_primary_key) {
  return !offsets.empty() && row.Count() != 0 &&
         std::ranges::all_of(offsets, [&](size_t offset) {
           return offset < row.Count() &&
                  (is_primary_key || !row[offset].IsNull());
         });
}

std::string EncodeRowKeyByOffsets(const auto& row,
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

std::vector<size_t> IndexKeyOffsets(const Index& idx) {
  std::vector<size_t> out;
  out.reserve(idx.sc_.key_.size());
  for (const slot_t slot : idx.sc_.key_) {
    out.push_back(static_cast<size_t>(slot));
  }
  return out;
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
    if (SortedOffsets(IndexKeyOffsets(idx)) == sorted_target) {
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

  [[nodiscard]] bool HasKeyColumns(const auto& row) const {
    return RowHasKey(row, key_offsets, is_primary_key);
  }

  [[nodiscard]] std::string RowKey(const auto& row) const {
    return EncodeRowKeyByOffsets(row, key_offsets);
  }

  Status Record(std::string key, RowPosition pos, QueryMemoryCharge* charge) {
    if (auto it = existing_positions.find(key);
        it != existing_positions.end()) {
      it->second = pos;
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
      if (!RowHasKey(current, active_offsets, is_primary_key)) {
        continue;
      }
      RETURN_IF_FAIL(Record(EncodeRowKeyByOffsets(current, active_offsets),
                            it.Position(), charge));
    }
    return it.GetStatus();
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
      RETURN_IF_FAIL(idx_it.GetStatus());
    }
    if (found_pos.has_value()) {
      RETURN_IF_FAIL(Record(key, *found_pos, charge));
      *found = *found_pos;
    }
    return Status::kSuccess;
  }
};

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

Status CoerceColumnValue(const Column& col, Value* val) {
  if (!val->IsNull() && col.Type() == ValueType::kDate &&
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
  } else if (!val->IsNull() && col.Type() == ValueType::kInterval &&
             val->type == ValueType::kVarChar) {
    StatusOr<IntervalValue> parsed =
        IntervalValue::TryParse(val->value.varchar_value);
    if (!parsed.HasValue()) {
      std::string msg = "invalid INTERVAL value for column " + col.Name().name;
      if (!parsed.GetStatus().GetMessage().empty()) {
        msg += ": " + parsed.GetStatus().GetMessage();
      }
      return StatusError(StatusCode::kInvalidArgument, std::move(msg));
    }
    *val = Value::Interval(parsed.MoveValue());
  }
  RETURN_IF_FAIL(col.ValidateAndCoerceValue(val));
  if (col.HasNestedType() && HasNestedCollation(col)) {
    ApplyNestedColumnCollations(col, val);
  }
  return !val->IsNull() && val->type != col.Type()
             ? Err(SC::kInvalidArgument,
                   "ON CONFLICT DO UPDATE type mismatch for column " +
                       col.Name().name)
             : Status::kSuccess;
}

Status ApplyOnConflictUpdates(const Schema& target_schema,
                              const OnConflictConfig& config,
                              const Schema& target_qual_schema,
                              const Schema& excluded_qual_schema,
                              const Row& base_row, const Row& excluded_row,
                              Row* updated_out, bool* skipped_by_where) {
  *skipped_by_where = false;
  if (config.eval_ctx == nullptr) {
    return Err(SC::kInvalidArgument,
               "ON CONFLICT DO UPDATE requires an evaluation context");
  }
  relational_detail::Scope excl_scope{
      .row = &excluded_row, .schema = &excluded_qual_schema, .outer = nullptr};
  relational_detail::Scope eval_scope{
      .row = &base_row, .schema = &target_qual_schema, .outer = &excl_scope};
  auto eval = [&](const Expression& e) {
    return relational_detail::TryEvaluate(e, eval_scope, nullptr,
                                          *config.eval_ctx, {});
  };
  if (config.where_clause) {
    ASSIGN_OR_RETURN(Value, w, eval(config.where_clause));
    if (!relational_detail::Truthy(w)) {
      *skipped_by_where = true;
      return Status::kSuccess;
    }
  }
  Row updated = base_row;
  for (const auto& [col_offset, value_expr] : config.updates) {
    if (col_offset >= updated.values_.size() ||
        col_offset >= target_schema.ColumnCount()) {
      return Err(SC::kInvalidArgument,
                 "ON CONFLICT DO UPDATE column out of range");
    }
    const Column& col = target_schema.GetColumn(col_offset);
    Value val;
    if (value_expr && value_expr->Type() == TypeTag::kFunctionCallExp &&
        value_expr->AsFunctionCallExpression().FuncName() ==
            "__column_default") {
      val = col.DefaultValue().value_or(Value());
    } else {
      ASSIGN_OR_RETURN(Value, ev, eval(value_expr));
      val = std::move(ev);
    }
    RETURN_IF_FAIL(CoerceColumnValue(col, &val));
    updated[col_offset] = std::move(val);
  }
  *updated_out = std::move(updated);
  return Status::kSuccess;
}

StatusOr<bool> HasNonTargetUniqueConflict(
    Table& target, Transaction& txn,
    const std::vector<const Index*>& non_target_indexes, const Row& row) {
  for (const Index* idx : non_target_indexes) {
    ASSIGN_OR_RETURN(std::optional<RowPosition>, other,
                     target.FindLatestUniqueConflict(txn, *idx, row));
    if (other.has_value()) {
      return true;
    }
  }
  return false;
}

Status FormatInsertFailure(const Table& target, const Status& failure) {
  std::string message =
      "insert failed on table " + std::string(target.GetSchema().Name());
  if (!failure.GetMessage().empty()) {
    message += ": " + failure.GetMessage();
  }
  return StatusError(failure.GetCode(), std::move(message));
}

Status DuplicatePkError(const std::string& key) {
  return Err(SC::kDuplicates,
             "insert failed on table: duplicate primary key (" + key +
                 ") due to previously existing row");
}

struct ScopedWriteIntent {
  Transaction* txn{nullptr};
  RowPosition pos;
  bool active{false};

  ScopedWriteIntent() = default;
  ScopedWriteIntent(const ScopedWriteIntent&) = delete;
  ScopedWriteIntent& operator=(const ScopedWriteIntent&) = delete;
  ScopedWriteIntent(ScopedWriteIntent&&) = delete;
  ScopedWriteIntent& operator=(ScopedWriteIntent&&) = delete;

  Status Acquire(Transaction& t, RowPosition p) {
    if (t.HasWriteSet(p)) {
      return Status::kSuccess;
    }
    if (!t.AddWriteSet(p)) {
      return t.LastWriteSetFailureStatus();
    }
    txn = &t;
    pos = p;
    active = true;
    return Status::kSuccess;
  }

  void Commit() { active = false; }

  ~ScopedWriteIntent() {
    if (active && txn != nullptr) {
      txn->ReleaseWriteIntent(pos);
    }
  }
};

Status FkViolationError(const std::string& target_name, const char* relation,
                        const Table* other) {
  return Err(SC::kConflicts, "insert on table " + target_name +
                                 " violates foreign key constraint (" +
                                 relation + " " +
                                 std::string(other->GetSchema().Name()) + ")");
}

bool IsSelfRef(const Table* target, const std::string& target_name,
               const Table* other) {
  return other == target ||
         IdentifierEquals(other->GetSchema().Name(), target_name);
}

Status CheckTimeoutStep(uint64_t* steps, Transaction& txn) {
  if ((++(*steps) & 255U) == 0 && txn.HasStatementTimeout()) {
    return txn.CheckStatementTimeout();
  }
  return Status::kSuccess;
}

StatusOr<Row> ApplyUpsertColumns(InsertExecutionMode mode,
                                 const std::vector<size_t>& upsert_offsets,
                                 const Row& base_row, const Row& src_row) {
  if (mode == InsertExecutionMode::kReplace || upsert_offsets.empty()) {
    return src_row;
  }
  Row updated = base_row;
  for (const size_t offset : upsert_offsets) {
    if (offset >= updated.values_.size() || offset >= src_row.values_.size()) {
      return Err(SC::kInvalidArgument, "upsert column outside input row");
    }
    updated[offset] = src_row[offset];
  }
  return updated;
}

Status ChargeBudget(QueryMemoryCharge* charge, size_t bytes, const char* what) {
  return charge->TryAdd(bytes)
             ? Status::kSuccess
             : Err(SC::kMemoryLimitExceeded,
                   std::string(what) + " exceeds query memory budget");
}

Status CheckChildRowFk(const Table* target, const std::string& target_name,
                       const std::vector<ForeignKeyCheck>& checks,
                       const std::vector<ForeignKeyCounts>& counts,
                       const auto& row) {
  for (size_t c = 0; c < checks.size(); ++c) {
    const ForeignKeyCheck& chk = checks[c];
    const auto coffs = EffectiveFkOffsets(chk.child_offset, chk.child_offsets);
    const auto poffs =
        EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
    if (!FkOffsetsInRange(coffs, row.Count())) {
      return StatusError(StatusCode::kInvalidArgument,
                         "foreign key child column outside input row");
    }
    const Value child_key = ForeignKeyTupleValue(row, coffs);
    if (IsSelfRef(target, target_name, chk.parent) && !child_key.IsNull() &&
        FkOffsetsInRange(poffs, row.Count())) {
      const Value parent_key = ForeignKeyTupleValue(row, poffs);
      if (!parent_key.IsNull() &&
          ForeignKeyString(parent_key) == ForeignKeyString(child_key)) {
        continue;
      }
    }
    ASSIGN_OR_RETURN(bool, viol, IsForeignKeyViolation(counts[c], child_key));
    if (viol) {
      return FkViolationError(target_name, "references", chk.parent);
    }
  }
  return Status::kSuccess;
}

Status UpdateSelfFkCounts(const Table* target, const std::string& target_name,
                          const std::vector<ForeignKeyCheck>& checks,
                          std::vector<ForeignKeyCounts>& counts,
                          const Row* old_row, const Row& new_row) {
  for (size_t c = 0; c < checks.size(); ++c) {
    const ForeignKeyCheck& chk = checks[c];
    if (!IsSelfRef(target, target_name, chk.parent)) {
      continue;
    }
    const auto poffs =
        EffectiveFkOffsets(chk.parent_offset, chk.parent_offsets);
    if (old_row != nullptr && FkOffsetsInRange(poffs, old_row->Count())) {
      const Value ok = ForeignKeyTupleValue(*old_row, poffs);
      if (!ok.IsNull()) {
        RETURN_IF_FAIL(counts[c].DecrementKey(ok));
      }
    }
    if (FkOffsetsInRange(poffs, new_row.Count())) {
      const Value nk = ForeignKeyTupleValue(new_row, poffs);
      if (!nk.IsNull()) {
        RETURN_IF_FAIL(counts[c].IncrementKey(nk));
      }
    }
  }
  return Status::kSuccess;
}

struct ReverseFkUpdate {
  RowPosition pos;
  const Row* old_row{nullptr};
  const Row* final_row{nullptr};
};

class InsertRunner {
 public:
  InsertRunner(Table* target_in, Transaction* txn_in, ExecutorBase* src_in,
               InsertExecutionMode mode_in, bool enforce_pk_in,
               int64_t assert_rows_in,
               const std::vector<ForeignKeyCheck>& fk_checks_in,
               const std::vector<ReferencedByCheck>& ref_checks_in,
               const std::vector<size_t>& upsert_offsets_in,
               const OnConflictConfig& on_conflict_in,
               const std::vector<NamedExpression>& returning_projs_in,
               const std::vector<CheckConstraintCheck>& check_constraints_in,
               std::vector<Row>& returning_rows_in)
      : target(target_in),
        txn(txn_in),
        src(src_in),
        assert_rows_modified(assert_rows_in),
        fk_checks(fk_checks_in),
        ref_checks(ref_checks_in),
        upsert_offsets(upsert_offsets_in),
        on_conflict(on_conflict_in),
        returning_projs(returning_projs_in),
        check_constraints(check_constraints_in),
        returning_rows(returning_rows_in),
        mode(mode_in),
        enforce_pk(enforce_pk_in) {}

  Table* target;
  Transaction* txn;
  ExecutorBase* src;
  int64_t assert_rows_modified;
  const std::vector<ForeignKeyCheck>& fk_checks;
  const std::vector<ReferencedByCheck>& ref_checks;
  const std::vector<size_t>& upsert_offsets;
  const OnConflictConfig& on_conflict;
  const std::vector<NamedExpression>& returning_projs;
  const std::vector<CheckConstraintCheck>& check_constraints;
  std::vector<Row>& returning_rows;

  QueryMemoryCharge pk_charge;
  QueryMemoryCharge mat_charge;
  uint64_t step_count{0};
  int64_t insertion_count{0};
  std::vector<size_t> key_offsets;
  std::vector<ForeignKeyCounts> fk_counts;
  std::vector<Row> mat_rows;
  std::vector<UniqueKeyTracker> conflict_trackers;
  std::vector<const Index*> non_target_unique;
  std::string target_name;
  std::unordered_set<std::string> batch_keys;
  Schema target_qual_schema;
  Schema excluded_qual_schema;
  UniqueKeyTracker pk_tracker;
  InsertExecutionMode mode;
  bool enforce_pk;
  bool track_batch_keys{false};
  bool has_self_ref_fk{false};
  bool use_mat_rows{false};
  bool has_on_conflict{false};
  bool pk_covered{false};
  bool wrote_any{false};

  bool IsSelf(const Table* other) const {
    return IsSelfRef(target, target_name, other);
  }

  Status CheckChild(const Row& row) const {
    if (!check_constraints.empty()) {
      RETURN_IF_FAIL(EvaluateCheckConstraints(
          check_constraints, row, target->GetSchema(), target_name));
    }
    return CheckChildRowFk(target, target_name, fk_checks, fk_counts, row);
  }

  Status UpdateSelf(const Row* old_r, const Row& new_r) {
    return UpdateSelfFkCounts(target, target_name, fk_checks, fk_counts, old_r,
                              new_r);
  }

  Status CheckPkFree(const Row& row, const std::string& key) {
    std::optional<RowPosition> pos;
    RETURN_IF_FAIL(
        pk_tracker.Lookup(*target, *txn, row, key, &pk_charge, &pos));
    return pos.has_value() ? DuplicatePkError(key) : Status::kSuccess;
  }

  Status EmitReturning(const Row& final_row) {
    if (returning_projs.empty()) {
      return Status::kSuccess;
    }
    if (on_conflict.eval_ctx == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "INSERT RETURNING requires an evaluation context");
    }
    relational_detail::Scope scope;
    scope.row = &final_row;
    scope.schema = &target_qual_schema;
    std::vector<Value> proj;
    proj.reserve(returning_projs.size());
    for (const NamedExpression& item : returning_projs) {
      ASSIGN_OR_RETURN(
          Value, v,
          relational_detail::TryEvaluate(item.expression, scope, nullptr,
                                         *on_conflict.eval_ctx, {}));
      proj.push_back(std::move(v));
    }
    returning_rows.emplace_back(std::move(proj));
    return Status::kSuccess;
  }

  Status RecordBatchKey(const std::string& key) {
    if (!track_batch_keys || batch_keys.contains(key)) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(
        ChargeBudget(&pk_charge, key.size() + 40, "Insert batch-key state"));
    batch_keys.insert(key);
    return Status::kSuccess;
  }

  Status MaterializeSource() {
    if (use_mat_rows) {
      return Status::kSuccess;
    }
    uint64_t steps = 0;
    DataChunk batch;
    while (src->NextBatch(&batch) != 0) {
      for (size_t i = 0; i < batch.Size(); ++i) {
        RETURN_IF_FAIL(CheckTimeoutStep(&steps, *txn));
        Row row = batch.RowAt(i);
        RETURN_IF_FAIL(ChargeBudget(&mat_charge,
                                    EstimateRowMemoryBytes(row) + sizeof(Row),
                                    "Insert source materialization"));
        mat_rows.push_back(std::move(row));
      }
    }
    RETURN_IF_FAIL(src->GetStatus());
    use_mat_rows = true;
    return Status::kSuccess;
  }

  Status VerifyReverseFk(const std::vector<ReverseFkUpdate>& updates,
                         const std::vector<const Row*>& post_rows) {
    if (updates.empty()) {
      return Status::kSuccess;
    }
    for (const ReferencedByCheck& check : ref_checks) {
      const auto poffs =
          EffectiveFkOffsets(check.parent_offset, check.parent_offsets);
      const auto coffs =
          EffectiveFkOffsets(check.child_offset, check.child_offsets);
      std::unordered_set<std::string> supplied;
      for (const Row* r : post_rows) {
        if (FkOffsetsInRange(poffs, r->Count())) {
          const Value sk = ForeignKeyTupleValue(*r, poffs);
          if (!sk.IsNull()) {
            supplied.insert(ForeignKeyString(sk));
          }
        }
      }
      std::unordered_map<std::string, Value> vac_vals;
      std::unordered_map<std::string, int64_t> vac_counts;
      for (const ReverseFkUpdate& u : updates) {
        if (!FkOffsetsInRange(poffs, u.old_row->Count()) ||
            !FkOffsetsInRange(poffs, u.final_row->Count())) {
          continue;
        }
        const Value ok = ForeignKeyTupleValue(*u.old_row, poffs);
        if (ok.IsNull() || ok == ForeignKeyTupleValue(*u.final_row, poffs)) {
          continue;
        }
        const std::string ks = ForeignKeyString(ok);
        if (!supplied.contains(ks)) {
          vac_vals.try_emplace(ks, ok);
          ++vac_counts[ks];
        }
      }
      if (vac_counts.empty()) {
        continue;
      }
      if (!FkOffsetsInRange(poffs, target->GetSchema().ColumnCount())) {
        return Err(SC::kCorrupt,
                   "referenced key offset exceeds target schema width");
      }
      if (!ParentKeyIsUnique(*target, poffs)) {
        RETURN_IF_FAIL(
            CancelVacatedKeysByTableScan(*target, *txn, poffs, &vac_counts));
      }
      if (vac_counts.empty()) {
        continue;
      }
      const bool self_ref = IsSelf(check.child);
      auto emit_vac =
          [&](const std::function<Status(const Value&)>& emit) -> Status {
        for (const auto& [k, _] : vac_counts) {
          RETURN_IF_FAIL(emit(vac_vals.at(k)));
        }
        return Status::kSuccess;
      };
      auto emit_pos =
          [&](const std::function<Status(const RowPosition&)>& emit) -> Status {
        if (!self_ref) {
          return Status::kSuccess;
        }
        for (const ReverseFkUpdate& u : updates) {
          RETURN_IF_FAIL(emit(u.pos));
        }
        return Status::kSuccess;
      };
      ASSIGN_OR_RETURN(std::optional<std::string>, ref,
                       FindReferencedParentKey(*check.child, *txn, coffs,
                                               emit_vac, emit_pos));
      if (ref.has_value()) {
        return FkViolationError(target_name, "referenced by", check.child);
      }
      if (self_ref) {
        for (const Row* r : post_rows) {
          if (FkOffsetsInRange(coffs, r->Count())) {
            const Value ck = ForeignKeyTupleValue(*r, coffs);
            if (!ck.IsNull() && vac_counts.contains(ForeignKeyString(ck))) {
              return FkViolationError(target_name, "referenced by",
                                      check.child);
            }
          }
        }
      }
    }
    return Status::kSuccess;
  }

  Status RunUpsertReverseFkSim() {
    RETURN_IF_FAIL(MaterializeSource());
    QueryMemoryCharge sim_charge;
    std::unordered_map<std::string, Row> sim_rows;
    std::unordered_map<std::string, std::pair<RowPosition, Row>> upd_existing;
    std::vector<Row> new_no_key;
    auto charge_sim = [&](size_t bytes) {
      return ChargeBudget(&sim_charge, bytes, "Insert upsert simulation");
    };
    for (const Row& src_row : mat_rows) {
      const bool has_key = pk_tracker.HasKeyColumns(src_row);
      const std::string key =
          has_key ? pk_tracker.RowKey(src_row) : std::string();
      if (!has_key) {
        RETURN_IF_FAIL(
            charge_sim(EstimateRowMemoryBytes(src_row) + sizeof(Row)));
        new_no_key.push_back(src_row);
        continue;
      }
      auto it = sim_rows.find(key);
      if (pk_tracker.existing_positions.contains(key)) {
        const Row* base = nullptr;
        if (it != sim_rows.end()) {
          base = &it->second;
        } else {
          const RowPosition& pos = pk_tracker.existing_positions[key];
          ASSIGN_OR_RETURN(Row, ex,
                           target->Read(*txn, pos, /*resolve_head=*/true));
          RETURN_IF_FAIL(charge_sim(EstimateRowMemoryBytes(ex) + key.size() +
                                    sizeof(RowPosition) + 64));
          base = &upd_existing.emplace(key, std::make_pair(pos, std::move(ex)))
                      .first->second.second;
        }
        ASSIGN_OR_RETURN(
            Row, post,
            ApplyUpsertColumns(mode, upsert_offsets, *base, src_row));
        if (it == sim_rows.end()) {
          RETURN_IF_FAIL(
              charge_sim(EstimateRowMemoryBytes(post) + key.size() + 64));
        }
        sim_rows.insert_or_assign(key, std::move(post));
      } else if (it != sim_rows.end()) {
        ASSIGN_OR_RETURN(
            Row, post,
            ApplyUpsertColumns(mode, upsert_offsets, it->second, src_row));
        it->second = std::move(post);
      } else {
        RETURN_IF_FAIL(
            charge_sim(EstimateRowMemoryBytes(src_row) + key.size() + 64));
        sim_rows.emplace(key, src_row);
      }
    }
    if (upd_existing.empty()) {
      return Status::kSuccess;
    }
    std::vector<ReverseFkUpdate> updates;
    std::vector<const Row*> post_rows;
    updates.reserve(upd_existing.size());
    post_rows.reserve(sim_rows.size() + new_no_key.size());
    for (const auto& [k, po] : upd_existing) {
      updates.push_back({po.first, &po.second, &sim_rows.at(k)});
    }
    for (const auto& [_, pr] : sim_rows) {
      post_rows.push_back(&pr);
    }
    for (const Row& pr : new_no_key) {
      post_rows.push_back(&pr);
    }
    return VerifyReverseFk(updates, post_rows);
  }

  Status InitOnConflictTrackers() {
    const std::vector<size_t> sorted_pk = SortedOffsets(key_offsets);
    std::vector<std::vector<size_t>> seen;
    const auto add = [&](std::vector<size_t> offsets, bool is_pk) -> Status {
      if (offsets.empty()) {
        return Status::kSuccess;
      }
      const std::vector<size_t> s = SortedOffsets(offsets);
      if (std::ranges::find(seen, s) != seen.end()) {
        return Status::kSuccess;
      }
      seen.push_back(s);
      UniqueKeyTracker tr;
      tr.key_offsets = std::move(offsets);
      tr.is_primary_key = is_pk;
      tr.index = FindFastUniqueIndex(*target, *txn, tr.key_offsets);
      tr.unique_index = FindAnyUniqueIndex(*target, tr.key_offsets);
      if (tr.index == nullptr) {
        RETURN_IF_FAIL(tr.EnsureFullTableScanned(*target, *txn, &pk_charge));
      }
      conflict_trackers.push_back(std::move(tr));
      return Status::kSuccess;
    };
    if (!on_conflict.target_offsets.empty()) {
      RETURN_IF_FAIL(
          add(on_conflict.target_offsets, on_conflict.target_is_primary_key));
      pk_covered = !sorted_pk.empty() &&
                   SortedOffsets(on_conflict.target_offsets) == sorted_pk;
    } else {
      if (!key_offsets.empty()) {
        RETURN_IF_FAIL(add(key_offsets, true));
        pk_covered = true;
      }
      const Schema& s = target->GetSchema();
      for (size_t i = 0; i < s.ColumnCount(); ++i) {
        if (s.GetColumn(i).GetConstraint().ctype == Constraint::kUnique) {
          RETURN_IF_FAIL(add({i}, false));
        }
      }
      for (size_t i = 0; i < target->IndexCount(); ++i) {
        if (const Index& idx = target->GetIndex(i); idx.IsUnique()) {
          RETURN_IF_FAIL(add(IndexKeyOffsets(idx), false));
        }
      }
    }
    for (size_t i = 0; i < target->IndexCount(); ++i) {
      const Index& idx = target->GetIndex(i);
      if (idx.IsUnique()) {
        const std::vector<size_t> sidx = SortedOffsets(IndexKeyOffsets(idx));
        if (!std::ranges::any_of(conflict_trackers,
                                 [&](const UniqueKeyTracker& t) {
                                   return SortedOffsets(t.key_offsets) == sidx;
                                 })) {
          non_target_unique.push_back(&idx);
        }
      }
    }
    return Status::kSuccess;
  }

  Status RunDoUpdateReverseFkSim() {
    RETURN_IF_FAIL(MaterializeSource());
    struct SimRow {
      std::optional<RowPosition> existing_pos;
      Row old_row;
      Row current_row;
      bool modified{false};
    };
    UniqueKeyTracker& tr = conflict_trackers.front();
    QueryMemoryCharge sim_charge;
    std::vector<SimRow> sim_rows;
    std::unordered_map<std::string, size_t> key_to_slot;
    std::unordered_set<std::string> vacated;
    const char* what = "ON CONFLICT simulation";
    for (const Row& src_row : mat_rows) {
      const bool has_ck = tr.HasKeyColumns(src_row);
      const std::string ckey = has_ck ? tr.RowKey(src_row) : std::string();
      std::optional<size_t> slot;
      if (has_ck) {
        if (const auto it = key_to_slot.find(ckey); it != key_to_slot.end()) {
          slot = it->second;
        } else if (!vacated.contains(ckey)) {
          std::optional<RowPosition> found_pos;
          RETURN_IF_FAIL(
              tr.Lookup(*target, *txn, src_row, ckey, &pk_charge, &found_pos));
          if (found_pos.has_value()) {
            ASSIGN_OR_RETURN(
                Row, ex, target->Read(*txn, *found_pos, /*resolve_head=*/true));
            RETURN_IF_FAIL(ChargeBudget(&sim_charge,
                                        (EstimateRowMemoryBytes(ex) * 2) +
                                            sizeof(SimRow) + ckey.size() + 64,
                                        what));
            slot = sim_rows.size();
            sim_rows.push_back({found_pos, ex, ex, false});
            key_to_slot[ckey] = *slot;
          }
        }
      }
      if (!slot.has_value()) {
        RETURN_IF_FAIL(ChargeBudget(
            &sim_charge,
            EstimateRowMemoryBytes(src_row) + sizeof(SimRow) + ckey.size() + 64,
            what));
        const size_t idx = sim_rows.size();
        sim_rows.push_back({std::nullopt, Row(), src_row, false});
        if (has_ck) {
          vacated.erase(ckey);
          key_to_slot[ckey] = idx;
        }
        continue;
      }
      SimRow& entry = sim_rows[*slot];
      Row updated;
      bool skipped = false;
      RETURN_IF_FAIL(ApplyOnConflictUpdates(
          target->GetSchema(), on_conflict, target_qual_schema,
          excluded_qual_schema, entry.current_row, src_row, &updated,
          &skipped));
      if (skipped) {
        continue;
      }
      entry.current_row = std::move(updated);
      entry.modified = true;
      if (has_ck) {
        key_to_slot.erase(ckey);
        vacated.insert(ckey);
        if (tr.HasKeyColumns(entry.current_row)) {
          const std::string ukey = tr.RowKey(entry.current_row);
          vacated.erase(ukey);
          key_to_slot[ukey] = *slot;
        }
      }
    }
    std::vector<ReverseFkUpdate> updates;
    std::vector<const Row*> post_rows;
    post_rows.reserve(sim_rows.size());
    for (const SimRow& e : sim_rows) {
      post_rows.push_back(&e.current_row);
      if (e.existing_pos.has_value() && e.modified) {
        updates.push_back({*e.existing_pos, &e.old_row, &e.current_row});
      }
    }
    return VerifyReverseFk(updates, post_rows);
  }

  Status FinishInserted(const Row& row, RowPosition pos, bool has_key,
                        const std::string& key) {
    wrote_any = true;
    if (!pk_covered && has_key) {
      RETURN_IF_FAIL(pk_tracker.Record(key, pos, &pk_charge));
    }
    RETURN_IF_FAIL(UpdateSelf(nullptr, row));
    ++insertion_count;
    return EmitReturning(row);
  }

  Status PrepareRowInsert(const Row& r, bool check_pk, const std::string& key,
                          StatusOr<RowPosition>* out) {
    if (check_pk) {
      RETURN_IF_FAIL(CheckPkFree(r, key));
    }
    RETURN_IF_FAIL(CheckChild(r));
    *out = target->Insert(*txn, r);
    return Status::kSuccess;
  }

  Status InsertDefaultRow(const Row& r, bool has_k, const std::string& k,
                          std::optional<Status> pre_fk) {
    if (has_k) {
      RETURN_IF_FAIL(CheckPkFree(r, k));
    }
    RETURN_IF_FAIL(pre_fk.has_value() ? *pre_fk : CheckChild(r));
    StatusOr<RowPosition> inserted = target->Insert(*txn, r);
    if (inserted.GetStatus() != Status::kSuccess) {
      return FormatInsertFailure(*target, inserted.GetStatus());
    }
    return FinishInserted(r, inserted.Value(), has_k, k);
  }

  StatusOr<bool> ShouldRetryOtherConflict(const Row& row, const Status& fail,
                                          int attempt) const {
    ASSIGN_OR_RETURN(
        bool, other,
        HasNonTargetUniqueConflict(*target, *txn, non_target_unique, row));
    if (!other && attempt < 64) {
      return true;
    }
    return FormatInsertFailure(*target, fail);
  }

  StatusOr<std::optional<RowPosition>> FindConflictPos(UniqueKeyTracker& tr,
                                                       const Row& r) const {
    if (tr.unique_index == nullptr || !tr.HasKeyColumns(r)) {
      return std::optional<RowPosition>(std::nullopt);
    }
    return target->FindLatestUniqueConflict(*txn, *tr.unique_index, r);
  }

  Status UpdateKeyTrackerPos(UniqueKeyTracker& tr, const std::string& old_key,
                             const Row& updated, RowPosition old_pos,
                             RowPosition new_pos) {
    if (tr.HasKeyColumns(updated)) {
      const std::string ukey = tr.RowKey(updated);
      if (ukey != old_key) {
        tr.Erase(old_key);
        return tr.Record(ukey, new_pos, &pk_charge);
      }
      if (new_pos != old_pos) {
        return tr.Record(old_key, new_pos, &pk_charge);
      }
      return Status::kSuccess;
    }
    tr.Erase(old_key);
    return Status::kSuccess;
  }

  Status ExecDoNothing(const Row& r, bool has_key, const std::string& key) {
    for (int attempt = 0;; ++attempt) {
      for (UniqueKeyTracker& tr : conflict_trackers) {
        if (!tr.HasKeyColumns(r)) {
          continue;
        }
        std::optional<RowPosition> found;
        RETURN_IF_FAIL(
            tr.Lookup(*target, *txn, r, tr.RowKey(r), &pk_charge, &found));
        if (found.has_value()) {
          return Status::kSuccess;
        }
      }
      StatusOr<RowPosition> inserted(Status::kSuccess);
      RETURN_IF_FAIL(
          PrepareRowInsert(r, !pk_covered && has_key, key, &inserted));
      if (inserted.GetStatus() != Status::kSuccess) {
        const Status fail = inserted.GetStatus();
        if (fail.GetCode() == StatusCode::kDuplicates) {
          for (UniqueKeyTracker& tr : conflict_trackers) {
            ASSIGN_OR_RETURN(std::optional<RowPosition>, latest,
                             FindConflictPos(tr, r));
            if (latest.has_value()) {
              return tr.Record(tr.RowKey(r), *latest, &pk_charge);
            }
          }
          ASSIGN_OR_RETURN(bool, retry,
                           ShouldRetryOtherConflict(r, fail, attempt));
          if (retry) {
            continue;
          }
        }
        return FormatInsertFailure(*target, fail);
      }
      for (UniqueKeyTracker& tr : conflict_trackers) {
        if (tr.HasKeyColumns(r)) {
          RETURN_IF_FAIL(tr.Record(tr.RowKey(r), inserted.Value(), &pk_charge));
        }
      }
      return FinishInserted(r, inserted.Value(), has_key, key);
    }
  }

  Status ExecDoUpdate(const Row& r, bool has_key, const std::string& key) {
    UniqueKeyTracker& tr = conflict_trackers.front();
    const bool has_ck = tr.HasKeyColumns(r);
    const std::string ckey = has_ck ? tr.RowKey(r) : std::string();
    std::optional<RowPosition> found_pos;
    if (has_ck) {
      RETURN_IF_FAIL(tr.Lookup(*target, *txn, r, ckey, &pk_charge, &found_pos));
    }
    for (int attempt = 0;; ++attempt) {
      if (found_pos.has_value()) {
        if (on_conflict.eval_ctx == nullptr) {
          return Err(SC::kInvalidArgument,
                     "ON CONFLICT DO UPDATE requires an evaluation context");
        }
        const RowPosition pos = *found_pos;
        auto reset_stale = [&]() {
          if (attempt >= 64) {
            return false;
          }
          if (has_ck) {
            tr.Erase(ckey);
          }
          found_pos.reset();
          return true;
        };
        ScopedWriteIntent intent;
        RETURN_IF_FAIL(intent.Acquire(*txn, pos));
        StatusOr<Row> existing = target->Read(*txn, pos, /*resolve_head=*/true);
        if (!existing.HasValue()) {
          if (existing.GetStatus() == Status::kNotExists && reset_stale()) {
            continue;
          }
          return existing.GetStatus();
        }
        const Row old_row = existing.MoveValue();
        if (has_ck &&
            (!tr.HasKeyColumns(old_row) || tr.RowKey(old_row) != ckey)) {
          if (reset_stale()) {
            continue;
          }
          return Err(SC::kConflicts,
                     "ON CONFLICT DO UPDATE target row changed concurrently");
        }
        Row updated;
        bool skipped = false;
        RETURN_IF_FAIL(ApplyOnConflictUpdates(
            target->GetSchema(), on_conflict, target_qual_schema,
            excluded_qual_schema, old_row, r, &updated, &skipped));
        if (skipped) {
          return Status::kSuccess;
        }
        RETURN_IF_FAIL(CheckChild(updated));
        std::string old_pk, new_pk;
        if (!pk_covered && pk_tracker.HasKeyColumns(old_row) &&
            pk_tracker.HasKeyColumns(updated)) {
          old_pk = pk_tracker.RowKey(old_row);
          new_pk = pk_tracker.RowKey(updated);
          if (old_pk != new_pk) {
            std::optional<RowPosition> dup_pos;
            RETURN_IF_FAIL(pk_tracker.Lookup(*target, *txn, updated, new_pk,
                                             &pk_charge, &dup_pos));
            if (dup_pos.has_value()) {
              return Err(SC::kDuplicates,
                         "ON CONFLICT DO UPDATE duplicate primary key (" +
                             new_pk + ")");
            }
          }
        }
        StatusOr<RowPosition> upd_pos = target->Update(*txn, pos, updated);
        if (!upd_pos.HasValue()) {
          return FormatInsertFailure(*target, upd_pos.GetStatus());
        }
        intent.Commit();
        const RowPosition fpos = upd_pos.Value();
        RETURN_IF_FAIL(UpdateKeyTrackerPos(tr, ckey, updated, pos, fpos));
        if (!pk_covered) {
          RETURN_IF_FAIL(
              UpdateKeyTrackerPos(pk_tracker, old_pk, updated, pos, fpos));
        }
        wrote_any = true;
        if (has_self_ref_fk) {
          RETURN_IF_FAIL(UpdateSelf(&old_row, updated));
        }
        ++insertion_count;
        return EmitReturning(updated);
      }
      StatusOr<RowPosition> inserted(Status::kSuccess);
      RETURN_IF_FAIL(
          PrepareRowInsert(r, !pk_covered && has_key, key, &inserted));
      if (inserted.GetStatus() != Status::kSuccess) {
        const Status fail = inserted.GetStatus();
        if (fail.GetCode() == SC::kDuplicates && has_ck) {
          ASSIGN_OR_RETURN(std::optional<RowPosition>, latest,
                           FindConflictPos(tr, r));
          if (latest.has_value()) {
            if (attempt < 64) {
              found_pos = *latest;
              RETURN_IF_FAIL(tr.Record(ckey, *found_pos, &pk_charge));
              continue;
            }
            return Err(SC::kConflicts,
                       "ON CONFLICT DO UPDATE exceeded concurrent retry limit");
          }
          ASSIGN_OR_RETURN(bool, retry,
                           ShouldRetryOtherConflict(r, fail, attempt));
          if (retry) {
            continue;
          }
        }
        return FormatInsertFailure(*target, fail);
      }
      if (has_ck) {
        RETURN_IF_FAIL(tr.Record(ckey, inserted.Value(), &pk_charge));
      }
      return FinishInserted(r, inserted.Value(), has_key, key);
    }
  }

  Status ProcessRow(const Row& r) {
    RETURN_IF_FAIL(CheckTimeoutStep(&step_count, *txn));
    const bool has_key = pk_tracker.HasKeyColumns(r);
    const std::string key = has_key ? pk_tracker.RowKey(r) : std::string();
    if (has_on_conflict) {
      return on_conflict.action == OnConflictExecAction::kDoNothing
                 ? ExecDoNothing(r, has_key, key)
                 : ExecDoUpdate(r, has_key, key);
    }
    if (mode == InsertExecutionMode::kDefault) {
      return InsertDefaultRow(r, has_key, key, std::nullopt);
    }
    std::optional<RowPosition> existing_pos;
    if (has_key) {
      RETURN_IF_FAIL(
          pk_tracker.Lookup(*target, *txn, r, key, &pk_charge, &existing_pos));
    }
    if (existing_pos.has_value()) {
      if (mode == InsertExecutionMode::kIgnore) {
        return Status::kSuccess;
      }
      const RowPosition pos = *existing_pos;
      const bool is_replace = (mode == InsertExecutionMode::kReplace);
      if (is_replace) {
        RETURN_IF_FAIL(CheckChild(r));
      }
      ScopedWriteIntent intent;
      RETURN_IF_FAIL(intent.Acquire(*txn, pos));
      Row old_row;
      if (!is_replace || has_self_ref_fk) {
        ASSIGN_OR_RETURN(Row, existing,
                         target->Read(*txn, pos, /*resolve_head=*/true));
        old_row = std::move(existing);
      }
      ASSIGN_OR_RETURN(Row, updated,
                       ApplyUpsertColumns(mode, upsert_offsets, old_row, r));
      if (!is_replace) {
        RETURN_IF_FAIL(CheckChild(updated));
      }
      if (const Status failure = target->Update(*txn, pos, updated).GetStatus();
          failure != Status::kSuccess) {
        return FormatInsertFailure(*target, failure);
      }
      intent.Commit();
      wrote_any = true;
      if (has_self_ref_fk) {
        RETURN_IF_FAIL(UpdateSelf(&old_row, updated));
      }
      if (!has_key || !batch_keys.contains(key)) {
        ++insertion_count;
        RETURN_IF_FAIL(RecordBatchKey(key));
      }
      return EmitReturning(updated);
    }
    RETURN_IF_FAIL(CheckChild(r));
    StatusOr<RowPosition> inserted = target->Insert(*txn, r);
    if (inserted.GetStatus() != Status::kSuccess) {
      return FormatInsertFailure(*target, inserted.GetStatus());
    }
    if (has_key) {
      RETURN_IF_FAIL(RecordBatchKey(key));
    }
    return FinishInserted(r, inserted.Value(), has_key, key);
  }

  Status Run() {
    if (enforce_pk) {
      key_offsets.push_back(0);
    } else {
      const Schema& s = target->GetSchema();
      for (size_t i = 0; i < s.ColumnCount(); ++i) {
        if (s.GetColumn(i).GetConstraint().ctype == Constraint::kPrimaryKey) {
          key_offsets.push_back(i);
        }
      }
    }
    if (mode != InsertExecutionMode::kDefault && key_offsets.empty()) {
      return Err(SC::kInvalidArgument,
                 "INSERT conflict clause is not allowed because the table does "
                 "not have a primary key");
    }
    pk_tracker.key_offsets = key_offsets;
    pk_tracker.is_primary_key = true;
    pk_tracker.index = FindFastUniqueIndex(*target, *txn, key_offsets);
    track_batch_keys = mode == InsertExecutionMode::kUpsert ||
                       mode == InsertExecutionMode::kReplace;
    if (!key_offsets.empty() && (pk_tracker.index == nullptr ||
                                 (!ref_checks.empty() && track_batch_keys))) {
      RETURN_IF_FAIL(
          pk_tracker.EnsureFullTableScanned(*target, *txn, &pk_charge));
    }
    target_name = std::string(target->GetSchema().Name());
    fk_counts.reserve(fk_checks.size());
    for (const ForeignKeyCheck& c : fk_checks) {
      const auto poffs = EffectiveFkOffsets(c.parent_offset, c.parent_offsets);
      ASSIGN_OR_RETURN(
          ForeignKeyCounts, fc,
          IsSelf(c.parent)
              ? BuildForeignKeyCounts(*c.parent, *txn, poffs)
              : BuildForeignKeyLookup(*c.parent, *txn, poffs, true));
      fk_counts.push_back(std::move(fc));
    }
    has_self_ref_fk = std::ranges::any_of(
        fk_checks, [&](const ForeignKeyCheck& c) { return IsSelf(c.parent); });
    if (!ref_checks.empty() && track_batch_keys) {
      RETURN_IF_FAIL(RunUpsertReverseFkSim());
    }
    has_on_conflict = on_conflict.action != OnConflictExecAction::kNone;
    if (on_conflict.action == OnConflictExecAction::kDoUpdate ||
        !returning_projs.empty()) {
      target_qual_schema = relational_detail::QualifySchema(
          target->GetSchema(), target->GetSchema().Name());
    }
    if (on_conflict.action == OnConflictExecAction::kDoUpdate) {
      excluded_qual_schema =
          relational_detail::QualifySchema(target->GetSchema(), "excluded");
    }
    if (has_on_conflict) {
      RETURN_IF_FAIL(InitOnConflictTrackers());
    }
    if (!ref_checks.empty() &&
        on_conflict.action == OnConflictExecAction::kDoUpdate &&
        !conflict_trackers.empty()) {
      RETURN_IF_FAIL(RunDoUpdateReverseFkSim());
    }
    if (use_mat_rows) {
      for (const Row& r : mat_rows) {
        RETURN_IF_FAIL(ProcessRow(r));
      }
    } else {
      const bool allow_par = mode == InsertExecutionMode::kDefault &&
                             !has_on_conflict && !has_self_ref_fk &&
                             returning_projs.empty() &&
                             check_constraints.empty();
      const bool par_fk =
          !fk_checks.empty() && check_constraints.empty() &&
          std::ranges::all_of(fk_counts, [](const ForeignKeyCounts& fc) {
            return fc.IsThreadSafeReadOnly();
          });
      DataChunk src_batch;
      while (src->NextBatch(&src_batch) != 0) {
        const size_t n = src_batch.Size();
        const size_t workers =
            allow_par && n >= 512 && (!key_offsets.empty() || par_fk)
                ? ParallelWorkerCount((n + 255) / 256)
                : 1;
        struct PreparedRange {
          QueryMemoryCharge charge;
          size_t end{};
          Status last_fk{Status::kSuccess};
        };
        const size_t key_count = key_offsets.empty() ? 0 : n;
        QueryMemoryCharge scratch;
        if (workers > 1 && scratch.TryAdd(workers * sizeof(PreparedRange) +
                                          key_count * sizeof(std::string))) {
          std::vector<PreparedRange> ranges(workers);
          std::vector<std::string> keys(key_count);
          RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
            auto& part = ranges[w];
            const size_t end = (n * (w + 1)) / workers;
            size_t available = 0;
            part.end = (n * w) / workers;
            for (size_t i = part.end; i < end; ++i) {
              const KeyColumns row{src_batch, src_batch.MapRowIndex(i)};
              if (pk_tracker.HasKeyColumns(row)) {
                auto key = pk_tracker.RowKey(row);
                const size_t need = key.capacity() + 1;
                if (need > available) {
                  const size_t refill = std::max(need, part.charge.Bytes());
                  if (!part.charge.TryAdd(refill)) break;
                  available += refill;
                }
                available -= need;
                keys[i] = std::move(key);
              }
              part.end = i + 1;
              if (par_fk) {
                part.last_fk = CheckChildRowFk(target, target_name, fk_checks,
                                               fk_counts, row);
                if (!part.last_fk.ok()) break;
              }
            }
          }));
          // Only the writer observes errors, in input order and after PK
          // lookup. A denied key reservation leaves a serial suffix.
          for (size_t w = 0; w < workers; ++w) {
            auto& part = ranges[w];
            const size_t end = (n * (w + 1)) / workers;
            for (size_t i = (n * w) / workers; i < end; ++i) {
              if (i >= part.end) {
                RETURN_IF_FAIL(ProcessRow(src_batch.RowAt(i)));
                continue;
              }
              RETURN_IF_FAIL(CheckTimeoutStep(&step_count, *txn));
              const Row row = src_batch.RowAt(i);
              std::optional<Status> fk;
              if (par_fk)
                fk = i + 1 == part.end ? part.last_fk : Status::kSuccess;
              const std::string empty;
              RETURN_IF_FAIL(
                  InsertDefaultRow(row, pk_tracker.HasKeyColumns(row),
                                   keys.empty() ? empty : keys[i], fk));
            }
          }
          continue;
        }
        for (size_t i = 0; i < n; ++i) {
          RETURN_IF_FAIL(ProcessRow(src_batch.RowAt(i)));
        }
      }
      RETURN_IF_FAIL(src->GetStatus());
    }
    if (assert_rows_modified >= 0 && insertion_count != assert_rows_modified) {
      return Err(SC::kInvalidArgument,
                 "ASSERT_ROWS_MODIFIED was specified with " +
                     std::to_string(assert_rows_modified) + " rows, but " +
                     std::to_string(insertion_count) + " rows were modified");
    }
    return Status::kSuccess;
  }
};

}  // namespace

bool Insert::Execute(Row* dst, RowPosition* rp) {
  if (finished_ || GetStatus() != Status::kSuccess) {
    return false;
  }
  InsertRunner runner(target_, txn_, src_.get(), mode_, enforce_primary_key_,
                      assert_rows_modified_, fk_checks_, ref_checks_,
                      upsert_offsets_, on_conflict_, returning_projections_,
                      check_constraints_, returning_rows_);
  if (const Status st = runner.Run(); st != Status::kSuccess) {
    if (runner.wrote_any) {
      txn_->MarkFailed();
    }
    return FailWith(st);
  }
  if (runner.insertion_count > 0) {
    target_->AddPendingColumnarRows(
        static_cast<uint64_t>(runner.insertion_count));
  }
  *dst = Row({Value("Insert Rows"), Value(runner.insertion_count)});
  if (rp != nullptr) {
    *rp = RowPosition();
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
    const size_t emit_count =
        std::min(returning_rows_.size() - returning_cursor_, max_rows);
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
