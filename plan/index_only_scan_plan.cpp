/**
 * Copyright 2023 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#include "index_only_scan_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "database/transaction_context.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "index/index.hpp"
#include "index/index_schema.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

// memcomparable NaN sorts above every DOUBLE, while ORDER BY sorts it first.
// Without a finite upper bound the index byte order cannot prove ORDER BY.
bool DoubleKeyOrderIsSound(const Table& table, const Index& index,
                           const TableStatistics& stats,
                           const std::vector<Value>& begin_key,
                           const std::vector<Value>& end_key,
                           std::span<const ColumnName> provided_order) {
  if (provided_order.empty() || index.sc_.key_.empty()) {
    return true;
  }
  // A lexicographic upper bound does not exclude NaN from a later
  // component for every earlier component. Keep the sort in that case.
  for (const ColumnName& name : provided_order.subspan(1)) {
    const auto key = std::ranges::find_if(index.sc_.key_, [&](slot_t column) {
      return table.GetSchema().GetColumn(column).Name() == name;
    });
    if (key == index.sc_.key_.end() ||
        table.GetSchema().GetColumn(*key).Type() == ValueType::kDouble) {
      return false;
    }
  }
  size_t key_pos = index.sc_.key_.size();
  for (size_t k = 0; k < index.sc_.key_.size(); ++k) {
    if (table.GetSchema().GetColumn(index.sc_.key_[k]).Name() ==
        provided_order.front()) {
      key_pos = k;
      break;
    }
  }
  if (key_pos == index.sc_.key_.size() ||
      table.GetSchema().GetColumn(index.sc_.key_[key_pos]).Type() !=
          ValueType::kDouble) {
    return key_pos != index.sc_.key_.size();
  }
  bool prefix_equality_pinned = true;
  for (size_t k = 0; k < key_pos; ++k) {
    if (k >= begin_key.size() || k >= end_key.size() || begin_key[k].IsNull() ||
        begin_key[k] != end_key[k] ||
        (begin_key[k].type == ValueType::kDouble &&
         std::isnan(begin_key[k].value.double_value))) {
      prefix_equality_pinned = false;
      break;
    }
  }
  if (prefix_equality_pinned && end_key.size() > key_pos &&
      end_key[key_pos].type == ValueType::kDouble &&
      std::isfinite(end_key[key_pos].value.double_value)) {
    return true;
  }
  // ANALYZE ranks NaN first; a finite lowest boundary proves absence.
  // (An open-ended seek key must not short-circuit this proof.)
  // `stats` is projected by IndexOnlyStats into index-output order
  // (index.sc_.key_[0..k-1] followed by deduplicated include_ columns), so
  // key_pos indexes the key column directly rather than its table slot.
  if (key_pos >= stats.Columns()) {
    return false;
  }
  const ColumnStats& col = stats.Column(key_pos);
  if (col.Unmeasured()) {
    return false;
  }
  if (col.NonNullCount() == 0) {
    return true;
  }
  const auto& lowest = col.LowestValues();
  return !lowest.empty() && lowest.front().value.type == ValueType::kDouble &&
         std::isfinite(lowest.front().value.value.double_value);
}

// Binary VARCHAR ORDER BY ranks compliance ENUM spellings by EnumRank when
// compliance ENUM ordering is registered, while memcomparable index keys store
// raw bytes. Without seek bounds that exclude that ENUM band, index byte order
// cannot prove ORDER BY compatibility.
bool VarCharKeyOrderIsSound(const Table& table, const Index& index,
                            const std::vector<Value>& begin_key,
                            const std::vector<Value>& end_key,
                            std::span<const ColumnName> provided_order) {
  if (provided_order.empty() || index.sc_.key_.empty()) {
    return true;
  }
  const auto is_binary_varchar = [&](size_t k) {
    const Column& col = table.GetSchema().GetColumn(index.sc_.key_[k]);
    return col.Type() == ValueType::kVarChar && !col.IsInterval() &&
           col.GetCollation() !=
               static_cast<uint8_t>(Collation::kCaseInsensitive) &&
           index.sc_.KeyCollation(k) != Collation::kCaseInsensitive;
  };
  for (const ColumnName& name : provided_order.subspan(1)) {
    size_t pos = index.sc_.key_.size();
    for (size_t k = 0; k < index.sc_.key_.size(); ++k) {
      if (table.GetSchema().GetColumn(index.sc_.key_[k]).Name() == name) {
        pos = k;
        break;
      }
    }
    if (pos == index.sc_.key_.size() ||
        (HasComplianceEnumRanks() && is_binary_varchar(pos))) {
      return false;
    }
  }
  size_t key_pos = index.sc_.key_.size();
  for (size_t k = 0; k < index.sc_.key_.size(); ++k) {
    if (table.GetSchema().GetColumn(index.sc_.key_[k]).Name() ==
        provided_order.front()) {
      key_pos = k;
      break;
    }
  }
  if (key_pos == index.sc_.key_.size()) {
    return false;
  }
  if (!HasComplianceEnumRanks() || !is_binary_varchar(key_pos)) {
    return true;
  }
  for (size_t k = 0; k < key_pos; ++k) {
    if (k >= begin_key.size() || k >= end_key.size() || begin_key[k].IsNull() ||
        begin_key[k] != end_key[k] ||
        (begin_key[k].type == ValueType::kDouble &&
         std::isnan(begin_key[k].value.double_value))) {
      return false;
    }
  }
  const bool has_lower = begin_key.size() > key_pos &&
                         begin_key[key_pos].type == ValueType::kVarChar &&
                         !begin_key[key_pos].IsInterval();
  const bool has_upper = end_key.size() > key_pos &&
                         end_key[key_pos].type == ValueType::kVarChar &&
                         !end_key[key_pos].IsInterval();
  return !VarCharBandMayContainComplianceEnum(
      has_lower ? begin_key[key_pos].AsStringView() : std::string_view{},
      has_lower,
      has_upper ? end_key[key_pos].AsStringView() : std::string_view{},
      has_upper);
}

bool OrderMatches(const std::vector<ColumnName>& provided, bool scan_ascending,
                  const std::vector<Expression>& expressions,
                  const std::vector<bool>& ascending,
                  const std::vector<std::optional<bool>>& nulls_first,
                  std::string_view scan_relation) {
  if (provided.empty() || expressions.empty() ||
      expressions.size() != ascending.size() ||
      expressions.size() > provided.size()) {
    return false;
  }
  for (size_t i = 0; i < expressions.size(); ++i) {
    // Index keys use memcomparable byte order with NULL encoded smallest.
    const bool requested = i < nulls_first.size()
                               ? nulls_first[i].value_or(ascending[i])
                               : ascending[i];
    if (requested != scan_ascending) {
      return false;
    }
    // NULL placement alone does not determine the value direction: a
    // memcomparable forward scan yields NULLS FIRST + ascending values, while
    // a reverse scan yields descending values + NULLS LAST.  An explicit
    // `ASC NULLS LAST` therefore matches a reverse scan's NULL position but
    // not its value order; likewise `DESC NULLS FIRST` cannot be served by a
    // forward scan.  IndexScanPlan::OrderMatches re-checks this as well.
    if (ascending[i] != scan_ascending) {
      return false;
    }
    if (!expressions[i] || expressions[i]->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& requested_column =
        expressions[i]->AsColumnValue().GetColumnName();
    if (requested_column.name != provided[i].name) {
      return false;
    }
    // Same qualifier contract as IndexScanPlan::OrderMatches: an
    // unqualified provided name belongs to the scanned relation, so a
    // request qualified with any other relation must not match on the bare
    // name alone.
    const std::string_view provided_relation =
        provided[i].schema.empty() ? scan_relation
                                   : std::string_view(provided[i].schema);
    if (!requested_column.schema.empty() &&
        requested_column.schema != provided_relation) {
      return false;
    }
  }
  return true;
}

TableStatistics IndexRangeStats(const TableStatistics& source,
                                const Index& index,
                                const std::vector<Value>& begin_key,
                                const std::vector<Value>& end_key) {
  TableStatistics result = source;
  size_t equality_rows = result.Rows();
  size_t equality_keys = 0;
  const size_t key_count = std::max(begin_key.size(), end_key.size());
  for (size_t i = 0; i < key_count; ++i) {
    if (i >= index.sc_.key_.size()) {
      break;
    }
    const Value lower = i < begin_key.size() ? begin_key[i] : Value();
    const Value upper = i < end_key.size() ? end_key[i] : Value();
    result =
        result.TransformBy(static_cast<int>(index.sc_.key_[i]), lower, upper);
    if (!lower.IsNull() && !upper.IsNull() && lower == upper) {
      equality_rows = result.Rows();
      ++equality_keys;
    }
  }
  // Correlation damping applies only after an equality prefix. Mirror
  // IndexRangeStats: a deeper range key may round above the equality anchor,
  // in which case cap it at the anchor so the estimate stays monotone in
  // transform order (and the damping subtraction can never underflow).
  if (equality_keys != 0) {
    if (result.Rows() < equality_rows) {
      const size_t difference = equality_rows - result.Rows();
      const size_t estimate =
          equality_rows - (difference / 2) - (difference % 2);
      result = result.ScaleCardinality(estimate);
    } else if (result.Rows() > equality_rows) {
      result = result.ScaleCardinality(equality_rows);
    }
  }
  return result;
}

TableStatistics IndexOnlyStats(const TableStatistics& source,
                               const Schema& table_schema, const Index& index) {
  std::vector<ColumnStats> columns;
  columns.reserve(index.sc_.key_.size() + index.sc_.include_.size());
  for (const slot_t slot : index.sc_.key_) {
    if (slot < table_schema.ColumnCount() && slot < source.Columns()) {
      columns.push_back(source.Column(slot));
    } else if (slot < table_schema.ColumnCount()) {
      columns.emplace_back(table_schema.GetColumn(slot).Type());
    } else {
      columns.emplace_back(ValueType::kNull);
    }
  }
  for (const slot_t slot : index.sc_.include_) {
    // Match OutputSchema(): a slot present in both key_ and include_ appears
    // only once so stats_ stays 1:1 with output_schema_.
    if (std::ranges::find(index.sc_.key_, slot) != index.sc_.key_.end()) {
      continue;
    }
    if (slot < table_schema.ColumnCount() && slot < source.Columns()) {
      columns.push_back(source.Column(slot));
    } else if (slot < table_schema.ColumnCount()) {
      columns.emplace_back(table_schema.GetColumn(slot).Type());
    } else {
      columns.emplace_back(ValueType::kNull);
    }
  }
  TableStatistics result(Schema("", {}));
  result.Assign(source.Rows(), std::move(columns));
  return result;
}

bool IsUniquePointLookup(const Index& index,
                         const std::vector<Value>& begin_key,
                         const std::vector<Value>& end_key) {
  return index.IsUnique() && !begin_key.empty() && begin_key == end_key &&
         begin_key.size() == index.sc_.key_.size();
}

}  // namespace

IndexOnlyScanPlan::IndexOnlyScanPlan(const Table& table, const Index& index,
                                     const TableStatistics& ts,
                                     std::vector<Value> begin_key,
                                     std::vector<Value> end_key, bool ascending,
                                     Expression where,
                                     std::vector<ColumnName> provided_order)
    : table_(table),
      index_(index),
      stats_(
          IndexOnlyStats(begin_key.empty() && end_key.empty()
                             ? ts
                             : IndexRangeStats(ts, index, begin_key, end_key),
                         table.GetSchema(), index)),
      begin_key_(std::move(begin_key)),
      end_key_(std::move(end_key)),
      ascending_(ascending),
      where_(std::move(where)),
      output_schema_(OutputSchema()),
      provided_order_(std::move(provided_order)) {
  if (IsUniquePointLookup(index_, begin_key_, end_key_)) {
    stats_ = stats_.ScaleCardinality(1);
  }
}

Schema IndexOnlyScanPlan::OutputSchema() const {
  const Schema& table_schema = table_.GetSchema();
  std::vector<Column> cols;
  cols.reserve(index_.sc_.key_.size() + index_.sc_.include_.size());
  for (const auto& key : index_.sc_.key_) {
    if (key < table_schema.ColumnCount()) {
      cols.push_back(table_schema.GetColumn(key));
    }
  }
  for (const auto& included : index_.sc_.include_) {
    if (included >= table_schema.ColumnCount()) {
      continue;
    }
    // A slot present in both key_ and include_ must appear only once.
    bool duplicate = false;
    for (const auto& key : index_.sc_.key_) {
      if (key == included) {
        duplicate = true;
        break;
      }
    }
    if (!duplicate) {
      cols.push_back(table_schema.GetColumn(included));
    }
  }
  return {"", std::move(cols)};
}

// EmitExecutor lives in the relational factory
// (executor/relational_factory.cpp).

size_t IndexOnlyScanPlan::AccessRowCount() const { return EmitRowCount(); }

size_t IndexOnlyScanPlan::EmitRowCount() const {
  if (IsUniquePointLookup(index_, begin_key_, end_key_)) {
    return 1;
  }
  return stats_.Rows();
}

bool IndexOnlyScanPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                    const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool IndexOnlyScanPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.empty() || expressions.size() != ascending.size()) {
    return false;
  }
  size_t skip = 0;
  if (!begin_key_.empty() && !end_key_.empty()) {
    const Schema& table_schema = table_.GetSchema();
    const std::string_view scan_relation = table_schema.Name();
    std::vector<ColumnName> pinned_prefix;
    const size_t max_prefix =
        std::min({index_.sc_.key_.size(), begin_key_.size(), end_key_.size()});
    for (size_t k = 0; k < max_prefix; ++k) {
      if (begin_key_[k].IsNull() || end_key_[k].IsNull() ||
          begin_key_[k] != end_key_[k] ||
          (begin_key_[k].type == ValueType::kDouble &&
           std::isnan(begin_key_[k].value.double_value))) {
        break;
      }
      if (index_.sc_.KeyCollation(k) == Collation::kCaseInsensitive) {
        break;
      }
      const Column& col = table_schema.GetColumn(index_.sc_.key_[k]);
      if (col.Type() == ValueType::kArray || col.Type() == ValueType::kStruct ||
          col.GetCollation() ==
              static_cast<uint8_t>(Collation::kCaseInsensitive)) {
        break;
      }
      pinned_prefix.push_back(col.Name());
    }
    while (skip < expressions.size() && !pinned_prefix.empty()) {
      const Expression& expr = expressions[skip];
      if (!expr || expr->Type() != TypeTag::kColumnValue) {
        break;
      }
      const ColumnName& col = expr->AsColumnValue().GetColumnName();
      const bool matched =
          std::ranges::any_of(pinned_prefix, [&](const ColumnName& pinned) {
            const std::string_view pinned_rel =
                pinned.schema.empty() ? scan_relation
                                      : std::string_view(pinned.schema);
            return col.name == pinned.name &&
                   (col.schema.empty() || col.schema == pinned_rel);
          });
      if (!matched) {
        break;
      }
      ++skip;
    }
    if (skip == expressions.size()) {
      return true;
    }
  }
  const std::vector<Expression> rem_exprs(
      expressions.begin() + static_cast<std::ptrdiff_t>(skip),
      expressions.end());
  const std::vector<bool> rem_asc(
      ascending.begin() + static_cast<std::ptrdiff_t>(skip), ascending.end());
  std::vector<std::optional<bool>> rem_nf;
  if (skip < nulls_first.size()) {
    rem_nf.assign(nulls_first.begin() + static_cast<std::ptrdiff_t>(skip),
                  nulls_first.end());
  }
  if (!OrderMatches(provided_order_, ascending_, rem_exprs, rem_asc, rem_nf,
                    table_.GetSchema().Name()) ||
      !DoubleKeyOrderIsSound(
          table_, index_, stats_, begin_key_, end_key_,
          std::span{provided_order_}.first(rem_exprs.size())) ||
      !VarCharKeyOrderIsSound(
          table_, index_, begin_key_, end_key_,
          std::span{provided_order_}.first(rem_exprs.size()))) {
    return false;
  }
  // ARRAY/STRUCT memcomparable keys are count/name-first whereas ORDER BY is
  // lexicographic.
  for (size_t i = 0; i < rem_exprs.size(); ++i) {
    const int off = table_.GetSchema().Offset(provided_order_[i]);
    if (off >= 0) {
      const ValueType col_type = table_.GetSchema().GetColumn(off).Type();
      if (col_type == ValueType::kArray || col_type == ValueType::kStruct) {
        return false;
      }
    }
  }
  return true;
}

Collation IndexOnlyScanPlan::OrderCollation() const {
  for (const ColumnName& col_name : provided_order_) {
    const int off = table_.GetSchema().Offset(col_name);
    if (off >= 0 &&
        table_.GetSchema().GetColumn(static_cast<size_t>(off)).GetCollation() ==
            static_cast<uint8_t>(Collation::kCaseInsensitive)) {
      return Collation::kCaseInsensitive;
    }
  }
  return Collation::kNone;
}

void IndexOnlyScanPlan::Dump(std::ostream& o, int /*indent*/) const {
  o << "IndexOnlyScan: " << table_.GetSchema().Name() << " with " << index_
    << " (estimated rows: " << AccessRowCount() << ")";
}

std::string IndexOnlyScanPlan::ToString() const {
  return "IndexOnlyScan: " + std::string(table_.GetSchema().Name()) + " with " +
         index_.sc_.name_ +
         " (estimated rows: " + std::to_string(AccessRowCount()) + ")";
}

bool IndexOnlyScanPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(where_);
}

bool IndexOnlyScanPlan::InstallParameterSlots(
    const std::vector<Value>& /*parameters*/, size_t* /*cursor*/,
    std::vector<Expression>* slots) {
  return CollectParameterSlots(&where_, slots);
}

}  // namespace tinylamb
