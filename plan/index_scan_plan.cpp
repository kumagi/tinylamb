/**
 * Copyright 2023 KUMAZAKI Hiroki
 * Licensed under the Apache License, Version 2.0.
 */

#include "index_scan_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "database/transaction_context.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "index/index.hpp"
#include "plan/index_skip_scan_plan.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

bool IntConstant(const Expression& expression, int64_t* value) {
  if (!expression || expression->Type() != TypeTag::kConstantValue) {
    return false;
  }
  const Value constant = expression->AsConstantValue().GetValue();
  if (constant.type != ValueType::kInt64) {
    return false;
  }
  *value = constant.value.int_value;
  return true;
}

bool AffineColumn(const Expression& expression, const ColumnName& target,
                  int64_t* multiplier) {  // NOLINT(misc-no-recursion)
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& column = expression->AsColumnValue().GetColumnName();
    if (multiplier != nullptr) {
      *multiplier = 1;  // bare column leaves the affine multiplier at 1
    }
    return !(column.name != target.name || column.schema != target.schema);
  }
  if (expression->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const auto& binary = expression->AsBinaryExpression();
  int64_t constant = 0;
  // `k + c` / `k - c` would need an overflow-proof ordered mapping. The
  // constant used to be read and discarded, so a wrapped value could be
  // treated as still index-ordered; decline the shortcut and keep the sort.
  if (binary.Op() == BinaryOperation::kAdd ||
      binary.Op() == BinaryOperation::kSubtract) {
    return false;
  }
  if (binary.Op() == BinaryOperation::kMultiply &&
      IntConstant(binary.Right(), &constant)) {
    if (!AffineColumn(binary.Left(), target, multiplier)) {
      return false;
    }
    return !__builtin_mul_overflow(*multiplier, constant, multiplier);
  }
  return false;
}

bool OrderMatches(const std::vector<ColumnName>& provided, bool scan_ascending,
                  const std::vector<Expression>& expressions,
                  const std::vector<bool>& ascending,
                  const std::vector<std::optional<bool>>& nulls_first,
                  const Schema& schema) {
  const std::string_view scan_relation = schema.Name();
  if (provided.empty() || expressions.empty() ||
      expressions.size() != ascending.size() ||
      expressions.size() > provided.size()) {
    return false;
  }
  for (size_t i = 0; i < expressions.size(); ++i) {
    if (expressions[i] == nullptr) {
      return false;
    }
    // Index keys use memcomparable byte order with NULL encoded smallest, so
    // a forward scan yields NULLS FIRST and a reverse scan NULLS LAST
    // (affine post-projection moves values but not the NULL position).
    const bool requested = i < nulls_first.size()
                               ? nulls_first[i].value_or(ascending[i])
                               : ascending[i];
    if (requested != scan_ascending) {
      return false;
    }
    if (expressions[i]->Type() == TypeTag::kColumnValue) {
      const ColumnName& column =
          expressions[i]->AsColumnValue().GetColumnName();
      // `provided[i]` names a column of the scanned table; when it is
      // unqualified the scan's own relation is implied. A request naming a
      // different relation's column with the same bare name is *not* in
      // index order, even though the names match. An unqualified request is
      // resolved to the scanned table, so only reject when the request names
      // a relation and it is not the provided (or implied scan) relation.
      const std::string_view provided_relation =
          provided[i].schema.empty() ? scan_relation
                                     : std::string_view(provided[i].schema);
      if (column.name != provided[i].name ||
          (!column.schema.empty() && column.schema != provided_relation) ||
          ascending[i] != scan_ascending) {
        return false;
      }
      continue;
    }
    // A pure scaling expression (`k * c`) with a non-zero right-hand integer
    // constant multiplier preserves index order (or reverses it when negative),
    // but only when the underlying column is numeric (STRING/DATE/etc. fail
    // multiplication at evaluation time and must not elide the sort).
    // Unary negation (`-k`) and additive offsets (`k + c` / `k - c`) are
    // rejected in AffineColumn (the latter because signed overflow can wrap
    // and break order).
    const int col_offset = schema.Offset(provided[i]);
    if (col_offset < 0) {
      return false;
    }
    const ValueType col_type = schema.GetColumn(col_offset).Type();
    if (col_type != ValueType::kInt64 && col_type != ValueType::kDouble) {
      return false;
    }
    int64_t multiplier = 1;
    if (!AffineColumn(expressions[i], provided[i], &multiplier) ||
        multiplier == 0) {
      return false;
    }
    // Integer multiplication (`k * c` for c != 1, including `k * -1` on
    // INT64_MIN) can raise an overflow error at evaluation time; eliding the
    // sort would suppress that error.
    if (col_type == ValueType::kInt64 && multiplier != 1) {
      return false;
    }
    const bool expression_ascending =
        multiplier > 0 ? scan_ascending : !scan_ascending;
    if (ascending[i] != expression_ascending) {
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
    const size_t before_rows = result.Rows();
    result =
        result.TransformBy(static_cast<int>(index.sc_.key_[i]), lower, upper);
    if (lower.IsNull() && !upper.IsNull() &&
        static_cast<size_t>(index.sc_.key_[i]) < source.Columns() &&
        source.Rows() > 0) {
      const ColumnStats& col_stats = source.Column(index.sc_.key_[i]);
      if (!col_stats.Unmeasured() && col_stats.NullCount() > 0) {
        // Memcomparable index keys place NULLs first, so an unbounded-low
        // seek [..upper] also visits NULL entries on this key column.
        const double null_fraction =
            static_cast<double>(col_stats.NullCount()) /
            static_cast<double>(source.Rows());
        const auto null_rows = static_cast<size_t>(
            std::ceil(static_cast<double>(before_rows) * null_fraction));
        const size_t total_rows =
            std::min(before_rows, result.Rows() + null_rows);
        if (total_rows > result.Rows()) {
          result = result.ScaleCardinality(total_rows);
        }
      }
    }
    if (!lower.IsNull() && !upper.IsNull() && lower == upper) {
      equality_rows = result.Rows();
      ++equality_keys;
    }
  }
  // The halfway blend corrects a key AFTER an equality prefix: the prefix
  // already pinned the row count its own NDV implies, and the deeper key's
  // independent-range transform under-counts those rows. A LEADING range key
  // has no such anchor -- blending toward the source row count just halves
  // the range's real selectivity (e.g. a 30% range read as 60%) and wrongly
  // prices the index out against a full scan.
  if (equality_keys != 0) {
    if (result.Rows() < equality_rows) {
      const size_t difference = equality_rows - result.Rows();
      const size_t estimate =
          equality_rows - (difference / 2) - (difference % 2);
      result = result.ScaleCardinality(estimate);
    } else if (result.Rows() > equality_rows) {
      // A range key *after* an equality prefix can round the estimate above
      // its own anchor. Such a range cannot actually match more rows than the
      // pinned prefix, so cap it instead of letting the cost depend on the
      // order the selectivity heuristic visited the keys.
      result = result.ScaleCardinality(equality_rows);
    }
  }
  return result;
}

double PrefixFrequency(const TableStatistics& statistics, const Index& index,
                       const std::vector<Value>& key) {
  if (statistics.Rows() == 0 || key.empty()) {
    return 0.0;
  }
  auto rows = static_cast<double>(statistics.Rows());
  const size_t prefix_size = std::min(key.size(), index.sc_.key_.size());
  for (size_t i = 0; i < prefix_size; ++i) {
    const slot_t slot = index.sc_.key_[i];
    if (slot >= statistics.Columns() || key[i].IsNull()) {
      return 0.0;
    }
    const ColumnStats& column = statistics.Column(slot);
    if (column.NonNullCount() == 0) {
      rows = 0.0;
      break;
    }
    const double frequency = column.EstimateEqual(key[i]);
    const double selectivity =
        frequency / static_cast<double>(column.NonNullCount());
    rows *= std::clamp(selectivity, 0.0, 1.0);
  }
  return std::min(rows, static_cast<double>(statistics.Rows()));
}

size_t PointUnionRows(
    const TableStatistics& statistics, const Index& index,
    const std::vector<std::pair<std::vector<Value>, std::vector<Value>>>&
        ranges) {
  if (statistics.Rows() == 0 || ranges.empty()) {
    return 0;
  }
  // One row per range is only justified for *point* ranges. A full-key range
  // produced by another source may be a genuine interval on a unique index
  // (identity is keyed by the whole key, not by the range width), so fall back
  // to the frequency estimate unless begin == end for every range.
  if (index.IsUnique() &&
      std::ranges::all_of(ranges, [&index](const auto& range) {
        return range.first.size() == index.sc_.key_.size() &&
               range.first == range.second;
      })) {
    return ranges.size();
  }
  double rows = 0.0;
  for (const auto& range : ranges) {
    rows += PrefixFrequency(statistics, index, range.first);
  }
  return static_cast<size_t>(std::ceil(rows));
}

TableStatistics PointUnionStats(
    const TableStatistics& statistics, const Index& index,
    const std::vector<std::pair<std::vector<Value>, std::vector<Value>>>&
        ranges) {
  return statistics.ScaleCardinality(PointUnionRows(statistics, index, ranges));
}

}  // namespace

IndexScanPlan::IndexScanPlan(
    const Table& table, const Index& index, const TableStatistics& ts,
    std::vector<Value> begin_key, std::vector<Value> end_key, bool ascending,
    Expression where, std::vector<ColumnName> provided_order, bool lock_rows,
    bool wait_for_write_intent, size_t limit_hint)
    : table_(table),
      index_(index),
      stats_(begin_key.empty() && end_key.empty()
                 ? ts
                 : IndexRangeStats(ts, index, begin_key, end_key)),
      begin_key_(std::move(begin_key)),
      end_key_(std::move(end_key)),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      limit_hint_(limit_hint),
      where_(std::move(where)),
      provided_order_(std::move(provided_order)) {}

IndexScanPlan::IndexScanPlan(
    const Table& table, const Index& index, const TableStatistics& ts,
    std::vector<std::pair<std::vector<Value>, std::vector<Value>>> ranges,
    bool ascending, Expression where, std::vector<ColumnName> provided_order,
    bool lock_rows, bool wait_for_write_intent)
    : table_(table),
      index_(index),
      stats_(PointUnionStats(ts, index, ranges)),
      begin_key_(),
      end_key_(),
      point_ranges_(std::move(ranges)),
      ascending_(ascending),
      lock_rows_(lock_rows),
      wait_for_write_intent_(wait_for_write_intent),
      where_(std::move(where)),
      provided_order_(std::move(provided_order)) {}

// EmitExecutor lives in the relational factory
// (executor/relational_factory.cpp).

const Schema& IndexScanPlan::GetSchema() const { return table_.GetSchema(); }

size_t IndexScanPlan::AccessRowCount() const { return EmitRowCount(); }

size_t IndexScanPlan::EmitRowCount() const {
  if (!point_ranges_.empty()) {
    if (index_.IsUnique() && begin_key_.empty() &&
        std::ranges::all_of(point_ranges_, [this](const auto& range) {
          return range.first.size() == index_.sc_.key_.size() &&
                 range.first == range.second;
        })) {
      return point_ranges_.size();
    }
    return stats_.Rows();
  }
  if (index_.IsUnique() && begin_key_ == end_key_ &&
      begin_key_.size() == index_.sc_.key_.size()) {
    return 1;
  }
  return stats_.Rows();
}

bool IndexScanPlan::DoubleKeyOrderIsSound() const noexcept {
  if (provided_order_.empty() || index_.sc_.key_.empty()) {
    return true;
  }
  // The NaN-freedom checks below only inspect the FIRST order key. With a
  // composite ORDER BY, a NaN in a later DOUBLE key would break the
  // canonical (NaN-before-numbers) order even when this key is bounded;
  // stay conservative and let the parent keep its Sort.
  if (provided_order_.size() > 1) {
    return false;
  }
  size_t key_pos = index_.sc_.key_.size();
  for (size_t k = 0; k < index_.sc_.key_.size(); ++k) {
    if (table_.GetSchema().GetColumn(index_.sc_.key_[k]).Name() ==
        provided_order_.front()) {
      key_pos = k;
      break;
    }
  }
  if (key_pos == index_.sc_.key_.size()) {
    return false;
  }
  if (table_.GetSchema().GetColumn(index_.sc_.key_[key_pos]).Type() !=
      ValueType::kDouble) {
    return true;
  }
  // A finite upper bound on that key excludes NaN: memcomparable NaN sorts
  // above every finite value and +inf, so an unbounded scan (or a bound that
  // could itself be NaN) must not advertise ORDER BY compatibility.
  const auto finite_bound = [&](const std::vector<Value>& key) {
    return key.size() > key_pos && key[key_pos].type == ValueType::kDouble &&
           std::isfinite(key[key_pos].value.double_value);
  };
  bool prefix_equality_pinned = true;
  for (size_t k = 0; k < key_pos; ++k) {
    if (k >= begin_key_.size() || k >= end_key_.size() ||
        begin_key_[k].IsNull() || begin_key_[k] != end_key_[k] ||
        (begin_key_[k].type == ValueType::kDouble &&
         std::isnan(begin_key_[k].value.double_value))) {
      prefix_equality_pinned = false;
      break;
    }
  }
  if (prefix_equality_pinned && !end_key_.empty() && finite_bound(end_key_)) {
    return true;
  }
  const auto range_pinned = [&](const auto& r) {
    for (size_t k = 0; k < key_pos; ++k) {
      if (k >= r.first.size() || k >= r.second.size() || r.first[k].IsNull() ||
          r.first[k] != r.second[k] ||
          (r.first[k].type == ValueType::kDouble &&
           std::isnan(r.first[k].value.double_value))) {
        return false;
      }
    }
    return finite_bound(r.second);
  };
  if (!point_ranges_.empty() &&
      std::ranges::all_of(point_ranges_, range_pinned)) {
    return true;
  }
  // ANALYZE ranks NaN before every number, so a finite lowest boundary value
  // proves the column has no NaN. TableStatistics is generation-gated, so a
  // later row mutation invalidates the proof with the cached stats.
  // Statistics may be older than a newly added index key column: never prove
  // an order from a column the snapshot does not describe.
  if (static_cast<size_t>(index_.sc_.key_[key_pos]) >= stats_.Columns()) {
    return false;
  }
  const ColumnStats& col = stats_.Column(index_.sc_.key_[key_pos]);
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

bool IndexScanPlan::VarCharKeyOrderIsSound(size_t expr_count) const noexcept {
  if (provided_order_.empty() || index_.sc_.key_.empty() || expr_count == 0) {
    return true;
  }
  const auto is_binary_varchar = [&](size_t k) {
    const Column& col = table_.GetSchema().GetColumn(index_.sc_.key_[k]);
    return col.Type() == ValueType::kVarChar && !col.IsInterval() &&
           col.GetCollation() !=
               static_cast<uint8_t>(Collation::kCaseInsensitive) &&
           index_.sc_.KeyCollation(k) != Collation::kCaseInsensitive;
  };
  const size_t checked = std::min(expr_count, provided_order_.size());
  for (size_t i = 1; i < checked; ++i) {
    size_t pos = index_.sc_.key_.size();
    for (size_t k = 0; k < index_.sc_.key_.size(); ++k) {
      if (table_.GetSchema().GetColumn(index_.sc_.key_[k]).Name() ==
          provided_order_[i]) {
        pos = k;
        break;
      }
    }
    if (pos == index_.sc_.key_.size() ||
        (HasComplianceEnumRanks() && is_binary_varchar(pos))) {
      return false;
    }
  }
  size_t key_pos = index_.sc_.key_.size();
  for (size_t k = 0; k < index_.sc_.key_.size(); ++k) {
    if (table_.GetSchema().GetColumn(index_.sc_.key_[k]).Name() ==
        provided_order_.front()) {
      key_pos = k;
      break;
    }
  }
  if (key_pos == index_.sc_.key_.size()) {
    return false;
  }
  if (!HasComplianceEnumRanks() || !is_binary_varchar(key_pos)) {
    return true;
  }
  const auto range_excludes_enum_band = [&](const std::vector<Value>& begin_k,
                                            const std::vector<Value>& end_k) {
    for (size_t k = 0; k < key_pos; ++k) {
      if (k >= begin_k.size() || k >= end_k.size() || begin_k[k].IsNull() ||
          begin_k[k] != end_k[k] ||
          (begin_k[k].type == ValueType::kDouble &&
           std::isnan(begin_k[k].value.double_value))) {
        return false;
      }
    }
    const bool has_lower = begin_k.size() > key_pos &&
                           begin_k[key_pos].type == ValueType::kVarChar &&
                           !begin_k[key_pos].IsInterval();
    const bool has_upper = end_k.size() > key_pos &&
                           end_k[key_pos].type == ValueType::kVarChar &&
                           !end_k[key_pos].IsInterval();
    return !VarCharBandMayContainComplianceEnum(
        has_lower ? begin_k[key_pos].AsStringView() : std::string_view{},
        has_lower,
        has_upper ? end_k[key_pos].AsStringView() : std::string_view{},
        has_upper);
  };
  if (!point_ranges_.empty()) {
    return std::ranges::all_of(point_ranges_, [&](const auto& r) {
      return range_excludes_enum_band(r.first, r.second);
    });
  }
  return range_excludes_enum_band(begin_key_, end_key_);
}

bool IndexScanPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool IndexScanPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.empty() || expressions.size() != ascending.size()) {
    return false;
  }
  size_t skip = 0;
  if (point_ranges_.empty() && !begin_key_.empty() && !end_key_.empty()) {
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
                    table_.GetSchema()) ||
      !DoubleKeyOrderIsSound() || !VarCharKeyOrderIsSound(rem_exprs.size())) {
    return false;
  }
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

Collation IndexScanPlan::OrderCollation() const {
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

namespace {

void WriteIndexKeyTuple(std::ostream& o, const std::vector<Value>& key) {
  if (key.size() == 1) {
    o << key.front();
    return;
  }
  o << "(";
  for (size_t i = 0; i < key.size(); ++i) {
    if (i > 0) {
      o << ", ";
    }
    o << key[i];
  }
  o << ")";
}

}  // namespace

void IndexScanPlan::Dump(std::ostream& o, int /*indent*/) const {
  o << "IndexScan: " << table_.GetSchema().Name();
  if (!point_ranges_.empty()) {
    o << " x" << point_ranges_.size() << " points";
  } else if (!begin_key_.empty() || !end_key_.empty()) {
    o << " [";
    if (!begin_key_.empty()) {
      WriteIndexKeyTuple(o, begin_key_);
    } else {
      o << "-inf";
    }
    o << "..";
    if (!end_key_.empty()) {
      WriteIndexKeyTuple(o, end_key_);
    } else {
      o << "+inf";
    }
    o << "]";
  }
  if (!ascending_) {
    o << " reverse";
  }
  o << " (estimated rows: " << AccessRowCount() << ")";
}

std::string IndexScanPlan::ToString() const {
  std::ostringstream oss;
  Dump(oss, 0);
  return oss.str();
}

void IndexSkipScanPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(indent)) << "IndexSkipScan\n";
  DumpChild(o, *inner_, indent + 2);
}

std::string IndexSkipScanPlan::ToString() const { return "IndexSkipScan"; }

bool IndexScanPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(where_);
}

bool IndexScanPlan::InstallParameterSlots(
    const std::vector<Value>& /*parameters*/, size_t* /*cursor*/,
    std::vector<Expression>* slots) {
  return CollectParameterSlots(&where_, slots);
}

namespace {

struct BoundRange {
  std::optional<Value> min;
  std::optional<Value> max;

  enum class Direction : bool { kRight, kLeft };

  void Update(BinaryOperation operation, const Value& value,
              Direction direction) {
    if (value.IsNull() || value.IsCaseInsensitive() ||
        value.type == ValueType::kArray || value.type == ValueType::kStruct) {
      return;
    }
    switch (operation) {
      case BinaryOperation::kEquals:
        min = max = value;
        return;
      case BinaryOperation::kNotEquals:
        // A single [min,max] envelope cannot represent the hole a != v cuts
        // out of it. Splitting it would have to discard one side and would
        // change which rows the seek visits, so keep the envelope and let the
        // residual predicate reject v. The only cost is a deliberately
        // conservative row estimate (the scan recheck is authoritative).
        return;
      case BinaryOperation::kLessThan:
      case BinaryOperation::kGreaterThan: {
        const bool upper = (direction == Direction::kRight &&
                            operation == BinaryOperation::kLessThan) ||
                           (direction == Direction::kLeft &&
                            operation == BinaryOperation::kGreaterThan);
        if (upper) {
          if (!max || value < *max) {
            max = value;
          }
        } else if (!min || *min < value) {
          min = value;
        }
        return;
      }
      case BinaryOperation::kLessThanEquals:
      case BinaryOperation::kGreaterThanEquals: {
        const bool upper = (direction == Direction::kRight &&
                            operation == BinaryOperation::kLessThanEquals) ||
                           (direction == Direction::kLeft &&
                            operation == BinaryOperation::kGreaterThanEquals);
        if (upper) {
          if (!max || value <= *max) {
            max = value;
          }
        } else if (!min || *min <= value) {
          min = value;
        }
        return;
      }
      default:
        return;
    }
  }
};

const Value* BoundConstant(const Expression& expression) {
  if (!expression || expression->Type() != TypeTag::kConstantValue) {
    return nullptr;
  }
  return &expression->AsConstantValue().GetValue();
}

std::optional<Value> IndexBoundConstantForColumn(const Column& col,
                                                 const Value& constant) {
  if (constant.IsNull() || constant.type != col.Type() ||
      constant.IsUnsigned() != col.IsUnsigned() ||
      col.Type() == ValueType::kArray || col.Type() == ValueType::kStruct) {
    return std::nullopt;
  }
  if (col.GetCollation() == static_cast<uint8_t>(Collation::kCaseInsensitive)) {
    if (constant.Collation() == static_cast<uint8_t>(Collation::kBinary)) {
      return std::nullopt;
    }
    if (constant.type == ValueType::kVarChar && !constant.IsInterval()) {
      return Value(FoldCaseForCollation(constant.value.varchar_value));
    }
    return constant;
  }
  if (constant.IsCaseInsensitive()) {
    return std::nullopt;
  }
  return constant;
}

std::optional<std::pair<std::string, std::string>> LikePrefixBounds(
    std::string_view pattern, bool case_insensitive = false) {
  if (pattern.empty()) {
    return std::nullopt;
  }
  const size_t first_wildcard = pattern.find_first_of("%_\\");
  const std::string_view raw_prefix = first_wildcard == std::string_view::npos
                                          ? pattern
                                          : pattern.substr(0, first_wildcard);
  if (raw_prefix.empty()) {
    return std::nullopt;
  }
  for (const char byte : raw_prefix) {
    if (static_cast<unsigned char>(byte) >= 0x80) {
      return std::nullopt;
    }
  }
  std::string lower = case_insensitive ? FoldCaseForCollation(raw_prefix)
                                       : std::string(raw_prefix);
  if (static_cast<unsigned char>(lower.back()) == 0x7f) {
    return std::nullopt;
  }
  std::string upper = lower;
  ++upper.back();
  return std::pair{std::move(lower), std::move(upper)};
}

std::optional<Value> MinNonNullValueForColumn(const Column& col) {
  switch (col.Type()) {
    case ValueType::kInt64:
      if (col.IsUnsigned()) {
        return Value(int64_t{0}).WithUnsigned();
      }
      return Value(std::numeric_limits<int64_t>::min());
    case ValueType::kDate:
      return Value::DateFromDays(std::numeric_limits<int64_t>::min());
    case ValueType::kVarChar:
      return Value(std::string());
    case ValueType::kBytes:
      return Value::Bytes(std::string());
    case ValueType::kDouble:
      return Value(-std::numeric_limits<double>::infinity());
    case ValueType::kNull:
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      return std::nullopt;
  }
  return std::nullopt;
}

}  // namespace

ReboundIndexKeys ReboundIndexKeysFromPredicate(const Expression& predicate,
                                               const Schema& schema,
                                               const Index& index,
                                               bool want_points) {
  ReboundIndexKeys keys;
  if (!predicate) {
    return keys;
  }
  std::unordered_map<slot_t, BoundRange> ranges;
  std::unordered_map<slot_t, std::vector<Value>> point_sets;
  for (const Expression& conjunct : SplitConjuncts(predicate)) {
    if (!conjunct) {
      continue;
    }
    if (conjunct->Type() == TypeTag::kInExp) {
      const auto& in = conjunct->AsInExpression();
      if (in.child_ == nullptr || in.child_->Type() != TypeTag::kColumnValue ||
          in.list_.empty()) {
        continue;
      }
      const int offset =
          schema.Offset(in.child_->AsColumnValue().GetColumnName());
      if (offset < 0) {
        continue;
      }
      const Column& col = schema.GetColumn(static_cast<size_t>(offset));
      std::vector<Value> points;
      points.reserve(in.list_.size());
      bool indexable = true;
      for (const Expression& item : in.list_) {
        const Value* point = BoundConstant(item);
        if (point == nullptr || point->IsNull()) {
          continue;
        }
        const auto bound = IndexBoundConstantForColumn(col, *point);
        if (!bound) {
          indexable = false;
          break;
        }
        points.push_back(*bound);
      }
      if (indexable && !points.empty()) {
        auto& bucket = point_sets[static_cast<slot_t>(offset)];
        bucket.insert(bucket.end(), points.begin(), points.end());
      }
      continue;
    }
    if (conjunct->Type() == TypeTag::kUnaryExp) {
      const auto& unary = conjunct->AsUnaryExpression();
      if (unary.Op() == UnaryOperation::kIsNull && unary.Child() &&
          unary.Child()->Type() == TypeTag::kColumnValue) {
        const int offset =
            schema.Offset(unary.Child()->AsColumnValue().GetColumnName());
        if (offset >= 0) {
          const Column& col = schema.GetColumn(static_cast<size_t>(offset));
          if (const auto bound = MinNonNullValueForColumn(col)) {
            BoundRange& range = ranges[static_cast<slot_t>(offset)];
            if (!range.max || *bound < *range.max) {
              range.max = *bound;
            }
          }
        }
      }
      continue;
    }
    if (conjunct->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const auto& binary = conjunct->AsBinaryExpression();
    if (binary.Op() == BinaryOperation::kLike && binary.Left() &&
        binary.Right() && binary.Left()->Type() == TypeTag::kColumnValue) {
      const Value* pattern = BoundConstant(binary.Right());
      const int offset =
          schema.Offset(binary.Left()->AsColumnValue().GetColumnName());
      if (offset >= 0 && pattern != nullptr && !pattern->IsNull() &&
          pattern->type == ValueType::kVarChar) {
        const Column& col = schema.GetColumn(static_cast<size_t>(offset));
        const bool col_ci = col.GetCollation() ==
                            static_cast<uint8_t>(Collation::kCaseInsensitive);
        const bool pattern_ok =
            col_ci ? pattern->Collation() !=
                         static_cast<uint8_t>(Collation::kBinary)
                   : !pattern->IsCaseInsensitive();
        if (col.Type() == ValueType::kVarChar && pattern_ok) {
          if (const auto bounds =
                  LikePrefixBounds(pattern->value.varchar_value, col_ci)) {
            BoundRange& range = ranges[static_cast<slot_t>(offset)];
            const Value lower(std::string(bounds->first));
            const Value upper(std::string(bounds->second));
            if (!range.min || *range.min < lower) {
              range.min = lower;
            }
            if (!range.max || upper < *range.max) {
              range.max = upper;
            }
          }
        }
      }
      continue;
    }
    if (!IsComparison(binary.Op()) || !binary.Left() || !binary.Right()) {
      continue;
    }
    const ColumnValue* column = nullptr;
    const Value* constant = nullptr;
    BoundRange::Direction direction = BoundRange::Direction::kRight;
    if (binary.Left()->Type() == TypeTag::kColumnValue) {
      constant = BoundConstant(binary.Right());
      if (constant != nullptr) {
        column = &binary.Left()->AsColumnValue();
      }
    }
    if (column == nullptr && binary.Right()->Type() == TypeTag::kColumnValue) {
      constant = BoundConstant(binary.Left());
      if (constant != nullptr) {
        column = &binary.Right()->AsColumnValue();
        direction = BoundRange::Direction::kLeft;
      }
    }
    if (column == nullptr || constant == nullptr || constant->IsNull()) {
      continue;
    }
    const int offset = schema.Offset(column->GetColumnName());
    if (offset < 0) {
      continue;
    }
    const Column& col = schema.GetColumn(static_cast<size_t>(offset));
    const auto bound = IndexBoundConstantForColumn(col, *constant);
    if (!bound) {
      continue;
    }
    ranges[static_cast<slot_t>(offset)].Update(binary.Op(), *bound, direction);
  }

  if (want_points) {
    size_t point_key_offset = 0;
    std::vector<Value> equality_prefix;
    equality_prefix.reserve(index.sc_.key_.size());
    while (point_key_offset < index.sc_.key_.size()) {
      const slot_t slot = index.sc_.key_[point_key_offset];
      if (point_sets.contains(slot)) {
        break;
      }
      const auto range = ranges.find(slot);
      if (range == ranges.end() || !range->second.min || !range->second.max ||
          *range->second.min != *range->second.max) {
        point_key_offset = index.sc_.key_.size();
        break;
      }
      equality_prefix.push_back(
          *range->second.min);  // NOLINT(bugprone-unchecked-optional-access)
      ++point_key_offset;
    }
    if (point_key_offset < index.sc_.key_.size()) {
      const auto points = point_sets.find(index.sc_.key_[point_key_offset]);
      if (points != point_sets.end() &&
          !ranges.contains(index.sc_.key_[point_key_offset])) {
        std::vector<Value> values = points->second;
        std::ranges::sort(values, [](const Value& a, const Value& b) {
          return CompareForOrderBy(a, b) < 0;
        });
        values.erase(std::ranges::unique(values,
                                         [](const Value& a, const Value& b) {
                                           return CompareForOrderBy(a, b) == 0;
                                         })
                         .begin(),
                     values.end());
        keys.point_ranges.reserve(values.size());
        for (const Value& value : values) {
          std::vector<Value> key;
          key.reserve(equality_prefix.size() + 1);
          key.insert(key.end(), equality_prefix.begin(), equality_prefix.end());
          key.push_back(value);
          std::vector<Value> end_key = key;
          keys.point_ranges.emplace_back(std::move(key), std::move(end_key));
        }
        return keys;
      }
    }
    return keys;
  }

  for (slot_t slot : index.sc_.key_) {
    const auto range = ranges.find(slot);
    if (range == ranges.end()) {
      break;
    }
    const bool equality = range->second.min && range->second.max &&
                          *range->second.min == *range->second.max;
    if (equality) {
      keys.begin_key.push_back(*range->second.min);
      keys.end_key.push_back(*range->second.max);
      continue;
    }
    if (range->second.min) {
      keys.begin_key.push_back(*range->second.min);
      if (range->second.max) {
        keys.end_key.push_back(*range->second.max);
      }
    } else if (range->second.max) {
      // Empty begin is the unbounded lower endpoint, matching the optimizer's
      // first-key upper-only range. Rebinding must not widen it to a full
      // index walk on every cache hit.
      keys.end_key.push_back(*range->second.max);
    }
    break;
  }
  return keys;
}

}  // namespace tinylamb
