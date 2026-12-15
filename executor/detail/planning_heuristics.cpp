/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/planning_heuristics.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/endian.hpp"
#include "common/platform/hash.hpp"
#include "common/platform/process.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/hash_join_mode.hpp"
#include "executor/query_memory.hpp"
#include "executor/spill_file.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/rewrite.hpp"
#include "table/lstable_bridge.hpp"
#include "type/collation.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {

namespace {

bool IsVirtualValueTableField(const Schema& schema, const ColumnName& name) {
  if (schema.ColumnCount() != 1 || name.schema.empty()) {
    return false;
  }
  const ColumnName& only = schema.GetColumn(0).Name();
  if (only.name.empty() ||
      (name.name == only.name &&
       (name.schema.empty() || name.schema == only.schema))) {
    return false;
  }
  return IdentifierEquals(only.schema, name.schema);
}

bool ColInRelation(const Schema& schema, const ColumnName& col) {
  return LocalColumnOffset(schema, col).has_value() ||
         IsVirtualValueTableField(schema, col);
}

bool IsIntOrDateCol(const Column& c) noexcept {
  return !c.IsUnsigned() &&
         (c.Type() == ValueType::kInt64 || c.Type() == ValueType::kDate);
}

bool IsSignedInt64Col(const Column& c) noexcept {
  return c.Type() == ValueType::kInt64 && !c.IsUnsigned();
}

bool ExactJoinKeyTypesMatch(const Column& lc, const Column& rc,
                            bool allow_binary_varchar) noexcept {
  if (lc.Type() != rc.Type() || lc.IsUnsigned() || rc.IsUnsigned()) {
    return false;
  }
  if (lc.Type() == ValueType::kInt64 || lc.Type() == ValueType::kDate) {
    return true;
  }
  return allow_binary_varchar && lc.Type() == ValueType::kVarChar &&
         !lc.IsInterval() && !rc.IsInterval() &&
         lc.GetTextDomain() == rc.GetTextDomain();
}

std::optional<std::pair<size_t, size_t>> ResolveSideCols(const Schema& left,
                                                         const Schema& right,
                                                         const ColumnName& lhs,
                                                         const ColumnName& rhs,
                                                         bool require_unique) {
  const auto ll = LocalColumnOffset(left, lhs);
  const auto lr = LocalColumnOffset(right, lhs);
  const auto rl = LocalColumnOffset(left, rhs);
  const auto rr = LocalColumnOffset(right, rhs);
  if (ll && rr && (!require_unique || (!lr && !rl))) {
    return std::pair{*ll, *rr};
  }
  if (rl && lr && (!require_unique || (!rr && !ll))) {
    return std::pair{*rl, *lr};
  }
  return std::nullopt;
}

bool IsCollatedOrTimestampCell(const Value& cell) {
  return !cell.IsNull() &&
         (cell.IsCaseInsensitive() || cell.IsInterval() ||
          (cell.type == ValueType::kVarChar &&
           tinylamb::LooksLikeTimestampText(cell.AsStringView())));
}

bool CellMismatchesColumn(const Value& v, const Column& expected) noexcept {
  return !v.IsNull() &&
         (v.type != expected.Type() || v.IsUnsigned() != expected.IsUnsigned());
}

}  // namespace

bool IsNullRejectingPredicate(const Expression& expression) {
  if (!expression) {
    return false;
  }
  std::unordered_set<std::string> relations;
  relations.reserve(expression->TouchedColumns().size());
  for (const ColumnName& column : expression->TouchedColumns()) {
    relations.insert(column.schema);
  }
  if (relations.empty()) {
    return false;
  }
  return ExpressionRejectsNullsWhere(
      expression,
      [&](const ColumnName& col) { return relations.contains(col.schema); },
      /*bare_column_rejects_null=*/true);
}

std::vector<PredicateInfo> AnalyzePredicates(
    const Expression& where, const std::vector<Relation>& relations) {
  std::vector<PredicateInfo> result;
  for (const Expression& expression : SplitConjuncts(where)) {
    PredicateInfo predicate{.expression = expression,
                            .sources = {},
                            .resolved = true,
                            .contains_query = ContainsQuery(expression)};
    for (const ColumnName& column : expression->TouchedColumns()) {
      std::optional<size_t> owner;
      for (size_t i = 0; i < relations.size(); ++i) {
        if (!ColInRelation(relations[i].schema, column)) {
          continue;
        }
        if (owner) {
          predicate.resolved = false;
          break;
        }
        owner = i;
      }
      if (!owner) {
        predicate.resolved = false;
      } else {
        predicate.sources.insert(*owner);
      }
    }
    result.push_back(std::move(predicate));
  }
  return result;
}

Expression NecessaryLocalDisjunction(const Expression& expression,
                                     size_t source,
                                     const std::vector<Relation>& relations) {
  const std::vector<Expression> branches = SplitDisjuncts(expression);
  if (branches.size() < 2) {
    return nullptr;
  }
  std::unordered_map<ColumnName, bool> local_to_source;
  auto is_local_col = [&](const ColumnName& col) {
    auto [it, ins] = local_to_source.emplace(col, false);
    if (!ins) {
      return it->second;
    }
    bool owned = false;
    for (size_t i = 0; i < relations.size(); ++i) {
      if (!ColInRelation(relations[i].schema, col)) {
        continue;
      }
      if (i != source) {
        return false;
      }
      owned = true;
    }
    it->second = owned;
    return owned;
  };
  std::vector<Expression> local_branches;
  local_branches.reserve(branches.size());
  for (const Expression& branch : branches) {
    std::vector<Expression> local;
    for (const Expression& conjunct : SplitConjuncts(branch)) {
      if (!conjunct || ContainsQuery(conjunct)) {
        continue;
      }
      const auto& touched = conjunct->TouchedColumns();
      if (!touched.empty() && std::ranges::all_of(touched, is_local_col)) {
        local.push_back(conjunct);
      }
    }
    if (local.empty()) {
      return nullptr;
    }
    local_branches.push_back(CombineConjuncts(local));
  }
  return CombineDisjuncts(local_branches);
}

bool IsColumnEqualityPredicate(const Expression& predicate) {
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  return (binary.Op() == BinaryOperation::kEquals ||
          binary.Op() == BinaryOperation::kIsNotDistinctFrom) &&
         binary.Left()->Type() == TypeTag::kColumnValue &&
         binary.Right()->Type() == TypeTag::kColumnValue;
}

bool ColumnWithConstantBias(const Expression& expression, ColumnName* column,
                            int64_t* bias) {
  if (!expression) {
    return false;
  }
  if (expression->Type() == TypeTag::kColumnValue) {
    *column = expression->AsColumnValue().GetColumnName();
    *bias = 0;
    return true;
  }
  if (expression->Type() != TypeTag::kBinaryExp) {
    return false;
  }
  const BinaryExpression& binary = expression->AsBinaryExpression();
  if (binary.Op() != BinaryOperation::kAdd &&
      binary.Op() != BinaryOperation::kSubtract) {
    return false;
  }
  const Expression& left = binary.Left();
  const Expression& right = binary.Right();
  const bool col_left = left->Type() == TypeTag::kColumnValue &&
                        right->Type() == TypeTag::kConstantValue;
  const bool col_right = binary.Op() == BinaryOperation::kAdd &&
                         left->Type() == TypeTag::kConstantValue &&
                         right->Type() == TypeTag::kColumnValue;
  if (!col_left && !col_right) {
    return false;
  }
  const Value& constant =
      (col_left ? right : left)->AsConstantValue().GetValue();
  if (constant.type != ValueType::kInt64 || constant.IsUnsigned()) {
    return false;
  }
  const int64_t mag = constant.value.int_value;
  if (mag > (int64_t{1} << 40) || mag < -(int64_t{1} << 40)) {
    return false;
  }
  *column = (col_left ? left : right)->AsColumnValue().GetColumnName();
  *bias = binary.Op() == BinaryOperation::kSubtract ? -mag : mag;
  return true;
}

std::string EqualityPairKey(const ColumnName& lhs, const ColumnName& rhs) {
  const std::string left = lhs.ToString();
  const std::string right = rhs.ToString();
  return left < right ? left + '\x1f' + right : right + '\x1f' + left;
}

namespace {

std::vector<std::pair<ColumnName, ColumnName>> DisjunctCommonEqualities(
    const Expression& predicate) {
  std::vector<std::pair<ColumnName, ColumnName>> common;
  if (!predicate || predicate->Type() != TypeTag::kBinaryExp ||
      predicate->AsBinaryExpression().Op() != BinaryOperation::kOr) {
    return common;
  }
  const std::vector<Expression> branches = SplitDisjuncts(predicate);
  if (branches.size() < 2 || branches.size() > 8) {
    return common;
  }
  std::vector<
      std::unordered_map<std::string, std::pair<ColumnName, ColumnName>>>
      per_branch;
  per_branch.reserve(branches.size());
  for (const Expression& branch : branches) {
    std::unordered_map<std::string, std::pair<ColumnName, ColumnName>> pairs;
    for (const Expression& conjunct : SplitConjuncts(branch)) {
      if (!IsColumnEqualityPredicate(conjunct) ||
          conjunct->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
        continue;
      }
      const BinaryExpression& binary = conjunct->AsBinaryExpression();
      const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
      const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
      if (lhs.ToString() != rhs.ToString()) {
        pairs.insert_or_assign(EqualityPairKey(lhs, rhs),
                               std::make_pair(lhs, rhs));
      }
    }
    if (pairs.empty()) {
      return common;
    }
    per_branch.push_back(std::move(pairs));
  }
  common.reserve(per_branch.front().size());
  for (const auto& [key, pair] : per_branch.front()) {
    bool all_match = true;
    for (const auto& b : per_branch) {
      if (!b.contains(key)) {
        all_match = false;
        break;
      }
    }
    if (all_match) {
      common.push_back(pair);
    }
  }
  return common;
}

}  // namespace

std::vector<std::pair<ColumnName, ColumnName>> NecessaryDisjunctEqualities(
    const Expression& predicate) {
  if (!SafeToReduceEvaluationCount(predicate)) {
    return {};
  }
  return DisjunctCommonEqualities(predicate);
}

std::vector<PredicateInfo> SynthesizeDisjunctEqualityPredicates(
    const std::vector<PredicateInfo>& analyzed,
    const std::vector<Relation>& relations) {
  std::vector<PredicateInfo> synthesized;
  std::unordered_set<std::string> known_pairs;
  for (const PredicateInfo& p : analyzed) {
    if (p.resolved && !p.contains_query && p.sources.size() == 2 &&
        IsColumnEqualityPredicate(p.expression) &&
        p.expression->AsBinaryExpression().Op() == BinaryOperation::kEquals) {
      const BinaryExpression& b = p.expression->AsBinaryExpression();
      known_pairs.insert(
          EqualityPairKey(b.Left()->AsColumnValue().GetColumnName(),
                          b.Right()->AsColumnValue().GetColumnName()));
    }
  }
  Schema all_schema;
  for (const Relation& rel : relations) {
    all_schema = all_schema + rel.schema;
  }
  for (const PredicateInfo& predicate : analyzed) {
    if (!predicate.resolved || predicate.contains_query ||
        predicate.sources.size() < 2 ||
        !SafeToReduceEvaluationCountWithSchema(predicate.expression,
                                               all_schema)) {
      continue;
    }
    for (const auto& [lhs, rhs] :
         DisjunctCommonEqualities(predicate.expression)) {
      if (!known_pairs.insert(EqualityPairKey(lhs, rhs)).second) {
        continue;
      }
      const auto eq = AnalyzePredicates(
          BinaryExpressionExp(ColumnValueExp(lhs), BinaryOperation::kEquals,
                              ColumnValueExp(rhs)),
          relations);
      if (eq.size() == 1 && eq[0].resolved && eq[0].sources.size() == 2) {
        synthesized.push_back(eq[0]);
      }
    }
  }
  return synthesized;
}

namespace {

bool MapsToExactEqualityKey(const Schema& left, const Schema& right,
                            const Expression& predicate,
                            bool allow_binary_varchar = false) {
  if (!IsColumnEqualityPredicate(predicate)) {
    return false;
  }
  const BinaryExpression& binary = predicate->AsBinaryExpression();
  if (binary.Op() != BinaryOperation::kEquals) {
    return false;
  }
  const ColumnName& lhs = binary.Left()->AsColumnValue().GetColumnName();
  const ColumnName& rhs = binary.Right()->AsColumnValue().GetColumnName();
  if (IsVirtualValueTableField(left, lhs) ||
      IsVirtualValueTableField(right, lhs) ||
      IsVirtualValueTableField(left, rhs) ||
      IsVirtualValueTableField(right, rhs)) {
    return false;
  }
  const auto cols = ResolveSideCols(left, right, lhs, rhs, true);
  return cols && ExactJoinKeyTypesMatch(left.GetColumn(cols->first),
                                        right.GetColumn(cols->second),
                                        allow_binary_varchar);
}

StatusOr<bool> HasCollatedJoinColumn(const Relation& relation, size_t column) {
  if (relation.schema.GetColumn(column).Type() != ValueType::kVarChar) {
    return false;
  }
  if (relation.HasColumnarOnly()) {
    std::unordered_set<const LSTableColumnDictionary*> checked_dicts;
    Value cell;
    for (const auto& chunk : relation.columnar->chunks) {
      if (chunk.rows == 0 || column >= chunk.columns.size()) {
        continue;
      }
      const auto& values = chunk.columns[column];
      if (values.is_uniform && values.type == ValueType::kVarChar &&
          !values.is_interval) {
        if (values.encoding == ColumnarColumn::Encoding::kConstant) {
          if (!values.const_is_null &&
              tinylamb::LooksLikeTimestampText(values.const_string)) {
            return true;
          }
          continue;
        }
        if (values.encoding == ColumnarColumn::Encoding::kDictionary &&
            values.dict != nullptr) {
          if (!checked_dicts.insert(values.dict).second) {
            continue;
          }
          const size_t dict_n = values.dict->StringEntryCount();
          const size_t workers =
              dict_n >= 4096 ? ParallelWorkerCount(dict_n / 4096) : 1;
          std::atomic<bool> found{false};
          auto scan_dict = [&](size_t begin, size_t end) {
            for (size_t code = begin;
                 code < end && !found.load(std::memory_order_relaxed); ++code) {
              if (tinylamb::LooksLikeTimestampText(
                      values.dict->StringEntryAt(code))) {
                found.store(true, std::memory_order_relaxed);
                return;
              }
            }
          };
          if (workers <= 1) {
            scan_dict(0, dict_n);
          } else {
            RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
              scan_dict((dict_n * w) / workers, (dict_n * (w + 1)) / workers);
            }));
          }
          if (found.load(std::memory_order_relaxed)) {
            return true;
          }
          continue;
        }
        if (values.encoding == ColumnarColumn::Encoding::kFlat &&
            values.strings.size() >= chunk.rows) {
          const bool has_nulls =
              values.has_null && values.nulls.size() >= chunk.rows;
          for (size_t row = 0; row < chunk.rows; ++row) {
            if ((!has_nulls || values.nulls[row] == 0) &&
                tinylamb::LooksLikeTimestampText(values.strings[row])) {
              return true;
            }
          }
          continue;
        }
      }
      for (size_t row = 0; row < chunk.rows; ++row) {
        values.WriteValueInto(row, &cell);
        if (IsCollatedOrTimestampCell(cell)) {
          return true;
        }
      }
    }
    return false;
  }
  const auto collated = [column](const Row& row) {
    return column < row.Count() && IsCollatedOrTimestampCell(row[column]);
  };
  if (!relation.HasSpill()) {
    return std::ranges::any_of(relation.InMemoryRows(), collated);
  }
  bool found = false;
  RETURN_IF_FAIL(relation.ForEachRow(
      [&](const Row& row) { found = found || collated(row); }));
  return found;
}

}  // namespace

StatusOr<bool> RequiresCollatedJoinComparison(const Relation& left,
                                              const Relation& right,
                                              const EqualityKey& key) {
  ASSIGN_OR_RETURN(bool, left_collated, HasCollatedJoinColumn(left, key.left));
  if (left_collated) {
    return true;
  }
  return HasCollatedJoinColumn(right, key.right);
}

Status DisableRawCollatedKeys(const Relation& left, const Relation& right,
                              std::vector<EqualityKey>* keys) {
  size_t keep = 0;
  for (const auto& key : *keys) {
    ASSIGN_OR_RETURN(bool, collated,
                     RequiresCollatedJoinComparison(left, right, key));
    if (!collated) {
      (*keys)[keep++] = key;
    }
  }
  keys->resize(keep);
  return Status::kSuccess;
}

namespace {

bool SideHasMixedKeyType(const Relation& rel, bool is_left,
                         const std::vector<EqualityKey>& eq_keys) {
  if (rel.HasSpill()) {
    return false;
  }
  const bool is_col = rel.HasColumnarOnly();
  const size_t total_rows =
      is_col ? rel.columnar->total_rows : rel.InMemoryRows().size();
  if (total_rows == 0) {
    return false;
  }
  const bool needs_check =
      total_rows <= 4096 ||
      std::ranges::any_of(eq_keys, [&](const EqualityKey& key) {
        const size_t col = is_left ? key.left : key.right;
        return col < rel.schema.ColumnCount() &&
               rel.schema.GetColumn(col).Name().schema.empty();
      });
  if (!needs_check) {
    return false;
  }
  Value scratch;
  for (const EqualityKey& key : eq_keys) {
    const size_t col = is_left ? key.left : key.right;
    if (col >= rel.schema.ColumnCount()) {
      return true;
    }
    const Column& expected = rel.schema.GetColumn(col);
    if (is_col) {
      for (const ColumnarChunk& ch : rel.columnar->chunks) {
        if (ch.rows == 0) {
          continue;
        }
        if (col >= ch.columns.size()) {
          return true;
        }
        const ColumnarColumn& cc = ch.columns[col];
        if (cc.is_uniform) {
          if (cc.type != ValueType::kNull &&
              (cc.type != expected.Type() ||
               cc.is_unsigned != expected.IsUnsigned())) {
            return true;
          }
          continue;
        }
        for (size_t r = 0; r < ch.rows; ++r) {
          cc.WriteValueInto(r, &scratch);
          if (CellMismatchesColumn(scratch, expected)) {
            return true;
          }
        }
      }
      continue;
    }
    for (const Row& row : rel.InMemoryRows()) {
      if (col >= row.values_.size() ||
          CellMismatchesColumn(row.values_[col], expected)) {
        return true;
      }
    }
  }
  return false;
}

}  // namespace

bool HasMixedKeySignednessOrType(const Relation& left, const Relation& right,
                                 const std::vector<EqualityKey>& keys) {
  if (left.uniform_cell_types && right.uniform_cell_types) {
    return false;
  }
  return SideHasMixedKeyType(left, true, keys) ||
         SideHasMixedKeyType(right, false, keys);
}

std::vector<Expression> ResidualJoinPredicates(
    const Schema& left, const Schema& right,
    const std::vector<Expression>& predicates, bool allow_binary_varchar) {
  const bool elide_binary_varchar =
      allow_binary_varchar &&
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_VARCHAR_KEY_ELISION");
  const std::vector<EqualityKey> keys = EqualityKeys(left, right, predicates);
  const bool can_elide_exact =
      !keys.empty() && keys.size() <= 4 &&
      std::ranges::all_of(keys, [&](const EqualityKey& key) {
        if (key.null_safe || key.left_offset != 0 || key.right_offset != 0 ||
            key.left >= left.ColumnCount() ||
            key.right >= right.ColumnCount()) {
          return false;
        }
        return ExactJoinKeyTypesMatch(left.GetColumn(key.left),
                                      right.GetColumn(key.right),
                                      elide_binary_varchar);
      });
  std::vector<Expression> residual;
  residual.reserve(predicates.size());
  for (const Expression& predicate : predicates) {
    if (!can_elide_exact ||
        !MapsToExactEqualityKey(left, right, predicate, elide_binary_varchar)) {
      residual.push_back(predicate);
    }
  }
  return residual;
}

std::vector<EqualityKey> EqualityKeys(
    const Schema& left, const Schema& right,
    const std::vector<Expression>& predicates) {
  std::vector<EqualityKey> keys;
  keys.reserve(predicates.size());
  for (const Expression& predicate : predicates) {
    if (!predicate || predicate->Type() != TypeTag::kBinaryExp) {
      continue;
    }
    const BinaryExpression& binary = predicate->AsBinaryExpression();
    const bool null_safe = binary.Op() == BinaryOperation::kIsNotDistinctFrom;
    if (IsColumnEqualityPredicate(predicate)) {
      if (const auto cols = ResolveSideCols(
              left, right, binary.Left()->AsColumnValue().GetColumnName(),
              binary.Right()->AsColumnValue().GetColumnName(), false)) {
        const Column& lc = left.GetColumn(cols->first);
        const Column& rc = right.GetColumn(cols->second);
        if (lc.Type() == rc.Type() && !lc.IsUnsigned() && !rc.IsUnsigned()) {
          keys.push_back({cols->first, cols->second, null_safe});
        }
      }
      continue;
    }
    if (null_safe || binary.Op() != BinaryOperation::kEquals) {
      continue;
    }
    const auto try_extract = [&](const Expression& biased_expr,
                                 const Expression& bare_expr) -> bool {
      ColumnName bare_column;
      int64_t bias = 0;
      if (!ColumnWithConstantBias(biased_expr, &bare_column, &bias) ||
          bias == 0 || !bare_expr ||
          bare_expr->Type() != TypeTag::kColumnValue) {
        return false;
      }
      const ColumnName& other_column =
          bare_expr->AsColumnValue().GetColumnName();
      auto try_biased = [&](const Schema& bs, const Schema& os, bool on_left) {
        auto bc = LocalColumnOffset(bs, bare_column);
        auto oc = LocalColumnOffset(os, other_column);
        if (!bc || !oc || !IsSignedInt64Col(bs.GetColumn(*bc)) ||
            !IsSignedInt64Col(os.GetColumn(*oc))) {
          return false;
        }
        keys.push_back(on_left ? EqualityKey{.left = *bc,
                                             .right = *oc,
                                             .null_safe = false,
                                             .left_offset = bias,
                                             .right_offset = 0}
                               : EqualityKey{.left = *oc,
                                             .right = *bc,
                                             .null_safe = false,
                                             .left_offset = 0,
                                             .right_offset = bias});
        return true;
      };
      return try_biased(left, right, true) || try_biased(right, left, false);
    };
    try_extract(binary.Left(), binary.Right()) ||
        try_extract(binary.Right(), binary.Left());
  }
  return keys;
}

bool SingleIntegerJoinKey(const Schema& schema,
                          const std::vector<slot_t>& columns) {
  return columns.size() == 1 && IsIntOrDateCol(schema.GetColumn(columns[0]));
}

bool HasNullKey(const Row& row, const std::vector<slot_t>& columns) {
  return std::ranges::any_of(columns, [&](slot_t column) {
    const Value& value = row[column];
    return value.IsNull() || (value.type == ValueType::kDouble &&
                              std::isnan(value.value.double_value));
  });
}

int64_t IntegerJoinKey(const Row& row, slot_t column) {
  return row[column].value.int_value;
}

bool CompositeIntJoinKey(const Schema& left_schema,
                         const std::vector<slot_t>& left_columns,
                         const Schema& right_schema,
                         const std::vector<slot_t>& right_columns) {
  if (left_columns.size() != right_columns.size() || left_columns.size() < 2 ||
      left_columns.size() > CompositeIntKey::kMaxParts) {
    return false;
  }
  for (size_t i = 0; i < left_columns.size(); ++i) {
    const Column& lc = left_schema.GetColumn(left_columns[i]);
    const Column& rc = right_schema.GetColumn(right_columns[i]);
    if (lc.Type() != rc.Type() || !IsIntOrDateCol(lc) || !IsIntOrDateCol(rc)) {
      return false;
    }
  }
  return true;
}

CompositeIntKey EncodeCompositeIntKey(const Row& row,
                                      const std::vector<slot_t>& columns,
                                      const std::vector<int64_t>* offsets) {
  CompositeIntKey key;
  for (size_t index = 0; index < columns.size(); ++index) {
    const slot_t column = columns[index];
    key.parts[key.count++] =
        AddJoinKeyBias(row[column].value.int_value,
                       offsets != nullptr ? (*offsets)[index] : 0);
  }
  return key;
}

int64_t PackedJoinRanges::Encode(const Row& row,
                                 const std::vector<slot_t>& columns,
                                 const std::vector<int64_t>& offsets) const {
  uint64_t packed = 0;
  bool valid = true;
  for (size_t k = 0; k < columns.size(); ++k) {
    const int64_t value =
        AddJoinKeyBias(row[columns[k]].value.int_value, offsets[k]);
    const uint64_t relative =
        static_cast<uint64_t>(value) - static_cast<uint64_t>(minima[k]);
    valid &= value >= minima[k] && relative <= spans[k];
    packed |= relative << shifts[k];
  }
  return valid ? static_cast<int64_t>(packed)
               : std::numeric_limits<int64_t>::min();
}

namespace {
template <typename Fn>
bool RunRangeWorkers(size_t n, size_t workers, Fn&& fn) {
  if (workers <= 1) {
    fn(size_t{0}, n, size_t{0});
    return true;
  }
  return RunParallelTasks(workers,
                          [&](size_t w) {
                            fn((n * w) / workers, (n * (w + 1)) / workers, w);
                          })
      .ok();
}
}  // namespace

std::optional<PackedJoinRanges> BuildPackedJoinRanges(
    const Relation& build, const std::vector<slot_t>& columns,
    const std::vector<int64_t>& offsets) {
  const std::span<const Row> build_rows = build.InMemoryRows();
  const size_t n = build_rows.size();
  if (n < 1024) {
    return std::nullopt;
  }
  struct State {
    std::array<int64_t, CompositeIntKey::kMaxParts> minima{};
    std::array<int64_t, CompositeIntKey::kMaxParts> maxima{};
    bool any{false};
    bool ok{true};
    State() {
      minima.fill(std::numeric_limits<int64_t>::max());
      maxima.fill(std::numeric_limits<int64_t>::min());
    }
  };
  const size_t workers = n >= 16384 ? ParallelWorkerCount(n / 8192) : 1;
  std::vector<State> states(workers);
  if (!RunRangeWorkers(n, workers, [&](size_t begin, size_t end, size_t w) {
        State& s = states[w];
        for (size_t i = begin; i < end; ++i) {
          const Row& row = build_rows[i];
          if (HasNullKey(row, columns)) {
            continue;
          }
          s.any = true;
          for (size_t k = 0; k < columns.size(); ++k) {
            const Value& cell = row[columns[k]];
            if ((cell.type != ValueType::kInt64 &&
                 cell.type != ValueType::kDate) ||
                cell.IsUnsigned()) {
              s.ok = false;
              return;
            }
            const int64_t v = AddJoinKeyBias(cell.value.int_value, offsets[k]);
            s.minima[k] = std::min(s.minima[k], v);
            s.maxima[k] = std::max(s.maxima[k], v);
          }
        }
      })) {
    return std::nullopt;
  }
  PackedJoinRanges ranges;
  ranges.minima.fill(std::numeric_limits<int64_t>::max());
  std::array<int64_t, CompositeIntKey::kMaxParts> maxima{};
  maxima.fill(std::numeric_limits<int64_t>::min());
  bool any = false;
  for (const State& s : states) {
    if (!s.ok) {
      return std::nullopt;
    }
    if (s.any) {
      any = true;
      for (size_t k = 0; k < columns.size(); ++k) {
        ranges.minima[k] = std::min(ranges.minima[k], s.minima[k]);
        maxima[k] = std::max(maxima[k], s.maxima[k]);
      }
    }
  }
  if (!any) {
    return std::nullopt;
  }
  unsigned bits = 0;
  for (size_t k = 0; k < columns.size(); ++k) {
    ranges.spans[k] = static_cast<uint64_t>(maxima[k]) -
                      static_cast<uint64_t>(ranges.minima[k]);
    ranges.shifts[k] = static_cast<uint8_t>(bits);
    bits += static_cast<unsigned>(std::bit_width(ranges.spans[k]));
    if (bits > 63) {
      return std::nullopt;
    }
  }
  return ranges;
}

void AppendBigEndian(std::string* output, uint64_t value, size_t width) {
  const size_t offset = output->size();
  output->resize(offset + width);
  for (size_t i = 0; i < width; ++i) {
    (*output)[offset + i] = static_cast<char>(value >> ((width - i - 1) * 8));
  }
}

void AppendMemcomparableInteger(int64_t input, uint8_t prefix, bool flip_sign,
                                std::string* output) {
  output->push_back(static_cast<char>(prefix));
  const size_t offset = output->size();
  AppendBigEndian(output, static_cast<uint64_t>(input), sizeof(uint64_t));
  if (flip_sign) {
    (*output)[offset] ^= static_cast<char>(0x80);
  }
}

bool BorrowedJoinKey::operator==(const BorrowedJoinKey& other) const {
  if (columns->size() != other.columns->size()) {
    return false;
  }
  for (size_t k = 0; k < columns->size(); ++k) {
    const Value& a = (*row)[(*columns)[k]];
    const Value& b = (*other.row)[(*other.columns)[k]];
    if (a.type != b.type) {
      return false;
    }
    if (a.IsNull()) {
      continue;
    }
    if (a.type == ValueType::kVarChar) {
      if (a.value.varchar_value != b.value.varchar_value) {
        return false;
      }
    } else if (AddJoinKeyBias(a.value.int_value, (*biases)[k]) !=
               AddJoinKeyBias(b.value.int_value, (*other.biases)[k])) {
      return false;
    }
  }
  return true;
}

size_t BorrowedJoinKeyHash::operator()(const BorrowedJoinKey& key) const {
  size_t hash = key.columns->size();
  for (size_t k = 0; k < key.columns->size(); ++k) {
    const Value& value = (*key.row)[(*key.columns)[k]];
    const size_t part =
        value.IsNull() ? 0
        : value.type == ValueType::kVarChar
            ? (!value.IsInterval() && !value.IsCaseInsensitive()
                   ? std::hash<std::string_view>{}(value.value.varchar_value)
                   : std::hash<Value>{}(value))
            : static_cast<size_t>(MixEstimateHash64(static_cast<uint64_t>(
                  AddJoinKeyBias(value.value.int_value, (*key.biases)[k]))));
    hash ^= part + 0x9e3779b97f4a7c15ULL + (hash << 6) + (hash >> 2);
  }
  return hash;
}

bool CanBorrowJoinKeys(const Relation& a, const Relation& b,
                       const std::vector<slot_t>& a_columns,
                       const std::vector<slot_t>& b_columns,
                       const std::vector<int64_t>& a_biases,
                       const std::vector<int64_t>& b_biases) {
  if (a.HasSpill() || b.HasSpill() || a_columns.empty() ||
      a_columns.size() != b_columns.size()) {
    return false;
  }
  for (size_t k = 0; k < a_columns.size(); ++k) {
    const auto& ac = a.schema.GetColumn(a_columns[k]);
    const auto& bc = b.schema.GetColumn(b_columns[k]);
    const ValueType type = ac.Type();
    if (type != bc.Type() || ac.IsUnsigned() || bc.IsUnsigned() ||
        (type != ValueType::kInt64 && type != ValueType::kDate &&
         type != ValueType::kVarChar) ||
        (type != ValueType::kInt64 && (a_biases[k] != 0 || b_biases[k] != 0))) {
      return false;
    }
  }
  const auto uniform = [](const Relation& input,
                          const std::vector<slot_t>& columns,
                          const std::vector<int64_t>& biases) {
    std::vector<size_t> check_indices;
    check_indices.reserve(columns.size());
    for (size_t k = 0; k < columns.size(); ++k) {
      const ValueType t = input.schema.GetColumn(columns[k]).Type();
      if (!input.uniform_cell_types || t == ValueType::kInt64 ||
          t == ValueType::kVarChar) {
        check_indices.push_back(k);
      }
    }
    if (check_indices.empty()) {
      return true;
    }
    const auto check_row = [&](const Row& row) {
      for (size_t k : check_indices) {
        const auto& v = row[columns[k]];
        if (v.IsNull()) {
          continue;
        }
        int64_t biased = 0;
        if (v.type != input.schema.GetColumn(columns[k]).Type() ||
            v.IsUnsigned() || v.IsCaseInsensitive() || v.IsInterval() ||
            (biases[k] != 0 &&
             __builtin_add_overflow(v.value.int_value, biases[k], &biased))) {
          return false;
        }
      }
      return true;
    };
    const std::span<const Row> in_rows = input.InMemoryRows();
    const size_t n = in_rows.size();
    const size_t workers = n >= 16384 ? ParallelWorkerCount(n / 8192) : 1;
    std::atomic<bool> ok{true};
    if (!RunRangeWorkers(n, workers, [&](size_t begin, size_t end, size_t) {
          for (size_t i = begin; i < end; ++i) {
            if ((i & 63U) == 0U && !ok.load(std::memory_order_relaxed)) {
              return;
            }
            if (!check_row(in_rows[i])) {
              ok.store(false, std::memory_order_relaxed);
              return;
            }
          }
        })) {
      return false;
    }
    return ok.load(std::memory_order_relaxed);
  };
  return uniform(a, a_columns, a_biases) && uniform(b, b_columns, b_biases);
}

void AppendMemcomparableVarChar(std::string_view input, std::string* output) {
  output->push_back(static_cast<char>(ValueType::kVarChar));
  if (input.empty()) {
    output->append(9, '\0');
    return;
  }
  for (size_t consumed = 0; consumed < input.size();) {
    const size_t chunk = std::min<size_t>(8, input.size() - consumed);
    const size_t offset = output->size();
    output->resize(offset + 9, '\0');
    std::memcpy(output->data() + offset, input.data() + consumed, chunk);
    consumed += chunk;
    (*output)[offset + 8] =
        static_cast<char>(consumed == input.size() ? chunk : 9);
  }
}

void AppendMemcomparableDouble(double d, std::string* output) {
  const size_t offset = output->size();
  output->resize(offset + 9);
  EncodeMemcomparableFormatDoubleTo(output->data() + offset, d);
}

void AppendMemcomparableValue(const Value& value, std::string* output) {
  switch (value.type) {
    case ValueType::kNull:
      output->push_back(static_cast<char>(ValueType::kNull));
      return;
    case ValueType::kInt64:
      AppendMemcomparableInteger(value.value.int_value,
                                 value.IsUnsigned()
                                     ? uint8_t{6}
                                     : static_cast<uint8_t>(ValueType::kInt64),
                                 !value.IsUnsigned(), output);
      return;
    case ValueType::kDate:
      AppendMemcomparableInteger(value.value.int_value,
                                 static_cast<uint8_t>(ValueType::kDate), true,
                                 output);
      return;
    case ValueType::kVarChar:
      AppendMemcomparableVarChar(value.value.varchar_value, output);
      return;
    case ValueType::kBytes: {
      const size_t tag_pos = output->size();
      AppendMemcomparableVarChar(value.value.varchar_value, output);
      (*output)[tag_pos] = static_cast<char>(8);
      return;
    }
    case ValueType::kDouble:
      AppendMemcomparableDouble(
          value.value.double_value == 0.0 ? 0.0 : value.value.double_value,
          output);
      return;
    case ValueType::kArray: {
      output->push_back(static_cast<char>(ValueType::kArray));
      const auto& elements = value.ArrayElements();
      AppendBigEndian(output, static_cast<uint32_t>(elements.size()),
                      sizeof(uint32_t));
      output->append(value.ArrayElementSqlType());
      output->push_back('\0');
      for (const Value& el : elements) {
        output->push_back(el.IsNull() ? '\0' : '\1');
        if (!el.IsNull()) {
          AppendMemcomparableValue(el, output);
        }
      }
      return;
    }
    case ValueType::kStruct:
    case ValueType::kNumeric:
      output->append(value.EncodeMemcomparableFormat());
      return;
  }
}

namespace {
void EncodeJoinKeyIntoBuffer(const Row& row, const std::vector<slot_t>& columns,
                             bool null_safe, bool fold_zero,
                             const std::vector<int64_t>* offsets,
                             std::string* out) {
  out->clear();
  out->reserve(columns.size() * (null_safe ? 10 : 9));
  for (size_t index = 0; index < columns.size(); ++index) {
    const Value& value = row[columns[index]];
    if (value.IsNull()) {
      out->push_back(null_safe ? '\0' : static_cast<char>(ValueType::kNull));
      continue;
    }
    if (null_safe) {
      out->push_back('\1');
    }
    const int64_t bias = offsets != nullptr ? (*offsets)[index] : 0;
    if (bias != 0 &&
        (value.type == ValueType::kInt64 || value.type == ValueType::kDate)) {
      Value biased = value;
      biased.value.int_value = AddJoinKeyBias(biased.value.int_value, bias);
      AppendMemcomparableValue(biased, out);
    } else if (fold_zero && value.type == ValueType::kDouble &&
               value.value.double_value == 0.0) {
      AppendMemcomparableDouble(0.0, out);
    } else {
      AppendMemcomparableValue(value, out);
    }
  }
}
}  // namespace

std::string EncodeJoinKeyInternal(const Row& row,
                                  const std::vector<slot_t>& columns,
                                  bool null_safe, bool fold_zero,
                                  const std::vector<int64_t>* offsets) {
  std::string key;
  EncodeJoinKeyIntoBuffer(row, columns, null_safe, fold_zero, offsets, &key);
  return key;
}

std::string EncodeJoinKey(const Row& row, const std::vector<slot_t>& columns,
                          const std::vector<int64_t>* offsets) {
  return EncodeJoinKeyInternal(row, columns, false, true, offsets);
}

std::string EncodeNullSafeJoinKey(const Row& row,
                                  const std::vector<slot_t>& columns) {
  return EncodeJoinKeyInternal(row, columns, true, true, nullptr);
}

void EncodeNullSafeJoinKeyInto(const Row& row,
                               const std::vector<slot_t>& columns,
                               std::string* out) {
  EncodeJoinKeyIntoBuffer(row, columns, true, true, nullptr, out);
}

bool SameSingleIntegerJoinKey(const Schema& left_schema,
                              const std::vector<slot_t>& left_columns,
                              const Schema& right_schema,
                              const std::vector<slot_t>& right_columns) {
  if (left_columns.size() != 1 || right_columns.size() != 1) {
    return false;
  }
  const Column& lc = left_schema.GetColumn(left_columns[0]);
  const Column& rc = right_schema.GetColumn(right_columns[0]);
  return lc.Type() == rc.Type() && lc.IsUnsigned() == rc.IsUnsigned() &&
         (lc.Type() == ValueType::kInt64 || lc.Type() == ValueType::kDate);
}

bool EligibleHashedEstimateSchema(const Schema& left_schema,
                                  const std::vector<slot_t>& left_columns,
                                  const Schema& right_schema,
                                  const std::vector<slot_t>& right_columns) {
  if (left_columns.empty() || left_columns.size() != right_columns.size()) {
    return false;
  }
  for (size_t k = 0; k < right_columns.size(); ++k) {
    const auto& lc = left_schema.GetColumn(left_columns[k]);
    const auto& rc = right_schema.GetColumn(right_columns[k]);
    const ValueType t = rc.Type();
    if (lc.Type() != t || lc.IsUnsigned() || rc.IsUnsigned() ||
        (t != ValueType::kInt64 && t != ValueType::kDate &&
         t != ValueType::kVarChar)) {
      return false;
    }
  }
  return true;
}

namespace {

uint64_t MixVarCharHashCell(std::string_view sv) noexcept {
  return MixEstimateHash64(
      static_cast<uint64_t>(std::hash<std::string_view>{}(sv)) ^
      static_cast<uint64_t>(sv.size()));
}

uint64_t MixHashTupleCell(const Value& value, bool* ok) noexcept {
  if (value.type == ValueType::kInt64 && !value.IsUnsigned()) {
    return MixEstimateHash64(static_cast<uint64_t>(value.value.int_value));
  }
  if (value.type == ValueType::kDate) {
    return MixEstimateHash64(static_cast<uint64_t>(value.value.int_value) ^
                             0x517cc1b727220a95ULL);
  }
  if (value.type == ValueType::kVarChar && !value.IsInterval() &&
      !value.IsCaseInsensitive()) {
    return MixVarCharHashCell(value.value.varchar_value);
  }
  *ok = false;
  return 0;
}

int64_t FoldTupleHash(uint64_t hash) noexcept {
  return static_cast<int64_t>(hash ^ (hash >> 31));
}

}  // namespace

std::optional<int64_t> HashEstimateKeyTuple(
    const Row& row, const std::vector<slot_t>& columns) noexcept {
  uint64_t hash = 0x9e3779b97f4a7c15ULL ^ columns.size();
  for (const slot_t col : columns) {
    bool ok = true;
    const uint64_t part = MixHashTupleCell(row[col], &ok);
    if (!ok) {
      return std::nullopt;
    }
    hash = (std::rotl(hash, 13) ^ part) * 0xbf58476d1ce4e5b9ULL;
  }
  return FoldTupleHash(hash);
}

namespace {

constexpr size_t kCorrelatedHashScanCap = size_t{524'288};
constexpr size_t kCorrelatedHashMapTarget = size_t{4'096};
constexpr size_t kLargeStrideSampleTarget = size_t{32'768};
constexpr size_t kSpillSampleTarget = size_t{2'048};

bool LegacyJoinEstimateEnabled() {
  return platform::EnvTruthy("TINYLAMB_LEGACY_ESTIMATE");
}
bool LegacyPlannerEnabled() {
  return platform::EnvTruthy("TINYLAMB_LEGACY_PLANNER");
}
size_t JoinEstimateExactLimit(bool spilled) {
  return LegacyJoinEstimateEnabled()
             ? size_t{2'000'000}
             : (spilled ? size_t{2'048} : size_t{4'096});
}
size_t MakeOddStride(size_t total, size_t target) noexcept {
  if (target == 0 || total <= target) {
    return 1;
  }
  const size_t stride = (total + target - 1) / target;
  return (stride > 1 && (stride & 1U) == 0U) ? stride + 1 : stride;
}
size_t SaturatingRoundToSize(double value, size_t max_val) noexcept {
  if (!(value > 0.0) || max_val == 0) {
    return 0;
  }
  return value >= static_cast<double>(max_val)
             ? max_val
             : std::min(static_cast<size_t>(std::round(value)), max_val);
}
uint64_t EstimateIntKeyHash64(int64_t key) noexcept {
  return MixEstimateHash64(static_cast<uint64_t>(key));
}
uint64_t EstimateCompositeKeyHash64(const CompositeIntKey& key) noexcept {
  uint64_t h = MixEstimateHash64(static_cast<uint64_t>(key.count));
  for (uint8_t i = 0; i < key.count; ++i) {
    h = MixEstimateHash64(
        h ^ MixEstimateHash64(static_cast<uint64_t>(key.parts[i])));
  }
  return h;
}
uint64_t EstimateStringKeyHash64(std::string_view key) noexcept {
  return MixEstimateHash64(platform::StableHashBytes(key));
}

struct EstimateHll128 {
  std::array<uint8_t, 128> regs{};
  void Add(uint64_t h) noexcept {
    const size_t idx = h & 127U;
    const auto rho = static_cast<uint8_t>(
        std::countl_zero((h << 7U) | (uint64_t{1} << 6U)) + 1);
    regs[idx] = std::max(regs[idx], rho);
  }
  [[nodiscard]] double Estimate(size_t observed_rows) const noexcept {
    if (observed_rows == 0) {
      return 0.0;
    }
    double inv_sum = 0.0;
    size_t zeros = 0;
    for (uint8_t r : regs) {
      inv_sum += std::ldexp(1.0, -static_cast<int>(r));
      if (r == 0) {
        ++zeros;
      }
    }
    constexpr double kM = 128.0;
    constexpr double kAlpha = 0.7213 / (1.0 + 1.079 / kM);
    double est = kAlpha * kM * kM / inv_sum;
    if (est <= 2.5 * kM && zeros > 0) {
      est = kM * std::log(kM / static_cast<double>(zeros));
    }
    return std::clamp(est, 1.0, static_cast<double>(observed_rows));
  }
};

bool ColumnarHasNullOrNaN(const ColumnarChunk& chunk,
                          std::span<const slot_t> columns, size_t r,
                          Value* scratch) {
  return std::ranges::any_of(columns, [&](slot_t col_idx) {
    const ColumnarColumn& col = chunk.columns[col_idx];
    if (col.IsNull(r)) {
      return true;
    }
    if (!col.is_uniform) {
      col.WriteValueInto(r, scratch);
      return scratch->type == ValueType::kDouble &&
             std::isnan(scratch->value.double_value);
    }
    return col.type == ValueType::kDouble && std::isnan(col.DoubleAt(r));
  });
}

std::optional<int64_t> ColumnarHashEstimateKeyTuple(
    const ColumnarChunk& chunk, std::span<const slot_t> columns, size_t r,
    Value* scratch) noexcept {
  uint64_t hash = 0x9e3779b97f4a7c15ULL ^ columns.size();
  for (const slot_t col_idx : columns) {
    const ColumnarColumn& col = chunk.columns[col_idx];
    if (col.IsNull(r)) {
      return std::nullopt;
    }
    uint64_t part = 0;
    if (col.is_uniform && !col.is_unsigned && !col.is_interval) {
      if (col.type == ValueType::kInt64) {
        part = MixEstimateHash64(static_cast<uint64_t>(col.IntAt(r)));
      } else if (col.type == ValueType::kDate) {
        part = MixEstimateHash64(static_cast<uint64_t>(col.IntAt(r)) ^
                                 0x517cc1b727220a95ULL);
      } else if (col.type == ValueType::kVarChar) {
        part = MixVarCharHashCell(col.StringAt(r));
      } else {
        return std::nullopt;
      }
    } else {
      col.WriteValueInto(r, scratch);
      bool ok = true;
      part = MixHashTupleCell(*scratch, &ok);
      if (!ok) {
        return std::nullopt;
      }
    }
    hash = (std::rotl(hash, 13) ^ part) * 0xbf58476d1ce4e5b9ULL;
  }
  return FoldTupleHash(hash);
}

CompositeIntKey ColumnarEncodeCompositeIntKey(const ColumnarChunk& chunk,
                                              std::span<const slot_t> columns,
                                              size_t r) {
  CompositeIntKey key;
  for (const slot_t c : columns) {
    key.parts[key.count++] = chunk.columns[c].IntAt(r);
  }
  return key;
}

void ColumnarEncodeJoinKeyInternal(const ColumnarChunk& chunk,
                                   std::span<const slot_t> columns, size_t r,
                                   Value* scratch, std::string* output) {
  output->clear();
  output->reserve(columns.size() * 9);
  for (const slot_t c : columns) {
    const ColumnarColumn& col = chunk.columns[c];
    if (col.IsNull(r)) {
      output->push_back(static_cast<char>(ValueType::kNull));
      continue;
    }
    if (col.is_uniform && !col.is_unsigned && !col.is_interval) {
      if (col.type == ValueType::kInt64 || col.type == ValueType::kDate) {
        AppendMemcomparableInteger(col.IntAt(r), static_cast<uint8_t>(col.type),
                                   true, output);
        continue;
      }
      if (col.type == ValueType::kVarChar) {
        AppendMemcomparableVarChar(col.StringAt(r), output);
        continue;
      }
      if (col.type == ValueType::kDouble) {
        AppendMemcomparableDouble(col.DoubleAt(r), output);
        continue;
      }
    }
    col.WriteValueInto(r, scratch);
    AppendMemcomparableValue(*scratch, output);
  }
}

size_t CeilDiv(size_t n, size_t d) noexcept { return (n + d - 1) / d; }

struct EstimateAcc {
  const ColumnarChunk* ch;
  const Row* row;
  const std::vector<slot_t>& cols;
  size_t r;
  Value* sc;
  std::string* buf;
  [[nodiscard]] int64_t SingleInt() const {
    return ch != nullptr ? ch->columns[cols[0]].IntAt(r)
                         : IntegerJoinKey(*row, cols[0]);
  }
  [[nodiscard]] std::optional<int64_t> Hashed() const {
    return ch != nullptr ? ColumnarHashEstimateKeyTuple(*ch, cols, r, sc)
                         : HashEstimateKeyTuple(*row, cols);
  }
  [[nodiscard]] CompositeIntKey Composite() const {
    return ch != nullptr ? ColumnarEncodeCompositeIntKey(*ch, cols, r)
                         : EncodeCompositeIntKey(*row, cols);
  }
  [[nodiscard]] const std::string& Encoded() const {
    if (ch != nullptr) {
      ColumnarEncodeJoinKeyInternal(*ch, cols, r, sc, buf);
    } else {
      *buf = EncodeJoinKeyInternal(*row, cols, false, false, nullptr);
    }
    return *buf;
  }
};

template <typename KeyFn>
Status SampleEstimateKeys(const Relation& rel, const std::vector<slot_t>& cols,
                          size_t stride, size_t spill_limit, size_t* sampled,
                          size_t* non_null, const bool* stop, KeyFn&& on_key) {
  std::string buf;
  Value scratch;
  auto visit = [&](const EstimateAcc& acc, bool is_null) {
    if (stop != nullptr && *stop) {
      return;
    }
    ++(*sampled);
    if (!is_null) {
      ++(*non_null);
      on_key(acc);
    }
  };
  if (rel.HasColumnarOnly()) {
    if (stride == 0) {
      return Status::kSuccess;
    }
    size_t base = 0;
    size_t next = 0;
    for (const ColumnarChunk& chunk : rel.columnar->chunks) {
      const size_t end = base + chunk.rows;
      while (next < end) {
        const size_t r = next - base;
        visit(EstimateAcc{.ch = &chunk,
                          .row = nullptr,
                          .cols = cols,
                          .r = r,
                          .sc = &scratch,
                          .buf = &buf},
              ColumnarHasNullOrNaN(chunk, cols, r, &scratch));
        next += stride;
      }
      base = end;
    }
    return Status::kSuccess;
  }
  auto on_row = [&](const Row& r) {
    visit(EstimateAcc{.ch = nullptr,
                      .row = &r,
                      .cols = cols,
                      .r = 0,
                      .sc = &scratch,
                      .buf = &buf},
          HasNullKey(r, cols));
  };
  if (rel.HasSpill()) {
    return rel.ForEachRowBounded(spill_limit, on_row);
  }
  const std::span<const Row> in = rel.InMemoryRows();
  for (size_t i = 0; i < in.size(); i += std::max<size_t>(1, stride)) {
    on_row(in[i]);
  }
  return Status::kSuccess;
}

void VisitEstimateKey(const EstimateAcc& acc, const JoinKeyFrequencyMaps& cfg,
                      JoinKeyFrequencyMaps* mut, EstimateHll128* hll,
                      uint64_t threshold, bool* hash_failed,
                      size_t* raw_matches, size_t* matched_probe) {
  auto pass = [&](uint64_t h) {
    if (hll != nullptr) {
      hll->Add(h);
      if (h > threshold) {
        return false;
      }
    }
    return true;
  };
  auto add_int = [&](int64_t k) {
    if (mut != nullptr) {
      bool ins = false;
      size_t* slot = mut->single_int_frequencies.TryEmplace(k, &ins);
      *slot = ins ? 1 : *slot + 1;
    } else if (const size_t* f = cfg.single_int_frequencies.Find(k)) {
      *raw_matches = SaturatingAdd(*raw_matches, *f);
      ++(*matched_probe);
    }
  };
  auto add_map = [&](auto* bm, const auto& pm, const auto& k) {
    if (bm != nullptr) {
      ++(*bm)[k];
    } else if (const auto it = pm.find(k); it != pm.end()) {
      *raw_matches = SaturatingAdd(*raw_matches, it->second);
      ++(*matched_probe);
    }
  };
  if (cfg.single_int) {
    if (const int64_t k = acc.SingleInt(); pass(EstimateIntKeyHash64(k))) {
      add_int(k);
    }
  } else if (cfg.hashed_key) {
    const auto hk = acc.Hashed();
    if (!hk.has_value()) {
      if (hash_failed != nullptr) {
        *hash_failed = true;
      }
      return;
    }
    if (pass(EstimateIntKeyHash64(*hk))) {
      add_int(*hk);
    }
  } else if (cfg.composite_int) {
    if (const CompositeIntKey ck = acc.Composite();
        pass(EstimateCompositeKeyHash64(ck))) {
      add_map(mut != nullptr ? &mut->int_frequencies : nullptr,
              cfg.int_frequencies, ck);
    }
  } else if (const std::string& enc = acc.Encoded();
             pass(EstimateStringKeyHash64(enc))) {
    add_map(mut != nullptr ? &mut->frequencies : nullptr, cfg.frequencies, enc);
  }
}

void BuildJoinKeyFrequencyMaps(const Relation& right,
                               const std::vector<slot_t>& right_columns,
                               bool single_int, bool composite_int,
                               bool allow_hashed, JoinKeyFrequencyMaps* maps) {
  maps->single_int = single_int;
  maps->hashed_key =
      !single_int && allow_hashed && !LegacyJoinEstimateEnabled();
  maps->hashed_fallback = false;
  maps->composite_int = composite_int && !maps->hashed_key;
  maps->right_columns = right_columns;
  maps->sampling_failed = false;
  maps->correlated_hash = false;
  maps->build_stride = 1;
  maps->hash_threshold = std::numeric_limits<uint64_t>::max();
  maps->hash_sample_rate = 1.0;
  maps->total_rows = right.TotalRows();
  maps->sampled_rows = 0;
  maps->sampled_non_null_rows = 0;
  maps->distinct_keys_est = 0;
  maps->single_int_frequencies = FlatIntKeyMap<size_t>{};
  maps->frequencies.clear();
  maps->int_frequencies.clear();

  const bool spilled = right.HasSpill();
  const size_t total = maps->total_rows;
  size_t reserve_entries = total;
  if (!LegacyPlannerEnabled() && total > JoinEstimateExactLimit(spilled)) {
    if (!spilled && total <= kCorrelatedHashScanCap) {
      const double rate =
          std::clamp(static_cast<double>(kCorrelatedHashMapTarget) /
                         static_cast<double>(total),
                     1.0 / 256.0, 1.0);
      constexpr uint64_t kMaxSafe = std::numeric_limits<uint64_t>::max() - 1024;
      maps->correlated_hash = true;
      maps->hash_threshold =
          rate >= 1.0
              ? std::numeric_limits<uint64_t>::max()
              : static_cast<uint64_t>(rate * static_cast<double>(kMaxSafe));
      maps->hash_sample_rate =
          static_cast<double>(maps->hash_threshold) /
          static_cast<double>(std::numeric_limits<uint64_t>::max());
      reserve_entries = kCorrelatedHashMapTarget + kCorrelatedHashMapTarget / 4;
    } else {
      maps->build_stride = spilled
                               ? CeilDiv(total, kSpillSampleTarget)
                               : MakeOddStride(total, kLargeStrideSampleTarget);
      reserve_entries = CeilDiv(total, maps->build_stride);
    }
  }
  if (maps->single_int || maps->hashed_key) {
    maps->single_int_frequencies.Reserve(reserve_entries);
  } else if (maps->composite_int) {
    maps->int_frequencies.reserve(reserve_entries);
  } else {
    maps->frequencies.reserve(reserve_entries);
  }

  EstimateHll128 hll;
  bool hash_failed = false;
  const Status sample_status = SampleEstimateKeys(
      right, right_columns, maps->build_stride, reserve_entries,
      &maps->sampled_rows, &maps->sampled_non_null_rows, &hash_failed,
      [&](const EstimateAcc& acc) {
        VisitEstimateKey(acc, *maps, maps,
                         maps->correlated_hash ? &hll : nullptr,
                         maps->hash_threshold, &hash_failed, nullptr, nullptr);
      });
  if (sample_status != Status::kSuccess) {
    maps->sampling_failed = true;
    return;
  }
  if (hash_failed) {
    BuildJoinKeyFrequencyMaps(right, right_columns, single_int, composite_int,
                              false, maps);
    maps->hashed_fallback = true;
    return;
  }

  size_t distinct = 0;
  size_t singletons = 0;
  const bool count_s = !maps->correlated_hash && maps->build_stride > 1;
  auto count_map = [&](const auto& m) {
    distinct = m.size();
    if (count_s) {
      for (const auto& [_, c] : m) {
        if (c == 1) {
          ++singletons;
        }
      }
    }
  };
  if (maps->single_int || maps->hashed_key) {
    distinct = maps->single_int_frequencies.Size();
    if (count_s) {
      maps->single_int_frequencies.ForEach([&](int64_t, const size_t& c) {
        if (c == 1) {
          ++singletons;
        }
      });
    }
  } else if (maps->composite_int) {
    count_map(maps->int_frequencies);
  } else {
    count_map(maps->frequencies);
  }
  if (maps->correlated_hash) {
    maps->distinct_keys_est = SaturatingRoundToSize(
        hll.Estimate(maps->sampled_non_null_rows), maps->sampled_non_null_rows);
  } else if (maps->build_stride == 1 || maps->sampled_non_null_rows == 0) {
    maps->distinct_keys_est = distinct;
  } else {
    const double scale =
        static_cast<double>(total) /
        static_cast<double>(std::max<size_t>(1, maps->sampled_rows));
    const double s_ratio = static_cast<double>(singletons) /
                           static_cast<double>(maps->sampled_non_null_rows);
    const double ndv = static_cast<double>(distinct) *
                       (1.0 + std::max(0.0, scale - 1.0) * s_ratio);
    maps->distinct_keys_est = std::max(
        distinct,
        SaturatingRoundToSize(
            ndv, SaturatingRoundToSize(
                     static_cast<double>(maps->sampled_non_null_rows) * scale,
                     total)));
  }
}

size_t ProbeJoinEstimate(const Relation& left,
                         const std::vector<slot_t>& left_columns,
                         const JoinKeyFrequencyMaps& maps) {
  if (maps.sampling_failed) {
    return std::numeric_limits<size_t>::max();
  }
  const size_t left_rows = left.TotalRows();
  if (left_rows == 0 || maps.total_rows == 0 ||
      maps.sampled_non_null_rows == 0) {
    return 0;
  }
  const size_t max_join_rows = SaturatingMul(left_rows, maps.total_rows);
  const bool left_spilled = left.HasSpill();
  size_t probe_stride = 1;
  if (!LegacyPlannerEnabled() &&
      (maps.correlated_hash ||
       left_rows > JoinEstimateExactLimit(left_spilled))) {
    if (left_spilled && left_rows > kSpillSampleTarget) {
      probe_stride = CeilDiv(left_rows, kSpillSampleTarget);
    } else if (!left_spilled &&
               (!maps.correlated_hash || left_rows > kCorrelatedHashScanCap)) {
      probe_stride = MakeOddStride(left_rows, kLargeStrideSampleTarget);
    }
  }
  const bool track_hll = maps.correlated_hash || maps.build_stride > 1;
  const uint64_t threshold = maps.correlated_hash
                                 ? maps.hash_threshold
                                 : std::numeric_limits<uint64_t>::max();
  EstimateHll128 left_hll;
  size_t raw_matches = 0;
  size_t matched_probe = 0;
  size_t sampled = 0;
  size_t non_null = 0;
  const size_t spill_lim =
      std::min(left_rows, CeilDiv(left_rows, probe_stride));
  if (SampleEstimateKeys(left, left_columns, probe_stride, spill_lim, &sampled,
                         &non_null, nullptr, [&](const EstimateAcc& acc) {
                           VisitEstimateKey(acc, maps, nullptr,
                                            track_hll ? &left_hll : nullptr,
                                            threshold, nullptr, &raw_matches,
                                            &matched_probe);
                         }) != Status::kSuccess) {
    return std::numeric_limits<size_t>::max();
  }
  if (non_null == 0) {
    return 0;
  }
  if (!maps.correlated_hash && maps.build_stride == 1 && probe_stride == 1) {
    return std::min(raw_matches, max_join_rows);
  }
  const double build_scale =
      maps.correlated_hash
          ? (1.0 / std::max(maps.hash_sample_rate, 1e-9))
          : (maps.build_stride == 1 ? 1.0
                                    : static_cast<double>(maps.total_rows) /
                                          static_cast<double>(std::max<size_t>(
                                              1, maps.sampled_rows)));
  const double probe_scale =
      probe_stride == 1 ? 1.0
                        : static_cast<double>(left_rows) /
                              static_cast<double>(std::max<size_t>(1, sampled));
  if (!maps.correlated_hash && maps.build_stride == 1) {
    return SaturatingRoundToSize(static_cast<double>(raw_matches) * probe_scale,
                                 max_join_rows);
  }
  const double total_scale = build_scale * probe_scale;
  const double right_nn =
      maps.correlated_hash
          ? static_cast<double>(maps.sampled_non_null_rows)
          : static_cast<double>(maps.sampled_non_null_rows) * build_scale;
  const double left_nn = static_cast<double>(non_null) * probe_scale;
  const double left_ndv_sample = left_hll.Estimate(non_null);
  double left_ndv = left_ndv_sample;
  if (probe_stride > 1) {
    const double u_ratio = std::clamp(
        (left_ndv_sample / std::max(1.0, static_cast<double>(non_null)) - 0.5) *
            2.0,
        0.0, 1.0);
    left_ndv = std::min(
        left_nn,
        left_ndv_sample * (1.0 + std::max(0.0, probe_scale - 1.0) * u_ratio));
  }
  const double containment =
      (left_nn * right_nn) /
      std::max({1.0, static_cast<double>(maps.distinct_keys_est), left_ndv});
  const double signal =
      maps.correlated_hash
          ? (maps.hash_sample_rate / std::max(1.0, probe_scale)) *
                std::min(left_nn, right_nn)
          : containment / std::max(1.0, total_scale);
  if (raw_matches == 0) {
    return signal < (maps.correlated_hash ? 16.0 : 10.0)
               ? std::max<size_t>(
                     1, SaturatingRoundToSize(containment, max_join_rows))
               : 0;
  }
  const double chosen = (matched_probe <= 2 && signal < 4.0)
                            ? containment
                            : static_cast<double>(raw_matches) * total_scale;
  return std::max<size_t>(1, SaturatingRoundToSize(chosen, max_join_rows));
}

struct JoinEstimatePrep {
  std::optional<size_t> trivial;
  std::vector<slot_t> left_columns;
  std::vector<slot_t> right_columns;
  bool single_int{false};
  bool composite_int{false};
  bool allow_hashed{false};
};

JoinEstimatePrep PrepareJoinEstimate(
    const Relation& left, const Relation& right,
    const std::vector<Expression>& predicates) {
  JoinEstimatePrep prep;
  auto keys = EqualityKeys(left.schema, right.schema, predicates);
  const bool had = !keys.empty();
  std::erase_if(keys, [](const EqualityKey& k) {
    return k.left_offset != 0 || k.right_offset != 0;
  });
  if (had && keys.empty()) {
    prep.trivial = std::max(left.TotalRows(), right.TotalRows());
    return prep;
  }
  if (keys.empty()) {
    prep.trivial = SaturatingMul(left.TotalRows(), right.TotalRows());
    return prep;
  }
  std::vector<std::pair<slot_t, slot_t>> pairs;
  pairs.reserve(keys.size());
  for (const EqualityKey& k : keys) {
    pairs.emplace_back(k.right, k.left);
  }
  std::sort(pairs.begin(), pairs.end());
  for (const auto& [r, l] : pairs) {
    prep.right_columns.push_back(r);
    prep.left_columns.push_back(l);
  }
  prep.single_int = SameSingleIntegerJoinKey(left.schema, prep.left_columns,
                                             right.schema, prep.right_columns);
  prep.composite_int = CompositeIntJoinKey(left.schema, prep.left_columns,
                                           right.schema, prep.right_columns);
  prep.allow_hashed = !prep.single_int && EligibleHashedEstimateSchema(
                                              left.schema, prep.left_columns,
                                              right.schema, prep.right_columns);
  return prep;
}

uint64_t MixPartitionHash(uint64_t h, uint64_t salt) {
  return SplitMix64Finalizer(h ^ salt);
}

size_t PartitionBucket(uint64_t h, size_t partitions, uint64_t salt) {
  return static_cast<size_t>((salt == 0 ? h : MixPartitionHash(h, salt)) %
                             partitions);
}

}  // namespace

size_t EstimateJoinRows(const Relation& left, const Relation& right,
                        const std::vector<Expression>& predicates) {
  const auto prep = PrepareJoinEstimate(left, right, predicates);
  if (prep.trivial.has_value()) {
    return *prep.trivial;
  }
  JoinKeyFrequencyMaps maps;
  BuildJoinKeyFrequencyMaps(right, prep.right_columns, prep.single_int,
                            prep.composite_int, prep.allow_hashed, &maps);
  return ProbeJoinEstimate(left, prep.left_columns, maps);
}

size_t EstimateJoinRowsCached(
    const Relation& left, const Relation& candidate,
    const std::vector<Expression>& predicates,
    std::unordered_map<const Relation*, std::vector<JoinKeyFrequencyMaps>>*
        cache) {
  const auto prep = PrepareJoinEstimate(left, candidate, predicates);
  if (prep.trivial.has_value()) {
    return *prep.trivial;
  }
  std::vector<JoinKeyFrequencyMaps>& entries = (*cache)[&candidate];
  for (const JoinKeyFrequencyMaps& entry : entries) {
    if (entry.single_int == prep.single_int &&
        entry.right_columns == prep.right_columns &&
        (!entry.hashed_key ? (entry.composite_int == prep.composite_int &&
                              (!prep.allow_hashed || entry.hashed_fallback))
                           : prep.allow_hashed)) {
      return ProbeJoinEstimate(left, prep.left_columns, entry);
    }
  }
  entries.emplace_back();
  BuildJoinKeyFrequencyMaps(candidate, prep.right_columns, prep.single_int,
                            prep.composite_int, prep.allow_hashed,
                            &entries.back());
  return ProbeJoinEstimate(left, prep.left_columns, entries.back());
}

size_t SpillPartitionOfSalted(const std::string& key, size_t partitions,
                              uint64_t salt) {
  if (partitions == 0) {
    return 0;
  }
  return PartitionBucket(platform::StableHashBytes(key), partitions, salt);
}

size_t SpillPartitionOfSalted(int64_t key, size_t partitions, uint64_t salt) {
  if (partitions == 0) {
    return 0;
  }
  const uint64_t be = htobe64(static_cast<uint64_t>(key));
  return PartitionBucket(platform::StableHashBytes(std::string_view(
                             reinterpret_cast<const char*>(&be), sizeof(be))),
                         partitions, salt);
}

size_t SpillPartitionOf(const std::string& key, size_t partitions) {
  return SpillPartitionOfSalted(key, partitions, 0);
}

size_t SpillPartitionOf(int64_t key, size_t partitions) {
  return SpillPartitionOfSalted(key, partitions, 0);
}

namespace {

struct HybridJoinBuckets {
  bool is_int{false};
  slot_t int_col{0};
  const std::vector<slot_t>* str_cols{nullptr};
  std::string* scratch{nullptr};
  std::unordered_multimap<int64_t, const Row*> ints{};
  std::unordered_multimap<std::string, const Row*> strs{};
  void Build(const std::vector<Row>& rows) {
    if (is_int) {
      ints.reserve(rows.size());
      for (const Row& r : rows) {
        ints.emplace(IntegerJoinKey(r, int_col), &r);
      }
    } else {
      strs.reserve(rows.size());
      for (const Row& r : rows) {
        EncodeNullSafeJoinKeyInto(r, *str_cols, scratch);
        strs.emplace(*scratch, &r);
      }
    }
  }
  template <typename HitFn>
  bool Probe(const Row& probe_row, slot_t p_int_col,
             const std::vector<slot_t>& p_str_cols, std::string* p_scratch,
             HitFn&& on_hit) {
    auto walk = [&](const auto& map, const auto& key) {
      bool any = false;
      const auto [b, e] = map.equal_range(key);
      for (auto it = b; it != e; ++it) {
        any |= on_hit(*it->second);
      }
      return any;
    };
    if (is_int) {
      return walk(ints, IntegerJoinKey(probe_row, p_int_col));
    }
    EncodeNullSafeJoinKeyInto(probe_row, p_str_cols, p_scratch);
    return walk(strs, *p_scratch);
  }
  void Clear() {
    ints.clear();
    strs.clear();
  }
};

void AppendSpillChecked(SpillFile& file, const Row& row, Status* err) {
  if (const Status st = file.Append(row);
      st != Status::kSuccess && *err == Status::kSuccess) {
    *err = st;
  }
}

StatusOr<bool> LoadSpillRows(SpillFile::RowReader& reader, Row* pending,
                             bool* has_pending, size_t max_bytes,
                             bool allow_partial, std::vector<Row>* out,
                             QueryMemoryCharge* chg) {
  while (*has_pending) {
    const size_t rb = EstimateRowBytes(*pending) + 64;
    if (!out->empty() && chg->Bytes() + rb > max_bytes) {
      return allow_partial;
    }
    if (!chg->TryAdd(rb)) {
      if (allow_partial && out->empty()) {
        out->push_back(std::move(*pending));
        RETURN_IF_FAIL(reader.Next(pending, has_pending));
        return true;
      }
      return false;
    }
    out->push_back(std::move(*pending));
    RETURN_IF_FAIL(reader.Next(pending, has_pending));
  }
  return true;
}

StatusOr<bool> LoadAllSpillRows(SpillFile& file, size_t max_bytes,
                                std::vector<Row>* out, QueryMemoryCharge* chg) {
  ASSIGN_OR_RETURN(SpillFile::RowReader, reader, file.OpenRowReader());
  Row pending;
  bool has_pending = false;
  RETURN_IF_FAIL(reader.Next(&pending, &has_pending));
  return LoadSpillRows(reader, &pending, &has_pending, max_bytes, false, out,
                       chg);
}

size_t HybridPartBudgetBytes(QueryMemoryBudget& budget) {
  if (budget.Unlimited()) {
    return size_t{1} << 30;
  }
  const size_t min_floor = std::min<size_t>(
      size_t{16} << 20, std::max<size_t>(size_t{4096}, budget.Limit() / 4));
  return std::max<size_t>(min_floor,
                          std::min(budget.Remaining() / 2, budget.Limit() / 4));
}

struct HybridJoinCtx {
  const std::vector<slot_t>& lcols;
  const std::vector<slot_t>& rcols;
  const std::function<bool(const Row&)>& matches;
  bool ljoin;
  bool rjoin;
  bool int_key;
  slot_t lcol;
  slot_t rcol;
  size_t* comparisons;
  QueryMemoryBudget& budget;
  Relation result;
  Row lnull;
  Row rnull;
  std::string lbuf;
  std::string rbuf;

  size_t PartOf(const Row& row, bool is_l, size_t nparts, uint64_t salt) {
    if (int_key) {
      return SpillPartitionOfSalted(IntegerJoinKey(row, is_l ? lcol : rcol),
                                    nparts, salt);
    }
    std::string* buf = is_l ? &lbuf : &rbuf;
    EncodeNullSafeJoinKeyInto(row, is_l ? lcols : rcols, buf);
    return SpillPartitionOfSalted(*buf, nparts, salt);
  }

  HybridJoinBuckets MakeBuckets(bool right_build) {
    return {
        .is_int = int_key,
        .int_col = right_build ? rcol : lcol,
        .str_cols = right_build ? &rcols : &lcols,
        .scratch = right_build ? &rbuf : &lbuf,
        .ints = {},
        .strs = {},
    };
  }

  void EmitPad(const Row& row, bool pad_right) {
    result.AddRow(pad_right ? ConcatRows(row, rnull) : ConcatRows(lnull, row));
  }

  bool TryEmitPair(const Row& lr, const Row& rr, const std::vector<Row>& bvec,
                   std::vector<char>* matched) {
    ++(*comparisons);
    Row combined = ConcatRows(lr, rr);
    if (!matches(combined)) {
      return false;
    }
    if (matched != nullptr && !bvec.empty()) {
      const auto idx = static_cast<size_t>(&rr - bvec.data());
      if (idx < matched->size()) {
        (*matched)[idx] = 1;
      }
    }
    result.AddRow(std::move(combined));
    return true;
  }

  void EmitUnmatchedRight(const std::vector<Row>& rrows,
                          const std::vector<char>& flags) {
    if (!rjoin) {
      return;
    }
    for (size_t i = 0; i < rrows.size(); ++i) {
      if (i >= flags.size() || flags[i] == 0) {
        EmitPad(rrows[i], false);
      }
    }
  }

  Status ProbeRightSlice(const std::vector<Row>& rrows, SpillFile& lp,
                         std::vector<char>* lmatched, bool emit_l_unmatched) {
    std::vector<char> pmatched(rjoin ? rrows.size() : 0, 0);
    HybridJoinBuckets b = MakeBuckets(true);
    b.Build(rrows);
    size_t lidx = 0;
    RETURN_IF_FAIL(lp.ForEachRow([&](const Row& lr) {
      const bool hit = b.Probe(lr, lcol, lcols, &lbuf, [&](const Row& rr) {
        return TryEmitPair(lr, rr, rrows, rjoin ? &pmatched : nullptr);
      });
      if (hit && lmatched != nullptr && lidx < lmatched->size()) {
        (*lmatched)[lidx] = 1;
      } else if (!hit && emit_l_unmatched) {
        EmitPad(lr, true);
      }
      ++lidx;
    }));
    EmitUnmatchedRight(rrows, pmatched);
    return Status::kSuccess;
  }

  StatusOr<bool> TryInnerLeftBuild(SpillFile& lp, SpillFile& rp,
                                   size_t b_bytes) {
    if (ljoin || rjoin || lp.Count() * 4 >= rp.Count()) {
      return false;
    }
    std::vector<Row> lrows;
    QueryMemoryCharge chg;
    ASSIGN_OR_RETURN(bool, loaded, LoadAllSpillRows(lp, b_bytes, &lrows, &chg));
    if (!loaded) {
      return false;
    }
    lp = SpillFile{};
    HybridJoinBuckets b = MakeBuckets(false);
    b.Build(lrows);
    RETURN_IF_FAIL(rp.ForEachRow([&](const Row& rr) {
      b.Probe(rr, rcol, rcols, &rbuf, [&](const Row& lr) {
        return TryEmitPair(lr, rr, lrows, nullptr);
      });
    }));
    rp = SpillFile{};
    return true;
  }

  Status ProbeChunkedSkew(SpillFile& lp, SpillFile& rp) {
    const size_t b_bytes = HybridPartBudgetBytes(budget);
    ASSIGN_OR_RETURN(bool, swapped, TryInnerLeftBuild(lp, rp, b_bytes));
    if (swapped) {
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(SpillFile::RowReader, reader, rp.OpenRowReader());
    Row pending;
    bool has_pending = false;
    RETURN_IF_FAIL(reader.Next(&pending, &has_pending));
    std::vector<char> lmatched;
    bool need_lm = false;
    for (size_t ci = 0; has_pending; ++ci) {
      std::vector<Row> chunk;
      QueryMemoryCharge chg;
      ASSIGN_OR_RETURN(bool, ok,
                       LoadSpillRows(reader, &pending, &has_pending, b_bytes,
                                     true, &chunk, &chg));
      (void)ok;
      if (ci == 0 && ljoin && has_pending) {
        need_lm = true;
        lmatched.assign(lp.Count(), 0);
      }
      RETURN_IF_FAIL(ProbeRightSlice(chunk, lp, need_lm ? &lmatched : nullptr,
                                     ljoin && !need_lm));
    }
    if (need_lm) {
      size_t idx = 0;
      RETURN_IF_FAIL(lp.ForEachRow([&](const Row& lr) {
        if (idx < lmatched.size() && lmatched[idx] == 0) {
          EmitPad(lr, true);
        }
        ++idx;
      }));
    }
    lp = SpillFile{};
    rp = SpillFile{};
    return Status::kSuccess;
  }

  Status SplitSide(SpillFile& src, bool is_l, uint64_t salt,
                   std::vector<SpillFile>& dst) {
    Status err = Status::kSuccess;
    RETURN_IF_FAIL(src.ForEachRow([&](const Row& row) {
      AppendSpillChecked(dst[PartOf(row, is_l, dst.size(), salt)], row, &err);
    }));
    RETURN_IF_FAIL(err);
    src = SpillFile{};
    return Status::kSuccess;
  }

  Status ProbePartition(SpillFile& lp, SpillFile& rp, size_t depth) {
    if (rp.Empty() || lp.Empty()) {
      if (rp.Empty() && !lp.Empty() && ljoin) {
        RETURN_IF_FAIL(
            lp.ForEachRow([&](const Row& lr) { EmitPad(lr, true); }));
      } else if (lp.Empty() && !rp.Empty() && rjoin) {
        RETURN_IF_FAIL(
            rp.ForEachRow([&](const Row& rr) { EmitPad(rr, false); }));
      }
      lp = SpillFile{};
      rp = SpillFile{};
      return Status::kSuccess;
    }
    const size_t p_budget = HybridPartBudgetBytes(budget);
    ASSIGN_OR_RETURN(bool, swapped, TryInnerLeftBuild(lp, rp, p_budget));
    if (swapped) {
      return Status::kSuccess;
    }
    std::vector<Row> rrows;
    QueryMemoryCharge chg;
    ASSIGN_OR_RETURN(bool, loaded,
                     LoadAllSpillRows(rp, p_budget, &rrows, &chg));
    if (loaded) {
      rp = SpillFile{};
      RETURN_IF_FAIL(ProbeRightSlice(rrows, lp, nullptr, ljoin));
      lp = SpillFile{};
      return Status::kSuccess;
    }
    std::vector<Row>().swap(rrows);
    chg.ReleaseAll();
    if (depth >= 4 || rp.Count() < 256) {
      return ProbeChunkedSkew(lp, rp);
    }
    const size_t est =
        std::max<size_t>(rp.FileBytes(), rp.Count() * size_t{128});
    const size_t target_sub = std::max<size_t>(p_budget / 2, size_t{4} << 20);
    const size_t nsub =
        std::clamp<size_t>((est + target_sub - 1) / target_sub, 4, 16);
    const uint64_t salt =
        static_cast<uint64_t>(depth + 1) * 0x9e3779b97f4a7c15ULL;
    std::vector<SpillFile> sub_l(nsub);
    std::vector<SpillFile> sub_r(nsub);
    RETURN_IF_FAIL(SplitSide(rp, false, salt, sub_r));
    RETURN_IF_FAIL(SplitSide(lp, true, salt, sub_l));
    size_t non_empty_r = 0;
    for (size_t p = 0; p < nsub; ++p) {
      RETURN_IF_FAIL(sub_l[p].FinishWriting());
      RETURN_IF_FAIL(sub_r[p].FinishWriting());
      if (!sub_r[p].Empty()) {
        ++non_empty_r;
      }
    }
    for (size_t p = 0; p < nsub; ++p) {
      if (sub_l[p].Empty() && sub_r[p].Empty()) {
        sub_l[p] = SpillFile{};
        sub_r[p] = SpillFile{};
      } else if (non_empty_r <= 1 && !sub_l[p].Empty() && !sub_r[p].Empty()) {
        RETURN_IF_FAIL(ProbeChunkedSkew(sub_l[p], sub_r[p]));
      } else {
        RETURN_IF_FAIL(ProbePartition(sub_l[p], sub_r[p], depth + 1));
      }
    }
    return Status::kSuccess;
  }
};

}  // namespace

StatusOr<Relation> HybridHashJoin(
    Relation left, Relation right, const std::vector<slot_t>& left_columns,
    const std::vector<slot_t>& right_columns,
    const std::function<bool(const Row&)>& matches, bool left_join,
    size_t* join_comparisons, bool null_safe, bool right_join) {
  size_t build_estimate = 0;
  if (right.HasSpill()) {
    build_estimate = right.TotalRows() * 128;
  } else if (right.HasColumnarOnly()) {
    build_estimate =
        std::max(right.EstimatedMemoryBytes(), right.TotalRows() * 128);
  } else {
    for (const Row& row : right.InMemoryRows()) {
      build_estimate += EstimateRowBytes(row) + 64;
    }
  }
  const size_t partitions = HybridPartitionCount(build_estimate);
  QueryMemoryBudget& budget = QueryMemoryBudget::Global();
  const bool int_key = !null_safe && !right_join &&
                       SingleIntegerJoinKey(left.schema, left_columns) &&
                       SingleIntegerJoinKey(right.schema, right_columns);
  HybridJoinCtx ctx{
      .lcols = left_columns,
      .rcols = right_columns,
      .matches = matches,
      .ljoin = left_join,
      .rjoin = right_join,
      .int_key = int_key,
      .lcol = int_key ? left_columns[0] : slot_t{0},
      .rcol = int_key ? right_columns[0] : slot_t{0},
      .comparisons = join_comparisons,
      .budget = budget,
      .result = Relation(left.runtime()),
      .lnull = Row{std::vector<Value>(left.schema.ColumnCount())},
      .rnull = Row{std::vector<Value>(right.schema.ColumnCount())},
      .lbuf = {},
      .rbuf = {},
  };
  ctx.result.schema = left.schema + right.schema;

  std::vector<Row> resident_right;
  QueryMemoryCharge resident_charge;
  std::vector<char> resident_matched;
  std::vector<SpillFile> left_parts(partitions);
  std::vector<SpillFile> right_parts(partitions);
  RETURN_IF_FAIL(left.FinishSpill());
  RETURN_IF_FAIL(right.FinishSpill());

  const size_t resident_cap =
      budget.Unlimited()
          ? std::numeric_limits<size_t>::max()
          : std::max<size_t>(size_t{8} << 20, std::min(budget.Limit() / 4,
                                                       budget.Remaining() / 2));

  Status spill_err{Status::kSuccess};
  RETURN_IF_FAIL(right.ForEachRow([&](const Row& row) {
    if (!null_safe && !right_join && HasNullKey(row, right_columns)) {
      return;
    }
    const size_t part = ctx.PartOf(row, false, partitions, 0);
    const size_t bytes = EstimateRowBytes(row);
    if (part == 0 && (resident_charge.Bytes() + bytes) <= resident_cap &&
        resident_charge.TryAdd(bytes)) {
      resident_right.push_back(row);
      if (right_join) {
        resident_matched.push_back(0);
      }
    } else {
      AppendSpillChecked(right_parts[part], row, &spill_err);
    }
  }));
  RETURN_IF_FAIL(spill_err);
  right.ResetContents();

  HybridJoinBuckets resident_buckets = ctx.MakeBuckets(true);
  resident_buckets.Build(resident_right);

  RETURN_IF_FAIL(left.ForEachRow([&](const Row& left_row) {
    if (!null_safe && HasNullKey(left_row, left_columns)) {
      if (left_join) {
        ctx.EmitPad(left_row, true);
      }
      return;
    }
    const size_t part = ctx.PartOf(left_row, true, partitions, 0);
    if (part == 0 && right_parts[0].Empty()) {
      const bool hit = resident_buckets.Probe(
          left_row, ctx.lcol, left_columns, &ctx.lbuf, [&](const Row& rr) {
            return ctx.TryEmitPair(left_row, rr, resident_right,
                                   right_join ? &resident_matched : nullptr);
          });
      if (!hit && left_join) {
        ctx.EmitPad(left_row, true);
      }
    } else {
      AppendSpillChecked(left_parts[part], left_row, &spill_err);
    }
  }));
  RETURN_IF_FAIL(spill_err);
  left.ResetContents();

  resident_buckets.Clear();
  if (!right_parts[0].Empty()) {
    for (const Row& row : resident_right) {
      RETURN_IF_FAIL(right_parts[0].Append(row));
    }
  } else {
    ctx.EmitUnmatchedRight(resident_right, resident_matched);
  }
  std::vector<Row>().swap(resident_right);
  resident_charge.ReleaseAll();
  for (size_t p = 0; p < partitions; ++p) {
    RETURN_IF_FAIL(left_parts[p].FinishWriting());
    RETURN_IF_FAIL(right_parts[p].FinishWriting());
  }
  for (size_t p = 0; p < partitions; ++p) {
    RETURN_IF_FAIL(ctx.ProbePartition(left_parts[p], right_parts[p], 0));
  }
  RETURN_IF_FAIL(ctx.result.FinishSpill());
  RETURN_IF_FAIL(ctx.result.GetStatus());
  return std::move(ctx.result);
}

bool ShouldHybridJoin(const Relation& left, const Relation& right) {
  if (left.HasSpill() || right.HasSpill()) {
    return true;
  }
  auto resident_bytes = [](const Relation& rel) -> size_t {
    if (rel.HasColumnarOnly()) {
      return rel.columnar->total_rows * (rel.schema.ColumnCount() * 8 + 64);
    }
    const auto rows = rel.InMemoryRows();
    const size_t charged = rel.HasSharedRowsOnly()
                               ? rel.shared_rows->reserved_bytes
                               : rel.ChargedBytes();
    if (charged >= rows.size() * 16) {
      return charged;
    }
    size_t bytes = 0;
    for (const Row& row : rows) {
      bytes += EstimateRowBytes(row);
    }
    return bytes;
  };
  const size_t left_bytes = resident_bytes(left);
  const size_t right_bytes = resident_bytes(right);
  return PreferHybridHashJoin(SaturatingAdd(
      left_bytes, SaturatingAdd(right_bytes, right.TotalRows() * 64)));
}

}  // namespace tinylamb::relational_detail
