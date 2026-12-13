/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/aggregation.hpp"
#include "executor/detail/columnar_tlcs_fast_path.hpp"
#include "executor/detail/explain_format.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/grouped_numeric_hash.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/relational_fast_paths.hpp"
#include "executor/detail/relational_projection.hpp"
#include "executor/detail/relational_sort_limit.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/scan_tuple_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/typed_stream_aggregate.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/relational.hpp"
#include "executor/table_sample.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/plan.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/type.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {
namespace {
// Tolerate the numeric/DATE/binary-VARCHAR/NULL cells accepted below. In
// particular, an independent rejecting conjunct must not hide
// overflow/division/cast errors elsewhere in the WHERE expression when
// skipping all-unmatched tuples.
bool NumericPushPredicate(const Expression& expression) {
  if (!expression) {
    return true;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue:
      return true;
    case TypeTag::kConstantValue: {
      const auto& v = expression->AsConstantValue().GetValue();
      return v.IsNull() || (v.type == ValueType::kInt64 && !v.IsUnsigned()) ||
             v.type == ValueType::kDouble || v.type == ValueType::kDate ||
             (v.type == ValueType::kVarChar && !v.IsCaseInsensitive() &&
              !v.IsInterval());
    }
    case TypeTag::kBinaryExp: {
      const auto op = expression->AsBinaryExpression().Op();
      if (op != BinaryOperation::kAnd && op != BinaryOperation::kOr &&
          op != BinaryOperation::kEquals && op != BinaryOperation::kNotEquals &&
          op != BinaryOperation::kLessThan &&
          op != BinaryOperation::kLessThanEquals &&
          op != BinaryOperation::kGreaterThan &&
          op != BinaryOperation::kGreaterThanEquals) {
        return false;
      }
      break;
    }
    case TypeTag::kUnaryExp: {
      const auto op = expression->AsUnaryExpression().Op();
      if (op != UnaryOperation::kIsNull && op != UnaryOperation::kIsNotNull &&
          op != UnaryOperation::kNot) {
        return false;
      }
      break;
    }
    case TypeTag::kFunctionCallExp:
      if (!IdentifierEquals(expression->AsFunctionCallExpression().FuncName(),
                            "COALESCE") ||
          ExpressionChildren(expression).empty()) {
        return false;
      }
      break;
    default:
      return false;
  }
  return std::ranges::all_of(ExpressionChildren(expression),
                             NumericPushPredicate);
}

enum class PushDomain : uint8_t {
  kUnknown,
  kNull,
  kNumeric,
  kDate,
  kBinaryVarChar,
  kBool,
};

bool IsBooleanCompatibleDomain(PushDomain domain) noexcept {
  return domain == PushDomain::kBool || domain == PushDomain::kNumeric ||
         domain == PushDomain::kNull;
}

template <typename ResolveDomainFn>
PushDomain TotalPushExprDomain(  // NOLINT(misc-no-recursion)
    const Expression& expression, const ResolveDomainFn& resolve_domain) {
  if (!expression) {
    return PushDomain::kBool;
  }
  switch (expression->Type()) {
    case TypeTag::kColumnValue:
      return resolve_domain(expression->AsColumnValue().GetColumnName());
    case TypeTag::kConstantValue: {
      const auto& v = expression->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return PushDomain::kNull;
      }
      if ((v.type == ValueType::kInt64 && !v.IsUnsigned()) ||
          v.type == ValueType::kDouble) {
        return PushDomain::kNumeric;
      }
      if (v.type == ValueType::kDate) {
        return PushDomain::kDate;
      }
      if (v.type == ValueType::kVarChar && !v.IsCaseInsensitive() &&
          !v.IsInterval()) {
        return PushDomain::kBinaryVarChar;
      }
      return PushDomain::kUnknown;
    }
    case TypeTag::kBinaryExp: {
      const auto& binary = expression->AsBinaryExpression();
      const PushDomain lhs = TotalPushExprDomain(binary.Left(), resolve_domain);
      const PushDomain rhs =
          TotalPushExprDomain(binary.Right(), resolve_domain);
      if (lhs == PushDomain::kUnknown || rhs == PushDomain::kUnknown) {
        return PushDomain::kUnknown;
      }
      switch (binary.Op()) {
        case BinaryOperation::kAnd:
        case BinaryOperation::kOr:
          return IsBooleanCompatibleDomain(lhs) &&
                         IsBooleanCompatibleDomain(rhs)
                     ? PushDomain::kBool
                     : PushDomain::kUnknown;
        case BinaryOperation::kEquals:
        case BinaryOperation::kNotEquals:
        case BinaryOperation::kLessThan:
        case BinaryOperation::kLessThanEquals:
        case BinaryOperation::kGreaterThan:
        case BinaryOperation::kGreaterThanEquals:
          if (lhs == PushDomain::kNull || rhs == PushDomain::kNull ||
              lhs == rhs) {
            return PushDomain::kBool;
          }
          return PushDomain::kUnknown;
        default:
          return PushDomain::kUnknown;
      }
    }
    case TypeTag::kUnaryExp: {
      const auto& unary = expression->AsUnaryExpression();
      const PushDomain child =
          TotalPushExprDomain(unary.Child(), resolve_domain);
      if (child == PushDomain::kUnknown) {
        return PushDomain::kUnknown;
      }
      switch (unary.Op()) {
        case UnaryOperation::kIsNull:
        case UnaryOperation::kIsNotNull:
          return PushDomain::kBool;
        case UnaryOperation::kNot:
          return IsBooleanCompatibleDomain(child) ? PushDomain::kBool
                                                  : PushDomain::kUnknown;
        default:
          return PushDomain::kUnknown;
      }
    }
    case TypeTag::kFunctionCallExp: {
      const auto& fn = expression->AsFunctionCallExpression();
      const auto children = ExpressionChildren(expression);
      if (!IdentifierEquals(fn.FuncName(), "COALESCE") || children.empty()) {
        return PushDomain::kUnknown;
      }
      PushDomain unified = PushDomain::kNull;
      for (const auto& child : children) {
        const PushDomain d = TotalPushExprDomain(child, resolve_domain);
        if (d == PushDomain::kUnknown) {
          return PushDomain::kUnknown;
        }
        if (d == PushDomain::kNull) {
          continue;
        }
        if (unified == PushDomain::kNull) {
          unified = d;
        } else if (unified != d) {
          return PushDomain::kUnknown;
        }
      }
      return unified;
    }
    default:
      return PushDomain::kUnknown;
  }
}

bool IsBinaryVarCharColumn(const Column& col) noexcept {
  return col.Type() == ValueType::kVarChar && !col.IsInterval() &&
         col.GetCollation() <= 1 &&
         col.GetTextDomain() != TextDomain::kTimestamp;
}

bool IsSupportedTransferKeyColumn(const Column& col) noexcept {
  if (col.Type() == ValueType::kInt64) {
    return !col.IsUnsigned();
  }
  if (col.Type() == ValueType::kDate) {
    return true;
  }
  return IsBinaryVarCharColumn(col);
}

// Transfer a necessary right-side match domain through GROUP BY only when it
// depends on preserved base group keys and every skipped computation is total.
// Catalog estimates are never used as correctness bounds.
struct TransferColumn {
  slot_t column{0};
  ValueType type{ValueType::kNull};
};

struct GroupedTransferProof {
  std::string source;
  std::shared_ptr<const LSTableStore> store;
  std::unordered_map<size_t, TransferColumn> output_columns;
};

std::optional<GroupedTransferProof> ProveGroupedTransfer(
    TransactionContext& context, const SelectStatement& body) {
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PREDICATE_TRANSFER") !=
          nullptr ||
      body.Sources().empty() || body.Sources().size() > 16 ||
      !context.txn_.WriteSetEmpty()) {
    return std::nullopt;
  }
  const auto spec = BuildGroupedJoinFusionSpec(body);
  if (!spec.eligible) {
    return std::nullopt;
  }
  std::vector<std::shared_ptr<const LSTableStore>> stores;
  std::vector<Schema> schemas;
  std::vector<std::pair<size_t, slot_t>> locations;
  Schema joined;
  std::unordered_set<std::string> aliases;
  uint64_t row_bound = 1;
  constexpr uint64_t kMaxCount = std::numeric_limits<int64_t>::max();
  std::vector<std::shared_ptr<Table>> tables;
  tables.reserve(body.Sources().size());
  for (size_t i = 0; i < body.Sources().size(); ++i) {
    const auto& source = body.Sources()[i];
    if (source.query || source.unnest || source.sample || source.is_lateral ||
        source.from_nested_join || !source.using_columns.empty() ||
        (source.join_type != JoinType::kInner &&
         source.join_type != JoinType::kCross &&
         source.join_type != JoinType::kLeft) ||
        !aliases.insert(TableKeyFilterKey(source)).second) {
      return std::nullopt;
    }
    auto table = context.GetTable(source.table);
    if (!table.HasValue()) {
      return std::nullopt;
    }
    Schema schema =
        QualifySchema(table.Value()->GetSchema(), TableKeyFilterKey(source));
    for (size_t c = 0; c < schema.ColumnCount(); ++c) {
      locations.emplace_back(i, static_cast<slot_t>(c));
    }
    joined = i == 0 ? schema : joined + schema;
    schemas.push_back(std::move(schema));
    tables.push_back(std::move(table.Value()));
  }
  std::vector<std::vector<slot_t>> needed_cols(body.Sources().size());
  const auto add_needed = [&](const ColumnName& name) {
    const auto off = LocalColumnOffset(joined, name);
    if (!off || *off >= locations.size()) {
      return;
    }
    const auto [src, col] = locations[*off];
    if (std::ranges::find(needed_cols[src], col) == needed_cols[src].end()) {
      needed_cols[src].push_back(col);
    }
  };
  const auto add_expr_cols = [&](const Expression& expr) {
    if (!expr) {
      return;
    }
    for (const ColumnName& name : expr->TouchedColumns()) {
      add_needed(name);
    }
  };
  add_expr_cols(body.WhereClause());
  for (const auto& source : body.Sources()) {
    add_expr_cols(source.join_condition);
  }
  for (const auto& key : body.GroupBy()) {
    if (key && key->Type() == TypeTag::kColumnValue) {
      add_needed(key->AsColumnValue().GetColumnName());
    }
  }
  for (size_t a = 0; a < spec.aggregates.size(); ++a) {
    if (!spec.count_star[a] && spec.aggregates[a]->Child() &&
        spec.aggregates[a]->Child()->Type() == TypeTag::kColumnValue) {
      add_needed(spec.aggregates[a]->Child()->AsColumnValue().GetColumnName());
    }
  }
  for (const auto& item : spec.select_items) {
    if (item && item->Type() == TypeTag::kColumnValue) {
      add_needed(item->AsColumnValue().GetColumnName());
    }
  }
  Schema joined_prefix;
  stores.reserve(body.Sources().size());
  for (size_t i = 0; i < body.Sources().size(); ++i) {
    const auto& source = body.Sources()[i];
    const auto& tbl = tables[i];
    const uint64_t gen = tbl->LayoutGeneration();
    const page_id_t first_pid = tbl->FirstPageId();
    auto store = GetOrBuildLSTableStore(
        context.txn_, *tbl, true,
        !needed_cols[i].empty() ? &needed_cols[i] : nullptr,
        /*allow_block_lazy=*/true);
    if (!store || store->uncommitted_owner_txn != 0 ||
        store->layout_generation != gen || store->first_pid != first_pid ||
        context.txn_.HasAnyPageVersionChains()) {
      return std::nullopt;
    }
    std::shared_ptr<const TlcsFile> backing_tlcs;
    const bool clean_txn =
        context.txn_.IsReadOnly() || context.txn_.WriteSetEmpty();
    if (gen != 0 && !tbl->RowsRewrittenInPlace() && clean_txn) {
      if (auto tlcs = tbl->GetBackingTlcsStore();
          tlcs != nullptr && tlcs->LayoutGeneration() == gen &&
          tlcs->FirstPageId() == first_pid && tlcs->HasColumnSynopses()) {
        backing_tlcs = std::move(tlcs);
      }
    }
    const Schema& schema = schemas[i];
    uint64_t multiplier = std::max<uint64_t>(1, store->total_rows);
    if (i != 0) {
      // A complete unique-key equijoin cannot multiply a preserved row.
      auto terms = SplitConjuncts(source.join_condition);
      if (source.join_type != JoinType::kLeft) {
        auto where = SplitConjuncts(body.WhereClause());
        terms.insert(terms.end(), where.begin(), where.end());
      }
      for (const auto& key : EqualityKeys(joined_prefix, schema, terms)) {
        const bool key_unique_nonnull =
            (key.right < store->column_is_unique_nonnull.size() &&
             store->column_is_unique_nonnull[key.right] != 0) ||
            (backing_tlcs != nullptr &&
             key.right < backing_tlcs->ColumnSynopses().size() &&
             backing_tlcs->ColumnSynopses()[key.right].is_unique_nonnull);
        const Column& left_col = joined_prefix.GetColumn(key.left);
        const Column& right_col = schema.GetColumn(key.right);
        if (!key.null_safe && key.left_offset == 0 && key.right_offset == 0 &&
            left_col.Type() == right_col.Type() &&
            IsSupportedTransferKeyColumn(left_col) &&
            IsSupportedTransferKeyColumn(right_col) && key_unique_nonnull) {
          multiplier = 1;
          break;
        }
      }
    }
    if (multiplier > kMaxCount / row_bound) {
      return std::nullopt;
    }
    row_bound *= multiplier;
    joined_prefix = i == 0 ? schema : joined_prefix + schema;
    stores.push_back(std::move(store));
  }
  const auto resolve = [&](const ColumnName& name) {
    return LocalColumnOffset(joined, name);
  };
  const auto column_domain = [&](size_t slot) -> PushDomain {
    const auto [source, col] = locations[slot];
    const auto& declared = schemas[source].GetColumn(col);
    if (!stores[source]->HasColumn(col)) {
      return PushDomain::kUnknown;
    }
    if (declared.Type() == ValueType::kInt64 ||
        declared.Type() == ValueType::kDouble) {
      if (declared.IsUnsigned()) {
        return PushDomain::kUnknown;
      }
      const bool blocks_ok =
          std::ranges::all_of(stores[source]->blocks, [&](const auto& block) {
            return col < block.columns.size() &&
                   !block.columns[col].is_unsigned &&
                   block.columns[col].type == declared.Type();
          });
      return blocks_ok ? PushDomain::kNumeric : PushDomain::kUnknown;
    }
    if (declared.Type() == ValueType::kDate) {
      const bool blocks_ok =
          std::ranges::all_of(stores[source]->blocks, [&](const auto& block) {
            return col < block.columns.size() &&
                   block.columns[col].type == ValueType::kDate;
          });
      return blocks_ok ? PushDomain::kDate : PushDomain::kUnknown;
    }
    if (IsBinaryVarCharColumn(declared)) {
      const bool blocks_ok =
          std::ranges::all_of(stores[source]->blocks, [&](const auto& block) {
            return col < block.columns.size() &&
                   block.columns[col].type == ValueType::kVarChar;
          });
      return blocks_ok ? PushDomain::kBinaryVarChar : PushDomain::kUnknown;
    }
    return PushDomain::kUnknown;
  };
  const auto numeric_column = [&](size_t slot) {
    return column_domain(slot) == PushDomain::kNumeric;
  };
  const auto transferable_key_type =
      [&](size_t slot) -> std::optional<ValueType> {
    const PushDomain domain = column_domain(slot);
    if (domain == PushDomain::kUnknown) {
      return std::nullopt;
    }
    const auto [source, col] = locations[slot];
    const ValueType type = schemas[source].GetColumn(col).Type();
    if (type == ValueType::kInt64 || type == ValueType::kDate ||
        type == ValueType::kVarChar) {
      return type;
    }
    return std::nullopt;
  };
  const auto resolve_domain = [&](const ColumnName& name) -> PushDomain {
    const auto slot = resolve(name);
    if (!slot) {
      return PushDomain::kUnknown;
    }
    return column_domain(*slot);
  };
  const auto total_predicate = [&](const Expression& predicate) {
    if (!predicate) {
      return true;
    }
    return IsBooleanCompatibleDomain(
        TotalPushExprDomain(predicate, resolve_domain));
  };
  if (!total_predicate(body.WhereClause())) {
    return std::nullopt;
  }
  for (const auto& source : body.Sources()) {
    if (!total_predicate(source.join_condition)) {
      return std::nullopt;
    }
  }
  std::unordered_set<size_t> group_columns;
  for (const auto& key : body.GroupBy()) {
    if (!key || key->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const auto slot = resolve(key->AsColumnValue().GetColumnName());
    if (!slot || column_domain(*slot) == PushDomain::kUnknown) {
      return std::nullopt;
    }
    group_columns.insert(*slot);
  }
  for (size_t a = 0; a < spec.aggregates.size(); ++a) {
    const auto& agg = *spec.aggregates[a];
    if (agg.NeedsGroupContext() || agg.HasInnerGroupBy() ||
        agg.HasWhereFilter() || agg.Distinct()) {
      return std::nullopt;
    }
    if (spec.count_star[a]) {
      continue;
    }
    if (!agg.Child() || agg.Child()->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const auto slot = resolve(agg.Child()->AsColumnValue().GetColumnName());
    if (!slot || column_domain(*slot) == PushDomain::kUnknown) {
      return std::nullopt;
    }
    if (agg.GetType() == AggregationType::kCount ||
        agg.GetType() == AggregationType::kMin ||
        agg.GetType() == AggregationType::kMax) {
      continue;
    }
    if (agg.GetType() != AggregationType::kSum || !numeric_column(*slot)) {
      return std::nullopt;
    }
    const auto [source, col] = locations[*slot];
    const auto magnitude = [](int64_t v) {
      return v < 0 ? uint64_t{0} - static_cast<uint64_t>(v)
                   : static_cast<uint64_t>(v);
    };
    for (size_t bi = 0; bi < stores[source]->blocks.size(); ++bi) {
      const auto& block = stores[source]->blocks[bi];
      const auto& column = block.columns[col];
      auto all_rows_null = [&]() -> bool {
        std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
        const LSTableColumnBlock* resolved =
            stores[source]->ColumnIsLazy(col)
                ? stores[source]->ResolveBlockColumn(bi, col, &transient)
                : &column;
        if (resolved == nullptr) {
          return false;
        }
        for (size_t r = 0; r < block.row_count; ++r) {
          if (!resolved->IsNull(r)) {
            return false;
          }
        }
        return true;
      };
      if (column.type == ValueType::kInt64) {
        if (!column.has_min_max) {
          // All-NULL blocks have no range. Do not infer this from a missing
          // synopsis.
          if (!all_rows_null()) {
            return std::nullopt;
          }
        } else if (std::max(magnitude(column.min_int),
                            magnitude(column.max_int)) >
                   kMaxCount / row_bound) {
          return std::nullopt;
        }
      } else {
        // n*u <= 1/8: twice the exact absolute-sum bound covers rounding in
        // any merge tree. Reject NaN/infinity, including a single input.
        if (row_bound > (uint64_t{1} << 50) || column.has_nan) {
          return std::nullopt;
        }
        if (!column.has_double_min_max) {
          if (!all_rows_null()) {
            return std::nullopt;
          }
        } else {
          const double maximum = std::max(std::abs(column.min_double),
                                          std::abs(column.max_double));
          if (!std::isfinite(maximum) ||
              maximum > std::numeric_limits<double>::max() / 2 /
                            static_cast<double>(row_bound)) {
            return std::nullopt;
          }
        }
      }
    }
  }
  GroupedTransferProof proof{.source = TableKeyFilterKey(body.Sources()[0]),
                             .store = stores[0],
                             .output_columns = {}};
  for (size_t output = 0; output < spec.select_items.size(); ++output) {
    const auto& item = spec.select_items[output];
    if (!item || item->Type() != TypeTag::kColumnValue) {
      continue;
    }
    const auto slot = resolve(item->AsColumnValue().GetColumnName());
    if (slot && group_columns.contains(*slot) && locations[*slot].first == 0) {
      if (const auto key_type = transferable_key_type(*slot)) {
        proof.output_columns.emplace(
            output, TransferColumn{.column = locations[*slot].second,
                                   .type = *key_type});
      }
    }
  }
  return proof;
}

std::shared_ptr<const ScanTupleFilter> TryGroupedPredicateTransfer(
    TransactionContext& context, const SelectStatement& body,
    const std::vector<std::vector<size_t>>& probe_keys,
    const std::vector<std::unique_ptr<GroupedNumericHash>>& builds) {
  const auto proof = ProveGroupedTransfer(context, body);
  if (!proof) {
    return nullptr;
  }
  std::vector<size_t> selected;
  selected.reserve(probe_keys[1].size());
  std::vector<slot_t> columns;
  std::vector<ValueType> column_types;
  for (size_t output : probe_keys[1]) {
    const auto column = proof->output_columns.find(output);
    if (column == proof->output_columns.end()) {
      continue;
    }
    if (!std::ranges::all_of(
            std::span(probe_keys).subspan(1), [&](const auto& keys) {
              return std::ranges::find(keys, output) != keys.end();
            })) {
      continue;
    }
    if (std::ranges::find(selected, output) != selected.end()) {
      continue;
    }
    bool builds_compatible = true;
    for (size_t i = 1; i < builds.size(); ++i) {
      const size_t pos =
          std::ranges::find(probe_keys[i], output) - probe_keys[i].begin();
      const size_t build_col_idx = builds[i]->KeyColumns()[pos];
      const Column& bcol = builds[i]->OutputSchema().GetColumn(build_col_idx);
      if (bcol.Type() == ValueType::kNull && builds[i]->Size() == 0) {
        continue;
      }
      if (bcol.Type() != column->second.type ||
          !IsSupportedTransferKeyColumn(bcol)) {
        builds_compatible = false;
        break;
      }
    }
    if (!builds_compatible) {
      continue;
    }
    selected.push_back(output);
    columns.push_back(column->second.column);
    column_types.push_back(column->second.type);
  }
  if (columns.empty() || columns.size() > ScanTupleFilter::kMaxColumns) {
    return nullptr;
  }
  size_t count = 0;
  for (size_t i = 1; i < builds.size(); ++i) {
    if (builds[i]->Size() > std::numeric_limits<size_t>::max() - count) {
      return nullptr;
    }
    count += builds[i]->Size();
  }
  if (count > std::numeric_limits<size_t>::max() / 10) {
    return nullptr;
  }
  const size_t bits = BloomRuntimeFilter::BitsForKeys(count);
  auto charge = TryReserveQueryMemory((bits / 8) + 1024);
  if (!charge) {
    return nullptr;
  }
  auto filter = std::make_shared<ScanTupleFilter>();
  filter->charge = std::move(charge);
  filter->source = proof->source;
  filter->store = proof->store;
  filter->columns = std::move(columns);
  filter->column_types = column_types;
  std::vector<uint64_t> words(bits / 64, 0);
  bool type_mismatch = false;
  for (size_t i = 1; i < builds.size() && !type_mismatch; ++i) {
    std::array<size_t, ScanTupleFilter::kMaxColumns> positions{};
    for (size_t k = 0; k < selected.size(); ++k) {
      positions[k] =
          std::ranges::find(probe_keys[i], selected[k]) - probe_keys[i].begin();
    }
    builds[i]->ForEachKeyRow(
        [&](std::span<const GroupedNumericHash::Cell> key) {
          if (type_mismatch) {
            return;
          }
          std::array<uint64_t, ScanTupleFilter::kMaxColumns> hashes{};
          for (size_t k = 0; k < selected.size(); ++k) {
            const GroupedNumericHash::Cell& cell = key[positions[k]];
            if (cell.type != column_types[k]) {
              type_mismatch = true;
              return;
            }
            if (cell.type == ValueType::kVarChar) {
              hashes[k] = ScanTupleFilter::HashStringKey(cell.StringView());
            } else {
              hashes[k] = ScanTupleFilter::HashIntKey(
                  std::bit_cast<int64_t>(cell.bits));
            }
          }
          const int64_t fingerprint = ScanTupleFilter::FingerprintHashes(
              std::span(hashes).first(selected.size()));
          for (unsigned h = 0; h < BloomRuntimeFilter::kHashProbes; ++h) {
            const size_t bit =
                BloomRuntimeFilter::Hash(fingerprint, h) & (bits - 1);
            words[bit / 64] |= uint64_t{1} << (bit % 64);
          }
        });
  }
  if (type_mismatch) {
    return nullptr;
  }
  filter->bloom =
      std::make_shared<BloomRuntimeFilter>(std::move(words), bits, count);
  return filter;
}

// Seed reverse transfer from only the preserved input's raw key columns.
// Its unfiltered domain is a superset of every grouped key, so this extra pass
// can prune right-hand inputs without first evaluating/materializing the left.
StatusOr<std::vector<std::shared_ptr<const ScanTupleFilter>>>
BuildReverseGroupedTransfers(
    TransactionContext& context,
    const std::vector<std::shared_ptr<SelectStatement>>& bodies,
    const std::vector<std::vector<size_t>>& probe_keys,
    const std::vector<std::unique_ptr<GroupedNumericHash>>& builds) {
  std::vector<std::shared_ptr<const ScanTupleFilter>> filters(bodies.size());
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_REVERSE_TRANSFER") !=
      nullptr) {
    return filters;
  }
  const auto left = ProveGroupedTransfer(context, *bodies[0]);
  if (!left) {
    return filters;
  }
  std::vector<size_t> selected;
  for (size_t output : probe_keys[1]) {
    if (left->output_columns.contains(output) &&
        std::ranges::find(selected, output) == selected.end() &&
        std::ranges::all_of(
            std::span(probe_keys).subspan(1), [&](const auto& keys) {
              return std::ranges::find(keys, output) != keys.end();
            })) {
      selected.push_back(output);
    }
  }
  if (selected.empty() || selected.size() > ScanTupleFilter::kMaxColumns) {
    return filters;
  }
  std::vector<std::shared_ptr<ScanTupleFilter>> targets(bodies.size());
  bool any = false;
  uint64_t build_scan_rows = 0;
  for (size_t i = 1; i < bodies.size(); ++i) {
    const auto right = ProveGroupedTransfer(context, *bodies[i]);
    if (!right) {
      continue;
    }
    auto filter = std::make_shared<ScanTupleFilter>();
    for (size_t output : selected) {
      const size_t position =
          std::ranges::find(probe_keys[i], output) - probe_keys[i].begin();
      const auto column =
          right->output_columns.find(builds[i]->KeyColumns()[position]);
      if (column == right->output_columns.end() ||
          column->second.type != left->output_columns.at(output).type) {
        break;
      }
      filter->columns.push_back(column->second.column);
      filter->column_types.push_back(column->second.type);
    }
    if (filter->columns.size() != selected.size()) {
      continue;
    }
    filter->source = right->source;
    filter->store = right->store;
    targets[i] = std::move(filter);
    build_scan_rows += std::min<uint64_t>(
        std::numeric_limits<uint64_t>::max() - build_scan_rows,
        right->store->total_rows);
    any = true;
  }
  // Avoid a full preserved-key pass when the build scans are already tiny.
  // This cost gate never participates in the correctness proof above.
  if (!any || build_scan_rows < left->store->total_rows / 8 ||
      left->store->total_rows > std::numeric_limits<size_t>::max() / 10) {
    return filters;
  }
  const size_t bits = BloomRuntimeFilter::BitsForKeys(left->store->total_rows);
  const size_t nblocks = left->store->blocks.size();
  const size_t workers =
      std::max<size_t>(1, std::min(nblocks, ParallelWorkerCount(nblocks)));
  auto charge = TryReserveQueryMemory(((bits / 8) * workers) + 4096);
  if (!charge) {
    return filters;
  }
  std::vector<std::vector<uint64_t>> words;
  words.reserve(workers);
  for (size_t w = 0; w < workers; ++w) {
    words.emplace_back(bits / 64, 0);
  }
  std::vector<slot_t> columns;
  std::vector<ValueType> left_types;
  columns.reserve(selected.size());
  left_types.reserve(selected.size());
  for (size_t output : selected) {
    const TransferColumn& tc = left->output_columns.at(output);
    columns.push_back(tc.column);
    left_types.push_back(tc.type);
  }
  std::atomic<bool> incomplete{false};
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t worker) {
    for (size_t b = nblocks * worker / workers;
         b < nblocks * (worker + 1) / workers; ++b) {
      if (incomplete.load(std::memory_order_relaxed)) {
        break;
      }
      const auto& block = left->store->blocks[b];
      std::vector<std::unique_ptr<LSTableLazyDecodedBlock>> transient;
      std::array<const LSTableColumnBlock*, ScanTupleFilter::kMaxColumns>
          resolved_cols{};
      bool block_ready = true;
      for (size_t k = 0; k < columns.size(); ++k) {
        const slot_t col_idx = columns[k];
        resolved_cols[k] =
            left->store->ColumnIsLazy(col_idx)
                ? left->store->ResolveBlockColumn(b, col_idx, &transient)
                : &block.columns[col_idx];
        if (resolved_cols[k] == nullptr ||
            resolved_cols[k]->type != left_types[k] ||
            (left_types[k] == ValueType::kInt64 &&
             resolved_cols[k]->is_unsigned)) {
          incomplete.store(true, std::memory_order_relaxed);
          block_ready = false;
          break;
        }
      }
      if (!block_ready) {
        break;
      }
      for (size_t r = 0; r < block.row_count; ++r) {
        std::array<uint64_t, ScanTupleFilter::kMaxColumns> hashes{};
        bool valid = true;
        for (size_t k = 0; k < columns.size(); ++k) {
          const LSTableColumnBlock& column = *resolved_cols[k];
          if (column.IsNull(r)) {
            valid = false;
            break;
          }
          if (column.type == ValueType::kVarChar) {
            hashes[k] = ScanTupleFilter::HashStringKey(column.VarcharAt(r));
          } else {
            hashes[k] = ScanTupleFilter::HashIntKey(column.IntAt(r));
          }
        }
        if (!valid) continue;
        const int64_t fingerprint = ScanTupleFilter::FingerprintHashes(
            std::span(hashes).first(columns.size()));
        for (unsigned h = 0; h < BloomRuntimeFilter::kHashProbes; ++h) {
          const size_t bit =
              BloomRuntimeFilter::Hash(fingerprint, h) & (bits - 1);
          words[worker][bit / 64] |= uint64_t{1} << (bit % 64);
        }
      }
    }
  }));
  if (incomplete.load(std::memory_order_relaxed)) {
    // An unresolved lazy block would leave its keys absent from the Bloom
    // filter, causing false-negative pruning on the right side. Abandon the
    // optional reverse-transfer filter so all rows are scanned safely.
    return filters;
  }
  if (workers > 1) {
    RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t worker) {
      const size_t count = bits / 64;
      for (size_t word = count * worker / workers;
           word < count * (worker + 1) / workers; ++word) {
        for (size_t w = 1; w < workers; ++w) {
          words[0][word] |= words[w][word];
        }
      }
    }));
  }
  const auto bloom = std::make_shared<BloomRuntimeFilter>(
      std::move(words[0]), bits, left->store->total_rows);
  for (size_t i = 1; i < targets.size(); ++i) {
    if (!targets[i]) {
      continue;
    }
    targets[i]->charge = charge;
    targets[i]->bloom = bloom;
    filters[i] = std::move(targets[i]);
  }
  if (auto* runtime = context.execution_runtime()) {
    runtime->transfer_seed_rows += left->store->total_rows;
  }
  return filters;
}

}  // namespace

StatusOr<std::optional<Relation>> TryPushGroupedCteJoins(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& inherited_ctes) {
  const auto decline = [&](int line) {
    if (::tinylamb::platform::GetEnv("TINYLAMB_FUSION_DEBUG") != nullptr &&
        statement.Sources().size() >= 2) {
      std::cerr << "[group-push] decline=" << line
                << " sources=" << statement.Sources().size()
                << " ctes=" << statement.WithQueries().size() << "\n";
    }
    return std::optional<Relation>{};
  };
  const auto& sources = statement.Sources();
  if (::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_GROUP_OUTPUT_PUSH") !=
          nullptr ||
      sources.size() < 2 || sources.size() > 8 ||
      (!statement.WithQueries().empty() &&
       statement.WithQueries().size() != sources.size()) ||
      (statement.WithQueries().empty() &&
       !std::ranges::all_of(sources,
                            [](const SelectSource& source) {
                              return source.query != nullptr;
                            })) ||
      !inherited_ctes.empty() || HasWindowFunctions(statement) ||
      statement.Distinct() || !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() || statement.Qualify() ||
      statement.AsStruct() || statement.ForUpdate() ||
      StatementContainsVolatileFunction(statement) ||
      ContainsQuery(statement.WhereClause()) ||
      ContainsQuery(statement.Having()) ||
      !NumericPushPredicate(statement.WhereClause()) ||
      (statement.WhereClause() &&
       !SafeToReduceEvaluationCount(statement.WhereClause()))) {
    return decline(__LINE__);
  }
  for (const auto& item : statement.SelectList()) {
    if (ContainsQuery(item.expression)) {
      return decline(__LINE__);
    }
  }
  for (const auto& term : statement.GroupBy()) {
    if (ContainsQuery(term)) {
      return decline(__LINE__);
    }
  }
  for (const auto& term : statement.OrderBy()) {
    if (ContainsQuery(term.expression)) {
      return decline(__LINE__);
    }
  }
  const bool is_full_join =
      sources.size() == 2 && sources[1].join_type == JoinType::kFull;
  std::vector<Relation> shapes(sources.size());
  std::vector<std::shared_ptr<SelectStatement>> bodies(sources.size());
  std::unordered_set<std::string> seen;
  for (size_t i = 0; i < sources.size(); ++i) {
    const auto& source = sources[i];
    const auto found = statement.WithQueries().find(source.table);
    const auto qualifier = source.alias.empty() ? source.table : source.alias;
    const bool allowed_join =
        i == 0 || source.join_type == JoinType::kLeft ||
        (sources.size() == 2 && i == 1 && source.join_type == JoinType::kFull);
    if ((!source.query && found == statement.WithQueries().end()) ||
        (source.query && !statement.WithQueries().empty()) ||
        !seen.insert(qualifier).second ||
        statement.IsRecursiveWith(source.table) || source.unnest ||
        source.sample || source.is_lateral || source.from_nested_join ||
        !source.using_columns.empty() || !allowed_join) {
      return decline(__LINE__);
    }
    const auto definition = source.query ? source.query : found->second;
    const auto& body = *definition;
    if (body.GroupBy().empty() || body.Having() || body.Qualify() ||
        body.AsStruct() || body.ForUpdate() || body.HasLimit() ||
        body.Offset() != 0 || !body.OrderBy().empty() || body.Distinct() ||
        !body.UnionAll().empty() || body.GetSetOperationTree() ||
        !body.WithQueries().empty() || HasWindowFunctions(body)) {
      return decline(__LINE__);
    }
    std::unordered_set<std::string> refs;
    if (!source.query) {
      CollectCteBodyOuterRefs(statement, source.table, &refs);
    }
    for (const auto& name : refs) {
      if (statement.WithQueries().contains(name)) {
        return decline(__LINE__);
      }
    }
    auto spec = BuildGroupedJoinFusionSpec(body);
    if (!spec.eligible || spec.select_names.empty() ||
        spec.select_names.size() > 32) {
      return decline(__LINE__);
    }
    for (const auto& item : spec.select_items) {
      if (!item || (item->Type() != TypeTag::kColumnValue &&
                    item->Type() != TypeTag::kAggregateExp &&
                    item->Type() != TypeTag::kConstantValue)) {
        return decline(__LINE__);
      }
    }
    std::vector<Column> columns;
    columns.reserve(spec.select_names.size());
    for (const auto& name : spec.select_names) {
      columns.emplace_back(name, ValueType::kNull);
    }
    shapes[i].schema = QualifySchema(Schema("", std::move(columns)), qualifier);
    if (!source.query) {
      bodies[i] = PushSingleUseCtePredicates(context, statement, source.table);
    }
    if (!bodies[i]) {
      bodies[i] = definition;
    }
  }
  std::vector<std::vector<size_t>> probe_keys(sources.size());
  std::vector<std::unique_ptr<GroupedNumericHash>> builds(sources.size());
  for (size_t i = 1; i < sources.size(); ++i) {
    const auto terms = SplitConjuncts(sources[i].join_condition);
    const auto keys = EqualityKeys(shapes[0].schema, shapes[i].schema, terms);
    if (keys.empty() || keys.size() != terms.size() ||
        keys.size() > ScanTupleFilter::kMaxColumns) {
      return decline(__LINE__);
    }
    std::vector<size_t> build_keys;
    for (const auto& key : keys) {
      if (key.null_safe || key.left_offset != 0 || key.right_offset != 0) {
        return decline(__LINE__);
      }
      probe_keys[i].push_back(key.left);
      build_keys.push_back(key.right);
    }
    builds[i] = std::make_unique<GroupedNumericHash>(std::move(build_keys),
                                                     is_full_join);
  }
  // Skip a tuple absent from every nullable side only with a total WHERE
  // conjunct that rejects the all-NULL right sides independently of the left.
  // For FULL OUTER JOIN, also track whether unmatched right rows can ever pass.
  bool reject_unmatched = false;
  bool reject_unmatched_right = false;
  Schema shape = shapes[0].schema;
  for (size_t i = 1; i < shapes.size(); ++i) {
    shape = shape + shapes[i].schema;
  }
  const Row nulls(std::vector<Value>(shape.ColumnCount()));
  const Scope null_scope{.row = &nulls, .schema = &shape};
  const auto where_predicates =
      AnalyzePredicates(statement.WhereClause(), shapes);
  for (const auto& pred : where_predicates) {
    if (!pred.resolved) {
      return decline(__LINE__);
    }
  }
  for (const auto& pred : where_predicates) {
    if (pred.contains_query || !SafeToReduceEvaluationCount(pred.expression)) {
      continue;
    }
    if (!pred.sources.contains(0)) {
      auto value = TryEvaluate(pred.expression, null_scope, nullptr, context,
                               inherited_ctes);
      if (value.HasValue() && !Truthy(value.Value())) {
        reject_unmatched = true;
      }
    }
    if (is_full_join && !pred.sources.contains(1)) {
      auto value = TryEvaluate(pred.expression, null_scope, nullptr, context,
                               inherited_ctes);
      if (value.HasValue() && !Truthy(value.Value())) {
        reject_unmatched_right = true;
      }
    }
  }
  Relation result(context.execution_runtime());
  const auto add_stats = [&](const Relation& input) {
    result.hash_joins += input.hash_joins;
    result.hybrid_hash_joins += input.hybrid_hash_joins;
    result.in_memory_hash_joins += input.in_memory_hash_joins;
    result.nested_loop_joins += input.nested_loop_joins;
    result.join_comparisons += input.join_comparisons;
    result.peak_intermediate_rows =
        std::max(result.peak_intermediate_rows, input.peak_intermediate_rows);
  };
  std::vector<std::shared_ptr<const ScanTupleFilter>> reverse_filters(
      sources.size());
  if (is_full_join ? reject_unmatched_right : reject_unmatched) {
    try {
      ASSIGN_OR_RETURN(
          std::vector<std::shared_ptr<const ScanTupleFilter>>, filters,
          BuildReverseGroupedTransfers(context, bodies, probe_keys, builds));
      reverse_filters = std::move(filters);
    } catch (const std::bad_alloc&) {  // NOLINT(bugprone-empty-catch)
      // Nothing was published: memory pressure keeps the unpruned build.
    }
  }
  for (size_t i = 1; i < sources.size(); ++i) {
    auto sink = builds[i]->Sink();
    sink.input_filter = reverse_filters[i];
    ASSIGN_OR_RETURN(
        Relation, output,
        ExecuteQuery(context, *bodies[i], nullptr, inherited_ctes, &sink));
    RETURN_IF_FAIL(output.GetStatus());
    if (!sink.used || !builds[i]->Supported()) {
      return decline(__LINE__);
    }
    add_stats(output);
    const auto qualifier =
        sources[i].alias.empty() ? sources[i].table : sources[i].alias;
    shapes[i].schema = QualifySchema(builds[i]->OutputSchema(), qualifier);
  }
  struct DirectScalarTerm {
    AggregationType op{AggregationType::kSum};
    bool count_star{false};
    std::optional<BytecodeProgram> program;
  };
  struct DirectScalarSlot {
    int64_t int_sum{0};
    uint64_t uint_sum{0};
    double double_sum{0.0};
    bool has_int{false};
    bool has_uint{false};
    bool has_double{false};
  };
  const bool scalar_agg_candidate =
      StatementIsAggregated(statement) && statement.GroupBy().empty() &&
      !statement.Having() && !statement.Distinct() && !statement.Qualify() &&
      statement.OrderBy().empty() && statement.Offset() == 0 &&
      (!statement.HasLimit() || statement.Limit() >= 1) && BytecodeEnabled() &&
      !statement.SelectList().empty() &&
      ::tinylamb::platform::GetEnv("TINYLAMB_DISABLE_PUSHED_SCALAR_AGG") ==
          nullptr;
  bool use_direct_scalar = false;
  std::vector<DirectScalarTerm> scalar_terms;
  std::vector<std::vector<DirectScalarSlot>> worker_scalars;
  const auto accumulate_scalar = [&](const Row& row,
                                     std::vector<DirectScalarSlot>& slots,
                                     Status* err) {
    for (size_t ti = 0; ti < scalar_terms.size(); ++ti) {
      const DirectScalarTerm& term = scalar_terms[ti];
      DirectScalarSlot& slot = slots[ti];
      if (term.op == AggregationType::kCount && term.count_star) {
        ++slot.int_sum;
        continue;
      }
      StatusOr<Value> val = TryEvaluateRowAuto(*term.program, row);
      if (!val.HasValue()) {
        *err = val.GetStatus();
        return;
      }
      const Value& v = val.Value();
      if (v.IsNull()) {
        continue;
      }
      if (term.op == AggregationType::kCount) {
        ++slot.int_sum;
        continue;
      }
      if (v.type == ValueType::kInt64) {
        // Mirror AggregateAccumulator: one unsigned input (or a sum
        // already in the uint64 domain) moves the whole SUM to uint64,
        // with Int128 arithmetic rejecting anything outside
        // [0, UINT64_MAX]. Signed inputs stay exact in the int64 domain
        // until an unsigned one is seen, so all-signed SUMs keep their
        // signed result domain.
        const bool input_uint = v.IsUnsigned();
        if (slot.has_double) {
          const double addend =
              input_uint ? static_cast<double>(
                               static_cast<uint64_t>(v.value.int_value))
                         : static_cast<double>(v.value.int_value);
          StatusOr<double> next =
              relational_detail::CheckedDoubleSumAdd(slot.double_sum, addend);
          if (!next.HasValue()) {
            *err = next.GetStatus();
            return;
          }
          slot.double_sum = next.Value();
        } else if (input_uint || slot.has_uint) {
          const platform::Int128 prior =
              slot.has_uint ? static_cast<platform::Int128>(slot.uint_sum)
                            : static_cast<platform::Int128>(slot.int_sum);
          const platform::Int128 input =
              input_uint ? static_cast<platform::Int128>(
                               static_cast<uint64_t>(v.value.int_value))
                         : static_cast<platform::Int128>(v.value.int_value);
          const platform::Int128 next = prior + input;
          if (next < 0 ||
              std::cmp_greater(next, std::numeric_limits<uint64_t>::max())) {
            *err =
                StatusError(StatusCode::kIsInfinity, "uint64 overflow in SUM");
            return;
          }
          slot.uint_sum = static_cast<uint64_t>(next);
          slot.has_uint = true;
          slot.has_int = false;
        } else if (slot.has_int) {
          if (__builtin_add_overflow(slot.int_sum, v.value.int_value,
                                     &slot.int_sum)) {
            *err =
                StatusError(StatusCode::kIsInfinity, "integer overflow on '+'");
            return;
          }
        } else {
          slot.int_sum = v.value.int_value;
          slot.has_int = true;
        }
      } else if (v.type == ValueType::kDouble) {
        if (!slot.has_double) {
          slot.double_sum = slot.has_uint  ? static_cast<double>(slot.uint_sum)
                            : slot.has_int ? static_cast<double>(slot.int_sum)
                                           : 0.0;
          slot.has_double = true;
          slot.has_int = false;
          slot.has_uint = false;
        }
        StatusOr<double> next = relational_detail::CheckedDoubleSumAdd(
            slot.double_sum, v.value.double_value);
        if (!next.HasValue()) {
          *err = next.GetStatus();
          return;
        }
        slot.double_sum = next.Value();
      } else {
        *err = StatusError(StatusCode::kInvalidArgument,
                           "SUM requires signed INT64 or DOUBLE input");
        return;
      }
    }
  };
  struct NullSigBit {
    size_t local_col{0};
    uint8_t bit{0};
  };
  struct NullSigContrib {
    Status error{Status::kSuccess};
    bool is_null{true};
    int64_t int_val{0};
  };
  bool use_sig_scalar = false;
  size_t sig_slot_count = 0;
  std::vector<NullSigBit> left_sig_bits;
  std::vector<std::vector<NullSigBit>> build_sig_bits(sources.size());
  std::vector<bool> sig_mask_pass;
  std::vector<NullSigContrib> sig_contribs;
  std::vector<std::array<size_t, 64>> worker_sig_counts;
  std::vector<ExecutionRuntime> runtimes;
  std::vector<Relation> shards;
  std::vector<Row> scratch;
  std::vector<ColumnLookupCache> lookup;
  std::vector<size_t> offsets(sources.size());
  CompiledScanFilter filter;
  std::atomic<bool> supported{true};
  GroupedOutputSink probe_sink{
      .begin = [&](const Schema& schema, size_t,
                   size_t workers) -> StatusOr<bool> {
        if (schema.ColumnCount() != shapes[0].schema.ColumnCount()) {
          return false;
        }
        for (size_t i = 1; i < sources.size(); ++i) {
          const Schema& build_schema = builds[i]->OutputSchema();
          const auto& build_keys = builds[i]->KeyColumns();
          for (size_t k = 0; k < probe_keys[i].size(); ++k) {
            const Column& pcol = schema.GetColumn(probe_keys[i][k]);
            const Column& bcol = build_schema.GetColumn(build_keys[k]);
            const bool p_ok = pcol.Type() == ValueType::kNull ||
                              IsSupportedTransferKeyColumn(pcol);
            const bool b_ok = bcol.Type() == ValueType::kNull ||
                              IsSupportedTransferKeyColumn(bcol);
            if (!p_ok || !b_ok) {
              return false;
            }
            if (pcol.Type() != ValueType::kNull &&
                bcol.Type() != ValueType::kNull && pcol.Type() != bcol.Type()) {
              return false;
            }
          }
        }
        const auto qualifier =
            sources[0].alias.empty() ? sources[0].table : sources[0].alias;
        result.schema = QualifySchema(schema, qualifier);
        for (size_t i = 1; i < sources.size(); ++i) {
          offsets[i] = result.schema.ColumnCount();
          result.schema = result.schema + shapes[i].schema;
        }
        filter = CompileScanFilter(SplitConjuncts(statement.WhereClause()),
                                   result.schema);
        if (scalar_agg_candidate) {
          std::vector<DirectScalarTerm> compiled_terms;
          compiled_terms.reserve(statement.SelectList().size());
          bool all_scalar_ok = true;
          for (const NamedExpression& item : statement.SelectList()) {
            if (!item.expression ||
                item.expression->Type() != TypeTag::kAggregateExp) {
              all_scalar_ok = false;
              break;
            }
            const AggregateExpression& agg =
                item.expression->AsAggregateExpression();
            if (agg.Distinct() || agg.HasWhereFilter() ||
                agg.Having() != AggregateHavingModifier::kNone ||
                !agg.InnerOrderBy().empty() || agg.InnerLimit().has_value() ||
                agg.IgnoreNulls() ||
                (agg.GetType() != AggregationType::kSum &&
                 agg.GetType() != AggregationType::kCount)) {
              all_scalar_ok = false;
              break;
            }
            DirectScalarTerm term;
            term.op = agg.GetType();
            if (agg.GetType() == AggregationType::kCount && IsCountStar(agg)) {
              term.count_star = true;
            } else {
              if (!agg.Child() || ContainsParameterSlot(agg.Child()) ||
                  !SafeToReduceEvaluationCountWithSchema(agg.Child(),
                                                         result.schema)) {
                all_scalar_ok = false;
                break;
              }
              term.program = BytecodeCompiler::CompileRowCached(
                  agg.Child(), result.schema,
                  BytecodeCompiler::Context::kValue);
              if (!term.program.has_value()) {
                all_scalar_ok = false;
                break;
              }
              if (term.op == AggregationType::kSum) {
                const ValueType rt = term.program->ResultType();
                if (rt != ValueType::kInt64 && rt != ValueType::kDouble &&
                    rt != ValueType::kNull) {
                  all_scalar_ok = false;
                  break;
                }
              }
            }
            compiled_terms.push_back(std::move(term));
          }
          if (all_scalar_ok) {
            scalar_terms = std::move(compiled_terms);
            use_direct_scalar = true;
            std::vector<slot_t> sig_slots;
            const auto add_sig_col = [&](const ColumnName& name) -> bool {
              const std::optional<size_t> resolved =
                  LocalColumnOffset(result.schema, name);
              if (!resolved.has_value() ||
                  *resolved >= result.schema.ColumnCount()) {
                return false;
              }
              if (result.schema.GetColumn(*resolved).Type() ==
                  ValueType::kArray) {
                return false;
              }
              if (std::ranges::find(sig_slots, *resolved) == sig_slots.end()) {
                if (sig_slots.size() >= 6) {
                  return false;
                }
                sig_slots.push_back(*resolved);
              }
              return true;
            };
            const auto collect_bool = [&](const Expression& expr,
                                          auto&& self) -> bool {
              if (!expr) {
                return false;
              }
              if (expr->Type() == TypeTag::kUnaryExp) {
                const UnaryExpression& u = expr->AsUnaryExpression();
                if (u.Op() == UnaryOperation::kNot) {
                  return self(u.Child(), self);
                }
                if (u.Op() == UnaryOperation::kIsNull ||
                    u.Op() == UnaryOperation::kIsNotNull) {
                  if (!u.Child()) {
                    return false;
                  }
                  if (u.Child()->Type() == TypeTag::kColumnValue) {
                    return add_sig_col(
                        u.Child()->AsColumnValue().GetColumnName());
                  }
                  return self(u.Child(), self);
                }
                return false;
              }
              if (expr->Type() == TypeTag::kBinaryExp) {
                const BinaryExpression& b = expr->AsBinaryExpression();
                return (b.Op() == BinaryOperation::kAnd ||
                        b.Op() == BinaryOperation::kOr) &&
                       self(b.Left(), self) && self(b.Right(), self);
              }
              return false;
            };
            const auto collect_val = [&](const Expression& expr,
                                         auto&& self) -> bool {
              if (!expr) {
                return false;
              }
              switch (expr->Type()) {
                case TypeTag::kConstantValue:
                  return true;
                case TypeTag::kCastExp:
                  return self(expr->AsCastExpression().Child(), self);
                case TypeTag::kCaseExp: {
                  const CaseExpression& c = expr->AsCaseExpression();
                  for (const auto& [w, t] : c.when_clauses_) {
                    if (!collect_bool(w, collect_bool) || !self(t, self)) {
                      return false;
                    }
                  }
                  return !c.else_clause_ || self(c.else_clause_, self);
                }
                default:
                  return false;
              }
            };
            bool sig_ok = true;
            if (statement.WhereClause()) {
              if (ContainsParameterSlot(statement.WhereClause()) ||
                  !SafeToReduceEvaluationCountWithSchema(
                      statement.WhereClause(), result.schema)) {
                sig_ok = false;
              } else {
                for (const Expression& conj :
                     SplitConjuncts(statement.WhereClause())) {
                  if (!collect_bool(conj, collect_bool)) {
                    sig_ok = false;
                    break;
                  }
                }
              }
            }
            for (size_t ti = 0; ti < scalar_terms.size() && sig_ok; ++ti) {
              if (scalar_terms[ti].count_star) {
                continue;
              }
              const Expression& child = statement.SelectList()[ti]
                                            .expression->AsAggregateExpression()
                                            .Child();
              if (scalar_terms[ti].op == AggregationType::kCount &&
                  child->Type() == TypeTag::kColumnValue) {
                sig_ok = add_sig_col(child->AsColumnValue().GetColumnName());
              } else {
                sig_ok = collect_val(child, collect_val);
              }
            }
            if (sig_ok) {
              const size_t n_masks = size_t{1} << sig_slots.size();
              const size_t n_terms = scalar_terms.size();
              sig_mask_pass.assign(n_masks, true);
              sig_contribs.assign(n_masks * n_terms, NullSigContrib{});
              Row dummy_row(std::vector<Value>(result.schema.ColumnCount()));
              ColumnLookupCache dummy_lookup;
              for (size_t mask = 0; mask < n_masks && sig_ok; ++mask) {
                for (size_t b = 0; b < sig_slots.size(); ++b) {
                  const slot_t col = sig_slots[b];
                  if ((mask & (size_t{1} << b)) == 0) {
                    dummy_row.values_[col] = Value();
                    continue;
                  }
                  switch (result.schema.GetColumn(col).Type()) {
                    case ValueType::kDouble:
                      dummy_row.values_[col] = Value(1.0);
                      break;
                    case ValueType::kVarChar:
                      dummy_row.values_[col] = Value("a");
                      break;
                    case ValueType::kDate:
                      dummy_row.values_[col] = Value::DateFromDays(0);
                      break;
                    default:
                      dummy_row.values_[col] = Value(int64_t{1});
                      break;
                  }
                }
                if (statement.WhereClause()) {
                  Status dummy_err = Status::kSuccess;
                  sig_mask_pass[mask] = MatchScanFilter(
                      dummy_row, result.schema, filter, nullptr, context,
                      inherited_ctes, &dummy_err, &dummy_lookup);
                  if (!dummy_err.ok()) {
                    sig_ok = false;
                    break;
                  }
                }
                if (!sig_mask_pass[mask]) {
                  continue;
                }
                for (size_t ti = 0; ti < n_terms; ++ti) {
                  NullSigContrib& c = sig_contribs[(mask * n_terms) + ti];
                  if (scalar_terms[ti].count_star) {
                    c.is_null = false;
                    c.int_val = 1;
                    continue;
                  }
                  StatusOr<Value> val =
                      TryEvaluateRowAuto(*scalar_terms[ti].program, dummy_row);
                  if (!val.HasValue()) {
                    c.error = val.GetStatus();
                    continue;
                  }
                  const Value& v = val.Value();
                  if (v.IsNull()) {
                    c.is_null = true;
                  } else if (scalar_terms[ti].op == AggregationType::kCount) {
                    c.is_null = false;
                    c.int_val = 1;
                  } else if (v.type == ValueType::kInt64 && !v.IsUnsigned()) {
                    c.is_null = false;
                    c.int_val = v.value.int_value;
                  } else {
                    sig_ok = false;
                    break;
                  }
                }
              }
            }
            if (sig_ok) {
              sig_slot_count = sig_slots.size();
              left_sig_bits.clear();
              for (auto& bits : build_sig_bits) {
                bits.clear();
              }
              for (size_t b = 0; b < sig_slots.size(); ++b) {
                const slot_t col = sig_slots[b];
                if (col < shapes[0].schema.ColumnCount()) {
                  left_sig_bits.push_back(
                      {.local_col = col, .bit = static_cast<uint8_t>(b)});
                } else {
                  bool placed = false;
                  for (size_t s = 1; s < sources.size(); ++s) {
                    if (col >= offsets[s] &&
                        col < offsets[s] + shapes[s].schema.ColumnCount()) {
                      build_sig_bits[s].push_back(
                          {.local_col = col - offsets[s],
                           .bit = static_cast<uint8_t>(b)});
                      placed = true;
                      break;
                    }
                  }
                  if (!placed) {
                    sig_ok = false;
                  }
                }
              }
            }
            if (sig_ok) {
              worker_sig_counts.assign(workers, std::array<size_t, 64>{});
              use_sig_scalar = true;
            } else {
              worker_scalars.assign(
                  workers, std::vector<DirectScalarSlot>(scalar_terms.size()));
            }
          }
        }
        runtimes.resize(workers);
        if (!use_direct_scalar) {
          shards.resize(workers);
          for (size_t w = 0; w < workers; ++w) {
            shards[w].set_runtime(&runtimes[w]);
          }
        }
        scratch.resize(workers);
        lookup.resize(workers);
        for (size_t w = 0; w < workers; ++w) {
          scratch[w].values_.resize(result.schema.ColumnCount());
        }
        return true;
      },
      .push = [&](size_t worker, size_t,
                  std::span<const Value> cells) -> Status {
        const size_t width = shapes[0].schema.ColumnCount();
        Row& row = scratch[worker];
        Status error = Status::kSuccess;
        for (size_t r = 0; r < cells.size() / width; ++r) {
          const auto input = cells.subspan(r * width, width);
          bool valid = true;
          for (const Value& cell : input) {
            valid &= GroupedNumericHash::IsSupportedPayloadValue(cell);
          }
          for (size_t i = 1; i < sources.size(); ++i) {
            for (size_t k : probe_keys[i]) {
              valid &= input[k].IsNull() ||
                       GroupedNumericHash::IsSupportedKeyValue(input[k]);
            }
          }
          if (!valid) {
            supported.store(false, std::memory_order_relaxed);
            continue;
          }
          if (use_sig_scalar) {
            uint32_t base_mask = 0;
            for (const NullSigBit& sig : left_sig_bits) {
              if (!input[sig.local_col].IsNull()) {
                base_mask |= (uint32_t{1} << sig.bit);
              }
            }
            const auto probe_sig = [&](auto&& self, size_t index, uint32_t mask,
                                       bool any_match) -> void {
              if (index == sources.size()) {
                if (reject_unmatched && !any_match) {
                  return;
                }
                ++worker_sig_counts[worker][mask];
                return;
              }
              bool matched = false;
              const auto& bits = build_sig_bits[index];
              builds[index]->Matches(
                  input, probe_keys[index],
                  [&](std::span<const GroupedNumericHash::Cell> values) {
                    matched = true;
                    uint32_t next_mask = mask;
                    for (const NullSigBit& sig : bits) {
                      if (values[sig.local_col].type != ValueType::kNull) {
                        next_mask |= (uint32_t{1} << sig.bit);
                      }
                    }
                    self(self, index + 1, next_mask, true);
                  });
              if (!matched) {
                self(self, index + 1, mask, any_match);
              }
            };
            probe_sig(probe_sig, 1, base_mask, false);
            continue;
          }
          std::copy(input.begin(), input.end(), row.values_.begin());
          const auto probe = [&](auto&& self, size_t index,
                                 bool any_match) -> void {
            if (!error.ok()) {
              return;
            }
            if (index == sources.size()) {
              if (reject_unmatched && !any_match) {
                return;
              }
              if (MatchScanFilter(row, result.schema, filter, nullptr, context,
                                  inherited_ctes, &error, &lookup[worker])) {
                if (use_direct_scalar) {
                  accumulate_scalar(row, worker_scalars[worker], &error);
                } else {
                  shards[worker].AddRow(row);
                  if (!shards[worker].GetStatus().ok()) {
                    error = shards[worker].GetStatus();
                  }
                }
              }
              return;
            }
            bool matched = false;
            builds[index]->Matches(
                input, probe_keys[index],
                [&](std::span<const GroupedNumericHash::Cell> values) {
                  matched = true;
                  for (size_t c = 0; c < values.size(); ++c) {
                    row.values_[offsets[index] + c] = values[c].Get();
                  }
                  self(self, index + 1, true);
                });
            if (!matched) {
              for (size_t c = 0; c < builds[index]->Width(); ++c) {
                row.values_[offsets[index] + c] = Value();
              }
              self(self, index + 1, any_match);
            }
          };
          probe(probe, 1, false);
          RETURN_IF_FAIL(error);
        }
        return Status::kSuccess;
      }};
  if (reject_unmatched) {
    // Build completion precedes the probe scan. A memory/proof refusal keeps
    // the existing unpruned route; no partial filter is ever published.
    try {
      probe_sink.input_filter =
          TryGroupedPredicateTransfer(context, *bodies[0], probe_keys, builds);
    } catch (const std::bad_alloc&) {
      probe_sink.input_filter.reset();
    }
  }
  ASSIGN_OR_RETURN(
      Relation, output,
      ExecuteQuery(context, *bodies[0], nullptr, inherited_ctes, &probe_sink));
  RETURN_IF_FAIL(output.GetStatus());
  if (!probe_sink.used || !supported.load(std::memory_order_relaxed)) {
    return decline(__LINE__);
  }
  add_stats(output);
  if (is_full_join && !reject_unmatched_right && builds[1]->Size() > 0) {
    const size_t total_right = builds[1]->Size();
    const size_t right_workers =
        total_right >= 8192
            ? std::min<size_t>(ParallelWorkerCount(total_right / 8192),
                               total_right)
            : 1;
    std::vector<Row> right_scratch(right_workers);
    std::vector<ColumnLookupCache> right_lookup(right_workers);
    std::vector<Relation> right_shards;
    std::vector<ExecutionRuntime> right_runtimes(right_workers);
    std::vector<std::vector<DirectScalarSlot>> right_scalars;
    std::vector<std::array<size_t, 64>> right_sig_counts;
    if (use_sig_scalar) {
      right_sig_counts.assign(right_workers, std::array<size_t, 64>{});
    } else if (use_direct_scalar) {
      right_scalars.assign(right_workers,
                           std::vector<DirectScalarSlot>(scalar_terms.size()));
    } else {
      right_shards.resize(right_workers);
      for (size_t w = 0; w < right_workers; ++w) {
        right_shards[w].set_runtime(&right_runtimes[w]);
        right_shards[w].schema = result.schema;
      }
    }
    if (!use_sig_scalar) {
      for (size_t w = 0; w < right_workers; ++w) {
        right_scratch[w].values_.resize(result.schema.ColumnCount());
      }
    }
    std::vector<Status> right_errors(right_workers, Status::kSuccess);
    RETURN_IF_FAIL(RunParallelTasks(right_workers, [&](size_t w) {
      const size_t begin = (total_right * w) / right_workers;
      const size_t end = (total_right * (w + 1)) / right_workers;
      if (use_sig_scalar) {
        const auto& bits = build_sig_bits[1];
        auto& counts = right_sig_counts[w];
        for (size_t r = begin; r < end; ++r) {
          if (builds[1]->IsMatched(r)) continue;
          const auto cells = builds[1]->RowCells(r);
          uint32_t mask = 0;
          for (const NullSigBit& sig : bits) {
            if (cells[sig.local_col].type != ValueType::kNull) {
              mask |= (uint32_t{1} << sig.bit);
            }
          }
          ++counts[mask];
        }
        return;
      }
      Row& row = right_scratch[w];
      Status& err = right_errors[w];
      for (size_t r = begin; r < end && err.ok(); ++r) {
        if (builds[1]->IsMatched(r)) continue;
        const auto cells = builds[1]->RowCells(r);
        for (size_t c = 0; c < cells.size(); ++c) {
          row.values_[offsets[1] + c] = cells[c].Get();
        }
        if (MatchScanFilter(row, result.schema, filter, nullptr, context,
                            inherited_ctes, &err, &right_lookup[w])) {
          if (use_direct_scalar) {
            accumulate_scalar(row, right_scalars[w], &err);
          } else {
            right_shards[w].AddRow(row);
            if (!right_shards[w].GetStatus().ok()) {
              err = right_shards[w].GetStatus();
            }
          }
        }
      }
    }));
    for (const Status& st : right_errors) {
      RETURN_IF_FAIL(st);
    }
    if (use_sig_scalar) {
      for (const auto& rc : right_sig_counts) {
        worker_sig_counts.push_back(rc);
      }
    } else if (use_direct_scalar) {
      for (auto& ws : right_scalars) {
        worker_scalars.push_back(std::move(ws));
      }
    } else {
      for (size_t w = 0; w < right_workers; ++w) {
        shards.push_back(std::move(right_shards[w]));
        runtimes.push_back(std::move(right_runtimes[w]));
      }
    }
  }
  if (!sources.empty()) {
    result.hash_joins += sources.size() - 1;
    result.in_memory_hash_joins += sources.size() - 1;
  }
  if (auto* runtime = context.execution_runtime()) {
    ++runtime->pushed_group_joins;
  }
  if (use_direct_scalar) {
    if (use_sig_scalar) {
      const size_t n_masks = size_t{1} << sig_slot_count;
      const size_t n_terms = scalar_terms.size();
      std::array<size_t, 64> total_sig_counts{};
      for (const auto& wc : worker_sig_counts) {
        for (size_t m = 0; m < n_masks; ++m) {
          total_sig_counts[m] += wc[m];
        }
      }
      std::vector<DirectScalarSlot> merged(n_terms);
      for (size_t m = 0; m < n_masks; ++m) {
        const size_t count = total_sig_counts[m];
        if (count == 0 || !sig_mask_pass[m]) {
          continue;
        }
        for (size_t ti = 0; ti < n_terms; ++ti) {
          const NullSigContrib& c = sig_contribs[(m * n_terms) + ti];
          if (!c.error.ok()) {
            return c.error;
          }
          if (c.is_null) {
            continue;
          }
          DirectScalarSlot& slot = merged[ti];
          if (scalar_terms[ti].op == AggregationType::kCount) {
            if (count >
                    static_cast<size_t>(std::numeric_limits<int64_t>::max()) ||
                __builtin_add_overflow(
                    slot.int_sum, static_cast<int64_t>(count), &slot.int_sum)) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow on '+'");
            }
          } else {
            int64_t term_delta = 0;
            if (count >
                    static_cast<size_t>(std::numeric_limits<int64_t>::max()) ||
                __builtin_mul_overflow(static_cast<int64_t>(count), c.int_val,
                                       &term_delta) ||
                __builtin_add_overflow(slot.int_sum, term_delta,
                                       &slot.int_sum)) {
              return StatusError(StatusCode::kIsInfinity,
                                 "integer overflow on '+'");
            }
            slot.has_int = true;
          }
        }
      }
      worker_scalars.assign(1, merged);
    }
    std::vector<Value> final_values;
    final_values.reserve(scalar_terms.size());
    for (size_t ti = 0; ti < scalar_terms.size(); ++ti) {
      if (scalar_terms[ti].op == AggregationType::kCount) {
        int64_t total_count = 0;
        for (const auto& ws : worker_scalars) {
          if (__builtin_add_overflow(total_count, ws[ti].int_sum,
                                     &total_count)) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer overflow on '+'");
          }
        }
        final_values.emplace_back(total_count);
      } else {
        bool any_int = false;
        bool any_uint = false;
        bool any_double = false;
        int64_t int_sum = 0;
        uint64_t uint_sum = 0;
        double double_sum = 0.0;
        for (const auto& ws : worker_scalars) {
          const DirectScalarSlot& slot = ws[ti];
          if (slot.has_double) {
            if (!any_double) {
              double_sum = any_uint  ? static_cast<double>(uint_sum)
                           : any_int ? static_cast<double>(int_sum)
                                     : 0.0;
              any_double = true;
              any_int = false;
              any_uint = false;
            }
            ASSIGN_OR_RETURN(double, next,
                             relational_detail::CheckedDoubleSumAdd(
                                 double_sum, slot.double_sum));
            double_sum = next;
          } else if (slot.has_uint) {
            if (any_double) {
              ASSIGN_OR_RETURN(
                  double, next,
                  relational_detail::CheckedDoubleSumAdd(
                      double_sum, static_cast<double>(slot.uint_sum)));
              double_sum = next;
            } else {
              const platform::Int128 prior =
                  any_uint  ? static_cast<platform::Int128>(uint_sum)
                  : any_int ? static_cast<platform::Int128>(int_sum)
                            : platform::Int128{0};
              const platform::Int128 next =
                  prior + static_cast<platform::Int128>(slot.uint_sum);
              if (next < 0 || std::cmp_greater(
                                  next, std::numeric_limits<uint64_t>::max())) {
                return StatusError(StatusCode::kIsInfinity,
                                   "uint64 overflow in SUM");
              }
              uint_sum = static_cast<uint64_t>(next);
              any_uint = true;
              any_int = false;
            }
          } else if (slot.has_int) {
            if (any_double) {
              ASSIGN_OR_RETURN(
                  double, next,
                  relational_detail::CheckedDoubleSumAdd(
                      double_sum, static_cast<double>(slot.int_sum)));
              double_sum = next;
            } else if (any_uint) {
              const platform::Int128 next =
                  static_cast<platform::Int128>(uint_sum) +
                  static_cast<platform::Int128>(slot.int_sum);
              if (next < 0 || std::cmp_greater(
                                  next, std::numeric_limits<uint64_t>::max())) {
                return StatusError(StatusCode::kIsInfinity,
                                   "uint64 overflow in SUM");
              }
              uint_sum = static_cast<uint64_t>(next);
            } else {
              if (__builtin_add_overflow(int_sum, slot.int_sum, &int_sum)) {
                return StatusError(StatusCode::kIsInfinity,
                                   "integer overflow on '+'");
              }
              any_int = true;
            }
          }
        }
        if (any_double) {
          final_values.emplace_back(double_sum);
        } else if (any_uint) {
          final_values.push_back(
              Value(static_cast<int64_t>(uint_sum)).WithUnsigned());
        } else if (any_int) {
          final_values.emplace_back(int_sum);
        } else {
          final_values.emplace_back();
        }
      }
    }
    Relation finished(context.execution_runtime());
    CopyExecutionStats(&finished, result);
    std::vector<Column> output_columns;
    output_columns.reserve(statement.SelectList().size());
    for (size_t ti = 0; ti < statement.SelectList().size(); ++ti) {
      const NamedExpression& item = statement.SelectList()[ti];
      output_columns.push_back(ProjectionExpressionColumn(
          ProjectionName(item, ti), item.expression, result.schema));
    }
    finished.AddRow(Row(std::move(final_values)));
    RefineProjectionTypes(finished, output_columns);
    finished.schema = Schema("", std::move(output_columns));
    RETURN_IF_FAIL(finished.GetStatus());
    return std::optional<Relation>(std::move(finished));
  }
  for (size_t w = 0; w < shards.size(); ++w) {
    RETURN_IF_FAIL(shards[w].FinishSpill());
    RETURN_IF_FAIL(shards[w].GetStatus());
    if (shards[w].HasSpill()) {
      RETURN_IF_FAIL(
          shards[w].ForEachRow([&](const Row& row) { result.AddRow(row); }));
    } else {
      result.MergeInMemoryShard(std::move(shards[w]));
    }
    if (auto* runtime = context.execution_runtime()) {
      runtime->relation_spills += runtimes[w].relation_spills;
    }
  }
  ASSIGN_OR_RETURN(Relation, finished,
                   FinishQuery(context, statement, std::move(result), nullptr,
                               inherited_ctes, false));
  RETURN_IF_FAIL(finished.FinishSpill());
  RETURN_IF_FAIL(finished.GetStatus());
  return std::optional<Relation>(std::move(finished));
}

// Lean proof:
//   lean/TinylambOpt/ResearchProofs/SurrogateKeyChannelPivotLateDim.lean
// Multi-channel 2-year surrogate-key pivot with late dimension fetch
// (TPC-DS Q04, Q11, Q74):
//   WITH ch_0 AS (SELECT dim_cols, d_year, SUM(fact_expr_0) AS yt, 's' ...
//                 FROM customer, fact_0, date_dim
//                 WHERE c_customer_sk = fk_dim AND fk_date = d_date_sk
//                   [AND d_year IN (y1, y2)] GROUP BY ...),
//        ch_1 AS (...), ...
//   SELECT dim_cols FROM ch_0 AS a0, ch_0 AS a1, ch_1 AS b0, ch_1 AS b1, ...
//   WHERE <join_col equated across all 2*M aliases>
//     AND <year_col = y1 / y2> AND <y1.yt > 0> AND <ratio comparisons>
//   ORDER BY ... LIMIT K
//
// Verifies runtime uniqueness of (dim.pk, dim.join_col) in parallel, scans
// fact channels smallest-first with progressive `live_sk` semi-filtering and
// 64-shard L2-resident accumulation (streaming TLCS when not resident), then
// late-materializes projected dim columns only for the surviving customers.
StatusOr<std::optional<Relation>> TryExecuteSurrogateChannelPivot(
    TransactionContext& context, const SelectStatement& statement,
    const CteMap& ctes) {
  if (::tinylamb::platform::GetEnv(
          "TINYLAMB_DISABLE_SURROGATE_CHANNEL_PIVOT") != nullptr) {
    return std::optional<Relation>{};
  }
  if (!ctes.empty() || statement.WithQueries().empty() ||
      !statement.UnionAll().empty() ||
      statement.GetSetOperationTree() != nullptr || !statement.WhereClause() ||
      !statement.GroupBy().empty() || statement.Having() ||
      statement.Distinct() || statement.HasDistinctOn() ||
      statement.Offset() != 0 || statement.Qualify() || statement.WithTies() ||
      statement.AsStruct() || statement.ForUpdate() ||
      HasWindowFunctions(statement) ||
      StatementContainsVolatileFunction(statement) ||
      statement.SelectList().empty()) {
    return std::optional<Relation>{};
  }
  const size_t n_sources = statement.Sources().size();
  if (n_sources < 4 || (n_sources % 2) != 0 || n_sources > 8) {
    return std::optional<Relation>{};
  }
  const size_t num_channels = n_sources / 2;

  // Map each outer source alias to one of the M non-recursive CTEs, requiring
  // each CTE to appear exactly twice (once per year).
  struct OuterSite {
    std::string alias;
    std::string cte_name;
    size_t channel{0};
    std::optional<int64_t> bound_year;
    bool has_gt_zero{false};
  };
  std::vector<OuterSite> sites;
  sites.reserve(n_sources);
  std::unordered_map<std::string, size_t> cte_to_ch;
  std::vector<std::string> ch_cte_names;
  std::vector<size_t> ch_ref_counts;
  std::unordered_map<std::string, size_t> alias_to_site;
  for (const SelectSource& src : statement.Sources()) {
    if (src.query != nullptr || src.table.empty() || src.unnest ||
        src.is_lateral || src.sample.has_value() ||
        !src.using_columns.empty() || src.from_nested_join ||
        src.join_condition != nullptr ||
        (src.join_type != JoinType::kCross &&
         src.join_type != JoinType::kInner)) {
      return std::optional<Relation>{};
    }
    const auto cte_it = statement.WithQueries().find(src.table);
    if (cte_it == statement.WithQueries().end() || cte_it->second == nullptr ||
        statement.IsRecursiveWith(src.table)) {
      return std::optional<Relation>{};
    }
    const std::string al =
        AsciiToLower(src.alias.empty() ? src.table : src.alias);
    if (alias_to_site.contains(al)) {
      return std::optional<Relation>{};
    }
    size_t ch = 0;
    if (const auto it = cte_to_ch.find(src.table); it != cte_to_ch.end()) {
      ch = it->second;
    } else {
      ch = ch_cte_names.size();
      cte_to_ch.emplace(src.table, ch);
      ch_cte_names.push_back(src.table);
      ch_ref_counts.push_back(0);
    }
    ++ch_ref_counts[ch];
    alias_to_site.emplace(al, sites.size());
    sites.push_back(OuterSite{.alias = al,
                              .cte_name = src.table,
                              .channel = ch,
                              .bound_year = std::nullopt,
                              .has_gt_zero = false});
  }
  if (ch_cte_names.size() != num_channels) {
    return std::optional<Relation>{};
  }
  for (size_t cnt : ch_ref_counts) {
    if (cnt != 2) {
      return std::optional<Relation>{};
    }
  }

  // Helper: evaluate a closed numeric constant expression (e.g. `2001 + 1`).
  auto eval_const_num = [](const Expression& e,
                           auto& self) -> std::optional<Value> {
    if (!e) {
      return std::nullopt;
    }
    if (e->Type() == TypeTag::kConstantValue) {
      const Value& v = e->AsConstantValue().GetValue();
      if (v.IsNull() || v.IsUnsigned() ||
          (v.type != ValueType::kInt64 && v.type != ValueType::kDouble)) {
        return std::nullopt;
      }
      return v;
    }
    if (e->Type() == TypeTag::kUnaryExp) {
      const auto& ue = e->AsUnaryExpression();
      auto c = self(ue.Child(), self);
      if (!c) {
        return std::nullopt;
      }
      if (ue.Op() == UnaryOperation::kMinus) {
        if (c->type == ValueType::kInt64) {
          if (c->value.int_value == std::numeric_limits<int64_t>::min()) {
            return std::nullopt;
          }
          return Value(-c->value.int_value);
        }
        return Value(-c->value.double_value);
      }
      return std::nullopt;
    }
    if (e->Type() == TypeTag::kBinaryExp) {
      const auto& be = e->AsBinaryExpression();
      auto l = self(be.Left(), self);
      auto r = self(be.Right(), self);
      if (!l || !r) {
        return std::nullopt;
      }
      const bool both_int =
          l->type == ValueType::kInt64 && r->type == ValueType::kInt64;
      const double ld = both_int
                            ? static_cast<double>(l->value.int_value)
                            : (l->type == ValueType::kInt64
                                   ? static_cast<double>(l->value.int_value)
                                   : l->value.double_value);
      const double rd = both_int
                            ? static_cast<double>(r->value.int_value)
                            : (r->type == ValueType::kInt64
                                   ? static_cast<double>(r->value.int_value)
                                   : r->value.double_value);
      int64_t iv = 0;
      switch (be.Op()) {
        case BinaryOperation::kAdd:
          if (both_int) {
            return __builtin_add_overflow(l->value.int_value,
                                          r->value.int_value, &iv)
                       ? std::nullopt
                       : std::optional<Value>(Value(iv));
          }
          return Value(ld + rd);
        case BinaryOperation::kSubtract:
          if (both_int) {
            return __builtin_sub_overflow(l->value.int_value,
                                          r->value.int_value, &iv)
                       ? std::nullopt
                       : std::optional<Value>(Value(iv));
          }
          return Value(ld - rd);
        case BinaryOperation::kMultiply:
          if (both_int) {
            return __builtin_mul_overflow(l->value.int_value,
                                          r->value.int_value, &iv)
                       ? std::nullopt
                       : std::optional<Value>(Value(iv));
          }
          return Value(ld * rd);
        case BinaryOperation::kDivide:
          return rd != 0.0 ? std::optional<Value>(Value(ld / rd))
                           : std::nullopt;
        default:
          return std::nullopt;
      }
    }
    return std::nullopt;
  };
  auto eval_const_int = [&](const Expression& e) -> std::optional<int64_t> {
    auto v = eval_const_num(e, eval_const_num);
    if (v && v->type == ValueType::kInt64) {
      return v->value.int_value;
    }
    return std::nullopt;
  };

  // Arithmetic fact-expression evaluator (supports +, -, *, / over fact
  // numeric columns and numeric constants).
  struct FactExprOp {
    enum class Kind : uint8_t { kCol, kConst, kAdd, kSub, kMul, kDiv };
    Kind kind{Kind::kConst};
    uint8_t col_idx{0};
    bool col_is_double{false};
    double cval{0.0};
    int16_t left{-1};
    int16_t right{-1};
  };
  struct ChannelSpec {
    std::shared_ptr<Table> fact_tbl;
    Schema fact_schema;
    slot_t fk_dim{0};
    slot_t fk_date{0};
    std::vector<slot_t> expr_cols;
    std::vector<FactExprOp> expr_ops;
    int16_t expr_root{-1};
    std::optional<std::string> tag_col_name;
    std::optional<std::string> tag_const_val;
    std::vector<int64_t> cte_year_filter;  // empty if unfiltered in CTE
    std::optional<int64_t> cte_year_lo;
    std::optional<int64_t> cte_year_hi;
  };

  std::string dim_tbl_name;
  std::shared_ptr<Table> dim_tbl;
  Schema dim_schema;
  slot_t dim_pk{0};
  std::string date_tbl_name;
  std::shared_ptr<Table> date_tbl;
  Schema date_schema;
  slot_t date_pk{0};
  slot_t date_year_slot{0};
  std::string out_year_col;
  std::string out_agg_col;
  std::unordered_map<std::string, slot_t> out_dim_col_to_slot;
  std::vector<ChannelSpec> channels(num_channels);

  for (size_t ch = 0; ch < num_channels; ++ch) {
    const SelectStatement& body = *statement.WithQueries().at(ch_cte_names[ch]);
    if (!body.WithQueries().empty() || !body.UnionAll().empty() ||
        body.GetSetOperationTree() != nullptr || !body.WhereClause() ||
        body.GroupBy().empty() || body.IsGroupAll() || body.Having() ||
        body.Distinct() || body.HasDistinctOn() || body.HasLimit() ||
        body.Offset() != 0 || body.Qualify() || HasWindowFunctions(body) ||
        body.Sources().size() != 3) {
      return std::optional<Relation>{};
    }
    struct SrcRef {
      std::string tbl_name;
      std::string alias;
      std::shared_ptr<Table> tbl;
      Schema schema;
    };
    std::array<SrcRef, 3> bsrcs;
    for (size_t i = 0; i < 3; ++i) {
      const SelectSource& s = body.Sources()[i];
      if (s.query != nullptr || s.table.empty() || s.unnest || s.is_lateral ||
          s.sample.has_value() || !s.using_columns.empty() ||
          s.from_nested_join || s.join_condition != nullptr ||
          (s.join_type != JoinType::kCross &&
           s.join_type != JoinType::kInner) ||
          statement.WithQueries().contains(s.table)) {
        return std::optional<Relation>{};
      }
      ASSIGN_OR_RETURN(std::shared_ptr<Table>, t, context.GetTable(s.table));
      if (!t) {
        return std::optional<Relation>{};
      }
      bsrcs[i] =
          SrcRef{.tbl_name = AsciiToLower(s.table),
                 .alias = AsciiToLower(s.alias.empty() ? s.table : s.alias),
                 .tbl = std::move(t),
                 .schema = {}};
      bsrcs[i].schema = bsrcs[i].tbl->GetSchema();
    }
    auto resolve_col =
        [&](const ColumnName& cn) -> std::optional<std::pair<size_t, slot_t>> {
      std::optional<std::pair<size_t, slot_t>> found;
      for (size_t i = 0; i < 3; ++i) {
        if (!cn.schema.empty() &&
            !IdentifierEquals(cn.schema, bsrcs[i].alias) &&
            !IdentifierEquals(cn.schema, bsrcs[i].tbl_name)) {
          continue;
        }
        for (slot_t c = 0; c < bsrcs[i].schema.ColumnCount(); ++c) {
          if (IdentifierEquals(bsrcs[i].schema.GetColumn(c).Name().name,
                               cn.name)) {
            if (found.has_value()) {
              return std::nullopt;  // ambiguous
            }
            found = {i, c};
          }
        }
      }
      return found;
    };

    // Identify the two join edges and optional date-year filter in CTE WHERE.
    struct Edge {
      size_t s0{0};
      slot_t c0{0};
      size_t s1{0};
      slot_t c1{0};
    };
    std::vector<Edge> edges;
    std::optional<std::pair<size_t, slot_t>> cte_yr_col;
    std::vector<int64_t> cte_yr_vals;
    std::optional<int64_t> cte_yr_lo;
    std::optional<int64_t> cte_yr_hi;
    for (const Expression& conj : SplitConjuncts(body.WhereClause())) {
      if (!conj) {
        return std::optional<Relation>{};
      }
      if (conj->Type() == TypeTag::kBinaryExp) {
        const auto& be = conj->AsBinaryExpression();
        if (be.Op() == BinaryOperation::kEquals && be.Left() && be.Right() &&
            be.Left()->Type() == TypeTag::kColumnValue &&
            be.Right()->Type() == TypeTag::kColumnValue) {
          auto l = resolve_col(be.Left()->AsColumnValue().GetColumnName());
          auto r = resolve_col(be.Right()->AsColumnValue().GetColumnName());
          if (!l || !r || l->first == r->first) {
            return std::optional<Relation>{};
          }
          if (bsrcs[l->first].schema.GetColumn(l->second).Type() !=
                  ValueType::kInt64 ||
              bsrcs[r->first].schema.GetColumn(r->second).Type() !=
                  ValueType::kInt64) {
            return std::optional<Relation>{};
          }
          edges.push_back(Edge{.s0 = l->first,
                               .c0 = l->second,
                               .s1 = r->first,
                               .c1 = r->second});
          continue;
        }
        if (be.Op() == BinaryOperation::kGreaterThanEquals ||
            be.Op() == BinaryOperation::kLessThanEquals ||
            be.Op() == BinaryOperation::kGreaterThan ||
            be.Op() == BinaryOperation::kLessThan) {
          std::optional<std::pair<size_t, slot_t>> cr;
          std::optional<int64_t> cv;
          BinaryOperation op = be.Op();
          if (be.Left() && be.Left()->Type() == TypeTag::kColumnValue) {
            cr = resolve_col(be.Left()->AsColumnValue().GetColumnName());
            cv = eval_const_int(be.Right());
          } else if (be.Right() &&
                     be.Right()->Type() == TypeTag::kColumnValue) {
            cr = resolve_col(be.Right()->AsColumnValue().GetColumnName());
            cv = eval_const_int(be.Left());
            if (op == BinaryOperation::kLessThan) {
              op = BinaryOperation::kGreaterThan;
            } else if (op == BinaryOperation::kLessThanEquals) {
              op = BinaryOperation::kGreaterThanEquals;
            } else if (op == BinaryOperation::kGreaterThan) {
              op = BinaryOperation::kLessThan;
            } else if (op == BinaryOperation::kGreaterThanEquals) {
              op = BinaryOperation::kLessThanEquals;
            }
          }
          if (!cr || !cv || (cte_yr_col && *cte_yr_col != *cr)) {
            return std::optional<Relation>{};
          }
          cte_yr_col = cr;
          if (op == BinaryOperation::kGreaterThanEquals) {
            cte_yr_lo = cte_yr_lo ? std::max(*cte_yr_lo, *cv) : *cv;
          } else if (op == BinaryOperation::kGreaterThan) {
            if (*cv == std::numeric_limits<int64_t>::max()) {
              return std::optional<Relation>{};
            }
            cte_yr_lo = cte_yr_lo ? std::max(*cte_yr_lo, *cv + 1) : (*cv + 1);
          } else if (op == BinaryOperation::kLessThanEquals) {
            cte_yr_hi = cte_yr_hi ? std::min(*cte_yr_hi, *cv) : *cv;
          } else if (op == BinaryOperation::kLessThan) {
            if (*cv == std::numeric_limits<int64_t>::min()) {
              return std::optional<Relation>{};
            }
            cte_yr_hi = cte_yr_hi ? std::min(*cte_yr_hi, *cv - 1) : (*cv - 1);
          }
          continue;
        }
        if (be.Op() == BinaryOperation::kOr) {
          // Disjunction of `yr_col = c_i` from Step 3b pushdown.
          std::vector<const Expression*> stk{&conj};
          std::optional<std::pair<size_t, slot_t>> col_ref;
          std::vector<int64_t> vals;
          bool ok = true;
          while (!stk.empty() && ok) {
            const Expression* cur = stk.back();
            stk.pop_back();
            if (!(*cur) || (*cur)->Type() != TypeTag::kBinaryExp) {
              ok = false;
              break;
            }
            const auto& ob = (*cur)->AsBinaryExpression();
            if (ob.Op() == BinaryOperation::kOr) {
              stk.push_back(&ob.Left());
              stk.push_back(&ob.Right());
            } else if (ob.Op() == BinaryOperation::kEquals) {
              std::optional<std::pair<size_t, slot_t>> cr;
              std::optional<int64_t> cv;
              if (ob.Left() && ob.Left()->Type() == TypeTag::kColumnValue) {
                cr = resolve_col(ob.Left()->AsColumnValue().GetColumnName());
                cv = eval_const_int(ob.Right());
              } else if (ob.Right() &&
                         ob.Right()->Type() == TypeTag::kColumnValue) {
                cr = resolve_col(ob.Right()->AsColumnValue().GetColumnName());
                cv = eval_const_int(ob.Left());
              }
              if (!cr || !cv || (col_ref && *col_ref != *cr)) {
                ok = false;
                break;
              }
              col_ref = cr;
              vals.push_back(*cv);
            } else {
              ok = false;
              break;
            }
          }
          if (!ok || !col_ref || vals.empty()) {
            return std::optional<Relation>{};
          }
          if (cte_yr_col && *cte_yr_col != *col_ref) {
            return std::optional<Relation>{};
          }
          if (cte_yr_col) {
            std::vector<int64_t> intersected;
            for (const int64_t existing : cte_yr_vals) {
              if (std::ranges::find(vals, existing) != vals.end()) {
                intersected.push_back(existing);
              }
            }
            cte_yr_vals = std::move(intersected);
          } else {
            cte_yr_col = col_ref;
            cte_yr_vals = std::move(vals);
          }
          continue;
        }
        return std::optional<Relation>{};
      }
      if (conj->Type() == TypeTag::kInExp) {
        const auto& ie = conj->AsInExpression();
        if (!ie.child_ || ie.child_->Type() != TypeTag::kColumnValue ||
            ie.list_.empty()) {
          return std::optional<Relation>{};
        }
        auto cr = resolve_col(ie.child_->AsColumnValue().GetColumnName());
        if (!cr) {
          return std::optional<Relation>{};
        }
        std::vector<int64_t> vals;
        for (const Expression& item : ie.list_) {
          auto cv = eval_const_int(item);
          if (!cv) {
            return std::optional<Relation>{};
          }
          vals.push_back(*cv);
        }
        if (cte_yr_col && *cte_yr_col != *cr) {
          return std::optional<Relation>{};
        }
        if (cte_yr_col) {
          std::vector<int64_t> intersected;
          for (const int64_t existing : cte_yr_vals) {
            if (std::ranges::find(vals, existing) != vals.end()) {
              intersected.push_back(existing);
            }
          }
          cte_yr_vals = std::move(intersected);
        } else {
          cte_yr_col = cr;
          cte_yr_vals = std::move(vals);
        }
        continue;
      }
      return std::optional<Relation>{};
    }
    if (edges.size() != 2) {
      return std::optional<Relation>{};
    }
    // The fact table is the hub connected to both other tables.
    std::array<int, 3> deg{0, 0, 0};
    for (const Edge& e : edges) {
      ++deg[e.s0];
      ++deg[e.s1];
    }
    size_t fact_si = 3;
    for (size_t i = 0; i < 3; ++i) {
      if (deg[i] == 2) {
        fact_si = i;
        break;
      }
    }
    if (fact_si >= 3) {
      return std::optional<Relation>{};
    }

    // Parse SELECT list of CTE: dim cols, year col, SUM(fact_expr), optional
    // string tag constant.
    std::vector<std::tuple<std::string, size_t, slot_t>> sel_col_refs;
    std::optional<std::pair<std::string, Expression>> sum_expr;
    std::optional<std::pair<std::string, std::string>> tag_const;
    for (size_t idx = 0; idx < body.SelectList().size(); ++idx) {
      const NamedExpression& ne = body.SelectList()[idx];
      if (!ne.expression) {
        return std::optional<Relation>{};
      }
      const std::string out_nm = AsciiToLower(ProjectionName(ne, idx));
      if (ne.expression->Type() == TypeTag::kColumnValue) {
        auto cr = resolve_col(ne.expression->AsColumnValue().GetColumnName());
        if (!cr || cr->first == fact_si) {
          return std::optional<Relation>{};
        }
        sel_col_refs.emplace_back(out_nm, cr->first, cr->second);
      } else if (ne.expression->Type() == TypeTag::kAggregateExp) {
        const auto& ae = ne.expression->AsAggregateExpression();
        if (ae.GetType() != AggregationType::kSum || ae.Distinct() ||
            ae.IgnoreNulls() || ae.Having() != AggregateHavingModifier::kNone ||
            ae.HavingCondition() || !ae.InnerOrderBy().empty() ||
            ae.InnerLimit().has_value() || ae.SecondaryArg() ||
            ae.HasInnerGroupBy() || !ae.TrailingArgs().empty() ||
            ae.WhereFilter() || !ae.Child() || sum_expr.has_value()) {
          return std::optional<Relation>{};
        }
        sum_expr = {out_nm, ae.Child()};
      } else if (ne.expression->Type() == TypeTag::kConstantValue) {
        const Value& v = ne.expression->AsConstantValue().GetValue();
        if (v.IsNull() || v.type != ValueType::kVarChar ||
            tag_const.has_value()) {
          return std::optional<Relation>{};
        }
        tag_const.emplace(out_nm, std::string(v.value.varchar_value));
      } else {
        return std::optional<Relation>{};
      }
    }
    if (!sum_expr.has_value()) {
      return std::optional<Relation>{};
    }

    // Identify which of the two non-fact tables is `date_si` (has exactly 1
    // INT64 column in SELECT/GROUP BY) and which is `dim_si`.
    std::array<size_t, 3> ref_cnt{0, 0, 0};
    for (const auto& [nm, si, c] : sel_col_refs) {
      (void)nm;
      (void)c;
      ++ref_cnt[si];
    }
    size_t date_si = 3;
    size_t dim_si = 3;
    for (size_t i = 0; i < 3; ++i) {
      if (i == fact_si) {
        continue;
      }
      if (cte_yr_col && cte_yr_col->first == i) {
        date_si = i;
      }
    }
    if (date_si >= 3) {
      for (size_t i = 0; i < 3; ++i) {
        if (i == fact_si) {
          continue;
        }
        if (ref_cnt[i] == 1) {
          date_si = i;
          break;
        }
      }
    }
    for (size_t i = 0; i < 3; ++i) {
      if (i != fact_si && i != date_si) {
        dim_si = i;
      }
    }
    if (date_si >= 3 || dim_si >= 3 || ref_cnt[date_si] != 1 ||
        ref_cnt[dim_si] == 0) {
      return std::optional<Relation>{};
    }

    // Verify GROUP BY matches exactly `sel_col_refs`.
    if (body.GroupBy().size() != sel_col_refs.size()) {
      return std::optional<Relation>{};
    }
    std::vector<std::pair<size_t, slot_t>> gb_refs;
    for (const Expression& ge : body.GroupBy()) {
      if (!ge || ge->Type() != TypeTag::kColumnValue) {
        return std::optional<Relation>{};
      }
      auto cr = resolve_col(ge->AsColumnValue().GetColumnName());
      if (!cr) {
        return std::optional<Relation>{};
      }
      gb_refs.push_back(*cr);
    }
    for (const auto& [nm, si, c] : sel_col_refs) {
      (void)nm;
      if (std::ranges::find(gb_refs, std::make_pair(si, c)) == gb_refs.end()) {
        return std::optional<Relation>{};
      }
    }

    // Extract join slots from the 2 edges.
    slot_t ch_dim_pk = 0;
    slot_t ch_fk_dim = 0;
    slot_t ch_date_pk = 0;
    slot_t ch_fk_date = 0;
    bool got_dim_edge = false;
    bool got_date_edge = false;
    for (const Edge& e : edges) {
      if (e.s0 == fact_si && e.s1 == dim_si) {
        ch_fk_dim = e.c0;
        ch_dim_pk = e.c1;
        got_dim_edge = true;
      } else if (e.s1 == fact_si && e.s0 == dim_si) {
        ch_fk_dim = e.c1;
        ch_dim_pk = e.c0;
        got_dim_edge = true;
      } else if (e.s0 == fact_si && e.s1 == date_si) {
        ch_fk_date = e.c0;
        ch_date_pk = e.c1;
        got_date_edge = true;
      } else if (e.s1 == fact_si && e.s0 == date_si) {
        ch_fk_date = e.c1;
        ch_date_pk = e.c0;
        got_date_edge = true;
      }
    }
    if (!got_dim_edge || !got_date_edge) {
      return std::optional<Relation>{};
    }

    std::string ch_year_out;
    slot_t ch_year_slot = 0;
    std::unordered_map<std::string, slot_t> ch_dim_map;
    for (const auto& [nm, si, c] : sel_col_refs) {
      if (si == date_si) {
        ch_year_out = nm;
        ch_year_slot = c;
      } else {
        ch_dim_map.emplace(nm, c);
      }
    }
    if (bsrcs[date_si].schema.GetColumn(ch_year_slot).Type() !=
        ValueType::kInt64) {
      return std::optional<Relation>{};
    }
    if (cte_yr_col && cte_yr_col->second != ch_year_slot) {
      return std::optional<Relation>{};
    }

    if (ch == 0) {
      dim_tbl_name = bsrcs[dim_si].tbl_name;
      dim_tbl = bsrcs[dim_si].tbl;
      dim_schema = bsrcs[dim_si].schema;
      dim_pk = ch_dim_pk;
      date_tbl_name = bsrcs[date_si].tbl_name;
      date_tbl = bsrcs[date_si].tbl;
      date_schema = bsrcs[date_si].schema;
      date_pk = ch_date_pk;
      date_year_slot = ch_year_slot;
      out_year_col = ch_year_out;
      out_agg_col = sum_expr->first;
      out_dim_col_to_slot = std::move(ch_dim_map);
    } else {
      if (bsrcs[dim_si].tbl_name != dim_tbl_name || ch_dim_pk != dim_pk ||
          bsrcs[date_si].tbl_name != date_tbl_name || ch_date_pk != date_pk ||
          ch_year_slot != date_year_slot || ch_year_out != out_year_col ||
          sum_expr->first != out_agg_col || ch_dim_map != out_dim_col_to_slot) {
        return std::optional<Relation>{};
      }
    }

    // Compile the arithmetic fact expression inside `SUM(...)`.
    ChannelSpec& cs = channels[ch];
    cs.fact_tbl = bsrcs[fact_si].tbl;
    cs.fact_schema = bsrcs[fact_si].schema;
    cs.fk_dim = ch_fk_dim;
    cs.fk_date = ch_fk_date;
    cs.cte_year_filter = std::move(cte_yr_vals);
    cs.cte_year_lo = cte_yr_lo;
    cs.cte_year_hi = cte_yr_hi;
    if (tag_const) {
      cs.tag_col_name = tag_const->first;
      cs.tag_const_val = tag_const->second;
    }
    auto compile_fact_expr = [&](const Expression& e, auto& self) -> int16_t {
      if (!e) {
        return -1;
      }
      if (e->Type() == TypeTag::kColumnValue) {
        auto cr = resolve_col(e->AsColumnValue().GetColumnName());
        if (!cr || cr->first != fact_si) {
          return -1;
        }
        const Column& fcol = cs.fact_schema.GetColumn(cr->second);
        const ValueType vt = fcol.Type();
        // Require DOUBLE fact columns: INT64 arithmetic and SUM(INT64) must
        // raise overflow errors on the general path instead of accumulating in
        // double.
        if (vt != ValueType::kDouble) {
          return -1;
        }
        size_t pos = 0;
        auto it = std::ranges::find(cs.expr_cols, cr->second);
        if (it == cs.expr_cols.end()) {
          if (cs.expr_cols.size() >= 8) {
            return -1;
          }
          pos = cs.expr_cols.size();
          cs.expr_cols.push_back(cr->second);
        } else {
          pos = static_cast<size_t>(std::distance(cs.expr_cols.begin(), it));
        }
        if (cs.expr_ops.size() >= 32) {
          return -1;
        }
        const auto id = static_cast<int16_t>(cs.expr_ops.size());
        cs.expr_ops.push_back(
            FactExprOp{.kind = FactExprOp::Kind::kCol,
                       .col_idx = static_cast<uint8_t>(pos),
                       .col_is_double = (vt == ValueType::kDouble)});
        return id;
      }
      if (e->Type() == TypeTag::kConstantValue) {
        const Value& v = e->AsConstantValue().GetValue();
        if (v.IsNull() || v.IsUnsigned() ||
            (v.type != ValueType::kInt64 && v.type != ValueType::kDouble)) {
          return -1;
        }
        if (cs.expr_ops.size() >= 32) {
          return -1;
        }
        const double d = v.type == ValueType::kDouble
                             ? v.value.double_value
                             : static_cast<double>(v.value.int_value);
        const auto id = static_cast<int16_t>(cs.expr_ops.size());
        cs.expr_ops.push_back(
            FactExprOp{.kind = FactExprOp::Kind::kConst, .cval = d});
        return id;
      }
      if (e->Type() == TypeTag::kBinaryExp) {
        const auto& be = e->AsBinaryExpression();
        FactExprOp::Kind k = FactExprOp::Kind::kAdd;
        switch (be.Op()) {
          case BinaryOperation::kAdd:
            k = FactExprOp::Kind::kAdd;
            break;
          case BinaryOperation::kSubtract:
            k = FactExprOp::Kind::kSub;
            break;
          case BinaryOperation::kMultiply:
            k = FactExprOp::Kind::kMul;
            break;
          case BinaryOperation::kDivide: {
            // Only permit floating-point division by a finite, non-zero
            // constant so divide-by-zero and integer truncation cannot diverge
            // from canonical SQL evaluation.
            if (!be.Right() || be.Right()->Type() != TypeTag::kConstantValue) {
              return -1;
            }
            const Value& rv = be.Right()->AsConstantValue().GetValue();
            if (rv.IsNull() || rv.IsUnsigned() ||
                (rv.type != ValueType::kDouble &&
                 rv.type != ValueType::kInt64)) {
              return -1;
            }
            const double rd = rv.type == ValueType::kDouble
                                  ? rv.value.double_value
                                  : static_cast<double>(rv.value.int_value);
            if (!std::isfinite(rd) || rd == 0.0) {
              return -1;
            }
            k = FactExprOp::Kind::kDiv;
            break;
          }
          default:
            return -1;
        }
        const int16_t l = self(be.Left(), self);
        const int16_t r = self(be.Right(), self);
        if (l < 0 || r < 0 || cs.expr_ops.size() >= 32) {
          return -1;
        }
        if (k == FactExprOp::Kind::kDiv) {
          // Ensure at least one operand is DOUBLE (not int/int truncating div).
          bool has_double = be.Right()->AsConstantValue().GetValue().type ==
                            ValueType::kDouble;
          auto subtree_has_double = [&](int16_t node_id, auto& rec) -> bool {
            const FactExprOp& op = cs.expr_ops[static_cast<size_t>(node_id)];
            if (op.kind == FactExprOp::Kind::kCol) {
              return op.col_is_double;
            }
            if (op.kind == FactExprOp::Kind::kConst) {
              return false;
            }
            return rec(op.left, rec) || rec(op.right, rec);
          };
          if (!has_double && !subtree_has_double(l, subtree_has_double)) {
            return -1;
          }
        }
        const auto id = static_cast<int16_t>(cs.expr_ops.size());
        cs.expr_ops.push_back(FactExprOp{.kind = k, .left = l, .right = r});
        return id;
      }
      return -1;
    };
    cs.expr_root = compile_fact_expr(sum_expr->second, compile_fact_expr);
    if (cs.expr_root < 0 || cs.expr_cols.empty()) {
      return std::optional<Relation>{};
    }
  }

  // Parse outer WHERE conjuncts:
  //   1. join_col equalities across all 2*M aliases
  //   2. year_col = const_int
  //   3. optional tag_col = const_str
  //   4. year_total > 0
  //   5. CASE WHEN y1.yt > 0 THEN (y2.yt [* c]) / y1.yt ELSE ... END > CASE ...
  struct RatioCmp {
    size_t lhs_ch{0};
    double lhs_scale{1.0};
    size_t rhs_ch{0};
    double rhs_scale{1.0};
    BinaryOperation op{BinaryOperation::kGreaterThan};
  };
  std::optional<std::string> join_col_name;
  std::vector<size_t> uf(n_sources);
  std::iota(uf.begin(), uf.end(), 0);
  auto uf_find = [&](size_t x, auto& self) -> size_t {
    return uf[x] == x ? x : (uf[x] = self(uf[x], self));
  };
  auto resolve_outer_col = [&](const Expression& e)
      -> std::optional<std::pair<size_t, std::string>> {
    if (!e || e->Type() != TypeTag::kColumnValue) {
      return std::nullopt;
    }
    const ColumnName& cn = e->AsColumnValue().GetColumnName();
    if (cn.schema.empty()) {
      return std::nullopt;
    }
    const auto it = alias_to_site.find(AsciiToLower(cn.schema));
    if (it == alias_to_site.end()) {
      return std::nullopt;
    }
    return std::make_pair(it->second, AsciiToLower(cn.name));
  };

  struct RawRatioSide {
    size_t y1_site{0};
    size_t y2_site{0};
    double scale{1.0};
  };
  auto parse_ratio_case =
      [&](const Expression& e) -> std::optional<RawRatioSide> {
    if (!e || e->Type() != TypeTag::kCaseExp) {
      return std::nullopt;
    }
    const auto& ce = e->AsCaseExpression();
    if (ce.when_clauses_.size() != 1) {
      return std::nullopt;
    }
    // WHEN y1.yt > 0
    const Expression& when_e = ce.when_clauses_[0].first;
    const Expression& then_e = ce.when_clauses_[0].second;
    if (!when_e || when_e->Type() != TypeTag::kBinaryExp || !then_e ||
        then_e->Type() != TypeTag::kBinaryExp) {
      return std::nullopt;
    }
    const auto& wb = when_e->AsBinaryExpression();
    std::optional<std::pair<size_t, std::string>> wcol;
    if (wb.Op() == BinaryOperation::kGreaterThan) {
      wcol = resolve_outer_col(wb.Left());
      auto z = eval_const_num(wb.Right(), eval_const_num);
      if (!z || (z->type == ValueType::kInt64 ? z->value.int_value != 0
                                              : z->value.double_value != 0.0)) {
        return std::nullopt;
      }
    } else if (wb.Op() == BinaryOperation::kLessThan) {
      wcol = resolve_outer_col(wb.Right());
      auto z = eval_const_num(wb.Left(), eval_const_num);
      if (!z || (z->type == ValueType::kInt64 ? z->value.int_value != 0
                                              : z->value.double_value != 0.0)) {
        return std::nullopt;
      }
    } else {
      return std::nullopt;
    }
    if (!wcol || wcol->second != out_agg_col) {
      return std::nullopt;
    }
    // THEN (y2.yt [* c]) / y1.yt
    const auto& tb = then_e->AsBinaryExpression();
    if (tb.Op() != BinaryOperation::kDivide) {
      return std::nullopt;
    }
    auto den = resolve_outer_col(tb.Right());
    if (!den || *den != *wcol) {
      return std::nullopt;
    }
    double scale = 1.0;
    std::optional<std::pair<size_t, std::string>> num =
        resolve_outer_col(tb.Left());
    if (!num && tb.Left() && tb.Left()->Type() == TypeTag::kBinaryExp &&
        tb.Left()->AsBinaryExpression().Op() == BinaryOperation::kMultiply) {
      const auto& mb = tb.Left()->AsBinaryExpression();
      if (auto l_col = resolve_outer_col(mb.Left())) {
        auto r_val = eval_const_num(mb.Right(), eval_const_num);
        if (r_val) {
          num = l_col;
          scale = r_val->type == ValueType::kDouble
                      ? r_val->value.double_value
                      : static_cast<double>(r_val->value.int_value);
        }
      } else if (auto r_col = resolve_outer_col(mb.Right())) {
        auto l_val = eval_const_num(mb.Left(), eval_const_num);
        if (l_val) {
          num = r_col;
          scale = l_val->type == ValueType::kDouble
                      ? l_val->value.double_value
                      : static_cast<double>(l_val->value.int_value);
        }
      }
    }
    if (!num || num->second != out_agg_col ||
        sites[num->first].channel != sites[wcol->first].channel ||
        num->first == wcol->first) {
      return std::nullopt;
    }
    return RawRatioSide{
        .y1_site = wcol->first, .y2_site = num->first, .scale = scale};
  };

  std::vector<std::tuple<RawRatioSide, RawRatioSide, BinaryOperation>>
      raw_ratios;
  for (const Expression& conj : SplitConjuncts(statement.WhereClause())) {
    if (!conj || conj->Type() != TypeTag::kBinaryExp) {
      return std::optional<Relation>{};
    }
    const auto& be = conj->AsBinaryExpression();
    if (be.Op() == BinaryOperation::kEquals) {
      auto lcol = resolve_outer_col(be.Left());
      auto rcol = resolve_outer_col(be.Right());
      if (lcol && rcol) {
        if (lcol->second != rcol->second ||
            !out_dim_col_to_slot.contains(lcol->second)) {
          return std::optional<Relation>{};
        }
        if (join_col_name && *join_col_name != lcol->second) {
          return std::optional<Relation>{};
        }
        join_col_name = lcol->second;
        uf[uf_find(lcol->first, uf_find)] = uf_find(rcol->first, uf_find);
        continue;
      }
      auto check_const_eq = [&](const std::pair<size_t, std::string>& col,
                                const Expression& rhs) -> bool {
        if (col.second == out_year_col) {
          auto yv = eval_const_int(rhs);
          if (!yv) {
            return false;
          }
          if (sites[col.first].bound_year &&
              *sites[col.first].bound_year != *yv) {
            return false;
          }
          sites[col.first].bound_year = yv;
          return true;
        }
        const ChannelSpec& cs = channels[sites[col.first].channel];
        if (cs.tag_col_name && col.second == *cs.tag_col_name && rhs &&
            rhs->Type() == TypeTag::kConstantValue) {
          const Value& v = rhs->AsConstantValue().GetValue();
          if (!v.IsNull() && v.type == ValueType::kVarChar &&
              v.value.varchar_value == *cs.tag_const_val) {
            return true;
          }
        }
        return false;
      };
      if ((lcol && check_const_eq(*lcol, be.Right())) ||
          (rcol && check_const_eq(*rcol, be.Left()))) {
        continue;
      }
      return std::optional<Relation>{};
    }
    if (be.Op() == BinaryOperation::kGreaterThan ||
        be.Op() == BinaryOperation::kLessThan) {
      // Check `alias.year_total > 0`
      auto lcol = resolve_outer_col(be.Left());
      auto rcol = resolve_outer_col(be.Right());
      if (be.Op() == BinaryOperation::kGreaterThan && lcol &&
          lcol->second == out_agg_col) {
        auto z = eval_const_num(be.Right(), eval_const_num);
        if (z &&
            (z->type == ValueType::kInt64 ? z->value.int_value == 0
                                          : z->value.double_value == 0.0)) {
          sites[lcol->first].has_gt_zero = true;
          continue;
        }
      }
      if (be.Op() == BinaryOperation::kLessThan && rcol &&
          rcol->second == out_agg_col) {
        auto z = eval_const_num(be.Left(), eval_const_num);
        if (z &&
            (z->type == ValueType::kInt64 ? z->value.int_value == 0
                                          : z->value.double_value == 0.0)) {
          sites[rcol->first].has_gt_zero = true;
          continue;
        }
      }
      // Check ratio comparison
      auto lr = parse_ratio_case(be.Left());
      auto rr = parse_ratio_case(be.Right());
      if (lr && rr) {
        raw_ratios.emplace_back(*lr, *rr, be.Op());
        continue;
      }
      return std::optional<Relation>{};
    }
    return std::optional<Relation>{};
  }
  if (!join_col_name.has_value()) {
    return std::optional<Relation>{};
  }
  // Verify all 2*M aliases form one connected join component on `join_col`.
  const size_t root0 = uf_find(0, uf_find);
  for (size_t i = 1; i < n_sources; ++i) {
    if (uf_find(i, uf_find) != root0) {
      return std::optional<Relation>{};
    }
  }
  // Verify each channel has 2 sites with the same (y1, y2), y1 != y2, and
  // `y1.year_total > 0`.
  std::optional<int64_t> global_y1;
  std::optional<int64_t> global_y2;
  std::vector<size_t> ch_y1_site(num_channels, n_sources);
  std::vector<size_t> ch_y2_site(num_channels, n_sources);
  for (size_t ch = 0; ch < num_channels; ++ch) {
    std::vector<size_t> ch_sites;
    for (size_t i = 0; i < n_sources; ++i) {
      if (sites[i].channel == ch) {
        ch_sites.push_back(i);
      }
    }
    if (ch_sites.size() != 2 || !sites[ch_sites[0]].bound_year ||
        !sites[ch_sites[1]].bound_year ||
        *sites[ch_sites[0]].bound_year == *sites[ch_sites[1]].bound_year) {
      return std::optional<Relation>{};
    }
    size_t s1 = ch_sites[0];
    size_t s2 = ch_sites[1];
    if (*sites[s1].bound_year > *sites[s2].bound_year) {
      std::swap(s1, s2);
    }
    if (!sites[s1].has_gt_zero) {
      return std::optional<Relation>{};
    }
    const int64_t y1 = *sites[s1].bound_year;
    const int64_t y2 = *sites[s2].bound_year;
    if (!channels[ch].cte_year_filter.empty()) {
      if (std::ranges::find(channels[ch].cte_year_filter, y1) ==
              channels[ch].cte_year_filter.end() ||
          std::ranges::find(channels[ch].cte_year_filter, y2) ==
              channels[ch].cte_year_filter.end()) {
        return std::optional<Relation>{};
      }
    }
    if ((channels[ch].cte_year_lo &&
         (y1 < *channels[ch].cte_year_lo || y2 < *channels[ch].cte_year_lo)) ||
        (channels[ch].cte_year_hi &&
         (y1 > *channels[ch].cte_year_hi || y2 > *channels[ch].cte_year_hi))) {
      return std::optional<Relation>{};
    }
    if (!global_y1) {
      global_y1 = y1;
      global_y2 = y2;
    } else if (*global_y1 != y1 || *global_y2 != y2) {
      return std::optional<Relation>{};
    }
    ch_y1_site[ch] = s1;
    ch_y2_site[ch] = s2;
  }
  std::vector<RatioCmp> ratios;
  ratios.reserve(raw_ratios.size());
  for (const auto& [lr, rr, op] : raw_ratios) {
    const size_t lc = sites[lr.y1_site].channel;
    const size_t rc = sites[rr.y1_site].channel;
    if (lr.y1_site != ch_y1_site[lc] || lr.y2_site != ch_y2_site[lc] ||
        rr.y1_site != ch_y1_site[rc] || rr.y2_site != ch_y2_site[rc]) {
      return std::optional<Relation>{};
    }
    ratios.push_back(RatioCmp{.lhs_ch = lc,
                              .lhs_scale = lr.scale,
                              .rhs_ch = rc,
                              .rhs_scale = rr.scale,
                              .op = op});
  }

  // Parse outer SELECT list (must project dim_tbl columns) and ORDER BY.
  struct ProjCol {
    std::string out_name;
    std::string cte_col_lc;
    slot_t dim_slot{0};
    ValueType type{ValueType::kNull};
  };
  std::vector<ProjCol> proj_cols;
  proj_cols.reserve(statement.SelectList().size());
  for (size_t idx = 0; idx < statement.SelectList().size(); ++idx) {
    const NamedExpression& ne = statement.SelectList()[idx];
    auto oc = resolve_outer_col(ne.expression);
    if (!oc) {
      return std::optional<Relation>{};
    }
    const auto dit = out_dim_col_to_slot.find(oc->second);
    if (dit == out_dim_col_to_slot.end()) {
      return std::optional<Relation>{};
    }
    proj_cols.push_back(
        ProjCol{.out_name = ProjectionName(ne, idx),
                .cte_col_lc = oc->second,
                .dim_slot = dit->second,
                .type = dim_schema.GetColumn(dit->second).Type()});
  }
  struct OrdSpec {
    size_t proj_idx{0};
    bool asc{true};
    bool nulls_first{false};
  };
  std::vector<OrdSpec> ord_specs;
  for (const auto& ob : statement.OrderBy()) {
    if (!ob.expression) {
      return std::optional<Relation>{};
    }
    const bool nf = ob.nulls_first.has_value() ? *ob.nulls_first : ob.ascending;
    if (ob.expression->Type() == TypeTag::kConstantValue) {
      const Value& cv = ob.expression->AsConstantValue().GetValue();
      if (cv.IsNull() || cv.type != ValueType::kInt64 ||
          cv.value.int_value < 1 ||
          static_cast<size_t>(cv.value.int_value) > proj_cols.size()) {
        return std::optional<Relation>{};
      }
      ord_specs.push_back(
          OrdSpec{.proj_idx = static_cast<size_t>(cv.value.int_value - 1),
                  .asc = ob.ascending,
                  .nulls_first = nf});
    } else if (ob.expression->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = ob.expression->AsColumnValue().GetColumnName();
      const std::string nm_lc = AsciiToLower(cn.name);
      size_t found_p = proj_cols.size();
      for (size_t pi = 0; pi < proj_cols.size(); ++pi) {
        if (proj_cols[pi].cte_col_lc == nm_lc ||
            IdentifierEquals(proj_cols[pi].out_name, cn.name)) {
          found_p = pi;
          break;
        }
      }
      if (found_p >= proj_cols.size()) {
        return std::optional<Relation>{};
      }
      ord_specs.push_back(
          OrdSpec{.proj_idx = found_p, .asc = ob.ascending, .nulls_first = nf});
    } else {
      return std::optional<Relation>{};
    }
  }

  auto make_empty_out = [&]() -> Relation {
    Relation out(context.execution_runtime());
    std::vector<Column> cols;
    cols.reserve(proj_cols.size());
    for (const ProjCol& pc : proj_cols) {
      cols.emplace_back(pc.out_name, pc.type);
    }
    out.schema = Schema("", std::move(cols));
    return out;
  };
  if (statement.HasLimit() && statement.Limit() == 0) {
    return std::optional<Relation>(make_empty_out());
  }

  // Step 1: Scan `date_tbl` to build `date_to_yr` (0=none, 1=y1, 2=y2).
  std::vector<slot_t> dcols{date_pk, date_year_slot};
  std::ranges::sort(dcols);
  dcols.erase(std::ranges::unique(dcols).begin(), dcols.end());
  auto d_store =
      GetOrBuildLSTableStore(context.txn_, *date_tbl, true, &dcols, false);
  if (!d_store || !d_store->HasColumn(date_pk) ||
      !d_store->HasColumn(date_year_slot)) {
    return std::optional<Relation>{};
  }
  int64_t d_min = std::numeric_limits<int64_t>::max();
  int64_t d_max = std::numeric_limits<int64_t>::min();
  std::vector<std::pair<int64_t, uint8_t>> date_pairs;
  for (const LSTablePageBlock& blk : d_store->blocks) {
    const auto& c_pk = blk.columns[date_pk];
    const auto& c_yr = blk.columns[date_year_slot];
    for (uint32_t r = 0; r < blk.row_count; ++r) {
      if ((c_pk.has_null && c_pk.IsNull(r)) ||
          (c_yr.has_null && c_yr.IsNull(r))) {
        continue;
      }
      const int64_t yr = c_yr.IntAt(r);
      uint8_t tag = 0;
      if (yr == *global_y1) {
        tag = 1;
      } else if (yr == *global_y2) {
        tag = 2;
      } else {
        continue;
      }
      const int64_t dsk = c_pk.IntAt(r);
      d_min = std::min(d_min, dsk);
      d_max = std::max(d_max, dsk);
      date_pairs.emplace_back(dsk, tag);
    }
  }
  if (date_pairs.empty()) {
    return std::optional<Relation>(make_empty_out());
  }
  const uint64_t d_span =
      static_cast<uint64_t>(d_max) - static_cast<uint64_t>(d_min);
  if (d_span >= 4000000ULL) {
    return std::optional<Relation>{};
  }
  std::vector<uint8_t> date_to_yr(static_cast<size_t>(d_span) + 1, 0);
  for (const auto& [dsk, tag] : date_pairs) {
    const auto pos = static_cast<size_t>(static_cast<uint64_t>(dsk) -
                                         static_cast<uint64_t>(d_min));
    if (date_to_yr[pos] != 0) {
      return std::optional<Relation>{};  // Duplicate date_sk -> fallback.
    }
    date_to_yr[pos] = tag;
  }

  // Step 2: Parallel 64-shard scan of `dim_tbl` to verify runtime uniqueness
  // of both `dim_pk` and non-null `join_col`, and build `sk_to_loc`.
  const slot_t join_col_slot = out_dim_col_to_slot.at(*join_col_name);
  const Column& join_col = dim_schema.GetColumn(join_col_slot);
  const ValueType join_col_type = join_col.Type();
  if ((join_col_type != ValueType::kVarChar &&
       join_col_type != ValueType::kInt64) ||
      join_col.IsUnsigned() || join_col.IsInterval() ||
      join_col.GetCollation() > 1 ||
      join_col.GetTextDomain() == TextDomain::kTimestamp) {
    return std::optional<Relation>{};
  }
  for (const ProjCol& pc : proj_cols) {
    const Column& pcol = dim_schema.GetColumn(pc.dim_slot);
    if (pcol.IsUnsigned() || pcol.IsInterval() || pcol.GetCollation() > 1 ||
        pcol.GetTextDomain() == TextDomain::kTimestamp) {
      return std::optional<Relation>{};
    }
  }
  std::vector<slot_t> dim_need{dim_pk, join_col_slot};
  for (const ProjCol& pc : proj_cols) {
    dim_need.push_back(pc.dim_slot);
  }
  std::ranges::sort(dim_need);
  dim_need.erase(std::ranges::unique(dim_need).begin(), dim_need.end());
  auto dim_store =
      GetOrBuildLSTableStore(context.txn_, *dim_tbl, true, &dim_need, false);
  if (!dim_store || !dim_store->HasColumn(dim_pk) ||
      !dim_store->HasColumn(join_col_slot)) {
    return std::optional<Relation>{};
  }
  for (const ProjCol& pc : proj_cols) {
    if (!dim_store->HasColumn(pc.dim_slot)) {
      return std::optional<Relation>{};
    }
  }

  constexpr size_t kShards = 64;
  constexpr size_t kShardMask = kShards - 1;
  const size_t dim_nb = dim_store->blocks.size();
  const size_t dim_nw = std::max<size_t>(1, ParallelWorkerCount(dim_nb));
  struct DimKeyRow {
    int64_t pk{0};
    uint64_t hash{0};
    uint32_t bi{0};
    uint32_t ri{0};
  };
  std::vector<std::array<std::vector<DimKeyRow>, kShards>> w_dim_shards(dim_nw);
  std::vector<int64_t> w_sk_min(dim_nw, std::numeric_limits<int64_t>::max());
  std::vector<int64_t> w_sk_max(dim_nw, std::numeric_limits<int64_t>::min());
  auto scan_dim = [&](size_t w) {
    auto& local = w_dim_shards[w];
    int64_t lmin = std::numeric_limits<int64_t>::max();
    int64_t lmax = std::numeric_limits<int64_t>::min();
    for (size_t bi = w; bi < dim_nb; bi += dim_nw) {
      const LSTablePageBlock& blk = dim_store->blocks[bi];
      const auto& c_pk = blk.columns[dim_pk];
      const auto& c_jk = blk.columns[join_col_slot];
      for (uint32_t r = 0; r < blk.row_count; ++r) {
        if ((c_pk.has_null && c_pk.IsNull(r)) ||
            (c_jk.has_null && c_jk.IsNull(r))) {
          continue;
        }
        const int64_t pk = c_pk.IntAt(r);
        lmin = std::min(lmin, pk);
        lmax = std::max(lmax, pk);
        uint64_t h = 0;
        if (join_col_type == ValueType::kVarChar) {
          h = std::hash<std::string_view>{}(c_jk.VarcharAt(r));
        } else {
          const auto u = static_cast<uint64_t>(c_jk.IntAt(r));
          h = (u ^ (u >> 30U)) * 0xbf58476d1ce4e5b9ULL;
          h ^= (h >> 27U);
        }
        local[static_cast<size_t>(h >> 32U) & kShardMask].push_back(DimKeyRow{
            .pk = pk, .hash = h, .bi = static_cast<uint32_t>(bi), .ri = r});
      }
    }
    w_sk_min[w] = lmin;
    w_sk_max[w] = lmax;
  };
  if (RunParallelTasks(dim_nw, scan_dim) != Status::kSuccess) {
    return std::optional<Relation>{};
  }
  int64_t sk_min = std::numeric_limits<int64_t>::max();
  int64_t sk_max = std::numeric_limits<int64_t>::min();
  for (size_t w = 0; w < dim_nw; ++w) {
    sk_min = std::min(sk_min, w_sk_min[w]);
    sk_max = std::max(sk_max, w_sk_max[w]);
  }
  if (sk_min > sk_max) {
    return std::optional<Relation>(make_empty_out());
  }
  const uint64_t sk_span =
      static_cast<uint64_t>(sk_max) - static_cast<uint64_t>(sk_min);
  if (sk_span >= 20000000ULL) {
    return std::optional<Relation>{};
  }
  std::vector<uint64_t> sk_to_loc(static_cast<size_t>(sk_span) + 1, 0);
  std::atomic<bool> dim_dup{false};
  auto check_dim_shard = [&](size_t s) {
    size_t tot = 0;
    for (size_t w = 0; w < dim_nw; ++w) {
      tot += w_dim_shards[w][s].size();
    }
    if (tot == 0) {
      return;
    }
    size_t cap = 16;
    while (cap < (tot * 2) + 16) {
      cap <<= 1U;
    }
    struct Slot {
      uint64_t hash{0};
      uint32_t bi{0};
      uint32_t ri{0};
      uint8_t used{0};
    };
    std::vector<Slot> ht(cap);
    const size_t mask = cap - 1;
    for (size_t w = 0; w < dim_nw; ++w) {
      for (const DimKeyRow& dr : w_dim_shards[w][s]) {
        if (dim_dup.load(std::memory_order_relaxed)) {
          return;
        }
        size_t idx = static_cast<size_t>(dr.hash) & mask;
        while (true) {
          Slot& entry = ht[idx];
          if (entry.used == 0) {
            entry = Slot{.hash = dr.hash, .bi = dr.bi, .ri = dr.ri, .used = 1};
            break;
          }
          if (entry.hash == dr.hash) {
            const auto& ob = dim_store->blocks[entry.bi].columns[join_col_slot];
            const auto& cb = dim_store->blocks[dr.bi].columns[join_col_slot];
            const bool eq =
                join_col_type == ValueType::kVarChar
                    ? (ob.VarcharAt(entry.ri) == cb.VarcharAt(dr.ri))
                    : (ob.IntAt(entry.ri) == cb.IntAt(dr.ri));
            if (eq) {
              dim_dup.store(true, std::memory_order_relaxed);
              return;
            }
          }
          idx = (idx + 1) & mask;
        }
        const auto pos = static_cast<size_t>(static_cast<uint64_t>(dr.pk) -
                                             static_cast<uint64_t>(sk_min));
        const uint64_t packed =
            (static_cast<uint64_t>(dr.bi) << 32U) | (dr.ri + 1U);
        std::atomic_ref<uint64_t> loc_ref(sk_to_loc[pos]);
        uint64_t expected = 0;
        if (!loc_ref.compare_exchange_strong(expected, packed,
                                             std::memory_order_relaxed)) {
          dim_dup.store(true, std::memory_order_relaxed);
          return;
        }
      }
    }
  };
  if (RunParallelTasks(kShards, check_dim_shard) != Status::kSuccess ||
      dim_dup.load(std::memory_order_relaxed)) {
    return std::optional<Relation>{};
  }
  w_dim_shards.clear();
  w_dim_shards.shrink_to_fit();

  // Step 3: Order fact channels smallest-first and execute progressive
  // semi-filtered 64-shard L2-resident accumulation (preferring TLCS streaming
  // with zero-copy hot-block cache when ResidentStore() is null).
  std::vector<size_t> ch_order(num_channels);
  std::iota(ch_order.begin(), ch_order.end(), 0);
  std::vector<std::shared_ptr<const TlcsFile>> ch_tlcs(num_channels);
  std::vector<std::shared_ptr<const LSTableStore>> ch_stores(num_channels);
  std::vector<uint64_t> ch_rows(num_channels, 0);
  for (size_t ch = 0; ch < num_channels; ++ch) {
    ch_tlcs[ch] = ResolveCleanBackingTlcs(*channels[ch].fact_tbl, context);
    ch_stores[ch] = ch_tlcs[ch] ? ch_tlcs[ch]->ResidentStore() : nullptr;
    if (ch_tlcs[ch] && ch_stores[ch] == nullptr &&
        ch_tlcs[ch]->BlockCount() > 0) {
      ch_rows[ch] = ch_tlcs[ch]->TotalRows();
    } else {
      if (!ch_stores[ch]) {
        std::vector<slot_t> fcols = channels[ch].expr_cols;
        fcols.push_back(channels[ch].fk_dim);
        fcols.push_back(channels[ch].fk_date);
        std::ranges::sort(fcols);
        fcols.erase(std::ranges::unique(fcols).begin(), fcols.end());
        ch_stores[ch] = GetOrBuildLSTableStore(
            context.txn_, *channels[ch].fact_tbl, true, &fcols, false);
      }
      if (!ch_stores[ch] || !ch_stores[ch]->HasColumn(channels[ch].fk_dim) ||
          !ch_stores[ch]->HasColumn(channels[ch].fk_date)) {
        return std::optional<Relation>{};
      }
      for (slot_t ec : channels[ch].expr_cols) {
        if (!ch_stores[ch]->HasColumn(ec)) {
          return std::optional<Relation>{};
        }
      }
      ch_rows[ch] = ch_stores[ch]->total_rows;
    }
  }
  std::ranges::sort(
      ch_order, [&](size_t a, size_t b) { return ch_rows[a] < ch_rows[b]; });

  constexpr uint32_t kNoDense = std::numeric_limits<uint32_t>::max();
  std::vector<uint32_t> sk_to_dense(static_cast<size_t>(sk_span) + 1, kNoDense);
  std::vector<int64_t> active_sks;
  active_sks.reserve(dim_store->total_rows);
  for (size_t pos = 0; pos < sk_to_loc.size(); ++pos) {
    if (sk_to_loc[pos] != 0) {
      sk_to_dense[pos] = static_cast<uint32_t>(active_sks.size());
      active_sks.push_back(sk_min + static_cast<int64_t>(pos));
    }
  }
  // Per-channel (y1_sum, y2_sum, y2_valid) aligned to `active_sks`.
  std::vector<std::vector<double>> saved_y1(num_channels);
  std::vector<std::vector<double>> saved_y2(num_channels);
  std::vector<std::vector<uint8_t>> saved_y2_valid(num_channels);

  for (size_t oi = 0; oi < num_channels; ++oi) {
    const size_t ch = ch_order[oi];
    const ChannelSpec& cs = channels[ch];
    const size_t n_active = active_sks.size();
    if (n_active == 0) {
      return std::optional<Relation>(make_empty_out());
    }
    const bool use_tlcs = (ch_tlcs[ch] != nullptr && ch_stores[ch] == nullptr &&
                           ch_tlcs[ch]->BlockCount() > 0);
    const size_t nb =
        use_tlcs ? ch_tlcs[ch]->BlockCount() : ch_stores[ch]->blocks.size();
    const size_t nw = std::max<size_t>(1, ParallelWorkerCount(nb));

    struct Tuple {
      uint32_t dense_yr{0};  // (dense_id << 1) | (yr_tag - 1)
      bool is_null{false};
      double val{0.0};
    };
    std::vector<std::array<std::vector<Tuple>, kShards>> w_buckets(nw);
    std::atomic<bool> decode_err{false};

    // Build deduplicated column list for TLCS decode.
    std::vector<slot_t> t_cols;
    t_cols.push_back(cs.fk_date);
    t_cols.push_back(cs.fk_dim);
    std::array<size_t, 8> expr_tpos{};
    for (size_t ei = 0; ei < cs.expr_cols.size(); ++ei) {
      auto it = std::ranges::find(t_cols, cs.expr_cols[ei]);
      if (it == t_cols.end()) {
        expr_tpos[ei] = t_cols.size();
        t_cols.push_back(cs.expr_cols[ei]);
      } else {
        expr_tpos[ei] = static_cast<size_t>(std::distance(t_cols.begin(), it));
      }
    }

    auto eval_expr_row = [&](const auto& get_cell, uint32_t r,
                             double* out_val) noexcept -> bool {
      std::array<double, 32> vals{};
      const size_t nops = cs.expr_ops.size();
      for (size_t opi = 0; opi < nops; ++opi) {
        const FactExprOp& op = cs.expr_ops[opi];
        switch (op.kind) {
          case FactExprOp::Kind::kCol: {
            double v = 0.0;
            if (!get_cell(op.col_idx, op.col_is_double, r, &v)) {
              return false;
            }
            vals[opi] = v;
            break;
          }
          case FactExprOp::Kind::kConst:
            vals[opi] = op.cval;
            break;
          case FactExprOp::Kind::kAdd:
            vals[opi] = vals[op.left] + vals[op.right];
            break;
          case FactExprOp::Kind::kSub:
            vals[opi] = vals[op.left] - vals[op.right];
            break;
          case FactExprOp::Kind::kMul:
            vals[opi] = vals[op.left] * vals[op.right];
            break;
          case FactExprOp::Kind::kDiv:
            if (vals[op.right] == 0.0) {
              return false;
            }
            vals[opi] = vals[op.left] / vals[op.right];
            break;
        }
      }
      *out_val = vals[cs.expr_root];
      return true;
    };

    // Use high-bit contiguous range sharding (>= 64 elements per shard) so
    // parallel accum_shard workers never false-share cache lines on cur_y1/y2
    // or cur_y1_has/y2_has and each shard stays L2-resident.
    uint32_t shard_shift = 6;
    while ((n_active >> shard_shift) >= kShards) {
      ++shard_shift;
    }

    auto scan_fact = [&](size_t w) {
      auto& local = w_buckets[w];
      if (use_tlcs) {
        TlcsFile::DecodedBlock blk_key;
        TlcsFile::DecodedBlock blk_expr;
        std::vector<uint8_t> io_scratch;
        const std::array<slot_t, 2> key_cols{cs.fk_date, cs.fk_dim};
        const std::span<const slot_t> expr_only_cols =
            t_cols.size() > 2
                ? std::span<const slot_t>(t_cols.data() + 2, t_cols.size() - 2)
                : std::span<const slot_t>{};
        struct MatchedRow {
          uint32_t r{0};
          uint32_t dense_yr{0};
        };
        std::vector<MatchedRow> matched;
        matched.reserve(4096);
        for (size_t b = w; b < nb; b += nw) {
          if (decode_err.load(std::memory_order_relaxed)) {
            return;
          }
          int64_t bmin = 0;
          int64_t bmax = 0;
          if (ch_tlcs[ch]->BlockIntBounds(static_cast<uint32_t>(b), cs.fk_date,
                                          &bmin, &bmax) &&
              (bmax < d_min || bmin > d_max)) {
            continue;
          }
          if (!ch_tlcs[ch]
                   ->DecodeBlockColumns(static_cast<uint32_t>(b), key_cols,
                                        cs.fact_schema, &blk_key, true,
                                        &io_scratch,
                                        /*allow_zero_copy_cache=*/true)
                   .ok()) {
            decode_err.store(true, std::memory_order_relaxed);
            return;
          }
          const uint32_t nr = blk_key.row_count;
          if (nr == 0) {
            continue;
          }
          const auto& c_dt = blk_key.Column(0);
          const auto& c_sk = blk_key.Column(1);
          matched.clear();
          for (uint32_t r = 0; r < nr; ++r) {
            if ((c_dt.has_null && c_dt.IsNull(r)) ||
                (c_sk.has_null && c_sk.IsNull(r))) {
              continue;
            }
            const int64_t dsk = c_dt.int_cells[r];
            if (dsk < d_min || dsk > d_max) {
              continue;
            }
            const uint8_t yr_tag = date_to_yr[static_cast<size_t>(
                static_cast<uint64_t>(dsk) - static_cast<uint64_t>(d_min))];
            if (yr_tag == 0) {
              continue;
            }
            const int64_t sk = c_sk.int_cells[r];
            if (sk < sk_min || sk > sk_max) {
              continue;
            }
            const uint32_t did = sk_to_dense[static_cast<size_t>(
                static_cast<uint64_t>(sk) - static_cast<uint64_t>(sk_min))];
            if (did == kNoDense) {
              continue;
            }
            matched.push_back(MatchedRow{
                .r = r,
                .dense_yr = (did << 1U) | static_cast<uint32_t>(yr_tag - 1U)});
          }
          if (matched.empty()) {
            continue;
          }
          if (!expr_only_cols.empty() &&
              !ch_tlcs[ch]
                   ->DecodeBlockColumns(static_cast<uint32_t>(b),
                                        expr_only_cols, cs.fact_schema,
                                        &blk_expr, true, &io_scratch,
                                        /*allow_zero_copy_cache=*/true)
                   .ok()) {
            decode_err.store(true, std::memory_order_relaxed);
            return;
          }
          auto get_cell = [&](uint8_t ei, bool is_dbl, uint32_t r,
                              double* out_v) noexcept -> bool {
            const size_t tpos = expr_tpos[ei];
            const auto& col =
                tpos < 2 ? blk_key.Column(tpos) : blk_expr.Column(tpos - 2);
            if (col.has_null && col.IsNull(r)) {
              return false;
            }
            const int64_t bits = col.int_cells[r];
            if (!is_dbl) {
              *out_v = static_cast<double>(bits);
            } else {
              std::memcpy(out_v, &bits, sizeof(double));
            }
            return true;
          };
          for (const MatchedRow& m : matched) {
            const uint32_t shard = (m.dense_yr >> 1U) >> shard_shift;
            double val = 0.0;
            if (!eval_expr_row(get_cell, m.r, &val)) {
              // NULL inside SUM() is ignored, but still creates the group!
              local[shard].push_back(
                  Tuple{.dense_yr = m.dense_yr, .is_null = true, .val = 0.0});
              continue;
            }
            local[shard].push_back(
                Tuple{.dense_yr = m.dense_yr, .is_null = false, .val = val});
          }
        }
        return;
      }
      const auto& st = *ch_stores[ch];
      for (size_t b = w; b < nb; b += nw) {
        const LSTablePageBlock& blk = st.blocks[b];
        const uint32_t nr = blk.row_count;
        if (nr == 0) {
          continue;
        }
        const auto& c_dt = blk.columns[cs.fk_date];
        if (c_dt.has_min_max &&
            (c_dt.max_int < d_min || c_dt.min_int > d_max)) {
          continue;
        }
        const auto& c_sk = blk.columns[cs.fk_dim];
        auto get_cell = [&](uint8_t ei, bool is_dbl, uint32_t r,
                            double* out_v) noexcept -> bool {
          const auto& col = blk.columns[cs.expr_cols[ei]];
          if (col.has_null && col.IsNull(r)) {
            return false;
          }
          const int64_t bits = col.IntAt(r);
          if (!is_dbl) {
            *out_v = static_cast<double>(bits);
          } else {
            std::memcpy(out_v, &bits, sizeof(double));
          }
          return true;
        };
        for (uint32_t r = 0; r < nr; ++r) {
          if ((c_dt.has_null && c_dt.IsNull(r)) ||
              (c_sk.has_null && c_sk.IsNull(r))) {
            continue;
          }
          const int64_t dsk = c_dt.IntAt(r);
          if (dsk < d_min || dsk > d_max) {
            continue;
          }
          const uint8_t yr_tag = date_to_yr[static_cast<size_t>(
              static_cast<uint64_t>(dsk) - static_cast<uint64_t>(d_min))];
          if (yr_tag == 0) {
            continue;
          }
          const int64_t sk = c_sk.IntAt(r);
          if (sk < sk_min || sk > sk_max) {
            continue;
          }
          const uint32_t did = sk_to_dense[static_cast<size_t>(
              static_cast<uint64_t>(sk) - static_cast<uint64_t>(sk_min))];
          if (did == kNoDense) {
            continue;
          }
          double val = 0.0;
          if (!eval_expr_row(get_cell, r, &val)) {
            local[did >> shard_shift].push_back(Tuple{
                .dense_yr = (did << 1U) | static_cast<uint32_t>(yr_tag - 1U),
                .is_null = true,
                .val = 0.0});
            continue;
          }
          local[did >> shard_shift].push_back(Tuple{
              .dense_yr = (did << 1U) | static_cast<uint32_t>(yr_tag - 1U),
              .is_null = false,
              .val = val});
        }
      }
    };
    if (RunParallelTasks(nw, scan_fact) != Status::kSuccess ||
        decode_err.load(std::memory_order_relaxed)) {
      return std::optional<Relation>{};
    }

    // Parallel 64-shard L2-resident accumulation.
    std::vector<double> cur_y1(n_active, 0.0);
    std::vector<double> cur_y2(n_active, 0.0);
    std::vector<uint8_t> cur_y1_has(n_active, 0);
    std::vector<uint8_t> cur_y2_has(n_active, 0);
    std::vector<uint8_t> cur_y2_nonnull(n_active, 0);
    auto accum_shard = [&](size_t s) {
      for (size_t w = 0; w < nw; ++w) {
        for (const Tuple& t : w_buckets[w][s]) {
          const uint32_t did = t.dense_yr >> 1U;
          const uint32_t yr = t.dense_yr & 1U;
          if (yr == 0) {
            if (!t.is_null) {
              cur_y1[did] += t.val;
              cur_y1_has[did] = 1;
            }
          } else {
            cur_y2_has[did] = 1;
            if (!t.is_null) {
              cur_y2[did] += t.val;
              cur_y2_nonnull[did] = 1;
            }
          }
        }
        std::vector<Tuple>{}.swap(w_buckets[w][s]);
      }
    };
    if (RunParallelTasks(kShards, accum_shard) != Status::kSuccess) {
      return std::optional<Relation>{};
    }

    // Compact `active_sks` to only customers with `y1 > 0 && has_y2` in this
    // channel (progressive semi-filtering!).
    std::vector<int64_t> next_sks;
    std::vector<uint32_t> keep_old_did;
    next_sks.reserve(n_active / 2);
    keep_old_did.reserve(n_active / 2);
    for (size_t did = 0; did < n_active; ++did) {
      const int64_t sk = active_sks[did];
      const auto pos = static_cast<size_t>(static_cast<uint64_t>(sk) -
                                           static_cast<uint64_t>(sk_min));
      if (cur_y1_has[did] != 0 && cur_y1[did] > 0.0 && cur_y2_has[did] != 0) {
        sk_to_dense[pos] = static_cast<uint32_t>(next_sks.size());
        next_sks.push_back(sk);
        keep_old_did.push_back(static_cast<uint32_t>(did));
      } else {
        sk_to_dense[pos] = kNoDense;
      }
    }
    // Compact previously saved channels and store this channel's sums.
    for (size_t prev_oi = 0; prev_oi < oi; ++prev_oi) {
      const size_t pch = ch_order[prev_oi];
      std::vector<double> ny1(keep_old_did.size());
      std::vector<double> ny2(keep_old_did.size());
      std::vector<uint8_t> nv(keep_old_did.size());
      for (size_t j = 0; j < keep_old_did.size(); ++j) {
        ny1[j] = saved_y1[pch][keep_old_did[j]];
        ny2[j] = saved_y2[pch][keep_old_did[j]];
        nv[j] = saved_y2_valid[pch][keep_old_did[j]];
      }
      saved_y1[pch] = std::move(ny1);
      saved_y2[pch] = std::move(ny2);
      saved_y2_valid[pch] = std::move(nv);
    }
    std::vector<double> ny1(keep_old_did.size());
    std::vector<double> ny2(keep_old_did.size());
    std::vector<uint8_t> nvalid(keep_old_did.size(), 0);
    for (size_t j = 0; j < keep_old_did.size(); ++j) {
      const uint32_t od = keep_old_did[j];
      ny1[j] = cur_y1[od];
      ny2[j] = cur_y2[od];
      nvalid[j] = cur_y2_nonnull[od];
    }
    saved_y1[ch] = std::move(ny1);
    saved_y2[ch] = std::move(ny2);
    saved_y2_valid[ch] = std::move(nvalid);
    active_sks = std::move(next_sks);
  }

  // Step 4: Apply ratio comparisons on surviving `active_sks`.
  std::vector<int64_t> final_sks;
  final_sks.reserve(active_sks.size());
  for (size_t j = 0; j < active_sks.size(); ++j) {
    bool pass = true;
    for (const RatioCmp& rc : ratios) {
      if (saved_y2_valid[rc.lhs_ch][j] == 0 ||
          saved_y2_valid[rc.rhs_ch][j] == 0) {
        pass = false;
        break;
      }
      const double ly2 = saved_y2[rc.lhs_ch][j];
      const double ry2 = saved_y2[rc.rhs_ch][j];
      const double lv = (ly2 * rc.lhs_scale) / saved_y1[rc.lhs_ch][j];
      const double rv = (ry2 * rc.rhs_scale) / saved_y1[rc.rhs_ch][j];
      const bool ok =
          rc.op == BinaryOperation::kGreaterThan ? (lv > rv) : (lv < rv);
      if (!ok) {
        pass = false;
        break;
      }
    }
    if (pass) {
      final_sks.push_back(active_sks[j]);
    }
  }
  if (final_sks.empty()) {
    return std::optional<Relation>(make_empty_out());
  }

  // Step 5: Late-materialize projected `dim_tbl` columns ONLY for `final_sks`,
  // sort with ORDER BY + LIMIT K, and emit Relation.
  struct OutRow {
    uint32_t bi{0};
    uint32_t ri{0};
  };
  std::vector<OutRow> out_rows;
  out_rows.reserve(final_sks.size());
  for (int64_t sk : final_sks) {
    const uint64_t packed = sk_to_loc[static_cast<size_t>(
        static_cast<uint64_t>(sk) - static_cast<uint64_t>(sk_min))];
    out_rows.push_back(
        OutRow{.bi = static_cast<uint32_t>(packed >> 32U),
               .ri = static_cast<uint32_t>(packed & 0xFFFFFFFFULL) - 1U});
  }
  if (!ord_specs.empty()) {
    auto row_less = [&](const OutRow& a, const OutRow& b) noexcept -> bool {
      for (const OrdSpec& os : ord_specs) {
        const ProjCol& pc = proj_cols[os.proj_idx];
        const auto& ca = dim_store->blocks[a.bi].columns[pc.dim_slot];
        const auto& cb = dim_store->blocks[b.bi].columns[pc.dim_slot];
        const bool na = ca.has_null && ca.IsNull(a.ri);
        const bool nb = cb.has_null && cb.IsNull(b.ri);
        if (na != nb) {
          return os.nulls_first ? na : nb;
        }
        if (na) {
          continue;
        }
        int cmp = 0;
        if (pc.type == ValueType::kVarChar) {
          const std::string_view sa = ca.VarcharAt(a.ri);
          const std::string_view sb = cb.VarcharAt(b.ri);
          cmp = sa.compare(sb);
        } else if (pc.type == ValueType::kInt64 ||
                   pc.type == ValueType::kDate) {
          const int64_t va = ca.IntAt(a.ri);
          const int64_t vb = cb.IntAt(b.ri);
          cmp = (va < vb) ? -1 : (va > vb ? 1 : 0);
        } else if (pc.type == ValueType::kDouble) {
          double va = 0.0;
          double vb = 0.0;
          const int64_t ba = ca.IntAt(a.ri);
          const int64_t bb = cb.IntAt(b.ri);
          std::memcpy(&va, &ba, sizeof(double));
          std::memcpy(&vb, &bb, sizeof(double));
          const bool a_nan = std::isnan(va);
          const bool b_nan = std::isnan(vb);
          if (a_nan != b_nan) {
            cmp = a_nan ? -1 : 1;
          } else if (a_nan) {
            cmp = 0;
          } else {
            cmp = (va < vb) ? -1 : (va > vb ? 1 : 0);
          }
        }
        if (cmp != 0) {
          return os.asc ? (cmp < 0) : (cmp > 0);
        }
      }
      return false;
    };
    if (statement.HasLimit() && statement.Limit() < out_rows.size()) {
      std::partial_sort(
          out_rows.begin(),
          out_rows.begin() + static_cast<std::ptrdiff_t>(statement.Limit()),
          out_rows.end(), row_less);
      out_rows.resize(statement.Limit());
    } else {
      std::sort(out_rows.begin(), out_rows.end(), row_less);
    }
  } else if (statement.HasLimit() && statement.Limit() < out_rows.size()) {
    out_rows.resize(statement.Limit());
  }

  Relation out = make_empty_out();
  out.rows.reserve(out_rows.size());
  for (const OutRow& r : out_rows) {
    std::vector<Value> vals;
    vals.reserve(proj_cols.size());
    for (const ProjCol& pc : proj_cols) {
      const auto& col = dim_store->blocks[r.bi].columns[pc.dim_slot];
      if (col.has_null && col.IsNull(r.ri)) {
        vals.emplace_back();
      } else {
        switch (pc.type) {
          case ValueType::kVarChar:
            vals.emplace_back(std::string(col.VarcharAt(r.ri)));
            break;
          case ValueType::kInt64:
            vals.emplace_back(col.IntAt(r.ri));
            break;
          case ValueType::kDate:
            vals.push_back(Value::DateFromDays(col.IntAt(r.ri)));
            break;
          case ValueType::kDouble: {
            double d = 0.0;
            const int64_t bits = col.IntAt(r.ri);
            std::memcpy(&d, &bits, sizeof(double));
            vals.emplace_back(d);
            break;
          }
          default:
            vals.emplace_back();
            break;
        }
      }
    }
    out.AddRow(Row(std::move(vals)));
  }
  RETURN_IF_FAIL(out.GetStatus());
  return std::optional<Relation>(std::move(out));
}

}  // namespace tinylamb::relational_detail
