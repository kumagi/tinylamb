/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/vector_search_plan.hpp"

#include <algorithm>
#include <cmath>
#include <utility>

#include "common/string_util.hpp"
#include "expression/column_value.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/output_statistics.hpp"
#include "type/column.hpp"

namespace tinylamb {
namespace {

Schema BuildVectorSearchSchema(const Schema& base_schema,
                               const std::string& relation_alias) {
  const std::string rel =
      relation_alias.empty() ? std::string(base_schema.Name()) : relation_alias;
  std::vector<Column> cols;
  cols.reserve(base_schema.ColumnCount() + 1);
  for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
    Column col = base_schema.GetColumn(i);
    col.Name() = ColumnName(rel, col.Name().name);
    cols.push_back(std::move(col));
  }
  cols.emplace_back(ColumnName(rel, "distance"), ValueType::kDouble,
                    Constraint(Constraint::kNotNull));
  return Schema(rel, std::move(cols));
}

bool IsDistanceColumnExpr(const Expression& expr,
                          const Schema& output_schema) noexcept {
  if (!expr || expr->Type() != TypeTag::kColumnValue) {
    return false;
  }
  const ColumnName& cn = expr->AsColumnValue().GetColumnName();
  if (!IdentifierEquals(cn.name, "distance")) {
    return false;
  }
  return cn.schema.empty() || IdentifierEquals(cn.schema, output_schema.Name());
}

}  // namespace

VectorSearchPlan::VectorSearchPlan(
    const Table& table, TableStatistics base_stats, std::string relation_alias,
    std::string index_name, std::string vector_column, size_t vector_col_idx,
    Value query_vector, size_t top_k, size_t ef_search, Expression pushed_where)
    : table_(table),
      relation_alias_(std::move(relation_alias)),
      index_name_(std::move(index_name)),
      vector_column_(std::move(vector_column)),
      vector_col_idx_(vector_col_idx),
      query_vector_(std::move(query_vector)),
      top_k_(top_k),
      ef_search_(ef_search),
      pushed_where_(std::move(pushed_where)),
      output_schema_(
          BuildVectorSearchSchema(table.GetSchema(), relation_alias_)),
      stats_(output_schema_) {
  const Schema& base_schema = table_.GetSchema();
  const size_t base_rows =
      base_stats.IsMeasured()
          ? base_stats.Rows()
          : (base_stats.Rows() > 0
                 ? base_stats.Rows()
                 : plan_detail::EstimateUnmeasuredTableRows(table_));
  double filtered_rows = static_cast<double>(base_rows);
  if (pushed_where_) {
    const double sel = std::clamp(
        base_stats.EstimateSelectivity(base_schema, pushed_where_), 0.0, 1.0);
    filtered_rows = static_cast<double>(base_rows) * sel;
  }
  const size_t clamped_filtered =
      filtered_rows <= 0.0 ? 0U : static_cast<size_t>(std::ceil(filtered_rows));
  emit_rows_ = std::min(top_k_, clamped_filtered);
  const VectorIndexEntry* entry = table_.FindVectorIndex(index_name_);
  const size_t base_ef =
      entry != nullptr ? static_cast<size_t>(entry->params.ef_search) : 32U;
  const size_t eff_ef = std::max({top_k_, ef_search_, base_ef});
  const double log_n =
      std::max(1.0, std::log2(std::max(2.0, static_cast<double>(base_rows))));
  access_rows_ = std::min<size_t>(
      std::max<size_t>(base_rows, emit_rows_),
      static_cast<size_t>(std::ceil(log_n * static_cast<double>(eff_ef))));

  // Construct output statistics aligned with `output_schema_` (`base + dist`).
  std::vector<NamedExpression> proj_items;
  proj_items.reserve(output_schema_.ColumnCount());
  for (size_t i = 0; i < base_schema.ColumnCount(); ++i) {
    const std::string& cname = base_schema.GetColumn(i).Name().name;
    proj_items.emplace_back(cname, ColumnValueExp(ColumnName("", cname)));
  }
  proj_items.emplace_back("distance", ConstantValueExp(Value(0.0)));
  TableStatistics scaled = base_stats.ScaleCardinality(emit_rows_);
  stats_ = plan_detail::ProjectedStats(scaled, base_schema, proj_items,
                                       output_schema_);
}

bool VectorSearchPlan::ContainsParameterSlots() const {
  return pushed_where_ != nullptr && ContainsParameterSlot(pushed_where_);
}

bool VectorSearchPlan::InstallParameterSlots(
    const std::vector<Value>& parameters, size_t* cursor,
    std::vector<Expression>* slots) {
  (void)parameters;
  (void)cursor;
  if (!pushed_where_) {
    return true;
  }
  return CollectParameterSlots(&pushed_where_, slots);
}

bool VectorSearchPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                   const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool VectorSearchPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  if (expressions.size() != 1 || ascending.size() != 1 || !ascending[0]) {
    return false;
  }
  if (!nulls_first.empty() && nulls_first[0].has_value() && *nulls_first[0]) {
    return false;
  }
  return IsDistanceColumnExpr(expressions[0], output_schema_);
}

void VectorSearchPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(std::max(indent, 0))) << ToString();
}

std::string VectorSearchPlan::ToString() const {
  return "VectorIndexScan(table=" + std::string(table_.GetSchema().Name()) +
         ", index=" + index_name_ + ", column=" + vector_column_ +
         ", top_k=" + std::to_string(top_k_) +
         ", ef_search=" + std::to_string(ef_search_) +
         ", strategy=post, approx=true)";
}

}  // namespace tinylamb
