/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_PLAN_VECTOR_SEARCH_PLAN_HPP
#define TINYLAMB_PLAN_VECTOR_SEARCH_PLAN_HPP

#include <cstddef>
#include <optional>
#include <ostream>
#include <string>
#include <vector>

#include "expression/expression.hpp"
#include "plan/plan.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Physical post-filter HNSW approximate nearest-neighbor scan leaf
// (`HighOp::kVectorScan`). Competes in the main Cascades Memo against the
// canonical exact pre-filter plan (base ScanAlternatives -> NULL-vector filter
// -> predicate -> cosine_distance projection -> NaN filter -> TopN).
class VectorSearchPlan final : public PlanBase {
 public:
  VectorSearchPlan(const Table& table, TableStatistics base_stats,
                   std::string relation_alias, std::string index_name,
                   std::string vector_column, size_t vector_col_idx,
                   Value query_vector, size_t top_k, size_t ef_search,
                   Expression pushed_where = nullptr);
  VectorSearchPlan(const VectorSearchPlan&) = delete;
  VectorSearchPlan(VectorSearchPlan&&) = delete;
  VectorSearchPlan& operator=(const VectorSearchPlan&) = delete;
  VectorSearchPlan& operator=(VectorSearchPlan&&) = delete;
  ~VectorSearchPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kVectorSearch;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override { return &table_; }
  [[nodiscard]] const TableStatistics& GetStats() const override {
    return stats_;
  }
  [[nodiscard]] const Schema& GetSchema() const override {
    return output_schema_;
  }
  [[nodiscard]] size_t AccessRowCount() const override { return access_rows_; }
  [[nodiscard]] size_t EmitRowCount() const override { return emit_rows_; }
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;

  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

  [[nodiscard]] const Table& TableRef() const noexcept { return table_; }
  [[nodiscard]] const std::string& IndexName() const noexcept {
    return index_name_;
  }
  [[nodiscard]] const std::string& VectorColumn() const noexcept {
    return vector_column_;
  }
  [[nodiscard]] size_t VectorColIdx() const noexcept { return vector_col_idx_; }
  [[nodiscard]] const Value& QueryVector() const noexcept {
    return query_vector_;
  }
  [[nodiscard]] size_t TopK() const noexcept { return top_k_; }
  [[nodiscard]] size_t EfSearch() const noexcept { return ef_search_; }
  [[nodiscard]] const Expression& PushedWhere() const noexcept {
    return pushed_where_;
  }

  [[nodiscard]] static Schema BuildOutputSchema(
      const Schema& base_schema, const std::string& relation_alias);
  [[nodiscard]] static TableStatistics BuildOutputStats(
      const TableStatistics& base_stats, const Schema& base_schema,
      const Schema& output_schema, size_t emit_rows);

 private:
  const Table& table_;
  std::string relation_alias_;
  std::string index_name_;
  std::string vector_column_;
  size_t vector_col_idx_{0};
  Value query_vector_{};
  size_t top_k_{0};
  size_t ef_search_{0};
  Expression pushed_where_{};
  Schema output_schema_{};
  TableStatistics stats_;
  size_t access_rows_{0};
  size_t emit_rows_{0};
};

}  // namespace tinylamb

#endif  // TINYLAMB_PLAN_VECTOR_SEARCH_PLAN_HPP
