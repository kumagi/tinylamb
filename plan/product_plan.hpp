/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_PRODUCT_PLAN_HPP
#define TINYLAMB_PRODUCT_PLAN_HPP

#include <mutex>
#include <optional>

#include "executor/detail/hash_join_mode.hpp"
#include "expression/expression.hpp"
#include "expression/lookup_seek.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {

enum class JoinKind : uint8_t;

class ExecutorBase;

[[nodiscard]] bool IsLowerLookupRange(BinaryOperation operation);
// INT64/DATE bounds whose memcomparable order matches Value::operator<.
[[nodiscard]] bool SupportsLookupRangeType(ValueType type);
[[nodiscard]] std::optional<LookupSeek> DeriveLookupSeek(
    const Index& index, const Schema& right_schema,
    const std::vector<ColumnName>& right_columns,
    const std::vector<ColumnName>& left_columns);

namespace plan_detail {
// Returns a copy of `schema` with NOT NULL and PRIMARY KEY constraints cleared
// for a null-supplying outer/single join side.
[[nodiscard]] Schema MakeNullableSchema(const Schema& schema);

// Builds the canonical output schema for a join of `kind`, clearing NOT NULL
// and PRIMARY KEY on null-supplying sides (LEFT/RIGHT/FULL OUTER and SINGLE).
[[nodiscard]] Schema BuildJoinOutputSchema(const Schema& left,
                                           const Schema& right, JoinKind kind,
                                           const ColumnName& mark_column = {},
                                           bool mark_null_aware = false);
}  // namespace plan_detail

class ProductPlan final : public PlanBase {
 public:
  ProductPlan(Plan left_src, std::vector<ColumnName> left_cols, Plan right_src,
              std::vector<ColumnName> right_cols);
  ProductPlan(Plan left_src, std::vector<ColumnName> left_cols, Plan right_src,
              std::vector<ColumnName> right_cols, HashJoinMode hash_mode,
              std::optional<size_t> estimated_rows = std::nullopt);
  ProductPlan(Plan left_src, std::vector<ColumnName> left_cols, Plan right_src,
              std::vector<ColumnName> right_cols, HashJoinMode hash_mode,
              JoinKind kind,
              std::optional<size_t> estimated_rows = std::nullopt);
  ProductPlan(Plan left_src, std::vector<ColumnName> left_cols, Plan right_src,
              std::vector<ColumnName> right_cols, JoinKind kind,
              std::optional<size_t> estimated_rows = std::nullopt);
  ProductPlan(const Plan& left_src, std::vector<ColumnName> left_cols,
              const Table& right_tbl, const Index& idx,
              std::vector<ColumnName> right_cols,
              const TableStatistics& right_ts,
              std::optional<size_t> estimated_rows = std::nullopt);
  ProductPlan(Plan left_src, std::vector<ColumnName> left_cols,
              const Table& right_tbl, const Index& idx,
              std::vector<ColumnName> right_cols,
              const TableStatistics& right_ts, Schema declared_output,
              std::optional<size_t> estimated_rows = std::nullopt,
              JoinKind kind = JoinKind{});
  ProductPlan(Plan left_src, Plan right_src);
  ProductPlan(Plan left_src, Plan right_src, JoinKind kind,
              std::optional<size_t> estimated_rows = std::nullopt);
  ProductPlan(const ProductPlan&) = delete;
  ProductPlan(ProductPlan&&) = delete;
  ProductPlan& operator=(const ProductPlan&) = delete;
  ProductPlan& operator=(ProductPlan&&) = delete;
  ~ProductPlan() override = default;

  [[nodiscard]] PlanKind NodeKind() const noexcept override {
    return PlanKind::kProduct;
  }
  [[nodiscard]] bool ContainsParameterSlots() const override;
  bool InstallParameterSlots(const std::vector<Value>& parameters,
                             size_t* cursor,
                             std::vector<Expression>* slots) override;

  [[nodiscard]] const Table* ScanSource() const override { return nullptr; }
  [[nodiscard]] const Schema& GetSchema() const override;
  [[nodiscard]] const TableStatistics& GetStats() const override;

  [[nodiscard]] size_t AccessRowCount() const override;
  [[nodiscard]] size_t EmitRowCount() const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending) const override;
  [[nodiscard]] bool IsOrderedBy(
      const std::vector<Expression>& expressions,
      const std::vector<bool>& ascending,
      const std::vector<std::optional<bool>>& nulls_first) const override;
  [[nodiscard]] Collation OrderCollation() const override {
    return PreservesLeftOrder() ? left_src_->OrderCollation()
                                : Collation::kNone;
  }
  [[nodiscard]] Collation OrderCollationAt(size_t key_index) const override {
    return PreservesLeftOrder() ? left_src_->OrderCollationAt(key_index)
                                : Collation::kNone;
  }
  [[nodiscard]] size_t PinnedOrderSkip(
      const std::vector<Expression>& expressions) const override {
    return PreservesLeftOrder() ? left_src_->PinnedOrderSkip(expressions) : 0;
  }
  [[nodiscard]] bool OrderIsMeasured() const override {
    return PreservesLeftOrder() && left_src_->OrderIsMeasured();
  }
  [[nodiscard]] bool PreservesLeftOrder() const noexcept;
  [[nodiscard]] std::vector<const PlanBase*> PlanChildren() const override {
    std::vector<const PlanBase*> out;
    if (left_src_ != nullptr) {
      out.push_back(left_src_.get());
    }
    if (right_src_ != nullptr) {
      out.push_back(right_src_.get());
    }
    return out;
  }
  [[nodiscard]] bool DependsOnClusteredOrder() const override {
    return DependsOnSnapshotProof() ||
           (left_src_ != nullptr && left_src_->DependsOnClusteredOrder()) ||
           (right_src_ != nullptr && right_src_->DependsOnClusteredOrder());
  }
  [[nodiscard]] HashJoinMode GetHashJoinMode() const { return hash_mode_; }
  void SetHashJoinMode(HashJoinMode mode) noexcept { hash_mode_ = mode; }
  [[nodiscard]] JoinKind Kind() const { return kind_; }
  [[nodiscard]] const ColumnName& MarkColumn() const { return mark_column_; }
  [[nodiscard]] bool MarkNullAware() const { return mark_null_aware_; }
  void SetMarkMetadata(ColumnName mark_column, bool mark_null_aware);
  [[nodiscard]] const Plan& Left() const { return left_src_; }
  [[nodiscard]] const Plan& Right() const { return right_src_; }
  [[nodiscard]] const std::vector<ColumnName>& LeftKeys() const {
    return left_cols_;
  }
  [[nodiscard]] const std::vector<ColumnName>& RightKeys() const {
    return right_cols_;
  }
  void SetJoinNotes(std::vector<bool> key_null_safe, Expression residual_note);
  // Updates output row count and outer-join null-padding / uniqueness metadata
  // using domain-based cardinality estimates (rebuilding stats_ via
  // plan_detail::JoinedStats while preserving key_null_safe_).
  void ApplyJoinCardinality(size_t out_rows,
                            std::optional<size_t> unmatched_left,
                            std::optional<size_t> unmatched_right,
                            bool left_unique_on_keys,
                            bool right_unique_on_keys);
  [[nodiscard]] const std::vector<bool>& KeyNullSafe() const {
    return key_null_safe_;
  }
  [[nodiscard]] const Expression& ResidualNote() const {
    return residual_note_;
  }
  void PreferBatchNestedLoop() { batch_nested_loop_ = true; }
  [[nodiscard]] bool PrefersBatchNestedLoop() const {
    return batch_nested_loop_;
  }
  void PreferDynamicFilter(bool build_left) {
    dynamic_filter_ = true;
    dynamic_filter_build_left_ = build_left;
  }
  [[nodiscard]] bool PrefersDynamicFilter() const { return dynamic_filter_; }
  [[nodiscard]] bool DynamicFilterBuildsLeft() const {
    return dynamic_filter_build_left_;
  }
  [[nodiscard]] bool HasExplicitBuildSide() const noexcept;
  // Same as `HasExplicitBuildSide()` except ignores optimizer-chosen
  // `PreferDynamicFilter()`, allowing multi-way Free Join decomposition.
  [[nodiscard]] bool HasPinnedBuildSide() const noexcept;
  [[nodiscard]] bool CanBuildLeftForExistence() const noexcept;
  [[nodiscard]] bool BuildLeft() const noexcept;
  void PreferSemiReduction() { semi_reduction_ = true; }
  [[nodiscard]] bool PrefersSemiReduction() const { return semi_reduction_; }
  void PreferBuildLeft() noexcept { prefer_build_left_ = true; }
  void SetAllowBuildSideFlip(bool allow) noexcept {
    allow_build_side_flip_ = allow;
  }
  [[nodiscard]] bool AllowBuildSideFlip() const noexcept {
    return allow_build_side_flip_;
  }
  void SetSafeKeyGuards(std::vector<JoinSafeKeyGuard> guards) {
    safe_key_guards_ = std::move(guards);
  }
  [[nodiscard]] const std::vector<JoinSafeKeyGuard>& SafeKeyGuards()
      const noexcept {
    return safe_key_guards_;
  }
  // Supplies canonical BestPlan child cardinalities (e.g. from
  // cardinality_oracle or ce_feedback) for BuildLeft() without marking an
  // explicit build side.
  void SetBuildSideRowHints(size_t left_rows, size_t right_rows) noexcept {
    left_build_rows_hint_ = left_rows;
    right_build_rows_hint_ = right_rows;
  }
  [[nodiscard]] const std::optional<LookupSeek>& Lookup() const {
    return lookup_seek_;
  }
  [[nodiscard]] const Table* RightTable() const { return right_tbl_; }
  [[nodiscard]] const Index* RightIndex() const { return right_idx_; }
  // Extends the derived equality prefix with a range bound on the first
  // unpinned index key column (or a second opposite-side bound for intervals).
  bool SetLookupRange(size_t range_key_offset, ColumnName left_column,
                      ColumnName right_column, BinaryOperation operation);
  void Dump(std::ostream& o, int indent) const override;
  [[nodiscard]] std::string ToString() const override;

 private:
  [[nodiscard]] TableStatistics ComputeStats() const;
  [[nodiscard]] size_t UnmeasuredRows() const;
  static size_t BuildRows(const Plan& side);
  void DeriveLookupSeek();
  [[nodiscard]] std::string LookupProbeText() const;

  Plan left_src_;
  Plan right_src_;
  std::vector<ColumnName> left_cols_;
  std::vector<ColumnName> right_cols_;
  const Table* right_tbl_;
  const Index* right_idx_;
  const TableStatistics* right_ts_;
  HashJoinMode hash_mode_{};
  JoinKind kind_{};
  std::vector<bool> key_null_safe_;
  Expression residual_note_;
  bool batch_nested_loop_{false};
  bool dynamic_filter_{false};
  bool dynamic_filter_build_left_{false};
  bool semi_reduction_{false};
  bool prefer_build_left_{false};
  bool allow_build_side_flip_{false};
  std::vector<JoinSafeKeyGuard> safe_key_guards_;
  std::optional<size_t> left_build_rows_hint_{};
  std::optional<size_t> right_build_rows_hint_{};
  std::optional<LookupSeek> lookup_seek_;
  std::optional<size_t> unmatched_left_{};
  std::optional<size_t> unmatched_right_{};
  bool left_unique_on_keys_{false};
  bool right_unique_on_keys_{false};
  ColumnName mark_column_{"", "__mark"};
  bool mark_null_aware_{false};
  Schema output_schema_;
  size_t out_rows_{0};
  bool use_cross_stats_{false};
  mutable std::mutex stats_mu_;
  mutable std::optional<TableStatistics> stats_;
  size_t unmeasured_rows_{0};
};

[[nodiscard]] size_t EstimatedJoinRowCount(
    JoinKind kind, size_t left_rows, size_t right_rows,
    std::optional<size_t> match_rows = std::nullopt,
    std::optional<size_t> left_matched_rows = std::nullopt,
    std::optional<size_t> right_matched_rows = std::nullopt);

[[nodiscard]] double JoinKeyDomainEstimate(const Plan& plan,
                                           const ColumnName& column);
[[nodiscard]] double JoinKeyDomainEstimate(
    const Plan& plan, const std::vector<ColumnName>& columns);
[[nodiscard]] double SemiReductionKeptRows(double probe_rows, double build_rows,
                                           double probe_domain,
                                           double build_domain);
[[nodiscard]] bool SemiReductionIsProfitable(double probe_rows,
                                             double build_rows,
                                             double probe_domain,
                                             double build_domain);
[[nodiscard]] bool SemiReductionProfitable(
    const Plan& probe, const std::vector<ColumnName>& probe_keys,
    const Plan& build, const std::vector<ColumnName>& build_keys);

// Opaque JoinKind predicates/factories (JoinKind is forward-declared here).
[[nodiscard]] bool IsSemiJoinKind(JoinKind kind);
[[nodiscard]] bool IsAntiJoinKind(JoinKind kind);
[[nodiscard]] bool IsNullAwareAntiJoinKind(JoinKind kind);
[[nodiscard]] bool IsLeftOuterJoinKind(JoinKind kind);
[[nodiscard]] bool IsRightOuterJoinKind(JoinKind kind);
[[nodiscard]] bool IsFullOuterJoinKind(JoinKind kind);
[[nodiscard]] JoinKind SemiJoinKind();
[[nodiscard]] JoinKind AntiJoinKind();
[[nodiscard]] JoinKind NullAwareAntiJoinKind();
[[nodiscard]] JoinKind LeftOuterJoinKind();
[[nodiscard]] JoinKind RightOuterJoinKind();
[[nodiscard]] JoinKind FullOuterJoinKind();

}  // namespace tinylamb

#endif  // TINYLAMB_PRODUCT_PLAN_HPP
