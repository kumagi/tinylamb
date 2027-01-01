/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_AGGREGATE_EXPRESSION_HPP
#define TINYLAMB_AGGREGATE_EXPRESSION_HPP

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "expression/expression.hpp"
#include "expression/window_function_expression.hpp"

namespace tinylamb {

// GoogleSQL aggregate filtering: `AGG(x HAVING MAX cond)` only aggregates the
// rows whose `cond` value reaches the group-wide MAX (or MIN) of `cond`.
enum class AggregateHavingModifier : uint8_t { kNone, kMax, kMin };

// GoogleSQL NULL handling modifier (`RESPECT NULLS` / `IGNORE NULLS`).
// `kDefault` lets each aggregate apply its own GoogleSQL default (e.g.
// ARRAY_AGG defaults to RESPECT NULLS, while PERCENTILE_CONT/DISC default to
// IGNORE NULLS).
enum class NullHandling : uint8_t { kDefault, kRespect, kIgnore };

// Multi-stage aggregation mode for exact SUM/AVG split across a Join,
// UNION ALL, or ROLLUP/CUBE grouping-set lattice:
//   kPartial: emits serialized AggregateAccumulator bytes (ValueType::kBytes)
//             without narrowing INT64/UINT64 or rounding/checking
//             DOUBLE/NUMERIC.
//   kCombine: merges partial blobs (skipping NULLs) and re-emits serialized
//             AggregateAccumulator bytes (ValueType::kBytes) for chained
//             stages.
//   kFinal:   merges partial blobs (skipping NULLs from outer-join padding) and
//             finalizes once (single division for AVG, single range/Inf check).
enum class PartialAggMode : uint8_t { kNone, kPartial, kCombine, kFinal };

class AggregateExpression : public ExpressionBase {
 public:
  AggregateExpression(AggregationType type, Expression child,
                      bool distinct = false)
      : type_(type), child_(std::move(child)), distinct_(distinct) {}
  [[nodiscard]] TypeTag NodeKind() const override {
    return TypeTag::kAggregateExp;
  }
  [[nodiscard]] StatusOr<Value> TryEvaluate(
      const Row& row, const Schema& schema) const override;
  [[nodiscard]] Value Evaluate(const Row& row,
                               const Schema& schema) const override;
  [[nodiscard]] tinylamb::Type ResultType(const Schema& schema) const override;
  [[nodiscard]] tinylamb::Type ResultType(const Schema& left,
                                          const Schema& right) const override;
  [[nodiscard]] AggregationType GetType() const { return type_; }
  [[nodiscard]] const Expression& Child() const { return child_; }
  [[nodiscard]] bool Distinct() const { return distinct_; }
  [[nodiscard]] NullHandling GetNullHandling() const { return null_handling_; }
  void SetNullHandling(NullHandling handling) {
    null_handling_ = handling;
    ignore_nulls_ = (handling == NullHandling::kIgnore);
  }
  [[nodiscard]] bool IgnoreNulls() const {
    return null_handling_ == NullHandling::kIgnore;
  }
  [[nodiscard]] bool RespectNulls() const {
    return null_handling_ == NullHandling::kRespect;
  }
  void SetIgnoreNulls(bool ignore_nulls) {
    SetNullHandling(ignore_nulls ? NullHandling::kIgnore
                                 : NullHandling::kDefault);
  }
  void SetRespectNulls(bool respect_nulls) {
    SetNullHandling(respect_nulls ? NullHandling::kRespect
                                  : NullHandling::kDefault);
  }
  [[nodiscard]] AggregateHavingModifier Having() const { return having_; }
  [[nodiscard]] const Expression& HavingCondition() const {
    return having_cond_;
  }
  void SetHaving(AggregateHavingModifier modifier, Expression condition) {
    having_ = modifier;
    having_cond_ = std::move(condition);
  }
  [[nodiscard]] const std::vector<WindowOrderTerm>& InnerOrderBy() const {
    return inner_order_by_;
  }
  void SetInnerOrderBy(std::vector<WindowOrderTerm> order_by) {
    inner_order_by_ = std::move(order_by);
  }
  [[nodiscard]] const std::optional<size_t>& InnerLimit() const {
    return inner_limit_;
  }
  void SetInnerLimit(std::optional<size_t> limit) {
    // NOLINTNEXTLINE(performance-move-const-arg) move is harmless
    inner_limit_ = std::move(limit);
  }
  // STRING_AGG delimiter (second argument), evaluated per row by call sites.
  [[nodiscard]] const Expression& SecondaryArg() const {
    return secondary_arg_;
  }
  void SetSecondaryArg(Expression arg) { secondary_arg_ = std::move(arg); }
  // Trailing arguments of multi-argument aggregates (COVAR(y, x),
  // APPROX_QUANTILES(x, n), APPROX_TOP_SUM(x, w, k), HLL_COUNT.INIT(x, p));
  // evaluated per row and handed to the accumulator.
  [[nodiscard]] const std::vector<Expression>& TrailingArgs() const {
    return trailing_args_;
  }
  void SetTrailingArgs(std::vector<Expression> args) {
    trailing_args_ = std::move(args);
  }
  // Alias kept for call sites that model per-row extras as named arguments
  // (APPROX_TOP_SUM weight / top-N count); same storage as TrailingArgs.
  [[nodiscard]] const std::vector<Expression>& ExtraArgs() const {
    return trailing_args_;
  }
  void SetExtraArgs(std::vector<Expression> args) {
    trailing_args_ = std::move(args);
  }
  // Row-level pre-filter: `AGG(x WHERE cond)` skips rows where cond is not
  // true; streaming-safe, unlike the HAVING MAX/MIN modifier.
  [[nodiscard]] const Expression& WhereFilter() const { return where_filter_; }
  [[nodiscard]] bool HasWhereFilter() const { return where_filter_ != nullptr; }
  void SetWhereFilter(Expression filter) { where_filter_ = std::move(filter); }
  // Per-row positive integer multiplicity (used by one-sided eager aggregation
  // over inner equi-joins so SUM/AVG/COUNT accumulate exact weighted totals
  // without materializing multiplied rows or risking INT64 multiply overflow).
  [[nodiscard]] const Expression& RowWeight() const { return row_weight_; }
  [[nodiscard]] bool HasRowWeight() const { return row_weight_ != nullptr; }
  void SetRowWeight(Expression weight) { row_weight_ = std::move(weight); }
  // Static SQL type of ARRAY_AGG's element (BOOL, INT32, ...), inferred from
  // the argument AST.  Empty means infer from the aggregated values.
  [[nodiscard]] const std::string& ArrayElementSqlType() const {
    return array_element_sql_type_;
  }
  void SetArrayElementSqlType(std::string type) {
    array_element_sql_type_ = std::move(type);
  }
  [[nodiscard]] PartialAggMode GetPartialMode() const noexcept {
    return partial_mode_;
  }
  void SetPartialMode(PartialAggMode mode) noexcept { partial_mode_ = mode; }
  // Aggregates that cannot stream row-at-a-time: they need whole-group
  // context for their HAVING modifier, inner ORDER BY, LIMIT, or per-row
  // trailing arguments (two-input statistics, sketch parameters).
  [[nodiscard]] bool NeedsGroupContext() const {
    return having_ != AggregateHavingModifier::kNone ||
           !inner_order_by_.empty() || inner_limit_.has_value() ||
           !trailing_args_.empty() || secondary_arg_ ||
           type_ == AggregationType::kApproxTopCount ||
           type_ == AggregationType::kApproxTopSum;
  }
  // Multi-level aggregation: SUM(AVG(x) GROUP BY y).  The inner grouping
  // keys are carried through rewrites and can be consumed by a relational
  // implementation when supported.
  [[nodiscard]] const std::vector<Expression>& InnerGroupBy() const {
    return inner_group_by_;
  }
  [[nodiscard]] bool HasInnerGroupBy() const {
    return !inner_group_by_.empty();
  }
  void SetInnerGroupBy(std::vector<Expression> group_by) {
    inner_group_by_ = std::move(group_by);
  }
  [[nodiscard]] std::string ToString() const override;
  void Dump(std::ostream& o) const override;
  [[nodiscard]] std::unordered_set<ColumnName> TouchedColumns() const override;

 private:
  AggregationType type_;
  Expression child_;
  bool distinct_{false};
  bool ignore_nulls_{false};
  NullHandling null_handling_{NullHandling::kDefault};
  AggregateHavingModifier having_{AggregateHavingModifier::kNone};
  Expression having_cond_;
  std::vector<WindowOrderTerm> inner_order_by_;
  std::optional<size_t> inner_limit_;
  Expression secondary_arg_;
  std::vector<Expression> trailing_args_;
  Expression where_filter_;
  Expression row_weight_;
  std::string array_element_sql_type_;
  std::vector<Expression> inner_group_by_;
  PartialAggMode partial_mode_{PartialAggMode::kNone};
};

}  // namespace tinylamb

#endif  // TINYLAMB_AGGREGATE_EXPRESSION_HPP
