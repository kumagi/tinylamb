/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "plan/selection_plan.hpp"

#include <cmath>
#include <cstddef>
#include <mutex>
#include <ostream>
#include <string>

#include "common/constants.hpp"
#include "common/join_kind.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "plan.hpp"
#include "plan/index_only_scan_plan.hpp"
#include "plan/index_scan_plan.hpp"
#include "plan/output_statistics.hpp"
#include "plan/product_plan.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb {
namespace {

TableStatistics FilteredStats(const TableStatistics& input, const Schema& sc,
                              const Expression& pred) {
  TableStatistics filtered = input.Filter(sc, pred);
  const size_t live = input.LiveRows();
  // Keep contradictions proven by Filter, but not a zero that came only
  // from an empty ANALYZE snapshot followed by inserts.
  if (live == input.Rows() || (input.Rows() != 0 && filtered.Rows() == 0)) {
    return filtered;
  }
  const double rows =
      std::ceil(plan_detail::EstimateLiveFilteredRows(input, sc, pred));
  const size_t target =
      rows >= static_cast<double>(live) ? live : static_cast<size_t>(rows);
  return filtered.ScaleCardinality(target,
                                   /*is_subset=*/target <= filtered.Rows());
}

}  // namespace

SelectionPlan::SelectionPlan(Plan src, Expression exp,
                             const TableStatistics& stat)
    : src_(std::move(src)),
      exp_(std::move(exp)),
      stats_(FilteredStats(stat, src_->GetSchema(), exp_)) {}

// EmitExecutor lives in the relational factory
// (executor/relational_factory.cpp).

const Schema& SelectionPlan::GetSchema() const { return src_->GetSchema(); }

size_t SelectionPlan::AccessRowCount() const { return src_->AccessRowCount(); }

const TableStatistics& SelectionPlan::GetStats() const {
  std::scoped_lock lock(stats_mu_);
  if (!stats_.has_value()) {
    stats_.emplace(FilteredStats(src_->GetStats(), src_->GetSchema(), exp_));
  }
  return *stats_;
}

size_t SelectionPlan::EmitRowCount() const { return GetStats().Rows(); }

void SelectionPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(indent > 0 ? static_cast<size_t>(indent) : size_t{0})
    << "Select: [";
  if (exp_) {
    exp_->Dump(o);
  }
  o << "] (estimated rows: " << EmitRowCount() << ")\n";
  DumpChild(o, *src_, indent + 2);
}

std::string SelectionPlan::ToString() const {
  return "Select: [" + (exp_ ? exp_->ToString() : std::string("?")) +
         "] (estimated rows: " + std::to_string(EmitRowCount()) + ")";
}

Expression SelectionPlan::ChildScanPredicate() const {
  if (const auto* scan = dynamic_cast<const IndexScanPlan*>(src_.get())) {
    return scan->ScanPredicate();
  }
  if (const auto* scan = dynamic_cast<const IndexOnlyScanPlan*>(src_.get())) {
    return scan->ScanPredicate();
  }
  // Inner ProductPlans enforce non-subquery ResidualNote() directly (via packed
  // tuple residual / in-loop BNL evaluation or a single post-probe FilterOp).
  // Non-inner joins (LEFT/RIGHT/FULL OUTER) apply ResidualNote() inside ON,
  // which does not filter unmatched NULL-padded rows, and subquery predicates
  // stay on the wrapping SelectionPlan so ApplyCache/SelectionStats run once
  // without a duplicate subquery region.
  if (const auto* prod = dynamic_cast<const ProductPlan*>(src_.get());
      prod != nullptr && prod->Kind() == JoinKind::kInner &&
      prod->ResidualNote() && !ContainsVolatileCall(prod->ResidualNote()) &&
      !ExpressionContainsQuery(prod->ResidualNote())) {
    return prod->ResidualNote();
  }
  return nullptr;
}

bool SelectionPlan::ChildAppliesPredicate() const {
  // Identity is intentional: text rendering does not preserve every piece
  // of expression metadata, including collation and parameter ownership.
  return exp_ && ChildScanPredicate() == exp_;
}

bool SelectionPlan::ContainsParameterSlots() const {
  return ContainsParameterSlot(exp_) || src_->ContainsParameterSlots();
}

bool SelectionPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                          size_t* cursor,
                                          std::vector<Expression>* slots) {
  if (ChildAppliesPredicate()) {
    return src_->InstallParameterSlots(parameters, cursor, slots);
  }
  return CollectParameterSlots(&exp_, slots) &&
         src_->InstallParameterSlots(parameters, cursor, slots);
}

}  // namespace tinylamb
