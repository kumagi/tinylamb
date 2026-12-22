/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/recursive_cte_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/named_expression.hpp"
#include "expression/statement.hpp"
#include "plan/output_statistics.hpp"
#include "plan/plan.hpp"
#include "table/table_statistics.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"

namespace tinylamb {
namespace {

constexpr size_t kDefaultRecursionIters = 10;
constexpr uint64_t kMaxDepthEstimateIters = 1024;
constexpr double kMaxBranchingFactor = 4.0;

TableStatistics BuildRecursiveCteStats(
    const Plan& child, const Plan& recursive_child, const Schema& schema,
    const std::optional<RecursiveDepthSpec>& depth_spec) {
  const size_t anchor_rows = child ? child->EmitRowCount() : 1;
  const bool anchor_measured =
      child != nullptr && child->GetStats().IsMeasured();
  std::optional<size_t> rec_rows;
  if (recursive_child != nullptr && recursive_child->GetStats().IsMeasured()) {
    rec_rows = recursive_child->EmitRowCount();
  }
  const size_t out_rows =
      RecursiveCtePlan::EstimateOutputRows(anchor_rows, rec_rows, depth_spec);
  const bool empty_depth =
      depth_spec.has_value() &&
      (depth_spec->upper < depth_spec->lower || depth_spec->upper < 0);
  const bool known_empty =
      out_rows == 0 && ((anchor_rows == 0 && anchor_measured) || empty_depth);
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    if (known_empty) {
      cols.push_back(ColumnStats::FromRawParts(
          col.Type(), 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, 0.0,
          col.GetCollation(), false, true));
      continue;
    }
    if (depth_spec.has_value() && !empty_depth && out_rows > 0 &&
        col.Type() == ValueType::kInt64 &&
        IdentifierEquals(col.Name().name, depth_spec->column)) {
      const int64_t eff_lo = std::max<int64_t>(0, depth_spec->lower);
      cols.push_back(plan_detail::MakeUniformIntRangeStats(
          eff_lo, depth_spec->upper, out_rows, 0));
      continue;
    }
    double avg_w = 0.0;
    uint8_t coll = col.GetCollation();
    if (child != nullptr && i < child->GetStats().Columns()) {
      const ColumnStats& ac = child->GetStats().Column(i);
      avg_w = ac.AvgWidthBytes();
      if (coll == 0) {
        coll = ac.CollationId();
      }
    }
    cols.push_back(ColumnStats::FromRawParts(
        col.Type(), 0, 0, 0, {}, {}, {}, {}, 0.0, 0.0, 0.0, avg_w, coll,
        /*norms_exact_upper=*/false, /*is_measured=*/false));
  }
  TableStatistics out(schema);
  out.Assign(out_rows, std::move(cols), /*layout_generation=*/0,
             known_empty ? std::optional<bool>(true) : std::nullopt);
  return out;
}

Schema BuildRecursiveCteSchema(
    const Plan& child, const std::string& cte_name,
    const std::shared_ptr<const SelectStatement>& body,
    const std::optional<RecursiveDepthSpec>& depth_spec,
    Schema declared_schema) {
  if (declared_schema.ColumnCount() > 0) {
    return declared_schema;
  }
  if (child && child->GetSchema().ColumnCount() > 0) {
    return child->GetSchema();
  }
  if (body) {
    std::vector<Column> cols;
    cols.reserve(body->SelectList().size());
    for (const NamedExpression& item : body->SelectList()) {
      cols.emplace_back(ColumnName(cte_name, item.name), ValueType::kNull);
    }
    if (depth_spec.has_value()) {
      cols.emplace_back(ColumnName(cte_name, depth_spec->column),
                        ValueType::kInt64);
    }
    return {cte_name, std::move(cols)};
  }
  return declared_schema;
}

}  // namespace

size_t RecursiveCtePlan::EstimateOutputRows(
    size_t anchor_rows, std::optional<size_t> measured_recursive_rows,
    const std::optional<RecursiveDepthSpec>& depth_spec) {
  if (anchor_rows == 0) {
    return 0;
  }
  size_t iters = kDefaultRecursionIters;
  if (depth_spec.has_value()) {
    if (depth_spec->upper < depth_spec->lower || depth_spec->upper < 0) {
      return 0;
    }
    const int64_t eff_lo = std::max<int64_t>(0, depth_spec->lower);
    const uint64_t span = static_cast<uint64_t>(depth_spec->upper) -
                          static_cast<uint64_t>(eff_lo);
    const uint64_t cnt =
        span == std::numeric_limits<uint64_t>::max() ? span : span + 1;
    iters =
        static_cast<size_t>(std::min<uint64_t>(cnt, kMaxDepthEstimateIters));
  }
  if (measured_recursive_rows.has_value()) {
    if (*measured_recursive_rows == 0) {
      return anchor_rows;
    }
    const auto a = static_cast<double>(anchor_rows);
    const double r =
        std::clamp(static_cast<double>(*measured_recursive_rows) / a, 0.0,
                   kMaxBranchingFactor);
    double sum = 0.0;
    if (std::fabs(r - 1.0) < 1e-9) {
      sum = a * static_cast<double>(iters);
    } else {
      const double rn = std::pow(r, static_cast<double>(iters));
      sum = std::isfinite(rn) ? (a * (rn - 1.0) / (r - 1.0))
                              : std::numeric_limits<double>::infinity();
    }
    if (!std::isfinite(sum) || sum >= 1e18) {
      return std::numeric_limits<size_t>::max();
    }
    return std::max<size_t>(anchor_rows,
                            static_cast<size_t>(std::llround(sum)));
  }
  return plan_detail::SatMul(anchor_rows, iters);
}

RecursiveCtePlan::RecursiveCtePlan(Plan child, std::string cte_name,
                                   std::shared_ptr<const SelectStatement> body,
                                   std::optional<RecursiveDepthSpec> depth_spec,
                                   Schema schema)
    : child_(std::move(child)),
      cte_name_(std::move(cte_name)),
      body_(std::move(body)),
      depth_spec_(std::move(depth_spec)),
      schema_(BuildRecursiveCteSchema(child_, cte_name_, body_, depth_spec_,
                                      std::move(schema))),
      stats_(BuildRecursiveCteStats(child_, recursive_child_, schema_,
                                    depth_spec_)) {}

RecursiveCtePlan::RecursiveCtePlan(Plan child, Plan recursive_child,
                                   std::string cte_name,
                                   std::shared_ptr<const SelectStatement> body,
                                   std::optional<RecursiveDepthSpec> depth_spec,
                                   Schema schema)
    : child_(std::move(child)),
      recursive_child_(std::move(recursive_child)),
      cte_name_(std::move(cte_name)),
      body_(std::move(body)),
      depth_spec_(std::move(depth_spec)),
      schema_(BuildRecursiveCteSchema(child_, cte_name_, body_, depth_spec_,
                                      std::move(schema))),
      stats_(BuildRecursiveCteStats(child_, recursive_child_, schema_,
                                    depth_spec_)) {}

void RecursiveCtePlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << "RecursiveCtePlan: ["
         << cte_name_ << "]";
  if (depth_spec_.has_value()) {
    output << " (depth_column: " << depth_spec_->column << ", range: ["
           << depth_spec_->lower << ", " << depth_spec_->upper << "])";
  }
  output << " (schema: " << schema_ << ")\n";
  if (child_) {
    DumpChild(output, *child_, indent + 2);
  }
  if (recursive_child_) {
    DumpChild(output, *recursive_child_, indent + 2);
  }
}

std::string RecursiveCtePlan::ToString() const {
  std::ostringstream ss;
  Dump(ss, 0);
  return ss.str();
}

}  // namespace tinylamb
