/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/window_plan.hpp"

#include <algorithm>
#include <cstddef>
#include <optional>
#include <ostream>
#include <sstream>
#include <string>
#include <vector>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/column_value.hpp"
#include "expression/expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/window_function_expression.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/schema.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {

// Preserve fixed window result types through projections and CTEs.
// Leave value-dependent outputs dynamic for the first non-null value.
ValueType WindowColumnType(const Expression& expr, const Schema& input) {
  using VT = ValueType;
  if (!expr || expr->Type() != TypeTag::kWindowFunctionExp) return VT::kNull;
  const auto& call = expr->AsWindowFunctionCallExpression();
  const auto& fn = call.function;
  if (fn == "ROW_NUMBER" || fn == "RANK" || fn == "DENSE_RANK" ||
      fn == "COUNT" || fn == "COUNTIF" || fn == "NTILE")
    return VT::kInt64;
  if (fn == "PERCENT_RANK" || fn == "CUME_DIST") return VT::kDouble;

  if ((fn != "AVG" && fn != "SUM" && fn != "MIN" && fn != "MAX") ||
      call.args.size() != 1 || !call.args[0] ||
      call.args[0]->Type() != TypeTag::kColumnValue)
    return VT::kNull;
  const int slot = input.Offset(call.args[0]->AsColumnValue().GetColumnName());
  if (slot < 0) return VT::kNull;
  const auto arg = input.GetColumn(slot).Type();
  if (arg == VT::kDouble || (fn == "AVG" && arg == VT::kInt64))
    return VT::kDouble;
  return VT::kNull;
}

Schema BuildWindowSchema(const Schema& input,
                         const std::vector<NamedExpression>& outputs) {
  std::vector<Column> columns;
  columns.reserve(input.ColumnCount() + outputs.size());
  for (size_t i = 0; i < input.ColumnCount(); ++i) {
    columns.push_back(input.GetColumn(i));
  }
  for (const NamedExpression& item : outputs) {
    columns.emplace_back(ColumnName("", item.name),
                         WindowColumnType(item.expression, input));
  }
  return {"", std::move(columns)};
}

TableStatistics BuildWindowStats(const Plan& child, const Schema& schema) {
  if (!child) {
    return plan_detail::MakeSchemaStats(schema, 0);
  }
  const TableStatistics& child_stats = child->GetStats();
  const size_t rows = child->EmitRowCount();
  std::vector<ColumnStats> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    if (i < child_stats.Columns()) {
      cols.push_back(child_stats.Column(i));
    } else {
      cols.emplace_back(schema.GetColumn(i).Type());
    }
  }
  TableStatistics out(schema);
  out.Assign(rows, std::move(cols));
  return out;
}

}  // namespace

WindowPlan::WindowPlan(Plan child, std::vector<NamedExpression> window_outputs,
                       WindowMemoryPolicy memory)
    : child_(std::move(child)),
      window_outputs_(std::move(window_outputs)),
      schema_(BuildWindowSchema(child_ ? child_->GetSchema() : Schema(),
                                window_outputs_)),
      stats_(BuildWindowStats(child_, schema_)),
      memory_(memory) {}

bool WindowPlan::CallsShareOnePartitionKey() const {
  if (window_outputs_.empty()) {
    return false;
  }
  const std::vector<Expression>* shared = nullptr;
  const auto expr_text = [](const Expression& e) {
    return e ? e->ToString() : std::string();
  };
  for (const NamedExpression& item : window_outputs_) {
    if (item.expression == nullptr ||
        item.expression->Type() != TypeTag::kWindowFunctionExp) {
      return false;
    }
    const auto& part =
        item.expression->AsWindowFunctionCallExpression().partition_by;
    if (shared == nullptr) {
      shared = &part;
    } else if (!std::ranges::equal(part, *shared, {}, expr_text, expr_text)) {
      return false;
    }
  }
  return true;
}

bool WindowPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                             const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool WindowPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  // Spill-capable windows emit one spill partition at a time (unordered).
  if (SpillCapable()) {
    return expressions.empty() && ascending.empty() && nulls_first.empty();
  }
  return child_ == nullptr
             ? (expressions.empty() && ascending.empty())
             : child_->IsOrderedBy(expressions, ascending, nulls_first);
}

void WindowPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << ToString();
  if (SpillCapable()) {
    output << " (spill: partitions=" << memory_.spill_partition_count
           << ", budget=" << memory_.memory_budget_bytes << ")";
  }
  output << "\n" << Indent(static_cast<size_t>(indent) + 2);
  if (child_ != nullptr) {
    DumpChild(output, *child_, indent + 2);
  }
}

bool WindowPlan::ContainsParameterSlots() const {
  return (child_ != nullptr && child_->ContainsParameterSlots()) ||
         std::ranges::any_of(window_outputs_, [](const NamedExpression& out) {
           return ContainsParameterSlot(out.expression);
         });
}

bool WindowPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                       size_t* cursor,
                                       std::vector<Expression>* slots) {
  return std::ranges::all_of(window_outputs_,
                             [&](NamedExpression& out) {
                               return CollectParameterSlots(&out.expression,
                                                            slots);
                             }) &&
         (child_ == nullptr ||
          child_->InstallParameterSlots(parameters, cursor, slots));
}

std::string WindowPlan::ToString() const {
  std::ostringstream output;
  output << "Window: [";
  for (size_t i = 0; i < window_outputs_.size(); ++i) {
    if (i > 0) {
      output << ", ";
    }
    output << window_outputs_[i].name;
  }
  output << "]";
  return output.str();
}

}  // namespace tinylamb
