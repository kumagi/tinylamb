/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/projection_plan.hpp"

#include <algorithm>
#include <array>
#include <exception>
#include <ostream>
#include <unordered_map>

#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/unary_expression.hpp"
#include "plan/output_statistics.hpp"

namespace tinylamb {
namespace {

using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;

ValueType StaticResultValueType(const Expression& expr, const Schema& sc) {
  using TT = TypeTag;
  using VT = ValueType;
  static constexpr auto kMap =
      std::to_array<std::pair<TT, VT>>({{TT::kInteger, VT::kInt64},
                                        {TT::kBigInt, VT::kInt64},
                                        {TT::kDouble, VT::kDouble},
                                        {TT::kNumeric, VT::kNumeric},
                                        {TT::kVarChar, VT::kVarChar},
                                        {TT::kBytes, VT::kBytes},
                                        {TT::kDate, VT::kDate},
                                        {TT::kTimestamp, VT::kTimestamp},
                                        {TT::kDatetime, VT::kDatetime},
                                        {TT::kTime, VT::kTime},
                                        {TT::kInterval, VT::kInterval},
                                        {TT::kArray, VT::kArray}});
  try {
    if (expr && expr->Type() == TT::kFunctionCallExp) {
      const auto& fn = expr->AsFunctionCallExpression();
      if (fn.FuncName() == "collate" && !fn.Args().empty() && fn.Args()[0]) {
        return StaticResultValueType(fn.Args()[0], sc);
      }
    }
    const auto* const it = std::ranges::find(
        kMap, expr->ResultType(sc).GetType(), &std::pair<TT, VT>::first);
    return it != kMap.end() ? it->second : VT::kNull;
  } catch (const std::exception&) {
    return VT::kNull;
  }
}

int ColOffset(const Expression& e, const Schema& sc) {
  return (e && e->Type() == TypeTag::kColumnValue)
             ? sc.Offset(e->AsColumnValue().GetColumnName())
             : -1;
}

// True only for null-preserving, injective single-column transforms (so both
// null_count and distinct_count remain faithful priors). Rejects modulo,
// division, x * 0, COALESCE, NULLIF, CASE, floating-point rounding arithmetic,
// and parameter slots.
bool IsNullPreservingInjective(const Expression& e, const Schema& sc,
                               int target_off, ValueType col_type,
                               int depth = 0) {
  if (!e || depth > 16 || ContainsParameterSlot(e)) {
    return false;
  }
  switch (e->Type()) {
    case TypeTag::kColumnValue:
      return sc.Offset(e->AsColumnValue().GetColumnName()) == target_off;
    case TypeTag::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      const bool ok =
          (u.Op() == UnaryOperation::kMinus &&
           (col_type == ValueType::kInt64 || col_type == ValueType::kDouble ||
            col_type == ValueType::kNumeric)) ||
          (u.Op() == UnaryOperation::kBitwiseNot &&
           col_type == ValueType::kInt64);
      return ok && IsNullPreservingInjective(u.Child(), sc, target_off,
                                             col_type, depth + 1);
    }
    case TypeTag::kBinaryExp: {
      if (col_type != ValueType::kInt64 && col_type != ValueType::kNumeric) {
        return false;
      }
      const auto& b = e->AsBinaryExpression();
      const BinaryOperation op = b.Op();
      if (op != BinaryOperation::kAdd && op != BinaryOperation::kSubtract &&
          op != BinaryOperation::kMultiply) {
        return false;
      }
      const Expression& lhs = b.Left();
      const Expression& rhs = b.Right();
      const bool l_const = lhs && lhs->Type() == TypeTag::kConstantValue;
      const bool r_const = rhs && rhs->Type() == TypeTag::kConstantValue;
      if (l_const == r_const) {
        return false;
      }
      const Value& cv = (l_const ? lhs : rhs)->AsConstantValue().GetValue();
      const Expression& other = l_const ? rhs : lhs;
      if (cv.IsNull()) {
        return false;
      }
      if (op == BinaryOperation::kMultiply) {
        if (cv.type != ValueType::kInt64 || cv.value.int_value == 0) {
          return false;
        }
      } else if (col_type == ValueType::kInt64) {
        if (cv.type != ValueType::kInt64) {
          return false;
        }
      } else if (cv.type != ValueType::kNumeric &&
                 cv.type != ValueType::kInt64) {
        return false;
      }
      return IsNullPreservingInjective(other, sc, target_off, col_type,
                                       depth + 1);
    }
    default:
      return false;
  }
}
}  // namespace

std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>>
plan_detail::RemapFunctionalDeps(
    const std::vector<stats::FunctionalDependencyStat>* src,
    std::span<const int> out_to_src) {
  if (src == nullptr || src->empty() || out_to_src.size() < 2) {
    return nullptr;
  }
  std::unordered_map<size_t, size_t> src_to_out;
  src_to_out.reserve(out_to_src.size());
  for (size_t i = 0; i < out_to_src.size(); ++i) {
    if (out_to_src[i] >= 0) {
      src_to_out.try_emplace(static_cast<size_t>(out_to_src[i]), i);
    }
  }
  if (src_to_out.size() < 2) {
    return nullptr;
  }
  std::vector<stats::FunctionalDependencyStat> out;
  out.reserve(src->size());
  for (const auto& fd : *src) {
    if (fd.determinant_cols.empty()) {
      continue;
    }
    const auto dep_it = src_to_out.find(fd.dependent_col);
    if (dep_it == src_to_out.end()) {
      continue;
    }
    stats::FunctionalDependencyStat mapped;
    mapped.dependent_col = dep_it->second;
    mapped.degree = fd.degree;
    mapped.determinant_cols.reserve(fd.determinant_cols.size());
    bool ok = true;
    for (const size_t det : fd.determinant_cols) {
      const auto det_it = src_to_out.find(det);
      if (det_it == src_to_out.end()) {
        ok = false;
        break;
      }
      mapped.determinant_cols.push_back(det_it->second);
    }
    if (!ok) {
      continue;
    }
    std::ranges::sort(mapped.determinant_cols);
    const auto dup = std::ranges::unique(mapped.determinant_cols);
    mapped.determinant_cols.erase(dup.begin(), dup.end());
    if (std::ranges::binary_search(mapped.determinant_cols,
                                   mapped.dependent_col)) {
      continue;
    }
    out.push_back(std::move(mapped));
  }
  if (out.empty()) {
    return nullptr;
  }
  return std::make_shared<const std::vector<stats::FunctionalDependencyStat>>(
      std::move(out));
}

TableStatistics plan_detail::ProjectedStats(
    const TableStatistics& src, const Schema& src_sc,
    const std::vector<NamedExpression>& targets, const Schema& out_sc) {
  std::vector<ColumnStats> cols;
  cols.reserve(targets.size());
  std::vector<int> out_to_src(targets.size(), -1);
  for (size_t i = 0; i < targets.size(); ++i) {
    const Expression& e = targets[i].expression;
    if (const int off = ColOffset(e, src_sc);
        off >= 0 && static_cast<size_t>(off) < src.Columns()) {
      cols.push_back(src.Column(static_cast<size_t>(off)));
      out_to_src[i] = off;
      continue;
    }
    if (e) {
      const auto touched = e->TouchedColumns();
      const int toff =
          touched.size() == 1 ? src_sc.Offset(*touched.begin()) : -1;
      if (toff >= 0 && static_cast<size_t>(toff) < src.Columns()) {
        const ValueType ctype =
            src_sc.GetColumn(static_cast<size_t>(toff)).Type();
        if (StaticResultValueType(e, src_sc) == ctype &&
            IsNullPreservingInjective(e, src_sc, toff, ctype)) {
          cols.push_back(
              src.Column(static_cast<size_t>(toff)).UntransformedPrior());
          continue;
        }
      }
    }
    cols.push_back(i < out_sc.ColumnCount()
                       ? ColumnStats(out_sc.GetColumn(i).Type())
                       : ColumnStats());
  }
  TableStatistics res(out_sc);
  res.Assign(src.Rows(), std::move(cols), /*layout_generation=*/0,
             src.IsMeasured() ? std::optional<bool>(true) : std::nullopt,
             /*row_sample=*/nullptr,
             RemapFunctionalDeps(src.FunctionalDeps(), out_to_src));
  return res;
}

ProjectionPlan::ProjectionPlan(Plan src,
                               std::vector<NamedExpression> project_columns)
    : src_(std::move(src)),
      columns_(std::move(project_columns)),
      output_schema_(CalcSchema()),
      stats_(plan_detail::ProjectedStats(src_->GetStats(), src_->GetSchema(),
                                         columns_, output_schema_)) {}
ProjectionPlan::ProjectionPlan(Plan src,
                               const std::vector<ColumnName>& project_columns)
    : ProjectionPlan(std::move(src),
                     std::vector<NamedExpression>(project_columns.begin(),
                                                  project_columns.end())) {}

Schema ProjectionPlan::CalcSchema() const {
  const Schema& orig = src_->GetSchema();
  std::vector<Column> cols;
  cols.reserve(columns_.size());
  for (size_t i = 0; i < columns_.size(); ++i) {
    const auto& item = columns_[i];
    const auto& e = item.expression;
    const int off = ColOffset(e, orig);
    if (item.name.empty() && e && e->Type() == TypeTag::kColumnValue) {
      cols.push_back(off >= 0 ? orig.GetColumn(static_cast<size_t>(off))
                              : Column(e->AsColumnValue().GetColumnName()));
      continue;
    }
    Column out(item.name.empty() ? "$col" + std::to_string(i) : item.name);
    if (off >= 0) {
      out = orig.GetColumn(static_cast<size_t>(off)).Projected(out.Name());
    } else if (e) {
      out.SetType(StaticResultValueType(e, orig));
      if (out.Type() == ValueType::kVarChar) {
        if (e->Type() == TypeTag::kConstantValue) {
          out.SetTextDomain(e->AsConstantValue().GetTextDomain());
          out.SetCivilKind(e->AsConstantValue().GetCivilKind());
        } else if (e->Type() == TypeTag::kCastExp) {
          std::string target = e->AsCastExpression().TargetTypeName();
          for (char& ch : target) {
            ch =
                static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
          }
          if (target == "STRING" || target == "VARCHAR" || target == "TEXT") {
            out.SetTextDomain(TextDomain::kString);
          } else if (target == "TIMESTAMP") {
            out.SetTextDomain(TextDomain::kTimestamp);
          } else {
            out.SetCivilKind(CivilKindForSqlType(target));
          }
        }
      }
    }
    cols.emplace_back(std::move(out));
  }
  return {"", cols};
}

const Schema& ProjectionPlan::GetSchema() const { return output_schema_; }
size_t ProjectionPlan::AccessRowCount() const { return src_->AccessRowCount(); }
size_t ProjectionPlan::EmitRowCount() const { return src_->EmitRowCount(); }

bool ProjectionPlan::IsOrderedBy(const Exprs& expressions,
                                 const Bools& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}
bool ProjectionPlan::IsOrderedBy(const Exprs& expressions,
                                 const Bools& ascending,
                                 const OptBools& nulls_first) const {
  if (expressions.size() != ascending.size() ||
      (!nulls_first.empty() && nulls_first.size() != expressions.size())) {
    return false;
  }
  const std::string_view src_rel = src_->GetSchema().Name();
  const auto eq = [&](const ColumnName& req, const ColumnName& cand, bool fb) {
    return cand.name == req.name &&
           (req.schema.empty() ||
            (!cand.schema.empty()
                 ? cand.schema == req.schema
                 : (fb && !src_rel.empty() && src_rel == req.schema)));
  };
  Exprs child_exprs;
  child_exprs.reserve(expressions.size());
  for (const Expression& expr : expressions) {
    if (!expr) {
      return false;
    }
    if (expr->Type() != TypeTag::kColumnValue) {
      // A non-column expression (e.g. a field path or arithmetic expression)
      // remains ordered by the same key through this projection as long as
      // none of its touched columns are redefined by a non-identity alias.
      const auto touched = expr->TouchedColumns();
      const bool shadowed_expr =
          std::ranges::any_of(touched, [&](const ColumnName& tc) {
            for (size_t i = 0; i < columns_.size(); ++i) {
              const ColumnName& out_n = output_schema_.GetColumn(i).Name();
              if (!eq(tc, out_n, columns_[i].name.empty())) {
                continue;
              }
              const Expression& ce = columns_[i].expression;
              if (!ce || ce->Type() != TypeTag::kColumnValue ||
                  !eq(tc, ce->AsColumnValue().GetColumnName(), true)) {
                return true;
              }
            }
            return false;
          });
      if (shadowed_expr) {
        return false;
      }
      child_exprs.push_back(expr);
      continue;
    }
    const ColumnName& req = expr->AsColumnValue().GetColumnName();
    Expression translated = expr;
    bool matched = false, shadowed = false;
    const auto rec = [&](const ColumnName& c, bool fb, const Expression& t) {
      if (eq(req, c, fb)) {
        if (matched) {
          return false;
        }
        matched = true;
        translated = t;
      }
      return true;
    };
    for (size_t i = 0; i < columns_.size(); ++i) {
      const ColumnName& out_n = output_schema_.GetColumn(i).Name();
      shadowed = shadowed || out_n.name == req.name;
      if (!rec(out_n, columns_[i].name.empty(), columns_[i].expression)) {
        return false;
      }
    }
    if (!matched && !std::ranges::all_of(columns_, [&](const auto& c) {
          const auto& e = c.expression;
          return !e || e->Type() != TypeTag::kColumnValue ||
                 rec(e->AsColumnValue().GetColumnName(), true, e);
        })) {
      return false;
    }
    if (!matched && (shadowed || src_->GetSchema().Offset(req) < 0)) {
      return false;
    }
    child_exprs.push_back(std::move(translated));
  }
  return nulls_first.empty()
             ? src_->IsOrderedBy(child_exprs, ascending)
             : src_->IsOrderedBy(child_exprs, ascending, nulls_first);
}

void ProjectionPlan::Dump(std::ostream& o, int indent) const {
  o << Indent(static_cast<size_t>(std::max(indent, 0))) << "Project: {";
  for (size_t i = 0; i < columns_.size(); ++i) {
    o << (i > 0 ? ", " : "") << columns_[i];
  }
  o << "} (estimated rows: " << EmitRowCount() << ")\n";
  DumpChild(o, *src_, indent + 2);
}
std::string ProjectionPlan::ToString() const {
  std::string s = "Project: {";
  for (size_t i = 0; i < columns_.size(); ++i) {
    s += (i > 0 ? ", " : "") + columns_[i].name;
  }
  return s + "} (estimated rows: " + std::to_string(EmitRowCount()) + ")";
}

bool ProjectionPlan::ContainsParameterSlots() const {
  return src_->ContainsParameterSlots() ||
         std::ranges::any_of(columns_, [](const auto& c) {
           return ContainsParameterSlot(c.expression);
         });
}
bool ProjectionPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                           size_t* cursor, Exprs* slots) {
  const auto collect = [&](auto& c) {
    return CollectParameterSlots(&c.expression, slots);
  };
  return std::ranges::all_of(columns_, collect) &&
         src_->InstallParameterSlots(parameters, cursor, slots);
}

}  // namespace tinylamb
