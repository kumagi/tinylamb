/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/projection_plan.hpp"

#include <algorithm>
#include <array>
#include <exception>
#include <ostream>

#include "expression/column_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/parameter_slot.hpp"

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
TableStatistics ProjectedStats(const TableStatistics& src, const Schema& src_sc,
                               const std::vector<NamedExpression>& targets,
                               const Schema& out_sc) {
  std::vector<ColumnStats> cols;
  cols.reserve(targets.size());
  for (size_t i = 0; i < targets.size(); ++i) {
    const Expression& e = targets[i].expression;
    if (const int off = ColOffset(e, src_sc);
        off >= 0 && static_cast<size_t>(off) < src.Columns()) {
      cols.push_back(src.Column(static_cast<size_t>(off)));
      continue;
    }
    if (e) {
      const auto touched = e->TouchedColumns();
      const int toff =
          touched.size() == 1 ? src_sc.Offset(*touched.begin()) : -1;
      if (toff >= 0 && static_cast<size_t>(toff) < src.Columns() &&
          StaticResultValueType(e, src_sc) ==
              src_sc.GetColumn(static_cast<size_t>(toff)).Type()) {
        cols.push_back(
            src.Column(static_cast<size_t>(toff)).UntransformedPrior());
        continue;
      }
    }
    cols.push_back(i < out_sc.ColumnCount()
                       ? ColumnStats(out_sc.GetColumn(i).Type())
                       : ColumnStats());
  }
  TableStatistics res(out_sc);
  res.Assign(src.Rows(), std::move(cols));
  return res;
}

}  // namespace

ProjectionPlan::ProjectionPlan(Plan src,
                               std::vector<NamedExpression> project_columns)
    : src_(std::move(src)),
      columns_(std::move(project_columns)),
      output_schema_(CalcSchema()),
      stats_(ProjectedStats(src_->GetStats(), src_->GetSchema(), columns_,
                            output_schema_)) {}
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
      const Column& s = orig.GetColumn(static_cast<size_t>(off));
      out.SetType(s.Type());
      out.SetUnsigned(s.IsUnsigned());
      out.SetIntegerBits(s.IntegerBits());
      out.SetBool(s.IsBool());
      out.SetInterval(s.IsInterval());
      out.SetTextDomain(s.GetTextDomain());
      out.SetCollation(s.GetCollation());
      out.SetDeclaredNumericKind(s.GetDeclaredNumericKind());
    } else if (e) {
      out.SetType(StaticResultValueType(e, orig));
      if (e->Type() == TypeTag::kConstantValue) {
        out.SetTextDomain(e->AsConstantValue().GetTextDomain());
      } else if (e->Type() == TypeTag::kCastExp) {
        std::string target = e->AsCastExpression().TargetTypeName();
        for (char& ch : target) {
          ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
        }
        if (target == "STRING" || target == "VARCHAR" || target == "TEXT") {
          out.SetTextDomain(TextDomain::kString);
        } else if (target == "TIMESTAMP") {
          out.SetTextDomain(TextDomain::kTimestamp);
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
