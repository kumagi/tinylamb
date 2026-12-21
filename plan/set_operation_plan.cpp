/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "set_operation_plan.hpp"

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/set_operation.hpp"
#include "common/value_type.hpp"
#include "expression/collation.hpp"
#include "expression/expression.hpp"
#include "expression/parameter_slot.hpp"
#include "plan/plan.hpp"
#include "table/stats/hll_sketch.hpp"
#include "table/table_statistics.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/schema.hpp"

namespace tinylamb {

const TableStatistics& SetOperationPlan::GetStats() const { return stats_; }

bool SetOperationPlan::ContainsParameterSlots() const {
  return std::ranges::any_of(
             children_,
             [](const Plan& c) { return c->ContainsParameterSlots(); }) ||
         std::ranges::any_of(order_keys_, [](const SortKey& k) {
           return ContainsParameterSlot(k.expression);
         });
}

bool SetOperationPlan::InstallParameterSlots(
    const std::vector<Value>& parameters, size_t* cursor,
    std::vector<Expression>* slots) {
  return std::ranges::all_of(children_,
                             [&](const Plan& c) {
                               return c->InstallParameterSlots(parameters,
                                                               cursor, slots);
                             }) &&
         std::ranges::all_of(order_keys_, [&](SortKey& k) {
           return CollectParameterSlots(&k.expression, slots);
         });
}

namespace {

ValueType CommonSetValueType(ValueType left, ValueType right) {
  if (left == ValueType::kNull || right == ValueType::kNull || left == right) {
    return left == ValueType::kNull ? right : left;
  }
  const auto is_pair = [&](ValueType a, ValueType b) {
    return (left == a && right == b) || (left == b && right == a);
  };
  if (is_pair(ValueType::kInt64, ValueType::kDouble)) {
    return ValueType::kDouble;
  }
  // Incompatible domains are rejected by SetOperationExecutor at runtime.
  for (const ValueType tv :
       {ValueType::kDate, ValueType::kTimestamp, ValueType::kDatetime,
        ValueType::kTime, ValueType::kInterval}) {
    if (is_pair(tv, ValueType::kVarChar)) {
      return tv;
    }
  }
  return left;
}

template <typename Fn>
size_t SaturatingSum(const std::vector<Plan>& children, Fn&& fn) {
  size_t rows = 0;
  for (const Plan& child : children) {
    rows = plan_detail::SatAdd(rows, fn(*child));
  }
  return rows;
}

}  // namespace

Schema SetOperationPlan::GenerateSchema() const {
  if (children_.empty()) {
    return {};
  }
  const Schema& first = children_.front()->GetSchema();
  std::vector<Column> columns;
  columns.reserve(first.ColumnCount());
  for (size_t column = 0; column < first.ColumnCount(); ++column) {
    const Column& first_col = first.GetColumn(column);
    ValueType type = first_col.Type();
    uint8_t collation = first_col.GetCollation();
    bool any_unsigned = first_col.IsUnsigned();
    bool any_signed_int =
        first_col.Type() == ValueType::kInt64 && !first_col.IsUnsigned();
    bool any_interval = first_col.IsInterval();
    TextDomain text_domain = first_col.GetTextDomain();
    CivilKind civil = first_col.GetCivilKind();
    for (size_t child = 1; child < children_.size(); ++child) {
      const Schema& schema = children_[child]->GetSchema();
      // Width mismatch is validated at execution time; keep first child's
      // width.
      if (schema.ColumnCount() == first.ColumnCount()) {
        const Column& cc = schema.GetColumn(column);
        // Untyped NULL contributes no domain. Once two typed arms
        // disagree, a later arm cannot restore a civil declaration.
        if (type == ValueType::kNull) {
          civil = cc.GetCivilKind();
        } else if (cc.Type() != ValueType::kNull &&
                   civil != cc.GetCivilKind()) {
          civil = CivilKind::kNone;
        }
        type = CommonSetValueType(type, cc.Type());
        if (collation == 0) {
          collation = cc.GetCollation();
        }
        if (cc.Type() == ValueType::kInt64) {
          any_unsigned = any_unsigned || cc.IsUnsigned();
          any_signed_int = any_signed_int || !cc.IsUnsigned();
        }
        any_interval = any_interval || cc.IsInterval();
        if (text_domain == TextDomain::kUnspecified) {
          text_domain = cc.GetTextDomain();
        }
      }
    }
    Column out_col(first_col.Name(), type);
    if (type == ValueType::kInt64 && any_unsigned && !any_signed_int) {
      out_col.SetUnsigned(true);
    }
    if (type == ValueType::kVarChar) {
      if (any_interval) {
        out_col.SetInterval(true);
      } else {
        if (collation != 0) {
          out_col.SetCollation(collation);
        }
        if (text_domain != TextDomain::kUnspecified) {
          out_col.SetTextDomain(text_domain);
        }
        out_col.SetCivilKind(civil);
      }
    }
    columns.push_back(std::move(out_col));
  }
  return {first.Name(), std::move(columns)};
}

TableStatistics SetOperationPlan::GenerateStats() const {
  const size_t out_rows = EmitRowCount();
  const size_t ncols = schema_.ColumnCount();
  if (children_.empty() || ncols == 0) {
    return TableStatistics(schema_).ScaleCardinality(out_rows);
  }
  const bool is_union = operation_ == SetOperationKind::kUnion ||
                        operation_ == SetOperationKind::kUnionAll;
  const bool is_intersect = operation_ == SetOperationKind::kIntersect ||
                            operation_ == SetOperationKind::kIntersectAll;
  const bool is_distinct = EnforcesDistinct();
  const bool single_col = ncols == 1;
  const bool all_branches_measured = std::ranges::all_of(
      children_,
      [](const Plan& c) { return c != nullptr && c->GetStats().IsMeasured(); });

  const auto is_nan = [](const Value& v) {
    return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
  };
  const auto pick_bound = [&](const std::vector<ValueFrequency>& vals,
                              Collation coll,
                              bool want_max) -> std::optional<Value> {
    std::optional<Value> best;
    for (const ValueFrequency& vf : vals) {
      if (vf.truncated || vf.value.IsNull() || is_nan(vf.value)) {
        return std::nullopt;
      }
      if (!best.has_value()) {
        best = vf.value;
      } else {
        const int cmp = CompareUnderCollation(vf.value, *best, coll);
        if (want_max ? (cmp > 0) : (cmp < 0)) {
          best = vf.value;
        }
      }
    }
    return best;
  };

  std::vector<ColumnStats> cols;
  cols.reserve(ncols);
  for (size_t i = 0; i < ncols; ++i) {
    const Column& out_col = schema_.GetColumn(i);
    const ValueType vt = out_col.Type();
    bool all_col_measured = true;
    for (const Plan& ch : children_) {
      if (ch == nullptr || ch->GetSchema().ColumnCount() != ncols ||
          i >= ch->GetStats().Columns() ||
          !ch->GetStats().Column(i).IsMeasured()) {
        all_col_measured = false;
        break;
      }
    }
    if (!all_col_measured) {
      cols.emplace_back(vt);
      continue;
    }

    const ColumnStats& first_cs = children_.front()->GetStats().Column(i);
    const uint8_t ref_coll = out_col.GetCollation() != 0
                                 ? out_col.GetCollation()
                                 : first_cs.CollationId();
    const bool ref_unsigned = out_col.IsUnsigned();
    bool domain_compat = vt != ValueType::kNull && vt != ValueType::kArray &&
                         vt != ValueType::kStruct;
    bool hll_compat = domain_compat;
    bool has_non_empty_hll = false;
    bool any_trunc = false;
    size_t sum_null = 0;
    size_t min_null = std::numeric_limits<size_t>::max();
    bool any_null = false;
    bool any_rhs_null = false;
    size_t sum_ndv = 0;
    size_t max_ndv = 0;
    size_t min_ndv = std::numeric_limits<size_t>::max();
    double width_num = 0.0;
    double width_den = 0.0;
    std::optional<Value> union_lo, union_hi;
    bool union_bounds_ok = is_union && domain_compat;
    const Collation coll = CollationOf(ref_coll);

    for (size_t bi = 0; bi < children_.size(); ++bi) {
      const Column& bc = children_[bi]->GetSchema().GetColumn(i);
      const ColumnStats& cs = children_[bi]->GetStats().Column(i);
      sum_null = plan_detail::SatAdd(sum_null, cs.NullCount());
      min_null = std::min(min_null, cs.NullCount());
      any_null = any_null || cs.NullCount() > 0;
      if (bi > 0) {
        any_rhs_null = any_rhs_null || cs.NullCount() > 0;
      }
      sum_ndv = plan_detail::SatAdd(sum_ndv, cs.Distinct());
      max_ndv = std::max(max_ndv, cs.Distinct());
      min_ndv = std::min(min_ndv, cs.Distinct());
      any_trunc = any_trunc || cs.HasTruncatedValues();
      if (cs.NonNullCount() > 0) {
        const auto w = static_cast<double>(cs.NonNullCount());
        width_num += cs.AvgWidthBytes() * w;
        width_den += w;
        const bool same_dom =
            cs.Type() == vt && cs.CollationId() == ref_coll &&
            (vt != ValueType::kInt64 || bc.IsUnsigned() == ref_unsigned);
        domain_compat = domain_compat && same_dom;
        if (!same_dom || cs.Hll() == nullptr) {
          hll_compat = false;
        } else {
          has_non_empty_hll = true;
        }
        if (union_bounds_ok && same_dom) {
          const auto blo = pick_bound(cs.LowestValues(), coll, false);
          const auto bhi = pick_bound(cs.HighestValues(), coll, true);
          if (!blo || !bhi) {
            union_bounds_ok = false;
          } else {
            if (!union_lo || CompareUnderCollation(*blo, *union_lo, coll) < 0) {
              union_lo = *blo;
            }
            if (!union_hi || CompareUnderCollation(*bhi, *union_hi, coll) > 0) {
              union_hi = *bhi;
            }
          }
        } else {
          union_bounds_ok = false;
        }
      }
    }

    size_t null_cnt = 0;
    size_t ndv = 0;
    std::shared_ptr<const stats::HllSketch> out_hll;
    if (is_union) {
      null_cnt = (is_distinct && single_col)
                     ? ((any_null && out_rows > 0) ? 1 : 0)
                     : std::min(out_rows, sum_null);
      const size_t nn_cnt = out_rows - null_cnt;
      if (hll_compat && has_non_empty_hll) {
        auto merged = std::make_shared<stats::HllSketch>();
        for (const Plan& ch : children_) {
          const ColumnStats& cs = ch->GetStats().Column(i);
          if (cs.NonNullCount() > 0 && cs.Hll() != nullptr) {
            merged->Merge(*cs.Hll());
          }
        }
        ndv =
            std::min({nn_cnt, sum_ndv, std::max(max_ndv, merged->Estimate())});
        out_hll = std::move(merged);
      } else {
        ndv = std::min(nn_cnt, sum_ndv);
      }
    } else if (is_intersect) {
      null_cnt = (is_distinct && single_col)
                     ? ((min_null > 0 && out_rows > 0) ? 1 : 0)
                     : std::min(out_rows, min_null);
      const size_t nn_cnt = out_rows - null_cnt;
      if (hll_compat && children_.size() == 2) {
        const stats::HllSketch* h0 = children_[0]->GetStats().Column(i).Hll();
        const stats::HllSketch* h1 = children_[1]->GetStats().Column(i).Hll();
        if (h0 != nullptr && h1 != nullptr) {
          const size_t u = stats::HllSketch::EstimateUnion(*h0, *h1);
          const size_t sum_ab =
              plan_detail::SatAdd(h0->Estimate(), h1->Estimate());
          const size_t inter = sum_ab > u ? sum_ab - u : 0;
          ndv = std::min({nn_cnt, min_ndv, inter});
        } else {
          ndv = std::min(nn_cnt, min_ndv);
        }
      } else {
        ndv = std::min(nn_cnt, min_ndv);
      }
    } else {
      // EXCEPT / EXCEPT ALL
      const size_t first_null = first_cs.NullCount();
      if (is_distinct && single_col) {
        null_cnt = (first_null > 0 && !any_rhs_null && out_rows > 0) ? 1 : 0;
      } else {
        null_cnt = std::min(out_rows, first_null);
      }
      const size_t nn_cnt = out_rows - null_cnt;
      const stats::HllSketch* h0 = first_cs.Hll();
      // HLL `|A u B| - |B|` is only sound for single-column EXCEPT DISTINCT:
      // multi-column EXCEPT and EXCEPT ALL can retain column values present in
      // RHS when another column differs or LHS multiplicity exceeds RHS.
      if (is_distinct && single_col && hll_compat && h0 != nullptr &&
          first_cs.NonNullCount() > 0 && children_.size() >= 2) {
        stats::HllSketch rhs_hll;
        bool has_rhs = false;
        for (size_t bi = 1; bi < children_.size(); ++bi) {
          const ColumnStats& cs = children_[bi]->GetStats().Column(i);
          if (cs.NonNullCount() > 0 && cs.Hll() != nullptr) {
            rhs_hll.Merge(*cs.Hll());
            has_rhs = true;
          }
        }
        if (has_rhs) {
          const size_t u = stats::HllSketch::EstimateUnion(*h0, rhs_hll);
          const size_t b = rhs_hll.Estimate();
          const size_t diff = u > b ? u - b : 0;
          ndv = std::min({nn_cnt, first_cs.Distinct(), diff});
        } else {
          ndv = std::min(nn_cnt, first_cs.Distinct());
        }
      } else {
        ndv = std::min(nn_cnt, first_cs.Distinct());
      }
    }

    const size_t nn_cnt = out_rows - null_cnt;
    if (nn_cnt == 0) {
      ndv = 0;
    }
    const double avg_width =
        is_union ? (width_den > 0.0 ? width_num / width_den : 0.0)
                 : first_cs.AvgWidthBytes();
    std::vector<ValueFrequency> lo_vec, hi_vec;
    if (union_bounds_ok && nn_cnt > 0 && union_lo && union_hi) {
      lo_vec.push_back(ValueFrequency{.value = *union_lo, .count = 1});
      hi_vec.push_back(ValueFrequency{.value = *union_hi, .count = 1});
    }
    const bool exact_unit = is_distinct && single_col && nn_cnt == ndv;
    const double linf = exact_unit ? (nn_cnt > 0 ? 1.0 : 0.0) : 0.0;
    const double l2 = exact_unit ? std::sqrt(static_cast<double>(nn_cnt)) : 0.0;
    cols.push_back(ColumnStats::FromRawParts(
        vt, nn_cnt, null_cnt, ndv, {}, std::move(lo_vec), std::move(hi_vec), {},
        0.0, l2, linf, avg_width, ref_coll, /*norms_exact_upper=*/exact_unit,
        /*is_measured=*/true, /*is_non_decreasing=*/false,
        /*base_domain_ndv=*/0, std::move(out_hll), any_trunc));
  }

  TableStatistics stats(schema_);
  stats.Assign(
      out_rows, std::move(cols), /*layout_generation=*/0,
      all_branches_measured ? std::optional<bool>(true) : std::nullopt);
  return stats;
}

size_t SetOperationPlan::AccessRowCount() const {
  return SaturatingSum(children_,
                       [](const PlanBase& c) { return c.AccessRowCount(); });
}

size_t SetOperationPlan::EmitRowCount() const {
  if (children_.empty()) {
    return 0;
  }
  if (operation_ == SetOperationKind::kUnionAll ||
      operation_ == SetOperationKind::kUnion) {
    return SaturatingSum(children_,
                         [](const PlanBase& c) { return c.EmitRowCount(); });
  }
  size_t rows = children_.front()->EmitRowCount();
  if (operation_ == SetOperationKind::kIntersect ||
      operation_ == SetOperationKind::kIntersectAll) {
    for (const Plan& child : children_) {
      rows = std::min(rows, child->EmitRowCount());
    }
  }
  return rows;
}

bool SetOperationPlan::IsOrderedBy(const std::vector<Expression>& expressions,
                                   const std::vector<bool>& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

Collation SetOperationPlan::OrderCollation() const {
  return plan_detail::OrderedKeysCollation(order_keys_);
}

bool SetOperationPlan::IsOrderedBy(
    const std::vector<Expression>& expressions,
    const std::vector<bool>& ascending,
    const std::vector<std::optional<bool>>& nulls_first) const {
  return plan_detail::OrderedKeysMatch(order_keys_, expressions, ascending,
                                       nulls_first);
}

void SetOperationPlan::Dump(std::ostream& output, int indent) const {
  output << Indent(static_cast<size_t>(indent)) << ToString() << '\n';
  for (const Plan& child : children_) {
    DumpChild(output, *child, indent + 2);
  }
}

std::string SetOperationPlan::ToString() const {
  if (operation_ == SetOperationKind::kUnionAll && !order_keys_.empty()) {
    return "MergeAppend";
  }
  switch (operation_) {
    case SetOperationKind::kUnion:
      return "Union";
    case SetOperationKind::kUnionAll:
      return "UnionAll";
    case SetOperationKind::kIntersect:
      return "Intersect";
    case SetOperationKind::kIntersectAll:
      return "IntersectAll";
    case SetOperationKind::kExcept:
      return "Except";
    case SetOperationKind::kExceptAll:
      return "ExceptAll";
  }
  return "SetOperation";
}

}  // namespace tinylamb
