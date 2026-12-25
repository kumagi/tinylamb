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
  if (is_pair(ValueType::kInt64, ValueType::kDouble) ||
      is_pair(ValueType::kNumeric, ValueType::kDouble)) {
    return ValueType::kDouble;
  }
  if (is_pair(ValueType::kInt64, ValueType::kNumeric)) {
    return ValueType::kNumeric;
  }
  // Incompatible domains are rejected by SetOperationExecutor at runtime.
  for (const ValueType tv :
       {ValueType::kDate, ValueType::kTimestamp, ValueType::kDatetime,
        ValueType::kTime, ValueType::kInterval}) {
    if (is_pair(tv, ValueType::kVarChar)) {
      return tv;
    }
  }
  if (is_pair(ValueType::kStruct, ValueType::kVarChar)) {
    return ValueType::kStruct;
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

size_t ClampToSize(double v) noexcept {
  if (!(v > 0.0)) {
    return 0;
  }
  if (!std::isfinite(v) || v >= 1e18) {
    return std::numeric_limits<size_t>::max();
  }
  return static_cast<size_t>(std::llround(v));
}

// Mirrors table_statistics.cpp's 3*SE HLL overlap guard: exact when both
// sketches remain sparse after union; for dense sketches, returns nullopt when
// non-containment is within 3*SE noise and floors near-zero intersections at
// 0.5*SE so sampling noise cannot collapse an estimate to 0.
std::optional<double> EstimateHllIntersection(const stats::HllSketch& a,
                                              const stats::HllSketch& b) {
  if (a.Empty() || b.Empty()) {
    return 0.0;
  }
  const size_t a_sz = a.Estimate();
  const size_t b_sz = b.Estimate();
  const size_t u_sz = stats::HllSketch::EstimateUnion(a, b);
  const bool sparse_exact = !a.IsDense() && !b.IsDense() &&
                            (a_sz + b_sz <= stats::HllSketch::kSparseLimit);
  const auto da = static_cast<double>(a_sz);
  const auto db = static_cast<double>(b_sz);
  const auto du = static_cast<double>(u_sz);
  const double min_ab = std::min(da, db);
  const double raw_inter = da + db - du;
  if (sparse_exact) {
    return std::clamp(raw_inter, 0.0, min_ab);
  }
  const double se = stats::HllSketch::kRelativeStandardError * du;
  if (min_ab > 3.0 * se && (min_ab - raw_inter) > 3.0 * se) {
    return raw_inter > 3.0 * se
               ? std::clamp(raw_inter, 0.0, min_ab)
               : std::clamp(std::max(raw_inter, 0.5 * se), 0.0, min_ab);
  }
  return std::nullopt;
}

// Estimates |A \ B| = |A u B| - |B| with the symmetric 3*SE guard: exact when
// sparse, returns nullopt when overlap is within 3*SE noise (keeping |A|), and
// floors near-zero dense differences at 0.5*SE.
std::optional<double> EstimateHllDifference(const stats::HllSketch& a,
                                            const stats::HllSketch& b) {
  if (a.Empty()) {
    return 0.0;
  }
  if (b.Empty()) {
    return static_cast<double>(a.Estimate());
  }
  const size_t a_sz = a.Estimate();
  const size_t b_sz = b.Estimate();
  const size_t u_sz = stats::HllSketch::EstimateUnion(a, b);
  const bool sparse_exact = !a.IsDense() && !b.IsDense() &&
                            (a_sz + b_sz <= stats::HllSketch::kSparseLimit);
  const auto da = static_cast<double>(a_sz);
  const auto db = static_cast<double>(b_sz);
  const auto du = static_cast<double>(u_sz);
  const double raw_diff = du - db;
  if (sparse_exact) {
    return std::clamp(raw_diff, 0.0, da);
  }
  const double se = stats::HllSketch::kRelativeStandardError * du;
  if (da > 3.0 * se && (da - raw_diff) > 3.0 * se) {
    return raw_diff > 3.0 * se
               ? std::clamp(raw_diff, 0.0, da)
               : std::clamp(std::max(raw_diff, 0.5 * se), 0.0, da);
  }
  return std::nullopt;
}

bool ColumnHllCompatible(
    std::span<const SetOperationPlan::BranchCardInput> branches, size_t col) {
  bool have_ref = false;
  ValueType ref_vt = ValueType::kNull;
  uint8_t ref_coll = 0;
  bool ref_unsigned = false;
  for (const auto& b : branches) {
    const Column& bc = b.schema->GetColumn(col);
    const ColumnStats& cs = b.stats->Column(col);
    if (!cs.IsMeasured()) {
      return false;
    }
    if (cs.NonNullCount() == 0) {
      continue;
    }
    if (cs.Type() == ValueType::kNull || cs.Type() == ValueType::kArray ||
        cs.Type() == ValueType::kStruct || cs.Hll() == nullptr) {
      return false;
    }
    const bool is_u = cs.Type() == ValueType::kInt64 && bc.IsUnsigned();
    if (!have_ref) {
      ref_vt = cs.Type();
      ref_coll = cs.CollationId();
      ref_unsigned = is_u;
      have_ref = true;
    } else if (cs.Type() != ref_vt || cs.CollationId() != ref_coll ||
               is_u != ref_unsigned) {
      return false;
    }
  }
  return true;
}

size_t BranchDistinctRows(const SetOperationPlan::BranchCardInput& b) {
  if (b.rows == 0) {
    return 0;
  }
  if (b.stats == nullptr || b.schema == nullptr || !b.stats->IsMeasured() ||
      b.stats->Rows() == 0 || b.schema->ColumnCount() == 0) {
    return b.rows;
  }
  std::vector<size_t> offs(b.schema->ColumnCount());
  for (size_t i = 0; i < offs.size(); ++i) {
    offs[i] = i;
  }
  return std::clamp<size_t>(ClampToSize(b.stats->EstimateDistinctRows(offs)), 1,
                            b.rows);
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
    for (size_t child = 1; child < children_.size(); ++child) {
      const Schema& schema = children_[child]->GetSchema();
      // Width mismatch is validated at execution time; keep first child's
      // width.
      if (schema.ColumnCount() == first.ColumnCount()) {
        const Column& cc = schema.GetColumn(column);
        type = CommonSetValueType(type, cc.Type());
        if (collation == 0) {
          collation = cc.GetCollation();
        }
        if (cc.Type() == ValueType::kInt64) {
          any_unsigned = any_unsigned || cc.IsUnsigned();
          any_signed_int = any_signed_int || !cc.IsUnsigned();
        }
      }
    }
    Column out_col(first_col.Name(), type);
    // Preserve declared type metadata when every non-NULL arm carries the
    // resolved physical type (untyped NULL arms adopt the non-NULL domain).
    bool all_same_type = true;
    size_t typed_count = 0;
    bool all_bool = true;
    bool any_bool = false;
    uint8_t max_int_bits = 8;
    bool all_has_max_len = true;
    uint64_t max_len = 0;
    bool all_vector = true;
    bool any_vector = false;
    uint16_t vec_dim = 0;
    bool same_vec_dim = true;
    DeclaredNumericKind ref_num_kind = DeclaredNumericKind::kNone;
    bool same_num_kind = true;
    bool any_big_numeric = false;
    uint8_t ref_num_prec = 0;
    uint8_t ref_num_scale = Column::kUnspecifiedNumericScale;
    bool same_num_params = true;
    const Column* ref_nested = nullptr;
    bool same_nested = true;
    for (const Plan& ch : children_) {
      const Schema& schema = ch->GetSchema();
      if (schema.ColumnCount() != first.ColumnCount()) {
        continue;
      }
      const Column& cc = schema.GetColumn(column);
      if (cc.Type() == ValueType::kNull) {
        continue;
      }
      if (cc.Type() != type) {
        all_same_type = false;
        break;
      }
      all_bool = all_bool && cc.IsBool();
      any_bool = any_bool || cc.IsBool();
      max_int_bits = std::max(max_int_bits, cc.IntegerBits());
      if (cc.MaxLength() == 0) {
        all_has_max_len = false;
      } else {
        max_len = std::max(max_len, cc.MaxLength());
      }
      all_vector = all_vector && cc.IsVector();
      any_vector = any_vector || cc.IsVector();
      if (typed_count == 0) {
        vec_dim = cc.VectorDimension();
        ref_num_kind = cc.GetDeclaredNumericKind();
        ref_num_prec = cc.NumericPrecision();
        ref_num_scale = cc.NumericScale();
        ref_nested = &cc;
        same_nested = cc.HasNestedType();
      } else {
        if (cc.VectorDimension() != vec_dim) {
          same_vec_dim = false;
        }
        if (cc.GetDeclaredNumericKind() != ref_num_kind) {
          same_num_kind = false;
        }
        if (cc.NumericPrecision() != ref_num_prec ||
            cc.NumericScale() != ref_num_scale) {
          same_num_params = false;
        }
        if (same_nested &&
            (!cc.HasNestedType() || cc.Projected(ColumnName()) !=
                                        ref_nested->Projected(ColumnName()))) {
          same_nested = false;
        }
      }
      if (cc.GetDeclaredNumericKind() == DeclaredNumericKind::kBigNumeric) {
        any_big_numeric = true;
      }
      ++typed_count;
    }
    if (type == ValueType::kInt64) {
      if (all_same_type && typed_count > 0 && all_bool) {
        out_col.SetBool(true);
      } else {
        const bool is_u = any_unsigned && !any_signed_int;
        if (is_u) {
          out_col.SetUnsigned(true);
        }
        const bool uniform_sign = is_u || !any_unsigned;
        if (all_same_type && typed_count > 0 && !any_bool && uniform_sign &&
            max_int_bits != 64) {
          out_col.SetIntegerBits(max_int_bits);
        }
      }
    } else if (type == ValueType::kDouble) {
      if (all_same_type && typed_count > 0 && same_num_kind &&
          ref_num_kind != DeclaredNumericKind::kNone) {
        out_col.SetDeclaredNumericKind(ref_num_kind);
        if (same_num_params &&
            (ref_num_kind == DeclaredNumericKind::kNumeric ||
             ref_num_kind == DeclaredNumericKind::kBigNumeric)) {
          out_col.SetNumericParameters(ref_num_prec, ref_num_scale);
        }
      }
    } else if (type == ValueType::kNumeric) {
      if (all_same_type && typed_count > 0) {
        out_col.SetDeclaredNumericKind(any_big_numeric
                                           ? DeclaredNumericKind::kBigNumeric
                                           : DeclaredNumericKind::kNumeric);
        if (same_num_kind && same_num_params) {
          out_col.SetNumericParameters(ref_num_prec, ref_num_scale);
        }
      }
    } else if (type == ValueType::kVarChar) {
      if (collation != 0) {
        out_col.SetCollation(collation);
      }
      if (all_same_type && typed_count > 0 && all_has_max_len && max_len > 0) {
        out_col.SetMaxLength(max_len);
      }
    } else if (type == ValueType::kBytes) {
      if (all_same_type && typed_count > 0 && all_vector && same_vec_dim &&
          vec_dim > 0) {
        out_col.SetVectorDimension(vec_dim);
      } else if (all_same_type && typed_count > 0 && !any_vector &&
                 all_has_max_len && max_len > 0) {
        out_col.SetMaxLength(max_len);
      }
    } else if ((type == ValueType::kArray || type == ValueType::kStruct) &&
               all_same_type && typed_count > 0 && same_nested &&
               ref_nested != nullptr) {
      (void)out_col.SetNestedColumns(ref_nested->NestedColumns());
    }
    columns.push_back(std::move(out_col));
  }
  return {first.Name(), std::move(columns)};
}

size_t SetOperationPlan::EstimateOutputRows(
    SetOperationKind operation, std::span<const BranchCardInput> branches) {
  if (branches.empty()) {
    return 0;
  }
  if (operation == SetOperationKind::kUnionAll) {
    size_t total = 0;
    for (const auto& b : branches) {
      total = plan_detail::SatAdd(total, b.rows);
    }
    return total;
  }
  const size_t ncols = branches.front().schema != nullptr
                           ? branches.front().schema->ColumnCount()
                           : 0;
  const bool all_have_stats =
      ncols > 0 && std::ranges::all_of(branches, [&](const auto& b) {
        return b.stats != nullptr && b.schema != nullptr &&
               b.stats->IsMeasured() && b.schema->ColumnCount() == ncols &&
               b.stats->Columns() >= ncols;
      });

  if (operation == SetOperationKind::kUnion) {
    size_t sum_rows = 0;
    size_t sum_distinct = 0;
    for (const auto& b : branches) {
      sum_rows = plan_detail::SatAdd(sum_rows, b.rows);
      sum_distinct = plan_detail::SatAdd(sum_distinct, BranchDistinctRows(b));
    }
    if (all_have_stats && ncols == 1 && ColumnHllCompatible(branches, 0)) {
      stats::HllSketch merged;
      bool has_hll = false;
      bool any_null = false;
      size_t sum_ndv = 0;
      size_t max_ndv = 0;
      for (const auto& b : branches) {
        const ColumnStats& cs = b.stats->Column(0);
        any_null = any_null || cs.NullCount() > 0;
        sum_ndv = plan_detail::SatAdd(sum_ndv, cs.Distinct());
        max_ndv = std::max(max_ndv, cs.Distinct());
        if (cs.NonNullCount() > 0 && cs.Hll() != nullptr) {
          merged.Merge(*cs.Hll());
          has_hll = true;
        }
      }
      const size_t u_ndv =
          has_hll ? std::min(sum_ndv, std::max(max_ndv, merged.Estimate())) : 0;
      return std::min(sum_rows, plan_detail::SatAdd(u_ndv, any_null ? 1 : 0));
    }
    return std::min(sum_rows, sum_distinct);
  }

  if (operation == SetOperationKind::kIntersect ||
      operation == SetOperationKind::kIntersectAll) {
    const bool is_distinct = operation == SetOperationKind::kIntersect;
    size_t min_rows = branches.front().rows;
    size_t min_distinct = BranchDistinctRows(branches.front());
    for (size_t i = 1; i < branches.size(); ++i) {
      min_rows = std::min(min_rows, branches[i].rows);
      min_distinct = std::min(min_distinct, BranchDistinctRows(branches[i]));
    }
    if (min_rows == 0) {
      return 0;
    }
    const size_t base = is_distinct ? min_distinct : min_rows;
    if (all_have_stats && branches.size() == 2) {
      if (ncols == 1 && ColumnHllCompatible(branches, 0)) {
        const ColumnStats& c0 = branches[0].stats->Column(0);
        const ColumnStats& c1 = branches[1].stats->Column(0);
        const size_t null_part =
            is_distinct ? ((c0.NullCount() > 0 && c1.NullCount() > 0) ? 1 : 0)
                        : std::min(c0.NullCount(), c1.NullCount());
        if (c0.NonNullCount() == 0 || c1.NonNullCount() == 0) {
          return std::min(base, null_part);
        }
        const auto min_ndv =
            static_cast<double>(std::min(c0.Distinct(), c1.Distinct()));
        const auto inter_opt = EstimateHllIntersection(*c0.Hll(), *c1.Hll());
        const double inter_ndv =
            inter_opt ? std::min(min_ndv, *inter_opt) : min_ndv;
        if (is_distinct) {
          return std::min(
              base, plan_detail::SatAdd(ClampToSize(inter_ndv), null_part));
        }
        const double m0 =
            static_cast<double>(c0.NonNullCount()) /
            static_cast<double>(std::max<size_t>(1, c0.Distinct()));
        const double m1 =
            static_cast<double>(c1.NonNullCount()) /
            static_cast<double>(std::max<size_t>(1, c1.Distinct()));
        const size_t nn_part = ClampToSize(inter_ndv * std::min(m0, m1));
        return std::min(min_rows, plan_detail::SatAdd(nn_part, null_part));
      }
      if (ncols >= 2) {
        double min_frac = 1.0;
        for (size_t i = 0; i < ncols; ++i) {
          if (!ColumnHllCompatible(branches, i)) {
            continue;
          }
          const ColumnStats& c0 = branches[0].stats->Column(i);
          const ColumnStats& c1 = branches[1].stats->Column(i);
          const double shared_null =
              (c0.NullCount() > 0 && c1.NullCount() > 0) ? 1.0 : 0.0;
          if (c0.NonNullCount() == 0 || c1.NonNullCount() == 0) {
            if (shared_null == 0.0) {
              return 0;
            }
            continue;
          }
          const auto inter_opt = EstimateHllIntersection(*c0.Hll(), *c1.Hll());
          if (!inter_opt.has_value()) {
            continue;
          }
          const auto min_ndv =
              static_cast<double>(std::min(c0.Distinct(), c1.Distinct()));
          const double inter_ndv = std::min(min_ndv, *inter_opt);
          const double denom = std::max(1.0, min_ndv + shared_null);
          min_frac = std::min(min_frac, (inter_ndv + shared_null) / denom);
        }
        return std::min(base,
                        ClampToSize(static_cast<double>(base) * min_frac));
      }
    }
    return base;
  }

  // EXCEPT / EXCEPT ALL
  const size_t first_rows = branches.front().rows;
  if (first_rows == 0) {
    return 0;
  }
  const bool is_distinct = operation == SetOperationKind::kExcept;
  const size_t base =
      is_distinct ? BranchDistinctRows(branches.front()) : first_rows;
  if (all_have_stats && branches.size() >= 2 && ncols == 1 &&
      ColumnHllCompatible(branches, 0)) {
    const ColumnStats& c0 = branches.front().stats->Column(0);
    size_t rhs_null = 0;
    size_t rhs_nn = 0;
    stats::HllSketch rhs_hll;
    bool has_rhs = false;
    for (size_t bi = 1; bi < branches.size(); ++bi) {
      const ColumnStats& cs = branches[bi].stats->Column(0);
      rhs_null = plan_detail::SatAdd(rhs_null, cs.NullCount());
      rhs_nn = plan_detail::SatAdd(rhs_nn, cs.NonNullCount());
      if (cs.NonNullCount() > 0 && cs.Hll() != nullptr) {
        rhs_hll.Merge(*cs.Hll());
        has_rhs = true;
      }
    }
    const size_t null_part =
        is_distinct
            ? ((c0.NullCount() > 0 && rhs_null == 0) ? 1 : 0)
            : (c0.NullCount() > rhs_null ? c0.NullCount() - rhs_null : 0);
    if (c0.NonNullCount() == 0) {
      return std::min(base, null_part);
    }
    if (!has_rhs) {
      return std::min(base, plan_detail::SatAdd(
                                is_distinct ? c0.Distinct() : c0.NonNullCount(),
                                null_part));
    }
    const auto diff_opt = EstimateHllDifference(*c0.Hll(), rhs_hll);
    if (is_distinct) {
      const auto d0 = static_cast<double>(c0.Distinct());
      const double diff_ndv = diff_opt ? std::min(d0, *diff_opt) : d0;
      return std::min(base,
                      plan_detail::SatAdd(ClampToSize(diff_ndv), null_part));
    }
    if (diff_opt.has_value()) {
      const double d0 = static_cast<double>(std::max<size_t>(1, c0.Distinct()));
      const double rhs_d =
          static_cast<double>(std::max<size_t>(1, rhs_hll.Estimate()));
      const double removed_keys = std::max(0.0, d0 - std::min(d0, *diff_opt));
      const double m0 = static_cast<double>(c0.NonNullCount()) / d0;
      const double mr = static_cast<double>(rhs_nn) / rhs_d;
      const double rem_nn =
          std::max(0.0, static_cast<double>(c0.NonNullCount()) -
                            (removed_keys * std::min(m0, mr)));
      return std::min(base,
                      plan_detail::SatAdd(ClampToSize(rem_nn), null_part));
    }
  }
  return base;
}

TableStatistics SetOperationPlan::GenerateStats() const {
  std::vector<BranchCardInput> inputs;
  inputs.reserve(children_.size());
  for (const Plan& c : children_) {
    if (c != nullptr) {
      inputs.push_back(
          BranchCardInput{c->EmitRowCount(), &c->GetStats(), &c->GetSchema()});
    } else {
      inputs.push_back(BranchCardInput{0, nullptr, nullptr});
    }
  }
  const size_t out_rows = EstimateOutputRows(operation_, inputs);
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
          if (const auto inter = EstimateHllIntersection(*h0, *h1)) {
            ndv = std::min({nn_cnt, min_ndv, ClampToSize(*inter)});
          } else {
            ndv = std::min(nn_cnt, min_ndv);
          }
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
          if (const auto diff = EstimateHllDifference(*h0, rhs_hll)) {
            ndv = std::min({nn_cnt, first_cs.Distinct(), ClampToSize(*diff)});
          } else {
            ndv = std::min(nn_cnt, first_cs.Distinct());
          }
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
      // count == 0 marks a value-only synthetic bound with unknown frequency
      // (Stats v8); EstimateEqualImpl skips it instead of returning 1.
      lo_vec.push_back(ValueFrequency{.value = *union_lo, .count = 0});
      hi_vec.push_back(ValueFrequency{.value = *union_hi, .count = 0});
    }
    const bool unit_est = is_distinct && single_col && nn_cnt == ndv;
    const double linf = unit_est ? (nn_cnt > 0 ? 1.0 : 0.0) : 0.0;
    const double l2 = unit_est ? std::sqrt(static_cast<double>(nn_cnt)) : 0.0;
    // nn_cnt is an estimated cardinality, so sqrt(nn_cnt) is an estimate rather
    // than a proven exact L2 upper bound (Linf=1 is tracked separately in v9).
    cols.push_back(ColumnStats::FromRawParts(
        vt, nn_cnt, null_cnt, ndv, {}, std::move(lo_vec), std::move(hi_vec), {},
        0.0, l2, linf, avg_width, ref_coll, /*norms_exact_upper=*/false,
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

size_t SetOperationPlan::EmitRowCount() const { return stats_.Rows(); }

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
  if (!order_keys_.empty()) {
    switch (operation_) {
      case SetOperationKind::kUnion:
        return "MergeUnion";
      case SetOperationKind::kUnionAll:
        return "MergeAppend";
      case SetOperationKind::kIntersect:
        return "MergeIntersect";
      case SetOperationKind::kIntersectAll:
        return "MergeIntersectAll";
      case SetOperationKind::kExcept:
        return "MergeExcept";
      case SetOperationKind::kExceptAll:
        return "MergeExceptAll";
    }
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
