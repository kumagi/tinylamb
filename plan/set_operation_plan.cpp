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

struct MultiColHllSummary {
  size_t non_null{0};
  size_t null_count{0};
  size_t distinct{0};
  const stats::HllSketch* hll{nullptr};
  stats::HllSketch owned_hll;
  bool has_hll{false};

  [[nodiscard]] const stats::HllSketch* Sketch() const noexcept {
    return hll != nullptr ? hll : (has_hll ? &owned_hll : nullptr);
  }
};

MultiColHllSummary MakeMultiColSummary(const ColumnStats& cs) {
  return MultiColHllSummary{
      .non_null = cs.NonNullCount(),
      .null_count = cs.NullCount(),
      .distinct = cs.Distinct(),
      .hll = cs.Hll(),
      .owned_hll = {},
      .has_hll = cs.Hll() != nullptr,
  };
}

void MergeMultiColSummary(MultiColHllSummary* acc, const ColumnStats& cs) {
  if (acc->hll != nullptr) {
    acc->owned_hll = *acc->hll;
    acc->hll = nullptr;
  }
  acc->non_null = plan_detail::SatAdd(acc->non_null, cs.NonNullCount());
  acc->null_count = plan_detail::SatAdd(acc->null_count, cs.NullCount());
  const size_t sum_distinct = plan_detail::SatAdd(acc->distinct, cs.Distinct());
  const size_t max_distinct = std::max(acc->distinct, cs.Distinct());
  if (cs.NonNullCount() > 0 && cs.Hll() != nullptr) {
    acc->owned_hll.Merge(*cs.Hll());
    acc->has_hll = true;
    acc->distinct = std::min(sum_distinct,
                             std::max(max_distinct, acc->owned_hll.Estimate()));
  } else {
    acc->distinct = sum_distinct;
  }
}

bool HasSingleColExactFd(const TableStatistics* stats, size_t ncols) {
  if (stats == nullptr || ncols < 2 || stats->FunctionalDeps() == nullptr) {
    return false;
  }
  const auto& fds = *stats->FunctionalDeps();
  for (size_t det = 0; det < ncols; ++det) {
    std::vector<uint8_t> covered(ncols, 0);
    covered[det] = 1;
    size_t covered_count = 1;
    bool changed = true;
    while (changed && covered_count < ncols) {
      changed = false;
      for (const auto& fd : fds) {
        if (fd.degree < 1.0 || !fd.exact_full_scan ||
            fd.determinant_cols.size() != 1 || fd.dependent_col >= ncols ||
            covered[fd.dependent_col] != 0) {
          continue;
        }
        const size_t src = fd.determinant_cols[0];
        if (src < ncols && covered[src] != 0) {
          covered[fd.dependent_col] = 1;
          ++covered_count;
          changed = true;
        }
      }
    }
    if (covered_count == ncols) {
      return true;
    }
  }
  return false;
}

// Per-column HLL overlap bound for multi-column set operations.
// When `use_difference` is false (INTERSECT / INTERSECT ALL): bounds the
// fraction of min(|lhs|, |rhs|) with min_i(frac_i) and skips
// incompatible/noisy/mixed-NULL columns so the bound stays conservatively high.
// When `use_difference` is true (UNION / EXCEPT / EXCEPT ALL): uses
// EstimateHllDifference(lhs, rhs) so dense disjoint sketches stay at 0%
// overlap/removal instead of subtracting 0.5*SE noise, and returns nullopt
// whenever any column lacks sound evidence (incompatible, noisy, empty sketch
// on non-null column, or mixed all-NULL vs NULL+non-NULL). For multi-column
// subtraction without an exact single-column FD determinant on LHS, decays
// from the marginal upper bound min_i(frac_i) to the independence product
// (prod_i frac_i) * min(1, rhs_distinct / prod_i rhs_col_ndv) so disjoint
// tuples sharing per-column domains (e.g. (n, n) vs (n, n%100+1)) cannot
// collapse EXCEPT to 0 or UNION to one side.
std::optional<double> EstimateMultiColOverlapFraction(
    std::span<const MultiColHllSummary> lhs,
    std::span<const MultiColHllSummary> rhs,
    std::span<const uint8_t> col_compat, bool use_difference,
    bool lhs_has_single_col_fd = false, size_t rhs_distinct = 0) {
  double min_frac = 1.0;
  double prod_frac = 1.0;
  double prod_rhs_ndv = 1.0;
  for (size_t i = 0; i < lhs.size(); ++i) {
    if (col_compat[i] == 0) {
      if (use_difference) {
        return std::nullopt;
      }
      continue;
    }
    const auto& c0 = lhs[i];
    const auto& c1 = rhs[i];
    const double shared_null =
        (c0.null_count > 0 && c1.null_count > 0) ? 1.0 : 0.0;
    if (c0.non_null == 0 || c1.non_null == 0) {
      if (shared_null == 0.0) {
        return 0.0;
      }
      if (use_difference && c0.non_null != c1.non_null) {
        // Without joint NULL-vs-non-NULL distinct counts, mixed all-NULL vs
        // NULL+non-NULL cannot bound the overlapping distinct tuple fraction.
        return std::nullopt;
      }
      continue;
    }
    const stats::HllSketch* h0 = c0.Sketch();
    const stats::HllSketch* h1 = c1.Sketch();
    if (h0 == nullptr || h1 == nullptr) {
      if (use_difference) {
        return std::nullopt;
      }
      continue;
    }
    if (use_difference) {
      if (h0->Empty() || h1->Empty()) {
        return std::nullopt;
      }
      const auto diff_opt = EstimateHllDifference(*h0, *h1);
      if (!diff_opt.has_value()) {
        return std::nullopt;
      }
      const auto h0_est = static_cast<double>(h0->Estimate());
      const double diff_nn = std::min(h0_est, *diff_opt);
      const double removed_nn_frac =
          h0_est > 0.0 ? std::clamp((h0_est - diff_nn) / h0_est, 0.0, 1.0)
                       : 0.0;
      const auto d0 = static_cast<double>(c0.distinct);
      const double lhs_null_equiv = c0.null_count > 0 ? 1.0 : 0.0;
      const double denom = std::max(1.0, d0 + lhs_null_equiv);
      double col_frac = (removed_nn_frac * d0 + shared_null) / denom;
      if (c0.null_count > 0 && c1.null_count == 0) {
        const double total_lhs = static_cast<double>(c0.non_null) +
                                 static_cast<double>(c0.null_count);
        if (total_lhs > 0.0) {
          col_frac =
              std::min(col_frac, static_cast<double>(c0.non_null) / total_lhs);
        }
      }
      if (!std::isfinite(col_frac)) {
        return std::nullopt;
      }
      col_frac = std::clamp(col_frac, 0.0, 1.0);
      if (col_frac == 0.0) {
        return 0.0;
      }
      min_frac = std::min(min_frac, col_frac);
      prod_frac *= col_frac;
      const double rhs_col_ndv =
          std::max(1.0, static_cast<double>(c1.distinct) +
                            (c1.null_count > 0 ? 1.0 : 0.0));
      if (prod_rhs_ndv > 1e300 / rhs_col_ndv) {
        prod_rhs_ndv = std::numeric_limits<double>::infinity();
      } else {
        prod_rhs_ndv *= rhs_col_ndv;
      }
    } else {
      const auto inter_opt = EstimateHllIntersection(*h0, *h1);
      if (!inter_opt.has_value()) {
        continue;
      }
      const auto min_ndv =
          static_cast<double>(std::min(c0.distinct, c1.distinct));
      const double inter_ndv = std::min(min_ndv, *inter_opt);
      const double denom = std::max(1.0, min_ndv + shared_null);
      min_frac = std::min(min_frac, (inter_ndv + shared_null) / denom);
    }
  }
  if (!use_difference || lhs.size() < 2 || lhs_has_single_col_fd) {
    return std::clamp(min_frac, 0.0, 1.0);
  }
  double density_cap = 1.0;
  if (rhs_distinct > 0) {
    const double ratio = static_cast<double>(rhs_distinct) / prod_rhs_ndv;
    density_cap = std::isfinite(ratio) ? std::clamp(ratio, 0.0, 1.0) : 0.0;
  }
  const double joint_frac = prod_frac * density_cap;
  if (!std::isfinite(joint_frac)) {
    return std::nullopt;
  }
  return std::clamp(std::min(min_frac, joint_frac), 0.0, 1.0);
}

std::optional<std::vector<uint8_t>> AllColumnsHllCompat(
    std::span<const SetOperationPlan::BranchCardInput> branches, size_t ncols) {
  std::vector<uint8_t> col_compat(ncols, 1);
  for (size_t i = 0; i < ncols; ++i) {
    if (!ColumnHllCompatible(branches, i)) {
      return std::nullopt;
    }
  }
  return col_compat;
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
    SetCollationResolver coll_resolver;
    coll_resolver.Add(first_col.GetCollation());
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
        coll_resolver.Add(cc.GetCollation());
        if (cc.Type() == ValueType::kInt64) {
          any_unsigned = any_unsigned || cc.IsUnsigned();
          any_signed_int = any_signed_int || !cc.IsUnsigned();
        }
      }
    }
    const uint8_t collation = static_cast<uint8_t>(coll_resolver.Resolve());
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
               b.stats->IsMeasured() && (b.rows == 0 || b.stats->Rows() > 0) &&
               b.schema->ColumnCount() == ncols && b.stats->Columns() >= ncols;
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
    if (all_have_stats && ncols >= 2) {
      if (const auto col_compat = AllColumnsHllCompat(branches, ncols)) {
        bool have_acc = false;
        size_t cur_distinct = 0;
        std::vector<MultiColHllSummary> acc(ncols);
        std::vector<MultiColHllSummary> cur(ncols);
        for (size_t bi = 0; bi < branches.size(); ++bi) {
          const auto& b = branches[bi];
          if (b.rows == 0) {
            continue;
          }
          const size_t b_distinct = BranchDistinctRows(b);
          for (size_t i = 0; i < ncols; ++i) {
            cur[i] = MakeMultiColSummary(b.stats->Column(i));
          }
          if (!have_acc) {
            acc = cur;
            cur_distinct = b_distinct;
            have_acc = true;
            continue;
          }
          const auto frac_opt = EstimateMultiColOverlapFraction(
              cur, acc, *col_compat, /*use_difference=*/true,
              HasSingleColExactFd(b.stats, ncols), cur_distinct);
          const size_t overlap =
              frac_opt.has_value()
                  ? std::min({cur_distinct, b_distinct,
                              ClampToSize(static_cast<double>(b_distinct) *
                                          *frac_opt)})
                  : 0;
          cur_distinct =
              plan_detail::SatAdd(cur_distinct, b_distinct - overlap);
          if (bi + 1 < branches.size()) {
            for (size_t i = 0; i < ncols; ++i) {
              MergeMultiColSummary(&acc[i], b.stats->Column(i));
            }
          }
        }
        return std::min(sum_rows, cur_distinct);
      }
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
        std::vector<uint8_t> col_compat(ncols, 0);
        std::vector<MultiColHllSummary> lhs(ncols);
        std::vector<MultiColHllSummary> rhs(ncols);
        for (size_t i = 0; i < ncols; ++i) {
          col_compat[i] = ColumnHllCompatible(branches, i) ? 1 : 0;
          lhs[i] = MakeMultiColSummary(branches[0].stats->Column(i));
          rhs[i] = MakeMultiColSummary(branches[1].stats->Column(i));
        }
        const double min_frac =
            EstimateMultiColOverlapFraction(lhs, rhs, col_compat,
                                            /*use_difference=*/false)
                .value_or(1.0);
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
  if (all_have_stats && branches.size() >= 2 && ncols >= 2) {
    if (const auto col_compat = AllColumnsHllCompat(branches, ncols)) {
      std::vector<MultiColHllSummary> lhs(ncols);
      std::vector<MultiColHllSummary> rhs(ncols);
      for (size_t i = 0; i < ncols; ++i) {
        lhs[i] = MakeMultiColSummary(branches.front().stats->Column(i));
      }
      bool have_rhs = false;
      size_t rhs_rows = 0;
      size_t rhs_distinct_cap = 0;
      for (size_t bi = 1; bi < branches.size(); ++bi) {
        if (branches[bi].rows == 0) {
          continue;
        }
        rhs_rows = plan_detail::SatAdd(rhs_rows, branches[bi].rows);
        rhs_distinct_cap = plan_detail::SatAdd(
            rhs_distinct_cap, BranchDistinctRows(branches[bi]));
        for (size_t i = 0; i < ncols; ++i) {
          const ColumnStats& cs = branches[bi].stats->Column(i);
          if (!have_rhs) {
            rhs[i] = MakeMultiColSummary(cs);
          } else {
            MergeMultiColSummary(&rhs[i], cs);
          }
        }
        have_rhs = true;
      }
      if (!have_rhs) {
        return base;
      }
      const auto frac_opt = EstimateMultiColOverlapFraction(
          lhs, rhs, *col_compat, /*use_difference=*/true,
          HasSingleColExactFd(branches.front().stats, ncols), rhs_distinct_cap);
      if (frac_opt.has_value()) {
        const size_t lhs_distinct = BranchDistinctRows(branches.front());
        const size_t removed_keys = std::min(
            {lhs_distinct, rhs_distinct_cap,
             ClampToSize(static_cast<double>(lhs_distinct) * *frac_opt)});
        if (is_distinct) {
          return base > removed_keys ? base - removed_keys : 0;
        }
        const double m0 =
            static_cast<double>(first_rows) /
            static_cast<double>(std::max<size_t>(1, lhs_distinct));
        const double mr =
            static_cast<double>(rhs_rows) /
            static_cast<double>(std::max<size_t>(1, rhs_distinct_cap));
        const size_t max_removed = std::min(first_rows, rhs_rows);
        const size_t removed_rows = std::min(
            max_removed,
            ClampToSize(static_cast<double>(removed_keys) * std::min(m0, mr)));
        return first_rows - removed_rows;
      }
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
  const bool all_branches_measured =
      std::ranges::all_of(children_, [](const Plan& c) {
        return c != nullptr && c->GetStats().IsMeasured() &&
               (c->EmitRowCount() == 0 || c->GetStats().Rows() > 0);
      });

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
          !ch->GetStats().Column(i).IsMeasured() ||
          (ch->EmitRowCount() > 0 && ch->GetStats().Rows() == 0)) {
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
    std::vector<HistogramBucket> merged_hist;
    std::vector<ValueFrequency> merged_mcv;
    if (is_union && domain_compat && nn_cnt > 0 && !any_trunc) {
      auto norm_val = [](const Value& v) -> Value {
        if (v.type == ValueType::kDouble && v.value.double_value == 0.0) {
          return Value(0.0);
        }
        return v;
      };
      auto scale_cnt = [](size_t c, double factor, size_t cap) -> size_t {
        if (c == 0 || cap == 0 || !(factor > 0.0)) {
          return 0;
        }
        return std::min(
            cap,
            std::max<size_t>(1, ClampToSize(static_cast<double>(c) * factor)));
      };
      auto normalize_bucket = [&](HistogramBucket& hb) {
        if (hb.count == 0) {
          hb.distinct = 0;
          hb.repeat_count = 0;
          hb.lower_repeat = 0;
          return;
        }
        if (CompareUnderCollation(hb.lower, hb.upper, coll) == 0) {
          hb.distinct = 1;
          hb.repeat_count = hb.count;
          hb.lower_repeat = hb.count;
        } else {
          hb.distinct = std::clamp<size_t>(hb.distinct, 1, hb.count);
          hb.repeat_count =
              hb.upper_inclusive ? std::min(hb.repeat_count, hb.count) : 0;
          hb.lower_repeat =
              hb.lower_inclusive
                  ? std::min(hb.lower_repeat, hb.count - hb.repeat_count)
                  : 0;
        }
      };
      bool all_non_empty_have_dist = true;
      bool any_dist = false;
      size_t sum_branch_nn = 0;
      for (const Plan& ch : children_) {
        const ColumnStats& cs = ch->GetStats().Column(i);
        if (cs.NonNullCount() == 0) {
          continue;
        }
        sum_branch_nn = plan_detail::SatAdd(sum_branch_nn, cs.NonNullCount());
        if (cs.MostCommonValues().empty() && cs.Histogram().empty()) {
          all_non_empty_have_dist = false;
          break;
        }
        any_dist = true;
      }
      if (all_non_empty_have_dist && any_dist) {
        struct TaggedMcv {
          Value value;
          size_t count{0};
          std::vector<size_t> branches;
        };
        struct TaggedBucket {
          size_t branch{0};
          HistogramBucket b;
        };
        std::vector<TaggedMcv> raw_mcvs;
        std::vector<TaggedBucket> raw_buckets;
        bool dist_ok = true;
        for (size_t bi = 0; bi < children_.size() && dist_ok; ++bi) {
          const ColumnStats& cs = children_[bi]->GetStats().Column(i);
          if (cs.NonNullCount() == 0) {
            continue;
          }
          const double raw_ds = cs.DistScale();
          const double ds =
              (std::isfinite(raw_ds) && raw_ds > 0.0) ? raw_ds : 0.0;
          const size_t b_nn = cs.NonNullCount();
          size_t b_mcv_used = 0;
          for (const ValueFrequency& vf : cs.MostCommonValues()) {
            if (vf.count == 0) {
              continue;
            }
            if (vf.truncated || vf.value.IsNull() || is_nan(vf.value) ||
                vf.value.type != vt) {
              dist_ok = false;
              break;
            }
            const size_t rem = b_nn > b_mcv_used ? (b_nn - b_mcv_used) : 0;
            const size_t sc = scale_cnt(vf.count, ds, rem);
            if (sc == 0) {
              continue;
            }
            b_mcv_used += sc;
            Value nv = norm_val(vf.value);
            auto it = std::ranges::find_if(raw_mcvs, [&](const TaggedMcv& tm) {
              return CompareUnderCollation(tm.value, nv, coll) == 0;
            });
            if (it != raw_mcvs.end()) {
              it->count = plan_detail::SatAdd(it->count, sc);
              if (it->branches.empty() || it->branches.back() != bi) {
                it->branches.push_back(bi);
              }
            } else {
              raw_mcvs.push_back(TaggedMcv{
                  .value = std::move(nv), .count = sc, .branches = {bi}});
            }
          }
          if (!dist_ok) {
            break;
          }
          size_t b_hist_rem = b_nn > b_mcv_used ? (b_nn - b_mcv_used) : 0;
          for (const HistogramBucket& hb : cs.Histogram()) {
            if (hb.count == 0 || b_hist_rem == 0) {
              continue;
            }
            if (hb.lower_truncated || hb.upper_truncated || hb.lower.IsNull() ||
                hb.upper.IsNull() || is_nan(hb.lower) || is_nan(hb.upper) ||
                hb.lower.type != vt || hb.upper.type != vt) {
              dist_ok = false;
              break;
            }
            Value lo = norm_val(hb.lower);
            Value hi = norm_val(hb.upper);
            const int cmp_lohi = CompareUnderCollation(lo, hi, coll);
            if (cmp_lohi > 0) {
              dist_ok = false;
              break;
            }
            if (cmp_lohi == 0 && (!hb.lower_inclusive || !hb.upper_inclusive)) {
              continue;
            }
            const size_t sc = scale_cnt(hb.count, ds, b_hist_rem);
            if (sc == 0) {
              continue;
            }
            b_hist_rem -= sc;
            const double distinct_ds = std::min(ds, 1.0);
            const size_t sd =
                hb.distinct > 0
                    ? std::clamp<size_t>(
                          ClampToSize(static_cast<double>(hb.distinct) *
                                      distinct_ds),
                          1, sc)
                    : 1;
            const size_t sr = (hb.upper_inclusive && hb.repeat_count > 0)
                                  ? scale_cnt(hb.repeat_count, ds, sc)
                                  : 0;
            const size_t slr = (hb.lower_inclusive && hb.lower_repeat > 0)
                                   ? scale_cnt(hb.lower_repeat, ds, sc - sr)
                                   : 0;
            HistogramBucket nb{std::move(lo), std::move(hi), sc, sd, sr};
            nb.lower_repeat = slr;
            nb.lower_inclusive = hb.lower_inclusive;
            nb.upper_inclusive = hb.upper_inclusive;
            normalize_bucket(nb);
            raw_buckets.push_back(
                TaggedBucket{.branch = bi, .b = std::move(nb)});
          }
        }
        if (dist_ok) {
          // Move mass of cross-branch MCVs out of other branches' histogram
          // buckets so MCVs and histogram stay disjoint and total mass holds.
          for (TaggedMcv& tm : raw_mcvs) {
            for (TaggedBucket& tb : raw_buckets) {
              if (tb.b.count == 0 ||
                  std::ranges::binary_search(tm.branches, tb.branch)) {
                continue;
              }
              const int cl = CompareUnderCollation(tm.value, tb.b.lower, coll);
              const int cu = CompareUnderCollation(tm.value, tb.b.upper, coll);
              if (cl < 0 || cu > 0 || (cl == 0 && !tb.b.lower_inclusive) ||
                  (cu == 0 && !tb.b.upper_inclusive)) {
                continue;
              }
              size_t taken = 0;
              if (cl == 0 && cu == 0) {
                taken = tb.b.count;
                tb.b.repeat_count = 0;
                tb.b.lower_repeat = 0;
              } else if (cu == 0 && tb.b.repeat_count > 0) {
                taken = std::min(tb.b.repeat_count, tb.b.count);
                tb.b.repeat_count = 0;
              } else if (cl == 0 && tb.b.lower_repeat > 0) {
                taken = std::min(tb.b.lower_repeat, tb.b.count);
                tb.b.lower_repeat = 0;
              } else {
                const size_t den = std::max<size_t>(1, tb.b.distinct);
                taken = std::min(tb.b.count, tb.b.count / den);
              }
              if (taken > 0) {
                tb.b.count -= taken;
                if (tb.b.count > 0 && tb.b.distinct > 1) {
                  tb.b.distinct = std::min(tb.b.count, tb.b.distinct - 1);
                }
                normalize_bucket(tb.b);
                tm.count = plan_detail::SatAdd(tm.count, taken);
              }
            }
          }
          std::ranges::sort(
              raw_mcvs, [&](const TaggedMcv& a, const TaggedMcv& b) {
                if (a.count != b.count) {
                  return a.count > b.count;
                }
                return CompareUnderCollation(a.value, b.value, coll) < 0;
              });
          const size_t keep_mcv =
              std::min(raw_mcvs.size(), kMostCommonValueCount);
          merged_mcv.reserve(keep_mcv);
          for (size_t mi = 0; mi < keep_mcv; ++mi) {
            if (raw_mcvs[mi].count > 0) {
              merged_mcv.push_back(ValueFrequency{
                  .value = std::move(raw_mcvs[mi].value),
                  .count = raw_mcvs[mi].count,
              });
            }
          }
          std::vector<HistogramBucket> flat_buckets;
          flat_buckets.reserve(raw_buckets.size() +
                               (raw_mcvs.size() - keep_mcv));
          for (TaggedBucket& tb : raw_buckets) {
            if (tb.b.count > 0) {
              flat_buckets.push_back(std::move(tb.b));
            }
          }
          for (size_t mi = keep_mcv; mi < raw_mcvs.size(); ++mi) {
            if (raw_mcvs[mi].count > 0) {
              HistogramBucket sb{raw_mcvs[mi].value, raw_mcvs[mi].value,
                                 raw_mcvs[mi].count, 1, raw_mcvs[mi].count};
              sb.lower_repeat = raw_mcvs[mi].count;
              flat_buckets.push_back(std::move(sb));
            }
          }
          auto merge_pair = [&](const HistogramBucket& a,
                                const HistogramBucket& b) -> HistogramBucket {
            const int cmp_lo = CompareUnderCollation(a.lower, b.lower, coll);
            const int cmp_hi = CompareUnderCollation(a.upper, b.upper, coll);
            const int cmp_gap = CompareUnderCollation(a.upper, b.lower, coll);
            const size_t cnt = plan_detail::SatAdd(a.count, b.count);
            size_t dist = 1;
            const size_t sum_d = plan_detail::SatAdd(a.distinct, b.distinct);
            const size_t max_d = std::max(a.distinct, b.distinct);
            const size_t min_d = std::min(a.distinct, b.distinct);
            if (cmp_gap < 0) {
              dist = sum_d;
            } else if (cmp_gap == 0) {
              const bool shares_point = a.upper_inclusive && b.lower_inclusive;
              dist = (shares_point && sum_d > 1) ? (sum_d - 1) : sum_d;
            } else if (cmp_lo == 0 && cmp_hi == 0) {
              dist = max_d;
            } else {
              dist = plan_detail::SatAdd(max_d, min_d / 2);
            }
            dist = std::clamp<size_t>(dist, std::max<size_t>(1, max_d), cnt);
            size_t hi_rep = 0;
            if (cmp_hi == 0) {
              hi_rep = plan_detail::SatAdd(a.repeat_count, b.repeat_count);
            } else if (cmp_hi > 0) {
              hi_rep = a.repeat_count;
            } else {
              hi_rep = b.repeat_count;
            }
            size_t lo_rep = cmp_lo == 0 ? plan_detail::SatAdd(a.lower_repeat,
                                                              b.lower_repeat)
                                        : a.lower_repeat;
            HistogramBucket out{a.lower, cmp_hi >= 0 ? a.upper : b.upper, cnt,
                                dist, std::min(hi_rep, cnt)};
            out.lower_repeat = std::min(lo_rep, cnt);
            out.lower_inclusive =
                cmp_lo == 0
                    ? (a.lower_inclusive || b.lower_inclusive)
                    : (cmp_lo < 0 ? a.lower_inclusive : b.lower_inclusive);
            out.upper_inclusive =
                cmp_hi == 0
                    ? (a.upper_inclusive || b.upper_inclusive)
                    : (cmp_hi > 0 ? a.upper_inclusive : b.upper_inclusive);
            normalize_bucket(out);
            return out;
          };
          if (!flat_buckets.empty()) {
            std::ranges::sort(flat_buckets, [&](const HistogramBucket& a,
                                                const HistogramBucket& b) {
              const int cl = CompareUnderCollation(a.lower, b.lower, coll);
              if (cl != 0) {
                return cl < 0;
              }
              if (a.lower_inclusive != b.lower_inclusive) {
                return a.lower_inclusive;
              }
              const int cu = CompareUnderCollation(a.upper, b.upper, coll);
              if (cu != 0) {
                return cu < 0;
              }
              return !a.upper_inclusive && b.upper_inclusive;
            });
            merged_hist.reserve(flat_buckets.size());
            for (const HistogramBucket& fb : flat_buckets) {
              if (!merged_hist.empty()) {
                const int cmp_gap = CompareUnderCollation(
                    merged_hist.back().upper, fb.lower, coll);
                if (cmp_gap > 0 ||
                    (cmp_gap == 0 && (merged_hist.back().upper_inclusive ||
                                      fb.lower_inclusive))) {
                  merged_hist.back() = merge_pair(merged_hist.back(), fb);
                  continue;
                }
              }
              merged_hist.push_back(fb);
            }
            while (merged_hist.size() > kHistogramBucketCount) {
              size_t best_j = 0;
              size_t best_sum = plan_detail::SatAdd(merged_hist[0].count,
                                                    merged_hist[1].count);
              for (size_t j = 1; j + 1 < merged_hist.size(); ++j) {
                const size_t s = plan_detail::SatAdd(merged_hist[j].count,
                                                     merged_hist[j + 1].count);
                if (s < best_sum) {
                  best_sum = s;
                  best_j = j;
                }
              }
              merged_hist[best_j] =
                  merge_pair(merged_hist[best_j], merged_hist[best_j + 1]);
              merged_hist.erase(merged_hist.begin() +
                                static_cast<std::ptrdiff_t>(best_j + 1));
            }
          }
          if (is_distinct) {
            if (single_col) {
              for (ValueFrequency& vf : merged_mcv) {
                vf.count = 1;
              }
              for (HistogramBucket& hb : merged_hist) {
                hb.count = std::max<size_t>(1, hb.distinct);
                hb.distinct = hb.count;
                hb.repeat_count = hb.upper_inclusive ? 1 : 0;
                hb.lower_repeat = hb.lower_inclusive ? 1 : 0;
                normalize_bucket(hb);
              }
            } else {
              const double ratio =
                  sum_branch_nn > 0
                      ? std::clamp(static_cast<double>(nn_cnt) /
                                       static_cast<double>(sum_branch_nn),
                                   0.0, 1.0)
                      : 1.0;
              for (ValueFrequency& vf : merged_mcv) {
                vf.count = scale_cnt(vf.count, ratio, nn_cnt);
              }
              for (HistogramBucket& hb : merged_hist) {
                hb.count = scale_cnt(hb.count, ratio, nn_cnt);
                normalize_bucket(hb);
              }
              std::erase_if(merged_hist, [](const HistogramBucket& hb) {
                return hb.count == 0;
              });
            }
          }
          // Enforce total MCV + histogram mass <= nn_cnt.
          size_t mcv_sum = 0;
          size_t mcv_keep = 0;
          for (ValueFrequency& vf : merged_mcv) {
            if (vf.count == 0 || mcv_sum >= nn_cnt) {
              break;
            }
            vf.count = std::min(vf.count, nn_cnt - mcv_sum);
            mcv_sum += vf.count;
            ++mcv_keep;
          }
          merged_mcv.resize(mcv_keep);
          const size_t hist_cap = nn_cnt > mcv_sum ? (nn_cnt - mcv_sum) : 0;
          size_t hist_sum = 0;
          for (const HistogramBucket& hb : merged_hist) {
            hist_sum = plan_detail::SatAdd(hist_sum, hb.count);
          }
          if (hist_cap == 0) {
            merged_hist.clear();
          } else if (hist_sum > hist_cap) {
            const double hscale =
                static_cast<double>(hist_cap) / static_cast<double>(hist_sum);
            size_t used = 0;
            std::vector<HistogramBucket> trimmed;
            trimmed.reserve(merged_hist.size());
            for (HistogramBucket hb : merged_hist) {
              if (used >= hist_cap) {
                break;
              }
              const size_t nc = scale_cnt(hb.count, hscale, hist_cap - used);
              if (nc == 0) {
                continue;
              }
              used += nc;
              hb.count = nc;
              normalize_bucket(hb);
              trimmed.push_back(std::move(hb));
            }
            merged_hist = std::move(trimmed);
          }
        }
      }
    }
    const bool unit_est = is_distinct && single_col && nn_cnt == ndv;
    const double linf = unit_est ? (nn_cnt > 0 ? 1.0 : 0.0) : 0.0;
    const double l2 = unit_est ? std::sqrt(static_cast<double>(nn_cnt)) : 0.0;
    // nn_cnt is an estimated cardinality, so sqrt(nn_cnt) is an estimate rather
    // than a proven exact L2 upper bound (Linf=1 is tracked separately in v9).
    cols.push_back(ColumnStats::FromRawParts(
        vt, nn_cnt, null_cnt, ndv, std::move(merged_hist), std::move(lo_vec),
        std::move(hi_vec), std::move(merged_mcv), 0.0, l2, linf, avg_width,
        ref_coll, /*norms_exact_upper=*/false,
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
