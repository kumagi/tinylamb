/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/product_plan.hpp"

#include <algorithm>
#include <array>
#include <cmath>
#include <iterator>
#include <limits>
#include <ostream>
#include <string_view>
#include <tuple>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "common/string_util.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/hash_join_mode.hpp"
#include "executor/detail/query_memory.hpp"
#include "expression/op_traits.hpp"
#include "expression/parameter_slot.hpp"
#include "index/index.hpp"
#include "plan/output_statistics.hpp"
#include "table/table.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

using Cols = std::vector<ColumnName>;
using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;
using OptSize = std::optional<size_t>;

bool IsSemiOrAnti(JoinKind k) { return IsSemiOrAntiJoinKind(k); }
bool IsOuter(JoinKind k) { return IsOuterJoinKind(k); }
bool ForcesRightBuild(JoinKind k, const Table* rtbl, bool no_keys) {
  return IsSemiOrAntiJoinKind(k) || IsMarkOrSingleJoinKind(k) ||
         rtbl != nullptr || no_keys;
}

Column MakeMarkColumn(const ColumnName& mark_column, bool mark_null_aware) {
  Column mk(mark_column.name.empty() ? ColumnName("", "__mark") : mark_column,
            ValueType::kInt64);
  mk.SetBool(true);
  mk.SetNotNull(!mark_null_aware);
  return mk;
}

using plan_detail::BuildJoinOutputSchema;
using plan_detail::SatAdd;
using plan_detail::SatMul;

bool StatsUnmeasured(const TableStatistics& st) {
  if (st.IsMeasured() || st.Rows() > 0 || st.LayoutGeneration() != 0) {
    return false;
  }
  for (size_t i = 0; i < st.Columns(); ++i) {
    if (!st.Column(i).Unmeasured()) {
      return false;
    }
  }
  return true;
}

int ResolveColOffset(const Schema& sc, const ColumnName& col) {
  const int q = col.schema.empty() ? -1 : sc.Offset(col);
  return q >= 0 ? q : sc.Offset(ColumnName("", col.name));
}

bool IsNaNValue(const Value& v) noexcept {
  return v.type == ValueType::kDouble && std::isnan(v.value.double_value);
}

std::optional<Value> ExtractBoundary(const std::vector<ValueFrequency>& vals,
                                     Collation coll, bool want_max) {
  std::optional<Value> best;
  for (const ValueFrequency& vf : vals) {
    if (vf.truncated || vf.value.IsNull() || IsNaNValue(vf.value)) {
      // Decline tightening past a truncated prefix or NaN boundary.
      return std::nullopt;
    }
    if (!best.has_value()) {
      best = vf.value;
      continue;
    }
    const int cmp = CompareUnderCollation(vf.value, *best, coll);
    if (want_max ? (cmp > 0) : (cmp < 0)) {
      best = vf.value;
    }
  }
  return best;
}

bool IndexKeysCovered(const Index& idx, const Schema& sc, const Cols& cols,
                      const std::vector<bool>* key_null_safe = nullptr) {
  if (!idx.IsUnique() || idx.sc_.key_.empty()) {
    return false;
  }
  return std::ranges::all_of(idx.sc_.key_, [&](slot_t s) {
    if (static_cast<size_t>(s) >= sc.ColumnCount()) {
      return false;
    }
    const Column& col = sc.GetColumn(static_cast<size_t>(s));
    const bool not_null =
        col.IsNotNull() || col.GetConstraint().ctype == Constraint::kPrimaryKey;
    for (size_t i = 0; i < cols.size(); ++i) {
      const int off = ResolveColOffset(sc, cols[i]);
      if (off < 0 || static_cast<slot_t>(off) != s) {
        continue;
      }
      const bool ns = key_null_safe != nullptr && i < key_null_safe->size() &&
                      (*key_null_safe)[i];
      if (!ns || not_null) {
        return true;
      }
    }
    return false;
  });
}

std::pair<OptSize, OptSize> DefaultUnmatchedRows(JoinKind k, size_t lr,
                                                 size_t rr, OptSize match) {
  const size_t m = match.value_or(SatMul(lr, rr));
  OptSize ul, ur;
  if (k == JoinKind::kLeftOuter || k == JoinKind::kFullOuter) {
    ul = lr - std::min(lr, m);
  }
  if (k == JoinKind::kRightOuter || k == JoinKind::kFullOuter) {
    ur = rr - std::min(rr, m);
  }
  return {ul, ur};
}

TableStatistics CrossStats(const TableStatistics& l, const TableStatistics& r) {
  const size_t out_rows = SatMul(l.LiveRows(), r.LiveRows());
  TableStatistics ans = l.ScaleCardinality(out_rows, /*is_subset=*/false);
  ans.Concat(r.ScaleCardinality(out_rows, /*is_subset=*/false));
  ans.ClearLayoutProofs();
  return ans;
}

const Column* ResolveCol(const Schema& sc, const ColumnName& col) {
  const int off = ResolveColOffset(sc, col);
  return off < 0 ? nullptr : &sc.GetColumn(static_cast<size_t>(off));
}

std::string_view KindLabel(JoinKind k, bool no_keys, bool is_idx,
                           HashJoinMode m) {
  using enum JoinKind;
  static constexpr auto kNames =
      std::to_array<std::pair<JoinKind, std::string_view>>(
          {{kSemi, "Semi Join "},
           {kAnti, "Anti Join "},
           {kNullAwareAnti, "Null-aware Anti Join "},
           {kLeftOuter, "Left Outer Join "},
           {kRightOuter, "Right Outer Join "},
           {kFullOuter, "Full Outer Join "}});
  const auto* const it = std::ranges::find(
      kNames, k, &std::pair<JoinKind, std::string_view>::first);
  if (it != kNames.end()) {
    return it->second;
  }
  return no_keys ? "Cross Join "
                 : (is_idx ? "Index Join "
                           : (m == HashJoinMode::kHybrid ? "Hybrid Hash Join "
                                                         : "Hash Join "));
}

std::string FormatHeader(const ProductPlan& p, std::string_view probe,
                         bool with_df) {
  const bool no_keys = p.LeftKeys().empty() && p.RightKeys().empty();
  std::string s = p.PrefersBatchNestedLoop() ? "Product: Batch " : "Product: ";
  s += KindLabel(p.Kind(), no_keys, p.RightTable() != nullptr,
                 p.GetHashJoinMode());
  if (!no_keys) {
    const auto append = [&](std::string_view tag, const Cols& cols) {
      s += tag;
      for (size_t i = 0; i < cols.size(); ++i) {
        s += (i > 0 ? ", " : "") + cols[i].ToString();
      }
      s += "} ";
    };
    append("left:{", p.LeftKeys());
    append("right:{", p.RightKeys());
  }
  s += probe;
  if (with_df && p.PrefersDynamicFilter()) {
    s += p.DynamicFilterBuildsLeft() ? "dynamic_filter:build=left "
                                     : "dynamic_filter:build=right ";
  }
  s += p.PrefersSemiReduction() ? "semi_reduction " : "";
  return s + " (estimated rows: " + std::to_string(p.EmitRowCount()) + ")";
}

}  // namespace

Schema plan_detail::MakeNullableSchema(const Schema& schema) {
  std::vector<Column> cols;
  cols.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    Column c = schema.GetColumn(i);
    c.SetNotNull(false);
    const Constraint cst = c.GetConstraint();
    if (cst.ctype == Constraint::kNotNull ||
        cst.ctype == Constraint::kPrimaryKey) {
      c = c.WithConstraint(Constraint());
    }
    cols.push_back(std::move(c));
  }
  return Schema(schema.Name(), std::move(cols));
}

Schema plan_detail::BuildJoinOutputSchema(const Schema& left,
                                          const Schema& right, JoinKind kind,
                                          const ColumnName& mark_column,
                                          bool mark_null_aware) {
  if (IsSemiOrAntiJoinKind(kind)) {
    return left;
  }
  if (kind == JoinKind::kMark) {
    return left + Schema("", {MakeMarkColumn(mark_column, mark_null_aware)});
  }
  if (kind == JoinKind::kSingle || kind == JoinKind::kLeftOuter) {
    return left + MakeNullableSchema(right);
  }
  if (kind == JoinKind::kRightOuter) {
    return MakeNullableSchema(left) + right;
  }
  if (kind == JoinKind::kFullOuter) {
    return MakeNullableSchema(left) + MakeNullableSchema(right);
  }
  return left + right;
}

bool SupportsLookupRangeType(ValueType t) {
  return t == ValueType::kInt64 || t == ValueType::kDate;
}
bool IsLowerLookupRange(BinaryOperation op) {
  return op == BinaryOperation::kGreaterThan ||
         op == BinaryOperation::kGreaterThanEquals;
}

std::string ProductPlan::LookupProbeText() const {
  if (!lookup_seek_) {
    return {};
  }
  const auto& lk = *lookup_seek_;
  const auto op_s = [](BinaryOperation op) {
    return std::string(tinylamb::ToString(op));
  };
  std::string text = "probe:{";
  for (size_t i = 0; i < lk.right_columns.size(); ++i) {
    text += i > 0 ? ", " : "";
    const std::string r = lk.right_columns[i].ToString();
    if (!lk.range_position || i != *lk.range_position) {
      text += r;
    } else if (lk.second_range_operation && lk.second_range_left_column) {
      const bool lo_first = IsLowerLookupRange(lk.range_operation);
      const auto& lo_c =
          lo_first ? lk.left_columns[i] : *lk.second_range_left_column;
      const auto& hi_c =
          lo_first ? *lk.second_range_left_column : lk.left_columns[i];
      const auto lo_op =
          lo_first ? lk.range_operation : *lk.second_range_operation;
      const auto hi_op =
          lo_first ? *lk.second_range_operation : lk.range_operation;
      text += lo_c.ToString() + " " + op_s(FlipComparison(lo_op)) + " " + r +
              " " + op_s(hi_op) + " " + hi_c.ToString();
    } else {
      text += lk.left_columns[i].ToString() + " " +
              op_s(FlipComparison(lk.range_operation)) + " " + r;
    }
  }
  return text + "} ";
}

std::optional<LookupSeek> DeriveLookupSeek(const Index& index,
                                           const Schema& right_schema,
                                           const Cols& right_columns,
                                           const Cols& left_columns) {
  if (right_columns.size() != left_columns.size()) {
    return std::nullopt;
  }
  LookupSeek seek;
  for (const slot_t off : index.sc_.key_) {
    if (off >= right_schema.ColumnCount()) {
      break;
    }
    const ColumnName& kc = right_schema.GetColumn(off).Name();
    const auto it = std::ranges::find(right_columns, kc);
    if (it == right_columns.end()) {
      break;
    }
    seek.left_columns.push_back(
        left_columns[static_cast<size_t>(it - right_columns.begin())]);
    seek.right_columns.push_back(kc);
  }
  return seek.right_columns.empty() ? std::nullopt : std::optional(seek);
}

void ProductPlan::DeriveLookupSeek() {
  lookup_seek_ =
      (right_tbl_ != nullptr && right_idx_ != nullptr)
          ? tinylamb::DeriveLookupSeek(*right_idx_, right_tbl_->GetSchema(),
                                       right_cols_, left_cols_)
          : std::nullopt;
}

bool ProductPlan::SetLookupRange(size_t range_key_offset,
                                 ColumnName left_column,
                                 ColumnName right_column,
                                 BinaryOperation operation) {
  if (!lookup_seek_ || right_tbl_ == nullptr || right_idx_ == nullptr ||
      range_key_offset >= right_idx_->sc_.key_.size()) {
    return false;
  }
  auto& lk = *lookup_seek_;
  const bool ext = lk.range_position.has_value();
  if (ext ? (range_key_offset != *lk.range_position ||
             lk.second_range_left_column.has_value())
          : (range_key_offset != lk.right_columns.size())) {
    return false;
  }
  const Schema& phys = right_tbl_->GetSchema();
  const Column* r = ResolveCol(phys, right_column);
  const Column* l = ResolveCol(left_src_->GetSchema(), left_column);
  if (r == nullptr || l == nullptr ||
      r->Name() !=
          phys.GetColumn(right_idx_->sc_.key_[range_key_offset]).Name() ||
      l->Type() != r->Type() || !SupportsLookupRangeType(r->Type()) ||
      l->IsUnsigned() || r->IsUnsigned()) {
    return false;
  }
  if (ext) {
    if (IsLowerLookupRange(operation) ==
        IsLowerLookupRange(lk.range_operation)) {
      return false;
    }
    lk.second_range_left_column = std::move(left_column);
    lk.second_range_operation = operation;
    return true;
  }
  lk.left_columns.push_back(std::move(left_column));
  lk.right_columns.push_back(std::move(right_column));
  lk.range_position = lk.left_columns.size() - 1;
  lk.range_operation = operation;
  return true;
}

TableStatistics plan_detail::JoinedStats(
    const TableStatistics& left, const Schema& left_schema,
    const TableStatistics& right, const Schema& right_schema, JoinKind kind,
    size_t out_rows, const std::vector<ColumnName>& left_keys,
    const std::vector<ColumnName>& right_keys,
    const JoinedStatsOptions& options) {
  using enum JoinKind;
  const bool semi_or_anti = IsSemiOrAnti(kind);
  const bool left_null_padded = kind == kRightOuter || kind == kFullOuter;
  const bool right_null_padded = kind == kLeftOuter || kind == kFullOuter;
  const size_t pad_l =
      left_null_padded
          ? std::min(out_rows,
                     options.unmatched_right.value_or(
                         left.LiveRows() == 0 ? right.LiveRows() : size_t{0}))
          : 0;
  const size_t pad_r =
      right_null_padded
          ? std::min(out_rows,
                     options.unmatched_left.value_or(
                         right.LiveRows() == 0 ? left.LiveRows() : size_t{0}))
          : 0;
  const size_t l_present = out_rows - pad_l;
  const size_t r_present = out_rows - pad_r;

  const bool left_is_subset =
      semi_or_anti || kind == kMark || kind == kSingle ||
      ((kind == kInner || kind == kLeftOuter) && options.right_unique_on_keys);
  const bool right_is_subset =
      (kind == kInner || kind == kRightOuter) && options.left_unique_on_keys;

  // ScaleCardinality drops measurements when scaling an empty ANALYZE to
  // positive rows. Don't restore the old zero norms or use those originals
  // to cap the opposite key's NDV or its origin sample.
  const bool left_usable = HasUsableMeasuredColumns(left);
  const bool right_usable = HasUsableMeasuredColumns(right);
  const TableStatistics l_scaled =
      left.ScaleCardinality(l_present, left_is_subset);
  std::vector<ColumnStats> lcols;
  lcols.reserve(l_scaled.Columns());
  for (size_t i = 0; i < l_scaled.Columns(); ++i) {
    ColumnStats c = l_scaled.Column(i);
    const ColumnStats& orig = left.Column(i);
    const bool keep_norms = left_usable && left_is_subset &&
                            (orig.NormsExactUpper() || orig.LinfExactUpper());
    c.ClearLayoutProofs();
    if (keep_norms) {
      c.SetNormsV9(orig.DegreeL1Norm(), orig.DegreeL2Norm(),
                   orig.DegreeL4Norm(), orig.DegreeLinfNorm(),
                   orig.DegreeL2Est(), orig.NormsExactUpper(),
                   orig.LinfExactUpper());
    }
    lcols.push_back(std::move(c));
  }

  std::vector<ColumnStats> rcols;
  if (!semi_or_anti && kind != kMark) {
    const TableStatistics r_scaled =
        right.ScaleCardinality(r_present, right_is_subset);
    rcols.reserve(r_scaled.Columns());
    for (size_t i = 0; i < r_scaled.Columns(); ++i) {
      ColumnStats c = r_scaled.Column(i);
      const ColumnStats& orig = right.Column(i);
      const bool keep_norms = right_usable && right_is_subset &&
                              (orig.NormsExactUpper() || orig.LinfExactUpper());
      c.ClearLayoutProofs();
      if (keep_norms) {
        c.SetNormsV9(orig.DegreeL1Norm(), orig.DegreeL2Norm(),
                     orig.DegreeL4Norm(), orig.DegreeLinfNorm(),
                     orig.DegreeL2Est(), orig.NormsExactUpper(),
                     orig.LinfExactUpper());
      }
      rcols.push_back(std::move(c));
    }
  } else if (kind == kMark) {
    // Emit one unmeasured INT64(bool) mark column to match the L+1 schema.
    rcols.emplace_back(ValueType::kInt64);
  }

  const bool refine_left =
      kind == kInner || kind == kSemi || kind == kRightOuter;
  const bool refine_right =
      !semi_or_anti && kind != kMark && (kind == kInner || kind == kLeftOuter);
  const size_t nkeys = std::min(left_keys.size(), right_keys.size());
  for (size_t k = 0; k < nkeys && (refine_left || refine_right); ++k) {
    const int loff = ResolveColOffset(left_schema, left_keys[k]);
    const int roff = ResolveColOffset(right_schema, right_keys[k]);
    const bool has_l = loff >= 0 && static_cast<size_t>(loff) < lcols.size();
    const bool has_r = roff >= 0 && static_cast<size_t>(roff) < right.Columns();
    const bool ns = options.key_null_safe != nullptr &&
                    k < options.key_null_safe->size() &&
                    (*options.key_null_safe)[k];
    const ColumnStats* orig_l =
        has_l ? &left.Column(static_cast<size_t>(loff)) : nullptr;
    const ColumnStats* orig_r =
        has_r ? &right.Column(static_cast<size_t>(roff)) : nullptr;
    const bool both_measured = left_usable && right_usable &&
                               orig_l != nullptr && orig_r != nullptr &&
                               orig_l->IsMeasured() && orig_r->IsMeasured();
    const bool same_domain =
        both_measured && orig_l->Type() == orig_r->Type() &&
        orig_l->Type() != ValueType::kNull &&
        orig_l->Type() != ValueType::kArray &&
        orig_l->Type() != ValueType::kStruct &&
        orig_l->CollationId() == orig_r->CollationId() &&
        (orig_l->Type() != ValueType::kInt64 ||
         left_schema.GetColumn(static_cast<size_t>(loff)).IsUnsigned() ==
             right_schema.GetColumn(static_cast<size_t>(roff)).IsUnsigned());

    std::optional<Value> lo_bound, hi_bound;
    bool bounds_valid = false;
    if (same_domain) {
      const Collation coll = CollationOf(orig_l->CollationId());
      const auto lmin = ExtractBoundary(orig_l->LowestValues(), coll, false);
      const auto rmin = ExtractBoundary(orig_r->LowestValues(), coll, false);
      const auto lmax = ExtractBoundary(orig_l->HighestValues(), coll, true);
      const auto rmax = ExtractBoundary(orig_r->HighestValues(), coll, true);
      if (lmin && rmin) {
        lo_bound = CompareUnderCollation(*lmin, *rmin, coll) >= 0 ? lmin : rmin;
      } else {
        lo_bound = lmin ? lmin : rmin;
      }
      if (lmax && rmax) {
        hi_bound = CompareUnderCollation(*lmax, *rmax, coll) <= 0 ? lmax : rmax;
      } else {
        hi_bound = lmax ? lmax : rmax;
      }
      bounds_valid = !lo_bound || !hi_bound ||
                     CompareUnderCollation(*lo_bound, *hi_bound, coll) <= 0;
    }

    const auto refine_col = [&](ColumnStats& dst, size_t present_rows) {
      if (!dst.IsMeasured()) {
        return;
      }
      size_t nn = dst.NonNullCount();
      size_t nulls = dst.NullCount();
      if (!ns) {
        nulls = 0;
        nn = present_rows;
      }
      size_t ndv = dst.Distinct();
      if (both_measured) {
        const size_t cap = std::min(orig_l->Distinct(), orig_r->Distinct());
        ndv = std::min(ndv, cap);
        if (nn > 0 && ndv == 0 && cap > 0) {
          ndv = 1;
        }
      }
      dst.SetCounts(nn, nulls, nn == 0 ? 0 : std::min(ndv, nn));
      dst.SetHll(nullptr);
      if (same_domain && (lo_bound.has_value() || hi_bound.has_value())) {
        dst.ClipToRange(lo_bound, true, hi_bound, true);
        if (bounds_valid && dst.NonNullCount() > 0 &&
            (dst.LowestValues().empty() || dst.HighestValues().empty()) &&
            dst.Histogram().empty() && dst.MostCommonValues().empty()) {
          std::vector<ValueFrequency> lo_vec = dst.LowestValues();
          std::vector<ValueFrequency> hi_vec = dst.HighestValues();
          // FromRawParts resets dist_scale_ to 1.0; when no histogram/MCV
          // survived to renormalize a scaled boundary, keep it value-only.
          if (dst.DistScale() != 1.0) {
            for (ValueFrequency& vf : lo_vec) {
              vf.count = 0;
            }
            for (ValueFrequency& vf : hi_vec) {
              vf.count = 0;
            }
          }
          // count == 0 marks a value-only synthetic bound with unknown
          // frequency (Stats v8); EstimateEqualImpl skips it instead of 1.
          if (lo_vec.empty() && lo_bound.has_value()) {
            lo_vec.push_back(ValueFrequency{.value = *lo_bound, .count = 0});
          }
          if (hi_vec.empty() && hi_bound.has_value()) {
            hi_vec.push_back(ValueFrequency{.value = *hi_bound, .count = 0});
          }
          const double l1 = dst.DegreeL1Norm();
          const double l2 = dst.DegreeL2Norm();
          const double l4 = dst.DegreeL4Norm();
          const double linf = dst.DegreeLinfNorm();
          const double l2_est = dst.DegreeL2Est();
          const bool exact_u = dst.NormsExactUpper();
          const bool linf_u = dst.LinfExactUpper();
          const uint16_t orig_grp = dst.OriginGroup();
          const uint16_t orig_col = dst.OriginColumn();
          const bool orig_pad = dst.OriginNullPadded();
          auto orig_smp = dst.OriginSample();
          auto vstats = dst.VectorStats();
          dst = ColumnStats::FromRawParts(
              dst.Type(), dst.NonNullCount(), dst.NullCount(), dst.Distinct(),
              {}, std::move(lo_vec), std::move(hi_vec), {}, 0.0, l2, linf,
              dst.AvgWidthBytes(), dst.CollationId(), exact_u,
              /*is_measured=*/true, /*is_non_decreasing=*/false,
              dst.BaseDomainNdv(), nullptr, dst.HasTruncatedValues());
          dst.SetNormsV9(l1, l2, l4, linf, l2_est, exact_u, linf_u);
          dst.SetOrigin(orig_grp, orig_col, std::move(orig_smp), orig_pad);
          if (vstats.has_value()) {
            dst.SetVectorStats(std::move(vstats));
          }
        }
      }
    };

    if (refine_left && has_l) {
      refine_col(lcols[static_cast<size_t>(loff)], l_present);
    }
    if (refine_right && has_r && static_cast<size_t>(roff) < rcols.size()) {
      refine_col(rcols[static_cast<size_t>(roff)], r_present);
    }
  }

  const auto add_null_pad = [out_rows](std::vector<ColumnStats>& cols,
                                       size_t pad) {
    if (pad == 0) {
      return;
    }
    for (ColumnStats& c : cols) {
      if (!c.IsMeasured()) {
        continue;
      }
      const size_t nulls = std::min(out_rows, SatAdd(c.NullCount(), pad));
      const size_t nn = std::min(c.NonNullCount(), out_rows - nulls);
      c.SetCounts(nn, nulls, c.Distinct());
    }
  };
  add_null_pad(lcols, pad_l);
  if (kind != kMark) {
    add_null_pad(rcols, pad_r);
  }
  if (!semi_or_anti && kind != kMark) {
    TableStatistics::AssignDisjointOrigins(left, &lcols, pad_l > 0, right,
                                           &rcols, pad_r > 0);
  }
  // When an inner/semi equi-join strictly shrinks a key's NDV, record the
  // reduced effective population on that key's origin sample so multi-column
  // NDV over the remaining attributes of that relation scales down via Yao.
  if (left_usable && right_usable && (refine_left || refine_right)) {
    auto shrink_origin_sample = [&](std::vector<ColumnStats>* cols, uint16_t og,
                                    size_t orig_ndv, size_t cap_ndv) {
      if (og == 0 || orig_ndv == 0 || cap_ndv >= orig_ndv) {
        return;
      }
      const double ratio =
          static_cast<double>(cap_ndv) / static_cast<double>(orig_ndv);
      std::shared_ptr<const OriginTableSample> updated;
      const OriginTableSample* prev_ptr = nullptr;
      for (ColumnStats& c : *cols) {
        if (c.OriginGroup() != og) {
          continue;
        }
        const auto& cur = c.OriginSample();
        if (cur == nullptr || cur->row_count == 0) {
          continue;
        }
        if (cur.get() != prev_ptr) {
          prev_ptr = cur.get();
          const size_t base_eff =
              cur->effective_rows > 0 ? cur->effective_rows : cur->row_count;
          const double scaled_d = static_cast<double>(base_eff) * ratio;
          // Clamp to >= 1 because effective_rows == 0 means "use row_count".
          const size_t next_eff =
              scaled_d <= 1.0
                  ? size_t{1}
                  : std::min(base_eff,
                             static_cast<size_t>(std::floor(scaled_d + 0.5)));
          if (next_eff < base_eff) {
            auto copy = std::make_shared<OriginTableSample>(*cur);
            copy->effective_rows = next_eff;
            updated = std::move(copy);
          } else {
            updated = cur;
          }
        }
        if (updated != nullptr && updated.get() != cur.get()) {
          c.SetOrigin(c.OriginGroup(), c.OriginColumn(), updated,
                      c.OriginNullPadded());
        }
      }
    };
    for (size_t k = 0; k < nkeys; ++k) {
      const int loff = ResolveColOffset(left_schema, left_keys[k]);
      const int roff = ResolveColOffset(right_schema, right_keys[k]);
      if (loff < 0 || static_cast<size_t>(loff) >= left.Columns() || roff < 0 ||
          static_cast<size_t>(roff) >= right.Columns()) {
        continue;
      }
      const ColumnStats& ol = left.Column(static_cast<size_t>(loff));
      const ColumnStats& or_ = right.Column(static_cast<size_t>(roff));
      if (!ol.IsMeasured() || !or_.IsMeasured()) {
        continue;
      }
      const size_t cap = std::min(ol.Distinct(), or_.Distinct());
      if (refine_left && static_cast<size_t>(loff) < lcols.size()) {
        shrink_origin_sample(&lcols,
                             lcols[static_cast<size_t>(loff)].OriginGroup(),
                             ol.Distinct(), cap);
      }
      if (refine_right && static_cast<size_t>(roff) < rcols.size()) {
        shrink_origin_sample(&rcols,
                             rcols[static_cast<size_t>(roff)].OriginGroup(),
                             or_.Distinct(), cap);
      }
    }
  }

  const bool out_measured =
      semi_or_anti
          ? left_usable
          : (left.Columns() == 0
                 ? right_usable
                 : (right.Columns() == 0 ? left_usable
                                         : (left_usable && right_usable)));
  const size_t l_count = lcols.size();
  const size_t r_count = rcols.size();
  std::vector<ColumnStats> out_cols;
  out_cols.reserve(l_count + r_count);
  out_cols.insert(out_cols.end(), std::make_move_iterator(lcols.begin()),
                  std::make_move_iterator(lcols.end()));
  out_cols.insert(out_cols.end(), std::make_move_iterator(rcols.begin()),
                  std::make_move_iterator(rcols.end()));

  // Propagate functional dependencies across joins (matching
  // `FreeJoinPlan::BuildFreeJoinStats`). On a null-supplying outer/single side,
  // inserting all-NULL padded rows preserves an FD `X -> Y` only when it is
  // exact and every determinant column is strictly non-null (so `(NULL, ...)`
  // cannot collide with an existing `(NULL, y)` row where `y != NULL`).
  std::vector<stats::FunctionalDependencyStat> merged_fds;
  const auto append_side_fds = [&](const TableStatistics& side,
                                   const Schema& side_schema, size_t side_count,
                                   size_t offset, bool null_supplying) {
    const auto* src_fds = side.FunctionalDeps();
    if (src_fds == nullptr || src_fds->empty()) {
      return;
    }
    for (const auto& fd : *src_fds) {
      if (fd.determinant_cols.empty() || fd.dependent_col >= side_count) {
        continue;
      }
      if (null_supplying && (!fd.exact_full_scan || !(fd.degree >= 1.0))) {
        continue;
      }
      bool ok = true;
      stats::FunctionalDependencyStat remapped;
      remapped.dependent_col = fd.dependent_col + offset;
      remapped.degree = fd.degree;
      remapped.support_rows = fd.support_rows;
      remapped.exact_full_scan = fd.exact_full_scan;
      remapped.determinant_cols.reserve(fd.determinant_cols.size());
      for (const size_t d : fd.determinant_cols) {
        if (d >= side_count) {
          ok = false;
          break;
        }
        if (null_supplying &&
            (d >= side_schema.ColumnCount() ||
             !side_schema.GetColumn(d).IsNotNull() || d >= side.Columns() ||
             !side.Column(d).IsMeasured() || side.Column(d).NullCount() > 0)) {
          ok = false;
          break;
        }
        remapped.determinant_cols.push_back(d + offset);
      }
      if (ok) {
        merged_fds.push_back(std::move(remapped));
      }
    }
  };
  const bool left_null_supplying = kind == kRightOuter || kind == kFullOuter;
  const bool right_null_supplying =
      kind == kLeftOuter || kind == kFullOuter || kind == kSingle;
  append_side_fds(left, left_schema, l_count, /*offset=*/0,
                  left_null_supplying);
  if (!semi_or_anti && kind != kMark) {
    append_side_fds(right, right_schema, r_count, /*offset=*/l_count,
                    right_null_supplying);
  }
  if (kind == kInner) {
    auto add_eq_fd = [&](size_t det, size_t dep) {
      const bool exists = std::ranges::any_of(merged_fds, [&](const auto& fd) {
        return fd.determinant_cols.size() == 1 &&
               fd.determinant_cols[0] == det && fd.dependent_col == dep &&
               fd.degree >= 1.0;
      });
      if (!exists) {
        stats::FunctionalDependencyStat fd;
        fd.determinant_cols = {det};
        fd.dependent_col = dep;
        fd.degree = 1.0;
        fd.support_rows = out_rows;
        fd.exact_full_scan = true;
        merged_fds.push_back(std::move(fd));
      }
    };
    for (size_t k = 0; k < nkeys; ++k) {
      const int loff = ResolveColOffset(left_schema, left_keys[k]);
      const int roff = ResolveColOffset(right_schema, right_keys[k]);
      if (loff < 0 || static_cast<size_t>(loff) >= l_count || roff < 0 ||
          static_cast<size_t>(roff) >= r_count ||
          static_cast<size_t>(loff) >= left_schema.ColumnCount() ||
          static_cast<size_t>(roff) >= right_schema.ColumnCount()) {
        continue;
      }
      const Column& lc = left_schema.GetColumn(static_cast<size_t>(loff));
      const Column& rc = right_schema.GetColumn(static_cast<size_t>(roff));
      if (lc.Type() == rc.Type() && lc.Type() != ValueType::kNull &&
          lc.Type() != ValueType::kArray && lc.Type() != ValueType::kStruct &&
          lc.GetCollation() == rc.GetCollation() &&
          lc.IsBool() == rc.IsBool() &&
          (lc.Type() != ValueType::kInt64 ||
           lc.IsUnsigned() == rc.IsUnsigned())) {
        const size_t li = static_cast<size_t>(loff);
        const size_t ri = l_count + static_cast<size_t>(roff);
        add_eq_fd(li, ri);
        add_eq_fd(ri, li);
      }
    }
  }
  std::shared_ptr<const std::vector<stats::FunctionalDependencyStat>> out_fds;
  if (!merged_fds.empty()) {
    out_fds = std::make_shared<std::vector<stats::FunctionalDependencyStat>>(
        std::move(merged_fds));
  }

  TableStatistics ans(Schema("", {}));
  ans.Assign(out_rows, std::move(out_cols), /*layout_generation=*/0,
             out_measured, /*row_sample=*/nullptr, std::move(out_fds));
  return ans;
}

void ProductPlan::SetJoinNotes(std::vector<bool> key_null_safe,
                               Expression residual_note) {
  key_null_safe_ = std::move(key_null_safe);
  residual_note_ = std::move(residual_note);
  if (left_src_ == nullptr ||
      !std::ranges::any_of(key_null_safe_, [](bool b) { return b; })) {
    return;
  }
  if (right_idx_ != nullptr && right_tbl_ != nullptr && right_unique_on_keys_) {
    right_unique_on_keys_ = IndexKeysCovered(
        *right_idx_, right_tbl_->GetSchema(), right_cols_, &key_null_safe_);
  }
  std::scoped_lock lock(stats_mu_);
  stats_.reset();
}

void ProductPlan::SetMarkMetadata(ColumnName mark_column,
                                  bool mark_null_aware) {
  mark_column_ = std::move(mark_column);
  mark_null_aware_ = mark_null_aware;
  if (kind_ == JoinKind::kMark && left_src_ != nullptr) {
    output_schema_ = BuildJoinOutputSchema(
        left_src_->GetSchema(), right_src_ ? right_src_->GetSchema() : Schema(),
        kind_, mark_column_, mark_null_aware_);
    std::scoped_lock lock(stats_mu_);
    stats_.reset();
  }
}

void ProductPlan::ApplyJoinCardinality(size_t out_rows,
                                       std::optional<size_t> unmatched_left,
                                       std::optional<size_t> unmatched_right,
                                       bool left_unique_on_keys,
                                       bool right_unique_on_keys) {
  unmatched_left_ = unmatched_left;
  unmatched_right_ = unmatched_right;
  left_unique_on_keys_ = left_unique_on_keys;
  right_unique_on_keys_ = right_unique_on_keys;
  if (left_src_ == nullptr) {
    return;
  }
  if (IsMarkOrSingleJoinKind(kind_)) {
    out_rows = std::min(out_rows, left_src_->EmitRowCount());
  }
  const bool first_ns = !key_null_safe_.empty() && key_null_safe_[0];
  if (kind_ == JoinKind::kNullAwareAnti && right_src_ != nullptr &&
      right_cols_.size() == 1 && right_src_->EmitRowCount() > 0 && !first_ns &&
      !residual_note_) {
    const int roff = right_src_->GetSchema().Offset(right_cols_[0]);
    const TableStatistics& rst = right_src_->GetStats();
    if (roff >= 0 && static_cast<size_t>(roff) < rst.Columns() &&
        rst.Column(static_cast<size_t>(roff)).IsMeasured() &&
        rst.Column(static_cast<size_t>(roff)).NullCount() > 0) {
      out_rows = 0;
    } else if (left_cols_.size() == 1) {
      // Non-empty RHS rejects every NULL LHS key in `x NOT IN (SELECT y ...)`.
      const int loff = left_src_->GetSchema().Offset(left_cols_[0]);
      const TableStatistics& lst = left_src_->GetStats();
      if (loff >= 0 && static_cast<size_t>(loff) < lst.Columns()) {
        const ColumnStats& lcs = lst.Column(static_cast<size_t>(loff));
        const double l_tot = static_cast<double>(lcs.NonNullCount()) +
                             static_cast<double>(lcs.NullCount());
        if (lcs.IsMeasured() && lcs.NullCount() > 0 && l_tot > 0.0) {
          const size_t lr = left_src_->EmitRowCount();
          const double nn_d = static_cast<double>(lr) *
                              (static_cast<double>(lcs.NonNullCount()) / l_tot);
          const size_t l_nn = nn_d >= static_cast<double>(lr)
                                  ? lr
                                  : static_cast<size_t>(std::floor(nn_d + 0.5));
          out_rows = std::min(out_rows, l_nn);
        }
      }
    }
  }
  out_rows_ = out_rows;
  use_cross_stats_ = false;
  std::scoped_lock lock(stats_mu_);
  stats_.reset();
}

TableStatistics ProductPlan::ComputeStats() const {
  if (use_cross_stats_ && right_src_ != nullptr) {
    return CrossStats(left_src_->GetStats(), right_src_->GetStats());
  }
  const plan_detail::JoinedStatsOptions opts{
      .key_null_safe = key_null_safe_.empty() ? nullptr : &key_null_safe_,
      .unmatched_left = unmatched_left_,
      .unmatched_right = unmatched_right_,
      .left_unique_on_keys = left_unique_on_keys_,
      .right_unique_on_keys = right_unique_on_keys_,
  };
  if (right_src_ != nullptr) {
    return plan_detail::JoinedStats(
        left_src_->GetStats(), left_src_->GetSchema(), right_src_->GetStats(),
        right_src_->GetSchema(), kind_, out_rows_, left_cols_, right_cols_,
        opts);
  }
  if (right_tbl_ != nullptr && right_ts_ != nullptr) {
    return plan_detail::JoinedStats(left_src_->GetStats(),
                                    left_src_->GetSchema(), *right_ts_,
                                    right_tbl_->GetSchema(), kind_, out_rows_,
                                    left_cols_, right_cols_, opts);
  }
  TableStatistics empty(Schema("", {}));
  empty.Assign(out_rows_, {}, /*layout_generation=*/0, false);
  return empty;
}

const TableStatistics& ProductPlan::GetStats() const {
  std::scoped_lock lock(stats_mu_);
  if (!stats_.has_value()) {
    stats_.emplace(ComputeStats());
  }
  return *stats_;
}

size_t EstimatedJoinRowCount(JoinKind kind, size_t left_rows, size_t right_rows,
                             OptSize match_rows, OptSize left_matched_rows,
                             OptSize right_matched_rows) {
  using enum JoinKind;
  if (kind == kMark || kind == kSingle) {
    return left_rows;
  }
  const size_t m = match_rows.value_or(SatMul(left_rows, right_rows));
  auto expected_left_matched = [&](size_t pairs) -> size_t {
    if (left_rows == 0 || pairs == 0) {
      return 0;
    }
    const double lambda =
        static_cast<double>(pairs) / static_cast<double>(left_rows);
    const double p_match = -std::expm1(-lambda);
    const auto est = static_cast<size_t>(
        std::llround(static_cast<double>(left_rows) * p_match));
    return std::clamp<size_t>(est, 1, left_rows);
  };
  if (kind == kSemi) {
    if (left_matched_rows.has_value()) {
      return std::min(left_rows, *left_matched_rows);
    }
    return match_rows.has_value() ? expected_left_matched(*match_rows)
                                  : std::min(left_rows, m);
  }
  if (kind == kLeftOuter) {
    if (left_matched_rows.has_value()) {
      const size_t ul = left_rows - std::min(left_rows, *left_matched_rows);
      return std::max(left_rows, SatAdd(m, ul));
    }
    return std::max(left_rows, m);
  }
  if (kind == kRightOuter) {
    if (right_matched_rows.has_value()) {
      const size_t ur = right_rows - std::min(right_rows, *right_matched_rows);
      return std::max(right_rows, SatAdd(m, ur));
    }
    return std::max(right_rows, m);
  }
  if (kind == kAnti || kind == kNullAwareAnti) {
    if (left_matched_rows.has_value()) {
      return left_rows - std::min(left_rows, *left_matched_rows);
    }
    if (!match_rows.has_value()) {
      return left_rows;
    }
    // Fallback when callers supply only raw pair counts (no domain stats).
    return left_rows - expected_left_matched(*match_rows);
  }
  if (kind == kFullOuter) {
    const size_t ul =
        left_rows - std::min(left_rows, left_matched_rows.value_or(m));
    const size_t ur =
        right_rows - std::min(right_rows, right_matched_rows.value_or(m));
    return SatAdd(m, SatAdd(ul, ur));
  }
  return m;
}

ProductPlan::ProductPlan(Plan left_src, Cols left_cols, Plan right_src,
                         Cols right_cols)
    : ProductPlan(std::move(left_src), std::move(left_cols),
                  std::move(right_src), std::move(right_cols),
                  HashJoinMode::kInMemory, JoinKind::kInner, std::nullopt) {}

ProductPlan::ProductPlan(Plan left_src, Cols left_cols, Plan right_src,
                         Cols right_cols, HashJoinMode hash_mode,
                         OptSize estimated_rows)
    : ProductPlan(std::move(left_src), std::move(left_cols),
                  std::move(right_src), std::move(right_cols), hash_mode,
                  JoinKind::kInner, estimated_rows) {}

ProductPlan::ProductPlan(Plan left_src, Cols left_cols, Plan right_src,
                         Cols right_cols, HashJoinMode hash_mode, JoinKind kind,
                         OptSize estimated_rows)
    : left_src_(std::move(left_src)),
      right_src_(std::move(right_src)),
      left_cols_(std::move(left_cols)),
      right_cols_(std::move(right_cols)),
      right_tbl_(nullptr),
      right_idx_(nullptr),
      right_ts_(nullptr),
      hash_mode_(hash_mode),
      kind_(kind),
      output_schema_(BuildJoinOutputSchema(left_src_->GetSchema(),
                                           right_src_->GetSchema(), kind_,
                                           mark_column_, mark_null_aware_)) {
  const size_t lr = left_src_->EmitRowCount();
  const size_t rr = right_src_->EmitRowCount();
  std::tie(unmatched_left_, unmatched_right_) =
      DefaultUnmatchedRows(kind_, lr, rr, estimated_rows);
  bool naa_zero = false;
  std::optional<size_t> naa_lhs_nn_cap;
  if (kind_ == JoinKind::kNullAwareAnti && rr > 0 && right_cols_.size() == 1) {
    const int roff = right_src_->GetSchema().Offset(right_cols_[0]);
    const TableStatistics& rst = right_src_->GetStats();
    if (roff >= 0 && static_cast<size_t>(roff) < rst.Columns() &&
        rst.Column(static_cast<size_t>(roff)).IsMeasured() &&
        rst.Column(static_cast<size_t>(roff)).NullCount() > 0) {
      naa_zero = true;
    } else if (left_cols_.size() == 1) {
      const int loff = left_src_->GetSchema().Offset(left_cols_[0]);
      const TableStatistics& lst = left_src_->GetStats();
      if (loff >= 0 && static_cast<size_t>(loff) < lst.Columns()) {
        const ColumnStats& lcs = lst.Column(static_cast<size_t>(loff));
        const double l_tot = static_cast<double>(lcs.NonNullCount()) +
                             static_cast<double>(lcs.NullCount());
        if (lcs.IsMeasured() && lcs.NullCount() > 0 && l_tot > 0.0) {
          const double nn_d = static_cast<double>(lr) *
                              (static_cast<double>(lcs.NonNullCount()) / l_tot);
          naa_lhs_nn_cap = nn_d >= static_cast<double>(lr)
                               ? lr
                               : static_cast<size_t>(std::floor(nn_d + 0.5));
        }
      }
    }
  }
  out_rows_ =
      naa_zero ? 0 : EstimatedJoinRowCount(kind_, lr, rr, estimated_rows);
  if (naa_lhs_nn_cap.has_value()) {
    out_rows_ = std::min(out_rows_, *naa_lhs_nn_cap);
  }
  unmeasured_rows_ = UnmeasuredRows();
}

ProductPlan::ProductPlan(Plan left_src, Cols left_cols, Plan right_src,
                         Cols right_cols, JoinKind kind, OptSize estimated_rows)
    : ProductPlan(std::move(left_src), std::move(left_cols),
                  std::move(right_src), std::move(right_cols),
                  HashJoinMode::kInMemory, kind, estimated_rows) {}

bool IsSemiJoinKind(JoinKind k) { return k == JoinKind::kSemi; }
bool IsAntiJoinKind(JoinKind k) { return k == JoinKind::kAnti; }
bool IsNullAwareAntiJoinKind(JoinKind k) {
  return k == JoinKind::kNullAwareAnti;
}
bool IsLeftOuterJoinKind(JoinKind k) { return k == JoinKind::kLeftOuter; }
bool IsRightOuterJoinKind(JoinKind k) { return k == JoinKind::kRightOuter; }
bool IsFullOuterJoinKind(JoinKind k) { return k == JoinKind::kFullOuter; }
JoinKind SemiJoinKind() { return JoinKind::kSemi; }
JoinKind AntiJoinKind() { return JoinKind::kAnti; }
JoinKind NullAwareAntiJoinKind() { return JoinKind::kNullAwareAnti; }
JoinKind LeftOuterJoinKind() { return JoinKind::kLeftOuter; }
JoinKind RightOuterJoinKind() { return JoinKind::kRightOuter; }
JoinKind FullOuterJoinKind() { return JoinKind::kFullOuter; }

double JoinKeyDomainEstimate(const Plan& plan, const ColumnName& column) {
  const int off = plan ? plan->GetSchema().Offset(column) : -1;
  if (off < 0 || static_cast<size_t>(off) >= plan->GetStats().Columns()) {
    return 0.0;
  }
  return static_cast<double>(
      plan->GetStats().Column(static_cast<size_t>(off)).Distinct());
}

double JoinKeyDomainEstimate(const Plan& plan, const Cols& columns) {
  if (!plan || columns.empty() || plan->GetStats().Rows() == 0) {
    return 0.0;
  }
  const auto rows = static_cast<double>(plan->GetStats().Rows());
  double dom = 1.0;
  for (const ColumnName& c : columns) {
    const double comp = JoinKeyDomainEstimate(plan, c);
    if (comp < 1.0) {
      return 0.0;
    }
    if (dom >= rows / comp) {
      return rows;
    }
    dom *= comp;
  }
  return dom;
}

double SemiReductionKeptRows(double probe_rows, double build_rows,
                             double probe_domain, double build_domain) {
  const double d = probe_domain >= 1.0 ? probe_domain : probe_rows;
  return build_domain >= 1.0 ? build_rows * std::min(1.0, d / build_domain)
                             : std::min(build_rows, d);
}

bool SemiReductionIsProfitable(double probe_rows, double build_rows,
                               double probe_domain, double build_domain) {
  const double kept =
      SemiReductionKeptRows(probe_rows, build_rows, probe_domain, build_domain);
  return probe_rows >= 1.0 && build_rows > probe_rows &&
         kept * 2.0 <= build_rows && (build_rows - kept) >= 64.0;
}

bool SemiReductionProfitable(const Plan& probe, const Cols& probe_keys,
                             const Plan& build, const Cols& build_keys) {
  if (!probe || !build) return false;
  // Selectivity estimates can round a derived input down to zero. Cost
  // one probe row in that case. The runtime domain still uses actual keys.
  size_t rows = probe->EmitRowCount();
  if (!rows && !probe->ScanSource() && probe->AccessRowCount()) rows = 1;
  return SemiReductionIsProfitable(static_cast<double>(rows),
                                   static_cast<double>(build->EmitRowCount()),
                                   JoinKeyDomainEstimate(probe, probe_keys),
                                   JoinKeyDomainEstimate(build, build_keys));
}

ProductPlan::ProductPlan(const Plan& left_src, Cols left_cols,
                         const Table& right_tbl, const Index& idx,
                         Cols right_cols, const TableStatistics& right_ts,
                         OptSize estimated_rows)
    : ProductPlan(left_src, std::move(left_cols), right_tbl, idx,
                  std::move(right_cols), right_ts,
                  left_src->GetSchema() + right_tbl.GetSchema(),
                  estimated_rows) {}

ProductPlan::ProductPlan(Plan left_src, Cols left_cols, const Table& right_tbl,
                         const Index& idx, Cols right_cols,
                         const TableStatistics& right_ts,
                         Schema declared_output, OptSize estimated_rows,
                         JoinKind kind)
    : left_src_(std::move(left_src)),
      left_cols_(std::move(left_cols)),
      right_cols_(std::move(right_cols)),
      right_tbl_(&right_tbl),
      right_idx_(&idx),
      right_ts_(&right_ts),
      hash_mode_(HashJoinMode::kInMemory),
      kind_(kind),
      right_unique_on_keys_(
          IndexKeysCovered(idx, right_tbl.GetSchema(), right_cols_)),
      output_schema_(std::move(declared_output)),
      out_rows_(EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                      right_ts_->LiveRows(), estimated_rows)) {
  DeriveLookupSeek();
}

ProductPlan::ProductPlan(Plan left_src, Plan right_src)
    : ProductPlan(std::move(left_src), std::move(right_src), JoinKind::kInner,
                  std::nullopt) {}

ProductPlan::ProductPlan(Plan left_src, Plan right_src, JoinKind kind,
                         OptSize estimated_rows)
    : left_src_(std::move(left_src)),
      right_src_(std::move(right_src)),
      right_tbl_(nullptr),
      right_idx_(nullptr),
      right_ts_(nullptr),
      hash_mode_(HashJoinMode::kInMemory),
      kind_(kind),
      output_schema_(BuildJoinOutputSchema(left_src_->GetSchema(),
                                           right_src_->GetSchema(), kind_,
                                           mark_column_, mark_null_aware_)) {
  const size_t lr = left_src_->EmitRowCount();
  const size_t rr = right_src_->EmitRowCount();
  if (IsOuter(kind) || IsSemiOrAnti(kind) || IsMarkOrSingleJoinKind(kind) ||
      estimated_rows.has_value()) {
    std::tie(unmatched_left_, unmatched_right_) =
        DefaultUnmatchedRows(kind_, lr, rr, estimated_rows);
    out_rows_ = EstimatedJoinRowCount(kind_, lr, rr, estimated_rows);
  } else {
    use_cross_stats_ = true;
    out_rows_ = SatMul(lr, rr);
  }
  unmeasured_rows_ = UnmeasuredRows();
}

const Schema& ProductPlan::GetSchema() const { return output_schema_; }
size_t ProductPlan::EmitRowCount() const { return out_rows_; }

size_t ProductPlan::AccessRowCount() const {
  if (left_cols_.empty() && right_cols_.empty()) {
    return SatAdd(left_src_->AccessRowCount(),
                  SatAdd(size_t{1}, SatMul(left_src_->EmitRowCount(),
                                           right_src_->AccessRowCount())));
  }
  if (right_tbl_ != nullptr) {
    return SatMul(left_src_->AccessRowCount(), size_t{3});
  }
  const size_t base =
      SatAdd(left_src_->AccessRowCount(), right_src_->AccessRowCount());
  if (hash_mode_ == HashJoinMode::kHybrid) {
    return SatAdd(base, base / 2);
  }
  const size_t cap = cost_model::CapHashJoinMemoryBudgetBytes(
      0, QueryMemoryBudget::Global().Limit());
  const size_t bytes =
      SatMul(right_src_->EmitRowCount(), kHashJoinRowBytesEstimate);
  return (cap > 0 && bytes >= cap) ? SatMul(base, 1000) : base;
}

bool ProductPlan::HasExplicitBuildSide() const noexcept {
  return ForcesRightBuild(kind_, right_tbl_, left_cols_.empty()) ||
         dynamic_filter_ || prefer_build_left_;
}

bool ProductPlan::HasPinnedBuildSide() const noexcept {
  return ForcesRightBuild(kind_, right_tbl_, left_cols_.empty()) ||
         prefer_build_left_;
}

// Keep this cost hint separate from cardinality. A parent must not price a
// join of unmeasured inputs as a free, empty build. Compute it bottom-up so
// comparing orientations never walks the candidate subtree again.
size_t plan_detail::EstimateUnmeasuredTableRows(const Table& tbl) {
  if (const uint64_t cr = tbl.BackingColumnarRowCount(); cr > 0) {
    return static_cast<size_t>(
        std::min<uint64_t>(cr, std::numeric_limits<size_t>::max()));
  }
  if (const auto dir = tbl.GetCleanPageDirectory();
      dir != nullptr && !dir->page_ids.empty()) {
    return SatMul(dir->page_ids.size(), size_t{64});
  }
  // LayoutGeneration includes a per-incarnation seed, not a row count.
  return tbl.FirstPageId() != tbl.LastPageId() ? 128 : 1;
}

size_t ProductPlan::UnmeasuredRows() const {
  if (!right_src_ || out_rows_ > 0 ||
      (left_src_->EmitRowCount() && right_src_->EmitRowCount())) {
    return 0;
  }
  const auto is_unmeas_zero = [](const Plan& side) {
    if (side->EmitRowCount() != 0) {
      return false;
    }
    if (side->NodeKind() == PlanKind::kProduct &&
        static_cast<const ProductPlan&>(*side).unmeasured_rows_ > 0) {
      return true;
    }
    return StatsUnmeasured(side->GetStats());
  };
  const bool l_zero = left_src_->EmitRowCount() == 0;
  const bool r_zero = right_src_->EmitRowCount() == 0;
  const bool l_unmeas = is_unmeas_zero(left_src_);
  const bool r_unmeas = is_unmeas_zero(right_src_);
  if (!l_unmeas && !r_unmeas) {
    return 0;
  }
  const bool l_meas_empty = l_zero && !l_unmeas;
  const bool r_meas_empty = r_zero && !r_unmeas;
  if (kind_ == JoinKind::kInner || kind_ == JoinKind::kSemi) {
    if (l_meas_empty || r_meas_empty) {
      return 0;
    }
  } else if (IsSemiOrAnti(kind_) || kind_ == JoinKind::kLeftOuter ||
             IsMarkOrSingleJoinKind(kind_)) {
    if (l_meas_empty) {
      return 0;
    }
  } else if (kind_ == JoinKind::kRightOuter) {
    if (r_meas_empty) {
      return 0;
    }
  }
  const size_t left = BuildRows(left_src_);
  if (IsSemiOrAnti(kind_) || IsMarkOrSingleJoinKind(kind_)) {
    return left;
  }
  const size_t right = BuildRows(right_src_);
  if (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kRightOuter ||
      kind_ == JoinKind::kFullOuter) {
    return std::max(left, right);
  }
  if (!left || !right) {
    return 0;
  }
  return left_cols_.empty() ? SatMul(left, right) : std::max(left, right);
}

size_t ProductPlan::BuildRows(const Plan& side) {
  if (!side) {
    return 0;
  }
  size_t rows = side->EmitRowCount();
  if (rows == 0) {
    if (side->NodeKind() == PlanKind::kProduct)
      return static_cast<const ProductPlan&>(*side).unmeasured_rows_;
    const Table* tbl = side->ScanSource();
    if (tbl == nullptr || !StatsUnmeasured(side->GetStats())) {
      return 0;
    }
    rows = plan_detail::EstimateUnmeasuredTableRows(*tbl);
  }
  return rows;
}

bool ProductPlan::CanBuildLeftForExistence() const noexcept {
  // A left build scans every matching pair. A residual may fail or have
  // effects after the first match would have ended a left probe. Semi
  // reduction may also drop unmatched build rows and collapse duplicates,
  // which is only sound when the build contributes no output rows.
  // Two-valued kMark (EXISTS) preserves every left row in build_matched and
  // emits 1/0 during unmatched-build drain.
  const bool kind_ok = kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti ||
                       (kind_ == JoinKind::kMark && !mark_null_aware_);
  return kind_ok && !right_tbl_ && !left_cols_.empty() && !residual_note_ &&
         !semi_reduction_;
}

bool ProductPlan::BuildLeft() const noexcept {
  if (prefer_build_left_ && CanBuildLeftForExistence()) return true;
  if (ForcesRightBuild(kind_, right_tbl_, left_cols_.empty())) return false;
  if (dynamic_filter_) return dynamic_filter_build_left_;
  auto weight = [&](const Plan& side, std::optional<size_t> rows_hint) {
    const size_t rows = rows_hint.value_or(BuildRows(side));
    const size_t rb = plan_detail::EstimatePlanRowBytes(
        side->GetSchema(), &side->GetStats(), /*floor_bytes=*/1);
    return SatMul(rows, rb);
  };
  const auto left = weight(left_src_, left_build_rows_hint_);
  const auto right = weight(right_src_, right_build_rows_hint_);
  if (left != right) return left < right;
  // With equal projected footprints and no statistics, prefer the cheaper
  // source scan before the probe can start. Keep the usual right tie-break
  // for measured inputs and for equal source widths.
  const auto* l = left_src_->ScanSource();
  const auto* r = right_src_->ScanSource();
  return l && r && StatsUnmeasured(left_src_->GetStats()) &&
         StatsUnmeasured(right_src_->GetStats()) &&
         l->GetSchema().ColumnCount() < r->GetSchema().ColumnCount();
}

bool ProductPlan::PreservesLeftOrder() const noexcept {
  return left_src_ != nullptr && right_tbl_ != nullptr &&
         right_idx_ != nullptr && lookup_seek_.has_value() &&
         !left_cols_.empty() && left_cols_.size() == right_cols_.size() &&
         !batch_nested_loop_ &&
         (kind_ == JoinKind::kInner || kind_ == JoinKind::kLeftOuter ||
          kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti) &&
         !std::ranges::any_of(key_null_safe_, [](bool b) { return b; });
}

bool ProductPlan::IsOrderedBy(const Exprs& expressions,
                              const Bools& ascending) const {
  return IsOrderedBy(expressions, ascending, {});
}

bool ProductPlan::IsOrderedBy(const Exprs& expressions, const Bools& ascending,
                              const OptBools& nulls_first) const {
  if (!PreservesLeftOrder() || expressions.empty() ||
      expressions.size() != ascending.size()) {
    return false;
  }
  const Schema& lsc = left_src_->GetSchema();
  const size_t lcols = lsc.ColumnCount();
  const bool has_right_output =
      kind_ == JoinKind::kInner || kind_ == JoinKind::kLeftOuter;
  for (const Expression& expr : expressions) {
    if (!expr) {
      return false;
    }
    for (const ColumnName& col : expr->TouchedColumns()) {
      if (lsc.Offset(col) < 0) {
        return false;
      }
      if (has_right_output) {
        for (size_t ri = lcols; ri < output_schema_.ColumnCount(); ++ri) {
          const ColumnName& rcol = output_schema_.GetColumn(ri).Name();
          const bool collides =
              col.schema.empty() ? IdentifierEquals(rcol.name, col.name)
                                 : (IdentifierEquals(rcol.schema, col.schema) &&
                                    IdentifierEquals(rcol.name, col.name));
          if (collides) {
            return false;
          }
        }
      }
    }
  }
  return left_src_->IsOrderedBy(expressions, ascending, nulls_first);
}

void ProductPlan::Dump(std::ostream& o, int indent) const {
  const auto pad = static_cast<size_t>(std::max(indent, 0));
  o << Indent(pad) << FormatHeader(*this, LookupProbeText(), false) << "\n";
  DumpChild(o, *left_src_, indent + 2);
  o << "\n";
  if (right_tbl_ == nullptr) {
    DumpChild(o, *right_src_, indent + 2);
  } else {
    o << Indent(pad + 2);
    right_idx_->Dump(o);
  }
}

std::string ProductPlan::ToString() const {
  return FormatHeader(*this, LookupProbeText(), true);
}

bool ProductPlan::ContainsParameterSlots() const {
  return left_src_->ContainsParameterSlots() ||
         (right_src_ && right_src_->ContainsParameterSlots()) ||
         ContainsParameterSlot(residual_note_) ||
         std::ranges::any_of(safe_key_guards_, [](const JoinSafeKeyGuard& g) {
           return ContainsParameterSlot(g.orig_side_expr);
         });
}

bool ProductPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                        size_t* cursor, Exprs* slots) {
  if (!left_src_->InstallParameterSlots(parameters, cursor, slots) ||
      (right_src_ &&
       !right_src_->InstallParameterSlots(parameters, cursor, slots)) ||
      !CollectParameterSlots(&residual_note_, slots)) {
    return false;
  }
  for (auto& g : safe_key_guards_) {
    if (!CollectParameterSlots(&g.orig_side_expr, slots)) {
      return false;
    }
  }
  return true;
}

}  // namespace tinylamb
