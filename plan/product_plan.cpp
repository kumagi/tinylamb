/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/product_plan.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <ostream>
#include <string_view>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "executor/hash_join_mode.hpp"
#include "expression/parameter_slot.hpp"
#include "index/index.hpp"
#include "table/table.hpp"

namespace tinylamb {
namespace {

using Cols = std::vector<ColumnName>;
using Exprs = std::vector<Expression>;
using Bools = std::vector<bool>;
using OptBools = std::vector<std::optional<bool>>;
using OptSize = std::optional<size_t>;

bool IsSemiOrAnti(JoinKind k) {
  return k == JoinKind::kSemi || k == JoinKind::kAnti ||
         k == JoinKind::kNullAwareAnti;
}
bool IsOuter(JoinKind k) {
  return k == JoinKind::kLeftOuter || k == JoinKind::kRightOuter ||
         k == JoinKind::kFullOuter;
}
bool ForcesRightBuild(JoinKind k, const Table* rtbl, bool no_keys) {
  return IsSemiOrAnti(k) || k == JoinKind::kMark || k == JoinKind::kSingle ||
         rtbl != nullptr || no_keys;
}
size_t SatMul(size_t a, size_t b) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  return (a == 0 || b == 0) ? 0 : (a > kMax / b ? kMax : a * b);
}
size_t SatAdd(size_t a, size_t b) {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  return a > kMax - b ? kMax : a + b;
}

bool StatsUnmeasured(const TableStatistics& st) {
  if (st.Rows() > 0 || st.LayoutGeneration() != 0) {
    return false;
  }
  for (size_t i = 0; i < st.Columns(); ++i) {
    if (!st.Column(i).Unmeasured()) {
      return false;
    }
  }
  return true;
}

size_t BuildWeight(const Plan& side) {
  if (!side) {
    return 0;
  }
  size_t rows = side->EmitRowCount();
  if (rows == 0) {
    const Table* tbl = side->ScanSource();
    if (tbl == nullptr || !StatsUnmeasured(side->GetStats())) {
      return 0;
    }
    if (const uint64_t cr = tbl->BackingColumnarRowCount(); cr > 0) {
      rows = static_cast<size_t>(cr);
    } else if (const auto dir = tbl->GetCleanPageDirectory();
               dir != nullptr && !dir->page_ids.empty()) {
      rows = dir->page_ids.size() * 64;
    } else if (const uint64_t g = tbl->LayoutGeneration(); g > 0) {
      rows = static_cast<size_t>(std::max<uint64_t>(1, g / 2));
    } else {
      rows = tbl->FirstPageId() != tbl->LastPageId() ? 128 : 1;
    }
  }
  return SatMul(rows, std::max<size_t>(1, side->GetSchema().ColumnCount()));
}

TableStatistics CrossStats(const TableStatistics& l, const TableStatistics& r) {
  TableStatistics ans(l * r.Rows());
  ans.Concat(r * l.Rows());
  return ans;
}

TableStatistics JoinStats(const TableStatistics& l, const TableStatistics& r,
                          JoinKind k, size_t rows) {
  TableStatistics ans = l.ScaleCardinality(rows);
  if (!IsSemiOrAnti(k)) {
    ans.Concat(r.ScaleCardinality(rows));
  }
  return ans;
}

const Column* ResolveCol(const Schema& sc, const ColumnName& col) {
  const int q = col.schema.empty() ? -1 : sc.Offset(col);
  const int off = q >= 0 ? q : sc.Offset(ColumnName("", col.name));
  return off < 0 ? nullptr : &sc.GetColumn(static_cast<size_t>(off));
}

BinaryOperation FlipOp(BinaryOperation op) {
  using enum BinaryOperation;
  return op == kLessThan
             ? kGreaterThan
             : (op == kLessThanEquals
                    ? kGreaterThanEquals
                    : (op == kGreaterThan
                           ? kLessThan
                           : (op == kGreaterThanEquals ? kLessThanEquals
                                                       : op)));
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
  const auto it = std::ranges::find(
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
      text += lo_c.ToString() + " " + op_s(FlipOp(lo_op)) + " " + r + " " +
              op_s(hi_op) + " " + hi_c.ToString();
    } else {
      text += lk.left_columns[i].ToString() + " " +
              op_s(FlipOp(lk.range_operation)) + " " + r;
    }
  }
  return text + "} ";
}

std::optional<LookupSeek> DeriveLookupSeek(const Index& idx, const Schema& rsc,
                                           const Cols& rcols,
                                           const Cols& lcols) {
  if (rcols.size() != lcols.size()) {
    return std::nullopt;
  }
  LookupSeek seek;
  for (const slot_t off : idx.sc_.key_) {
    if (off >= rsc.ColumnCount()) {
      break;
    }
    const ColumnName& kc = rsc.GetColumn(off).Name();
    const auto it = std::ranges::find(rcols, kc);
    if (it == rcols.end()) {
      break;
    }
    seek.left_columns.push_back(lcols[static_cast<size_t>(it - rcols.begin())]);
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

bool ProductPlan::SetLookupRange(size_t off, ColumnName lcol, ColumnName rcol,
                                 BinaryOperation op) {
  if (!lookup_seek_ || right_tbl_ == nullptr || right_idx_ == nullptr ||
      off >= right_idx_->sc_.key_.size()) {
    return false;
  }
  auto& lk = *lookup_seek_;
  const bool ext = lk.range_position.has_value();
  if (ext ? (off != *lk.range_position ||
             lk.second_range_left_column.has_value())
          : (off != lk.right_columns.size())) {
    return false;
  }
  const Schema& phys = right_tbl_->GetSchema();
  const Column* r = ResolveCol(phys, rcol);
  const Column* l = ResolveCol(left_src_->GetSchema(), lcol);
  if (r == nullptr || l == nullptr ||
      r->Name() != phys.GetColumn(right_idx_->sc_.key_[off]).Name() ||
      l->Type() != r->Type() || !SupportsLookupRangeType(r->Type()) ||
      l->IsUnsigned() || r->IsUnsigned()) {
    return false;
  }
  if (ext) {
    if (IsLowerLookupRange(op) == IsLowerLookupRange(lk.range_operation)) {
      return false;
    }
    lk.second_range_left_column = std::move(lcol);
    lk.second_range_operation = op;
    return true;
  }
  lk.left_columns.push_back(std::move(lcol));
  lk.right_columns.push_back(std::move(rcol));
  lk.range_position = lk.left_columns.size() - 1;
  lk.range_operation = op;
  return true;
}

size_t EstimatedJoinRowCount(JoinKind k, size_t l, size_t r, OptSize m_opt) {
  using enum JoinKind;
  const size_t m = m_opt.value_or(SatMul(l, r));
  if (k == kSemi || k == kLeftOuter || k == kRightOuter) {
    return k == kSemi ? std::min(l, m) : std::max(k == kLeftOuter ? l : r, m);
  }
  if (k == kAnti || k == kNullAwareAnti) {
    return l;
  }
  return k == kFullOuter
             ? SatAdd(m, SatAdd(l - std::min(l, m), r - std::min(r, m)))
             : m;
}

ProductPlan::ProductPlan(Plan l, Cols lc, Plan r, Cols rc)
    : ProductPlan(std::move(l), std::move(lc), std::move(r), std::move(rc),
                  HashJoinMode::kInMemory, JoinKind::kInner, std::nullopt) {}

ProductPlan::ProductPlan(Plan l, Cols lc, Plan r, Cols rc, HashJoinMode m,
                         OptSize est)
    : ProductPlan(std::move(l), std::move(lc), std::move(r), std::move(rc), m,
                  JoinKind::kInner, est) {}

ProductPlan::ProductPlan(Plan l, Cols lc, Plan r, Cols rc, HashJoinMode m,
                         JoinKind k, OptSize est)
    : left_src_(std::move(l)),
      right_src_(std::move(r)),
      left_cols_(std::move(lc)),
      right_cols_(std::move(rc)),
      right_tbl_(nullptr),
      right_idx_(nullptr),
      right_ts_(nullptr),
      hash_mode_(m),
      kind_(k),
      output_schema_(IsSemiOrAnti(kind_)
                         ? left_src_->GetSchema()
                         : left_src_->GetSchema() + right_src_->GetSchema()),
      stats_(
          JoinStats(left_src_->GetStats(), right_src_->GetStats(), kind_,
                    EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                          right_src_->EmitRowCount(), est))) {}

ProductPlan::ProductPlan(Plan l, Cols lc, Plan r, Cols rc, JoinKind k,
                         OptSize est)
    : ProductPlan(std::move(l), std::move(lc), std::move(r), std::move(rc),
                  HashJoinMode::kInMemory, k, est) {}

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

double JoinKeyDomainEstimate(const Plan& plan, const ColumnName& col) {
  const int off = plan ? plan->GetSchema().Offset(col) : -1;
  if (off < 0 || static_cast<size_t>(off) >= plan->GetStats().Columns()) {
    return 0.0;
  }
  return static_cast<double>(
      plan->GetStats().Column(static_cast<size_t>(off)).Distinct());
}

double JoinKeyDomainEstimate(const Plan& plan, const Cols& cols) {
  if (!plan || cols.empty() || plan->GetStats().Rows() == 0) {
    return 0.0;
  }
  const auto rows = static_cast<double>(plan->GetStats().Rows());
  double dom = 1.0;
  for (const ColumnName& c : cols) {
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

double SemiReductionKeptRows(double pr, double br, double pd, double bd) {
  const double d = pd >= 1.0 ? pd : pr;
  return bd >= 1.0 ? br * std::min(1.0, d / bd) : std::min(br, d);
}

bool SemiReductionIsProfitable(double pr, double br, double pd, double bd) {
  const double kept = SemiReductionKeptRows(pr, br, pd, bd);
  return pr >= 1.0 && br > pr && kept * 2.0 <= br && (br - kept) >= 64.0;
}

bool SemiReductionProfitable(const Plan& probe, const Cols& pk,
                             const Plan& build, const Cols& bk) {
  return probe && build &&
         SemiReductionIsProfitable(static_cast<double>(probe->EmitRowCount()),
                                   static_cast<double>(build->EmitRowCount()),
                                   JoinKeyDomainEstimate(probe, pk),
                                   JoinKeyDomainEstimate(build, bk));
}

ProductPlan::ProductPlan(Plan l, Cols lc, const Table& rtbl, const Index& idx,
                         Cols rc, const TableStatistics& rts, OptSize est)
    : ProductPlan(l, std::move(lc), rtbl, idx, std::move(rc), rts,
                  l->GetSchema() + rtbl.GetSchema(), est) {}

ProductPlan::ProductPlan(Plan l, Cols lc, const Table& rtbl, const Index& idx,
                         Cols rc, const TableStatistics& rts, Schema out_sc,
                         OptSize est)
    : left_src_(std::move(l)),
      left_cols_(std::move(lc)),
      right_cols_(std::move(rc)),
      right_tbl_(&rtbl),
      right_idx_(&idx),
      right_ts_(&rts),
      hash_mode_(HashJoinMode::kInMemory),
      output_schema_(std::move(out_sc)),
      stats_(JoinStats(left_src_->GetStats(), *right_ts_, kind_,
                       EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                             right_ts_->Rows(), est))) {
  DeriveLookupSeek();
}

ProductPlan::ProductPlan(Plan l, Plan r)
    : ProductPlan(std::move(l), std::move(r), JoinKind::kInner, std::nullopt) {}

ProductPlan::ProductPlan(Plan l, Plan r, JoinKind k, OptSize est)
    : left_src_(std::move(l)),
      right_src_(std::move(r)),
      right_tbl_(nullptr),
      right_idx_(nullptr),
      right_ts_(nullptr),
      hash_mode_(HashJoinMode::kInMemory),
      kind_(k),
      output_schema_(IsSemiOrAnti(k)
                         ? left_src_->GetSchema()
                         : left_src_->GetSchema() + right_src_->GetSchema()),
      stats_((IsOuter(k) || IsSemiOrAnti(k) || est.has_value())
                 ? JoinStats(
                       left_src_->GetStats(), right_src_->GetStats(), kind_,
                       EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                             right_src_->EmitRowCount(), est))
                 : CrossStats(left_src_->GetStats(), right_src_->GetStats())) {}

const Schema& ProductPlan::GetSchema() const { return output_schema_; }
size_t ProductPlan::EmitRowCount() const { return stats_.Rows(); }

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
  const size_t lim = QueryMemoryBudget::Global().Limit();
  const size_t bytes =
      SatMul(right_src_->EmitRowCount(), kHashJoinRowBytesEstimate);
  return (lim > 0 && bytes >= lim / 4) ? SatMul(base, 1000) : base;
}

bool ProductPlan::HasExplicitBuildSide() const noexcept {
  return ForcesRightBuild(kind_, right_tbl_, left_cols_.empty()) ||
         dynamic_filter_;
}

bool ProductPlan::BuildLeft() const noexcept {
  return !ForcesRightBuild(kind_, right_tbl_, left_cols_.empty()) &&
         (dynamic_filter_ ? dynamic_filter_build_left_
                          : BuildWeight(left_src_) < BuildWeight(right_src_));
}

bool ProductPlan::IsOrderedBy(const Exprs&, const Bools&) const {
  return false;
}
bool ProductPlan::IsOrderedBy(const Exprs&, const Bools&,
                              const OptBools&) const {
  return false;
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
         ContainsParameterSlot(residual_note_);
}

bool ProductPlan::InstallParameterSlots(const std::vector<Value>& params,
                                        size_t* cursor, Exprs* slots) {
  return left_src_->InstallParameterSlots(params, cursor, slots) &&
         (!right_src_ ||
          right_src_->InstallParameterSlots(params, cursor, slots)) &&
         CollectParameterSlots(&residual_note_, slots);
}

}  // namespace tinylamb
