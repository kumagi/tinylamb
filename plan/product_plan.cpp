/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "plan/product_plan.hpp"

#include <algorithm>
#include <array>
#include <limits>
#include <ostream>
#include <string_view>

#include "common/join_kind.hpp"
#include "common/memory_budget.hpp"
#include "executor/detail/hash_join_mode.hpp"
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
using plan_detail::SatAdd;
using plan_detail::SatMul;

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

size_t EstimatedJoinRowCount(JoinKind kind, size_t left_rows, size_t right_rows,
                             OptSize match_rows) {
  using enum JoinKind;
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
    return match_rows.has_value() ? expected_left_matched(*match_rows)
                                  : std::min(left_rows, m);
  }
  if (kind == kLeftOuter || kind == kRightOuter) {
    return std::max(kind == kLeftOuter ? left_rows : right_rows, m);
  }
  if (kind == kAnti || kind == kNullAwareAnti) {
    if (!match_rows.has_value()) {
      return left_rows;
    }
    // Use Poisson at-least-one-match probability so duplicates on the right
    // side do not collapse anti-join estimates to 0.
    return left_rows - expected_left_matched(*match_rows);
  }
  return kind == kFullOuter
             ? SatAdd(m, SatAdd(left_rows - std::min(left_rows, m),
                                right_rows - std::min(right_rows, m)))
             : m;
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
      output_schema_(IsSemiOrAnti(kind_)
                         ? left_src_->GetSchema()
                         : left_src_->GetSchema() + right_src_->GetSchema()),
      stats_(JoinStats(
          left_src_->GetStats(), right_src_->GetStats(), kind_,
          [&]() -> size_t {
            if (kind_ == JoinKind::kNullAwareAnti && right_cols_.size() == 1) {
              const int roff = right_src_->GetSchema().Offset(right_cols_[0]);
              const TableStatistics& rst = right_src_->GetStats();
              if (roff >= 0 && static_cast<size_t>(roff) < rst.Columns() &&
                  rst.Column(static_cast<size_t>(roff)).NullCount() > 0) {
                return 0;
              }
            }
            return EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                         right_src_->EmitRowCount(),
                                         estimated_rows);
          }())) {}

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
                         Schema declared_output, OptSize estimated_rows)
    : left_src_(std::move(left_src)),
      left_cols_(std::move(left_cols)),
      right_cols_(std::move(right_cols)),
      right_tbl_(&right_tbl),
      right_idx_(&idx),
      right_ts_(&right_ts),
      hash_mode_(HashJoinMode::kInMemory),
      output_schema_(std::move(declared_output)),
      stats_(
          JoinStats(left_src_->GetStats(), *right_ts_, kind_,
                    EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                          right_ts_->Rows(), estimated_rows))) {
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
      output_schema_(IsSemiOrAnti(kind)
                         ? left_src_->GetSchema()
                         : left_src_->GetSchema() + right_src_->GetSchema()),
      stats_((IsOuter(kind) || IsSemiOrAnti(kind) || estimated_rows.has_value())
                 ? JoinStats(
                       left_src_->GetStats(), right_src_->GetStats(), kind_,
                       EstimatedJoinRowCount(kind_, left_src_->EmitRowCount(),
                                             right_src_->EmitRowCount(),
                                             estimated_rows))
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
         dynamic_filter_ || prefer_build_left_;
}

// Keep this cost hint separate from cardinality. A parent must not price a
// join of unmeasured inputs as a free, empty build. Compute it bottom-up so
// comparing orientations never walks the candidate subtree again.
size_t ProductPlan::UnmeasuredRows() const {
  if (!right_src_ || !StatsUnmeasured(stats_) ||
      (left_src_->EmitRowCount() && right_src_->EmitRowCount()))
    return 0;
  const size_t left = BuildRows(left_src_);
  if (IsSemiOrAnti(kind_)) return left;
  const size_t right = BuildRows(right_src_);
  if (!left || !right) return 0;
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
    if (const uint64_t cr = tbl->BackingColumnarRowCount(); cr > 0) {
      rows = static_cast<size_t>(cr);
    } else if (const auto dir = tbl->GetCleanPageDirectory();
               dir != nullptr && !dir->page_ids.empty()) {
      rows = SatMul(dir->page_ids.size(), size_t{64});
    } else {
      // LayoutGeneration includes a per-incarnation seed, not a row count.
      rows = tbl->FirstPageId() != tbl->LastPageId() ? 128 : 1;
    }
  }
  return rows;
}

bool ProductPlan::CanBuildLeftForExistence() const noexcept {
  // A left build scans every matching pair. A residual may fail or have
  // effects after the first match would have ended a left probe. Semi
  // reduction may also drop unmatched build rows and collapse duplicates,
  // which is only sound when the build contributes no output rows.
  return (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti) &&
         !right_tbl_ && !left_cols_.empty() && !residual_note_ &&
         !semi_reduction_;
}

bool ProductPlan::BuildLeft() const noexcept {
  if (prefer_build_left_ && CanBuildLeftForExistence()) return true;
  if (ForcesRightBuild(kind_, right_tbl_, left_cols_.empty())) return false;
  if (dynamic_filter_) return dynamic_filter_build_left_;
  auto estimated_row_bytes = [](const Plan& side) -> size_t {
    const Schema& sc = side->GetSchema();
    const TableStatistics& st = side->GetStats();
    size_t bytes = 16;  // Hash table entry overhead.
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      if (i < st.Columns() && st.Column(i).AvgWidthBytes() > 0.0) {
        bytes = SatAdd(bytes,
                       std::max<size_t>(1, static_cast<size_t>(std::llround(
                                               st.Column(i).AvgWidthBytes()))));
        continue;
      }
      switch (sc.GetColumn(i).Type()) {
        case ValueType::kInt64:
        case ValueType::kDouble:
        case ValueType::kDate:
          bytes = SatAdd(bytes, size_t{8});
          break;
        case ValueType::kVarChar:
        case ValueType::kBytes:
          bytes = SatAdd(bytes, size_t{24});
          break;
        default:
          bytes = SatAdd(bytes, size_t{16});
          break;
      }
    }
    return std::max<size_t>(1, bytes);
  };
  auto weight = [&](const Plan& side) {
    return SatMul(BuildRows(side), estimated_row_bytes(side));
  };
  const auto left = weight(left_src_);
  const auto right = weight(right_src_);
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

bool ProductPlan::IsOrderedBy(const Exprs& /*expressions*/,
                              const Bools& /*ascending*/) const {
  return false;
}
bool ProductPlan::IsOrderedBy(const Exprs& /*expressions*/,
                              const Bools& /*ascending*/,
                              const OptBools& /*nulls_first*/) const {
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

bool ProductPlan::InstallParameterSlots(const std::vector<Value>& parameters,
                                        size_t* cursor, Exprs* slots) {
  return left_src_->InstallParameterSlots(parameters, cursor, slots) &&
         (!right_src_ ||
          right_src_->InstallParameterSlots(parameters, cursor, slots)) &&
         CollectParameterSlots(&residual_note_, slots);
}

}  // namespace tinylamb
