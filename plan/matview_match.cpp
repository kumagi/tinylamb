/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "plan/matview_match.hpp"

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/cost_model.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/sarg_set.hpp"
#include "expression/unary_expression.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/output_statistics.hpp"
#include "plan/projection_plan.hpp"
#include "plan/selection_plan.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

using cascades::GroupId;
using cascades::LogicalExpression;
using cascades::LogicalOperator;
using cascades::Memo;
using cascades::RuleContext;
using plan_ir::MatViewAggOutput;
using plan_ir::MatViewCandidate;

constexpr size_t kMaxSpjgTables = 8;
constexpr size_t kMaxBijectionTries = 64;

bool IsSupportedSpjgAgg(const AggregateExpression& agg) {
  if (agg.Distinct() || agg.NeedsGroupContext() || agg.HasWhereFilter() ||
      agg.HasInnerGroupBy() || agg.GetPartialMode() != PartialAggMode::kNone ||
      agg.IgnoreNulls() || agg.RespectNulls()) {
    return false;
  }
  switch (agg.GetType()) {
    case AggregationType::kSum:
    case AggregationType::kCount:
    case AggregationType::kMin:
    case AggregationType::kMax:
      return true;
    default:
      return false;
  }
}

// AVG(x) is derivable from the MV's SUM(x) and COUNT(x) under the same
// modifier restrictions as the directly stored aggregates.
bool IsSupportedSpjgAvg(const AggregateExpression& agg) {
  return agg.GetType() == AggregationType::kAvg && !agg.Distinct() &&
         !agg.NeedsGroupContext() && !agg.HasWhereFilter() &&
         !agg.HasInnerGroupBy() &&
         agg.GetPartialMode() == PartialAggMode::kNone && !agg.IgnoreNulls() &&
         !agg.RespectNulls() && agg.Child() &&
         !(agg.Child()->Type() == TypeTag::kColumnValue &&
           agg.Child()->AsColumnValue().GetColumnName().name == "*");
}

bool IsStarArg(const Expression& child) {
  return !child || (child->Type() == TypeTag::kColumnValue &&
                    child->AsColumnValue().GetColumnName().name == "*");
}

void SplitConjuncts(const Expression& expr, std::vector<Expression>* out) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TypeTag::kBinaryExp &&
      expr->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    SplitConjuncts(expr->AsBinaryExpression().Left(), out);
    SplitConjuncts(expr->AsBinaryExpression().Right(), out);
    return;
  }
  out->push_back(expr);
}

Expression FoldAnd(const std::vector<Expression>& conj) {
  if (conj.empty()) {
    return {};
  }
  Expression acc = conj[0];
  for (size_t i = 1; i < conj.size(); ++i) {
    acc = BinaryExpressionExp(std::move(acc), BinaryOperation::kAnd, conj[i]);
  }
  return acc;
}

bool IsConstTrueExpr(const Expression& e) {
  if (!e || e->Type() != TypeTag::kConstantValue || ContainsParameterSlot(e)) {
    return false;
  }
  const Value& v = e->AsConstantValue().GetValue();
  return !v.IsNull() && v.type == ValueType::kInt64 && !v.IsUnsigned() &&
         v.value.int_value != 0;
}

std::string CanonicalColKey(const ColumnName& col) {
  return AsciiToLower(col.schema) + "." + AsciiToLower(col.name);
}

std::optional<ColumnName> ResolveColRef(
    const ColumnName& raw,
    const std::vector<std::pair<std::string, std::string>>& tables,
    const RuleContext& rctx) {
  if (raw.name.empty() || raw.name == "*") {
    return std::nullopt;
  }
  if (!raw.schema.empty()) {
    const std::string low_s = AsciiToLower(raw.schema);
    for (const auto& [alias, phys] : tables) {
      (void)phys;
      if (AsciiToLower(alias) == low_s) {
        return ColumnName(low_s, AsciiToLower(raw.name));
      }
    }
    return std::nullopt;
  }
  std::optional<ColumnName> hit;
  for (const auto& [alias, phys] : tables) {
    (void)phys;
    const auto it = rctx.tables.find(alias);
    if (it == rctx.tables.end() || it->second == nullptr) {
      continue;
    }
    if (it->second->GetSchema().Offset(ColumnName("", raw.name)) >= 0) {
      if (hit.has_value()) {
        return std::nullopt;
      }
      hit = ColumnName(AsciiToLower(alias), AsciiToLower(raw.name));
    }
  }
  return hit;
}

const Column* LookupColumnMeta(
    const ColumnName& canon,
    const std::vector<std::pair<std::string, std::string>>& tables,
    const RuleContext& rctx) {
  for (const auto& [alias, phys] : tables) {
    (void)phys;
    if (AsciiToLower(alias) != canon.schema) {
      continue;
    }
    const auto it = rctx.tables.find(alias);
    if (it == rctx.tables.end() || it->second == nullptr) {
      return nullptr;
    }
    const Schema& sc = it->second->GetSchema();
    const int off = sc.Offset(ColumnName("", canon.name));
    if (off >= 0 && static_cast<size_t>(off) < sc.ColumnCount()) {
      return &sc.GetColumn(static_cast<size_t>(off));
    }
  }
  return nullptr;
}

bool ColumnsCompatible(const Column* a, const Column* b) {
  return a != nullptr && b != nullptr && a->Type() == b->Type() &&
         a->IsUnsigned() == b->IsUnsigned() && a->IsBool() == b->IsBool() &&
         a->GetCollation() == b->GetCollation() &&
         a->NumericPrecision() == b->NumericPrecision() &&
         a->NumericScale() == b->NumericScale();
}

std::optional<std::pair<ColumnName, ColumnName>> ExtractColEq(
    const Expression& expr,
    const std::vector<std::pair<std::string, std::string>>& tables,
    const RuleContext& rctx, bool check_meta) {
  if (!expr || expr->Type() != TypeTag::kBinaryExp ||
      expr->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
    return std::nullopt;
  }
  const auto& bin = expr->AsBinaryExpression();
  if (!bin.Left() || !bin.Right() ||
      bin.Left()->Type() != TypeTag::kColumnValue ||
      bin.Right()->Type() != TypeTag::kColumnValue) {
    return std::nullopt;
  }
  auto lc =
      ResolveColRef(bin.Left()->AsColumnValue().GetColumnName(), tables, rctx);
  auto rc =
      ResolveColRef(bin.Right()->AsColumnValue().GetColumnName(), tables, rctx);
  if (!lc.has_value() || !rc.has_value() || *lc == *rc) {
    return std::nullopt;
  }
  if (check_meta) {
    const Column* lm = LookupColumnMeta(*lc, tables, rctx);
    const Column* rm = LookupColumnMeta(*rc, tables, rctx);
    if (!ColumnsCompatible(lm, rm) ||
        lm->GetCollation() != static_cast<uint8_t>(Collation::kNone) ||
        lm->Type() == ValueType::kDouble) {
      return std::nullopt;
    }
  }
  return std::pair<ColumnName, ColumnName>{*lc, *rc};
}

class UnionFind {
 public:
  size_t Id(const std::string& key) {
    const auto [it, ins] = ids_.emplace(key, parent_.size());
    if (ins) {
      parent_.push_back(it->second);
    }
    return it->second;
  }
  void Unite(const std::string& a, const std::string& b) {
    const size_t ra = Find(Id(a));
    const size_t rb = Find(Id(b));
    if (ra != rb) {
      parent_[rb] = ra;
    }
  }
  bool Connected(const std::string& a, const std::string& b) {
    const auto ita = ids_.find(a);
    const auto itb = ids_.find(b);
    if (ita == ids_.end() || itb == ids_.end()) {
      return a == b;
    }
    return Find(ita->second) == Find(itb->second);
  }
  std::vector<std::string> ClassMembers(const std::string& a) {
    const auto ita = ids_.find(a);
    if (ita == ids_.end()) {
      return {a};
    }
    const size_t r = Find(ita->second);
    std::vector<std::string> out;
    for (const auto& [k, id] : ids_) {
      if (Find(id) == r) {
        out.push_back(k);
      }
    }
    return out;
  }

 private:
  size_t Find(size_t x) {
    while (parent_[x] != x) {
      parent_[x] = parent_[parent_[x]];
      x = parent_[x];
    }
    return x;
  }
  std::unordered_map<std::string, size_t> ids_;
  std::vector<size_t> parent_;
};

std::string MapAlias(
    const std::string& mv_alias,
    const std::unordered_map<std::string, std::string>& mv_to_q) {
  const auto it = mv_to_q.find(AsciiToLower(mv_alias));
  return it != mv_to_q.end() ? it->second : AsciiToLower(mv_alias);
}

Expression RewriteExprCols(
    const Expression& expr,
    const std::function<std::optional<Expression>(const ColumnName&)>& map_col,
    bool* ok) {
  if (!expr || !*ok) {
    return expr;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    auto repl = map_col(expr->AsColumnValue().GetColumnName());
    if (!repl.has_value()) {
      *ok = false;
      return expr;
    }
    return *repl;
  }
  std::vector<Expression> kids = ExpressionChildren(expr);
  bool changed = false;
  for (Expression& k : kids) {
    Expression nk = RewriteExprCols(k, map_col, ok);
    if (!*ok) {
      return expr;
    }
    if (nk != k) {
      k = std::move(nk);
      changed = true;
    }
  }
  return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
}

std::optional<std::string> ExprNormKey(const Expression& expr) {
  if (!expr || ContainsParameterSlot(expr)) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    return "C(" + CanonicalColKey(expr->AsColumnValue().GetColumnName()) + ")";
  }
  if (expr->Type() == TypeTag::kConstantValue) {
    const Value& v = expr->AsConstantValue().GetValue();
    if (v.IsNull()) {
      return "K(NULL:" + std::to_string(static_cast<int>(v.type)) + ":" +
             std::to_string(static_cast<int>(v.Collation())) + ")";
    }
    if (v.type == ValueType::kDouble && std::isnan(v.value.double_value)) {
      return std::nullopt;
    }
    return "K(" + std::to_string(static_cast<int>(v.type)) + ":" +
           std::to_string(static_cast<int>(v.Collation())) + ":" +
           expr->ToString() + ")";
  }
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& b = expr->AsBinaryExpression();
    auto lk = ExprNormKey(b.Left());
    auto rk = ExprNormKey(b.Right());
    if (!lk.has_value() || !rk.has_value()) {
      return std::nullopt;
    }
    return "B(" + std::to_string(static_cast<int>(b.Op())) + "," + *lk + "," +
           *rk + ")";
  }
  if (expr->Type() == TypeTag::kUnaryExp) {
    const auto& u = expr->AsUnaryExpression();
    auto ck = ExprNormKey(u.Child());
    if (!ck.has_value()) {
      return std::nullopt;
    }
    return "U(" + std::to_string(static_cast<int>(u.Op())) + "," + *ck + ")";
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    std::string out = "F(" + AsciiToLower(fn.FuncName());
    for (const auto& a : fn.Args()) {
      auto ak = ExprNormKey(a);
      if (!ak.has_value()) {
        return std::nullopt;
      }
      out += "," + *ak;
    }
    out += ")";
    return out;
  }
  return std::nullopt;
}

// One single-column search-argument conjunct (`col <op> const` or
// `col IN (const, ...)`) as a SargSet over the column's exact domain.
struct RangeAtom {
  std::string col_key;
  SargDomain domain;
  SargSet set;
};

BinaryOperation FlipCmpOp(BinaryOperation op) {
  switch (op) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return op;
  }
}

// The SargSet domain a column compares in, or nullopt when containment cannot
// be decided exactly: DOUBLE (NaN / -0.0), BOOL, JSON / VECTOR tags, any
// explicit collation (only the default binary string order is admitted), and
// every type SargSet itself refuses (INTERVAL, ARRAY, STRUCT, compliance ENUM
// string ranks).
std::optional<SargDomain> ColumnSargDomain(const Column* meta) {
  if (meta == nullptr || meta->IsBool() || meta->IsVector() ||
      meta->GetCollation() != static_cast<uint8_t>(Collation::kNone)) {
    return std::nullopt;
  }
  switch (meta->Type()) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kNumeric:
    case ValueType::kBytes:
    case ValueType::kVarChar:
      break;
    default:
      return std::nullopt;
  }
  const SargDomain dom{.type = meta->Type(),
                       .is_unsigned = meta->IsUnsigned(),
                       .collation = Collation::kNone};
  return dom.IsSupported() ? std::optional<SargDomain>(dom) : std::nullopt;
}

// A literal admitted into `dom` without coercion: same physical type and
// signedness, and no collation / JSON / VECTOR / STRUCT-BOOL tag.
bool LiteralInDomain(const Expression& e, const SargDomain& dom) {
  if (!e || e->Type() != TypeTag::kConstantValue || ContainsParameterSlot(e)) {
    return false;
  }
  const Value& v = e->AsConstantValue().GetValue();
  const uint8_t want_tag = dom.is_unsigned ? uint8_t{3} : uint8_t{0};
  return !v.IsNull() && v.type == dom.type && v.Collation() == want_tag &&
         dom.IsValidValue(v);
}

std::optional<RangeAtom> ParseRangeAtom(
    const Expression& expr,
    const std::vector<std::pair<std::string, std::string>>& tables,
    const RuleContext& rctx) {
  if (!expr) {
    return std::nullopt;
  }
  Expression col_e;
  std::vector<Expression> literals;
  BinaryOperation op = BinaryOperation::kEquals;
  if (expr->Type() == TypeTag::kBinaryExp) {
    const auto& b = expr->AsBinaryExpression();
    op = b.Op();
    if (op != BinaryOperation::kEquals && op != BinaryOperation::kNotEquals &&
        op != BinaryOperation::kLessThan &&
        op != BinaryOperation::kLessThanEquals &&
        op != BinaryOperation::kGreaterThan &&
        op != BinaryOperation::kGreaterThanEquals) {
      return std::nullopt;
    }
    if (b.Left() && b.Left()->Type() == TypeTag::kColumnValue && b.Right() &&
        b.Right()->Type() == TypeTag::kConstantValue) {
      col_e = b.Left();
      literals.push_back(b.Right());
    } else if (b.Right() && b.Right()->Type() == TypeTag::kColumnValue &&
               b.Left() && b.Left()->Type() == TypeTag::kConstantValue) {
      col_e = b.Right();
      literals.push_back(b.Left());
      op = FlipCmpOp(op);
    } else {
      return std::nullopt;
    }
  } else if (expr->Type() == TypeTag::kInExp) {
    const auto& in = expr->AsInExpression();
    if (!in.child_ || in.child_->Type() != TypeTag::kColumnValue ||
        in.list_.empty()) {
      return std::nullopt;
    }
    col_e = in.child_;
    literals = in.list_;
  } else {
    return std::nullopt;
  }
  auto col =
      ResolveColRef(col_e->AsColumnValue().GetColumnName(), tables, rctx);
  if (!col.has_value()) {
    return std::nullopt;
  }
  const std::optional<SargDomain> dom =
      ColumnSargDomain(LookupColumnMeta(*col, tables, rctx));
  if (!dom.has_value()) {
    return std::nullopt;
  }
  std::vector<Value> points;
  points.reserve(literals.size());
  for (const Expression& lit : literals) {
    if (!LiteralInDomain(lit, *dom)) {
      return std::nullopt;
    }
    points.push_back(lit->AsConstantValue().GetValue());
  }
  std::optional<SargSet> set =
      expr->Type() == TypeTag::kInExp
          ? SargSet::FromPoints(*dom, points)
          : SargSet::FromComparison(*dom, op, points.front());
  if (!set.has_value()) {
    return std::nullopt;
  }
  return RangeAtom{
      .col_key = CanonicalColKey(*col), .domain = *dom, .set = std::move(*set)};
}

// True when every query row satisfies `mv`: the intersection of the query's
// search arguments on `mv`'s equivalence class lies inside `mv.set`. A query
// without any search argument on the class admits NULLs and every value, so
// it never implies a range.
bool RangeImplied(const RangeAtom& mv,
                  const std::vector<std::optional<RangeAtom>>& q_atoms,
                  UnionFind& uf_q) {
  std::optional<SargSet> acc;
  for (const auto& qa : q_atoms) {
    if (!qa.has_value() || !uf_q.Connected(qa->col_key, mv.col_key)) {
      continue;
    }
    // Equi-join keys are type-compatible, so one class has one domain; a
    // mismatch would make Intersect empty, which must not prove containment.
    if (!(qa->domain == mv.domain)) {
      return false;
    }
    acc = acc.has_value() ? SargSet::Intersect(*acc, qa->set) : qa->set;
  }
  if (!acc.has_value()) {
    return false;
  }
  return SargSet::Intersect(*acc, mv.set.Complement()).IsEmpty();
}

struct QuerySpjg {
  // `(q_alias, phys_lower_table)`
  std::vector<std::pair<std::string, std::string>> tables;
  std::vector<Expression> residuals;
};

bool ExtractSpjgFromGroup(const Memo& memo, GroupId gid,
                          const RuleContext& rctx, QuerySpjg* out,
                          std::unordered_set<std::string>* seen_aliases,
                          size_t depth) {
  if (depth > 64 || gid >= memo.GroupCount()) {
    return false;
  }
  const cascades::Group& grp = memo.Get(gid);
  if (grp.sample_barrier || grp.branch_local) {
    return false;
  }
  if (grp.filter && !IsConstTrueExpr(grp.filter)) {
    std::vector<Expression> parts;
    SplitConjuncts(grp.filter, &parts);
    for (auto& p : parts) {
      out->residuals.push_back(std::move(p));
    }
  }
  if (grp.expressions.empty()) {
    return false;
  }
  // Pick the first structurally valid logical SPJG expression in this group.
  const LogicalExpression& le = grp.expressions[0];
  switch (le.operation) {
    case LogicalOperator::kScan: {
      for (const auto& alt : grp.expressions) {
        if (alt.operation == LogicalOperator::kDerivedPlan ||
            alt.operation == LogicalOperator::kValues ||
            alt.operation == LogicalOperator::kCteConsumer ||
            alt.operation == LogicalOperator::kSample) {
          return false;
        }
      }
      if (out->tables.size() >= kMaxSpjgTables || le.table.empty()) {
        return false;
      }
      const std::string alias =
          grp.relations.size() == 1 ? grp.relations[0] : le.table;
      if (!seen_aliases->insert(AsciiToLower(alias)).second) {
        return false;
      }
      const auto tit = rctx.tables.find(alias);
      if (tit == rctx.tables.end() || tit->second == nullptr) {
        return false;
      }
      const std::string phys = AsciiToLower(tit->second->GetSchema().Name());
      out->tables.emplace_back(alias, phys);
      return true;
    }
    case LogicalOperator::kSelection: {
      if (le.children.size() != 1) {
        return false;
      }
      if (le.predicate.has_value() && *le.predicate &&
          !IsConstTrueExpr(*le.predicate)) {
        std::vector<Expression> parts;
        SplitConjuncts(*le.predicate, &parts);
        for (auto& p : parts) {
          out->residuals.push_back(std::move(p));
        }
      }
      return ExtractSpjgFromGroup(memo, le.children[0], rctx, out, seen_aliases,
                                  depth + 1);
    }
    case LogicalOperator::kJoin:
    case LogicalOperator::kCrossJoin: {
      if (le.children.size() != 2 ||
          (le.operation == LogicalOperator::kJoin &&
           le.join_type != static_cast<uint8_t>(JoinKind::kInner))) {
        return false;
      }
      if (le.predicate.has_value() && *le.predicate &&
          !IsConstTrueExpr(*le.predicate)) {
        std::vector<Expression> parts;
        SplitConjuncts(*le.predicate, &parts);
        for (auto& p : parts) {
          out->residuals.push_back(std::move(p));
        }
      }
      return ExtractSpjgFromGroup(memo, le.children[0], rctx, out, seen_aliases,
                                  depth + 1) &&
             ExtractSpjgFromGroup(memo, le.children[1], rctx, out, seen_aliases,
                                  depth + 1);
    }
    case LogicalOperator::kProjection: {
      if (le.children.size() != 1 || le.target_list.empty()) {
        return false;
      }
      std::unordered_set<std::string> seen_proj_names;
      for (const auto& ne : le.target_list) {
        if (!ne.expression || ne.expression->Type() != TypeTag::kColumnValue) {
          return false;
        }
        const ColumnName& src = ne.expression->AsColumnValue().GetColumnName();
        if (src.name.empty() || src.name == "*") {
          return false;
        }
        std::string out_low;
        if (ne.name.empty()) {
          // Bare pass-through projections (e.g. `proj_below_agg` from
          // rbo:simplify_projections) preserve the source column's exact
          // qualifier and name without aliasing.
          out_low = src.schema.empty() ? AsciiToLower(src.name)
                                       : CanonicalColKey(src);
        } else {
          out_low = AsciiToLower(ne.name);
          if (out_low.find('.') != std::string::npos) {
            if (src.schema.empty() || out_low != CanonicalColKey(src)) {
              return false;
            }
          } else if (out_low != AsciiToLower(src.name)) {
            return false;
          }
        }
        if (!seen_proj_names.insert(out_low).second) {
          return false;
        }
      }
      return ExtractSpjgFromGroup(memo, le.children[0], rctx, out, seen_aliases,
                                  depth + 1);
    }
    default:
      return false;
  }
}

void SeparateEquiJoins(
    const std::vector<Expression>& raw_residuals,
    const std::vector<std::pair<std::string, std::string>>& tables,
    const RuleContext& rctx,
    std::vector<std::pair<ColumnName, ColumnName>>* eq_out,
    std::vector<Expression>* res_out) {
  for (const auto& p : raw_residuals) {
    if (IsConstTrueExpr(p)) {
      continue;
    }
    if (auto eq = ExtractColEq(p, tables, rctx, /*check_meta=*/true);
        eq.has_value()) {
      eq_out->push_back(*eq);
    } else {
      res_out->push_back(p);
    }
  }
}

// Matching state shared by every MV shape: the query's equi-join classes, the
// MV output exposing each query column (closed over those classes), and the
// compensating filter over MV outputs.
struct MvMatchCore {
  UnionFind uf_q;
  std::unordered_map<std::string, size_t> qcol_to_mv_col;
  std::vector<Expression> comp_filters;
};

// The MV output (index into `group_by_cols`) exposing query column `raw`,
// directly or through an equi-join class member, stored with the base
// column's exact type, signedness, collation and NUMERIC parameters.
std::optional<size_t> ResolveMvCol(
    const MvMatchCore& core, const ColumnName& raw, const QuerySpjg& q_spjg,
    const MatViewCandidate& cand,
    const std::unordered_map<std::string, std::string>& mv_to_q,
    const RuleContext& rctx) {
  auto resolved = ResolveColRef(raw, q_spjg.tables, rctx);
  if (!resolved.has_value()) {
    return std::nullopt;
  }
  const auto it = core.qcol_to_mv_col.find(CanonicalColKey(*resolved));
  if (it == core.qcol_to_mv_col.end()) {
    return std::nullopt;
  }
  const size_t gi = it->second;
  const ColumnName& mv_g = cand.group_by_cols[gi];
  const ColumnName mapped_mv_g(MapAlias(mv_g.schema, mv_to_q),
                               AsciiToLower(mv_g.name));
  const Column* qm = LookupColumnMeta(*resolved, q_spjg.tables, rctx);
  const Column* mm = LookupColumnMeta(mapped_mv_g, q_spjg.tables, rctx);
  const int off =
      cand.mv_schema.Offset(ColumnName("", cand.group_by_output_cols[gi]));
  if (!ColumnsCompatible(qm, mm) || off < 0 ||
      static_cast<size_t>(off) >= cand.mv_schema.ColumnCount() ||
      !ColumnsCompatible(qm,
                         &cand.mv_schema.GetColumn(static_cast<size_t>(off)))) {
    return std::nullopt;
  }
  return gi;
}

// Steps 1-3 of Goldstein-Larson matching for one table bijection `mv_to_q`:
// identical equi-join classes, MV residuals implied by the query, and every
// remaining query residual rewritten over MV outputs as compensation.
bool MatchMvCore(const QuerySpjg& q_spjg,
                 const std::vector<std::pair<ColumnName, ColumnName>>& q_eqs,
                 const std::vector<Expression>& q_res,
                 const MatViewCandidate& cand,
                 const std::unordered_map<std::string, std::string>& mv_to_q,
                 const RuleContext& rctx, MvMatchCore* core) {
  // 1. Build equivalence classes for both query and mapped MV equi-joins.
  UnionFind& uf_q = core->uf_q;
  for (const auto& [a, b] : q_eqs) {
    uf_q.Unite(CanonicalColKey(a), CanonicalColKey(b));
  }
  UnionFind uf_mv;
  for (const auto& ep : cand.equi_join_preds) {
    if (!ep || ep->Type() != TypeTag::kBinaryExp ||
        ep->AsBinaryExpression().Op() != BinaryOperation::kEquals) {
      return false;
    }
    const auto& b = ep->AsBinaryExpression();
    if (!b.Left() || !b.Right() || b.Left()->Type() != TypeTag::kColumnValue ||
        b.Right()->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& lc = b.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rc = b.Right()->AsColumnValue().GetColumnName();
    const ColumnName ml(MapAlias(lc.schema, mv_to_q), AsciiToLower(lc.name));
    const ColumnName mr(MapAlias(rc.schema, mv_to_q), AsciiToLower(rc.name));
    if (ml == mr) {
      return false;
    }
    uf_mv.Unite(CanonicalColKey(ml), CanonicalColKey(mr));
  }
  // Require exact EC equivalence: no missing or extra join predicates.
  for (const auto& ep : cand.equi_join_preds) {
    const auto& b = ep->AsBinaryExpression();
    const ColumnName& lc = b.Left()->AsColumnValue().GetColumnName();
    const ColumnName& rc = b.Right()->AsColumnValue().GetColumnName();
    const std::string kl =
        MapAlias(lc.schema, mv_to_q) + "." + AsciiToLower(lc.name);
    const std::string kr =
        MapAlias(rc.schema, mv_to_q) + "." + AsciiToLower(rc.name);
    if (kl == kr || !uf_q.Connected(kl, kr)) {
      return false;
    }
  }
  for (const auto& [a, b] : q_eqs) {
    if (!uf_mv.Connected(CanonicalColKey(a), CanonicalColKey(b))) {
      return false;
    }
  }

  // 2. Map MV group-by columns (and their EC members) -> MV output col name.
  std::unordered_map<std::string, size_t>& qcol_to_mv_gb_idx =
      core->qcol_to_mv_col;
  for (size_t i = 0; i < cand.group_by_cols.size(); ++i) {
    const ColumnName& g = cand.group_by_cols[i];
    const std::string mapped =
        MapAlias(g.schema, mv_to_q) + "." + AsciiToLower(g.name);
    qcol_to_mv_gb_idx.emplace(mapped, i);
    for (const std::string& m : uf_q.ClassMembers(mapped)) {
      qcol_to_mv_gb_idx.emplace(m, i);
    }
  }

  // 3. Residual filter subsumption + compensating conjuncts over MV outputs.
  std::vector<std::optional<std::string>> q_res_keys;
  std::vector<std::optional<RangeAtom>> q_ranges;
  q_res_keys.reserve(q_res.size());
  q_ranges.reserve(q_res.size());
  for (const auto& qp : q_res) {
    if (ContainsParameterSlot(qp)) {
      return false;
    }
    q_res_keys.push_back(ExprNormKey(qp));
    q_ranges.push_back(ParseRangeAtom(qp, q_spjg.tables, rctx));
  }
  std::unordered_set<size_t> exact_matched_q_res;
  for (const auto& mvp : cand.residual_preds) {
    bool map_ok = true;
    Expression mapped_mvp = RewriteExprCols(
        mvp,
        [&](const ColumnName& c) -> std::optional<Expression> {
          if (c.schema.empty()) {
            return std::nullopt;
          }
          return ColumnValueExp(
              ColumnName(MapAlias(c.schema, mv_to_q), AsciiToLower(c.name)));
        },
        &map_ok);
    if (!map_ok) {
      return false;
    }
    const std::optional<std::string> mv_key = ExprNormKey(mapped_mvp);
    bool implied = false;
    if (mv_key.has_value()) {
      for (size_t qi = 0; qi < q_res.size(); ++qi) {
        if (q_res_keys[qi].has_value() && *q_res_keys[qi] == *mv_key) {
          exact_matched_q_res.insert(qi);
          implied = true;
          break;
        }
      }
    }
    if (!implied) {
      const auto mv_rng = ParseRangeAtom(mapped_mvp, q_spjg.tables, rctx);
      implied = mv_rng.has_value() && RangeImplied(*mv_rng, q_ranges, uf_q);
    }
    if (!implied) {
      return false;
    }
  }
  std::vector<Expression>& comp_filters = core->comp_filters;
  for (size_t qi = 0; qi < q_res.size(); ++qi) {
    if (exact_matched_q_res.contains(qi)) {
      continue;
    }
    const Expression& qp = q_res[qi];
    // Optimizer-synthesized `col IS NOT NULL` on an inner equi-join key is
    // strictly implied by the matched MV's non-null-safe inner join (`a = b`).
    if (qp && qp->Type() == TypeTag::kUnaryExp &&
        qp->AsUnaryExpression().Op() == UnaryOperation::kIsNotNull &&
        qp->AsUnaryExpression().Child() &&
        qp->AsUnaryExpression().Child()->Type() == TypeTag::kColumnValue) {
      auto col = ResolveColRef(
          qp->AsUnaryExpression().Child()->AsColumnValue().GetColumnName(),
          q_spjg.tables, rctx);
      if (col.has_value() &&
          uf_q.ClassMembers(CanonicalColKey(*col)).size() >= 2) {
        continue;
      }
    }
    const EffectSummary eff = SummarizeEffects(qp);
    if (eff.volatility != Volatility::kImmutable || eff.has_query ||
        eff.has_lambda || eff.has_window || eff.has_param_slot) {
      return false;
    }
    bool rw_ok = true;
    Expression rw = RewriteExprCols(
        qp,
        [&](const ColumnName& c) -> std::optional<Expression> {
          auto gi = ResolveMvCol(*core, c, q_spjg, cand, mv_to_q, rctx);
          if (!gi.has_value()) {
            return std::nullopt;
          }
          return ColumnValueExp(ColumnName("", cand.group_by_output_cols[*gi]));
        },
        &rw_ok);
    if (!rw_ok) {
      return false;
    }
    comp_filters.push_back(std::move(rw));
  }
  return true;
}

struct MvScan {
  Plan plan;
  double cost{0.0};
  size_t rows{0};
};

// Full scan of the MV with the compensating filter on top.
MvScan BuildMvScan(const std::vector<Expression>& comp_filters,
                   const Table& mv_tbl, const TableStatistics& mv_stats) {
  MvScan out;
  out.rows = (mv_stats.IsMeasured() || mv_stats.Rows() > 0)
                 ? mv_stats.Rows()
                 : plan_detail::EstimateUnmeasuredTableRows(mv_tbl);
  out.cost = std::max(1.0, static_cast<double>(out.rows)) *
             cost_model::kDefaultWeights.seq_row_scan;
  out.plan = std::make_shared<FullScanPlan>(mv_tbl, mv_stats);
  if (!comp_filters.empty()) {
    out.plan = std::make_shared<SelectionPlan>(out.plan, FoldAnd(comp_filters),
                                               mv_stats);
    out.cost += static_cast<double>(out.rows) * 0.5;
  }
  return out;
}

Plan FinishMvPlan(Plan plan, double est_cost) {
  if (!std::isfinite(est_cost) || est_cost < 0.0) {
    return nullptr;
  }
  PlanExplainInfo info = plan->ExplainInfo();
  info.cumulative_cost = est_cost;
  plan->SetExplainInfo(std::move(info));
  return plan;
}

Plan TryBuildMvPlanForMapping(
    const LogicalExpression& agg_expr, const QuerySpjg& q_spjg,
    const std::vector<std::pair<ColumnName, ColumnName>>& q_eqs,
    const std::vector<Expression>& q_res, const MatViewCandidate& cand,
    const std::unordered_map<std::string, std::string>& mv_to_q,
    const RuleContext& rctx, const Table& mv_tbl,
    const TableStatistics& mv_stats) {
  MvMatchCore core;
  if (!MatchMvCore(q_spjg, q_eqs, q_res, cand, mv_to_q, rctx, &core)) {
    return nullptr;
  }
  UnionFind& uf_q = core.uf_q;
  const std::vector<Expression>& comp_filters = core.comp_filters;
  auto resolve_mv_gb_idx = [&](const ColumnName& raw) {
    return ResolveMvCol(core, raw, q_spjg, cand, mv_to_q, rctx);
  };

  // 4. Verify query group keys are a subset of MV group keys.
  const auto& q_gkeys = agg_expr.grouping_sets.empty() ? agg_expr.partition_by
                                                       : agg_expr.grouping_sets;
  std::vector<size_t> q_gb_to_mv_idx;
  q_gb_to_mv_idx.reserve(q_gkeys.size());
  std::set<size_t> used_mv_gb;
  for (const auto& gk : q_gkeys) {
    if (!gk || gk->Type() != TypeTag::kColumnValue) {
      return nullptr;
    }
    auto gi = resolve_mv_gb_idx(gk->AsColumnValue().GetColumnName());
    if (!gi.has_value()) {
      return nullptr;
    }
    q_gb_to_mv_idx.push_back(*gi);
    used_mv_gb.insert(*gi);
  }
  if (agg_expr.target_list.empty()) {
    return nullptr;
  }
  const bool need_rollup = used_mv_gb.size() < cand.group_by_cols.size() ||
                           (q_gkeys.empty() && !comp_filters.empty());

  // 5. Match every output/aggregate expression in `agg_expr.target_list`.
  // Finds the MV aggregate output computing `type` over the query argument
  // `q_child` (nullptr / `*` for COUNT(*)).
  auto find_mv_agg = [&](AggregationType type, bool q_star,
                         const Expression& q_child) -> std::optional<size_t> {
    std::optional<std::string> q_arg_key;
    if (!q_star) {
      const EffectSummary child_eff = SummarizeEffects(q_child);
      if (child_eff.volatility != Volatility::kImmutable ||
          child_eff.has_query || child_eff.has_lambda || child_eff.has_window ||
          child_eff.has_param_slot) {
        return std::nullopt;
      }
      bool arg_ok = true;
      Expression q_arg_norm = RewriteExprCols(
          q_child,
          [&](const ColumnName& c) -> std::optional<Expression> {
            auto r = ResolveColRef(c, q_spjg.tables, rctx);
            if (!r.has_value()) {
              return std::nullopt;
            }
            return ColumnValueExp(*r);
          },
          &arg_ok);
      if (!arg_ok) {
        return std::nullopt;
      }
      q_arg_key = ExprNormKey(q_arg_norm);
      if (!q_arg_key.has_value()) {
        return std::nullopt;
      }
    }
    for (size_t mi = 0; mi < cand.agg_outputs.size(); ++mi) {
      const MatViewAggOutput& mva = cand.agg_outputs[mi];
      if (mva.agg_type != type || mva.is_star != q_star) {
        continue;
      }
      if (!q_star) {
        bool map_ok = true;
        Expression mapped_mv_arg = RewriteExprCols(
            mva.input_expr,
            [&](const ColumnName& c) -> std::optional<Expression> {
              if (c.schema.empty()) {
                return std::nullopt;
              }
              return ColumnValueExp(ColumnName(MapAlias(c.schema, mv_to_q),
                                               AsciiToLower(c.name)));
            },
            &map_ok);
        if (!map_ok) {
          continue;
        }
        const std::optional<std::string> mv_arg_key =
            ExprNormKey(mapped_mv_arg);
        if (!mv_arg_key.has_value() || *mv_arg_key != *q_arg_key) {
          // Allow matching through equi-join equivalence classes for plain col.
          if (q_child->Type() != TypeTag::kColumnValue || !mva.input_expr ||
              mva.input_expr->Type() != TypeTag::kColumnValue) {
            continue;
          }
          auto qc = ResolveColRef(q_child->AsColumnValue().GetColumnName(),
                                  q_spjg.tables, rctx);
          const ColumnName& mc_raw =
              mva.input_expr->AsColumnValue().GetColumnName();
          const ColumnName mc(MapAlias(mc_raw.schema, mv_to_q),
                              AsciiToLower(mc_raw.name));
          if (!qc.has_value() ||
              !uf_q.Connected(CanonicalColKey(*qc), CanonicalColKey(mc)) ||
              !ColumnsCompatible(LookupColumnMeta(*qc, q_spjg.tables, rctx),
                                 LookupColumnMeta(mc, q_spjg.tables, rctx))) {
            continue;
          }
        }
      }
      return mi;
    }
    return std::nullopt;
  };
  auto mv_output_type = [&](size_t mv_agg_idx) -> std::optional<ValueType> {
    const int off = cand.mv_schema.Offset(
        ColumnName("", cand.agg_outputs[mv_agg_idx].output_col));
    if (off < 0 || static_cast<size_t>(off) >= cand.mv_schema.ColumnCount()) {
      return std::nullopt;
    }
    return cand.mv_schema.GetColumn(static_cast<size_t>(off)).Type();
  };
  struct MatchedAgg {
    std::string out_name;
    size_t mv_agg_idx{0};
    AggregationType q_type{AggregationType::kCount};
    // AVG(x) derived as SUM(x) / COUNT(x): `mv_agg_idx` is the SUM output and
    // `mv_count_idx` the COUNT output; `avg_type` is NUMERIC or DOUBLE.
    size_t mv_count_idx{0};
    ValueType avg_type{ValueType::kNull};
  };
  std::vector<MatchedAgg> matched_aggs;
  matched_aggs.reserve(agg_expr.target_list.size());
  for (const auto& ne : agg_expr.target_list) {
    if (!ne.expression || ne.expression->Type() != TypeTag::kAggregateExp) {
      return nullptr;
    }
    const auto& agg = ne.expression->AsAggregateExpression();
    if (agg.GetType() == AggregationType::kAvg) {
      if (!IsSupportedSpjgAvg(agg)) {
        return nullptr;
      }
      // Native AVG(INT64) is the correctly rounded int128 total / count; no
      // expression over the stored INT64 SUM reproduces it once |SUM| > 2^53,
      // so only NUMERIC (exact Numeric128 division) and DOUBLE (exact-sum
      // rounding divided by count) derive. A DOUBLE rollup would re-add
      // already rounded partial sums, so it needs the MV's exact grouping.
      const std::optional<size_t> s_idx =
          find_mv_agg(AggregationType::kSum, false, agg.Child());
      if (!s_idx.has_value()) {
        return nullptr;
      }
      const std::optional<ValueType> s_type = mv_output_type(*s_idx);
      if (!s_type.has_value() ||
          (*s_type != ValueType::kNumeric &&
           (*s_type != ValueType::kDouble || need_rollup))) {
        return nullptr;
      }
      std::optional<size_t> c_idx =
          find_mv_agg(AggregationType::kCount, false, agg.Child());
      if (!c_idx.has_value() && agg.Child()->Type() == TypeTag::kColumnValue) {
        // COUNT(*) equals COUNT(x) for a NOT NULL base column: the MV only
        // joins with inner joins, so no NULL is ever supplied for it.
        const auto qc = ResolveColRef(
            agg.Child()->AsColumnValue().GetColumnName(), q_spjg.tables, rctx);
        const Column* meta = qc.has_value()
                                 ? LookupColumnMeta(*qc, q_spjg.tables, rctx)
                                 : nullptr;
        if (meta != nullptr && meta->IsNotNull()) {
          c_idx = find_mv_agg(AggregationType::kCount, true, nullptr);
        }
      }
      if (!c_idx.has_value() || mv_output_type(*c_idx) != ValueType::kInt64) {
        return nullptr;
      }
      matched_aggs.push_back({.out_name = ne.name,
                              .mv_agg_idx = *s_idx,
                              .q_type = AggregationType::kAvg,
                              .mv_count_idx = *c_idx,
                              .avg_type = *s_type});
      continue;
    }
    if (!IsSupportedSpjgAgg(agg)) {
      return nullptr;
    }
    const bool q_star =
        agg.GetType() == AggregationType::kCount && IsStarArg(agg.Child());
    const std::optional<size_t> hit =
        find_mv_agg(agg.GetType(), q_star, agg.Child());
    if (!hit.has_value()) {
      return nullptr;
    }
    matched_aggs.push_back(
        {.out_name = ne.name, .mv_agg_idx = *hit, .q_type = agg.GetType()});
  }
  // AVG = SUM / NULLIF(COUNT, 0) in the SUM's type; SUM is NULL exactly when
  // the count is 0, so the result is NULL there like native AVG.
  auto derive_avg = [](Expression sum, Expression count, ValueType type) {
    Expression denom = std::make_shared<CastExpression>(
        FunctionCallExp(
            "nullif", {std::move(count), ConstantValueExp(Value(int64_t{0}))}),
        type == ValueType::kNumeric ? "NUMERIC" : "FLOAT64");
    return BinaryExpressionExp(std::move(sum), BinaryOperation::kDivide,
                               std::move(denom));
  };

  // 6. Build executable Plan matching AggregationPlan::GenerateSchema().
  MvScan scan = BuildMvScan(comp_filters, mv_tbl, mv_stats);
  const size_t effective_mv_rows = scan.rows;
  const auto& cw = cost_model::kDefaultWeights;
  double est_cost = scan.cost;
  Plan plan = std::move(scan.plan);

  std::vector<NamedExpression> proj_items;
  proj_items.reserve(q_gkeys.size() + matched_aggs.size());
  auto out_key_name = [](const Expression& k, size_t idx) -> std::string {
    if (k->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = k->AsColumnValue().GetColumnName();
      return cn.schema.empty() ? cn.name : (cn.schema + "." + cn.name);
    }
    return "group_key_" + std::to_string(idx);
  };

  if (!need_rollup) {
    for (size_t i = 0; i < q_gkeys.size(); ++i) {
      proj_items.emplace_back(
          out_key_name(q_gkeys[i], i),
          ColumnValueExp(
              ColumnName("", cand.group_by_output_cols[q_gb_to_mv_idx[i]])));
    }
    for (const auto& ma : matched_aggs) {
      Expression expr = ColumnValueExp(
          ColumnName("", cand.agg_outputs[ma.mv_agg_idx].output_col));
      if (ma.q_type == AggregationType::kAvg) {
        expr =
            derive_avg(std::move(expr),
                       ColumnValueExp(ColumnName(
                           "", cand.agg_outputs[ma.mv_count_idx].output_col)),
                       ma.avg_type);
      }
      proj_items.emplace_back(ma.out_name, std::move(expr));
    }
  } else {
    AggregatePayload payload;
    payload.memory.memory_budget_bytes =
        cascades::EffectiveOperatorMemoryBudgetBytes(
            rctx, kAggregateDefaultMemoryBudgetBytes);
    payload.memory.estimated_row_bytes = cascades::EffectiveEstimatedRowBytes(
        rctx, mv_tbl.GetSchema(), kAggregateEstimatedRowBytes);
    std::vector<size_t> distinct_mv_gbs(used_mv_gb.begin(), used_mv_gb.end());
    std::unordered_map<size_t, std::string> mv_gb_to_rollup_col;
    std::unordered_set<std::string> reserved_cols;
    for (size_t gi : distinct_mv_gbs) {
      const std::string& col = cand.group_by_output_cols[gi];
      payload.group_keys.emplace_back(col, ColumnValueExp(ColumnName("", col)));
      mv_gb_to_rollup_col.emplace(gi, col);
      reserved_cols.insert(AsciiToLower(col));
    }
    std::vector<std::string> agg_out_cols;
    std::vector<std::string> avg_count_cols(matched_aggs.size());
    agg_out_cols.reserve(matched_aggs.size());
    std::string rollup_prefix = "$mv_rollup_";
    while (std::any_of(
        reserved_cols.begin(), reserved_cols.end(),
        [&](const std::string& c) { return c.starts_with(rollup_prefix); })) {
      rollup_prefix.push_back('_');
    }
    for (size_t i = 0; i < matched_aggs.size(); ++i) {
      const auto& ma = matched_aggs[i];
      const std::string& mv_col = cand.agg_outputs[ma.mv_agg_idx].output_col;
      AggregationType rtype = ma.q_type;
      if (ma.q_type == AggregationType::kCount) {
        rtype = AggregationType::kSum;
      }
      if (ma.q_type == AggregationType::kAvg) {
        // Re-aggregate SUM and COUNT separately, then divide.
        rtype = AggregationType::kSum;
        avg_count_cols[i] = rollup_prefix + "c" + std::to_string(i);
        payload.aggregates.emplace_back(
            avg_count_cols[i],
            std::make_shared<AggregateExpression>(
                AggregationType::kSum,
                ColumnValueExp(ColumnName(
                    "", cand.agg_outputs[ma.mv_count_idx].output_col)),
                false));
      }
      const std::string rname = rollup_prefix + std::to_string(i);
      payload.aggregates.emplace_back(
          rname, std::make_shared<AggregateExpression>(
                     rtype, ColumnValueExp(ColumnName("", mv_col)), false));
      agg_out_cols.push_back(rname);
    }
    payload.estimated_groups =
        q_gkeys.empty() ? 1.0
                        : std::max(1.0, static_cast<double>(effective_mv_rows));
    plan = std::make_shared<HashAggregatePlan>(plan, std::move(payload));
    est_cost +=
        static_cast<double>(effective_mv_rows) * cw.hash_build_row * 0.5;
    for (size_t i = 0; i < q_gkeys.size(); ++i) {
      proj_items.emplace_back(
          out_key_name(q_gkeys[i], i),
          ColumnValueExp(
              ColumnName("", mv_gb_to_rollup_col.at(q_gb_to_mv_idx[i]))));
    }
    for (size_t i = 0; i < matched_aggs.size(); ++i) {
      const auto& ma = matched_aggs[i];
      Expression expr = ColumnValueExp(ColumnName("", agg_out_cols[i]));
      if (q_gkeys.empty() && ma.q_type == AggregationType::kCount) {
        // Global ungrouped COUNT over 0 rows returns 0, whereas SUM over 0 rows
        // returns NULL.
        expr = FunctionCallExp(
            "coalesce", {std::move(expr), ConstantValueExp(Value(int64_t{0}))});
      } else if (ma.q_type == AggregationType::kAvg) {
        expr = derive_avg(std::move(expr),
                          ColumnValueExp(ColumnName("", avg_count_cols[i])),
                          ma.avg_type);
      }
      proj_items.emplace_back(ma.out_name, std::move(expr));
    }
  }
  plan = std::make_shared<ProjectionPlan>(plan, std::move(proj_items));
  est_cost += static_cast<double>(effective_mv_rows) * 0.25;
  return FinishMvPlan(std::move(plan), est_cost);
}

// SPJ view: every query output in `outputs` (query-side expression + output
// name) is recomputed over the MV's exposed columns above the compensated
// scan. The view is the bag of base-join rows, so no re-aggregation applies.
Plan TryBuildSpjPlanForMapping(
    const std::vector<NamedExpression>& outputs, const QuerySpjg& q_spjg,
    const std::vector<std::pair<ColumnName, ColumnName>>& q_eqs,
    const std::vector<Expression>& q_res, const MatViewCandidate& cand,
    const std::unordered_map<std::string, std::string>& mv_to_q,
    const RuleContext& rctx, const Table& mv_tbl,
    const TableStatistics& mv_stats) {
  MvMatchCore core;
  if (!MatchMvCore(q_spjg, q_eqs, q_res, cand, mv_to_q, rctx, &core)) {
    return nullptr;
  }
  std::vector<NamedExpression> items;
  items.reserve(outputs.size());
  for (const NamedExpression& ne : outputs) {
    bool ok = true;
    Expression rw = RewriteExprCols(
        ne.expression,
        [&](const ColumnName& c) -> std::optional<Expression> {
          auto gi = ResolveMvCol(core, c, q_spjg, cand, mv_to_q, rctx);
          if (!gi.has_value()) {
            return std::nullopt;
          }
          return ColumnValueExp(ColumnName("", cand.group_by_output_cols[*gi]));
        },
        &ok);
    if (!ok) {
      return nullptr;
    }
    items.emplace_back(ne.name, std::move(rw));
  }
  MvScan scan = BuildMvScan(core.comp_filters, mv_tbl, mv_stats);
  Plan plan =
      std::make_shared<ProjectionPlan>(std::move(scan.plan), std::move(items));
  return FinishMvPlan(std::move(plan),
                      scan.cost + (static_cast<double>(scan.rows) * 0.25));
}

bool QueryReferencesMv(const MatViewCandidate& cand, const RuleContext& rctx) {
  const std::string mv_low = AsciiToLower(cand.mv_name);
  for (const auto& [rel, tbl] : rctx.tables) {
    (void)rel;
    if (tbl != nullptr && AsciiToLower(tbl->GetSchema().Name()) == mv_low) {
      return true;
    }
  }
  return false;
}

// Enumerates table bijections MV -> query (same physical table, up to
// kMaxBijectionTries complete mappings) and returns the first plan `build`
// produces for one.
template <typename Build>
Plan FirstBijectionPlan(const MatViewCandidate& cand, const QuerySpjg& q_spjg,
                        const Build& build) {
  std::vector<uint8_t> used(q_spjg.tables.size(), 0);
  std::unordered_map<std::string, std::string> mv_to_q;
  size_t tries = 0;
  Plan best_plan;
  auto dfs = [&](auto&& self, size_t mi) -> bool {
    if (tries >= kMaxBijectionTries) {
      return false;
    }
    if (mi == cand.base_tables.size()) {
      ++tries;
      best_plan = build(mv_to_q);
      return best_plan != nullptr;
    }
    const auto& [mv_alias, mv_phys] = cand.base_tables[mi];
    for (size_t qi = 0; qi < q_spjg.tables.size(); ++qi) {
      if (used[qi] != 0 || q_spjg.tables[qi].second != mv_phys) {
        continue;
      }
      used[qi] = 1;
      mv_to_q[AsciiToLower(mv_alias)] = AsciiToLower(q_spjg.tables[qi].first);
      if (self(self, mi + 1)) {
        return true;
      }
      used[qi] = 0;
    }
    return false;
  };
  return dfs(dfs, 0) ? best_plan : nullptr;
}

bool TryInjectForCandidate(Memo& memo, GroupId agg_group,
                           const LogicalExpression& agg_expr,
                           const MatViewCandidate& cand, RuleContext& rctx) {
  if (!cand.is_grouped || cand.mv_name.empty() || cand.base_tables.empty() ||
      cand.base_tables.size() > kMaxSpjgTables ||
      agg_expr.children.size() != 1 || rctx.transaction == nullptr) {
    return false;
  }
  if ((agg_expr.predicate.has_value() && *agg_expr.predicate &&
       !IsConstTrueExpr(*agg_expr.predicate)) ||
      (memo.Get(agg_group).filter &&
       !IsConstTrueExpr(memo.Get(agg_group).filter)) ||
      rctx.transaction->ResolveTempTableName(cand.mv_name).has_value()) {
    return false;
  }
  // Never self-rewrite a query that directly references the MV itself.
  if (QueryReferencesMv(cand, rctx)) {
    return false;
  }
  QuerySpjg q_spjg;
  std::unordered_set<std::string> seen_aliases;
  if (!ExtractSpjgFromGroup(memo, agg_expr.children[0], rctx, &q_spjg,
                            &seen_aliases, 0)) {
    return false;
  }
  if (q_spjg.tables.size() != cand.base_tables.size()) {
    return false;
  }
  std::vector<std::pair<ColumnName, ColumnName>> q_eqs;
  std::vector<Expression> q_res;
  SeparateEquiJoins(q_spjg.residuals, q_spjg.tables, rctx, &q_eqs, &q_res);

  auto mv_tbl_or = rctx.transaction->GetTable(cand.mv_name);
  auto mv_st_or = rctx.transaction->GetStats(cand.mv_name);
  if (!mv_tbl_or.HasValue() || mv_tbl_or.Value() == nullptr ||
      !mv_st_or.HasValue() || mv_st_or.Value() == nullptr) {
    return false;
  }
  if (mv_tbl_or.Value()->GetSchema().ColumnCount() !=
      cand.mv_schema.ColumnCount()) {
    return false;
  }

  Plan best_plan = FirstBijectionPlan(
      cand, q_spjg,
      [&](const std::unordered_map<std::string, std::string>& mv_to_q) {
        return TryBuildMvPlanForMapping(agg_expr, q_spjg, q_eqs, q_res, cand,
                                        mv_to_q, rctx, *mv_tbl_or.Value(),
                                        *mv_st_or.Value());
      });
  if (!best_plan) {
    return false;
  }
  LogicalExpression dp_expr{.operation = LogicalOperator::kDerivedPlan,
                            .derived_plan = std::move(best_plan)};
  StatusOr<bool> added = memo.TryAddExpression(agg_group, std::move(dp_expr));
  return added.HasValue() && added.Value();
}

// Output column name a projection item keeps: its alias, or the qualified
// source column for a bare pass-through.
std::optional<std::string> ProjectionOutputName(const NamedExpression& ne) {
  if (!ne.name.empty()) {
    return ne.name;
  }
  if (ne.expression && ne.expression->Type() == TypeTag::kColumnValue) {
    const ColumnName& cn = ne.expression->AsColumnValue().GetColumnName();
    return cn.schema.empty() ? cn.name : cn.schema + "." + cn.name;
  }
  return std::nullopt;
}

// SPJ views replace (a) a projection over a pure SPJ subtree, recomputing its
// target list over the view, and (b) an inner-join group covering exactly the
// view's tables, exposing every column the group's scans would emit
// (`RuleContext::scan_projections`) under the same `alias.column` names, so
// any extra tables of the query join above the view (back-join
// compensation). Single-relation groups are never replaced: their scan filter
// may still grow after injection and a derived plan ignores group filters.
bool TryInjectSpjForCandidate(Memo& memo, GroupId gid,
                              const LogicalExpression& le,
                              const MatViewCandidate& cand, RuleContext& rctx) {
  if (cand.is_grouped || cand.mv_name.empty() || cand.base_tables.empty() ||
      cand.base_tables.size() > kMaxSpjgTables || rctx.transaction == nullptr) {
    return false;
  }
  const cascades::Group& grp = memo.Get(gid);
  if ((grp.filter && !IsConstTrueExpr(grp.filter)) || grp.sample_barrier ||
      grp.branch_local ||
      rctx.transaction->ResolveTempTableName(cand.mv_name).has_value() ||
      QueryReferencesMv(cand, rctx)) {
    return false;
  }
  QuerySpjg q_spjg;
  std::unordered_set<std::string> seen_aliases;
  std::vector<NamedExpression> outputs;
  if (le.operation == LogicalOperator::kProjection) {
    if (le.children.size() != 1 || le.target_list.empty() ||
        !ExtractSpjgFromGroup(memo, le.children[0], rctx, &q_spjg,
                              &seen_aliases, 0)) {
      return false;
    }
    for (const NamedExpression& ne : le.target_list) {
      const std::optional<std::string> name = ProjectionOutputName(ne);
      if (!name.has_value()) {
        return false;
      }
      const EffectSummary eff = SummarizeEffects(ne.expression);
      if (eff.volatility != Volatility::kImmutable || eff.has_query ||
          eff.has_lambda || eff.has_window || eff.has_param_slot ||
          eff.has_aggregate) {
        return false;
      }
      outputs.emplace_back(*name, ne.expression);
    }
  } else if (le.operation == LogicalOperator::kJoin) {
    if (!grp.tag.empty() || grp.relations.size() < 2 ||
        grp.expressions.empty() ||
        grp.expressions[0].operation != LogicalOperator::kJoin ||
        !ExtractSpjgFromGroup(memo, gid, rctx, &q_spjg, &seen_aliases, 0)) {
      return false;
    }
    for (const auto& [alias, phys] : q_spjg.tables) {
      (void)phys;
      const auto tit = rctx.tables.find(alias);
      if (tit == rctx.tables.end() || tit->second == nullptr) {
        return false;
      }
      std::vector<std::string> cols;
      if (const auto pit = rctx.scan_projections.find(alias);
          pit != rctx.scan_projections.end()) {
        for (const NamedExpression& ne : pit->second) {
          if (!ne.expression ||
              ne.expression->Type() != TypeTag::kColumnValue) {
            return false;
          }
          cols.push_back(ne.expression->AsColumnValue().GetColumnName().name);
        }
      } else {
        const Schema& sc = tit->second->GetSchema();
        for (size_t i = 0; i < sc.ColumnCount(); ++i) {
          cols.push_back(sc.GetColumn(i).Name().name);
        }
      }
      for (const std::string& c : cols) {
        outputs.emplace_back(alias + "." + c,
                             ColumnValueExp(ColumnName(alias, c)));
      }
    }
    if (outputs.empty()) {
      return false;
    }
  } else {
    return false;
  }
  if (q_spjg.tables.size() != cand.base_tables.size()) {
    return false;
  }
  std::vector<std::pair<ColumnName, ColumnName>> q_eqs;
  std::vector<Expression> q_res;
  SeparateEquiJoins(q_spjg.residuals, q_spjg.tables, rctx, &q_eqs, &q_res);
  auto mv_tbl_or = rctx.transaction->GetTable(cand.mv_name);
  auto mv_st_or = rctx.transaction->GetStats(cand.mv_name);
  if (!mv_tbl_or.HasValue() || mv_tbl_or.Value() == nullptr ||
      !mv_st_or.HasValue() || mv_st_or.Value() == nullptr ||
      mv_tbl_or.Value()->GetSchema().ColumnCount() !=
          cand.mv_schema.ColumnCount()) {
    return false;
  }
  Plan best_plan = FirstBijectionPlan(
      cand, q_spjg,
      [&](const std::unordered_map<std::string, std::string>& mv_to_q) {
        return TryBuildSpjPlanForMapping(outputs, q_spjg, q_eqs, q_res, cand,
                                         mv_to_q, rctx, *mv_tbl_or.Value(),
                                         *mv_st_or.Value());
      });
  if (!best_plan) {
    return false;
  }
  LogicalExpression dp_expr{.operation = LogicalOperator::kDerivedPlan,
                            .derived_plan = std::move(best_plan)};
  StatusOr<bool> added = memo.TryAddExpression(gid, std::move(dp_expr));
  return added.HasValue() && added.Value();
}

}  // namespace

size_t InjectMatViewAlternatives(
    Memo& memo, GroupId root, const std::vector<MatViewCandidate>& candidates,
    RuleContext& rctx) {
  if (candidates.empty() || root >= memo.GroupCount()) {
    return 0;
  }
  size_t injected = 0;
  std::vector<GroupId> stack{root};
  std::unordered_set<GroupId> visited;
  while (!stack.empty()) {
    const GroupId gid = stack.back();
    stack.pop_back();
    if (gid >= memo.GroupCount() || !visited.insert(gid).second) {
      continue;
    }
    const auto& exprs = memo.Get(gid).expressions;
    const size_t initial_count = exprs.size();
    for (size_t ei = 0; ei < initial_count; ++ei) {
      const LogicalExpression le = memo.Get(gid).expressions[ei];
      for (GroupId ch : le.children) {
        stack.push_back(ch);
      }
      const bool spj_site = le.operation == LogicalOperator::kProjection ||
                            (ei == 0 && le.operation == LogicalOperator::kJoin);
      for (const MatViewCandidate& cand : candidates) {
        if ((le.operation == LogicalOperator::kAggregation &&
             TryInjectForCandidate(memo, gid, le, cand, rctx)) ||
            (spj_site && TryInjectSpjForCandidate(memo, gid, le, cand, rctx))) {
          ++injected;
        }
      }
    }
  }
  return injected;
}

}  // namespace tinylamb
