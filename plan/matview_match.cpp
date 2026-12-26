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
#include "index/index.hpp"
#include "plan/aggregation_plan.hpp"
#include "plan/full_scan_plan.hpp"
#include "plan/output_statistics.hpp"
#include "plan/projection_plan.hpp"
#include "plan/selection_plan.hpp"
#include "type/collation.hpp"
#include "type/constraint.hpp"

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

std::optional<Value> TryExtractLiteralValue(const Expression& e) {
  if (!e || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  if (e->Type() == TypeTag::kConstantValue) {
    return e->AsConstantValue().GetValue();
  }
  // `INTERVAL <const> <unit>` stays `kIntervalExp` in MV defining SQL (and in
  // un-folded query predicates); evaluate constant interval expressions once so
  // exact-match and SargSet containment treat them identically to literals.
  if (e->Type() == TypeTag::kIntervalExp && e->TouchedColumns().empty()) {
    const Row empty_row;
    const Schema empty_schema;
    if (auto v = e->TryEvaluate(empty_row, empty_schema);
        v.HasValue() && v.Value().type == ValueType::kInterval) {
      return v.Value();
    }
  }
  return std::nullopt;
}

std::optional<std::string> ExprNormKey(const Expression& expr) {
  if (!expr || ContainsParameterSlot(expr)) {
    return std::nullopt;
  }
  if (expr->Type() == TypeTag::kColumnValue) {
    return "C(" + CanonicalColKey(expr->AsColumnValue().GetColumnName()) + ")";
  }
  if (const auto lit = TryExtractLiteralValue(expr); lit.has_value()) {
    const Value& v = *lit;
    if (v.IsNull()) {
      return "K(NULL:" + std::to_string(static_cast<int>(v.type)) + ":" +
             std::to_string(static_cast<int>(v.Collation())) + ")";
    }
    if (v.type == ValueType::kDouble && std::isnan(v.value.double_value)) {
      return std::nullopt;
    }
    const std::string repr = expr->Type() == TypeTag::kConstantValue
                                 ? expr->ToString()
                                 : v.AsString();
    return "K(" + std::to_string(static_cast<int>(v.type)) + ":" +
           std::to_string(static_cast<int>(v.Collation())) + ":" + repr + ")";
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
// every type SargSet itself refuses (ARRAY, STRUCT, compliance ENUM string
// ranks).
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
    case ValueType::kInterval:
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
std::optional<Value> ExtractLiteralInDomain(const Expression& e,
                                            const SargDomain& dom) {
  const std::optional<Value> v = TryExtractLiteralValue(e);
  if (!v.has_value()) {
    return std::nullopt;
  }
  const uint8_t want_tag = dom.is_unsigned ? uint8_t{3} : uint8_t{0};
  if (v->IsNull() || v->type != dom.type || v->Collation() != want_tag ||
      !dom.IsValidValue(*v)) {
    return std::nullopt;
  }
  return v;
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
  auto is_lit_node = [](const Expression& e) {
    return e && (e->Type() == TypeTag::kConstantValue ||
                 e->Type() == TypeTag::kIntervalExp);
  };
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
    if (b.Left() && b.Left()->Type() == TypeTag::kColumnValue &&
        is_lit_node(b.Right())) {
      col_e = b.Left();
      literals.push_back(b.Right());
    } else if (b.Right() && b.Right()->Type() == TypeTag::kColumnValue &&
               is_lit_node(b.Left())) {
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
    const auto v = ExtractLiteralInDomain(lit, *dom);
    if (!v.has_value()) {
      return std::nullopt;
    }
    points.push_back(*v);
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

constexpr std::string_view kMvAliasPrefix = "$mv$";
constexpr std::string_view kMvTagPrefix = "mv_";

struct QuerySpjg {
  // `(q_alias, phys_lower_table)`
  std::vector<std::pair<std::string, std::string>> tables;
  // `low_alias -> leaf kScan GroupId` (reused for SPJG back-join).
  std::unordered_map<std::string, GroupId> table_groups;
  // `low_alias -> raw ExpressionBase*` already present in that leaf scan
  // group's `Group::filter` (skipped when lifting extra residuals above a
  // reused leaf scan group).
  std::unordered_map<std::string, std::unordered_set<const ExpressionBase*>>
      scan_filter_ptrs;
  std::vector<Expression> residuals;
};

bool ExtractSpjgFromGroup(const Memo& memo, GroupId gid,
                          const RuleContext& rctx, QuerySpjg* out,
                          std::unordered_set<std::string>* seen_aliases,
                          size_t depth) {
  if (depth > 64 || gid >= memo.GroupCount()) {
    return false;
  }
  gid = memo.FindGroup(gid);
  const cascades::Group& grp = memo.Get(gid);
  if (grp.sample_barrier || grp.branch_local ||
      grp.tag.starts_with(kMvTagPrefix) || grp.expressions.empty()) {
    return false;
  }
  for (const auto& alt : grp.expressions) {
    if (alt.operation == LogicalOperator::kDerivedPlan ||
        alt.operation == LogicalOperator::kValues ||
        alt.operation == LogicalOperator::kCteConsumer ||
        alt.operation == LogicalOperator::kSample) {
      return false;
    }
  }
  std::vector<Expression> grp_filter_parts;
  if (grp.filter && !IsConstTrueExpr(grp.filter)) {
    SplitConjuncts(grp.filter, &grp_filter_parts);
  }
  const size_t base_tables_sz = out->tables.size();
  const size_t base_res_sz = out->residuals.size();
  const auto base_tgroups = out->table_groups;
  const auto base_sfptrs = out->scan_filter_ptrs;
  const auto base_seen = *seen_aliases;
  const auto restore = [&]() {
    out->tables.resize(base_tables_sz);
    out->residuals.resize(base_res_sz);
    out->table_groups = base_tgroups;
    out->scan_filter_ptrs = base_sfptrs;
    *seen_aliases = base_seen;
  };

  for (const LogicalExpression& le : grp.expressions) {
    restore();
    for (const auto& p : grp_filter_parts) {
      out->residuals.push_back(p);
    }
    switch (le.operation) {
      case LogicalOperator::kScan: {
        if (out->tables.size() >= kMaxSpjgTables || le.table.empty() ||
            le.table.starts_with(kMvAliasPrefix) ||
            grp.tag.starts_with("self_join_win_base:")) {
          continue;
        }
        const std::string alias =
            grp.relations.size() == 1 ? grp.relations[0] : le.table;
        if (alias.starts_with(kMvAliasPrefix)) {
          continue;
        }
        const std::string low_alias = AsciiToLower(alias);
        if (!seen_aliases->insert(low_alias).second) {
          continue;
        }
        const auto tit = rctx.tables.find(alias);
        if (tit == rctx.tables.end() || tit->second == nullptr) {
          continue;
        }
        const std::string phys = AsciiToLower(tit->second->GetSchema().Name());
        out->tables.emplace_back(alias, phys);
        out->table_groups.emplace(low_alias, gid);
        if (!grp_filter_parts.empty()) {
          auto& ptrs = out->scan_filter_ptrs[low_alias];
          for (const auto& p : grp_filter_parts) {
            ptrs.insert(p.get());
          }
        }
        return true;
      }
      case LogicalOperator::kSelection: {
        if (le.children.size() != 1 || le.children[0] >= memo.GroupCount() ||
            memo.FindGroup(le.children[0]) == gid) {
          continue;
        }
        if (le.predicate.has_value() && *le.predicate &&
            !IsConstTrueExpr(*le.predicate)) {
          std::vector<Expression> parts;
          SplitConjuncts(*le.predicate, &parts);
          for (auto& p : parts) {
            out->residuals.push_back(std::move(p));
          }
        }
        if (ExtractSpjgFromGroup(memo, le.children[0], rctx, out, seen_aliases,
                                 depth + 1)) {
          return true;
        }
        continue;
      }
      case LogicalOperator::kJoin:
      case LogicalOperator::kCrossJoin: {
        if (le.children.size() != 2 ||
            (le.operation == LogicalOperator::kJoin &&
             le.join_type != static_cast<uint8_t>(JoinKind::kInner)) ||
            le.children[0] >= memo.GroupCount() ||
            le.children[1] >= memo.GroupCount() ||
            memo.FindGroup(le.children[0]) == gid ||
            memo.FindGroup(le.children[1]) == gid) {
          continue;
        }
        if (le.predicate.has_value() && *le.predicate &&
            !IsConstTrueExpr(*le.predicate)) {
          std::vector<Expression> parts;
          SplitConjuncts(*le.predicate, &parts);
          for (auto& p : parts) {
            out->residuals.push_back(std::move(p));
          }
        }
        if (ExtractSpjgFromGroup(memo, le.children[0], rctx, out, seen_aliases,
                                 depth + 1) &&
            ExtractSpjgFromGroup(memo, le.children[1], rctx, out, seen_aliases,
                                 depth + 1)) {
          return true;
        }
        continue;
      }
      case LogicalOperator::kProjection: {
        if (le.children.size() != 1 || le.target_list.empty() ||
            le.children[0] >= memo.GroupCount() ||
            memo.FindGroup(le.children[0]) == gid ||
            memo.Get(memo.FindGroup(le.children[0]))
                .tag.starts_with(kMvTagPrefix)) {
          continue;
        }
        std::unordered_set<std::string> seen_proj_names;
        bool proj_ok = true;
        for (const auto& ne : le.target_list) {
          if (!ne.expression ||
              ne.expression->Type() != TypeTag::kColumnValue) {
            proj_ok = false;
            break;
          }
          const ColumnName& src =
              ne.expression->AsColumnValue().GetColumnName();
          if (src.name.empty() || src.name == "*") {
            proj_ok = false;
            break;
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
                proj_ok = false;
                break;
              }
            } else if (out_low != AsciiToLower(src.name)) {
              proj_ok = false;
              break;
            }
          }
          if (!seen_proj_names.insert(out_low).second) {
            proj_ok = false;
            break;
          }
        }
        if (proj_ok && ExtractSpjgFromGroup(memo, le.children[0], rctx, out,
                                            seen_aliases, depth + 1)) {
          return true;
        }
        continue;
      }
      default:
        continue;
    }
  }
  restore();
  return false;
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

std::string ExprTagKey(const Expression& e) {
  if (!e) {
    return "null";
  }
  return ExprNormKey(e).value_or(e->ToString());
}

// Ensures a single-relation logical `kScan` group for `cand.mv_name` with
// compensating predicates merged into `Group::filter` so `ScanAlternatives`
// evaluates PK/secondary/covering/bitmap indexes on the MV rather than forcing
// a hardcoded `FullScanPlan`.
GroupId EnsureMvScanGroup(Memo& memo, const MatViewCandidate& cand,
                          const std::shared_ptr<Table>& mv_tbl,
                          const std::shared_ptr<TableStatistics>& mv_stats,
                          const std::vector<Expression>& comp_filters,
                          RuleContext& rctx, std::string* mv_alias_out) {
  std::string mv_alias = std::string(kMvAliasPrefix) + cand.mv_name;
  const std::string mv_low = AsciiToLower(cand.mv_name);
  while (true) {
    const auto it = rctx.tables.find(mv_alias);
    if (it == rctx.tables.end()) {
      break;
    }
    if (it->second != nullptr &&
        AsciiToLower(it->second->GetSchema().Name()) == mv_low) {
      break;
    }
    mv_alias.push_back('_');
  }
  if (mv_tbl != nullptr) {
    const Schema& mv_sc = mv_tbl->GetSchema();
    std::vector<std::vector<std::string>> ukeys;
    std::vector<std::string> pk_cols;
    for (size_t i = 0; i < mv_sc.ColumnCount(); ++i) {
      const Column& col = mv_sc.GetColumn(i);
      if (col.GetConstraint().ctype == Constraint::kPrimaryKey) {
        pk_cols.push_back(col.Name().name);
      } else if (col.GetConstraint().ctype == Constraint::kUnique) {
        ukeys.push_back({col.Name().name});
      }
    }
    if (!pk_cols.empty() && std::ranges::find(ukeys, pk_cols) == ukeys.end()) {
      ukeys.push_back(std::move(pk_cols));
    }
    for (size_t ii = 0; ii < mv_tbl->IndexCount(); ++ii) {
      const Index& idx = mv_tbl->GetIndex(ii);
      if (!idx.IsUnique()) {
        continue;
      }
      std::vector<std::string> cols;
      bool all_valid = !idx.sc_.key_.empty();
      for (slot_t s : idx.sc_.key_) {
        if (s >= mv_sc.ColumnCount()) {
          all_valid = false;
          break;
        }
        cols.push_back(mv_sc.GetColumn(s).Name().name);
      }
      if (all_valid && !cols.empty() &&
          std::ranges::find(ukeys, cols) == ukeys.end()) {
        ukeys.push_back(std::move(cols));
      }
    }
    if (!memo.RegisterAuxTableSchema(mv_alias, mv_sc, ukeys)) {
      return cascades::kInvalidGroup;
    }
  } else if (!memo.RegisterAuxRelation(mv_alias)) {
    return cascades::kInvalidGroup;
  }
  rctx.tables.try_emplace(mv_alias, mv_tbl);
  rctx.statistics.try_emplace(mv_alias, mv_stats);

  std::vector<Expression> qual_filters;
  qual_filters.reserve(comp_filters.size());
  std::vector<std::string> filter_keys;
  filter_keys.reserve(comp_filters.size());
  for (const Expression& f : comp_filters) {
    bool ok = true;
    Expression qf = RewriteExprCols(
        f,
        [&](const ColumnName& c) -> std::optional<Expression> {
          return ColumnValueExp(ColumnName(mv_alias, c.name));
        },
        &ok);
    if (!ok) {
      return cascades::kInvalidGroup;
    }
    filter_keys.push_back(ExprTagKey(f));
    qual_filters.push_back(std::move(qf));
  }
  std::ranges::sort(filter_keys);
  std::string tag = "mv_scan:" + std::to_string(mv_alias.size()) + ":" +
                    mv_alias + ":" + std::to_string(filter_keys.size()) + ":";
  for (const std::string& fk : filter_keys) {
    tag += std::to_string(fk.size()) + ":" + fk + ";";
  }
  const GroupId scan_g = memo.EnsureDerivedGroup({mv_alias}, tag);
  if (scan_g == cascades::kInvalidGroup) {
    return cascades::kInvalidGroup;
  }
  if (memo.Get(scan_g).expressions.empty() && !qual_filters.empty() &&
      !memo.MergeScanFilter(scan_g, FoldAnd(qual_filters))) {
    return cascades::kInvalidGroup;
  }
  if (!memo.AddExpression(scan_g,
                          LogicalExpression{.operation = LogicalOperator::kScan,
                                            .table = mv_alias}) &&
      memo.Get(scan_g).expressions.empty()) {
    return cascades::kInvalidGroup;
  }
  *mv_alias_out = std::move(mv_alias);
  return scan_g;
}

bool HasUniqueKeyCovered(
    const Memo& memo, const RuleContext& rctx, const std::string& orig_alias,
    const std::unordered_set<std::string>& covered_cols_low) {
  if (covered_cols_low.empty()) {
    return false;
  }
  const auto key_covered = [&](const std::vector<std::string>& key) {
    return !key.empty() &&
           std::ranges::all_of(key, [&](const std::string& col) {
             return covered_cols_low.contains(AsciiToLower(col));
           });
  };
  const auto& uks = memo.GetTableUniqueKeys();
  const std::string low_alias = AsciiToLower(orig_alias);
  for (const auto& [rel, keys] : uks) {
    if (AsciiToLower(rel) == low_alias &&
        std::ranges::any_of(keys, key_covered)) {
      return true;
    }
  }
  const auto tit = rctx.tables.find(orig_alias);
  if (tit == rctx.tables.end() || tit->second == nullptr) {
    return false;
  }
  const Table& tbl = *tit->second;
  const Schema& sc = tbl.GetSchema();
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const Column& c = sc.GetColumn(i);
    if (c.GetConstraint().ctype == Constraint::kPrimaryKey &&
        covered_cols_low.contains(AsciiToLower(c.Name().name))) {
      return true;
    }
  }
  for (size_t i = 0; i < tbl.IndexCount(); ++i) {
    const Index& idx = tbl.GetIndex(i);
    if (!idx.IsUnique() || idx.sc_.key_.empty()) {
      continue;
    }
    bool all = true;
    for (const slot_t slot : idx.sc_.key_) {
      if (slot >= sc.ColumnCount() || !covered_cols_low.contains(AsciiToLower(
                                          sc.GetColumn(slot).Name().name))) {
        all = false;
        break;
      }
    }
    if (all) {
      return true;
    }
  }
  return false;
}

bool TryInjectAggForMapping(
    Memo& memo, GroupId agg_group, const LogicalExpression& agg_expr,
    const QuerySpjg& q_spjg,
    const std::vector<std::pair<ColumnName, ColumnName>>& q_eqs,
    const std::vector<Expression>& q_res, const MatViewCandidate& cand,
    const std::unordered_map<std::string, std::string>& mv_to_q,
    RuleContext& rctx, const std::shared_ptr<Table>& mv_tbl,
    const std::shared_ptr<TableStatistics>& mv_stats) {
  std::unordered_set<std::string> mv_alias_set;
  mv_alias_set.reserve(mv_to_q.size());
  for (const auto& [_, q_low] : mv_to_q) {
    mv_alias_set.insert(q_low);
  }
  std::unordered_map<std::string, std::string> low_to_orig;
  low_to_orig.reserve(q_spjg.tables.size());
  QuerySpjg mv_spjg;
  std::vector<std::string> extra_aliases_low;
  for (const auto& [alias, phys] : q_spjg.tables) {
    const std::string low = AsciiToLower(alias);
    low_to_orig.emplace(low, alias);
    if (mv_alias_set.contains(low)) {
      mv_spjg.tables.emplace_back(alias, phys);
    } else {
      extra_aliases_low.push_back(low);
    }
  }
  if (mv_spjg.tables.size() != cand.base_tables.size()) {
    return false;
  }
  const bool has_extra = !extra_aliases_low.empty();

  std::vector<std::pair<ColumnName, ColumnName>> mv_eqs;
  std::vector<std::pair<ColumnName, ColumnName>> extra_eqs;
  if (!has_extra) {
    mv_eqs = q_eqs;
  } else {
    for (const auto& eq : q_eqs) {
      const bool l_mv = mv_alias_set.contains(eq.first.schema);
      const bool r_mv = mv_alias_set.contains(eq.second.schema);
      if (l_mv && r_mv) {
        mv_eqs.push_back(eq);
      } else {
        extra_eqs.push_back(eq);
      }
    }
  }

  std::unordered_set<const ExpressionBase*> extra_scan_ptrs;
  for (const std::string& elow : extra_aliases_low) {
    if (const auto it = q_spjg.scan_filter_ptrs.find(elow);
        it != q_spjg.scan_filter_ptrs.end()) {
      extra_scan_ptrs.insert(it->second.begin(), it->second.end());
    }
  }
  std::vector<Expression> mv_res;
  std::vector<Expression> extra_res;
  if (!has_extra) {
    mv_res = q_res;
  } else {
    for (const Expression& qp : q_res) {
      bool ok = true;
      bool any_col = false;
      bool all_mv = true;
      (void)RewriteExprCols(
          qp,
          [&](const ColumnName& c) -> std::optional<Expression> {
            auto r = ResolveColRef(c, q_spjg.tables, rctx);
            if (!r.has_value()) {
              return std::nullopt;
            }
            any_col = true;
            if (!mv_alias_set.contains(r->schema)) {
              all_mv = false;
            }
            return ColumnValueExp(*r);
          },
          &ok);
      if (!ok) {
        return false;
      }
      if (any_col && all_mv && !extra_scan_ptrs.contains(qp.get())) {
        mv_res.push_back(qp);
      } else if (!extra_scan_ptrs.contains(qp.get())) {
        extra_res.push_back(qp);
      }
    }
  }

  MvMatchCore core;
  if (!MatchMvCore(mv_spjg, mv_eqs, mv_res, cand, mv_to_q, rctx, &core)) {
    return false;
  }
  auto resolve_mv_gb_idx = [&](const ColumnName& raw) {
    return ResolveMvCol(core, raw, mv_spjg, cand, mv_to_q, rctx);
  };

  // For SPJG back-join, iteratively peel each extra table `e` joined via
  // non-null-safe inner equi-join(s) covering a proven unique key of `e` to
  // exposed MV group-by columns (or already-peeled extra tables). Because each
  // MV group row matches at most one row of `e` (and the predicate depends
  // strictly on MV group-by columns), joining `e` above the MV preserves exact
  // bag multiplicity and group membership.
  struct PeeledExtra {
    std::string low_alias;
    std::string orig_alias;
    GroupId scan_gid{cascades::kInvalidGroup};
    std::vector<std::pair<ColumnName, ColumnName>> eqs;
  };
  std::vector<PeeledExtra> peeled;
  if (has_extra) {
    std::unordered_set<std::string> avail = mv_alias_set;
    std::vector<uint8_t> eq_used(extra_eqs.size(), 0);
    std::vector<std::string> remaining = extra_aliases_low;
    peeled.reserve(extra_aliases_low.size());
    while (!remaining.empty()) {
      bool progressed = false;
      for (size_t ri = 0; ri < remaining.size(); ++ri) {
        const std::string& elow = remaining[ri];
        const auto tgit = q_spjg.table_groups.find(elow);
        const auto loit = low_to_orig.find(elow);
        if (tgit == q_spjg.table_groups.end() || loit == low_to_orig.end()) {
          return false;
        }
        const GroupId egid = memo.FindGroup(tgit->second);
        if (egid >= memo.GroupCount() || memo.Get(egid).relations.size() != 1) {
          return false;
        }
        std::unordered_set<std::string> covered_cols;
        std::vector<size_t> matched_eq_indices;
        bool bad_eq = false;
        for (size_t ei = 0; ei < extra_eqs.size(); ++ei) {
          if (eq_used[ei] != 0) {
            continue;
          }
          const auto& [lc, rc] = extra_eqs[ei];
          if (lc.schema == elow && rc.schema == elow) {
            matched_eq_indices.push_back(ei);
            continue;
          }
          const ColumnName* e_side = nullptr;
          const ColumnName* o_side = nullptr;
          if (lc.schema == elow && avail.contains(rc.schema)) {
            e_side = &lc;
            o_side = &rc;
          } else if (rc.schema == elow && avail.contains(lc.schema)) {
            e_side = &rc;
            o_side = &lc;
          } else {
            continue;
          }
          if (mv_alias_set.contains(o_side->schema) &&
              !resolve_mv_gb_idx(*o_side).has_value()) {
            bad_eq = true;
            break;
          }
          covered_cols.insert(AsciiToLower(e_side->name));
          matched_eq_indices.push_back(ei);
        }
        if (bad_eq || matched_eq_indices.empty() ||
            !HasUniqueKeyCovered(memo, rctx, loit->second, covered_cols)) {
          continue;
        }
        PeeledExtra pe{
            .low_alias = elow, .orig_alias = loit->second, .scan_gid = egid};
        for (size_t ei : matched_eq_indices) {
          eq_used[ei] = 1;
          pe.eqs.push_back(extra_eqs[ei]);
        }
        peeled.push_back(std::move(pe));
        avail.insert(elow);
        remaining.erase(remaining.begin() + static_cast<std::ptrdiff_t>(ri));
        progressed = true;
        break;
      }
      if (!progressed) {
        return false;
      }
    }
    if (std::ranges::any_of(eq_used, [](uint8_t u) { return u == 0; })) {
      return false;
    }
  }

  UnionFind uf_all = core.uf_q;
  for (const auto& [a, b] : extra_eqs) {
    uf_all.Unite(CanonicalColKey(a), CanonicalColKey(b));
  }

  // 4. Verify every query group key resolves to an exposed MV group-by column
  // (or an extra back-joined table column) and determine whether rollup is
  // required.
  const auto& q_gkeys = agg_expr.grouping_sets.empty() ? agg_expr.partition_by
                                                       : agg_expr.grouping_sets;
  struct ResolvedKey {
    bool is_mv{false};
    size_t mv_gb_idx{0};
    ColumnName extra_col;
    std::string canon_key;
  };
  std::vector<ResolvedKey> q_keys;
  q_keys.reserve(q_gkeys.size());
  std::set<size_t> used_mv_gb;
  for (const auto& gk : q_gkeys) {
    if (!gk || gk->Type() != TypeTag::kColumnValue) {
      return false;
    }
    const ColumnName& raw = gk->AsColumnValue().GetColumnName();
    auto res = ResolveColRef(raw, q_spjg.tables, rctx);
    if (!res.has_value()) {
      return false;
    }
    if (mv_alias_set.contains(res->schema)) {
      auto gi = resolve_mv_gb_idx(*res);
      if (!gi.has_value()) {
        return false;
      }
      q_keys.push_back({.is_mv = true,
                        .mv_gb_idx = *gi,
                        .canon_key = "m:" + std::to_string(*gi)});
      used_mv_gb.insert(*gi);
    } else {
      const auto loit = low_to_orig.find(res->schema);
      if (loit == low_to_orig.end()) {
        return false;
      }
      const std::string ckey = CanonicalColKey(*res);
      for (const std::string& mem : uf_all.ClassMembers(ckey)) {
        if (const auto mit = core.qcol_to_mv_col.find(mem);
            mit != core.qcol_to_mv_col.end()) {
          used_mv_gb.insert(mit->second);
        }
      }
      q_keys.push_back({.is_mv = false,
                        .extra_col = ColumnName(loit->second, res->name),
                        .canon_key = "e:" + ckey});
    }
  }
  if (agg_expr.target_list.empty()) {
    return false;
  }
  const bool need_rollup =
      used_mv_gb.size() < cand.group_by_cols.size() ||
      (q_gkeys.empty() && (!core.comp_filters.empty() || !peeled.empty()));

  // Validate extra residuals are immutable and reference only exposed MV cols
  // or peeled extra table cols.
  for (const Expression& ep : extra_res) {
    const EffectSummary eff = SummarizeEffects(ep);
    if (eff.volatility != Volatility::kImmutable || eff.has_query ||
        eff.has_lambda || eff.has_window || eff.has_param_slot) {
      return false;
    }
    bool ok = true;
    (void)RewriteExprCols(
        ep,
        [&](const ColumnName& c) -> std::optional<Expression> {
          auto r = ResolveColRef(c, q_spjg.tables, rctx);
          if (!r.has_value()) {
            return std::nullopt;
          }
          if (mv_alias_set.contains(r->schema) &&
              !resolve_mv_gb_idx(*r).has_value()) {
            return std::nullopt;
          }
          return ColumnValueExp(*r);
        },
        &ok);
    if (!ok) {
      return false;
    }
  }

  // 5. Match every output/aggregate expression in `agg_expr.target_list`.
  // Aggregate arguments must resolve strictly against the MV base tables so
  // aggregations over back-joined tables (which are not pre-aggregated in the
  // MV) are rejected.
  UnionFind& uf_mv_q = core.uf_q;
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
            auto r = ResolveColRef(c, mv_spjg.tables, rctx);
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
          if (q_child->Type() != TypeTag::kColumnValue || !mva.input_expr ||
              mva.input_expr->Type() != TypeTag::kColumnValue) {
            continue;
          }
          auto qc = ResolveColRef(q_child->AsColumnValue().GetColumnName(),
                                  mv_spjg.tables, rctx);
          const ColumnName& mc_raw =
              mva.input_expr->AsColumnValue().GetColumnName();
          const ColumnName mc(MapAlias(mc_raw.schema, mv_to_q),
                              AsciiToLower(mc_raw.name));
          if (!qc.has_value() ||
              !uf_mv_q.Connected(CanonicalColKey(*qc), CanonicalColKey(mc)) ||
              !ColumnsCompatible(LookupColumnMeta(*qc, mv_spjg.tables, rctx),
                                 LookupColumnMeta(mc, mv_spjg.tables, rctx))) {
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
    size_t mv_count_idx{0};
    ValueType avg_type{ValueType::kNull};
  };
  std::vector<MatchedAgg> matched_aggs;
  matched_aggs.reserve(agg_expr.target_list.size());
  for (const auto& ne : agg_expr.target_list) {
    if (!ne.expression || ne.expression->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const auto& agg = ne.expression->AsAggregateExpression();
    if (agg.GetType() == AggregationType::kAvg) {
      if (!IsSupportedSpjgAvg(agg)) {
        return false;
      }
      const std::optional<size_t> s_idx =
          find_mv_agg(AggregationType::kSum, false, agg.Child());
      if (!s_idx.has_value()) {
        return false;
      }
      const std::optional<ValueType> s_type = mv_output_type(*s_idx);
      if (!s_type.has_value() ||
          (*s_type != ValueType::kNumeric &&
           (*s_type != ValueType::kDouble || need_rollup))) {
        return false;
      }
      std::optional<size_t> c_idx =
          find_mv_agg(AggregationType::kCount, false, agg.Child());
      if (!c_idx.has_value() && agg.Child()->Type() == TypeTag::kColumnValue) {
        const auto qc = ResolveColRef(
            agg.Child()->AsColumnValue().GetColumnName(), mv_spjg.tables, rctx);
        const Column* meta = qc.has_value()
                                 ? LookupColumnMeta(*qc, mv_spjg.tables, rctx)
                                 : nullptr;
        if (meta != nullptr && meta->IsNotNull()) {
          c_idx = find_mv_agg(AggregationType::kCount, true, nullptr);
        }
      }
      if (!c_idx.has_value() || mv_output_type(*c_idx) != ValueType::kInt64) {
        return false;
      }
      matched_aggs.push_back({.out_name = ne.name,
                              .mv_agg_idx = *s_idx,
                              .q_type = AggregationType::kAvg,
                              .mv_count_idx = *c_idx,
                              .avg_type = *s_type});
      continue;
    }
    if (!IsSupportedSpjgAgg(agg)) {
      return false;
    }
    const bool q_star =
        agg.GetType() == AggregationType::kCount && IsStarArg(agg.Child());
    const std::optional<size_t> hit =
        find_mv_agg(agg.GetType(), q_star, agg.Child());
    if (!hit.has_value()) {
      return false;
    }
    matched_aggs.push_back(
        {.out_name = ne.name, .mv_agg_idx = *hit, .q_type = agg.GetType()});
  }

  // 6. Emit logical MV scan (+ optional back-joins / selection / rollup agg)
  // and bridge into `agg_group` via `kProjection` matching
  // `AggregationPlan::GenerateSchema()`.
  std::string mv_alias;
  GroupId cur_g = EnsureMvScanGroup(memo, cand, mv_tbl, mv_stats,
                                    core.comp_filters, rctx, &mv_alias);
  if (cur_g == cascades::kInvalidGroup) {
    return false;
  }
  auto rewrite_after_mv =
      [&](const ColumnName& c) -> std::optional<Expression> {
    auto r = ResolveColRef(c, q_spjg.tables, rctx);
    if (!r.has_value()) {
      return std::nullopt;
    }
    if (mv_alias_set.contains(r->schema)) {
      auto gi = resolve_mv_gb_idx(*r);
      if (!gi.has_value()) {
        return std::nullopt;
      }
      return ColumnValueExp(
          ColumnName(mv_alias, cand.group_by_output_cols[*gi]));
    }
    const auto loit = low_to_orig.find(r->schema);
    if (loit == low_to_orig.end()) {
      return std::nullopt;
    }
    return ColumnValueExp(ColumnName(loit->second, r->name));
  };
  auto rewrite_expr = [&](const Expression& e) -> Expression {
    bool ok = true;
    Expression out = RewriteExprCols(e, rewrite_after_mv, &ok);
    return ok ? out : Expression{};
  };

  std::vector<std::string> cur_rels = {mv_alias};
  for (const PeeledExtra& pe : peeled) {
    std::vector<Expression> jparts;
    jparts.reserve(pe.eqs.size());
    std::string jtag = "mv_bjoin:" + std::to_string(cur_g) + ":" +
                       std::to_string(pe.scan_gid) + ":";
    for (const auto& [lc, rc] : pe.eqs) {
      Expression ql = rewrite_expr(ColumnValueExp(lc));
      Expression qr = rewrite_expr(ColumnValueExp(rc));
      if (!ql || !qr) {
        return false;
      }
      Expression eq = BinaryExpressionExp(
          std::move(ql), BinaryOperation::kEquals, std::move(qr));
      jtag += ExprTagKey(eq) + ";";
      jparts.push_back(std::move(eq));
    }
    std::vector<std::string> next_rels = cur_rels;
    for (const std::string& r : memo.Get(pe.scan_gid).relations) {
      next_rels.push_back(r);
    }
    const GroupId next_g = memo.EnsureDerivedGroup(next_rels, jtag);
    if (next_g == cascades::kInvalidGroup) {
      return false;
    }
    if (!memo.AddExpression(
            next_g, LogicalExpression{.operation = LogicalOperator::kJoin,
                                      .children = {cur_g, pe.scan_gid},
                                      .predicate = FoldAnd(jparts),
                                      .join_type = 0}) &&
        memo.Get(next_g).expressions.empty()) {
      return false;
    }
    cur_g = next_g;
    cur_rels = std::move(next_rels);
  }
  if (!extra_res.empty()) {
    std::vector<Expression> rparts;
    rparts.reserve(extra_res.size());
    std::string stag = "mv_sel:" + std::to_string(cur_g) + ":";
    for (const Expression& ep : extra_res) {
      Expression rep = rewrite_expr(ep);
      if (!rep) {
        return false;
      }
      stag += ExprTagKey(rep) + ";";
      rparts.push_back(std::move(rep));
    }
    const GroupId sel_g = memo.EnsureDerivedGroup(cur_rels, stag);
    if (sel_g == cascades::kInvalidGroup) {
      return false;
    }
    if (!memo.AddExpression(
            sel_g, LogicalExpression{.operation = LogicalOperator::kSelection,
                                     .children = {cur_g},
                                     .predicate = FoldAnd(rparts)}) &&
        memo.Get(sel_g).expressions.empty()) {
      return false;
    }
    cur_g = sel_g;
  }

  auto derive_avg = [](Expression sum, Expression count, ValueType type) {
    Expression denom = std::make_shared<CastExpression>(
        FunctionCallExp(
            "nullif", {std::move(count), ConstantValueExp(Value(int64_t{0}))}),
        type == ValueType::kNumeric ? "NUMERIC" : "FLOAT64");
    return BinaryExpressionExp(std::move(sum), BinaryOperation::kDivide,
                               std::move(denom));
  };
  auto out_key_name = [](const Expression& k, size_t idx) -> std::string {
    if (k->Type() == TypeTag::kColumnValue) {
      const ColumnName& cn = k->AsColumnValue().GetColumnName();
      return cn.schema.empty() ? cn.name : (cn.schema + "." + cn.name);
    }
    return "group_key_" + std::to_string(idx);
  };
  auto key_expr_after_mv = [&](const ResolvedKey& rk) -> Expression {
    if (rk.is_mv) {
      return ColumnValueExp(
          ColumnName(mv_alias, cand.group_by_output_cols[rk.mv_gb_idx]));
    }
    return ColumnValueExp(rk.extra_col);
  };

  std::vector<NamedExpression> proj_items;
  proj_items.reserve(q_gkeys.size() + matched_aggs.size());
  GroupId proj_child = cur_g;
  if (!need_rollup) {
    for (size_t i = 0; i < q_gkeys.size(); ++i) {
      proj_items.emplace_back(out_key_name(q_gkeys[i], i),
                              key_expr_after_mv(q_keys[i]));
    }
    for (const auto& ma : matched_aggs) {
      Expression expr = ColumnValueExp(
          ColumnName(mv_alias, cand.agg_outputs[ma.mv_agg_idx].output_col));
      if (ma.q_type == AggregationType::kAvg) {
        expr = derive_avg(
            std::move(expr),
            ColumnValueExp(ColumnName(
                mv_alias, cand.agg_outputs[ma.mv_count_idx].output_col)),
            ma.avg_type);
      }
      proj_items.emplace_back(ma.out_name, std::move(expr));
    }
  } else {
    // Stage distinct rollup keys and referenced MV aggregate columns under
    // collision-free bare names so `ImplAggregation`'s bare group-key naming
    // never collides across `mv_alias` and back-joined tables.
    std::vector<NamedExpression> pre_items;
    std::unordered_map<std::string, std::string> canon_to_alias;
    std::vector<Expression> rollup_gkeys;
    std::string rtag = "mv_agg:" + std::to_string(cur_g) + ":";
    for (const ResolvedKey& rk : q_keys) {
      const auto [it, ins] = canon_to_alias.emplace(
          rk.canon_key, "$mvk_" + std::to_string(canon_to_alias.size()));
      if (ins) {
        pre_items.emplace_back(it->second, key_expr_after_mv(rk));
        rollup_gkeys.push_back(ColumnValueExp(ColumnName("", it->second)));
        rtag += rk.canon_key + ",";
      }
    }
    std::unordered_map<size_t, std::string> agg_idx_to_alias;
    auto stage_mv_agg_col = [&](size_t idx) -> const std::string& {
      const auto [it, ins] = agg_idx_to_alias.emplace(
          idx, "$mva_" + std::to_string(agg_idx_to_alias.size()));
      if (ins) {
        pre_items.emplace_back(
            it->second, ColumnValueExp(ColumnName(
                            mv_alias, cand.agg_outputs[idx].output_col)));
      }
      return it->second;
    };
    std::vector<NamedExpression> rollup_targets;
    std::vector<std::string> agg_out_cols;
    std::vector<std::string> avg_count_cols(matched_aggs.size());
    agg_out_cols.reserve(matched_aggs.size());
    rtag += "|";
    for (size_t i = 0; i < matched_aggs.size(); ++i) {
      const auto& ma = matched_aggs[i];
      const std::string& staged_val = stage_mv_agg_col(ma.mv_agg_idx);
      AggregationType rtype = ma.q_type;
      if (ma.q_type == AggregationType::kCount) {
        rtype = AggregationType::kSum;
      }
      if (ma.q_type == AggregationType::kAvg) {
        rtype = AggregationType::kSum;
        const std::string& staged_cnt = stage_mv_agg_col(ma.mv_count_idx);
        avg_count_cols[i] = "$mvr_c" + std::to_string(i);
        rollup_targets.emplace_back(
            avg_count_cols[i],
            std::make_shared<AggregateExpression>(
                AggregationType::kSum,
                ColumnValueExp(ColumnName("", staged_cnt)), false));
      }
      const std::string rname = "$mvr_" + std::to_string(i);
      rollup_targets.emplace_back(
          rname, std::make_shared<AggregateExpression>(
                     rtype, ColumnValueExp(ColumnName("", staged_val)), false));
      agg_out_cols.push_back(rname);
      rtag += std::to_string(static_cast<int>(ma.q_type)) + ":" +
              std::to_string(ma.mv_agg_idx) + ";";
    }
    const GroupId pre_g =
        memo.EnsureDerivedGroup(cur_rels, "mv_pre" + rtag.substr(2));
    if (pre_g == cascades::kInvalidGroup) {
      return false;
    }
    if (!memo.AddExpression(
            pre_g, LogicalExpression{.operation = LogicalOperator::kProjection,
                                     .children = {cur_g},
                                     .target_list = std::move(pre_items)}) &&
        memo.Get(pre_g).expressions.empty()) {
      return false;
    }
    const GroupId ragg_g = memo.EnsureDerivedGroup(cur_rels, rtag);
    if (ragg_g == cascades::kInvalidGroup) {
      return false;
    }
    if (!memo.AddExpression(
            ragg_g,
            LogicalExpression{.operation = LogicalOperator::kAggregation,
                              .children = {pre_g},
                              .grouping_sets = std::move(rollup_gkeys),
                              .target_list = std::move(rollup_targets)}) &&
        memo.Get(ragg_g).expressions.empty()) {
      return false;
    }
    proj_child = ragg_g;
    for (size_t i = 0; i < q_gkeys.size(); ++i) {
      proj_items.emplace_back(out_key_name(q_gkeys[i], i),
                              ColumnValueExp(ColumnName(
                                  "", canon_to_alias.at(q_keys[i].canon_key))));
    }
    for (size_t i = 0; i < matched_aggs.size(); ++i) {
      const auto& ma = matched_aggs[i];
      Expression expr = ColumnValueExp(ColumnName("", agg_out_cols[i]));
      if (q_gkeys.empty() && ma.q_type == AggregationType::kCount) {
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

  StatusOr<bool> added = memo.TryAddExpression(
      agg_group, LogicalExpression{.operation = LogicalOperator::kProjection,
                                   .children = {proj_child},
                                   .target_list = std::move(proj_items)});
  return added.HasValue() && added.Value();
}

// SPJ view: every query output in `outputs` (query-side expression + output
// name) is recomputed over the MV's logical `kScan` group.
bool TryInjectSpjForMapping(
    Memo& memo, GroupId gid, const std::vector<NamedExpression>& outputs,
    const QuerySpjg& q_spjg,
    const std::vector<std::pair<ColumnName, ColumnName>>& q_eqs,
    const std::vector<Expression>& q_res, const MatViewCandidate& cand,
    const std::unordered_map<std::string, std::string>& mv_to_q,
    RuleContext& rctx, const std::shared_ptr<Table>& mv_tbl,
    const std::shared_ptr<TableStatistics>& mv_stats) {
  MvMatchCore core;
  if (!MatchMvCore(q_spjg, q_eqs, q_res, cand, mv_to_q, rctx, &core)) {
    return false;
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
      return false;
    }
    items.emplace_back(ne.name, std::move(rw));
  }
  std::string mv_alias;
  const GroupId scan_g = EnsureMvScanGroup(memo, cand, mv_tbl, mv_stats,
                                           core.comp_filters, rctx, &mv_alias);
  if (scan_g == cascades::kInvalidGroup) {
    return false;
  }
  for (NamedExpression& ne : items) {
    bool ok = true;
    ne.expression = RewriteExprCols(
        ne.expression,
        [&](const ColumnName& c) -> std::optional<Expression> {
          return ColumnValueExp(ColumnName(mv_alias, c.name));
        },
        &ok);
    if (!ok) {
      return false;
    }
  }
  StatusOr<bool> added = memo.TryAddExpression(
      gid, LogicalExpression{.operation = LogicalOperator::kProjection,
                             .children = {scan_g},
                             .target_list = std::move(items)});
  return added.HasValue() && added.Value();
}

bool QueryReferencesMv(const MatViewCandidate& cand, const RuleContext& rctx) {
  const std::string mv_low = AsciiToLower(cand.mv_name);
  for (const auto& [rel, tbl] : rctx.tables) {
    if (rel.starts_with(kMvAliasPrefix)) {
      continue;
    }
    if (tbl != nullptr && AsciiToLower(tbl->GetSchema().Name()) == mv_low) {
      return true;
    }
  }
  return false;
}

// Enumerates table injections MV -> query (same physical table, up to
// kMaxBijectionTries complete mappings) and stops at the first mapping for
// which `try_apply` returns true.
template <typename TryApply>
bool TryFirstInjection(const MatViewCandidate& cand, const QuerySpjg& q_spjg,
                       const TryApply& try_apply) {
  std::vector<uint8_t> used(q_spjg.tables.size(), 0);
  std::unordered_map<std::string, std::string> mv_to_q;
  size_t tries = 0;
  auto dfs = [&](auto&& self, size_t mi) -> bool {
    if (tries >= kMaxBijectionTries) {
      return false;
    }
    if (mi == cand.base_tables.size()) {
      ++tries;
      return try_apply(mv_to_q);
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
  return dfs(dfs, 0);
}

bool TryInjectForCandidate(Memo& memo, GroupId agg_group,
                           const LogicalExpression& agg_expr,
                           const MatViewCandidate& cand, RuleContext& rctx) {
  if (!cand.is_grouped || cand.mv_name.empty() || cand.base_tables.empty() ||
      cand.base_tables.size() > kMaxSpjgTables ||
      agg_expr.children.size() != 1 || rctx.transaction == nullptr) {
    return false;
  }
  const cascades::Group& agrp = memo.Get(agg_group);
  if (agrp.tag.starts_with(kMvTagPrefix) || agrp.sample_barrier ||
      agrp.branch_local ||
      (agg_expr.predicate.has_value() && *agg_expr.predicate &&
       !IsConstTrueExpr(*agg_expr.predicate)) ||
      (agrp.filter && !IsConstTrueExpr(agrp.filter)) ||
      rctx.transaction->ResolveTempTableName(cand.mv_name).has_value() ||
      QueryReferencesMv(cand, rctx)) {
    return false;
  }
  QuerySpjg q_spjg;
  std::unordered_set<std::string> seen_aliases;
  if (!ExtractSpjgFromGroup(memo, agg_expr.children[0], rctx, &q_spjg,
                            &seen_aliases, 0)) {
    return false;
  }
  if (q_spjg.tables.size() < cand.base_tables.size()) {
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
  const std::shared_ptr<Table> mv_tbl = mv_tbl_or.MoveValue();
  const std::shared_ptr<TableStatistics> mv_st = mv_st_or.MoveValue();

  return TryFirstInjection(
      cand, q_spjg,
      [&](const std::unordered_map<std::string, std::string>& mv_to_q) {
        return TryInjectAggForMapping(memo, agg_group, agg_expr, q_spjg, q_eqs,
                                      q_res, cand, mv_to_q, rctx, mv_tbl,
                                      mv_st);
      });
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
// target list over the view, (b) an inner-join group covering the view's
// tables, and (c) a single-table scan group (during `SearchEngine::Optimize`,
// existing groups' `Group::filter` is frozen; any filter pushdown creates a new
// derived group via `AttachDerivedScanFilter` copying only `kScan` entries).
bool TryInjectSpjForCandidate(Memo& memo, GroupId gid,
                              const LogicalExpression& le,
                              const MatViewCandidate& cand, RuleContext& rctx) {
  if (cand.is_grouped || cand.mv_name.empty() || cand.base_tables.empty() ||
      cand.base_tables.size() > kMaxSpjgTables || rctx.transaction == nullptr) {
    return false;
  }
  const cascades::Group& grp = memo.Get(gid);
  if (grp.tag.starts_with(kMvTagPrefix) || grp.sample_barrier ||
      grp.branch_local ||
      rctx.transaction->ResolveTempTableName(cand.mv_name).has_value() ||
      QueryReferencesMv(cand, rctx)) {
    return false;
  }
  QuerySpjg q_spjg;
  std::unordered_set<std::string> seen_aliases;
  std::vector<NamedExpression> outputs;
  if (le.operation == LogicalOperator::kProjection) {
    if ((grp.filter && !IsConstTrueExpr(grp.filter)) ||
        le.children.size() != 1 || le.target_list.empty() ||
        le.children[0] >= memo.GroupCount() ||
        memo.Get(memo.FindGroup(le.children[0]))
            .tag.starts_with(kMvTagPrefix) ||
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
  } else if (le.operation == LogicalOperator::kJoin ||
             le.operation == LogicalOperator::kScan) {
    if (le.operation == LogicalOperator::kJoin) {
      if ((grp.filter && !IsConstTrueExpr(grp.filter)) || !grp.tag.empty() ||
          grp.relations.size() < 2 ||
          le.join_type != static_cast<uint8_t>(JoinKind::kInner)) {
        return false;
      }
    } else {
      if (cand.base_tables.size() != 1 || grp.relations.size() != 1 ||
          le.table.starts_with(kMvAliasPrefix) ||
          grp.tag.starts_with("self_join_win_base:") ||
          grp.relations[0].starts_with(kMvAliasPrefix)) {
        return false;
      }
    }
    if (!ExtractSpjgFromGroup(memo, gid, rctx, &q_spjg, &seen_aliases, 0)) {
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
  const std::shared_ptr<Table> mv_tbl = mv_tbl_or.MoveValue();
  const std::shared_ptr<TableStatistics> mv_st = mv_st_or.MoveValue();
  return TryFirstInjection(
      cand, q_spjg,
      [&](const std::unordered_map<std::string, std::string>& mv_to_q) {
        return TryInjectSpjForMapping(memo, gid, outputs, q_spjg, q_eqs, q_res,
                                      cand, mv_to_q, rctx, mv_tbl, mv_st);
      });
}

}  // namespace

size_t InjectMatViewAlternativesForExpr(
    Memo& memo, GroupId gid, const LogicalExpression& le,
    const std::vector<MatViewCandidate>& candidates, RuleContext& rctx) {
  if (candidates.empty() || gid >= memo.GroupCount()) {
    return 0;
  }
  gid = memo.FindGroup(gid);
  const cascades::Group& grp = memo.Get(gid);
  if (grp.tag.starts_with(kMvTagPrefix) || grp.sample_barrier ||
      grp.branch_local) {
    return 0;
  }
  const bool spj_site = le.operation == LogicalOperator::kProjection ||
                        le.operation == LogicalOperator::kJoin ||
                        le.operation == LogicalOperator::kScan;
  if (le.operation != LogicalOperator::kAggregation && !spj_site) {
    return 0;
  }
  size_t injected = 0;
  for (const MatViewCandidate& cand : candidates) {
    if ((le.operation == LogicalOperator::kAggregation &&
         TryInjectForCandidate(memo, gid, le, cand, rctx)) ||
        (spj_site && TryInjectSpjForCandidate(memo, gid, le, cand, rctx))) {
      ++injected;
    }
  }
  return injected;
}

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
    if (gid >= memo.GroupCount()) {
      continue;
    }
    const GroupId cg = memo.FindGroup(gid);
    if (!visited.insert(cg).second) {
      continue;
    }
    const size_t initial_count = memo.Get(cg).expressions.size();
    for (size_t ei = 0; ei < initial_count; ++ei) {
      const LogicalExpression le = memo.Get(cg).expressions[ei];
      for (GroupId ch : le.children) {
        stack.push_back(ch);
      }
      injected +=
          InjectMatViewAlternativesForExpr(memo, cg, le, candidates, rctx);
    }
  }
  return injected;
}

}  // namespace tinylamb
