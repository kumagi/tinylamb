/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::cascades::rule_detail {
namespace {

namespace rg = std::ranges;
using Op = LogicalOperator;
using Tag = TypeTag;
using BO = BinaryOperation;
using UO = UnaryOperation;
using AT = AggregationType;
using VT = ValueType;
using GId = GroupId;
using GIds = std::initializer_list<GId>;
using LE = LogicalExpression;
using Expr = Expression;
using OptExpr = std::optional<Expr>;
using Col = ColumnName;
using NE = NamedExpression;
using Str = std::string;
using SV = std::string_view;
using StrVec = std::vector<Str>;
using StrSet = std::unordered_set<Str>;
using TVec = std::vector<NE>;

using Bld = RuleBuilder;

GId Derive(Memo& m, const StrVec& rels, SV tag, LE e, GIds forbid,
           GId inherit_from = kInvalidGroup) {
  return Bld{m, inherit_from}.Derive(rels, tag, std::move(e), forbid,
                                     inherit_from != kInvalidGroup);
}
void EmitIf(Memo& m, GId g, LE e) { Bld{m, g}.Emit(std::move(e)); }
TVec SchemaToTargets(const Schema& s, SV def_schema = {}) {
  TVec cols;
  cols.reserve(s.ColumnCount());
  for (size_t i = 0; i < s.ColumnCount(); ++i) {
    Col cn = s.GetColumn(i).Name();
    if (cn.schema.empty() && !def_schema.empty()) {
      cn.schema = Str(def_schema);
    }
    cols.emplace_back(cn.name, ColumnValueExp(cn));
  }
  return cols;
}
OptExpr MapKids(const Expr& e, const auto& fn) {
  std::vector<Expr> kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& k : kids) {
    auto rk = fn(k);
    if (!rk) {
      return std::nullopt;
    }
    k = std::move(*rk);
  }
  return WithExpressionChildren(e, std::move(kids));
}
struct TypedConstBin {
  const Expr* side;
  const Expr* cside;
  BO raw_op;
  bool on_left;
};
std::optional<TypedConstBin> MatchTypedConstBin(const Expr& e, Tag tag,
                                                bool reject_param = true) {
  if (!e || e->Type() != Tag::kBinaryExp ||
      (reject_param && ContainsParameterSlot(e))) {
    return std::nullopt;
  }
  const auto& b = e->AsBinaryExpression();
  if (!b.Left() || !b.Right()) {
    return std::nullopt;
  }
  const bool l = b.Left()->Type() == tag && IsConst(b.Right());
  const bool r = !l && b.Right()->Type() == tag && IsConst(b.Left());
  return (l || r)
             ? std::optional(TypedConstBin{.side = l ? &b.Left() : &b.Right(),
                                           .cside = l ? &b.Right() : &b.Left(),
                                           .raw_op = b.Op(),
                                           .on_left = l})
             : std::nullopt;
}
struct ColConstCmp {
  Col col;
  Value val;
  BO op;
};
std::optional<ColConstCmp> MatchColConstCmp(const Expr& e,
                                            bool reject_param = true) {
  const auto h = MatchTypedConstBin(e, Tag::kColumnValue, reject_param);
  return h ? std::optional(ColConstCmp{
                 .col = ColOf(*h->side),
                 .val = ValOf(*h->cside),
                 .op = h->on_left ? h->raw_op : FlipComparison(h->raw_op)})
           : std::nullopt;
}
bool MemoColIsCI(const Memo& m, const Col& col, const Schema& fallback) {
  auto ci = [](const Column* c) {
    return c != nullptr &&
           CollationOf(c->GetCollation()) == Collation::kCaseInsensitive;
  };
  if (col.name.empty() || col.name == "*") {
    return false;
  }
  if (!col.schema.empty()) {
    if (const Column* c = LookupMemoCol(m, col)) {
      return ci(c);
    }
  } else if (rg::any_of(m.GetTableSchemas(), [&](const auto& kv) {
               return ci(LookupSchemaCol(kv.second, col.name));
             })) {
    return true;
  }
  const int off = fallback.Offset(col);
  return off >= 0 ? ci(&fallback.GetColumn(static_cast<size_t>(off)))
                  : ci(LookupSchemaCol(fallback, col.name));
}
}  // namespace

bool ValuesColumnCompatible(const Column& bc, const Column& fc,
                            const Value* val) {
  const bool col_ok = bc.Type() == fc.Type() &&
                      bc.IsUnsigned() == fc.IsUnsigned() &&
                      bc.GetCollation() == fc.GetCollation();
  const bool val_ok =
      val == nullptr || val->IsNull() ||
      (val->type == fc.Type() && val->IsUnsigned() == fc.IsUnsigned() &&
       val->Collation() == fc.GetCollation());
  return col_ok && val_ok;
}

std::optional<std::vector<NamedExpression>> ExprOutputColumns(const LE& be) {
  // Operators pushed into a set operation still run above each projection.
  // Refer to its outputs, leaving substitution to projection pushdown.
  if (be.operation == Op::kProjection && !be.target_list.empty()) {
    if (be.output_schema.ColumnCount() == be.target_list.size()) {
      return SchemaToTargets(be.output_schema);
    }
    TVec outputs = be.target_list;
    for (size_t i = 0; i < outputs.size(); ++i) {
      auto& out = outputs[i];
      if (out.name.empty()) {
        if (IsCol(out.expression)) {
          continue;
        }
        out.name = "$col" + std::to_string(i);
      }
      out.expression = ColumnValueExp(out.name);
    }
    return outputs;
  }
  if (be.operation == Op::kAggregation) {
    if (be.output_schema.ColumnCount() > 0) {
      return SchemaToTargets(be.output_schema);
    }
    if (be.target_list.empty()) {
      return std::nullopt;
    }
    const auto& gkeys =
        be.grouping_sets.empty() ? be.partition_by : be.grouping_sets;
    const bool has_agg = std::ranges::any_of(be.target_list, [](const NE& t) {
      return t.expression && ContainsAggregate(t.expression);
    });
    TVec outputs;
    if (has_agg) {
      outputs.reserve(gkeys.size() + be.target_list.size());
      for (size_t i = 0; i < gkeys.size(); ++i) {
        const Expr& k = gkeys[i];
        if (!k) {
          return std::nullopt;
        }
        const Str name =
            IsCol(k) ? ColOf(k).name : ("group_key_" + std::to_string(i));
        outputs.emplace_back(name, ColumnValueExp(Col("", name)));
      }
      for (size_t i = 0; i < be.target_list.size(); ++i) {
        const NE& t = be.target_list[i];
        const Str name = !t.name.empty() ? t.name
                                         : (IsCol(t.expression)
                                                ? ColOf(t.expression).name
                                                : "$col" + std::to_string(i));
        outputs.emplace_back(name, ColumnValueExp(Col("", name)));
      }
      return outputs;
    }
    outputs = be.target_list;
    for (size_t i = 0; i < outputs.size(); ++i) {
      auto& out = outputs[i];
      if (out.name.empty()) {
        if (IsCol(out.expression)) {
          continue;
        }
        out.name = "$col" + std::to_string(i);
      }
      out.expression = ColumnValueExp(out.name);
    }
    return outputs;
  }
  if (!be.target_list.empty() || be.output_schema.ColumnCount() > 0) {
    return !be.target_list.empty() ? be.target_list
                                   : SchemaToTargets(be.output_schema);
  }
  if (be.operation == Op::kDerivedPlan && be.derived_plan != nullptr &&
      be.derived_plan->GetSchema().ColumnCount() > 0) {
    return SchemaToTargets(be.derived_plan->GetSchema());
  }
  return std::nullopt;
}

std::optional<std::vector<NamedExpression>> BranchOutputColumns(
    const Memo& memo, const Group& branch) {
  for (const LE& be : branch.expressions) {
    if (auto out = ExprOutputColumns(be)) {
      return out;
    }
  }
  if (branch.relations.size() == 1) {
    const auto& sc = memo.GetTableSchemas();
    if (const auto it = sc.find(branch.relations[0]); it != sc.end()) {
      return SchemaToTargets(it->second, branch.relations[0]);
    }
  }
  return std::nullopt;
}

std::optional<std::vector<std::string>> UnionOutputColumnNames(
    const Memo& memo, const LogicalExpression& u) {
  std::optional<TVec> src =
      u.output_schema.ColumnCount() > 0
          ? std::optional(SchemaToTargets(u.output_schema))
      : !u.target_list.empty()
          ? std::optional(u.target_list)
          : BranchOutputColumns(memo, memo.Get(u.children[0]));
  if (!src) {
    return std::nullopt;
  }
  StrVec out;
  out.reserve(src->size());
  rg::for_each(*src, [&](const NE& t) { out.push_back(t.name); });
  return out;
}

namespace {

std::optional<Expression> RemapUnionExprToBranchImpl(
    const Expression& node, const std::vector<std::string>& union_col_names,
    const std::vector<NamedExpression>& branch_cols, bool require_safe_eval,
    const std::vector<NamedExpression>* allowed_agg_aliases,
    bool allow_count_star) {
  if (!node) {
    return node;
  }
  if (node->Type() != Tag::kColumnValue) {
    const bool is_count_agg =
        node->Type() == Tag::kAggregateExp &&
        node->AsAggregateExpression().GetType() == AggregationType::kCount;
    auto kids = ExpressionChildren(node);
    if (kids.empty()) {
      return node;
    }
    bool changed = false;
    for (size_t i = 0; i < kids.size(); ++i) {
      auto rk = RemapUnionExprToBranchImpl(
          kids[i], union_col_names, branch_cols, require_safe_eval,
          allowed_agg_aliases, is_count_agg && i == 0);
      if (!rk) {
        return std::nullopt;
      }
      if (rk->get() != kids[i].get()) {
        kids[i] = std::move(*rk);
        changed = true;
      }
    }
    return changed ? WithExpressionChildren(node, std::move(kids)) : node;
  }
  const Col& col = ColOf(node);
  if (allow_count_star && col.schema.empty() && col.name == "*") {
    return node;
  }
  auto eq = [&](const Str& s) { return IdentifierEquals(s, col.name); };
  const auto it = rg::find_if(union_col_names, eq);
  if (it == union_col_names.end()) {
    const bool alias =
        allowed_agg_aliases != nullptr && col.schema.empty() &&
        rg::any_of(*allowed_agg_aliases, [&](const NE& t) {
          return !t.name.empty() && IdentifierEquals(t.name, col.name);
        });
    return alias ? OptExpr(node) : std::nullopt;
  }
  if (rg::find_if(it + 1, union_col_names.end(), eq) != union_col_names.end()) {
    return std::nullopt;
  }
  const Expr& rep =
      branch_cols[static_cast<size_t>(it - union_col_names.begin())].expression;
  const bool rep_safe =
      rep &&
      (rep->Type() == Tag::kColumnValue ||
       (rep->Type() == Tag::kConstantValue && !ContainsParameterSlot(rep)) ||
       SummarizeEffects(rep).SafeToDuplicateOrDrop());
  return rep && (!require_safe_eval || rep_safe) ? OptExpr(rep) : std::nullopt;
}

}  // namespace

std::optional<Expression> RemapUnionExprToBranch(
    const Expression& node, const std::vector<std::string>& union_col_names,
    const std::vector<NamedExpression>& branch_cols, bool require_safe_eval,
    const std::vector<NamedExpression>* allowed_agg_aliases) {
  return RemapUnionExprToBranchImpl(node, union_col_names, branch_cols,
                                    require_safe_eval, allowed_agg_aliases,
                                    /*allow_count_star=*/false);
}

namespace {

void InListToSemiJoin(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  constexpr size_t kMinInExpElements = 3;
  constexpr size_t kMinOrElements = 3;
  const bool is_scan = expr.operation == Op::kScan;
  Expr raw_pred;
  GId cid = kInvalidGroup;
  if (is_scan) {
    const Group& grp = m.Get(g);
    if (grp.sample_barrier || grp.relations.size() != 1 || !grp.filter ||
        Tagged(m, g, "in_list_base:") || Tagged(m, g, "or_union_branch:") ||
        Tagged(m, g, "or_union_base:")) {
      return;
    }
    raw_pred = grp.filter;
  } else if (expr.operation == Op::kSelection && expr.children.size() == 1 &&
             expr.children[0] != g && expr.predicate.has_value() &&
             *expr.predicate) {
    cid = expr.children[0];
    raw_pred = *expr.predicate;
  } else {
    return;
  }
  if (ContainsParameterSlot(raw_pred)) {
    return;
  }
  const auto val_compat = [](const Value& v, const std::vector<Value>& vals) {
    return v.Collation() == 0 &&
           (vals.empty() ||
            (v.type == vals[0].type && v.IsUnsigned() == vals[0].IsUnsigned()));
  };
  const auto extract_in = [&](const Expr& e, std::optional<Col>* col_out,
                              std::vector<Value>* vals_out) -> bool {
    if (!e || e->Type() != Tag::kInExp) {
      return false;
    }
    const auto& in = e->AsInExpression();
    if (!IsCol(in.child_) || in.list_.size() < kMinInExpElements) {
      return false;
    }
    std::vector<Value> vs;
    vs.reserve(in.list_.size());
    for (const Expr& item : in.list_) {
      if (!IsConst(item)) {
        return false;
      }
      const Value& v = ValOf(item);
      // In a TRUE-only filter, NULL elements in `x IN (...)` never match.
      if (v.IsNull()) {
        continue;
      }
      if (!val_compat(v, vs)) {
        return false;
      }
      vs.push_back(v);
    }
    if (vs.size() < kMinInExpElements) {
      return false;
    }
    const Col& c = ColOf(in.child_);
    if (const Column* cm = LookupMemoCol(m, c);
        cm != nullptr &&
        (cm->Type() != vs[0].type || cm->IsUnsigned() != vs[0].IsUnsigned())) {
      return false;
    }
    *col_out = c;
    *vals_out = std::move(vs);
    return true;
  };
  std::vector<Value> vals;
  std::optional<Col> tcol;
  std::vector<Expr> rest;
  const auto conjs = SplitConjuncts(raw_pred);
  size_t picked = conjs.size();
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (extract_in(conjs[i], &tcol, &vals)) {
      picked = i;
      break;
    }
  }
  if (picked < conjs.size()) {
    for (size_t i = 0; i < conjs.size(); ++i) {
      if (i != picked) {
        if (!SafePlannerExpression(m, conjs[i])) {
          return;
        }
        rest.push_back(conjs[i]);
      }
    }
  } else if (!is_scan) {
    // Refuse unless every OR branch is a col=const equality on the same column.
    auto collect = [&](auto& self, const Expr& e) -> bool {
      if (!e || e->Type() != Tag::kBinaryExp) {
        return false;
      }
      const auto& b = e->AsBinaryExpression();
      if (b.Op() == BO::kOr) {
        return self(self, b.Left()) && self(self, b.Right());
      }
      const auto cmp = MatchColConstCmp(e, false);
      if (!cmp || cmp->op != BO::kEquals || cmp->val.IsNull() ||
          (tcol && *tcol != cmp->col) || !val_compat(cmp->val, vals)) {
        return false;
      }
      tcol = cmp->col;
      vals.push_back(cmp->val);
      return true;
    };
    if (!collect(collect, raw_pred) || !tcol || vals.size() < kMinOrElements) {
      return;
    }
  } else {
    return;
  }
  if (!tcol || MemoColIsCI(m, *tcol, expr.output_schema)) {
    return;
  }
  const Value& v0 = vals[0];
  Str fp = tcol->ToString() + ":";
  std::vector<Row> rows;
  rows.reserve(vals.size());
  for (const Value& v : vals) {
    const Str text = v.AsString();
    fp += IntegerToString(static_cast<int>(v.type)) + ':' +
          IntegerToString(static_cast<int>(v.Collation())) + ':' +
          (v.IsUnsigned() ? 'u' : 's') + ':' + IntegerToString(text.size()) +
          ':' + text + ';';
    rows.emplace_back(std::vector<Value>{v});
  }
  GId left_id = cid;
  const Expr rest_pred = rest.empty() ? Expr{} : Canon(rest);
  if (is_scan) {
    const StrVec rels = m.Get(g).relations;
    const Str btag = "in_list_base:" + expr.table + ":" +
                     (rest_pred ? ExpressionIdentity(rest_pred) : Str("none"));
    const GId bg = m.EnsureDerivedGroup(rels, btag);
    if (bg == kInvalidGroup || bg == g) {
      return;
    }
    m.Get(bg).branch_local = true;
    if (rest_pred && !m.MergeScanFilter(bg, rest_pred)) {
      return;
    }
    m.AddExpression(bg, expr);
    left_id = bg;
  } else if (rest_pred) {
    const StrVec rels = m.Get(cid).relations;
    const Str btag = "in_list_base:" + IntegerToString(cid) + ":" +
                     ExpressionIdentity(rest_pred);
    const GId bg = m.EnsureDerivedGroup(rels, btag);
    if (bg == kInvalidGroup || bg == g || bg == cid) {
      return;
    }
    InheritBranchLocal(m, bg, g);
    m.AddExpression(bg, MakeLE(Op::kSelection, {cid}, rest_pred));
    (void)AttachDerivedScanFilter(m, bg, cid, rest_pred);
    left_id = bg;
  }
  const Str ct = "in_const_" + tcol->name;
  Column kc(tcol->name, v0.type);
  kc.SetUnsigned(v0.IsUnsigned());
  const Expr rhs = ColumnValueExp(Col(ct, tcol->name));
  const GId cg = Derive(m, {}, "in_list_table:" + fp,
                        {.operation = Op::kValues,
                         .target_list = {NE(tcol->name, rhs)},
                         .values = std::move(rows),
                         .output_schema = Schema(ct, {kc})},
                        {g});
  EmitIf(m, g,
         MakeLE(Op::kSemiJoin, {left_id, cg},
                BinaryExpressionExp(ColumnValueExp(*tcol), BO::kEquals, rhs),
                is_scan ? TVec{} : expr.target_list,
                is_scan ? Schema{} : expr.output_schema));
}

bool IsBoolValuedExpr(const Expr& e) {
  if (!e) {
    return false;
  }
  switch (e->Type()) {
    case Tag::kBinaryExp: {
      const BO op = e->AsBinaryExpression().Op();
      return IsComparisonBinaryOp(op) || op == BO::kAnd || op == BO::kOr ||
             op == BO::kXor;
    }
    case Tag::kUnaryExp: {
      const UO op = e->AsUnaryExpression().Op();
      return op == UO::kIsNull || op == UO::kIsNotNull || op == UO::kIsTrue ||
             op == UO::kIsNotTrue || op == UO::kIsFalse ||
             op == UO::kIsNotFalse || op == UO::kNot;
    }
    case Tag::kInExp:
      return true;
    default:
      return false;
  }
}

bool HasTopLevelOr(const Expr& e) {
  if (!e || e->Type() != Tag::kBinaryExp) {
    return false;
  }
  const auto& bin = e->AsBinaryExpression();
  if (bin.Op() == BO::kOr) {
    return true;
  }
  if (bin.Op() == BO::kAnd) {
    return HasTopLevelOr(bin.Left()) || HasTopLevelOr(bin.Right());
  }
  return false;
}

bool ScanDisjunctsCanUseTableIndex(const Table& tbl,
                                   const std::vector<Expr>& disj,
                                   const std::vector<Expr>& rest) {
  if (tbl.IndexCount() == 0 && tbl.SearchIndexCount() == 0) {
    return false;
  }
  const Schema& sc = tbl.GetSchema();
  StrSet rest_cols;
  for (const Expr& r : rest) {
    if (!r) {
      continue;
    }
    for (const Col& c : r->TouchedColumns()) {
      rest_cols.insert(AsciiToLower(c.name));
    }
  }
  StrSet indexable_cols;
  for (size_t si = 0; si < tbl.SearchIndexCount(); ++si) {
    const Index& sidx = tbl.GetSearchIndex(si);
    for (const slot_t slot : sidx.sc_.key_) {
      if (slot < sc.ColumnCount()) {
        indexable_cols.insert(AsciiToLower(sc.GetColumn(slot).Name().name));
      }
    }
  }
  for (size_t ii = 0; ii < tbl.IndexCount(); ++ii) {
    const Index& idx = tbl.GetIndex(ii);
    for (const slot_t slot : idx.sc_.key_) {
      if (slot >= sc.ColumnCount()) {
        break;
      }
      const Str col_low = AsciiToLower(sc.GetColumn(slot).Name().name);
      indexable_cols.insert(col_low);
      if (!rest_cols.contains(col_low)) {
        break;
      }
    }
  }
  if (indexable_cols.empty()) {
    return false;
  }
  return rg::all_of(disj, [&](const Expr& branch) {
    return branch && rg::any_of(branch->TouchedColumns(), [&](const Col& c) {
             return indexable_cols.contains(AsciiToLower(c.name));
           });
  });
}

void OrToUnion(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  if (Tagged(m, g, "or_union_branch:") || Tagged(m, g, "or_union_base:")) {
    return;
  }
  const bool is_scan = expr.operation == Op::kScan;
  const bool is_join = expr.operation == Op::kJoin && expr.join_type == 0 &&
                       expr.children.size() == 2 &&
                       expr.predicate.has_value() && *expr.predicate &&
                       !expr.demand_guard;
  Expr raw_pred;
  GId in_id = kInvalidGroup;
  StrVec in_rels;
  const Table* scan_tbl = nullptr;
  if (is_scan) {
    const Group& grp = m.Get(g);
    if (grp.sample_barrier || grp.relations.size() != 1 || !grp.filter ||
        expr.demand_guard || Tagged(m, g, "in_list_base:")) {
      return;
    }
    raw_pred = grp.filter;
    if (!HasTopLevelOr(raw_pred)) {
      return;
    }
    if (const RuleContext* rc = m.ActiveRuleContext();
        rc != nullptr && !rc->tables.empty()) {
      const Str& rel = !expr.table.empty() ? expr.table : grp.relations[0];
      auto tit = rc->tables.find(rel);
      if (tit == rc->tables.end()) {
        tit = rc->tables.find(grp.relations[0]);
      }
      if (tit != rc->tables.end() && tit->second != nullptr) {
        scan_tbl = tit->second.get();
        if (scan_tbl->IndexCount() == 0 && scan_tbl->SearchIndexCount() == 0) {
          return;
        }
      }
    }
    in_rels = grp.relations;
  } else if (expr.operation == Op::kSelection && expr.children.size() == 1 &&
             expr.children[0] != g && expr.predicate.has_value() &&
             *expr.predicate) {
    raw_pred = *expr.predicate;
    if (!HasTopLevelOr(raw_pred)) {
      return;
    }
    in_id = expr.children[0];
    in_rels = m.Get(in_id).relations;
    if (in_rels.empty() || GroupSubtreeHasVolatileOrSample(m, in_id)) {
      return;
    }
  } else if (is_join) {
    const Group& grp = m.Get(g);
    if (grp.sample_barrier || grp.relations.size() < 2) {
      return;
    }
    raw_pred = *expr.predicate;
    if (!HasTopLevelOr(raw_pred)) {
      return;
    }
    if (GroupSubtreeHasVolatileOrSample(m, expr.children[0]) ||
        GroupSubtreeHasVolatileOrSample(m, expr.children[1])) {
      return;
    }
    in_rels = grp.relations;
  } else {
    return;
  }
  const auto& schemas = m.GetTableSchemas();
  auto col_ok = [&](const Col& col) {
    return !col.schema.empty()
               ? Has(in_rels, col.schema)
               : schemas.empty() ||
                     rg::count_if(in_rels, [&](const Str& rel) {
                       return LookupMemoCol(m, Col(rel, col.name)) != nullptr;
                     }) == 1;
  };
  auto stable = [&](const Expr& branch) {
    if (!branch || !SafePlannerExpression(m, branch)) {
      return false;
    }
    std::vector<Expr> stk{branch};
    while (!stk.empty()) {
      Expr cur = std::move(stk.back());
      stk.pop_back();
      const Tag t = cur->Type();
      if (OneOf(t, Tag::kQueryExp, Tag::kAggregateExp,
                Tag::kWindowFunctionExp) ||
          (t == Tag::kFunctionCallExp &&
           GetFunctionVolatility(cur->AsFunctionCallExpression().FuncName()) !=
               Volatility::kImmutable) ||
          !rg::all_of(cur->TouchedColumns(), col_ok)) {
        return false;
      }
      for (const Expr& ch : ExpressionChildren(cur)) {
        if (ch) {
          stk.push_back(ch);
        }
      }
    }
    return true;
  };
  // Same-column constant equalities already fold to IN (or_to_in).
  const auto is_same_col_eq = [](const std::vector<Expr>& cand) {
    const auto c0 = MatchColConstCmp(cand[0], false);
    return c0 && c0->op == BO::kEquals && rg::all_of(cand, [&](const Expr& b) {
             const auto c = MatchColConstCmp(b, false);
             return c && c->op == BO::kEquals &&
                    c->col.ToString() == c0->col.ToString();
           });
  };
  const auto conjs = SplitConjuncts(raw_pred);
  std::vector<Expr> disj;
  size_t picked = conjs.size();
  for (size_t i = 0; i < conjs.size(); ++i) {
    auto cand = relational_detail::SplitDisjuncts(conjs[i]);
    if (cand.size() < 2 || cand.size() > 8 || is_same_col_eq(cand) ||
        !rg::all_of(cand, stable)) {
      continue;
    }
    disj = std::move(cand);
    picked = i;
    break;
  }
  if (picked == conjs.size()) {
    return;
  }
  std::vector<Expr> rest;
  for (size_t i = 0; i < conjs.size(); ++i) {
    if (i != picked) {
      if (!stable(conjs[i])) {
        return;
      }
      rest.push_back(conjs[i]);
    }
  }
  if (scan_tbl != nullptr &&
      !ScanDisjunctsCanUseTableIndex(*scan_tbl, disj, rest)) {
    return;
  }
  const Expr rest_pred = rest.empty() ? Expr{} : Canon(rest);
  // If `expr` is a kSelection over a base inner kJoin group, expand directly
  // into per-branch kJoin(Selection(left), Selection(right)) so each branch
  // pushes its disjunct into the child scan/index.
  const LE* join_le = is_join ? &expr : nullptr;
  if (!is_scan && !is_join && in_id != kInvalidGroup) {
    for (const LE& ce : m.Get(in_id).expressions) {
      if (ce.operation == Op::kJoin && ce.join_type == 0 &&
          ce.children.size() == 2 && ce.predicate.has_value() &&
          *ce.predicate && !ce.demand_guard &&
          !GroupSubtreeHasVolatileOrSample(m, ce.children[0]) &&
          !GroupSubtreeHasVolatileOrSample(m, ce.children[1])) {
        join_le = &ce;
        break;
      }
    }
  }
  if (join_le != nullptr) {
    const Expr base_jpred =
        is_join ? rest_pred
                : (rest_pred ? BinaryExpressionExp(*join_le->predicate, BO::kAnd,
                                                   rest_pred)
                             : *join_le->predicate);
    if (!base_jpred) {
      return;
    }
    const GId lid = join_le->children[0];
    const GId rid = join_le->children[1];
    const StrSet lrels(m.Get(lid).relations.begin(),
                       m.Get(lid).relations.end());
    const StrSet rrels(m.Get(rid).relations.begin(),
                       m.Get(rid).relations.end());
    const auto side_of_expr = [&](const Expr& e) -> int {
      bool touches_l = false;
      bool touches_r = false;
      for (const Col& c : e->TouchedColumns()) {
        if (!c.schema.empty()) {
          touches_l |= lrels.contains(c.schema);
          touches_r |= rrels.contains(c.schema);
        } else {
          return 3;
        }
      }
      if (touches_l && !touches_r) return 1;
      if (touches_r && !touches_l) return 2;
      return 3;
    };
    bool any_pushable_l = false;
    bool any_pushable_r = false;
    for (const Expr& d : disj) {
      const int s = side_of_expr(d);
      any_pushable_l |= (s == 1);
      any_pushable_r |= (s == 2);
    }
    if (any_pushable_l && any_pushable_r) {
      std::vector<GId> branches;
      branches.reserve(disj.size());
      for (size_t i = 0; i < disj.size(); ++i) {
        Expr bp = IsBoolValuedExpr(disj[i])
                      ? disj[i]
                      : UnaryExpressionExp(disj[i], UO::kIsTrue);
        for (size_t j = 0; j < i; ++j) {
          const Expr neg =
              IsBoolValuedExpr(disj[j])
                  ? UnaryExpressionExp(disj[j], UO::kIsNotTrue)
                  : UnaryExpressionExp(UnaryExpressionExp(disj[j], UO::kIsTrue),
                                       UO::kIsNotTrue);
          bp = BinaryExpressionExp(std::move(bp), BO::kAnd, neg);
        }
        std::vector<Expr> l_extra, r_extra, j_extra;
        j_extra.push_back(base_jpred);
        for (const Expr& bc : SplitConjuncts(bp)) {
          const int s = side_of_expr(bc);
          if (s == 1) {
            l_extra.push_back(bc);
          } else if (s == 2) {
            r_extra.push_back(bc);
          } else {
            j_extra.push_back(bc);
          }
        }
        GId blid = lid;
        if (!l_extra.empty()) {
          const Expr lp = Canon(l_extra);
          blid = m.EnsureDerivedGroup(
              m.Get(lid).relations,
              "or_union_branch_l:" + IntegerToString(lid) + ':' +
                  IntegerToString(i) + ':' + ExpressionIdentity(lp));
          if (blid == kInvalidGroup || blid == g || blid == lid) {
            return;
          }
          m.Get(blid).branch_local = true;
          m.AddExpression(blid, MakeLE(Op::kSelection, {lid}, lp));
          (void)AttachDerivedScanFilter(m, blid, lid, lp);
        }
        GId brid = rid;
        if (!r_extra.empty()) {
          const Expr rp = Canon(r_extra);
          brid = m.EnsureDerivedGroup(
              m.Get(rid).relations,
              "or_union_branch_r:" + IntegerToString(rid) + ':' +
                  IntegerToString(i) + ':' + ExpressionIdentity(rp));
          if (brid == kInvalidGroup || brid == g || brid == rid) {
            return;
          }
          m.Get(brid).branch_local = true;
          m.AddExpression(brid, MakeLE(Op::kSelection, {rid}, rp));
          (void)AttachDerivedScanFilter(m, brid, rid, rp);
        }
        const Expr jp = Canon(j_extra);
        const GId bg = m.EnsureDerivedGroup(
            in_rels, "or_union_branch:" + IntegerToString(g) + ':' +
                         IntegerToString(i) + ':' + ExpressionIdentity(bp));
        if (bg == kInvalidGroup || bg == g) {
          return;
        }
        m.Get(bg).branch_local = true;
        LE jle = MakeLE(Op::kJoin, {blid, brid}, jp);
        jle.join_type = 0;
        m.AddExpression(bg, std::move(jle));
        branches.push_back(bg);
      }
      m.AddExpression(g, MakeLE(Op::kUnionAll, std::move(branches)));
      return;
    }
    if (is_join) {
      return;
    }
  }
  GId base_id = in_id;
  if (is_scan) {
    const Str btag = "or_union_base:" + expr.table + ":" +
                     (rest_pred ? ExpressionIdentity(rest_pred) : Str("none"));
    const GId bg = m.EnsureDerivedGroup(in_rels, btag);
    if (bg == kInvalidGroup || bg == g) {
      return;
    }
    m.Get(bg).branch_local = true;
    if (rest_pred && !m.MergeScanFilter(bg, rest_pred)) {
      return;
    }
    m.AddExpression(bg, expr);
    base_id = bg;
  } else if (rest_pred) {
    const Str btag = "or_union_base:" + IntegerToString(in_id) + ":" +
                     ExpressionIdentity(rest_pred);
    const GId bg = m.EnsureDerivedGroup(in_rels, btag);
    if (bg == kInvalidGroup || bg == g || bg == in_id) {
      return;
    }
    InheritBranchLocal(m, bg, g);
    m.AddExpression(bg, MakeLE(Op::kSelection, {in_id}, rest_pred));
    (void)AttachDerivedScanFilter(m, bg, in_id, rest_pred);
    base_id = bg;
  }
  std::vector<GId> branches;
  branches.reserve(disj.size());
  for (size_t i = 0; i < disj.size(); ++i) {
    Expr bp = IsBoolValuedExpr(disj[i])
                  ? disj[i]
                  : UnaryExpressionExp(disj[i], UO::kIsTrue);
    for (size_t j = 0; j < i; ++j) {
      const Expr neg =
          IsBoolValuedExpr(disj[j])
              ? UnaryExpressionExp(disj[j], UO::kIsNotTrue)
              : UnaryExpressionExp(UnaryExpressionExp(disj[j], UO::kIsTrue),
                                   UO::kIsNotTrue);
      bp = BinaryExpressionExp(std::move(bp), BO::kAnd, neg);
    }
    const GId bg = m.EnsureDerivedGroup(
        in_rels, "or_union_branch:" + IntegerToString(base_id) + ':' +
                     IntegerToString(i) + ':' + bp->ToString());
    if (bg == kInvalidGroup || OneOf(bg, base_id, g)) {
      return;
    }
    m.Get(bg).branch_local = true;
    m.AddExpression(bg, MakeLE(Op::kSelection, {base_id}, bp));
    (void)AttachDerivedScanFilter(m, bg, base_id, bp);
    branches.push_back(bg);
  }
  m.AddExpression(g, MakeLE(Op::kUnionAll, std::move(branches)));
}

std::optional<std::vector<Column>> ResolvePinnedColumnsImpl(  // NOLINT
    const Memo& m, GId gid, int depth) {
  if (depth > 16 || gid >= m.GroupCount()) {
    return std::nullopt;
  }
  const GId cg = m.FindGroup(gid);
  const Group& grp = m.Get(cg);
  const auto unary_child = [&](const LE& e) {
    return e.children.size() == 1 && m.FindGroup(e.children[0]) != cg;
  };
  for (const LE& e : grp.expressions) {
    switch (e.operation) {
      case Op::kScan: {
        if (grp.relations.size() != 1 || grp.sample_barrier ||
            grp.tag.starts_with("self_join_win_base:") ||
            grp.tag.starts_with("mv_")) {
          break;
        }
        const Str& rel = grp.relations[0];
        const RuleContext* rc = m.ActiveRuleContext();
        const auto ts = m.GetTableSchemas().find(rel);
        if (ts == m.GetTableSchemas().end() ||
            (!e.table.empty() && e.table != rel &&
             ts->second.Name() != e.table) ||
            (rc != nullptr && !rc->tables.empty() &&
             !rc->tables.contains(rel))) {
          break;
        }
        std::vector<Column> out;
        const auto add = [&](const Str& name) {
          const Column* c = LookupSchemaCol(ts->second, name);
          if (c == nullptr) {
            return false;
          }
          Column q = *c;
          q.Name() = Col(rel, c->Name().name);
          out.push_back(std::move(q));
          return true;
        };
        const TVec* sp = nullptr;
        if (rc != nullptr) {
          if (const auto it = rc->scan_projections.find(rel);
              it != rc->scan_projections.end()) {
            sp = &it->second;
          }
        }
        if (sp != nullptr) {
          bool ok = true;
          for (const NE& ne : *sp) {
            if (!ne.name.empty() || !IsCol(ne.expression) ||
                !add(ColOf(ne.expression).name)) {
              ok = false;
              break;
            }
          }
          if (!ok) {
            break;
          }
        } else {
          for (size_t i = 0; i < ts->second.ColumnCount(); ++i) {
            out.push_back(ts->second.GetColumn(i));
            out.back().Name() = Col(rel, ts->second.GetColumn(i).Name().name);
          }
        }
        return out;
      }
      case Op::kSelection:
      case Op::kDistinct:
      case Op::kSort:
      case Op::kLimit:
      case Op::kTopN:
        if (unary_child(e) && e.target_list.empty() &&
            e.output_schema.ColumnCount() == 0) {
          if (auto ch = ResolvePinnedColumnsImpl(m, e.children[0], depth + 1)) {
            return ch;
          }
        }
        break;
      case Op::kSemiJoin:
      case Op::kAntiJoin:
        if (e.children.size() == 2 && m.FindGroup(e.children[0]) != cg &&
            e.target_list.empty() && e.output_schema.ColumnCount() == 0) {
          if (auto l = ResolvePinnedColumnsImpl(m, e.children[0], depth + 1)) {
            return l;
          }
        }
        break;
      case Op::kCteConsumer: {
        const Str& rel =
            !e.table.empty()
                ? e.table
                : (grp.relations.size() == 1 ? grp.relations[0] : e.cte_name);
        if (rel.empty()) {
          break;
        }
        if (unary_child(e)) {
          if (auto ch = ResolvePinnedColumnsImpl(m, e.children[0], depth + 1)) {
            StrSet seen;
            bool unique = true;
            for (Column& c : *ch) {
              if (c.Name().name.empty() ||
                  !seen.insert(AsciiToLower(c.Name().name)).second) {
                unique = false;
                break;
              }
              c.Name() = Col(rel, c.Name().name);
            }
            if (unique && !ch->empty()) {
              return ch;
            }
          }
        } else if (e.children.empty() && e.cte_id != plan_ir::kInvalidCteId) {
          if (const auto* meta = m.Ctes().Find(e.cte_id);
              meta != nullptr && meta->output_schema.ColumnCount() > 0) {
            std::vector<Column> out;
            out.reserve(meta->output_schema.ColumnCount());
            StrSet seen;
            bool unique = true;
            for (size_t i = 0; i < meta->output_schema.ColumnCount(); ++i) {
              Column c = meta->output_schema.GetColumn(i);
              if (c.Name().name.empty() ||
                  !seen.insert(AsciiToLower(c.Name().name)).second) {
                unique = false;
                break;
              }
              c.Name() = Col(rel, c.Name().name);
              out.push_back(std::move(c));
            }
            if (unique && !out.empty()) {
              return out;
            }
          }
        }
        break;
      }
      case Op::kProjection: {
        if (!unary_child(e) || e.target_list.empty()) {
          break;
        }
        if (auto ch = ResolvePinnedColumnsImpl(m, e.children[0], depth + 1)) {
          std::vector<Column> out;
          out.reserve(e.target_list.size());
          bool ok = true;
          for (const NE& ne : e.target_list) {
            if (!IsCol(ne.expression)) {
              ok = false;
              break;
            }
            const Col& src = ColOf(ne.expression);
            if (src.name.empty() || src.name == "*") {
              ok = false;
              break;
            }
            const Column* found = nullptr;
            bool ambiguous = false;
            for (const Column& cc : *ch) {
              const bool schema_ok =
                  src.schema.empty() ||
                  IdentifierEquals(cc.Name().schema, src.schema);
              if (schema_ok && IdentifierEquals(cc.Name().name, src.name)) {
                if (found != nullptr) {
                  ambiguous = true;
                  break;
                }
                found = &cc;
              }
            }
            if (found == nullptr || ambiguous) {
              ok = false;
              break;
            }
            Col dst = found->Name();
            if (!ne.name.empty()) {
              const size_t dot = ne.name.find('.');
              if (dot != Str::npos) {
                dst = Col(ne.name.substr(0, dot), ne.name.substr(dot + 1));
              } else {
                dst = Col("", ne.name);
              }
            }
            if (dst.name.empty()) {
              ok = false;
              break;
            }
            out.push_back(found->Projected(dst));
          }
          if (ok && !out.empty()) {
            return out;
          }
        }
        break;
      }
      case Op::kJoin:
      case Op::kCrossJoin:
      case Op::kOuterJoin: {
        // kJoin: join_type 0 is the inner join (others are mark / single).
        if (e.children.size() != 2 || !e.target_list.empty() ||
            e.output_schema.ColumnCount() != 0 ||
            (e.operation == Op::kJoin && e.join_type != 0)) {
          break;
        }
        auto l = ResolvePinnedColumnsImpl(m, e.children[0], depth + 1);
        auto r = l ? ResolvePinnedColumnsImpl(m, e.children[1], depth + 1)
                   : std::nullopt;
        if (!r) {
          break;
        }
        l->insert(l->end(), r->begin(), r->end());
        return l;
      }
      default:
        break;
    }
  }
  return std::nullopt;
}

bool HasCrossSideColumnEquality(const Expr& disjunct, const StrVec& lr,
                                const StrVec& rr) {
  return rg::any_of(SplitConjuncts(disjunct), [&](const Expr& c) {
    const auto eq = MatchColEq(c);
    if (!eq) {
      return false;
    }
    const auto& [x, y] = *eq;
    return (Has(lr, x.schema) && Has(rr, y.schema)) ||
           (Has(rr, x.schema) && Has(lr, y.schema));
  });
}

// join_disjunction_to_union_all: an inner join whose ON clause carries a
// disjunction of equi-join terms, `l JOIN r ON (d_1 OR ... OR d_n) AND rest`,
// gets the cost-based alternative
//   UNION ALL_i Pin(l JOIN r ON d_i AND rest AND d_1 IS NOT TRUE AND ...
//                                          AND d_{i-1} IS NOT TRUE)
// so each branch can run as a hash join on d_i's equality instead of one
// nested-loop join over the disjunction. A pair is emitted by exactly the
// branch of its first TRUE disjunct (3VL: NULL / FALSE disjuncts pass the
// `IS NOT TRUE` guard and never satisfy `d_i`), which keeps bag semantics
// exact including duplicates. Every conjunct must be pure and non-throwing
// (branches evaluate disjuncts the OR could have short-circuited) and both
// inputs free of volatile calls / samples (each is read once per branch).
// `Pin` projects the base-table columns of `l` then `r` in a fixed order:
// branch joins are commutable, and UNION ALL is positional.
void JoinDisjunctionToUnionAll(const Bindings& /*bd*/, Memo& m, GId g,
                               const LE& expr) {
  constexpr size_t kMaxBranches = 8;
  if (expr.operation != Op::kJoin || expr.join_type != 0 ||
      expr.children.size() != 2 || !HasPred(expr) ||
      !expr.target_list.empty() || expr.output_schema.ColumnCount() != 0 ||
      Tagged(m, g, "join_or_union_branch:")) {
    return;
  }
  // Zero-alloc pre-check: the rule only fires when a top-level conjunct
  // splits into >= 2 disjuncts (contains a top-level OR inside the AND tree).
  {
    const ExpressionBase* stack[64];
    size_t sp = 0;
    bool has_or = false;
    stack[sp++] = expr.predicate->get();
    while (sp > 0) {
      const ExpressionBase* cur = stack[--sp];
      if (cur == nullptr || cur->Type() != Tag::kBinaryExp) {
        continue;
      }
      const auto& b = cur->AsBinaryExpression();
      if (b.Op() == BO::kOr) {
        has_or = true;
        break;
      }
      if (b.Op() == BO::kAnd) {
        if (sp + 2 > std::size(stack)) {
          has_or = true;
          break;
        }
        if (b.Right()) {
          stack[sp++] = b.Right().get();
        }
        if (b.Left()) {
          stack[sp++] = b.Left().get();
        }
      }
    }
    if (!has_or) {
      return;
    }
  }
  GId l = expr.children[0], r = expr.children[1];
  if (l > r) {
    std::swap(l, r);
  }
  const StrVec& lr = m.Get(l).relations;
  const StrVec& rr = m.Get(r).relations;
  if (OneOf(g, l, r) || lr.empty() || rr.empty() || !RelsDisjoint(lr, rr) ||
      GroupSubtreeHasVolatileOrSample(m, l) ||
      GroupSubtreeHasVolatileOrSample(m, r)) {
    return;
  }
  const auto conjs = SplitConjuncts(*expr.predicate);
  auto lcols = ResolvePinnedOutputColumns(m, l);
  auto rcols = lcols ? ResolvePinnedOutputColumns(m, r) : std::nullopt;
  if (!rcols || lcols->empty() || rcols->empty()) {
    return;
  }
  lcols->insert(lcols->end(), rcols->begin(), rcols->end());
  auto is_safe_conj = [&](const Expr& c) {
    if (SafePlannerExpression(m, c)) {
      return true;
    }
    const EffectSummary eff =
        SummarizeEffects(c, [&](const Col& col) -> const Column* {
          if (col.name == "*" || col.schema.empty()) {
            return nullptr;
          }
          for (const Column& pc : *lcols) {
            if (IdentifierEquals(pc.Name().schema, col.schema) &&
                IdentifierEquals(pc.Name().name, col.name)) {
              return &pc;
            }
          }
          return LookupMemoCol(m, col);
        });
    return eff.IsPure() && !eff.has_param_slot && !eff.may_throw;
  };
  if (!rg::all_of(conjs, is_safe_conj)) {
    return;
  }
  std::vector<Expr> disj;
  std::vector<Expr> rest;
  for (const Expr& c : conjs) {
    auto cand = disj.empty() ? relational_detail::SplitDisjuncts(c)
                             : std::vector<Expr>{};
    if (cand.size() >= 2 && cand.size() <= kMaxBranches &&
        rg::all_of(cand, [&](const Expr& d) {
          return IsBoolValuedExpr(d) && HasCrossSideColumnEquality(d, lr, rr);
        })) {
      disj = std::move(cand);
    } else {
      rest.push_back(c);
    }
  }
  if (disj.empty()) {
    return;
  }
  TVec pin;
  pin.reserve(lcols->size());
  for (const Column& c : *lcols) {
    if (!UnionLosslessColumn(c) || c.Name().schema.empty()) {
      return;
    }
    pin.emplace_back("", ColumnValueExp(c.Name()));
  }
  const Bld b{m, g};
  const StrVec rels = m.Get(g).relations;
  const Str pin_fp = TargetListFingerprint(pin);
  std::vector<GId> branches;
  branches.reserve(disj.size());
  for (size_t i = 0; i < disj.size(); ++i) {
    std::vector<Expr> bp = rest;
    bp.push_back(disj[i]);
    for (size_t j = 0; j < i; ++j) {
      bp.push_back(UnaryExpressionExp(disj[j], UO::kIsNotTrue));
    }
    const GId jb = b.DeriveBin(rels, "join_or_union_branch:", Op::kJoin, l, r,
                               Canon(bp), {g});
    const GId pb =
        b.Derive(rels, "join_or_union_pin:" + GroupIdsTag({jb}) + pin_fp,
                 MakeLE(Op::kProjection, {jb}, {}, pin), {g});
    if (jb == kInvalidGroup || pb == kInvalidGroup) {
      return;
    }
    branches.push_back(pb);
  }
  b.Emit(MakeLE(Op::kUnionAll, std::move(branches)));
}

}  // namespace

std::optional<std::vector<Column>> ResolvePinnedOutputColumns(const Memo& memo,
                                                              GroupId gid) {
  return ResolvePinnedColumnsImpl(memo, gid, 0);
}

bool UnionLosslessColumn(const Column& c) {
  // SetOperationPlan::GenerateSchema preserves declared BOOL, IntegerBits,
  // DeclaredNumericKind, NumericPrecision/Scale, MaxLength, VectorDimension,
  // and NestedColumns across matching arms, and UNION ALL (MergeAppend)
  // forwards values verbatim (including JSON's runtime collation tag on
  // kVarChar). Only untyped kNull stays excluded.
  switch (c.Type()) {
    case VT::kInt64:
    case VT::kDouble:
    case VT::kNumeric:
    case VT::kVarChar:
    case VT::kBytes:
    case VT::kDate:
    case VT::kTimestamp:
    case VT::kDatetime:
    case VT::kTime:
    case VT::kInterval:
    case VT::kArray:
    case VT::kStruct:
      return true;
    default:
      return false;
  }
}

void RegisterPredicateAndJoinRules(RuleSet& built) {
  built.Add(Rule("in_list_to_semi_join", Pattern::Any(), &InListToSemiJoin,
                 {Op::kSelection, Op::kScan}));
  built.Add(Rule("or_to_union", Pattern::Any(), &OrToUnion,
                 {Op::kSelection, Op::kScan, Op::kJoin}));
  built.Add(Rule("join_disjunction_to_union_all", Pattern::Any(),
                 &JoinDisjunctionToUnionAll, {Op::kJoin}));
}

}  // namespace tinylamb::cascades::rule_detail
