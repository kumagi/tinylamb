/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <cstddef>
#include <initializer_list>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/join_kind.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/rewrite.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "type/column_name.hpp"
#include "type/value.hpp"

namespace tinylamb::cascades::rule_detail {
namespace {

namespace rg = std::ranges;
using Op = LogicalOperator;
using Tag = TypeTag;
using BO = BinaryOperation;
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
using AggVec = std::vector<const AggregateExpression*>;
using Bld = RuleBuilder;

bool ScalarDom(VT t) {
  return OneOf(t, VT::kInt64, VT::kDate, VT::kVarChar, VT::kTimestamp,
               VT::kDatetime, VT::kTime, VT::kInterval);
}
bool SafeScalar(const Memo& m, const Expr& e) {
  return e && !ContainsAggregate(e) && !TreeContainsWindowCall(e) &&
         SafePlannerExpression(m, e);
}
bool PlainSingle(const Memo& m, GId gid) {
  const auto& grp = m.Get(gid);
  return grp.relations.size() == 1 && !grp.filter && !grp.sample_barrier;
}
GId DeriveSideJoin(const Bld& b, const StrVec& rels, SV pfx, int s, GId a,
                   GId c, const OptExpr& p, GIds forbid) {
  return b.DeriveBin(rels, pfx, Op::kJoin, s == 0 ? a : c, s == 0 ? c : a, p,
                     forbid);
}
SV BasicAggName(AT t) {
  return t == AT::kSum     ? "SUM"
         : t == AT::kAvg   ? "AVG"
         : t == AT::kMin   ? "MIN"
         : t == AT::kMax   ? "MAX"
         : t == AT::kCount ? "COUNT"
                           : "";
}
Str SumAvgElemTypeForColumn(const Column& col) {
  if (col.Type() == VT::kInt64 && !col.IsBool()) {
    if (col.IsUnsigned()) {
      // Sub-64-bit unsigned columns (UINT8/16/32) emit signed runtime Values;
      // tagging them UINT64 would flip SUM's Value::IsUnsigned().
      return col.IntegerBits() == 64 ? "UINT64" : "";
    }
    return "INT64";
  }
  if (col.Type() == VT::kDouble) {
    return "FLOAT64";
  }
  if (col.Type() == VT::kNumeric) {
    return "NUMERIC";
  }
  return "";
}
const Column* FindUniqueSchemaColumn(const Schema& sc, const Col& c) {
  if (!c.schema.empty()) {
    const Column* qmatch = nullptr;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const Column& col = sc.GetColumn(i);
      const SV cschema =
          col.Name().schema.empty() ? SV(sc.Name()) : SV(col.Name().schema);
      if (IdentifierEquals(cschema, c.schema) &&
          IdentifierEquals(col.Name().name, c.name)) {
        if (qmatch != nullptr) {
          return nullptr;
        }
        qmatch = &col;
      }
    }
    if (qmatch != nullptr) {
      return qmatch;
    }
  }
  const Column* match = nullptr;
  for (size_t i = 0; i < sc.ColumnCount(); ++i) {
    const Column& col = sc.GetColumn(i);
    if (IdentifierEquals(col.Name().name, c.name)) {
      if (match != nullptr) {
        return nullptr;
      }
      match = &col;
    }
  }
  return match;
}
Str ResolveSumAvgElemType(const Memo& m, const Expr& ch,
                          const Schema* schema = nullptr) {
  if (!ch) {
    return "";
  }
  if (IsCol(ch)) {
    const Col& c = ColOf(ch);
    // When an explicit schema is supplied (e.g. a branch output_schema or
    // kDerivedPlan), resolve against it exclusively so a re-typed column never
    // reads the underlying base table's type from GetTableSchemas().
    if (schema != nullptr) {
      const Column* col = FindUniqueSchemaColumn(*schema, c);
      return col != nullptr ? SumAvgElemTypeForColumn(*col) : "";
    }
    const auto& schemas = m.GetTableSchemas();
    if (!c.schema.empty()) {
      if (const auto it = schemas.find(c.schema); it != schemas.end()) {
        const Column* col = FindUniqueSchemaColumn(it->second, Col("", c.name));
        return col != nullptr ? SumAvgElemTypeForColumn(*col) : "";
      }
    }
    return "";
  }
  if (ch->Type() == Tag::kCastExp) {
    const Str up = AsciiToUpper(ch->AsCastExpression().TargetTypeName());
    if (up == "INT64" || up == "BIGINT") {
      return "INT64";
    }
    if (up == "UINT64") {
      return "UINT64";
    }
    if (up == "FLOAT64" || up == "DOUBLE") {
      return "FLOAT64";
    }
    if (up == "NUMERIC" || up == "BIGNUMERIC") {
      return "NUMERIC";
    }
    return "";
  }
  return "";
}
Str ResolveBranchSumAvgElemType(const Memo& m, GId bid, const Expr& ch,
                                int depth = 0) {
  if (!ch || depth > 8 || bid >= m.GroupCount()) {
    return "";
  }
  if (!IsCol(ch)) {
    return ResolveSumAvgElemType(m, ch);
  }
  const Group& bg = m.Get(bid);
  for (const LE& be : bg.expressions) {
    if (be.output_schema.ColumnCount() > 0) {
      return ResolveSumAvgElemType(m, ch, &be.output_schema);
    }
    if (be.operation == Op::kDerivedPlan && be.derived_plan != nullptr &&
        be.derived_plan->GetSchema().ColumnCount() > 0) {
      return ResolveSumAvgElemType(m, ch, &be.derived_plan->GetSchema());
    }
  }
  const Col& c = ColOf(ch);
  for (const LE& be : bg.expressions) {
    if (be.operation != Op::kProjection || be.children.size() != 1 ||
        be.children[0] == bid) {
      continue;
    }
    const Expr* matched = nullptr;
    for (const NE& t : be.target_list) {
      const SV tname =
          !t.name.empty()
              ? SV(t.name)
              : (IsCol(t.expression) ? SV(ColOf(t.expression).name) : SV{});
      if (!tname.empty() && IdentifierEquals(tname, c.name)) {
        if (matched != nullptr || !t.expression) {
          return "";
        }
        matched = &t.expression;
      }
    }
    return matched != nullptr ? ResolveBranchSumAvgElemType(m, be.children[0],
                                                            *matched, depth + 1)
                              : "";
  }
  for (const LE& be : bg.expressions) {
    if (be.children.size() == 1 && be.children[0] != bid &&
        (be.operation == Op::kSelection || be.operation == Op::kSort ||
         be.operation == Op::kTopN || be.operation == Op::kLimit ||
         be.operation == Op::kDistinct)) {
      return ResolveBranchSumAvgElemType(m, be.children[0], ch, depth + 1);
    }
  }
  const auto& schemas = m.GetTableSchemas();
  for (const LE& be : bg.expressions) {
    if (be.operation != Op::kScan) {
      continue;
    }
    const Str& rel =
        !be.table.empty()
            ? be.table
            : (bg.relations.size() == 1 ? bg.relations.front() : be.table);
    if (!rel.empty()) {
      if (const auto it = schemas.find(rel); it != schemas.end()) {
        return ResolveSumAvgElemType(m, ch, &it->second);
      }
    }
    return "";
  }
  // Fail closed on kAggregation/kWindow/set-op/kApply/kUnnest/joins without an
  // explicit output_schema so we never confuse a derived column with a base
  // table column of the same name.
  return "";
}
bool CollectSchemas(const Expr& e, StrSet* out, bool allow_star = false) {
  return !e || rg::all_of(e->TouchedColumns(), [&](const Col& c) {
    if (c.name == "*" || c.schema.empty()) {
      return allow_star && c.name == "*";
    }
    out->insert(c.schema);
    return true;
  });
}
std::vector<Col> ColKeys(const std::vector<Expr>& exprs) {
  std::vector<Col> out;
  for (const Expr& e : exprs) {
    if (IsCol(e)) {
      out.push_back(ColOf(e));
    }
  }
  return out;
}
OptExpr TransformExpr(const Expr& e, const auto& map_col,
                      bool no_cplx = false) {
  if (!e || e->Type() == Tag::kColumnValue) {
    return e ? map_col(e, ColOf(e)) : OptExpr(e);
  }
  const Tag t = e->Type();
  if (no_cplx && (t == Tag::kQueryExp || t == Tag::kAggregateExp ||
                  t == Tag::kWindowFunctionExp)) {
    return std::nullopt;
  }
  std::vector<Expr> kids = ExpressionChildren(e);
  bool changed = false;
  for (Expr& k : kids) {
    auto rk = TransformExpr(k, map_col, no_cplx);
    if (!rk) {
      return std::nullopt;
    }
    changed = changed || rk->get() != k.get();
    k = std::move(*rk);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

bool IsPassThroughColProj(const Memo& m, GId proj_gid, const LE& proj) {
  if (proj.operation != Op::kProjection || proj.children.size() != 1 ||
      proj.target_list.empty() || m.Get(proj_gid).filter) {
    return false;
  }
  const GId ch = proj.children[0];
  if (ch == proj_gid || m.Get(ch).filter ||
      m.Get(ch).relations != m.Get(proj_gid).relations) {
    return false;
  }
  return rg::all_of(proj.target_list, [](const NE& t) {
    return IsCol(t.expression) &&
           (t.name.empty() ||
            IdentifierEquals(t.name, ColOf(t.expression).name));
  });
}

template <class Fn>
void ForEachAggInputJoin(const Memo& m, GId in_id, Op join_op, Fn&& fn) {
  ForEachOp<true>(m, in_id, join_op, 2, fn);
  ForEachOp(m, in_id, Op::kProjection, 1, [&](const LE& proj) {
    if (IsPassThroughColProj(m, in_id, proj)) {
      ForEachOp<true>(m, proj.children[0], join_op, 2, fn);
    }
  });
}

void JoinToSemiIdemAgg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (expr.target_list.empty() || in_id == g ||
      Tagged(m, g, "eager_pre_agg:") ||
      Tagged(m, in_id, "idempotent_agg_semi:") ||
      Tagged(m, in_id, "eager_agg_join:") ||
      Tagged(m, in_id, "eager_1s_join:") ||
      Tagged(m, in_id, "eager_agg_left_join:") ||
      Tagged(m, in_id, "eager_scale_proj:") ||
      Tagged(m, in_id, "eager_final_agg:") ||
      Tagged(m, in_id, "eager_1s_final_agg:") ||
      rg::any_of(m.Get(in_id).expressions,
                 [](const LE& c) { return c.operation == Op::kSemiJoin; }) ||
      rg::any_of(expr.target_list, [](const NE& t) { return !t.expression; })) {
    return;
  }
  bool ok = true;
  AggVec aggs;
  StrSet schemas;
  auto visit = [&](const Expr& e) {
    CollectAggregatesAndValidate(e, &aggs, &ok);
    ok = ok && CollectSchemas(e, &schemas);
  };
  rg::for_each(expr.grouping_sets, visit);
  rg::for_each(expr.partition_by, visit);
  rg::for_each(expr.target_list, visit, &NE::expression);
  if (expr.predicate.has_value() && *expr.predicate) {
    visit(*expr.predicate);
  }
  if (!ok || aggs.empty() || schemas.empty() ||
      !rg::all_of(aggs, [](const auto* a) {
        return IsMultiplicityInsensitiveAggregate(*a);
      })) {
    return;
  }
  const Bld b{m, g};
  const StrVec in_rels = m.Get(in_id).relations;
  ForEachAggInputJoin(m, in_id, Op::kJoin, [&](const LE& j) {
    if (j.join_type == 0 && SafePlannerExpression(m, *j.predicate)) {
      const GId l = j.children[0], r = j.children[1];
      const bool on_l = AllIn(schemas, RelSet(m.Get(l).relations));
      if (on_l != AllIn(schemas, RelSet(m.Get(r).relations))) {
        b.Emit(WithChild(
            expr,
            b.DeriveBin(in_rels, "idempotent_agg_semi:", Op::kSemiJoin,
                        on_l ? l : r, on_l ? r : l, j.predicate, {in_id})));
      }
    }
  });
}

void EagerAggOverJoin(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  const auto& oexprs =
      expr.grouping_sets.empty() ? expr.partition_by : expr.grouping_sets;
  const bool is_ungrouped = oexprs.empty();
  if (expr.target_list.empty() || HasPred(expr) || in_id == g ||
      Tagged(m, g, "eager_pre_agg:") || Tagged(m, g, "lazy_agg:") ||
      Tagged(m, in_id, "eager_agg_join:") ||
      Tagged(m, in_id, "eager_1s_join:") ||
      Tagged(m, in_id, "eager_agg_left_join:") ||
      Tagged(m, in_id, "eager_scale_proj:") ||
      Tagged(m, in_id, "eager_final_agg:") ||
      Tagged(m, in_id, "eager_1s_final_agg:") ||
      Tagged(m, in_id, "idempotent_agg_semi:")) {
    return;
  }
  std::vector<Col> okeys;
  StrSet agg_reqs;
  for (const Expr& k : oexprs) {
    if (!IsCol(k) || ColOf(k).schema.empty() || ColOf(k).name.empty() ||
        ColOf(k).name == "*") {
      return;
    }
    okeys.push_back(ColOf(k));
  }
  struct AggItem {
    Str out_name;
    Str synth;
    AT type{AT::kCount};
    std::string array_elem_type;
    std::optional<Col> strict_count_col;
    bool nonnull_row_count{false};
    bool is_partial_sum_avg{false};
    bool min_max_lossless{false};
    StrSet reqs;
    const AggregateExpression* raw{nullptr};
  };
  TVec pre_tgts, fin_tgts;
  std::vector<AggItem> agg_items;
  size_t pidx = 0;
  bool right_outer_aggs_ok = true;
  bool needs_ro_coalesce_proj = false;
  for (const NE& t : expr.target_list) {
    if (IsCol(t.expression) && Has(okeys, ColOf(t.expression))) {
      fin_tgts.push_back(t);
      continue;
    }
    if (!t.expression || t.expression->Type() != Tag::kAggregateExp) {
      return;
    }
    const auto& a = t.expression->AsAggregateExpression();
    StrSet item_reqs;
    if (a.Distinct() || !SimpleAgg(a) ||
        a.GetPartialMode() != PartialAggMode::kNone ||
        (a.Child() && !IsCol(a.Child()) &&
         !SafePlannerExpression(m, a.Child())) ||
        !CollectSchemas(t.expression, &item_reqs, /*allow_star=*/true)) {
      return;
    }
    agg_reqs.insert(item_reqs.begin(), item_reqs.end());
    const bool is_sum_avg =
        (a.GetType() == AT::kSum || a.GetType() == AT::kAvg);
    if (!is_sum_avg && a.GetType() != AT::kCount && a.GetType() != AT::kMin &&
        a.GetType() != AT::kMax) {
      return;
    }
    // Fail closed on unknown/non-INT64/UINT64/DOUBLE/NUMERIC SUM/AVG.
    // Supported SUM/AVG use exact kPartial (ValueType::kBytes: Int128 /
    // ExactF64Sum / WideNumericSum / count) -> kFinal (single final range/Inf
    // check and single division).
    Str elem_type = a.ArrayElementSqlType();
    if (is_sum_avg) {
      elem_type = ResolveSumAvgElemType(m, a.Child());
      if (elem_type.empty()) {
        return;
      }
    }
    bool mm_lossless = false;
    if (OneOf(a.GetType(), AT::kMin, AT::kMax) && IsCol(a.Child())) {
      if (const Column* mc = LookupMemoCol(m, ColOf(a.Child()));
          mc != nullptr) {
        // AggregationPlan::GenerateSchema drops IsBool / IsUnsigned /
        // Collation on MIN/MAX outputs; keep two-sided MIN/MAX restricted to
        // plain signed/binary scalar columns so metadata survives pre_agg.
        mm_lossless =
            !mc->IsBool() && !mc->IsUnsigned() && !mc->IsVector() &&
            mc->GetCollation() == static_cast<uint8_t>(Collation::kNone) &&
            OneOf(mc->Type(), VT::kInt64, VT::kDouble, VT::kNumeric,
                  VT::kVarChar, VT::kBytes, VT::kDate, VT::kTimestamp,
                  VT::kDatetime, VT::kTime, VT::kInterval);
      }
    }
    AggItem item{.out_name = t.name,
                 .synth = "$pre_agg_" + IntegerToString(pidx++),
                 .type = a.GetType(),
                 .array_elem_type = elem_type,
                 .strict_count_col = std::nullopt,
                 .nonnull_row_count = false,
                 .is_partial_sum_avg = is_sum_avg,
                 .min_max_lossless = mm_lossless,
                 .reqs = std::move(item_reqs),
                 .raw = &a};
    if (a.GetType() == AT::kCount) {
      if (!a.Child() || (IsConst(a.Child()) && !ValOf(a.Child()).IsNull())) {
        item.nonnull_row_count = true;
      } else if (IsCol(a.Child()) && !ColOf(a.Child()).schema.empty()) {
        item.strict_count_col = ColOf(a.Child());
        needs_ro_coalesce_proj = true;
      } else {
        right_outer_aggs_ok = false;
      }
    }
    auto pre = CloneAggregate(a, false);
    if (is_sum_avg) {
      pre->SetPartialMode(PartialAggMode::kPartial);
      pre->SetArrayElementSqlType(item.array_elem_type);
    }
    pre_tgts.emplace_back(item.synth, std::move(pre));
    auto fa = std::make_shared<AggregateExpression>(
        a.GetType() == AT::kCount ? AT::kSum : a.GetType(),
        ColumnValueExp(Col("", item.synth)), false);
    if (is_sum_avg) {
      fa->SetPartialMode(PartialAggMode::kFinal);
    }
    fa->SetArrayElementSqlType(item.array_elem_type);
    fin_tgts.emplace_back(t.name, std::move(fa));
    agg_items.push_back(std::move(item));
  }
  if (pidx == 0) {
    return;
  }
  const Bld b{m, g};
  const Str pre_fp = TargetListFingerprint(pre_tgts);
  auto try_side = [&](const LE& j, int side, const StrVec& sv, const StrSet& sr,
                      const std::vector<std::pair<Col, Col>>& eqs) {
    const GId sid = j.children[side], oid = j.children[1 - side];
    const bool is_left_outer =
        (j.operation == Op::kOuterJoin && j.join_type == 0);
    const bool right_side_left_outer =
        is_left_outer && side == 1 && right_outer_aggs_ok &&
        AllIn(agg_reqs, sr) && rg::all_of(agg_items, [&](const AggItem& item) {
          return item.type != AT::kCount || item.nonnull_row_count ||
                 (item.strict_count_col.has_value() &&
                  sr.contains(item.strict_count_col->schema));
        });
    if (Tagged(m, sid, "eager_pre_agg:") || !AllIn(agg_reqs, sr) ||
        (is_left_outer && side == 1 && !right_side_left_outer)) {
      return;
    }
    if (is_left_outer && !right_side_left_outer) {
      // Only push onto the preserved left side (side == 0) when the right side
      // is unique on the join keys (so every left row survives with exact
      // multiplicity 1).
      if (side != 0) {
        return;
      }
      StrSet right_keys;
      for (const auto& p : eqs) {
        right_keys.insert(p.second.ToString());
      }
      if (!m.Get(oid).logical_properties.IsUniqueOn(right_keys)) {
        return;
      }
    }
    StrSet seen, kstrs;
    std::vector<Col> pkeys;
    std::vector<Expr> pgrp, nn;
    Str ktag;
    auto add_key = [&](const Col& c) {
      if (const bool dup = Has(pkeys, c); dup || !seen.insert(c.name).second) {
        return dup;
      }
      pkeys.push_back(c);
      const Str cs = c.ToString();
      kstrs.insert(cs);
      pgrp.push_back(ColumnValueExp(c));
      ktag += cs + ",";
      return true;
    };
    const auto& lp = m.Get(sid).logical_properties;
    auto add_eq = [&](const auto& p) {
      const Col& col = side == 0 ? p.first : p.second;
      if ((!is_left_outer || right_side_left_outer) &&
          !lp.IsNotNull(col.ToString())) {
        nn.push_back(UnaryExpressionExp(ColumnValueExp(col),
                                        UnaryOperation::kIsNotNull));
      }
      return add_key(col);
    };
    // Include only `okeys ∩ sr` so cross-table GROUP BY keys on `or_` stay
    // above the join while `sr` grouping keys survive through `pre_agg`.
    auto add_okey = [&](const Col& c) {
      if (!sr.contains(c.schema)) {
        return true;
      }
      return add_key(c);
    };
    if (!rg::all_of(okeys, add_okey) || !rg::all_of(eqs, add_eq) ||
        rg::any_of(lp.candidate_keys, [&](const auto& ck) {
          return !ck.empty() && AllIn(ck, kstrs);
        })) {
      return;
    }
    const GId nng = nn.empty() ? kInvalidGroup
                               : b.DeriveSel(sv, "eager_nn_filter:", sid,
                                             Canon(nn), {sid}, true);
    const GId pre_in = nng != kInvalidGroup ? nng : sid;
    const GId pre_agg =
        b.Derive(sv, "eager_pre_agg:" + GroupIdsTag({pre_in}) + ktag + pre_fp,
                 {.operation = Op::kAggregation,
                  .children = {pre_in},
                  .target_list = pre_tgts,
                  .grouping_sets = std::move(pgrp)},
                 {in_id, sid}, true);
    if (is_left_outer) {
      const GId jl = right_side_left_outer ? oid : pre_agg;
      const GId jr = right_side_left_outer ? pre_agg : oid;
      const GId outer_j =
          b.Derive(m.Get(in_id).relations,
                   "eager_agg_left_join:" + GroupIdsTag({jl, jr}) +
                       PredicateTag(j.predicate),
                   {.operation = Op::kOuterJoin,
                    .children = {jl, jr},
                    .predicate = j.predicate,
                    .join_type = 0},
                   {in_id}, true);
      if (right_side_left_outer &&
          (needs_ro_coalesce_proj ||
           rg::any_of(agg_items, &AggItem::nonnull_row_count))) {
        TVec ro_fin_tgts, ro_proj_tgts;
        size_t aidx = 0;
        for (const NE& t : expr.target_list) {
          if (IsCol(t.expression) && Has(okeys, ColOf(t.expression))) {
            ro_fin_tgts.push_back(t);
            ro_proj_tgts.push_back(t);
            continue;
          }
          const AggItem& item = agg_items[aidx++];
          const Str fin_name =
              needs_ro_coalesce_proj ? item.synth : item.out_name;
          Expr fin_arg = ColumnValueExp(Col("", item.synth));
          if (item.nonnull_row_count) {
            // Unmatched left rows still emit 1 row in LEFT OUTER JOIN.
            fin_arg = FunctionCallExp(
                "coalesce", {std::move(fin_arg), ConstantValueExp(Value(1))});
          }
          auto fa = std::make_shared<AggregateExpression>(
              item.type == AT::kCount ? AT::kSum : item.type,
              std::move(fin_arg), false);
          if (item.is_partial_sum_avg) {
            fa->SetPartialMode(PartialAggMode::kFinal);
          }
          fa->SetArrayElementSqlType(item.array_elem_type);
          ro_fin_tgts.emplace_back(fin_name, std::move(fa));
          if (needs_ro_coalesce_proj) {
            Expr proj_expr = ColumnValueExp(Col("", fin_name));
            if (item.strict_count_col.has_value()) {
              // Unmatched groups have SUM(NULL) == NULL; SQL COUNT(col) is 0.
              proj_expr = FunctionCallExp(
                  "coalesce",
                  {std::move(proj_expr), ConstantValueExp(Value(0))});
            }
            ro_proj_tgts.emplace_back(item.out_name, std::move(proj_expr));
          }
        }
        if (needs_ro_coalesce_proj) {
          LE fin_agg = WithChild(expr, outer_j, std::move(ro_fin_tgts));
          fin_agg.output_schema = Schema{};
          const GId fin_gid =
              b.Derive(m.Get(in_id).relations,
                       "eager_final_agg:" + GroupIdsTag({outer_j}) +
                           TargetListFingerprint(fin_agg.target_list),
                       std::move(fin_agg), {in_id}, true);
          b.Emit(MakeLE(Op::kProjection, {fin_gid}, {}, std::move(ro_proj_tgts),
                        expr.output_schema));
        } else {
          b.Emit(WithChild(expr, outer_j, std::move(ro_fin_tgts)));
        }
      } else {
        b.Emit(WithChild(expr, outer_j, fin_tgts));
      }
    } else {
      b.Emit(WithChild(
          expr,
          DeriveSideJoin(b, m.Get(in_id).relations, "eager_agg_join:", side,
                         pre_agg, oid, j.predicate, {in_id}),
          fin_tgts));
    }
  };
  // Two-sided Yan-Larson eager aggregation over inner equi-joins: pre-aggregate
  // both sides on `(group_keys_on_side ∪ join_keys_on_side)`, join the compact
  // partial groups, scale each side's partial SUM/AVG state (via
  // `__scale_partial_sum` in exact Int128 / ExactF64Sum / 384-bit NUMERIC) and
  // COUNT by the partner's row multiplicity `COUNT(*)`, and finalize once.
  auto try_both = [&](const LE& j, GId lid, const StrVec& lv, const StrSet& lr,
                      GId rid, const StrVec& rv, const StrSet& rr,
                      const std::vector<std::pair<Col, Col>>& eqs) {
    if (j.operation != Op::kJoin || j.join_type != 0) {
      return;
    }
    const std::array<GId, 2> sids = {lid, rid};
    if (Tagged(m, sids[0], "eager_pre_agg:") ||
        Tagged(m, sids[1], "eager_pre_agg:")) {
      return;
    }
    for (const auto& [lc, rc] : eqs) {
      if (!ColumnsProvenSameEcType(m, lc, rc)) {
        return;
      }
      const Column* lcol = LookupMemoCol(m, lc);
      const Column* rcol = LookupMemoCol(m, rc);
      if (lcol == nullptr || rcol == nullptr ||
          lcol->IsBool() != rcol->IsBool()) {
        return;
      }
    }
    const std::array<const StrSet*, 2> srs = {&lr, &rr};
    const std::array<const StrVec*, 2> svs = {&lv, &rv};
    std::array<std::vector<Col>, 2> pkeys;
    std::array<std::vector<Expr>, 2> pgrp, nn;
    std::array<Str, 2> ktag;
    std::array<bool, 2> covers_ck = {false, false};
    for (int s = 0; s < 2; ++s) {
      StrSet seen_lower, kstrs;
      auto add_key = [&](const Col& c) {
        if (const bool dup = Has(pkeys[s], c);
            dup || !seen_lower.insert(AsciiToLower(c.name)).second) {
          return dup;
        }
        pkeys[s].push_back(c);
        const Str cs = c.ToString();
        kstrs.insert(cs);
        pgrp[s].push_back(ColumnValueExp(c));
        ktag[s] += cs + ",";
        return true;
      };
      const auto& lp = m.Get(sids[s]).logical_properties;
      for (const Col& c : okeys) {
        if (srs[s]->contains(c.schema) && !add_key(c)) {
          return;
        }
      }
      for (const auto& p : eqs) {
        const Col& col = s == 0 ? p.first : p.second;
        if (!lp.IsNotNull(col.ToString())) {
          nn[s].push_back(UnaryExpressionExp(ColumnValueExp(col),
                                             UnaryOperation::kIsNotNull));
        }
        if (!add_key(col)) {
          return;
        }
      }
      if (pgrp[s].empty()) {
        return;
      }
      covers_ck[s] = rg::any_of(lp.candidate_keys, [&](const auto& ck) {
        return !ck.empty() && AllIn(ck, kstrs);
      });
    }
    if (covers_ck[0] && covers_ck[1]) {
      return;
    }
    // Single-sided `try_side` already emits the strictly cheaper unscaled plan
    // when the opposite side is unique on the join keys and holds no aggs.
    if (!is_ungrouped &&
        ((!covers_ck[0] && covers_ck[1] && AllIn(agg_reqs, lr)) ||
         (!covers_ck[1] && covers_ck[0] && AllIn(agg_reqs, rr)))) {
      return;
    }
    std::vector<int> agg_side(agg_items.size(), -1);
    std::array<bool, 2> needs_cnt = {false, false};
    bool any_count = false;
    bool needs_scale_proj = false;
    for (size_t i = 0; i < agg_items.size(); ++i) {
      const AggItem& item = agg_items[i];
      if (item.type == AT::kCount) {
        any_count = true;
      }
      if (item.nonnull_row_count) {
        agg_side[i] = -1;
        needs_cnt[0] = true;
        needs_cnt[1] = true;
        needs_scale_proj = true;
        continue;
      }
      const bool in_l = AllIn(item.reqs, lr);
      const bool in_r = AllIn(item.reqs, rr);
      if (!in_l && !in_r) {
        return;
      }
      const int s = in_l ? 0 : 1;
      agg_side[i] = s;
      if (OneOf(item.type, AT::kMin, AT::kMax)) {
        if (!item.min_max_lossless) {
          return;
        }
      } else {
        needs_cnt[1 - s] = true;
        needs_scale_proj = true;
      }
    }
    const StrVec in_rels = m.Get(in_id).relations;
    StrSet used_names;
    const auto& table_schemas = m.GetTableSchemas();
    for (const Str& rel : in_rels) {
      if (const auto it = table_schemas.find(rel); it != table_schemas.end()) {
        for (size_t ci = 0; ci < it->second.ColumnCount(); ++ci) {
          used_names.insert(AsciiToLower(it->second.GetColumn(ci).Name().name));
        }
      }
    }
    for (const Col& c : okeys) {
      used_names.insert(AsciiToLower(c.name));
    }
    for (const NE& t : expr.target_list) {
      if (!t.name.empty()) {
        used_names.insert(AsciiToLower(t.name));
      }
    }
    size_t synth_seq = 0;
    auto fresh_name = [&](SV prefix) -> Str {
      while (true) {
        Str cand = Str(prefix) + IntegerToString(synth_seq++);
        if (used_names.insert(AsciiToLower(cand)).second) {
          return cand;
        }
      }
    };
    std::array<TVec, 2> side_tgts;
    std::vector<Str> pre_names(agg_items.size());
    for (size_t i = 0; i < agg_items.size(); ++i) {
      if (agg_side[i] < 0) {
        continue;
      }
      const AggItem& item = agg_items[i];
      auto pre = CloneAggregate(*item.raw, false);
      if (item.is_partial_sum_avg) {
        pre->SetPartialMode(PartialAggMode::kPartial);
        pre->SetArrayElementSqlType(item.array_elem_type);
      }
      pre_names[i] = fresh_name("$ea_pre_");
      side_tgts[agg_side[i]].emplace_back(pre_names[i], std::move(pre));
    }
    std::array<Str, 2> cnt_names;
    for (int s = 0; s < 2; ++s) {
      if (needs_cnt[s]) {
        cnt_names[s] = fresh_name(s == 0 ? "$ea_cnt_l_" : "$ea_cnt_r_");
        side_tgts[s].emplace_back(cnt_names[s],
                                  AggregateExpressionExp(AT::kCount, nullptr));
      }
    }
    if (side_tgts[0].empty() || side_tgts[1].empty()) {
      return;
    }
    std::array<GId, 2> pre_agg = {kInvalidGroup, kInvalidGroup};
    for (int s = 0; s < 2; ++s) {
      const GId nng = nn[s].empty()
                          ? kInvalidGroup
                          : b.DeriveSel(*svs[s], "eager_nn_filter:", sids[s],
                                        Canon(nn[s]), {sids[s]}, true);
      const GId pre_in = nng != kInvalidGroup ? nng : sids[s];
      pre_agg[s] = b.Derive(*svs[s],
                            "eager_pre_agg:" + GroupIdsTag({pre_in}) + ktag[s] +
                                TargetListFingerprint(side_tgts[s]),
                            {.operation = Op::kAggregation,
                             .children = {pre_in},
                             .target_list = std::move(side_tgts[s]),
                             .grouping_sets = std::move(pgrp[s])},
                            {in_id, sids[0], sids[1]}, true);
      if (pre_agg[s] == kInvalidGroup) {
        return;
      }
    }
    std::vector<Expr> eq_preds;
    eq_preds.reserve(eqs.size());
    for (const auto& [lc, rc] : eqs) {
      eq_preds.push_back(BinaryExpressionExp(ColumnValueExp(lc), BO::kEquals,
                                             ColumnValueExp(rc)));
    }
    const GId join_g = b.DeriveBin(in_rels, "eager_agg_join:", Op::kJoin,
                                   pre_agg[0], pre_agg[1], Canon(eq_preds),
                                   {in_id, pre_agg[0], pre_agg[1]});
    if (join_g == kInvalidGroup) {
      return;
    }
    GId agg_in = join_g;
    std::vector<Str> fin_arg_names(agg_items.size());
    if (needs_scale_proj) {
      TVec proj_tgts;
      std::vector<Col> emitted_okeys;
      for (const Col& c : okeys) {
        if (!Has(emitted_okeys, c)) {
          emitted_okeys.push_back(c);
          // Empty alias preserves the qualified ColumnName (and collation /
          // signedness) across ProjectionPlan::CalcSchema.
          proj_tgts.emplace_back("", ColumnValueExp(c));
        }
      }
      Str shared_star_name;
      for (size_t i = 0; i < agg_items.size(); ++i) {
        const AggItem& item = agg_items[i];
        if (agg_side[i] < 0) {
          if (shared_star_name.empty()) {
            shared_star_name = fresh_name("$ea_scl_");
            proj_tgts.emplace_back(
                shared_star_name,
                BinaryExpressionExp(ColumnValueExp(Col("", cnt_names[0])),
                                    BO::kMultiply,
                                    ColumnValueExp(Col("", cnt_names[1]))));
          }
          fin_arg_names[i] = shared_star_name;
        } else if (item.is_partial_sum_avg) {
          fin_arg_names[i] = fresh_name("$ea_scl_");
          proj_tgts.emplace_back(
              fin_arg_names[i],
              FunctionCallExp(
                  "__scale_partial_sum",
                  {ColumnValueExp(Col("", pre_names[i])),
                   ColumnValueExp(Col("", cnt_names[1 - agg_side[i]]))}));
        } else if (item.type == AT::kCount) {
          fin_arg_names[i] = fresh_name("$ea_scl_");
          proj_tgts.emplace_back(
              fin_arg_names[i],
              BinaryExpressionExp(
                  ColumnValueExp(Col("", pre_names[i])), BO::kMultiply,
                  ColumnValueExp(Col("", cnt_names[1 - agg_side[i]]))));
        } else {
          fin_arg_names[i] = pre_names[i];
          proj_tgts.emplace_back("", ColumnValueExp(Col("", pre_names[i])));
        }
      }
      agg_in =
          b.Derive(in_rels,
                   "eager_scale_proj:" + GroupIdsTag({join_g}) +
                       TargetListFingerprint(proj_tgts),
                   MakeLE(Op::kProjection, {join_g}, {}, std::move(proj_tgts)),
                   {in_id, join_g}, true);
      if (agg_in == kInvalidGroup) {
        return;
      }
    } else {
      fin_arg_names = pre_names;
    }
    const bool needs_out_coalesce = is_ungrouped && any_count;
    TVec both_fin_tgts, out_proj_tgts;
    size_t aidx = 0;
    for (const NE& t : expr.target_list) {
      if (IsCol(t.expression) && Has(okeys, ColOf(t.expression))) {
        both_fin_tgts.push_back(t);
        continue;
      }
      const size_t i = aidx++;
      const AggItem& item = agg_items[i];
      const Str fin_name =
          needs_out_coalesce ? fresh_name("$ea_fin_") : item.out_name;
      auto fa = std::make_shared<AggregateExpression>(
          item.type == AT::kCount ? AT::kSum : item.type,
          ColumnValueExp(Col("", fin_arg_names[i])), false);
      if (item.is_partial_sum_avg) {
        fa->SetPartialMode(PartialAggMode::kFinal);
      }
      fa->SetArrayElementSqlType(item.array_elem_type);
      both_fin_tgts.emplace_back(fin_name, std::move(fa));
      if (needs_out_coalesce) {
        Expr pe = ColumnValueExp(Col("", fin_name));
        if (item.type == AT::kCount) {
          // Ungrouped COUNT over an empty join returns 0, whereas SUM is NULL.
          pe = FunctionCallExp(
              "coalesce", {std::move(pe), ConstantValueExp(Value(int64_t{0}))});
        }
        out_proj_tgts.emplace_back(item.out_name, std::move(pe));
      }
    }
    if (needs_out_coalesce) {
      LE fin_agg = WithChild(expr, agg_in, std::move(both_fin_tgts));
      fin_agg.output_schema = Schema{};
      const GId fin_gid =
          b.Derive(in_rels,
                   "eager_final_agg:" + GroupIdsTag({agg_in}) +
                       TargetListFingerprint(fin_agg.target_list),
                   std::move(fin_agg), {in_id, agg_in}, true);
      if (fin_gid != kInvalidGroup) {
        b.Emit(MakeLE(Op::kProjection, {fin_gid}, {}, std::move(out_proj_tgts),
                      expr.output_schema));
      }
    } else {
      b.Emit(WithChild(expr, agg_in, std::move(both_fin_tgts)));
    }
    // One-sided scaled Yan-Larson eager aggregation: pre-aggregate only side
    // `s`, join against raw side `1 - s`, and weight side `1 - s`'s SUM/AVG/
    // COUNT directly by `cnt_names[s]` (avoiding a high-cardinality pre-agg on
    // side `1 - s` and a scaling Projection stage).
    for (int s = 0; s < 2; ++s) {
      if (covers_ck[s] || pre_agg[s] == kInvalidGroup) {
        continue;
      }
      const GId jl_1s = (s == 0) ? pre_agg[0] : sids[0];
      const GId jr_1s = (s == 0) ? sids[1] : pre_agg[1];
      const GId join_1s =
          b.DeriveBin(in_rels, "eager_1s_join:", Op::kJoin, jl_1s, jr_1s,
                      Canon(eq_preds), {in_id, jl_1s, jr_1s});
      if (join_1s == kInvalidGroup) {
        continue;
      }
      TVec one_fin_tgts, one_out_proj_tgts;
      size_t oaidx = 0;
      for (const NE& t : expr.target_list) {
        if (IsCol(t.expression) && Has(okeys, ColOf(t.expression))) {
          one_fin_tgts.push_back(t);
          continue;
        }
        const size_t i = oaidx++;
        const AggItem& item = agg_items[i];
        const Str fin_name =
            needs_out_coalesce ? fresh_name("$ea_fin_") : item.out_name;
        std::shared_ptr<AggregateExpression> fa;
        if (agg_side[i] < 0) {
          fa = std::make_shared<AggregateExpression>(
              AT::kSum, ColumnValueExp(Col("", cnt_names[s])), false);
        } else if (agg_side[i] == s) {
          fa = std::make_shared<AggregateExpression>(
              item.type == AT::kCount ? AT::kSum : item.type,
              ColumnValueExp(Col("", pre_names[i])), false);
          if (item.is_partial_sum_avg) {
            fa->SetPartialMode(PartialAggMode::kFinal);
          }
          fa->SetArrayElementSqlType(item.array_elem_type);
        } else if (item.type == AT::kCount &&
                   (!item.raw->Child() ||
                    (IsCol(item.raw->Child()) &&
                     ColOf(item.raw->Child()).name == "*"))) {
          fa = std::make_shared<AggregateExpression>(
              AT::kSum, ColumnValueExp(Col("", cnt_names[s])), false);
        } else {
          fa = CloneAggregate(*item.raw, false);
          if (!OneOf(item.type, AT::kMin, AT::kMax)) {
            fa->SetRowWeight(ColumnValueExp(Col("", cnt_names[s])));
          }
        }
        one_fin_tgts.emplace_back(fin_name, std::move(fa));
        if (needs_out_coalesce) {
          Expr pe = ColumnValueExp(Col("", fin_name));
          if (item.type == AT::kCount) {
            pe = FunctionCallExp(
                "coalesce",
                {std::move(pe), ConstantValueExp(Value(int64_t{0}))});
          }
          one_out_proj_tgts.emplace_back(item.out_name, std::move(pe));
        }
      }
      if (needs_out_coalesce) {
        LE fin_agg = WithChild(expr, join_1s, std::move(one_fin_tgts));
        fin_agg.output_schema = Schema{};
        const GId fin_gid =
            b.Derive(in_rels,
                     "eager_1s_final_agg:" + GroupIdsTag({join_1s}) +
                         TargetListFingerprint(fin_agg.target_list),
                     std::move(fin_agg), {in_id, join_1s}, true);
        if (fin_gid != kInvalidGroup) {
          b.Emit(MakeLE(Op::kProjection, {fin_gid}, {},
                        std::move(one_out_proj_tgts), expr.output_schema));
        }
      } else {
        b.Emit(WithChild(expr, join_1s, std::move(one_fin_tgts)));
      }
    }
  };
  auto visit_join = [&](const LE& j) {
    if (j.join_type != 0 || !SafePlannerExpression(m, *j.predicate)) {
      return;
    }
    const StrVec& lv = m.Get(j.children[0]).relations;
    const StrVec& rv = m.Get(j.children[1]).relations;
    const StrSet lr = RelSet(lv), rr = RelSet(rv);
    std::vector<std::pair<Col, Col>> eqs;
    for (const Expr& conj : SplitConjuncts(*j.predicate)) {
      const auto eq = MatchColEq(conj);
      if (!eq || eq->first.schema.empty() || eq->second.schema.empty()) {
        return;
      }
      const auto& [lc, rc] = *eq;
      const bool l2r = lr.contains(lc.schema) && rr.contains(rc.schema);
      if (!l2r && !(rr.contains(lc.schema) && lr.contains(rc.schema))) {
        return;
      }
      eqs.emplace_back(l2r ? lc : rc, l2r ? rc : lc);
    }
    if (!eqs.empty()) {
      if (!is_ungrouped) {
        try_side(j, 0, lv, lr, eqs);
        try_side(j, 1, rv, rr, eqs);
      }
      // Canonicalize inner-join operand and equi-conjunct order so commuted
      // `(L, R)` and `(R, L)` inputs share one derived eager-agg chain instead
      // of doubling `eager_agg_join` / `eager_scale_proj` / `eager_final_agg`.
      const GId jl = m.FindGroup(j.children[0]);
      const GId jr = m.FindGroup(j.children[1]);
      std::vector<std::pair<Col, Col>> canon_eqs;
      canon_eqs.reserve(eqs.size());
      if (jl > jr) {
        for (const auto& [lc, rc] : eqs) {
          canon_eqs.emplace_back(rc, lc);
        }
      } else {
        canon_eqs = eqs;
      }
      rg::sort(canon_eqs, [](const auto& a, const auto& b) {
        const Str al = a.first.ToString();
        const Str bl = b.first.ToString();
        return al != bl ? al < bl : a.second.ToString() < b.second.ToString();
      });
      if (jl > jr) {
        try_both(j, jr, rv, rr, jl, lv, lr, canon_eqs);
      } else {
        try_both(j, jl, lv, lr, jr, rv, rr, canon_eqs);
      }
    }
  };
  ForEachAggInputJoin(m, in_id, Op::kJoin, visit_join);
  ForEachAggInputJoin(m, in_id, Op::kOuterJoin, visit_join);
}

bool HasDisjointUnionTag(const std::vector<Col>& gkeys, const StrVec& ucols,
                         const std::vector<TVec>& btgts) {
  return rg::any_of(gkeys, [&](const Col& key) {
    auto eq = [&](const Str& s) { return IdentifierEquals(s, key.name); };
    const auto it = rg::find_if(ucols, eq);
    if (it == ucols.end() ||
        rg::find_if(it + 1, ucols.end(), eq) != ucols.end()) {
      return false;
    }
    const auto pos = static_cast<size_t>(it - ucols.begin());
    std::vector<Value> tags;
    return rg::all_of(btgts, [&](const TVec& bt) {
      const Expr& item = bt[pos].expression;
      const Value* v = IsConst(item) && !ContainsParameterSlot(item)
                           ? &item->AsConstantValue().GetValue()
                           : nullptr;
      if (v == nullptr || v->IsNull() || v->Collation() != 0 ||
          !ScalarDom(v->type) ||
          (!tags.empty() && v->type != tags.front().type) || Has(tags, *v)) {
        return false;
      }
      tags.push_back(*v);
      return true;
    });
  });
}

bool TryDisjointUnionAggBypass(const Bld& b, Memo& m, const LE& expr,
                               const std::vector<Col>& gkeys, const LE& u) {
  if (gkeys.empty() || u.children.size() < 2) {
    return false;
  }
  const auto ucols = UnionOutputColumnNames(m, u);
  if (!ucols) {
    return false;
  }
  std::vector<TVec> btgts;
  for (GId cid : u.children) {
    const auto& ex = m.Get(cid).expressions;
    const auto it = rg::find_if(ex, [&](const LE& x) {
      return x.operation == Op::kProjection &&
             x.target_list.size() == ucols->size();
    });
    if (it == ex.end() || !rg::all_of(it->target_list, [](const NE& t) {
          return t.expression && IsPureScalarExpression(t.expression);
        })) {
      return false;
    }
    btgts.push_back(it->target_list);
  }
  if (!HasDisjointUnionTag(gkeys, *ucols, btgts)) {
    return false;
  }
  std::vector<GId> pushed;
  const Str fp = expr.Fingerprint();
  for (size_t i = 0; i < u.children.size(); ++i) {
    const GId bid = u.children[i];
    // Remap against the branch's projected output columns (not btgts[i]'s
    // underlying expressions) because the pushed aggregation sits above bid.
    const auto bouts = BranchOutputColumns(m, m.Get(bid));
    if (!bouts || bouts->size() != ucols->size()) {
      return false;
    }
    auto remap = [&](Expr& slot) {
      auto r =
          RemapUnionExprToBranch(slot, *ucols, *bouts, true, &expr.target_list);
      if (!r) {
        return false;
      }
      slot = std::move(*r);
      return true;
    };
    LE be = WithChild(expr, bid);
    if (!rg::all_of(be.grouping_sets, remap) ||
        !rg::all_of(be.target_list, remap, &NE::expression) ||
        (HasPred(be) && !remap(*be.predicate))) {
      return false;
    }
    const GId bagg = b.Derive(m.Get(bid).relations,
                              "disjoint_union_agg_branch_" + std::to_string(i) +
                                  ":" + std::to_string(bid) + ":" + fp,
                              std::move(be), {bid}, true);
    if (bagg == kInvalidGroup) {
      return false;
    }
    pushed.push_back(bagg);
  }
  b.Emit(MakeLE(Op::kUnionAll, std::move(pushed), {}, expr.target_list,
                expr.output_schema));
  return true;
}

// Unified aggregate_union_transpose: omits the outer re-aggregation when a
// grouping key carries pairwise-disjoint constant branch tags; otherwise emits
// two-phase partial/final aggregation for non-distinct COUNT/MIN/MAX and
// exact PartialAggMode SUM/AVG (INT64/UINT64/FLOAT64/NUMERIC when all branches
// agree).
void AggUnionTranspose(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || expr.target_list.empty() ||
      Tagged(m, in_id, "union_all_pushed_aggs:") ||
      Tagged(m, in_id, "disjoint_union_agg_branch_")) {
    return;
  }
  const auto gkeys = ColKeys(expr.grouping_sets);
  const Bld b{m, g};

  // Precompute two-phase partial/final target lists when eligible.
  bool two_phase_ok = rg::all_of(expr.grouping_sets, IsCol);
  TVec base_bt, put, ft;
  std::vector<bool> is_partial_sum_avg;
  if (two_phase_ok) {
    is_partial_sum_avg.reserve(expr.target_list.size());
    StrSet used_lower, seen_agg;
    for (const Col& k : gkeys) {
      used_lower.insert(AsciiToLower(k.name));
    }
    for (const NE& t : expr.target_list) {
      if (t.expression && t.expression->Type() != Tag::kAggregateExp) {
        used_lower.insert(AsciiToLower(t.name));
      }
    }
    const auto in_gkeys = [&](const Col& tc) {
      return rg::any_of(gkeys, [&](const Col& gk) {
        return tc == gk || ((tc.schema.empty() || gk.schema.empty()) &&
                            IdentifierEquals(tc.name, gk.name));
      });
    };
    bool has_agg = false;
    for (size_t i = 0; i < expr.target_list.size(); ++i) {
      const NE& t = expr.target_list[i];
      if (!t.expression) {
        two_phase_ok = false;
        break;
      }
      Str pn = t.name;
      if (t.expression->Type() == Tag::kAggregateExp) {
        const auto& a = t.expression->AsAggregateExpression();
        const Str lo = AsciiToLower(t.name);
        const bool sum_avg = OneOf(a.GetType(), AT::kSum, AT::kAvg);
        // INT64/UINT64/DOUBLE SUM/AVG use exact kPartial (kBytes: Int128 /
        // ExactF64Sum / count) -> kFinal so overflow/Inf/division happen once.
        if (t.name.empty() || !seen_agg.insert(lo).second || a.Distinct() ||
            !SimpleAgg(a) || a.GetPartialMode() != PartialAggMode::kNone ||
            (!sum_avg && !OneOf(a.GetType(), AT::kCount, AT::kMin, AT::kMax)) ||
            (sum_avg && !a.Child())) {
          two_phase_ok = false;
          break;
        }
        if (used_lower.contains(lo)) {
          pn = "__agg_partial_" + std::to_string(i) + "_" + t.name;
        }
        const AT at = a.GetType() == AT::kCount ? AT::kSum : a.GetType();
        ft.emplace_back(t.name,
                        AggregateExpressionExp(at, ColumnValueExp(Col(pn))));
        is_partial_sum_avg.push_back(sum_avg);
        has_agg = true;
      } else {
        if (ContainsAggregate(t.expression) ||
            !rg::all_of(t.expression->TouchedColumns(), in_gkeys)) {
          two_phase_ok = false;
          break;
        }
        ft.push_back(t);
        is_partial_sum_avg.push_back(false);
      }
      put.emplace_back(pn, ColumnValueExp(Col(pn)));
      base_bt.emplace_back(std::move(pn), t.expression);
    }
    two_phase_ok = two_phase_ok && has_agg;
  }
  Str tfp;
  if (two_phase_ok) {
    tfp = TargetListFingerprint(expr.target_list);
    tfp += "|gs=" + std::to_string(expr.grouping_sets.size()) + ":";
    for (const Expr& gs : expr.grouping_sets) {
      const Str id = gs ? ExpressionIdentity(gs) : Str{};
      tfp += std::to_string(id.size()) + "#" + id + ";";
    }
  }
  auto try_union = [&](const LE& u) {
    if (u.children.empty()) {
      return;
    }
    if (TryDisjointUnionAggBypass(b, m, expr, gkeys, u) || !two_phase_ok) {
      return;
    }
    const auto ucols = UnionOutputColumnNames(m, u);
    const Schema* usc =
        u.output_schema.ColumnCount() > 0 ? &u.output_schema : nullptr;
    const bool any_partial_sum_avg =
        rg::any_of(is_partial_sum_avg, [](bool v) { return v; });
    std::vector<Str> agreed_elem(base_bt.size());
    for (size_t ti = 0; ti < base_bt.size(); ++ti) {
      if (is_partial_sum_avg[ti] && usc != nullptr) {
        agreed_elem[ti] = ResolveSumAvgElemType(
            m, base_bt[ti].expression->AsAggregateExpression().Child(), usc);
        if (agreed_elem[ti].empty()) {
          return;
        }
      }
    }
    struct BranchAgg {
      GId bid;
      TVec bt;
      std::vector<Expr> bgs;
    };
    std::vector<BranchAgg> branch_aggs;
    branch_aggs.reserve(u.children.size());
    for (size_t i = 0; i < u.children.size(); ++i) {
      const GId bid = u.children[i];
      TVec bt = base_bt;
      std::vector<Expr> bgs = expr.grouping_sets;
      const auto bo = ucols ? BranchOutputColumns(m, m.Get(bid)) : std::nullopt;
      auto rm = [&](Expr& s) {
        auto r = RemapUnionExprToBranch(s, *ucols, *bo, true);
        if (!r) {
          return false;
        }
        s = std::move(*r);
        return true;
      };
      if (!bo || bo->size() != ucols->size()) {
        if (any_partial_sum_avg) {
          return;
        }
      } else if (!rg::all_of(bt, rm, &NE::expression) || !rg::all_of(bgs, rm)) {
        return;
      }
      for (size_t ti = 0; ti < bt.size(); ++ti) {
        if (!is_partial_sum_avg[ti]) {
          continue;
        }
        if (!bt[ti].expression ||
            bt[ti].expression->Type() != Tag::kAggregateExp) {
          return;
        }
        const auto& ba_expr = bt[ti].expression->AsAggregateExpression();
        const Str belem = ResolveBranchSumAvgElemType(m, bid, ba_expr.Child());
        if (belem.empty()) {
          return;
        }
        if (agreed_elem[ti].empty()) {
          agreed_elem[ti] = belem;
        } else if (agreed_elem[ti] != belem) {
          return;
        }
        // Apply kPartial after RemapUnionExprToBranch so partial_mode_ is
        // always preserved on the rewritten branch aggregate.
        auto pre = CloneAggregate(ba_expr, false);
        pre->SetPartialMode(PartialAggMode::kPartial);
        pre->SetArrayElementSqlType(belem);
        bt[ti].expression = std::move(pre);
      }
      branch_aggs.push_back(
          BranchAgg{.bid = bid, .bt = std::move(bt), .bgs = std::move(bgs)});
    }
    TVec u_ft = ft;
    for (size_t ti = 0; ti < u_ft.size(); ++ti) {
      if (!is_partial_sum_avg[ti]) {
        continue;
      }
      if (agreed_elem[ti].empty()) {
        return;
      }
      auto fa =
          CloneAggregate(u_ft[ti].expression->AsAggregateExpression(), false);
      fa->SetPartialMode(PartialAggMode::kFinal);
      fa->SetArrayElementSqlType(agreed_elem[ti]);
      u_ft[ti].expression = std::move(fa);
    }
    std::vector<GId> pushed;
    pushed.reserve(branch_aggs.size());
    for (size_t i = 0; i < branch_aggs.size(); ++i) {
      BranchAgg& br = branch_aggs[i];
      const GId ba = b.Derive(m.Get(br.bid).relations,
                              "agg_union_branch_" + std::to_string(i) + ":" +
                                  std::to_string(br.bid) + ":" + tfp,
                              {.operation = Op::kAggregation,
                               .children = {br.bid},
                               .target_list = std::move(br.bt),
                               .grouping_sets = std::move(br.bgs)},
                              {br.bid}, true);
      if (ba == kInvalidGroup) {
        return;
      }
      pushed.push_back(ba);
    }
    Str utag = "union_all_pushed_aggs:";
    rg::for_each(pushed, [&](GId p) { utag += IntegerToString(p) + ','; });
    TVec u_put;
    StrSet put_seen;
    for (const NE& pe : put) {
      if (!pe.name.empty()) {
        put_seen.insert(AsciiToLower(pe.name));
      }
    }
    for (const Col& gk : gkeys) {
      if (!gk.name.empty() && put_seen.insert(AsciiToLower(gk.name)).second) {
        u_put.emplace_back(gk.name, ColumnValueExp(Col("", gk.name)));
      }
    }
    u_put.insert(u_put.end(), put.begin(), put.end());
    const GId uoa =
        b.Derive(m.Get(g).relations, utag,
                 MakeLE(Op::kUnionAll, std::move(pushed), {}, std::move(u_put)),
                 {in_id}, true);
    if (uoa == kInvalidGroup) {
      return;
    }
    LE final_agg = WithChild(expr, uoa, std::move(u_ft));
    b.Emit(std::move(final_agg));
  };
  ForEachOp(m, in_id, Op::kUnionAll, 0, try_union);
  if (!m.Get(in_id).filter) {
    ForEachOp(m, in_id, Op::kCteConsumer, 1, [&](const LE& cc) {
      if (cc.children[0] != in_id) {
        ForEachOp(m, cc.children[0], Op::kUnionAll, 0, try_union);
      }
    });
  }
}

void SelfJoinAggToWin(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (expr.target_list.empty() || in_id == g ||
      Tagged(m, in_id, "self_join_win_sel:")) {
    return;
  }
  const Bld b{m, g};
  const auto& schemas = m.GetTableSchemas();
  auto scans_shared = [&](GId gid, const Str& sh) {
    return rg::any_of(m.Get(gid).expressions, [&](const LE& e) {
      const auto o =
          e.operation == Op::kScan ? schemas.find(e.table) : schemas.end();
      return e.operation == Op::kScan && !e.table.empty() &&
             (e.table == sh || (o != schemas.end() && o->second.Name() == sh));
    });
  };
  // Resolves the underlying plain single-table kScan group below kAggregation,
  // stepping through an optional column-only pass-through kProjection (such as
  // Stage 1b's `proj_below_agg:` or an unwrapped 1-ref CTE projection) and
  // recording any output-name -> base-column mapping.
  struct ResolvedAggScan {
    GId scan_gid{kInvalidGroup};
    bool has_proj{false};
    std::unordered_map<Str, Str> col_map{};
  };
  auto resolve_agg_scan = [&](GId gid, const Str& agg_br,
                              const Str& sh) -> ResolvedAggScan {
    if (PlainSingle(m, gid) && scans_shared(gid, sh)) {
      return ResolvedAggScan{.scan_gid = gid};
    }
    if (!PlainSingle(m, gid)) {
      return {};
    }
    for (const LE& pe : m.Get(gid).expressions) {
      if (pe.operation == Op::kProjection && pe.children.size() == 1 &&
          pe.children[0] != gid && PlainSingle(m, pe.children[0]) &&
          scans_shared(pe.children[0], sh)) {
        std::unordered_map<Str, Str> cmap;
        bool ok = !pe.target_list.empty();
        for (const NE& t : pe.target_list) {
          if (!IsCol(t.expression)) {
            ok = false;
            break;
          }
          const Col& sc = ColOf(t.expression);
          if (sc.name.empty() || sc.name == "*" ||
              (!sc.schema.empty() && !IdentifierEquals(sc.schema, agg_br))) {
            ok = false;
            break;
          }
          const Str out_n = !t.name.empty() ? t.name : sc.name;
          auto [it, ins] = cmap.emplace(AsciiToLower(out_n), sc.name);
          if (!ins && !IdentifierEquals(it->second, sc.name)) {
            ok = false;
            break;
          }
        }
        if (ok) {
          return ResolvedAggScan{.scan_gid = pe.children[0],
                                 .has_proj = true,
                                 .col_map = std::move(cmap)};
        }
      }
    }
    return {};
  };
  auto try_agg = [&](const OptExpr& sel_pred, const LE& join, GId sid, GId aid,
                     const Str& sr, const Str& join_br, const Str& agg_br,
                     const Str& sh, const LE& agg, const LE* mid_proj,
                     const std::vector<Expr>& outer_filters) {
    if (HasPred(agg) || agg.grouping_sets.empty()) {
      return;
    }
    const ResolvedAggScan rscan = resolve_agg_scan(agg.children[0], agg_br, sh);
    if (rscan.scan_gid == kInvalidGroup) {
      return;
    }
    auto resolve_agg_input_col = [&](const Col& c) -> std::optional<Str> {
      if (c.name.empty() || c.name == "*") {
        return std::nullopt;
      }
      if (!c.schema.empty() && !IdentifierEquals(c.schema, agg_br)) {
        return std::nullopt;
      }
      if (rscan.has_proj) {
        const auto it = rscan.col_map.find(AsciiToLower(c.name));
        return it != rscan.col_map.end() ? std::optional<Str>(it->second)
                                         : std::nullopt;
      }
      return c.schema == agg_br ? std::optional<Str>(c.name) : std::nullopt;
    };
    if (!agg.partition_by.empty()) {
      if (agg.partition_by.size() != agg.grouping_sets.size()) {
        return;
      }
      for (size_t i = 0; i < agg.grouping_sets.size(); ++i) {
        if (!agg.partition_by[i] || !agg.grouping_sets[i] ||
            ExpressionIdentity(agg.partition_by[i]) !=
                ExpressionIdentity(agg.grouping_sets[i])) {
          return;
        }
      }
    }
    struct KeyItem {
      Col gkc;
      Col sk;
      Str join_key_name;
      bool matched{false};
    };
    std::vector<KeyItem> keys;
    keys.reserve(agg.grouping_sets.size());
    StrSet seen_sk;
    StrSet seen_gk;
    for (const Expr& gk : agg.grouping_sets) {
      if (!IsCol(gk)) {
        return;
      }
      const Col& gkc = ColOf(gk);
      if (gkc.name.empty() ||
          (!gkc.schema.empty() && !IdentifierEquals(gkc.schema, agg_br))) {
        return;
      }
      const auto base_gk_name = resolve_agg_input_col(gkc);
      if (!base_gk_name.has_value()) {
        return;
      }
      const Col sk(sr, *base_gk_name);
      const auto gkt = ResolveMemoColumnType(m, sk);
      if (gkt && OneOf(*gkt, VT::kDouble, VT::kNull, VT::kArray, VT::kStruct)) {
        return;
      }
      if (!seen_sk.insert(AsciiToLower(sk.name)).second ||
          !seen_gk.insert(AsciiToLower(gkc.name)).second) {
        return;
      }
      keys.push_back(KeyItem{.gkc = gkc, .sk = sk, .join_key_name = gkc.name});
    }
    struct AggItem {
      const AggregateExpression* agg{nullptr};
      Str out_name;
      SV fn_name;
      Expr rebound;
      Str join_agg_name;
      Str wcol;
    };
    std::vector<AggItem> aggs;
    StrSet seen_agg_out;
    for (const NE& t : agg.target_list) {
      if (IsCol(t.expression) && rg::any_of(keys, [&](const KeyItem& ki) {
            return ColOf(t.expression) == ki.gkc;
          })) {
        continue;
      }
      if (!t.expression || t.expression->Type() != Tag::kAggregateExp ||
          t.name.empty()) {
        return;
      }
      const auto& a = t.expression->AsAggregateExpression();
      const SV fn_name = BasicAggName(a.GetType());
      if (a.Distinct() || !SimpleAgg(a) || fn_name.empty() || !a.Child()) {
        return;
      }
      auto rb = TransformExpr(
          a.Child(),
          [&](const Expr& o, const Col& c) -> OptExpr {
            if (c.name == "*") {
              return o;
            }
            const auto bn = resolve_agg_input_col(c);
            return bn ? OptExpr(ColumnValueExp(Col(sr, *bn))) : std::nullopt;
          },
          true);
      if (!rb || !*rb || !SafePlannerExpression(m, *rb) ||
          !seen_agg_out.insert(AsciiToLower(t.name)).second) {
        return;
      }
      aggs.push_back(AggItem{.agg = &a,
                             .out_name = t.name,
                             .fn_name = fn_name,
                             .rebound = std::move(*rb),
                             .join_agg_name = t.name});
    }
    if (aggs.empty()) {
      return;
    }
    if (mid_proj != nullptr) {
      if (mid_proj->target_list.empty()) {
        return;
      }
      std::vector<std::optional<Str>> mapped_keys(keys.size());
      std::vector<std::optional<Str>> mapped_aggs(aggs.size());
      StrSet used_dst;
      for (const NE& pt : mid_proj->target_list) {
        if (!IsCol(pt.expression)) {
          return;
        }
        const Col& pc = ColOf(pt.expression);
        const Str dst = !pt.name.empty() ? pt.name : pc.name;
        if (dst.empty()) {
          return;
        }
        const bool schema_ok =
            pc.schema.empty() || IdentifierEquals(pc.schema, agg_br);
        int hit_k = -1;
        for (size_t ki = 0; ki < keys.size(); ++ki) {
          if (pc == keys[ki].gkc ||
              (schema_ok && IdentifierEquals(pc.name, keys[ki].gkc.name))) {
            if (hit_k != -1) {
              return;
            }
            hit_k = static_cast<int>(ki);
          }
        }
        int hit_a = -1;
        for (size_t ai = 0; ai < aggs.size(); ++ai) {
          if (schema_ok && IdentifierEquals(pc.name, aggs[ai].out_name)) {
            if (hit_a != -1) {
              return;
            }
            hit_a = static_cast<int>(ai);
          }
        }
        if ((hit_k != -1) == (hit_a != -1)) {
          return;
        }
        if (hit_k != -1) {
          auto& slot = mapped_keys[static_cast<size_t>(hit_k)];
          if (slot.has_value()) {
            if (!IdentifierEquals(*slot, dst)) {
              return;
            }
          } else {
            if (!used_dst.insert(AsciiToLower(dst)).second) {
              return;
            }
            slot = dst;
          }
        } else {
          auto& slot = mapped_aggs[static_cast<size_t>(hit_a)];
          if (slot.has_value()) {
            if (!IdentifierEquals(*slot, dst)) {
              return;
            }
          } else {
            if (!used_dst.insert(AsciiToLower(dst)).second) {
              return;
            }
            slot = dst;
          }
        }
      }
      if (rg::any_of(mapped_keys,
                     [](const auto& s) { return !s.has_value(); }) ||
          rg::any_of(mapped_aggs,
                     [](const auto& s) { return !s.has_value(); })) {
        return;
      }
      for (size_t ki = 0; ki < keys.size(); ++ki) {
        keys[ki].join_key_name = std::move(*mapped_keys[ki]);
      }
      for (size_t ai = 0; ai < aggs.size(); ++ai) {
        aggs[ai].join_agg_name = std::move(*mapped_aggs[ai]);
      }
    } else {
      StrSet used_dst;
      for (const KeyItem& ki : keys) {
        if (!used_dst.insert(AsciiToLower(ki.join_key_name)).second) {
          return;
        }
      }
      for (const AggItem& ai : aggs) {
        if (!used_dst.insert(AsciiToLower(ai.join_agg_name)).second) {
          return;
        }
      }
    }
    for (AggItem& ai : aggs) {
      ai.wcol = "$self_win_" + ai.join_agg_name;
    }
    auto map_refs = [&](const Expr& e) {
      return TransformExpr(
          e,
          [&](const Expr& o, const Col& c) -> OptExpr {
            if (c.schema == sr) {
              return OptExpr(o);
            }
            if (c.schema.empty() || c.schema == join_br) {
              for (const AggItem& ai : aggs) {
                if (IdentifierEquals(c.name, ai.join_agg_name)) {
                  return OptExpr(ColumnValueExp(Col("", ai.wcol)));
                }
              }
            }
            for (const KeyItem& ki : keys) {
              if ((c.schema == join_br || (join_br == agg_br && c == ki.gkc)) &&
                  IdentifierEquals(c.name, ki.join_key_name)) {
                return OptExpr(ColumnValueExp(ki.sk));
              }
            }
            return std::nullopt;
          },
          true);
    };
    std::vector<Expr> mconjs;
    mconjs.reserve(keys.size() + outer_filters.size() + 4);
    for (const KeyItem& ki : keys) {
      mconjs.push_back(UnaryExpressionExp(ColumnValueExp(ki.sk),
                                          UnaryOperation::kIsNotNull));
    }
    auto match_key_eq = [&](const Col& s, const Col& bb) -> bool {
      for (KeyItem& ki : keys) {
        if (s == ki.sk && (bb.schema == join_br || bb.schema.empty()) &&
            IdentifierEquals(bb.name, ki.join_key_name)) {
          ki.matched = true;
          return true;
        }
      }
      return false;
    };
    std::optional<Schema> win_sc;
    if (const auto sit = schemas.find(sr); sit != schemas.end()) {
      std::vector<Column> agg_cols;
      agg_cols.reserve(aggs.size());
      bool all_aggs_typed = true;
      for (const AggItem& ai : aggs) {
        const Column* src_col = nullptr;
        if (IsCol(ai.rebound)) {
          const Col& cc = ColOf(ai.rebound);
          const int off = sit->second.Offset(Col("", cc.name));
          if (off >= 0 &&
              static_cast<size_t>(off) < sit->second.ColumnCount()) {
            src_col = &sit->second.GetColumn(static_cast<size_t>(off));
          }
        }
        std::optional<Column> agg_col;
        switch (ai.agg->GetType()) {
          case AT::kAvg:
            if (src_col != nullptr) {
              if (src_col->Type() == VT::kNumeric) {
                agg_col.emplace(Col(join_br, ai.join_agg_name), VT::kNumeric);
              } else if (OneOf(src_col->Type(), VT::kInt64, VT::kDouble)) {
                agg_col.emplace(Col(join_br, ai.join_agg_name), VT::kDouble);
              }
            }
            break;
          case AT::kCount:
            agg_col.emplace(Col(join_br, ai.join_agg_name), VT::kInt64);
            break;
          case AT::kSum:
            if (src_col != nullptr &&
                OneOf(src_col->Type(), VT::kInt64, VT::kDouble, VT::kNumeric)) {
              Column sc(Col(join_br, ai.join_agg_name), src_col->Type());
              if (src_col->IsUnsigned()) {
                sc.SetUnsigned(true);
              }
              agg_col = std::move(sc);
            }
            break;
          case AT::kMin:
          case AT::kMax:
            if (src_col != nullptr) {
              agg_col = src_col->Projected(Col(join_br, ai.join_agg_name));
            }
            break;
          default:
            break;
        }
        if (!agg_col.has_value()) {
          all_aggs_typed = false;
          break;
        }
        agg_cols.push_back(std::move(*agg_col));
      }
      if (all_aggs_typed) {
        std::vector<Column> cols;
        cols.reserve(sit->second.ColumnCount() + keys.size() + agg_cols.size());
        for (size_t ci = 0; ci < sit->second.ColumnCount(); ++ci) {
          Column c = sit->second.GetColumn(ci);
          c.Name() = Col(sr, c.Name().name);
          cols.push_back(std::move(c));
        }
        for (const KeyItem& ki : keys) {
          const int off = sit->second.Offset(Col("", ki.sk.name));
          if (off >= 0 &&
              static_cast<size_t>(off) < sit->second.ColumnCount()) {
            cols.push_back(sit->second.GetColumn(static_cast<size_t>(off))
                               .Projected(Col(join_br, ki.join_key_name)));
          }
        }
        for (Column& ac : agg_cols) {
          cols.push_back(std::move(ac));
        }
        win_sc.emplace("", std::move(cols));
      }
    }
    auto pred_safe = [&](const Expr& c) {
      if (!c) {
        return false;
      }
      if (SafePlannerExpression(m, c)) {
        return true;
      }
      if (!win_sc.has_value() || !IsPureScalarExpression(c)) {
        return false;
      }
      const ScopedActiveRewriteSchema guard(&*win_sc);
      return ExpressionCannotThrowForPlanner(c);
    };
    auto add_pred = [&](const Expr& p) {
      return rg::all_of(SplitConjuncts(p), [&](const Expr& c) {
        if (!pred_safe(c)) {
          return false;
        }
        if (const auto eq = MatchColEq(c);
            eq && (match_key_eq(eq->first, eq->second) ||
                   match_key_eq(eq->second, eq->first))) {
          return true;
        }
        auto mc = map_refs(c);
        if (!mc) {
          return false;
        }
        mconjs.push_back(std::move(*mc));
        return true;
      });
    };
    // Outer-table single-table residual filters are applied ABOVE the
    // unfiltered window so the aggregate side's full-table partition semantics
    // stay intact while outer rows are filtered identically.
    const auto sit_outer = schemas.find(sr);
    for (const Expr& of : outer_filters) {
      for (const Expr& c : SplitConjuncts(of)) {
        auto qual = TransformExpr(
            c,
            [&](const Expr& o, const Col& col) -> OptExpr {
              if (col.schema == sr) {
                return OptExpr(o);
              }
              if (col.schema.empty() && sit_outer != schemas.end() &&
                  sit_outer->second.Offset(Col("", col.name)) >= 0) {
                return OptExpr(ColumnValueExp(Col(sr, col.name)));
              }
              return std::nullopt;
            },
            true);
        if (!qual || !*qual || !pred_safe(*qual)) {
          return;
        }
        mconjs.push_back(std::move(*qual));
      }
    }
    TVec mproj;
    if ((HasPred(join) && !add_pred(*join.predicate)) ||
        (sel_pred && *sel_pred && !add_pred(*sel_pred)) ||
        !rg::all_of(keys, &KeyItem::matched) ||
        !rg::all_of(expr.target_list, [&](const NE& pt) {
          auto mp = map_refs(pt.expression);
          if (!mp) {
            return false;
          }
          mproj.emplace_back(pt.name, std::move(*mp));
          return true;
        })) {
      return;
    }
    std::vector<Expr> part_exprs;
    part_exprs.reserve(keys.size());
    for (const KeyItem& ki : keys) {
      part_exprs.push_back(ColumnValueExp(ki.sk));
    }
    const StrVec out_rels = m.Get(g).relations;
    const GId wbase =
        b.Derive(out_rels,
                 "self_join_win_base:" + std::to_string(sr.size()) + ":" + sr +
                     ":" + GroupIdsTag({sid, aid}) + sh,
                 {.operation = Op::kScan, .table = sh}, {sid, aid}, true);
    TVec wtargets;
    wtargets.reserve(aggs.size());
    Str wtag = "self_join_win:" + GroupIdsTag({wbase});
    for (AggItem& ai : aggs) {
      Expr wcall = WindowFunctionCallExp(
          Str(ai.fn_name), {std::move(ai.rebound)}, part_exprs, {});
      wtag += ai.wcol + "=" + wcall->ToString() + ";";
      wtargets.emplace_back(ai.wcol, std::move(wcall));
    }
    const GId wg = b.Derive(out_rels, wtag,
                            {.operation = Op::kWindow,
                             .children = {wbase},
                             .target_list = std::move(wtargets),
                             .partition_by = std::move(part_exprs)},
                            {wbase}, true);
    const GId nsel = b.DeriveSel(out_rels, "self_join_win_sel:", wg,
                                 Canon(mconjs), {wg, wbase}, true);
    b.Emit(WithChild(expr, nsel, std::move(mproj)));
  };
  auto visit_join = [&](const OptExpr& sel_pred, const LE& join) {
    if (join.join_type != 0) {
      return;
    }
    for (int side : {0, 1}) {
      const GId sid = join.children[side], aid = join.children[1 - side];
      const Group& sgrp = m.Get(sid);
      if (sgrp.relations.size() != 1 || sgrp.sample_barrier ||
          sgrp.tag.starts_with("self_join_win_") ||
          sgrp.tag.starts_with("mv_") || !PlainSingle(m, aid)) {
        continue;
      }
      const Str sr = sgrp.relations[0];
      const Str join_br = m.Get(aid).relations[0];
      const auto si = schemas.find(sr);
      if (si == schemas.end() || si->second.Name().empty()) {
        continue;
      }
      const Str sh(si->second.Name());
      std::vector<std::vector<Expr>> outer_filter_sets;
      if (scans_shared(sid, sh)) {
        std::vector<Expr> fs;
        if (sgrp.filter) {
          fs.push_back(sgrp.filter);
        }
        outer_filter_sets.push_back(std::move(fs));
      } else {
        ForEachOp<true>(m, sid, Op::kSelection, 1, [&](const LE& osel) {
          const GId og = osel.children[0];
          if (og != sid && m.Get(og).relations == sgrp.relations &&
              !m.Get(og).sample_barrier && scans_shared(og, sh)) {
            std::vector<Expr> fs;
            if (sgrp.filter) {
              fs.push_back(sgrp.filter);
            }
            fs.push_back(*osel.predicate);
            if (m.Get(og).filter) {
              fs.push_back(m.Get(og).filter);
            }
            outer_filter_sets.push_back(std::move(fs));
          }
        });
      }
      if (outer_filter_sets.empty()) {
        continue;
      }
      auto dispatch_agg_group = [&](GId agg_gid, const LE* mid_proj) {
        if (!PlainSingle(m, agg_gid)) {
          return;
        }
        const Str agg_br = m.Get(agg_gid).relations[0];
        if (sr == agg_br) {
          return;
        }
        const auto bi = schemas.find(agg_br);
        if (bi == schemas.end() || bi->second.Name() != sh) {
          return;
        }
        ForEachOp(m, agg_gid, Op::kAggregation, 1, [&](const LE& agg) {
          for (const auto& ofs : outer_filter_sets) {
            try_agg(sel_pred, join, sid, aid, sr, join_br, agg_br, sh, agg,
                    mid_proj, ofs);
          }
        });
      };
      auto dispatch_after_cte = [&](GId sub_gid) {
        dispatch_agg_group(sub_gid, nullptr);
        if (PlainSingle(m, sub_gid)) {
          ForEachOp(m, sub_gid, Op::kProjection, 1, [&](const LE& proj) {
            if (proj.children[0] != sub_gid) {
              dispatch_agg_group(proj.children[0], &proj);
            }
          });
        }
      };
      dispatch_after_cte(aid);
      ForEachOp(m, aid, Op::kCteConsumer, 1, [&](const LE& cc) {
        if (cc.children[0] != aid) {
          dispatch_after_cte(cc.children[0]);
        }
      });
    }
  };
  ForEachOp<true>(m, in_id, Op::kSelection, 1, [&](const LE& sel) {
    ForEachOp(m, sel.children[0], Op::kJoin, 2,
              [&](const LE& join) { visit_join(sel.predicate, join); });
  });
  ForEachOp(m, in_id, Op::kJoin, 2,
            [&](const LE& join) { visit_join(std::nullopt, join); });
}

struct JoinStep {
  GId jid{kInvalidGroup};
  LE jexpr{};
  int side{0};
};

// Enumerates the single-relation leaves of the inner-join tree rooted at
// `jroot` (bounded depth / walk / emission count) and calls `on_leaf(path,
// leaf)` with the root-first join path that reaches each leaf. Groups tagged
// `stop_tag` (an earlier rebuild) and `on_path` ancestors are not re-entered.
template <class Fn>
void WalkInnerJoinLeaves(const Memo& m, std::unordered_set<GId> on_path,
                         GId jroot, SV stop_tag, const size_t& emitted,
                         Fn&& on_leaf) {
  constexpr size_t kMaxDepth = 16;
  constexpr size_t kMaxEmitted = 16;
  constexpr size_t kMaxWalkSteps = 256;
  std::vector<JoinStep> path;
  size_t walk_steps = 0;
  auto walk = [&](auto& self, GId jid) -> void {
    if (emitted >= kMaxEmitted || walk_steps >= kMaxWalkSteps ||
        path.size() >= kMaxDepth || Tagged(m, jid, stop_tag) ||
        !on_path.insert(jid).second) {
      return;
    }
    ++walk_steps;
    ForEachOp<true>(m, jid, Op::kJoin, 2, [&](const LE& j) {
      if (emitted >= kMaxEmitted || walk_steps >= kMaxWalkSteps ||
          j.join_type != 0 || !SafeScalar(m, *j.predicate)) {
        return;
      }
      for (int s : {0, 1}) {
        const GId ch = j.children[static_cast<size_t>(s)];
        path.push_back(JoinStep{jid, j, s});
        if (m.Get(ch).relations.size() == 1) {
          if (emitted < kMaxEmitted) {
            on_leaf(path, ch);
          }
        } else {
          self(self, ch);
        }
        path.pop_back();
      }
    });
    on_path.erase(jid);
  };
  walk(walk, jroot);
}

// Columns of `frel` read by the join predicates on `path`; nullopt when a
// predicate reads an unqualified / star column or a sibling re-reads `frel`.
std::optional<std::vector<Col>> PathJoinColumns(
    const Memo& m, const std::vector<JoinStep>& path, const Str& frel) {
  std::vector<Col> keys;
  for (const JoinStep& st : path) {
    const GId sib = st.jexpr.children[static_cast<size_t>(1 - st.side)];
    if (Has(m.Get(sib).relations, frel)) {
      return std::nullopt;
    }
    for (const Col& c : (*st.jexpr.predicate)->TouchedColumns()) {
      if (c.schema.empty() || c.name == "*") {
        return std::nullopt;
      }
      if (c.schema == frel && !Has(keys, c)) {
        keys.push_back(c);
      }
    }
  }
  return keys;
}

// Rebuilds the inner-join `path` with its single-relation leaf `fid` replaced
// by Distinct(Projection(fid; keys)); returns the rebuilt root group or
// kInvalidGroup. Skips leaves already unique on `keys`.
GId DistinctLeafAndRejoin(const Bld& b, Memo& m,
                          const std::vector<JoinStep>& path, GId fid,
                          std::vector<Col> keys, SV post_tag) {
  if (path.empty() || keys.empty() || m.Get(fid).relations.size() != 1) {
    return kInvalidGroup;
  }
  const Str frel = m.Get(fid).relations[0];
  m.EnsureLogicalProperties(fid);
  StrSet key_names;
  for (const Col& k : keys) {
    InsertColumnMatcherNames(key_names, k);
  }
  if (m.Get(fid).logical_properties.IsUniqueOn(key_names)) {
    return kInvalidGroup;
  }
  rg::sort(keys, {}, &Col::name);
  TVec tgts;
  tgts.reserve(keys.size());
  Str ktag;
  for (const Col& k : keys) {
    tgts.emplace_back(k);
    ktag += k.name + ",";
  }
  const GId fp = b.Derive(
      {frel}, "eager_distinct_fact_proj:" + GroupIdsTag({fid}) + ktag,
      MakeLE(Op::kProjection, {fid}, {}, std::move(tgts)), {fid}, true);
  GId cur = b.Derive({frel}, "eager_distinct_fact:" + GroupIdsTag({fp}) + ktag,
                     MakeLE(Op::kDistinct, {fp}), {fp}, true);
  for (size_t k = path.size(); k-- > 0 && cur != kInvalidGroup;) {
    const JoinStep& st = path[k];
    const GId sib = st.jexpr.children[static_cast<size_t>(1 - st.side)];
    cur = DeriveSideJoin(b, m.Get(st.jid).relations, post_tag, st.side, cur,
                         sib, st.jexpr.predicate, {st.jid});
  }
  return cur;
}

// Unified eager_distinct_below_join:
// (1) Distinct(Join/LeftJoin(p, o)) when `o` is unique on the equi-join keys;
// (2) Distinct(Projection(InnerJoinTree)) deduplicating an unprojected
//     single-relation leaf's join-key projection at arbitrary inner-join depth
//     (no fixed 3-table or <=4-key cap).
void EagerDistinctBelowJoin(const Bindings& bd, Memo& m, GId g,
                            const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g) {
    return;
  }
  const Bld b{m, g};

  // (1) Direct Distinct over single-relation INNER / LEFT join.
  const std::vector<LE> jcands = m.Get(in_id).expressions;
  for (const LE& j : jcands) {
    const bool inner = j.operation == Op::kJoin && j.join_type == 0;
    const bool left = j.operation == Op::kOuterJoin && j.join_type == 0;
    if ((!inner && !left) || j.children.size() != 2 || !HasPred(j)) {
      continue;
    }
    const GId l = j.children[0], r = j.children[1];
    const StrVec lr = m.Get(l).relations;
    const StrVec rr = m.Get(r).relations;
    if (lr.size() != 1 || rr.size() != 1) {
      continue;
    }
    const auto has_non_binary_col = [](const LE& pe) {
      for (size_t i = 0; i < pe.output_schema.ColumnCount(); ++i) {
        if (pe.output_schema.GetColumn(i).GetCollation() != 0) {
          return true;
        }
      }
      return false;
    };
    for (int s = 0; s < (inner ? 2 : 1); ++s) {
      const GId pid = s == 0 ? l : r;
      const GId oid = s == 0 ? r : l;
      const Str& pr = s == 0 ? lr[0] : rr[0];
      const Str& or_ = s == 0 ? rr[0] : lr[0];
      if (RelationHasNonBinaryCollation(m, pr) ||
          rg::any_of(m.Get(pid).expressions, has_non_binary_col) ||
          HasOp(m, pid, Op::kDistinct)) {
        continue;
      }
      StrSet ocols;
      for (const Expr& c : SplitConjuncts(*j.predicate)) {
        const auto eq = MatchColEq(c);
        if (!eq) {
          continue;
        }
        if (eq->first.schema == pr && eq->second.schema == or_) {
          InsertColumnMatcherNames(ocols, eq->second);
        } else if (eq->first.schema == or_ && eq->second.schema == pr) {
          InsertColumnMatcherNames(ocols, eq->first);
        }
      }
      m.EnsureLogicalProperties(oid);
      if (ocols.empty() || !m.Get(oid).logical_properties.IsUniqueOn(ocols)) {
        continue;
      }
      const GId pd =
          b.Derive(m.Get(pid).relations,
                   "distinct_eager:" + pr + ':' + IntegerToString(pid),
                   MakeLE(Op::kDistinct, {pid}), {pid}, false);
      LE pj = j;
      pj.children =
          s == 0 ? std::vector<GId>{pd, oid} : std::vector<GId>{oid, pd};
      const Str jtag = "distinct_eager_join:" + pr + ":" +
                       (*j.predicate)->ToString() + ":" +
                       GroupIdsTag(pj.children);
      const GId pjg =
          b.Derive(m.Get(in_id).relations, jtag, std::move(pj), {in_id}, false);
      b.Emit(MakeLE(Op::kDistinct, {pjg}));
    }
  }

  // (2) Distinct(Projection(InnerJoinTree)) at arbitrary inner-join depth.
  size_t emitted = 0;
  ForEachOp(m, in_id, Op::kProjection, 1, [&](const LE& proj) {
    const GId jroot = proj.children[0];
    StrSet prels;
    auto ok_t = [&](const Expr& e) {
      return SafeScalar(m, e) && CollectSchemas(e, &prels);
    };
    if (proj.target_list.empty() ||
        Tagged(m, jroot, "eager_distinct_post_j:") ||
        !rg::all_of(proj.target_list, ok_t, &NE::expression) || prels.empty()) {
      return;
    }
    WalkInnerJoinLeaves(
        m, {g, in_id}, jroot, "eager_distinct_post_j:", emitted,
        [&](const std::vector<JoinStep>& path, GId fid) {
          if (Tagged(m, fid, "eager_distinct_fact:") ||
              HasOp(m, fid, Op::kDistinct)) {
            return;
          }
          const Str frel = m.Get(fid).relations[0];
          if (prels.contains(frel)) {
            return;
          }
          auto fkeys = PathJoinColumns(m, path, frel);
          if (!fkeys || fkeys->empty() ||
              rg::any_of(*fkeys, [&](const Col& fk) {
                return ColumnHasNonBinaryCollation(m, fk);
              })) {
            return;
          }
          const GId cur = DistinctLeafAndRejoin(
              b, m, path, fid, std::move(*fkeys), "eager_distinct_post_j:");
          if (cur == kInvalidGroup) {
            return;
          }
          const GId np =
              b.Derive(m.Get(in_id).relations,
                       "eager_distinct_post_proj:" + GroupIdsTag({cur}) +
                           TargetListFingerprint(proj.target_list),
                       WithChild(proj, cur), {in_id}, true);
          if (np != kInvalidGroup) {
            b.Emit(WithChild(expr, np));
            ++emitted;
          }
        });
  });
}

// Columns a DISTINCT below a join may fold without changing what any
// expression above it observes: no DOUBLE (-0.0 / 0.0 and NaN payloads fold
// into one representative that `1/x` or a cast can tell apart) and no
// case-insensitive collation ('a' / 'A' fold, but a binary predicate or
// MIN / MAX above can tell them apart).
bool IsPureAggExpr(const Expr& e) {
  if (!e) {
    return false;
  }
  const EffectSummary eff = SummarizeEffects(e);
  return eff.volatility == Volatility::kImmutable && !eff.has_query &&
         !eff.has_window && !eff.has_lambda;
}

bool DistinctFoldSafeColumn(const Memo& m, const Col& c) {
  const auto t = ResolveMemoColumnType(m, c);
  return t.has_value() && *t != VT::kDouble && *t != VT::kNull &&
         *t != VT::kArray && *t != VT::kStruct &&
         !ColumnHasNonBinaryCollation(m, c);
}

// eager_distinct_agg_below_join: an aggregation whose every aggregate is
// multiplicity-insensitive (COUNT / SUM / AVG (DISTINCT), MIN, MAX, ...) over
// an inner-join tree or LEFT OUTER JOIN only observes the SET of joined value
// combinations, so a single-relation leaf may be replaced by DISTINCT over the
// columns the joins on its path and the aggregation read from it (Yan-Larson
// eager distinct; the shape of COUNT(DISTINCT x) over a fact-dimension join).
// Exact for 3VL and LEFT OUTER JOIN: deduplicating either side on its join +
// aggregate columns removes only duplicate (l, r) or (l, NULL) pairs without
// flipping any matched left row to unmatched; DOUBLE / non-binary columns stay
// out (see DistinctFoldSafeColumn). Mixed multiplicity-sensitive aggregates
// (e.g. COUNT(*) or SUM(b) alongside COUNT(DISTINCT a)) remain excluded because
// collapsing duplicates on any non-unique leaf alters their result (and on an
// already-unique leaf DISTINCT is a no-op).
void EagerDistinctAggBelowJoin(const Bindings& bd, Memo& m, GId g,
                               const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || expr.target_list.empty() ||
      Tagged(m, in_id, "eager_distinct_agg_post_j:") ||
      Tagged(m, in_id, "eager_distinct_agg_post_proj:") ||
      rg::any_of(expr.target_list, [](const NE& t) { return !t.expression; })) {
    return;
  }
  // Zero-alloc pre-checks: require an inner or LEFT OUTER join below `in_id`
  // (direct or through a single-hop projection) and fail fast on any top-level
  // multiplicity-sensitive aggregate before collecting touched columns.
  {
    const auto has_eligible_join = [&](GId gid) noexcept {
      const auto& grp = m.Get(gid);
      if (grp.relations.size() < 2) {
        return false;
      }
      return rg::any_of(grp.expressions, [](const LE& e) {
        return (e.operation == Op::kJoin || e.operation == Op::kOuterJoin) &&
               e.join_type == 0 && e.children.size() == 2;
      });
    };
    bool join_below = has_eligible_join(in_id);
    if (!join_below) {
      for (const LE& e : m.Get(in_id).expressions) {
        if (e.operation == Op::kProjection && e.children.size() == 1 &&
            has_eligible_join(e.children[0])) {
          join_below = true;
          break;
        }
      }
    }
    if (!join_below) {
      return;
    }
    for (const NE& t : expr.target_list) {
      if (t.expression->Type() == Tag::kAggregateExp &&
          !IsMultiplicityInsensitiveAggregate(
              t.expression->AsAggregateExpression())) {
        return;
      }
    }
  }
  bool ok = true;
  AggVec aggs;
  std::vector<Col> agg_cols;
  auto visit = [&](const Expr& e) {
    if (!IsPureAggExpr(e)) {
      ok = false;
      return;
    }
    CollectAggregatesAndValidate(e, &aggs, &ok);
    for (const Col& c : e->TouchedColumns()) {
      if (c.schema.empty() || c.name.empty() || c.name == "*") {
        ok = false;
      } else if (!Has(agg_cols, c)) {
        agg_cols.push_back(c);
      }
    }
  };
  rg::for_each(expr.grouping_sets, visit);
  rg::for_each(expr.partition_by, visit);
  rg::for_each(expr.target_list, visit, &NE::expression);
  if (HasPred(expr)) {
    visit(*expr.predicate);
  }
  if (!ok || !rg::all_of(aggs, [](const AggregateExpression* a) {
        return IsMultiplicityInsensitiveAggregate(*a);
      })) {
    return;
  }
  const Bld b{m, g};
  size_t emitted = 0;
  auto walk_from = [&](GId jroot, const LE* pass_proj) {
    std::unordered_set<GId> on_path{g};
    if (jroot != in_id) {
      on_path.insert(in_id);
    }
    WalkInnerJoinLeaves(
        m, std::move(on_path), jroot, "eager_distinct_agg_post_j:", emitted,
        [&](const std::vector<JoinStep>& path, GId fid) {
          if (Tagged(m, fid, "eager_distinct_fact:") ||
              HasOp(m, fid, Op::kDistinct)) {
            return;
          }
          const Str frel = m.Get(fid).relations[0];
          auto fkeys = PathJoinColumns(m, path, frel);
          if (!fkeys) {
            return;
          }
          for (const Col& c : agg_cols) {
            if (c.schema == frel && !Has(*fkeys, c)) {
              fkeys->push_back(c);
            }
          }
          if (fkeys->empty() || !rg::all_of(*fkeys, [&](const Col& c) {
                return DistinctFoldSafeColumn(m, c);
              })) {
            return;
          }
          GId cur = DistinctLeafAndRejoin(b, m, path, fid, std::move(*fkeys),
                                          "eager_distinct_agg_post_j:");
          if (cur != kInvalidGroup && pass_proj != nullptr) {
            cur =
                b.Derive(m.Get(in_id).relations,
                         "eager_distinct_agg_post_proj:" + GroupIdsTag({cur}) +
                             TargetListFingerprint(pass_proj->target_list),
                         WithChild(*pass_proj, cur), {in_id}, true);
          }
          if (cur != kInvalidGroup) {
            b.Emit(WithChild(expr, cur));
            ++emitted;
          }
        });
    if (!Tagged(m, jroot, "eager_distinct_agg_post_j:")) {
      ForEachOp<true>(m, jroot, Op::kOuterJoin, 2, [&](const LE& j) {
        if (j.join_type != 0 || !SafeScalar(m, *j.predicate)) {
          return;
        }
        for (int s : {0, 1}) {
          const GId fid = j.children[static_cast<size_t>(s)];
          const GId sib = j.children[static_cast<size_t>(1 - s)];
          if (m.Get(fid).relations.size() != 1 ||
              Tagged(m, fid, "eager_distinct_fact:") ||
              HasOp(m, fid, Op::kDistinct)) {
            continue;
          }
          const Str frel = m.Get(fid).relations[0];
          if (Has(m.Get(sib).relations, frel)) {
            continue;
          }
          std::vector<Col> fkeys;
          bool pred_ok = true;
          for (const Col& c : (*j.predicate)->TouchedColumns()) {
            if (c.schema.empty() || c.name == "*") {
              pred_ok = false;
              break;
            }
            if (c.schema == frel && !Has(fkeys, c)) {
              fkeys.push_back(c);
            }
          }
          if (!pred_ok) {
            continue;
          }
          for (const Col& c : agg_cols) {
            if (c.schema == frel && !Has(fkeys, c)) {
              fkeys.push_back(c);
            }
          }
          if (fkeys.empty() || !rg::all_of(fkeys, [&](const Col& c) {
                return DistinctFoldSafeColumn(m, c);
              })) {
            continue;
          }
          m.EnsureLogicalProperties(fid);
          StrSet key_names;
          for (const Col& k : fkeys) {
            InsertColumnMatcherNames(key_names, k);
          }
          if (m.Get(fid).logical_properties.IsUniqueOn(key_names)) {
            continue;
          }
          rg::sort(fkeys, {}, &Col::name);
          TVec tgts;
          tgts.reserve(fkeys.size());
          Str ktag;
          for (const Col& k : fkeys) {
            tgts.emplace_back(k);
            ktag += k.name + ",";
          }
          const GId fp = b.Derive(
              {frel}, "eager_distinct_fact_proj:" + GroupIdsTag({fid}) + ktag,
              MakeLE(Op::kProjection, {fid}, {}, std::move(tgts)), {fid}, true);
          const GId fd = b.Derive(
              {frel}, "eager_distinct_fact:" + GroupIdsTag({fp}) + ktag,
              MakeLE(Op::kDistinct, {fp}), {fp}, true);
          GId cur = b.DeriveBin(m.Get(jroot).relations,
                                "eager_distinct_agg_post_j:", Op::kOuterJoin,
                                s == 0 ? fd : sib, s == 0 ? sib : fd,
                                j.predicate, {jroot});
          if (cur != kInvalidGroup && pass_proj != nullptr) {
            cur =
                b.Derive(m.Get(in_id).relations,
                         "eager_distinct_agg_post_proj:" + GroupIdsTag({cur}) +
                             TargetListFingerprint(pass_proj->target_list),
                         WithChild(*pass_proj, cur), {in_id}, true);
          }
          if (cur != kInvalidGroup) {
            b.Emit(WithChild(expr, cur));
            ++emitted;
          }
        }
      });
    }
  };
  walk_from(in_id, nullptr);
  ForEachOp(m, in_id, Op::kProjection, 1, [&](const LE& proj) {
    if (IsPassThroughColProj(m, in_id, proj)) {
      walk_from(proj.children[0], &proj);
    }
  });
}

// Grouping keys two aggregates over one input can be re-matched on: plain
// qualified columns whose NULL-safe equality is exactly the grouping
// equality (no DOUBLE: NaN never compares equal and -0.0 / 0.0 fold; no
// case-insensitive collation: each aggregate may pick another spelling as
// the group's representative).
std::optional<std::vector<Col>> RematchableGroupKeys(const Memo& m,
                                                     const LE& agg) {
  std::vector<Col> keys;
  for (const Expr& k : agg.grouping_sets) {
    if (!IsCol(k) || ColOf(k).schema.empty() || ColOf(k).name.empty() ||
        ColOf(k).name == "*" || Has(keys, ColOf(k)) ||
        !DistinctFoldSafeColumn(m, ColOf(k))) {
      return std::nullopt;
    }
    keys.push_back(ColOf(k));
  }
  return keys;
}

// An aggregate whose result survives a UNION ALL and an outer MAX
// re-aggregation unchanged. SetOperationPlan preserves declared column
// metadata, while AggregationPlan::GenerateSchema emits plain `ValueType` for
// the outer MAX (dropping IsBool / IsUnsigned / Collation), so MIN/MAX stay
// restricted to plain signed/binary columns and SUM stays signed/numeric/float.
bool UnionMaxLosslessAggregate(const Memo& m, const AggregateExpression& a) {
  if (a.GetType() == AT::kCount) {
    return true;
  }
  if (!OneOf(a.GetType(), AT::kSum, AT::kAvg, AT::kMin, AT::kMax) ||
      !IsCol(a.Child())) {
    return false;
  }
  const Column* c = LookupMemoCol(m, ColOf(a.Child()));
  if (c == nullptr || !UnionLosslessColumn(*c)) {
    return false;
  }
  if (OneOf(a.GetType(), AT::kSum, AT::kAvg)) {
    return !c->IsBool() &&
           OneOf(c->Type(), VT::kInt64, VT::kDouble, VT::kNumeric) &&
           !(a.GetType() == AT::kSum && c->IsUnsigned());
  }
  return !c->IsBool() && !c->IsUnsigned() && !c->IsVector() &&
         c->GetCollation() == static_cast<uint8_t>(Collation::kNone) &&
         OneOf(c->Type(), VT::kInt64, VT::kDouble, VT::kNumeric, VT::kVarChar,
               VT::kBytes, VT::kDate, VT::kTimestamp, VT::kDatetime, VT::kTime,
               VT::kInterval);
}

// split_multi_distinct_aggregate: Agg(keys; f_1(DISTINCT x_1), ...,
// f_n(DISTINCT x_n), plain aggregates) with n >= 2 different DISTINCT
// arguments (COUNT / SUM / AVG) gets the cost-based alternative
//   Agg(keys; MAX(c) per output c)(UNION ALL_j Pad_j(Agg(keys; part_j)))
// with one part per DISTINCT argument (plus one for the plain aggregates),
// each of which the implementation can run as DISTINCT + plain aggregate
// instead of keeping n per-group distinct sets. Every part groups the same
// input by the same keys, so each holds exactly the same groups (the
// re-aggregation's grouping is the original NULL-equal grouping, no join
// re-match); `Pad_j` fills the other parts' outputs with NULL, so MAX over a
// group sees exactly one non-padded value, the part's own result (NULL
// stays NULL). A global aggregate yields one row per part even over empty
// input, so COUNT = 0 / SUM = NULL survive. HAVING stays on the original.
void SplitMultiDistinctAgg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || HasPred(expr) || !expr.partition_by.empty() ||
      expr.target_list.size() < 2 || Tagged(m, g, "split_distinct_part:") ||
      Tagged(m, g, "split_d_body:") || Tagged(m, in_id, "split_d_")) {
    return;
  }
  // Zero-alloc pre-check: require at least 2 top-level DISTINCT COUNT/SUM/AVG
  // targets (and all targets to be named AggregateExpressions) before walking
  // the child subtree or allocating grouping-key / name sets.
  size_t distinct_candidates = 0;
  for (const NE& t : expr.target_list) {
    if (!t.expression || t.expression->Type() != Tag::kAggregateExp ||
        t.name.empty()) {
      return;
    }
    const auto& a = t.expression->AsAggregateExpression();
    if (a.Distinct() && a.Child() &&
        OneOf(a.GetType(), AT::kCount, AT::kSum, AT::kAvg)) {
      ++distinct_candidates;
    }
  }
  if (distinct_candidates < 2 || GroupSubtreeHasVolatileOrSample(m, in_id)) {
    return;
  }
  const auto keys = RematchableGroupKeys(m, expr);
  if (!keys) {
    return;
  }
  struct Part {
    Str arg_id;
    TVec targets;
  };
  Part plain;
  std::vector<Part> distinct_parts;
  StrSet names;
  for (const Col& k : *keys) {
    names.insert(AsciiToLower(k.name));
  }
  for (const NE& t : expr.target_list) {
    if (!IsPureAggExpr(t.expression) ||
        t.expression->Type() != Tag::kAggregateExp || t.name.empty() ||
        !names.insert(AsciiToLower(t.name)).second) {
      return;
    }
    const auto& a = t.expression->AsAggregateExpression();
    if (!SimpleAgg(a) || !UnionMaxLosslessAggregate(m, a)) {
      return;
    }
    if (!a.Distinct() || !a.Child() ||
        !OneOf(a.GetType(), AT::kCount, AT::kSum, AT::kAvg)) {
      plain.targets.push_back(t);
      continue;
    }
    const Str id = ExpressionIdentity(a.Child());
    const auto it = rg::find(distinct_parts, id, &Part::arg_id);
    if (it != distinct_parts.end()) {
      it->targets.push_back(t);
    } else {
      distinct_parts.push_back(Part{.arg_id = id, .targets = {t}});
    }
  }
  if (distinct_parts.size() < 2) {
    return;
  }
  std::vector<Part> parts;
  if (!plain.targets.empty()) {
    parts.push_back(std::move(plain));
  }
  rg::move(distinct_parts, std::back_inserter(parts));
  const Bld b{m, g};
  const StrVec rels = m.Get(g).relations;
  const Str base_tag = "split_distinct_part:" + GroupIdsTag({in_id}) +
                       TargetListFingerprint(expr.target_list) + "|";
  std::vector<GId> padded;
  padded.reserve(parts.size());
  for (size_t pi = 0; pi < parts.size(); ++pi) {
    LE part = WithChild(expr, in_id, parts[pi].targets);
    part.output_schema = Schema{};
    const GId pg = b.Derive(rels, base_tag + IntegerToString(pi),
                            std::move(part), {in_id}, true);
    if (pg == kInvalidGroup) {
      return;
    }
    TVec pad;
    pad.reserve(keys->size() + expr.target_list.size());
    for (const Col& k : *keys) {
      pad.emplace_back("", ColumnValueExp(k));
    }
    for (const NE& t : expr.target_list) {
      const bool own = rg::any_of(
          parts[pi].targets, [&](const NE& pt) { return pt.name == t.name; });
      pad.emplace_back(t.name, own ? ColumnValueExp(Col("", t.name))
                                   : ConstantValueExp(Value()));
    }
    const GId padg = b.Derive(rels, base_tag + IntegerToString(pi) + ":pad",
                              MakeLE(Op::kProjection, {pg}, {}, std::move(pad)),
                              {in_id}, true);
    if (padg == kInvalidGroup) {
      return;
    }
    padded.push_back(padg);
  }
  const GId ug =
      b.Derive(rels, base_tag + "union",
               MakeLE(Op::kUnionAll, std::move(padded)), {in_id}, true);
  if (ug == kInvalidGroup) {
    return;
  }
  TVec fin;
  fin.reserve(expr.target_list.size());
  for (const NE& t : expr.target_list) {
    fin.emplace_back(t.name, AggregateExpressionExp(
                                 AT::kMax, ColumnValueExp(Col("", t.name))));
  }
  b.Emit(WithChild(expr, ug, std::move(fin)));

  // Also offer a costed shared-CTE alternative `CteAnchor(CteProducer(in_id),
  // split_union_over_consumer)` when `in_id` is non-trivial so Cascades can
  // materialize `in_id` once instead of scanning it `parts.size()` times.
  const bool trivial_input =
      rg::any_of(m.Get(in_id).expressions, [](const LE& e) {
        return (e.operation == Op::kCteConsumer && e.children.empty()) ||
               OneOf(e.operation, Op::kValues, Op::kDummyScan, Op::kEmpty);
      });
  const StrVec in_rels = m.Get(in_id).relations;
  const Str cte_name = "$split_d_" + IntegerToString(in_id) + "_" +
                       TargetListFingerprint(expr.target_list);
  const bool already_anchored =
      rg::any_of(m.Get(g).expressions, [&](const LE& e) {
        return e.operation == Op::kCteAnchor && e.cte_name == cte_name;
      });
  if (trivial_input || in_rels.empty() || already_anchored) {
    return;
  }
  std::vector<Col> multi_cols;
  bool multi_ok = true;
  if (in_rels.size() >= 2) {
    auto collect = [&](const Expr& e) {
      if (!e || !multi_ok) {
        return;
      }
      for (const Col& c : e->TouchedColumns()) {
        if (c.name == "*") {
          continue;
        }
        if (c.schema.empty() || !Has(in_rels, c.schema)) {
          multi_ok = false;
          return;
        }
        if (!Has(multi_cols, c)) {
          multi_cols.push_back(c);
        }
      }
    };
    rg::for_each(expr.grouping_sets, collect);
    rg::for_each(expr.target_list, collect, &NE::expression);
  }
  if (!multi_ok || (in_rels.size() >= 2 && multi_cols.empty())) {
    return;
  }
  auto derive_local = [&](const StrVec& grels, const Str& tag, LE le) -> GId {
    const GId id = m.EnsureDerivedGroup(grels, tag);
    if (id == kInvalidGroup || id == m.FindGroup(g) ||
        id == m.FindGroup(in_id)) {
      return kInvalidGroup;
    }
    m.Get(id).branch_local = true;
    m.AddExpression(id, std::move(le));
    return m.FindGroup(id);
  };
  GId prod_in = in_id;
  if (in_rels.size() >= 2) {
    TVec pre;
    pre.reserve(multi_cols.size());
    for (size_t ci = 0; ci < multi_cols.size(); ++ci) {
      pre.emplace_back("$sd_c" + IntegerToString(ci),
                       ColumnValueExp(multi_cols[ci]));
    }
    prod_in =
        derive_local(in_rels, "split_d_pre:" + cte_name,
                     MakeLE(Op::kProjection, {in_id}, {}, std::move(pre)));
    if (prod_in == kInvalidGroup) {
      return;
    }
  }
  const plan_ir::CteId cid =
      m.MutableCtes().Register(plan_ir::CteMeta{.name = cte_name});
  const GId prod_g = derive_local(in_rels, "split_d_prod:" + cte_name,
                                  LE{.operation = Op::kCteProducer,
                                     .children = {prod_in},
                                     .cte_id = cid,
                                     .cte_name = cte_name});
  const Str cons_alias =
      in_rels.size() == 1 ? in_rels[0] : ("$sd_rel_" + IntegerToString(cid));
  const GId cons_g = derive_local(rels, "split_d_cons:" + cte_name,
                                  LE{.operation = Op::kCteConsumer,
                                     .table = cons_alias,
                                     .cte_id = cid,
                                     .cte_name = cte_name});
  if (prod_g == kInvalidGroup || cons_g == kInvalidGroup) {
    return;
  }
  auto remap_col = [&](const Col& c) -> std::optional<Col> {
    if (in_rels.size() == 1) {
      return c;
    }
    for (size_t ci = 0; ci < multi_cols.size(); ++ci) {
      if (multi_cols[ci] == c) {
        return Col(cons_alias, "$sd_c" + IntegerToString(ci));
      }
    }
    return std::nullopt;
  };
  auto remap_expr = [&](const Expr& e) -> OptExpr {
    if (in_rels.size() == 1) {
      return e;
    }
    return TransformExpr(e, [&](const Expr& o, const Col& c) -> OptExpr {
      if (c.name == "*") {
        return o;
      }
      auto rc = remap_col(c);
      return rc ? OptExpr(ColumnValueExp(*rc)) : std::nullopt;
    });
  };
  std::vector<Col> rkeys;
  rkeys.reserve(keys->size());
  std::vector<Expr> rgsets;
  rgsets.reserve(keys->size());
  for (const Col& k : *keys) {
    auto rk = remap_col(k);
    if (!rk) {
      return;
    }
    rgsets.push_back(ColumnValueExp(*rk));
    rkeys.push_back(std::move(*rk));
  }
  const Str sbase = "split_distinct_part:cte:" + cte_name + "|";
  std::vector<GId> spadded;
  spadded.reserve(parts.size());
  for (size_t pi = 0; pi < parts.size(); ++pi) {
    TVec rtgts;
    rtgts.reserve(parts[pi].targets.size());
    for (const NE& t : parts[pi].targets) {
      auto re = remap_expr(t.expression);
      if (!re) {
        return;
      }
      rtgts.emplace_back(t.name, std::move(*re));
    }
    LE part = LE{.operation = Op::kAggregation,
                 .children = {cons_g},
                 .target_list = std::move(rtgts),
                 .grouping_sets = rgsets};
    const GId pg =
        derive_local(rels, sbase + IntegerToString(pi), std::move(part));
    if (pg == kInvalidGroup) {
      return;
    }
    TVec pad;
    pad.reserve(rkeys.size() + expr.target_list.size());
    for (const Col& rk : rkeys) {
      pad.emplace_back("", ColumnValueExp(rk));
    }
    for (const NE& t : expr.target_list) {
      const bool own = rg::any_of(
          parts[pi].targets, [&](const NE& pt) { return pt.name == t.name; });
      pad.emplace_back(t.name, own ? ColumnValueExp(Col("", t.name))
                                   : ConstantValueExp(Value()));
    }
    const GId padg =
        derive_local(rels, sbase + IntegerToString(pi) + ":pad",
                     MakeLE(Op::kProjection, {pg}, {}, std::move(pad)));
    if (padg == kInvalidGroup) {
      return;
    }
    spadded.push_back(padg);
  }
  const GId sug = derive_local(rels, sbase + "union",
                               MakeLE(Op::kUnionAll, std::move(spadded)));
  if (sug == kInvalidGroup) {
    return;
  }
  TVec sfin;
  sfin.reserve(expr.target_list.size());
  for (const NE& t : expr.target_list) {
    sfin.emplace_back(t.name, AggregateExpressionExp(
                                  AT::kMax, ColumnValueExp(Col("", t.name))));
  }
  GId body_g = derive_local(rels, "split_d_body:" + cte_name,
                            LE{.operation = Op::kAggregation,
                               .children = {sug},
                               .target_list = std::move(sfin),
                               .grouping_sets = rgsets});
  if (body_g == kInvalidGroup) {
    return;
  }
  if (in_rels.size() >= 2) {
    TVec bproj;
    bproj.reserve(keys->size() + expr.target_list.size());
    for (size_t ki = 0; ki < keys->size(); ++ki) {
      bproj.emplace_back((*keys)[ki].ToString(), ColumnValueExp(rkeys[ki]));
    }
    for (const NE& t : expr.target_list) {
      bproj.emplace_back(t.name, ColumnValueExp(Col("", t.name)));
    }
    body_g =
        derive_local(rels, "split_d_body_proj:" + cte_name,
                     MakeLE(Op::kProjection, {body_g}, {}, std::move(bproj)));
    if (body_g == kInvalidGroup) {
      return;
    }
  }
  b.Emit(LE{.operation = Op::kCteAnchor,
            .children = {prod_g, body_g},
            .cte_id = cid,
            .cte_name = cte_name});
}

// The aggregation below one side of a join, seen through an optional
// relation rename (inlined CTE / derived table) and an optional projection
// over the aggregate's outputs: `outputs[i]` names a column the side emits
// and `exprs[i]` computes it from the aggregate's output columns.
struct AggSide {
  GId agg_gid{kInvalidGroup};
  LE agg{};
  std::vector<Col> outputs{};
  std::vector<Expr> exprs{};
  Str alias{};  // The relation rename's alias, if any.
};

std::optional<AggSide> ResolveAggSide(const Memo& m, GId side) {
  const auto from_agg = [&](GId agg_gid, const LE* proj,
                            const Str& alias) -> std::optional<AggSide> {
    std::optional<AggSide> found;
    ForEachOp(m, agg_gid, Op::kAggregation, 1, [&](const LE& agg) {
      if (found || agg.children[0] == agg_gid) {
        return;
      }
      AggSide out{.agg_gid = agg_gid, .agg = agg, .alias = alias};
      if (proj == nullptr) {
        for (const Expr& k : agg.grouping_sets) {
          if (!IsCol(k)) {
            return;
          }
          out.outputs.push_back(ColOf(k));
          out.exprs.push_back(k);
        }
        for (const NE& t : agg.target_list) {
          if (t.name.empty()) {
            return;
          }
          out.outputs.emplace_back("", t.name);
          out.exprs.push_back(ColumnValueExp(Col("", t.name)));
        }
      } else {
        const bool named_schema =
            proj->output_schema.ColumnCount() == proj->target_list.size();
        for (size_t i = 0; i < proj->target_list.size(); ++i) {
          const NE& t = proj->target_list[i];
          if (!t.expression) {
            return;
          }
          Col name = named_schema      ? proj->output_schema.GetColumn(i).Name()
                     : !t.name.empty() ? Col(t.name)
                     : IsCol(t.expression) ? ColOf(t.expression)
                                           : Col();
          if (name.name.empty()) {
            return;
          }
          if (!alias.empty()) {
            name.schema = alias;
          }
          out.outputs.push_back(std::move(name));
          out.exprs.push_back(t.expression);
        }
      }
      found = std::move(out);
    });
    return found;
  };
  const auto from_proj = [&](GId pg, const Str& alias) {
    std::optional<AggSide> found = from_agg(pg, nullptr, alias);
    if (found && !alias.empty()) {
      return std::optional<AggSide>{};  // A rename needs explicit names.
    }
    ForEachOp(m, pg, Op::kProjection, 1, [&](const LE& proj) {
      if (!found && proj.children[0] != pg && !proj.target_list.empty()) {
        found = from_agg(proj.children[0], &proj, alias);
      }
    });
    return found;
  };
  if (m.Get(side).relations.empty() || m.Get(side).filter ||
      Tagged(m, side, "eager_pre_agg:")) {
    return std::nullopt;
  }
  std::optional<AggSide> found = from_proj(side, "");
  ForEachOp(m, side, Op::kCteConsumer, 1, [&](const LE& cc) {
    if (!found && cc.children[0] != side && !cc.table.empty() &&
        m.Get(cc.children[0]).filter == nullptr) {
      found = from_proj(cc.children[0], cc.table);
    }
  });
  return found;
}

// lazy_aggregation_over_unique_join (Yan-Larson lazy aggregation): a join
// whose one side is an aggregation `A = Agg(keys; aggs)(I)` (through a rename
// / projection) and whose predicate equates A's grouping keys with columns on
// which the other side D is unique gets the alternative
//   Project(Agg(keys + D's columns; aggs)(I JOIN D ON key = d))
// i.e. the aggregation pulled above the join. Exact: every row of a group
// carries the group's key values, so a group joins with the same (at most
// one, D is unique) D row before and after the pull-up, and the group keeps
// exactly its row multiset; D's columns are constant inside a group, so
// adding them to the grouping keys splits nothing. The keys must re-match
// exactly (RematchableGroupKeys: no DOUBLE / case-insensitive keys, where a
// group's representative and its rows could join differently), the
// aggregation must have no HAVING / grouping-set context, and the predicate
// may hold only those key = D-column equalities.
void LazyAggOverUniqueJoin(const Bindings& /*bd*/, Memo& m, GId g,
                           const LE& expr) {
  if (expr.operation != Op::kJoin || expr.join_type != 0 ||
      expr.children.size() != 2 || !HasPred(expr) ||
      !expr.target_list.empty() || expr.output_schema.ColumnCount() != 0 ||
      Tagged(m, g, "eager_agg_join:") || Tagged(m, g, "lazy_agg_join:")) {
    return;
  }
  // Zero-alloc pre-checks: at least one child must be a single-relation
  // unfiltered group containing a direct or 1-hop projection/rename
  // kAggregation, and every conjunct must be a qualified column equality.
  const auto has_agg_candidate = [&](GId side) noexcept -> bool {
    const auto& sg = m.Get(side);
    if (sg.relations.empty() || sg.filter != nullptr ||
        Tagged(m, side, "eager_pre_agg:")) {
      return false;
    }
    const auto has_agg_in = [&](GId ag) noexcept {
      return rg::any_of(m.Get(ag).expressions, [ag](const LE& e) {
        return e.operation == Op::kAggregation && e.children.size() == 1 &&
               e.children[0] != ag && !e.grouping_sets.empty() && !HasPred(e) &&
               e.partition_by.empty();
      });
    };
    const auto has_proj_or_agg = [&](GId pg, bool allow_direct) noexcept {
      if (allow_direct && has_agg_in(pg)) {
        return true;
      }
      for (const LE& e : m.Get(pg).expressions) {
        if (e.operation == Op::kProjection && e.children.size() == 1 &&
            e.children[0] != pg && !e.target_list.empty() &&
            has_agg_in(e.children[0])) {
          return true;
        }
      }
      return false;
    };
    if (has_proj_or_agg(side, true)) {
      return true;
    }
    for (const LE& e : sg.expressions) {
      if (e.operation == Op::kCteConsumer && e.children.size() == 1 &&
          e.children[0] != side && !e.table.empty() &&
          m.Get(e.children[0]).filter == nullptr &&
          has_proj_or_agg(e.children[0], false)) {
        return true;
      }
    }
    return false;
  };
  const bool cand0 = has_agg_candidate(expr.children[0]);
  const bool cand1 = has_agg_candidate(expr.children[1]);
  if (!cand0 && !cand1) {
    return;
  }
  {
    const ExpressionBase* stack[64];
    size_t sp = 0;
    stack[sp++] = expr.predicate->get();
    while (sp > 0) {
      const ExpressionBase* cur = stack[--sp];
      if (cur == nullptr || cur->Type() != Tag::kBinaryExp) {
        return;
      }
      const auto& b = cur->AsBinaryExpression();
      if (b.Op() == BO::kAnd) {
        if (sp + 2 > std::size(stack)) {
          break;
        }
        if (b.Right()) {
          stack[sp++] = b.Right().get();
        }
        if (b.Left()) {
          stack[sp++] = b.Left().get();
        }
      } else if (b.Op() == BO::kEquals) {
        if (!IsCol(b.Left()) || !IsCol(b.Right())) {
          return;
        }
      } else {
        return;
      }
    }
  }
  for (int s : {0, 1}) {
    if ((s == 0 && !cand0) || (s == 1 && !cand1)) {
      continue;
    }
    const GId xid = expr.children[static_cast<size_t>(s)];
    const GId did = expr.children[static_cast<size_t>(1 - s)];
    const auto side = ResolveAggSide(m, xid);
    if (!side || HasPred(side->agg) || !side->agg.partition_by.empty() ||
        side->agg.grouping_sets.empty() ||
        rg::any_of(side->exprs,
                   [](const Expr& e) { return !IsPureAggExpr(e); }) ||
        rg::any_of(side->agg.target_list, [](const NE& t) {
          return !IsPureAggExpr(t.expression) ||
                 TreeContainsWindowCall(t.expression) ||
                 (t.expression->Type() == Tag::kAggregateExp &&
                  t.expression->AsAggregateExpression().NeedsGroupContext());
        })) {
      continue;
    }
    const GId in_id = side->agg.children[0];
    const auto keys = RematchableGroupKeys(m, side->agg);
    const StrVec irels = m.Get(in_id).relations;
    const StrVec drels = m.Get(did).relations;
    if (!keys || irels.empty() || drels.empty() ||
        GroupSubtreeHasVolatileOrSample(m, in_id)) {
      continue;
    }
    // Behind a relation rename (x = derived table / inlined CTE) the group
    // speaks for relation `x`. For a single-relation input, rename directly to
    // `x`; for a multi-table derived subtree, first project its referenced
    // columns to collision-free names before renaming to `x` so every column
    // keeps one unambiguous owner.
    const Str& alias = side->alias;
    const bool multi_rename = !alias.empty() && irels.size() >= 2;
    if (!alias.empty() && m.Get(xid).relations != StrVec{alias}) {
      continue;
    }
    std::vector<Col> multi_cols;
    bool multi_ok = true;
    if (multi_rename) {
      auto collect = [&](const Expr& e) {
        if (!e || !multi_ok) {
          return;
        }
        for (const Col& c : e->TouchedColumns()) {
          if (c.name == "*") {
            continue;
          }
          if (c.schema.empty() || !Has(irels, c.schema)) {
            multi_ok = false;
            return;
          }
          if (!Has(multi_cols, c)) {
            multi_cols.push_back(c);
          }
        }
      };
      rg::for_each(side->agg.grouping_sets, collect);
      rg::for_each(side->agg.target_list, collect, &NE::expression);
      for (const Expr& oe : side->exprs) {
        if (!oe || !multi_ok) {
          continue;
        }
        for (const Col& c : oe->TouchedColumns()) {
          if (c.name == "*" || c.schema.empty()) {
            continue;
          }
          if (Has(irels, c.schema) && !Has(multi_cols, c)) {
            multi_cols.push_back(c);
          }
        }
      }
      if (!multi_ok || multi_cols.empty()) {
        continue;
      }
    }
    auto remap_col = [&](const Col& c) -> std::optional<Col> {
      if (alias.empty()) {
        return c;
      }
      if (!multi_rename) {
        return c.schema == irels[0] ? std::optional<Col>(Col(alias, c.name))
                                    : std::optional<Col>(c);
      }
      if (c.schema.empty() || c.name == "*") {
        return c;
      }
      for (size_t ci = 0; ci < multi_cols.size(); ++ci) {
        if (multi_cols[ci] == c) {
          return Col(alias, "$lz_c" + IntegerToString(ci));
        }
      }
      return std::nullopt;
    };
    const auto remap = [&](const Expr& e) -> OptExpr {
      if (alias.empty()) {
        return e;
      }
      // Unqualified names are the aggregate's own outputs; keep them.
      return TransformExpr(e, [&](const Expr& o, const Col& c) -> OptExpr {
        if (c.schema.empty() || c.name == "*") {
          return OptExpr(o);
        }
        auto rc = remap_col(c);
        return rc ? OptExpr(ColumnValueExp(*rc)) : std::nullopt;
      });
    };
    LE agg = side->agg;
    bool ok = true;
    const auto remap_in_place = [&](Expr& e) {
      auto r = remap(e);
      ok = ok && r.has_value();
      if (r) {
        e = std::move(*r);
      }
    };
    rg::for_each(agg.grouping_sets, remap_in_place);
    rg::for_each(agg.target_list, remap_in_place, &NE::expression);
    std::vector<Expr> out_exprs = side->exprs;
    rg::for_each(out_exprs, remap_in_place);
    std::vector<Col> rkeys;
    rkeys.reserve(keys->size());
    for (const Col& k : *keys) {
      auto rk = remap_col(k);
      if (!rk) {
        ok = false;
        break;
      }
      rkeys.push_back(std::move(*rk));
    }
    if (!ok) {
      continue;
    }
    // Map every conjunct to `key = d_col`.
    std::vector<Expr> on;
    StrSet dkey_names;
    for (const Expr& c : SplitConjuncts(*expr.predicate)) {
      const auto eq = MatchColEq(c);
      if (!eq) {
        ok = false;
        break;
      }
      const auto key_idx_of = [&](const Col& out) -> std::optional<size_t> {
        for (size_t i = 0; i < side->outputs.size(); ++i) {
          if (side->outputs[i] == out && IsCol(out_exprs[i])) {
            for (size_t ki = 0; ki < rkeys.size(); ++ki) {
              if (rkeys[ki] == ColOf(out_exprs[i])) {
                return ki;
              }
            }
          }
        }
        return std::nullopt;
      };
      const bool l_is_d = Has(drels, eq->first.schema);
      const Col& dcol = l_is_d ? eq->first : eq->second;
      const auto kidx = key_idx_of(l_is_d ? eq->second : eq->first);
      if (!kidx || !Has(drels, dcol.schema)) {
        ok = false;
        break;
      }
      // Join key columns on D must still be exact binary non-DOUBLE keys so
      // group-key equality matches join equality verbatim (non-key columns on
      // D may be DOUBLE / und:ci and are carried via ANY_VALUE below).
      const Column* dmeta = LookupMemoCol(m, dcol);
      if (dmeta == nullptr || !DistinctFoldSafeColumn(m, dcol) ||
          dmeta->GetCollation() != static_cast<uint8_t>(Collation::kNone) ||
          ColumnsProvenDifferentType(m, (*keys)[*kidx], dcol)) {
        ok = false;
        break;
      }
      InsertColumnMatcherNames(dkey_names, dcol);
      on.push_back(BinaryExpressionExp(ColumnValueExp(rkeys[*kidx]),
                                       BO::kEquals, ColumnValueExp(dcol)));
    }
    if (!ok || on.empty()) {
      continue;
    }
    m.EnsureLogicalProperties(did);
    const auto dcols = ResolvePinnedOutputColumns(m, did);
    if (!m.Get(did).logical_properties.IsUniqueOn(dkey_names) || !dcols ||
        rg::any_of(*dcols,
                   [&](const Column& c) { return c.Name().schema.empty(); })) {
      continue;
    }
    const Bld b{m, g};
    GId xin = in_id;
    if (!alias.empty()) {
      GId rename_src = in_id;
      if (multi_rename) {
        TVec pre;
        pre.reserve(multi_cols.size());
        for (size_t ci = 0; ci < multi_cols.size(); ++ci) {
          pre.emplace_back("$lz_c" + IntegerToString(ci),
                           ColumnValueExp(multi_cols[ci]));
        }
        rename_src =
            b.Derive(irels, "lazy_agg_pre:" + GroupIdsTag({in_id}) + alias,
                     MakeLE(Op::kProjection, {in_id}, {}, std::move(pre)),
                     {g, xid}, true);
        if (rename_src == kInvalidGroup) {
          continue;
        }
      }
      xin = b.Derive(m.Get(xid).relations,
                     "lazy_agg_rename:" + GroupIdsTag({rename_src}) + alias,
                     {.operation = Op::kCteConsumer,
                      .children = {rename_src},
                      .table = alias},
                     {g, xid}, true);
    }
    if (xin == kInvalidGroup || !RelsDisjoint(m.Get(xin).relations, drels) ||
        UnionRels(NormalizeRels(m.Get(xin).relations), NormalizeRels(drels)) !=
            m.Get(g).relations) {
      continue;
    }
    const StrVec jrels = m.Get(g).relations;
    const GId jg = b.DeriveBin(jrels, "lazy_agg_join:", Op::kJoin, xin, did,
                               Canon(on), {g, xid});
    if (jg == kInvalidGroup) {
      continue;
    }
    agg.children = {jg};
    agg.output_schema = Schema{};
    TVec out;
    for (size_t i = 0; i < side->outputs.size(); ++i) {
      out.emplace_back(side->outputs[i].ToString(), out_exprs[i]);
    }
    StrSet used_agg_names;
    for (const Col& rk : rkeys) {
      used_agg_names.insert(AsciiToLower(rk.name));
    }
    for (const NE& t : agg.target_list) {
      used_agg_names.insert(AsciiToLower(t.name));
    }
    size_t any_idx = 0;
    for (const Column& c : *dcols) {
      const bool safe_key =
          c.GetCollation() == static_cast<uint8_t>(Collation::kNone) &&
          DistinctFoldSafeColumn(m, c.Name());
      if (safe_key) {
        agg.grouping_sets.push_back(ColumnValueExp(c.Name()));
        out.emplace_back("", ColumnValueExp(c.Name()));
      } else {
        // Every row of a group joins with the exact same single row of D, so
        // ANY_VALUE preserves DOUBLE -0.0 and non-binary collation spelling
        // (e.g. 'Alice') without GROUP BY canonicalization.
        Str aname;
        do {
          aname = "$lazy_any_" + IntegerToString(any_idx++);
        } while (!used_agg_names.insert(aname).second);
        agg.target_list.emplace_back(
            aname,
            AggregateExpressionExp(AT::kAnyValue, ColumnValueExp(c.Name())));
        out.emplace_back(c.Name().ToString(), ColumnValueExp(Col("", aname)));
      }
    }
    const Str atag = "lazy_agg:" + GroupIdsTag({jg}) +
                     TargetListFingerprint(agg.target_list) + "|" +
                     IntegerToString(agg.grouping_sets.size());
    const GId ag = b.Derive(jrels, atag, std::move(agg), {g, xid}, true);
    if (ag != kInvalidGroup) {
      b.Emit(MakeLE(Op::kProjection, {ag}, {}, std::move(out)));
    }
  }
}

}  // namespace

void RegisterAggregateAndDistinctRules(RuleSet& built) {
  using namespace dsl;
  const Pattern in = Any("input"), ai = Aggregation(in);
  auto add = [&](const char* n, Pattern p, Rule::Transform f) {
    built.Add(Rule(n, std::move(p), std::move(f)));
  };
  add("inner_join_to_semijoin_idempotent_aggs", ai, &JoinToSemiIdemAgg);
  add("eager_aggregation_over_join", ai, &EagerAggOverJoin);
  add("aggregate_union_transpose", ai, &AggUnionTranspose);
  add("self_join_agg_to_window", Projection(in), &SelfJoinAggToWin);
  add("eager_distinct_below_join", Distinct(in), &EagerDistinctBelowJoin);
  add("eager_distinct_agg_below_join", ai, &EagerDistinctAggBelowJoin);
  add("split_multi_distinct_aggregate", ai, &SplitMultiDistinctAgg);
  built.Add(Rule("lazy_aggregation_over_unique_join", Pattern::Any(),
                 &LazyAggOverUniqueJoin, {Op::kJoin}));
}

}  // namespace tinylamb::cascades::rule_detail
