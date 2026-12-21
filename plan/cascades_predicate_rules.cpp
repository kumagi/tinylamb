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

bool IsNum(VT t) { return OneOf(t, VT::kInt64, VT::kDouble); }
bool IsComposite(VT t) { return OneOf(t, VT::kArray, VT::kStruct); }
bool IsIntOrNull(VT t) { return OneOf(t, VT::kInt64, VT::kNull); }
bool IsLogicOp(BO o) { return OneOf(o, BO::kAnd, BO::kOr, BO::kXor); }
bool IsAnyCmpOp(BO o) { return IsAnyCmp(o); }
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
                 .op = h->on_left ? h->raw_op : MirrorCmp(h->raw_op)})
           : std::nullopt;
}
std::vector<Col> CollectCrossSideJoinKeys(const Expr& pred,
                                          const StrVec& prels) {
  std::vector<Col> keys;
  for (const Expr& conj : SplitConjuncts(pred)) {
    const auto eq = MatchColEq(conj);
    if (!eq) {
      continue;
    }
    const bool lh = Has(prels, eq->first.schema);
    const Col& k = lh ? eq->first : eq->second;
    if (lh != Has(prels, eq->second.schema) && !Has(keys, k)) {
      keys.push_back(k);
    }
  }
  return keys;
}
Str EncodeKeyFingerprint(const std::vector<Col>& keys, bool colon) {
  Str out = colon ? "" : std::to_string(keys.size()) + ":";
  for (const Col& k : keys) {
    const Str t = k.ToString();
    out += IntegerToString(t.size()) + (colon ? ':' : '/') + t +
           (colon ? "" : ";");
  }
  return out;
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
bool HasTrailingUnescapedBackslash(SV pat) {
  const size_t p = pat.find_last_not_of('\\');
  return ((pat.size() - (p == SV::npos ? 0 : p + 1)) % 2) == 1;
}
bool ExtendedTypesComparable(VT l, VT r) {
  return !IsComposite(l) && !IsComposite(r) &&
         (l == VT::kNull || r == VT::kNull || l == r || (IsNum(l) && IsNum(r)));
}
bool IsIntConst(const Expr& e, int64_t expected) {
  return IsConst(e) && !ValOf(e).IsNull() && ValOf(e).type == VT::kInt64 &&
         !ValOf(e).IsUnsigned() && ValOf(e).value.int_value == expected;
}

// Proves `e` cannot throw on any row of `m`'s catalog schemas and returns its
// result ValueType.
std::optional<VT> SafeExtType(const Memo& m, const Expr& e, size_t depth = 0) {
  if (!e || depth > 64) {
    return std::nullopt;
  }
  auto rec = [&](const Expr& x) { return SafeExtType(m, x, depth + 1); };
  auto opt = [](bool ok, VT t) { return ok ? std::optional(t) : std::nullopt; };
  const Tag tag = e->Type();
  if (tag == Tag::kConstantValue) {
    const Value& v = ValOf(e);
    return v.IsNull() ? std::optional(VT::kNull)
                      : opt(!IsComposite(v.type), v.type);
  }
  if (tag == Tag::kColumnValue) {
    const auto ct = ResolveMemoColumnType(m, ColOf(e));
    return ct && !IsComposite(*ct) ? ct : std::nullopt;
  }
  if (tag == Tag::kUnaryExp) {
    const auto& u = e->AsUnaryExpression();
    const auto ct = rec(u.Child());
    return !ct ? std::nullopt
           : OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull)
               ? std::optional(VT::kInt64)
           : u.Op() == UO::kNot
               ? opt(IsIntOrNull(*ct), VT::kInt64)
               : opt(u.Op() == UO::kMinus && *ct == VT::kDouble, VT::kDouble);
  }
  if (tag == Tag::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    const BO op = b.Op();
    if (OneOf(op, BO::kLike, BO::kNotLike)) {
      if (!b.Left() || !IsConst(b.Right()) ||
          CollationOfExpression(e) != Collation::kNone ||
          CollationOfExpression(b.Left()) != Collation::kNone) {
        return std::nullopt;
      }
      const Value& pat = ValOf(b.Right());
      const bool pok =
          pat.IsNull() ||
          (pat.type == VT::kVarChar && !pat.IsCaseInsensitive() &&
           !HasTrailingUnescapedBackslash(pat.value.varchar_value));
      const auto lt = pok ? rec(b.Left()) : std::nullopt;
      return opt(lt && (pat.IsNull() || OneOf(*lt, VT::kVarChar, VT::kNull)),
                 VT::kInt64);
    }
    const auto lt = rec(b.Left()), rt = rec(b.Right());
    if (!lt || !rt) {
      return std::nullopt;
    }
    if (IsLogicOp(op) || IsAnyCmpOp(op)) {
      return opt(IsLogicOp(op) ? (IsIntOrNull(*lt) && IsIntOrNull(*rt))
                               : ExtendedTypesComparable(*lt, *rt),
                 VT::kInt64);
    }
    if (!OneOf(op, BO::kAdd, BO::kSubtract, BO::kMultiply)) {
      return std::nullopt;
    }
    const bool zl = IsIntConst(b.Left(), 0), zr = IsIntConst(b.Right(), 0);
    const bool si =
        *lt == VT::kInt64 && *rt == VT::kInt64 &&
        ((op == BO::kAdd && (zl || zr)) || (op == BO::kSubtract && zr) ||
         (op == BO::kMultiply &&
          (zl || zr || IsIntConst(b.Left(), 1) || IsIntConst(b.Right(), 1))));
    return (*lt == VT::kNull || *rt == VT::kNull) ? std::optional(VT::kNull)
           : (op == BO::kAdd && *lt == VT::kVarChar && *rt == VT::kVarChar)
               ? std::optional(VT::kVarChar)
           : (IsNum(*lt) && IsNum(*rt) &&
              (*lt == VT::kDouble || *rt == VT::kDouble))
               ? std::optional(VT::kDouble)
               : opt(si, VT::kInt64);
  }
  if (tag == Tag::kInExp) {
    const auto& in = e->AsInExpression();
    const auto ct = rec(in.child_);
    return opt(ct && rg::all_of(in.list_,
                                [&](const Expr& it) {
                                  const auto t = rec(it);
                                  return t && ExtendedTypesComparable(*ct, *t);
                                }),
               VT::kInt64);
  }
  if (tag != Tag::kFunctionCallExp) {
    return std::nullopt;
  }
  const auto& fn = e->AsFunctionCallExpression();
  const Str& nm = fn.FuncName();
  const auto& args = fn.Args();
  const size_t na = args.size();
  auto all_is = [&](VT want) {
    return rg::all_of(args, [&](const Expr& a) {
      const auto t = rec(a);
      return t && OneOf(*t, want, VT::kNull);
    });
  };
  if ((OneOf(nm, "upper", "lower") && na == 1) ||
      (OneOf(nm, "trim", "ltrim", "rtrim") &&
       OneOf(na, size_t{1}, size_t{2}))) {
    return opt(all_is(VT::kVarChar), VT::kVarChar);
  }
  if (na == 1 &&
      (nm == "abs" || OneOf(nm, "length", "char_length", "character_length",
                            "byte_length", "octet_length"))) {
    return nm == "abs" ? opt(all_is(VT::kDouble), VT::kDouble)
                       : opt(all_is(VT::kVarChar), VT::kInt64);
  }
  if ((nm != "coalesce" || na == 0) && (nm != "ifnull" || na != 2)) {
    return std::nullopt;
  }
  VT common = VT::kNull;
  for (const Expr& a : args) {
    const auto at = rec(a);
    if (!at || (*at != VT::kNull && common != *at && common != VT::kNull &&
                !(IsNum(common) && IsNum(*at)))) {
      return std::nullopt;
    }
    if (*at != VT::kNull && common != *at) {
      common = common == VT::kNull ? *at : VT::kDouble;
    }
  }
  return common;
}
bool SafeExtendedPlannerExpr(const Memo& m, const Expr& e) {
  return e && IsPureImmutableExpr(e) && !ContainsParameterSlot(e) &&
         (SafePlannerExpression(m, e) || SafeExtType(m, e).has_value());
}
}  // namespace

bool SafeExtendedScanConjunct(const Memo& memo, const Expression& expr) {
  return SafeExtendedPlannerExpr(memo, expr);
}

bool ValuesColumnCompatible(const Column& bc, const Column& fc,
                            const Value* val) {
  const bool col_ok = bc.Type() == fc.Type() &&
                      bc.IsUnsigned() == fc.IsUnsigned() &&
                      bc.IsInterval() == fc.IsInterval() &&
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

std::optional<Expression> RemapUnionExprToBranch(
    const Expression& node, const std::vector<std::string>& union_col_names,
    const std::vector<NamedExpression>& branch_cols, bool require_safe_eval,
    const std::vector<NamedExpression>* allowed_agg_aliases) {
  if (!node) {
    return node;
  }
  if (node->Type() != Tag::kColumnValue) {
    return MapKids(node, [&](const Expr& k) {
      return RemapUnionExprToBranch(k, union_col_names, branch_cols,
                                    require_safe_eval, allowed_agg_aliases);
    });
  }
  const Col& col = ColOf(node);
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
       (IsPureImmutableExpr(rep) && ExpressionCannotThrowForPlanner(rep)));
  return rep && (!require_safe_eval || rep_safe) ? OptExpr(rep) : std::nullopt;
}

namespace {

void DynamicFilterProbeTag(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const Group& grp = m.Get(g);
  const GId pid = bd.at("probe");
  const StrVec& prels = m.Get(pid).relations;
  constexpr SV pfx = "bloom_probe:";
  if (!expr.predicate.has_value() || !*expr.predicate || pid == g ||
      expr.join_type != 0 || Tagged(m, pid, pfx) || m.Get(pid).sample_barrier ||
      grp.relations.size() < 2 || prels.empty() ||
      (prels.size() > 1 && (Tagged(m, g, pfx) || (m.RelationCount() > 8 &&
                                                  m.GroupCount() >= 192)))) {
    return;
  }
  std::vector<LE> seeds;
  if (prels.size() == 1 && HasScanOf(m, pid, prels[0])) {
    seeds.push_back({.operation = Op::kScan, .table = prels[0]});
  } else if (prels.size() > 1) {
    for (const LE& c : m.Get(pid).expressions) {
      if ((c.operation == Op::kJoin && c.join_type == 0) ||
          c.operation == Op::kSemiJoin) {
        seeds.push_back(c);
      }
    }
  }
  const auto keys = seeds.empty()
                        ? std::vector<Col>{}
                        : CollectCrossSideJoinKeys(*expr.predicate, prels);
  if (keys.empty()) {
    return;
  }
  const GId dp = m.EnsureDerivedGroup(
      prels, Str(pfx) + GroupIdsTag({pid}) + EncodeKeyFingerprint(keys, true));
  if (dp != pid && dp != g) {
    m.Get(dp).filter = m.Get(pid).filter;
    InheritBranchLocal(m, dp, pid);
    if (m.Get(pid).HasBaseCardinality()) {
      m.Get(dp).preserves_base_cardinality = true;
    }
    m.Get(dp).dynamic_filter_keys = keys;
    if (prels.size() > 1 && m.JoinEnumerationClaimed(pid)) {
      (void)m.ClaimJoinEnumeration(dp);
    }
    if (m.Get(dp).expressions.size() < seeds.size()) {
      rg::for_each(seeds, [&](const LE& s) { m.AddExpression(dp, s); });
    }
    LE rw = expr;
    rw.children[1] = dp;
    m.AddExpression(g, std::move(rw));
  }
}

void InListToSemiJoin(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  constexpr size_t kMinInExpElements = 16;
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

void OrToUnion(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  if (!expr.predicate.has_value() || !*expr.predicate) {
    return;
  }
  const auto disj = relational_detail::SplitDisjuncts(*expr.predicate);
  const GId in_id = bd.at("input");
  const StrVec& in_rels = m.Get(in_id).relations;
  if (disj.size() < 2 || disj.size() > 8 || in_rels.empty() ||
      GroupSubtreeHasVolatileOrSample(m, in_id)) {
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
  const auto c0 = MatchColConstCmp(disj[0], false);
  const bool same_col =
      c0 && c0->op == BO::kEquals && rg::all_of(disj, [&](const Expr& b) {
        const auto c = MatchColConstCmp(b, false);
        return c && c->op == BO::kEquals &&
               c->col.ToString() == c0->col.ToString();
      });
  if (same_col || !rg::all_of(disj, stable)) {
    return;
  }
  std::vector<GId> branches;
  for (size_t i = 0; i < disj.size(); ++i) {
    Expr bp = UnaryExpressionExp(disj[i], UO::kIsTrue);
    for (size_t j = 0; j < i; ++j) {
      bp = BinaryExpressionExp(
          std::move(bp), BO::kAnd,
          UnaryExpressionExp(UnaryExpressionExp(disj[j], UO::kIsTrue),
                             UO::kIsNotTrue));
    }
    const GId bg = m.EnsureDerivedGroup(
        in_rels, "or_union_branch:" + IntegerToString(in_id) + ':' +
                     IntegerToString(i) + ':' + bp->ToString());
    if (OneOf(bg, in_id, g)) {
      return;
    }
    m.Get(bg).branch_local = true;
    m.AddExpression(bg, MakeLE(Op::kSelection, {in_id}, bp));
    (void)AttachDerivedScanFilter(m, bg, in_id, bp);
    branches.push_back(bg);
  }
  m.AddExpression(g, MakeLE(Op::kUnionAll, std::move(branches)));
}

}  // namespace

void RegisterPredicateAndJoinRules(RuleSet& built) {
  using namespace dsl;
  const Pattern in = Any("input"), si = Selection(in);
  const Pattern pr = Any("probe"), bl = Any("build");
  auto add = [&](const char* n, Pattern p, Rule::Transform f) {
    built.Add(Rule(n, std::move(p), std::move(f)));
  };
  add("dynamic_filter_pushdown_join", Join(bl, pr), &DynamicFilterProbeTag);
  built.Add(Rule("in_list_to_semi_join", Pattern::Any(), &InListToSemiJoin,
                 {Op::kSelection, Op::kScan}));
  add("or_to_union", si, &OrToUnion);
}

}  // namespace tinylamb::cascades::rule_detail
