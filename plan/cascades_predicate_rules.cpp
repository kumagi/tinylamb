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
// Keep larger constant UNNESTs on the lazy runtime path to avoid memo bloat.
constexpr size_t kConstantUnnestValuesThreshold = 1024;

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
bool IsOrderOp(BO o) { return IsRangeCmp(o); }
bool IsCmpOp(BO o) { return IsOrdCmp(o); }
bool IsAnyCmpOp(BO o) { return IsAnyCmp(o); }
bool ColMatches(const Col& a, const Col& b) {
  return a.name == b.name &&
         (a.schema.empty() || b.schema.empty() || a.schema == b.schema);
}
bool InColList(const std::vector<Col>& ks, const Col& c) {
  return rg::any_of(ks, [&](const Col& k) { return ColMatches(k, c); });
}
LE MakeAggLike(const LE& src, GId child, TVec targets) {
  return {.operation = Op::kAggregation,
          .children = {child},
          .predicate = src.predicate,
          .target_list = std::move(targets),
          .output_schema = src.output_schema,
          .partition_by = src.partition_by,
          .grouping_sets = src.grouping_sets};
}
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
bool RemapInPlace(const StrVec& ucols, const TVec& bo, bool safe, Expr& slot) {
  auto r = RemapUnionExprToBranch(slot, ucols, bo, safe);
  if (!r) {
    return false;
  }
  slot = std::move(*r);
  return true;
}
void RewriteSelConjuncts(Memo& m, GId g, GId in_id, const Expr& pred,
                         auto&& fn) {
  bool changed = false;
  std::vector<Expr> out;
  for (const Expr& conj : SplitConjuncts(pred)) {
    OptExpr r = fn(conj);
    changed = changed || r.has_value();
    if (r) {
      out.push_back(std::move(*r));
    } else {
      out.push_back(conj);
    }
  }
  if (changed) {
    m.AddExpression(g, MakeLE(Op::kSelection, {in_id}, Canon(out)));
  }
}
bool DropConjuncts(const std::vector<Expr>& conjs, std::vector<Expr>* kept,
                   auto&& drop) {
  bool removed = false;
  for (const Expr& c : conjs) {
    if (drop(c)) {
      removed = true;
    } else {
      kept->push_back(c);
    }
  }
  return removed;
}
void ForEachSingleRelJoinSide(const Memo& m, GId in_id, bool allow_left,
                              bool skip_sample, auto&& fn) {
  const std::vector<LE> jcands = m.Get(in_id).expressions;
  for (const LE& j : jcands) {
    const bool inner = j.operation == Op::kJoin && j.join_type == 0;
    const bool left =
        allow_left && j.operation == Op::kOuterJoin && j.join_type == 0;
    if ((!inner && !left) || j.children.size() != 2 || !HasPred(j)) {
      continue;
    }
    const GId l = j.children[0], r = j.children[1];
    const StrVec& lr = m.Get(l).relations;
    const StrVec& rr = m.Get(r).relations;
    if (lr.size() != 1 || rr.size() != 1 ||
        (skip_sample && (m.Get(l).sample_barrier || m.Get(r).sample_barrier))) {
      continue;
    }
    for (int s = 0; s < (inner ? 2 : 1); ++s) {
      fn(j, s, s == 0 ? l : r, s == 0 ? r : l, s == 0 ? lr[0] : rr[0],
         s == 0 ? rr[0] : lr[0]);
    }
  }
}
LE ReplaceJoinSide(LE j, int side, GId np, GId other) {
  j.children =
      side == 0 ? std::vector<GId>{np, other} : std::vector<GId>{other, np};
  return j;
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
size_t CollectEquiJoinCols(const std::vector<Expr>& conjs, const Str& lrel,
                           const Str& rrel, StrSet* lcols, StrSet* rcols) {
  size_t count = 0;
  for (const Expr& c : conjs) {
    const auto eq = MatchColEq(c);
    if (!eq) {
      continue;
    }
    const bool l2r = eq->first.schema == lrel && eq->second.schema == rrel;
    if (!l2r && !(eq->first.schema == rrel && eq->second.schema == lrel)) {
      continue;
    }
    if (lcols != nullptr) {
      InsertColumnMatcherNames(*lcols, l2r ? eq->first : eq->second);
    }
    InsertColumnMatcherNames(*rcols, l2r ? eq->second : eq->first);
    ++count;
  }
  return count;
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
Str EncodeTopNKeySignature(const TVec& keys, const std::vector<bool>& asc,
                           const std::vector<std::optional<bool>>& nf) {
  Str sig;
  for (const NE& k : keys) {
    sig += IntegerToString(k.name.size()) + ':' + k.name + '=' +
           ExprText(k.expression) + '|';
  }
  sig += IntegerToString(asc.size()) + ':';
  rg::for_each(asc, [&](bool a) { sig.push_back(a ? '1' : '0'); });
  sig += '/' + IntegerToString(nf.size()) + ':';
  rg::for_each(nf, [&](auto v) { sig.push_back(v ? (*v ? '1' : '0') : '?'); });
  return sig;
}
std::optional<size_t> ValidTotalLimit(const Memo& m, const LE& e,
                                      bool is_topn) {
  if (e.limit_count == 0 || e.prior_limit_offset != 0 ||
      (is_topn && e.with_ties) ||
      e.limit_offset > std::numeric_limits<size_t>::max() - e.limit_count) {
    return std::nullopt;
  }
  const size_t total = e.limit_count + e.limit_offset;
  const bool bad_topn =
      is_topn && (e.target_list.empty() ||
                  e.target_list.size() != e.sort_ascending.size() ||
                  rg::any_of(e.target_list, [&](const NE& k) {
                    return !k.expression ||
                           !SafePlannerExpression(m, k.expression);
                  }));
  return (total == 0 || bad_topn) ? std::nullopt : std::optional(total);
}
LE MakeLimitOrTopN(Op op, GId child, TVec keys, std::vector<bool> asc,
                   std::vector<std::optional<bool>> nf, size_t cnt,
                   size_t off) {
  return {.operation = op,
          .children = {child},
          .target_list = std::move(keys),
          .sort_ascending = std::move(asc),
          .sort_nulls_first = std::move(nf),
          .limit_count = cnt,
          .limit_offset = off};
}
bool IsProvenOneToOneJoinSide(const Memo& m, GId pid, GId oid, const Str& prel,
                              const Str& orel, const Expr& jpred) {
  const auto conjs = SplitConjuncts(jpred);
  StrSet pcols, ocols;
  const size_t eq_cnt = CollectEquiJoinCols(conjs, prel, orel, &pcols, &ocols);
  const Group& og = m.Get(oid);
  if (pcols.empty() || ocols.empty() || eq_cnt != conjs.size() || og.filter ||
      !og.logical_properties.IsUniqueOn(ocols) ||
      !rg::all_of(ocols, [&](const Str& c) {
        return og.logical_properties.IsNotNull(c);
      })) {
    return false;
  }
  if (m.IsProvenOneToOne(prel, orel)) {
    return true;
  }
  Str o_phys_table;
  for (const LE& ocand : og.expressions) {
    if (ocand.operation == Op::kScan) {
      if (!ocand.output_schema.Name().empty()) {
        o_phys_table = ocand.output_schema.Name();
        break;
      }
      if (!ocand.table.empty()) {
        o_phys_table = ocand.table;
        break;
      }
    }
  }
  if (o_phys_table.empty()) {
    return false;
  }
  const Group& pg = m.Get(pid);
  for (const LE& cand : pg.expressions) {
    for (size_t i = 0; i < cand.output_schema.ColumnCount(); ++i) {
      const Column& col = cand.output_schema.GetColumn(i);
      Str rt;
      StrVec rcs;
      if ((pcols.contains(col.Name().ToString()) ||
           pcols.contains(col.Name().name)) &&
          col.GetConstraint().ctype == Constraint::kForeign &&
          ParseForeignKeyReference(col.GetConstraint(), &rt, &rcs) &&
          rt == o_phys_table && rcs.size() == conjs.size() &&
          rg::all_of(rcs, [&](const Str& rc) { return ocols.contains(rc); })) {
        return pg.logical_properties.IsNotNull(col.Name().ToString()) ||
               pg.logical_properties.IsNotNull(col.Name().name);
      }
    }
  }
  return false;
}
template <bool IsTopN>
void Push1To1(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const auto total = ValidTotalLimit(m, expr, IsTopN);
  const GId in_id = bd.at("input");
  constexpr SV in_pfx = IsTopN ? "topn_proven_join:" : "limit_proven_join:";
  constexpr SV s_pfx =
      IsTopN ? "topn_proven_one_to_one:" : "limit_proven_one_to_one:";
  if (!total || Tagged(m, in_id, in_pfx)) {
    return;
  }
  constexpr Op op = IsTopN ? Op::kTopN : Op::kLimit;
  const TVec keys = expr.target_list;
  const auto asc = expr.sort_ascending;
  const auto nf = expr.sort_nulls_first;
  const size_t cnt = expr.limit_count, off = expr.limit_offset;
  const Str suf = IsTopN ? ':' + EncodeTopNKeySignature(keys, asc, nf) : "";
  ForEachSingleRelJoinSide(
      m, in_id, false, !IsTopN,
      [&](const LE& j, int s, GId pid, GId oid, const Str& pr, const Str& or_) {
        auto local = [&](const NE& k) {
          return k.expression &&
                 rg::all_of(k.expression->TouchedColumns(), [&](const Col& c) {
                   return !c.schema.empty() && c.schema == pr;
                 });
        };
        if (Tagged(m, pid, s_pfx) || (IsTopN && !rg::all_of(keys, local)) ||
            !IsProvenOneToOneJoinSide(m, pid, oid, pr, or_, *j.predicate)) {
          return;
        }
        const Str base = IntegerToString(*total) + ':' + pr + ':' + or_ + ':' +
                         std::to_string(in_id);
        const GId pl = Derive(
            m, m.Get(pid).relations, Str(s_pfx) + base + suf,
            MakeLimitOrTopN(op, pid, keys, asc, nf, *total, 0), {pid, g}, g);
        const GId pjg =
            Derive(m, m.Get(in_id).relations,
                   Str(in_pfx) + base + ':' + (*j.predicate)->ToString() + suf,
                   ReplaceJoinSide(j, s, pl, oid), {g, in_id}, g);
        EmitIf(m, g, MakeLimitOrTopN(op, pjg, keys, asc, nf, cnt, off));
      });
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
                      : opt(!(v.type == VT::kVarChar && v.IsInterval()) &&
                                !IsComposite(v.type),
                            v.type);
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
          (pat.type == VT::kVarChar && !pat.IsInterval() &&
           !pat.IsCaseInsensitive() &&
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
std::optional<Str> ResolveUniqueColumnOwner(const Memo& m, const StrVec& rels,
                                            const Str& col_name) {
  const auto& schemas = m.GetTableSchemas();
  std::optional<Str> owner;
  for (const Str& rel : rels) {
    const auto it = schemas.find(rel);
    if (it == schemas.end()) {
      return std::nullopt;
    }
    if (it->second.Offset(Col("", col_name)) >= 0) {
      if (owner && *owner != rel) {
        return std::nullopt;
      }
      owner = rel;
    }
  }
  return owner;
}
OptExpr RewriteColumnsWithMap(const Expr& e, const auto& map_col,
                              size_t depth = 0) {
  if (!e || depth > 64) {
    return std::nullopt;
  }
  const Tag t = e->Type();
  if (t == Tag::kConstantValue || t == Tag::kColumnValue) {
    return t == Tag::kConstantValue ? OptExpr(e) : map_col(ColOf(e));
  }
  if (!OneOf(t, Tag::kUnaryExp, Tag::kBinaryExp, Tag::kInExp,
             Tag::kFunctionCallExp)) {
    return std::nullopt;
  }
  return MapKids(e, [&](const Expr& k) {
    return RewriteColumnsWithMap(k, map_col, depth + 1);
  });
}

}  // namespace

Expression QualifyScanConjunct(const Memo& memo, GroupId input,
                               const Expression& conjunct) {
  auto rw = RewriteColumnsWithMap(conjunct, [&](const Col& col) -> OptExpr {
    if (!col.schema.empty()) {
      return ColumnValueExp(col);
    }
    auto o =
        ResolveUniqueColumnOwner(memo, memo.Get(input).relations, col.name);
    return o ? OptExpr(ColumnValueExp(Col(*o, col.name))) : std::nullopt;
  });
  return rw ? *rw : Expression{};
}

bool SafeExtendedScanConjunct(const Memo& memo, const Expression& expr) {
  return SafeExtendedPlannerExpr(memo, expr);
}

void CopyChildGroupAlternatives(Memo& memo, GroupId dest, GroupId src) {
  if (src == dest || src >= memo.GroupCount() || dest >= memo.GroupCount()) {
    return;
  }
  const Group& sg = memo.Get(src);
  bool merged = !sg.filter;
  if (sg.filter && memo.Get(dest).relations.size() == 1) {
    InheritBranchLocal(memo, dest, src);
    merged = memo.MergeScanFilter(dest, sg.filter);
  }
  const std::vector<LE> cands = sg.expressions;
  for (const LE& c : cands) {
    if ((!OneOf(c.operation, Op::kScan, Op::kDerivedPlan) || merged) &&
        !Has(c.children, dest)) {
      memo.AddExpression(dest, c);
    }
  }
}

std::optional<std::vector<NamedExpression>> BranchOutputColumns(
    const Memo& memo, const Group& branch) {
  for (const LE& be : branch.expressions) {
    // Operators pushed into a set operation still run above each projection.
    // Refer to its outputs, leaving substitution to projection pushdown.
    if (be.operation == Op::kProjection && !be.target_list.empty()) {
      if (be.output_schema.ColumnCount() == be.target_list.size())
        return SchemaToTargets(be.output_schema);
      TVec outputs = be.target_list;
      for (size_t i = 0; i < outputs.size(); ++i) {
        auto& out = outputs[i];
        if (out.name.empty()) {
          if (IsCol(out.expression)) continue;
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

void EmitSelectionPushThroughAggregation(
    Memo& memo, GroupId group, const LogicalExpression& agg,
    const std::vector<Expression>& pushed,
    const std::vector<Expression>& residual) {
  const GId in = agg.children[0];
  const Expr pp = CombineConjuncts(pushed);
  const GId filt = Derive(memo, memo.Get(in).relations,
                          "sel-below-agg:" + GroupIdsTag({in}) + pp->ToString(),
                          MakeLE(Op::kSelection, {in}, pp), {group, in}, group);
  if (residual.empty()) {
    EmitIf(memo, group, MakeAggLike(agg, filt, agg.target_list));
    return;
  }
  const Expr rp = CombineConjuncts(residual);
  const GId na =
      Derive(memo, memo.Get(group).relations,
             "agg-after-sel-push:" + GroupIdsTag({filt}) +
                 TargetListFingerprint(agg.target_list) + "#" + rp->ToString(),
             MakeAggLike(agg, filt, agg.target_list), {group, filt}, group);
  EmitIf(memo, group, MakeLE(Op::kSelection, {na}, rp));
}

bool ClassifyOuterToAntiConjuncts(
    const Memo& memo, const Expression& sel_predicate,
    const LogicalExpression& outer_join, GroupId null_side_id,
    const std::unordered_set<std::string>& kept_rels,
    const std::unordered_set<std::string>& null_rels,
    const std::unordered_set<std::string>* excluded_residual_rels,
    std::vector<Expression>* residuals_out) {
  size_t null_checks = 0;
  residuals_out->clear();
  const auto& ng = memo.Get(null_side_id);
  for (const Expr& conj : SplitConjuncts(sel_predicate)) {
    if (!conj) {
      return false;
    }
    if (conj->Type() == Tag::kUnaryExp &&
        conj->AsUnaryExpression().Op() == UO::kIsNull &&
        IsCol(conj->AsUnaryExpression().Child())) {
      const Col& col = ColOf(conj->AsUnaryExpression().Child());
      if (!col.schema.empty() && null_rels.contains(col.schema) &&
          (ng.logical_properties.IsNotNull(col.ToString()) ||
           (ng.relations.size() == 1 &&
            ColumnIsDeclaredNonNull(memo, col.schema, col)) ||
           (outer_join.predicate.has_value() && *outer_join.predicate &&
            ExpressionRejectsNullsWhere(
                *outer_join.predicate, [&](const Col& c) { return c == col; },
                false)))) {
        ++null_checks;
        continue;
      }
    }
    if (ContainsAggregate(conj) || TreeContainsWindowCall(conj) ||
        !SafePlannerExpression(memo, conj)) {
      return false;
    }
    const auto touched = conj->TouchedColumns();
    if (touched.empty() || !rg::all_of(touched, [&](const Col& c) {
          return !c.schema.empty() && kept_rels.contains(c.schema) &&
                 (excluded_residual_rels == nullptr ||
                  !excluded_residual_rels->contains(c.schema));
        })) {
      return false;
    }
    residuals_out->push_back(conj);
  }
  return null_checks > 0;
}

namespace {

std::vector<Expr> SplitPred(const LE& e) {
  return (e.predicate.has_value() && *e.predicate)
             ? SplitConjuncts(*e.predicate)
             : std::vector<Expr>{};
}
Expr NormalizeNot(const Expr& e) {
  auto is_not = [](const Expr& x) {
    return x && x->Type() == Tag::kUnaryExp &&
           x->AsUnaryExpression().Op() == UO::kNot &&
           x->AsUnaryExpression().Child();
  };
  if (is_not(e)) {
    const Expr& ch = e->AsUnaryExpression().Child();
    if (is_not(ch)) {
      return NormalizeNot(ch->AsUnaryExpression().Child());
    }
    if (ch->Type() == Tag::kBinaryExp) {
      const auto& b = ch->AsBinaryExpression();
      const BO op = b.Op();
      const bool eq = OneOf(op, BO::kEquals, BO::kNotEquals);
      if (eq || OneOf(op, BO::kAnd, BO::kOr)) {
        auto wrap = [&](const Expr& x) {
          return NormalizeNot(eq ? x : UnaryExpressionExp(x, UO::kNot));
        };
        const BO nop = op == BO::kEquals      ? BO::kNotEquals
                       : op == BO::kNotEquals ? BO::kEquals
                       : op == BO::kAnd       ? BO::kOr
                                              : BO::kAnd;
        return BinaryExpressionExp(wrap(b.Left()), nop, wrap(b.Right()));
      }
    }
  } else if (e && e->Type() == Tag::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    Expr ln = NormalizeNot(b.Left()), rn = NormalizeNot(b.Right());
    if (ln->ToString() != b.Left()->ToString() ||
        rn->ToString() != b.Right()->ToString()) {
      return BinaryExpressionExp(std::move(ln), b.Op(), std::move(rn));
    }
  }
  return e;
}

void PushNot(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  if (!expr.predicate.has_value() || !*expr.predicate) {
    return;
  }
  Expr norm = NormalizeNot(*expr.predicate);
  if (norm && norm->ToString() != (*expr.predicate)->ToString()) {
    m.AddExpression(g, MakeLE(Op::kSelection, expr.children, std::move(norm)));
  }
}

void NoOpWinElim(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  if (expr.children.size() != 1 || expr.children[0] == g) {
    return;
  }
  const GId cid = expr.children[0];
  if (expr.operation == Op::kWindow) {
    if (expr.target_list.empty()) {
      CopyChildGroupAlternatives(m, g, cid);
      return;
    }
    if (rg::any_of(expr.target_list, [](const NE& t) {
          return t.expression && TreeContainsWindowCall(t.expression);
        })) {
      return;
    }
    auto cc = BranchOutputColumns(m, m.Get(cid));
    if (!cc && !OneOf(expr.output_schema.ColumnCount(), size_t{0},
                      expr.target_list.size())) {
      return;
    }
    TVec pt = cc ? std::move(*cc) : TVec{};
    pt.insert(pt.end(), expr.target_list.begin(), expr.target_list.end());
    m.AddExpression(g, MakeLE(Op::kProjection, {cid}, {}, std::move(pt),
                              expr.output_schema));
    return;
  }
  if (expr.operation != Op::kProjection || expr.target_list.empty()) {
    return;
  }
  const auto win_target_safe_to_drop = [&](const NE& t) -> bool {
    if (t.name.empty() || !t.expression) {
      return false;
    }
    if (t.expression->Type() != Tag::kWindowFunctionExp) {
      return SafePlannerExpression(m, t.expression);
    }
    const auto& call = t.expression->AsWindowFunctionCallExpression();
    const Str fn = AsciiToUpper(call.function);
    const bool lead_lag = OneOf(SV(fn), "LEAD", "LAG");
    const bool needs_order = OneOf(SV(fn), "RANK", "DENSE_RANK", "PERCENT_RANK",
                                   "CUME_DIST", "LAG", "LEAD");
    if (needs_order && call.order_by.empty()) {
      return false;
    }
    const bool safe_fn =
        OneOf(SV(fn), "ROW_NUMBER", "RANK", "DENSE_RANK", "PERCENT_RANK",
              "CUME_DIST", "COUNT", "MIN", "MAX", "FIRST_VALUE", "LAST_VALUE",
              "ANY_VALUE", "LOGICAL_AND", "LOGICAL_OR", "BIT_AND", "BIT_OR",
              "BIT_XOR") ||
        (lead_lag &&
         (call.args.size() == 1 ||
          (call.args.size() >= 2 && call.args.size() <= 3 &&
           IsConst(call.args[1]) && !ContainsParameterSlot(call.args[1]) &&
           !ValOf(call.args[1]).IsNull() &&
           ValOf(call.args[1]).type == VT::kInt64 &&
           !ValOf(call.args[1]).IsUnsigned() &&
           ValOf(call.args[1]).value.int_value >= 0)));
    if (!safe_fn || !call.inner_order_by.empty() || call.inner_limit) {
      return false;
    }
    const auto expr_ok = [&](const Expr& x) {
      return !x || SafePlannerExpression(m, x);
    };
    const auto bound_ok = [&](const WindowFrameBound& fb) {
      if (!fb.offset) {
        return true;
      }
      if (call.frame_unit != WindowFrameUnit::kRows || !IsConst(fb.offset) ||
          ContainsParameterSlot(fb.offset)) {
        return false;
      }
      const Value& v = ValOf(fb.offset);
      return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
             v.value.int_value >= 0;
    };
    return rg::all_of(call.args, expr_ok) &&
           rg::all_of(call.partition_by, expr_ok) &&
           rg::all_of(call.order_by,
                      [&](const auto& o) { return expr_ok(o.expression); }) &&
           expr_ok(call.where_filter) &&
           (!call.has_frame ||
            (bound_ok(call.frame_start) && bound_ok(call.frame_end)));
  };
  const std::vector<LE> win_cands = m.Get(cid).expressions;
  for (const LE& win : win_cands) {
    if (win.operation != Op::kWindow || win.children.size() != 1 ||
        win.children[0] == g ||
        !rg::all_of(win.target_list, win_target_safe_to_drop)) {
      continue;
    }
    StrSet outs;
    for (const NE& t : win.target_list) {
      if (!t.name.empty()) {
        outs.insert(AsciiToLower(t.name));
      }
    }
    const bool used = rg::any_of(expr.target_list, [&](const NE& t) {
      return t.expression &&
             (TreeContainsWindowCall(t.expression) ||
              rg::any_of(t.expression->TouchedColumns(), [&](const Col& c) {
                return c.name == "*" || outs.contains(AsciiToLower(c.name));
              }));
    });
    if (!used) {
      m.AddExpression(g, MakeLE(Op::kProjection, {win.children[0]}, {},
                                expr.target_list, expr.output_schema));
    }
  }
}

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

void JoinPredTrans(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  if (expr.join_type != 0) {
    return;
  }
  auto conjs = SplitPred(expr);
  std::vector<std::pair<Col, Col>> eqs;
  for (const Expr& c : conjs) {
    if (auto eq = MatchColEq(c);
        eq && !ColumnsProvenDifferentType(m, eq->first, eq->second)) {
      eqs.push_back(*eq);
    }
  }
  bool added = false;
  for (size_t i = 0; i < eqs.size(); ++i) {
    for (size_t j = 0; j < eqs.size(); ++j) {
      const auto& [a1, b1] = eqs[i];
      const auto& [a2, b2] = eqs[j];
      const std::optional<std::pair<Col, Col>> inf =
          i == j                   ? std::nullopt
          : (b1 == a2 && a1 != b2) ? std::optional(std::pair{a1, b2})
          : (b1 == b2 && a1 != a2) ? std::optional(std::pair{a1, a2})
          : (a1 == a2 && b1 != b2) ? std::optional(std::pair{b1, b2})
          : (a1 == b2 && b1 != a2) ? std::optional(std::pair{b1, a2})
                                   : std::nullopt;
      if (!inf || inf->first.schema == inf->second.schema) {
        continue;
      }
      auto mk = [](const Col& x, const Col& y) {
        return BinaryExpressionExp(ColumnValueExp(x), BO::kEquals,
                                   ColumnValueExp(y));
      };
      const Expr cand = mk(inf->first, inf->second);
      const Str cs = cand->ToString(),
                rs = mk(inf->second, inf->first)->ToString();
      if (!rg::any_of(conjs, [&](const Expr& c) {
            return OneOf(c->ToString(), cs, rs);
          })) {
        conjs.push_back(cand);
        added = true;
      }
    }
  }
  if (added) {
    LE rw = expr;
    rw.predicate = Canon(conjs);
    m.AddExpression(g, std::move(rw));
  }
}

void RedundantJoinPred(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  if (expr.join_type != 0) {
    return;
  }
  const auto conjs = SplitPred(expr);
  if (conjs.size() < 3) {
    return;
  }
  std::unordered_map<Str, Str> parent;
  StrSet constrained;
  auto root = [&](auto& self, const Str& x) -> Str {
    auto it = parent.find(x);
    return (it == parent.end() || it->second == x)
               ? x
               : (it->second = self(self, it->second));
  };
  // SQL `=` is not reflexive on NULL/NaN; keep self-eq unless constrained.
  auto unite = [&](const Str& a, const Str& b) {
    if (a == b) {
      return constrained.insert(a).second;
    }
    const Str ra = root(root, a), rb = root(root, b);
    constrained.insert({a, b});
    if (ra != rb) {
      parent[ra] = rb;
    }
    return ra != rb;
  };
  std::vector<Expr> kept;
  const bool removed = DropConjuncts(conjs, &kept, [&](const Expr& c) {
    const auto eq = MatchColEq(c);
    return eq && !ColumnsProvenDifferentType(m, eq->first, eq->second) &&
           !unite(eq->first.ToString(), eq->second.ToString());
  });
  if (removed && !kept.empty()) {
    LE rw = expr;
    rw.predicate = Canon(kept);
    m.AddExpression(g, std::move(rw));
  }
}

bool FreeOfDataDepErrors(const Expr& e) {
  if (!e) {
    return false;
  }
  const Tag t = e->Type();
  if (OneOf(t, Tag::kConstantValue, Tag::kColumnValue)) {
    return true;
  }
  if (t == Tag::kUnaryExp) {
    const auto& u = e->AsUnaryExpression();
    return OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull, UO::kNot, UO::kIsTrue,
                 UO::kIsNotTrue, UO::kIsFalse, UO::kIsNotFalse) &&
           FreeOfDataDepErrors(u.Child());
  }
  if (t == Tag::kBinaryExp) {
    const auto& b = e->AsBinaryExpression();
    return (IsAnyCmpOp(b.Op()) || IsLogicOp(b.Op())) &&
           FreeOfDataDepErrors(b.Left()) && FreeOfDataDepErrors(b.Right());
  }
  if (t == Tag::kInExp) {
    const auto& in = e->AsInExpression();
    return FreeOfDataDepErrors(in.child_) &&
           rg::all_of(in.list_, FreeOfDataDepErrors);
  }
  return false;
}

void UnPush(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId ug = bd.at("unnest");
  if (ug == g || !expr.predicate.has_value() || !*expr.predicate ||
      !FreeOfDataDepErrors(*expr.predicate) ||
      !SafePlannerExpression(m, *expr.predicate)) {
    return;
  }
  const auto touched = (*expr.predicate)->TouchedColumns();
  for (const LE& un : m.Get(ug).expressions) {
    const Str alias = un.unnest_alias.empty() ? "unnest" : un.unnest_alias;
    if (un.operation != Op::kUnnest || un.children.size() != 1 ||
        un.children[0] == g || rg::any_of(touched, [&](const Col& c) {
          return c.name == "*" || IdentifierEquals(c.name, alias) ||
                 (!c.schema.empty() && IdentifierEquals(c.schema, alias)) ||
                 (!un.offset_alias.empty() &&
                  IdentifierEquals(c.name, un.offset_alias));
        })) {
      continue;
    }
    const GId uc = un.children[0];
    const auto& uce = m.Get(uc).expressions;
    LE nu = un;
    nu.children = {Derive(
        m, m.Get(uc).relations,
        "sel_unnest_child:" + GroupIdsTag({uc}) + PredicateTag(expr.predicate),
        MakeLE(Op::kSelection, {uc}, expr.predicate, {},
               uce.empty() ? Schema() : uce.front().output_schema),
        {uc, g}, g)};
    EmitIf(m, g, std::move(nu));
    return;
  }
}

bool IsSmallConstScalarArg(const Expr& e, size_t depth = 0) {
  if (!e || depth > 8 || ContainsParameterSlot(e)) {
    return false;
  }
  const Tag t = e->Type();
  if (t == Tag::kConstantValue) {
    return true;
  }
  if (t == Tag::kUnaryExp || t == Tag::kBinaryExp) {
    return rg::all_of(ExpressionChildren(e), [&](const Expr& c) {
      return IsSmallConstScalarArg(c, depth + 1);
    });
  }
  return false;
}

bool GenerateSeriesWithinThreshold(const FunctionCallExpression& fn,
                                   size_t limit) {
  const auto& args = fn.Args();
  if (args.size() < 2 || args.size() > 3 ||
      !rg::all_of(args,
                  [](const Expr& a) { return IsSmallConstScalarArg(a); })) {
    return false;
  }
  std::vector<Value> vals;
  vals.reserve(args.size());
  for (const Expr& a : args) {
    const StatusOr<Value> ev = a->TryEvaluate(Row(), Schema());
    if (!ev.HasValue()) {
      return false;
    }
    if (ev.Value().IsNull()) {
      return false;
    }
    if (!OneOf(ev.Value().type, VT::kInt64, VT::kDouble)) {
      return false;
    }
    vals.push_back(ev.Value());
  }
  const bool all_int =
      rg::all_of(vals, [](const Value& v) { return v.type == VT::kInt64; });
  if (all_int) {
    const Value step_v = vals.size() == 3 ? vals[2] : Value(int64_t{1});
    const bool any_u =
        rg::any_of(vals, [](const Value& v) { return v.IsUnsigned(); });
    const auto is_neg = [](const Value& v) {
      return !v.IsUnsigned() && v.value.int_value < 0;
    };
    const bool desc = is_neg(step_v);
    if (any_u) {
      if (is_neg(vals[0]) || is_neg(vals[1])) {
        return false;
      }
      const auto s = static_cast<uint64_t>(vals[0].value.int_value);
      const auto e = static_cast<uint64_t>(vals[1].value.int_value);
      const auto raw_st = static_cast<uint64_t>(step_v.value.int_value);
      if (raw_st == 0) {
        return false;
      }
      const uint64_t abs_st = desc ? (uint64_t{0} - raw_st) : raw_st;
      if (desc ? (s < e) : (e < s)) {
        return true;
      }
      const uint64_t diff = desc ? (s - e) : (e - s);
      return diff / abs_st < limit;
    }
    const int64_t s = vals[0].value.int_value;
    const int64_t e = vals[1].value.int_value;
    const int64_t st = step_v.value.int_value;
    if (st == 0) {
      return false;
    }
    if (desc ? (s < e) : (e < s)) {
      return true;
    }
    const uint64_t diff =
        desc ? (static_cast<uint64_t>(s) - static_cast<uint64_t>(e))
             : (static_cast<uint64_t>(e) - static_cast<uint64_t>(s));
    const uint64_t abs_st = desc ? (uint64_t{0} - static_cast<uint64_t>(st))
                                 : static_cast<uint64_t>(st);
    return diff / abs_st < limit;
  }
  const auto as_dbl = [](const Value& v) -> double {
    if (v.type == VT::kDouble) {
      return v.value.double_value;
    }
    return v.IsUnsigned()
               ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
               : static_cast<double>(v.value.int_value);
  };
  const double s = as_dbl(vals[0]);
  const double e = as_dbl(vals[1]);
  const double st = vals.size() == 3 ? as_dbl(vals[2]) : 1.0;
  if (!std::isfinite(s) || !std::isfinite(e) || !std::isfinite(st) ||
      st == 0.0) {
    return false;
  }
  if ((st > 0.0 && e < s) || (st < 0.0 && s < e)) {
    return true;
  }
  const long double span =
      std::fabsl(static_cast<long double>(e) - static_cast<long double>(s));
  const long double abs_st = std::fabsl(static_cast<long double>(st));
  return std::isfinite(span) && abs_st > 0.0L &&
         (span / abs_st) < static_cast<long double>(limit);
}

void ConstUnnestToVals(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  const auto& in_ex = m.Get(in_id).expressions;
  // LEFT JOIN UNNEST([]) must emit a NULL-padded row, not 0-row Values.
  if (in_id == g || expr.join_type != 0 || in_ex.empty() ||
      !expr.predicate.has_value() || !*expr.predicate ||
      ContainsParameterSlot(*expr.predicate) || HasOp(m, g, Op::kValues) ||
      !rg::all_of(in_ex,
                  [](const LE& l) { return l.operation == Op::kDummyScan; })) {
    return;
  }
  const Expr& pred = *expr.predicate;
  const Tag pt = pred->Type();
  bool ok_shape = false;
  if (pt == Tag::kConstantValue) {
    ok_shape = true;
  } else if (pt == Tag::kFunctionCallExp &&
             IdentifierEquals("GENERATE_SERIES",
                              pred->AsFunctionCallExpression().FuncName())) {
    // Bound output cardinality and require pure constant scalar args BEFORE
    // TryEvaluate to prevent plan-time OOM or freezing volatile calls.
    ok_shape = GenerateSeriesWithinThreshold(pred->AsFunctionCallExpression(),
                                             kConstantUnnestValuesThreshold);
  } else if (pt == Tag::kArrayExp) {
    const auto kids = ExpressionChildren(pred);
    ok_shape = kids.size() <= kConstantUnnestValuesThreshold &&
               rg::all_of(kids, IsConst);
  }
  if (!ok_shape) {
    return;
  }
  const StatusOr<Value> eval = pred->TryEvaluate(Row(), Schema());
  if (!eval.HasValue() || !eval.Value().IsArray() ||
      eval.Value().ArrayElements().size() > kConstantUnnestValuesThreshold ||
      rg::any_of(eval.Value().ArrayElements(),
                 [](const Value& v) { return v.IsArray(); })) {
    return;
  }
  const auto& elems = eval.Value().ArrayElements();
  const bool with_off = !expr.offset_alias.empty();
  const Str rel = expr.unnest_alias.empty() ? "unnest" : expr.unnest_alias;
  Schema sec = expr.output_schema;
  if (sec.ColumnCount() == (with_off ? 2U : 1U)) {
    for (size_t i = 0; i < sec.ColumnCount(); ++i) {
      if (!IdentifierEquals(sec.GetColumn(i).Name().schema, rel)) {
        return;
      }
    }
  } else if (sec.ColumnCount() == 0) {
    const auto it =
        rg::find_if(elems, [](const Value& v) { return !v.IsNull(); });
    std::vector<Column> cols{
        Column(Col(rel, rel), it != elems.end() ? it->type : VT::kNull)};
    if (with_off) {
      cols.emplace_back(Col(rel, expr.offset_alias), VT::kInt64);
    }
    sec = Schema(rel, std::move(cols));
  } else {
    return;
  }
  std::vector<Row> folded;
  folded.reserve(elems.size());
  for (size_t i = 0; i < elems.size(); ++i) {
    folded.emplace_back(with_off
                            ? Row({elems[i], Value(static_cast<int64_t>(i))})
                            : Row({elems[i]}));
  }
  m.AddExpression(g, {.operation = Op::kValues,
                      .values = std::move(folded),
                      .output_schema = std::move(sec)});
}

void RecTermPredPush(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId cid = bd.at("cte");
  if (cid == g || !expr.predicate.has_value() || !*expr.predicate ||
      ContainsParameterSlot(*expr.predicate)) {
    return;
  }
  const auto conjs = SplitConjuncts(*expr.predicate);
  for (const LE& cte : m.Get(cid).expressions) {
    if (cte.operation != Op::kRecursiveCte || !cte.children.empty() ||
        !cte.depth_spec) {
      continue;
    }
    const RecursiveDepthSpec& spec = *cte.depth_spec;
    int64_t lo = spec.lower, hi = spec.upper;
    bool narrowed = false;
    const bool ok = rg::all_of(conjs, [&](const Expr& c) {
      const auto cmp = MatchColConstCmp(c, false);
      if (!cmp || !IsOrderOp(cmp->op) ||
          !IdentifierEquals(cmp->col.name, spec.column) ||
          (!cmp->col.schema.empty() &&
           !IdentifierEquals(cmp->col.schema, cte.cte_name)) ||
          cmp->val.IsNull() || cmp->val.type != VT::kInt64 ||
          cmp->val.IsUnsigned()) {
        return false;
      }
      const bool is_lt = OneOf(cmp->op, BO::kLessThan, BO::kLessThanEquals);
      const bool strict = OneOf(cmp->op, BO::kLessThan, BO::kGreaterThan);
      const int64_t n = cmp->val.value.int_value;
      const int64_t lim = is_lt ? std::numeric_limits<int64_t>::min()
                                : std::numeric_limits<int64_t>::max();
      if (strict && n == lim) {
        return false;
      }
      const int64_t b = strict ? (is_lt ? n - 1 : n + 1) : n;
      if (is_lt ? (b < hi) : (b > lo)) {
        (is_lt ? hi : lo) = b;
        narrowed = true;
      }
      return true;
    });
    if (ok && narrowed && lo <= hi) {
      LE nc = cte;
      nc.depth_spec =
          RecursiveDepthSpec{.column = spec.column, .lower = lo, .upper = hi};
      m.AddExpression(g, std::move(nc));
      return;
    }
  }
}

void InListToSemiJoin(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId cid = bd.at("child");
  if (cid == g || !expr.predicate.has_value() || !*expr.predicate ||
      ContainsParameterSlot(*expr.predicate)) {
    return;
  }
  std::vector<Value> vals;
  std::optional<Col> tcol;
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
        cmp->val.Collation() != 0 || (tcol && *tcol != cmp->col) ||
        (!vals.empty() && (cmp->val.type != vals[0].type ||
                           cmp->val.IsUnsigned() != vals[0].IsUnsigned() ||
                           cmp->val.IsInterval() != vals[0].IsInterval()))) {
      return false;
    }
    tcol = cmp->col;
    vals.push_back(cmp->val);
    return true;
  };
  if (!collect(collect, *expr.predicate) || !tcol || vals.size() < 3 ||
      MemoColIsCI(m, *tcol, expr.output_schema)) {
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
          (v.IsUnsigned() ? 'u' : 's') + (v.IsInterval() ? 'i' : 'n') + ':' +
          IntegerToString(text.size()) + ':' + text + ';';
    rows.emplace_back(std::vector<Value>{v});
  }
  const Str ct = "in_const_" + tcol->name;
  Column kc(tcol->name, v0.type);
  kc.SetUnsigned(v0.IsUnsigned());
  kc.SetInterval(v0.type == VT::kVarChar && v0.IsInterval());
  const Expr rhs = ColumnValueExp(Col(ct, tcol->name));
  const GId cg = Derive(m, {}, "in_list_table:" + fp,
                        {.operation = Op::kValues,
                         .target_list = {NE(tcol->name, rhs)},
                         .values = std::move(rows),
                         .output_schema = Schema(ct, {kc})},
                        {g});
  EmitIf(m, g,
         MakeLE(Op::kSemiJoin, {cid, cg},
                BinaryExpressionExp(ColumnValueExp(*tcol), BO::kEquals, rhs),
                expr.target_list, expr.output_schema));
}

void FdFilterReduction(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  const auto conjs = SplitPred(expr);
  if (conjs.size() < 2) {
    return;
  }
  std::unordered_map<Str, Value> eqc;
  for (const Expr& c : conjs) {
    if (const auto cmp = MatchColConstCmp(c);
        cmp && cmp->op == BO::kEquals && !cmp->val.IsNull()) {
      eqc.try_emplace(cmp->col.ToString(), cmp->val);
    }
  }
  if (eqc.empty()) {
    return;
  }
  std::vector<Expr> kept;
  const bool reduced = DropConjuncts(conjs, &kept, [&](const Expr& c) {
    const auto cmp = MatchColConstCmp(c);
    const auto it =
        cmp && IsOrderOp(cmp->op) ? eqc.find(cmp->col.ToString()) : eqc.end();
    if (it == eqc.end()) {
      return false;
    }
    const Value &k = it->second, &bv = cmp->val;
    const auto ct = ResolveMemoColumnType(m, cmp->col);
    if ((ct && *ct != k.type) || MemoColIsCI(m, cmp->col, expr.output_schema) ||
        k.IsNull() || bv.IsNull() || k.type != bv.type ||
        k.IsUnsigned() != bv.IsUnsigned() || k.Collation() != 0 ||
        bv.Collation() != 0) {
      return false;
    }
    const StatusOr<Value> ev = TryEvaluateBinary(cmp->op, k, bv);
    return ev.HasValue() && !ev.Value().IsNull() && ev.Value().Truthy();
  });
  if (reduced && !kept.empty()) {
    m.AddExpression(g, MakeLE(Op::kSelection, expr.children, Canon(kept),
                              expr.target_list, expr.output_schema));
  }
}

void FiltAgg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId sid = bd.at("sel");
  // Scalar aggregation only: GROUP BY would leave COUNT=0 phantom groups.
  if (sid == g || expr.target_list.empty() || !expr.grouping_sets.empty() ||
      !expr.partition_by.empty() ||
      (HasPred(expr) && ContainsAggregate(*expr.predicate))) {
    return;
  }
  const std::vector<LE> sel_cands = m.Get(sid).expressions;
  for (const LE& sel : sel_cands) {
    if (sel.operation != Op::kSelection || sel.children.empty() ||
        !sel.predicate.has_value() || !*sel.predicate ||
        OneOf(sel.children[0], g, sid) ||
        !SafePlannerExpression(m, *sel.predicate)) {
      continue;
    }
    TVec nt;
    bool changed = false;
    const bool ok = rg::all_of(expr.target_list, [&](const NE& t) {
      if (!t.expression || t.expression->Type() != Tag::kAggregateExp) {
        if (!t.expression || ContainsAggregate(t.expression) ||
            !t.expression->TouchedColumns().empty()) {
          return false;
        }
        nt.push_back(t);
        return true;
      }
      const auto& orig = t.expression->AsAggregateExpression();
      if (orig.NeedsGroupContext() || orig.HasInnerGroupBy()) {
        return false;
      }
      auto copy = CloneAggregate(orig, orig.Distinct());
      // Evaluate the pushed selection BEFORE any existing FILTER so
      // short-circuit guards in WHERE are preserved.
      copy->SetWhereFilter(orig.HasWhereFilter()
                               ? BinaryExpressionExp(*sel.predicate, BO::kAnd,
                                                     orig.WhereFilter())
                               : *sel.predicate);
      nt.emplace_back(t.name, std::move(copy));
      changed = true;
      return true;
    });
    if (ok && changed) {
      m.AddExpression(g, MakeAggLike(expr, sel.children[0], std::move(nt)));
    }
    break;
  }
}

void AggUnionTranspose(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || expr.target_list.empty() ||
      Tagged(m, in_id, "union_all_pushed_aggs:") ||
      !rg::all_of(expr.grouping_sets, IsCol)) {
    return;
  }
  std::vector<Col> gkeys;
  StrSet used_lower, seen_agg;
  for (const Expr& k : expr.grouping_sets) {
    gkeys.push_back(ColOf(k));
    used_lower.insert(AsciiToLower(gkeys.back().name));
  }
  for (const NE& t : expr.target_list) {
    if (t.expression && t.expression->Type() != Tag::kAggregateExp) {
      used_lower.insert(AsciiToLower(t.name));
    }
  }
  TVec base_bt, put, ft;
  bool has_agg = false;
  for (size_t i = 0; i < expr.target_list.size(); ++i) {
    const NE& t = expr.target_list[i];
    if (!t.expression) {
      return;
    }
    Str pn = t.name;
    if (t.expression->Type() == Tag::kAggregateExp) {
      const auto& a = t.expression->AsAggregateExpression();
      const Str lo = AsciiToLower(t.name);
      // SUM excluded: splitting INT64 SUM can mask or introduce overflow.
      if (t.name.empty() || !seen_agg.insert(lo).second || a.Distinct() ||
          !SimpleAgg(a) ||
          !OneOf(a.GetType(), AT::kCount, AT::kMin, AT::kMax)) {
        return;
      }
      if (used_lower.contains(lo)) {
        pn = "__agg_partial_" + std::to_string(i) + "_" + t.name;
      }
      const AT at = a.GetType() == AT::kCount ? AT::kSum : a.GetType();
      ft.emplace_back(t.name,
                      AggregateExpressionExp(at, ColumnValueExp(Col(pn))));
      has_agg = true;
    } else {
      if (ContainsAggregate(t.expression) ||
          !rg::all_of(t.expression->TouchedColumns(),
                      [&](const Col& tc) { return InColList(gkeys, tc); })) {
        return;
      }
      ft.push_back(t);
    }
    put.emplace_back(pn, ColumnValueExp(Col(pn)));
    base_bt.emplace_back(std::move(pn), t.expression);
  }
  if (!has_agg) {
    return;
  }
  const Str tfp = TargetListFingerprint(expr.target_list);
  const std::vector<LE> ucands = m.Get(in_id).expressions;
  for (const LE& u : ucands) {
    if (u.operation != Op::kUnionAll || u.children.empty()) {
      continue;
    }
    const auto ucols = UnionOutputColumnNames(m, u);
    std::vector<GId> pushed;
    for (size_t i = 0; i < u.children.size(); ++i) {
      const GId bid = u.children[i];
      TVec bt = base_bt;
      std::vector<Expr> bgs = expr.grouping_sets;
      const auto bo = ucols ? BranchOutputColumns(m, m.Get(bid)) : std::nullopt;
      auto rm = [&](Expr& s) { return RemapInPlace(*ucols, *bo, true, s); };
      if (bo && bo->size() == ucols->size() &&
          (!rg::all_of(bt, rm, &NE::expression) || !rg::all_of(bgs, rm))) {
        break;
      }
      const GId ba = Derive(m, m.Get(bid).relations,
                            "agg_union_branch_" + std::to_string(i) + ":" +
                                std::to_string(bid) + ":" + tfp,
                            {.operation = Op::kAggregation,
                             .children = {bid},
                             .target_list = std::move(bt),
                             .grouping_sets = std::move(bgs)},
                            {bid, g}, g);
      if (ba != kInvalidGroup) {
        pushed.push_back(ba);
      }
    }
    if (pushed.size() != u.children.size()) {
      continue;
    }
    Str utag = "union_all_pushed_aggs:";
    rg::for_each(pushed, [&](GId p) { utag += IntegerToString(p) + ','; });
    const GId uoa = Derive(m, m.Get(g).relations, utag,
                           MakeLE(Op::kUnionAll, std::move(pushed), {}, put),
                           {g, in_id}, g);
    EmitIf(m, g, MakeAggLike(expr, uoa, ft));
  }
}

void PkUniqueDistElim(const Bindings& bd, Memo& m, GId g, const LE& /*expr*/) {
  const GId in_id = bd.at("input");
  if (in_id == g) {
    return;
  }
  const Group& ig = m.Get(in_id);
  const std::vector<LE> cands = ig.expressions;
  for (const LE& child : cands) {
    const LogicalProperties* props = &ig.logical_properties;
    StrSet cols;
    if (child.operation == Op::kProjection && child.children.size() == 1 &&
        child.children[0] != g) {
      props = &m.Get(child.children[0]).logical_properties;
      for (const NE& t : child.target_list) {
        if (IsCol(t.expression)) {
          cols.insert(ColOf(t.expression).ToString());
        }
      }
    } else {
      const auto& sc = m.GetTableSchemas();
      const auto it = (child.operation == Op::kScan &&
                       child.output_schema.ColumnCount() == 0)
                          ? sc.find(child.table)
                          : sc.end();
      const Schema& sch = it != sc.end() ? it->second : child.output_schema;
      for (size_t i = 0; i < sch.ColumnCount(); ++i) {
        cols.insert(sch.GetColumn(i).Name().ToString());
      }
    }
    if (cols.empty() || !props->IsUniqueOn(cols)) {
      continue;
    }
    if (child.operation == Op::kScan && ig.filter) {
      InheritBranchLocal(m, g, in_id);
      if (!m.MergeScanFilter(g, ig.filter)) {
        continue;
      }
    }
    m.AddExpression(g, child);
  }
}

void NotNullElim(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || !expr.predicate.has_value() || !*expr.predicate) {
    return;
  }
  const auto& lp = m.Get(in_id).logical_properties;
  std::vector<Expr> kept;
  if (DropConjuncts(SplitConjuncts(*expr.predicate), &kept, [&](const Expr& c) {
        return c && c->Type() == Tag::kUnaryExp &&
               c->AsUnaryExpression().Op() == UO::kIsNotNull &&
               IsCol(c->AsUnaryExpression().Child()) &&
               lp.IsNotNull(ColOf(c->AsUnaryExpression().Child()).ToString());
      })) {
    m.AddExpression(
        g, MakeLE(Op::kSelection, {in_id},
                  kept.empty() ? ConstantValueExp(Value(true)) : Canon(kept),
                  expr.target_list, expr.output_schema));
  }
}

void JoinDummy(const Bindings& bd, Memo& m, GId g, const LE& /*expr*/) {
  const GId l = bd.at("left"), r = bd.at("right");
  const bool ld = HasOp(m, l, Op::kDummyScan);
  const GId surv = ld ? r : l;
  if (ld != HasOp(m, r, Op::kDummyScan) &&
      m.Get(surv).relations == m.Get(g).relations) {
    CopyChildGroupAlternatives(m, g, surv);
  }
}

void CountStarNotNull(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || expr.target_list.empty()) {
    return;
  }
  const auto& lp = m.Get(in_id).logical_properties;
  LE out = expr;
  bool changed = false;
  for (NE& t : out.target_list) {
    if (!t.expression || t.expression->Type() != Tag::kAggregateExp) {
      continue;
    }
    const auto& a = t.expression->AsAggregateExpression();
    if (a.GetType() == AT::kCount && !a.Distinct() && SimpleAgg(a) &&
        IsCol(a.Child()) &&
        (!ColOf(a.Child()).schema.empty() || lp.single_relation) &&
        lp.IsNotNull(ColOf(a.Child()).ToString())) {
      t.expression = AggregateExpressionExp(AT::kCount, nullptr, false);
      changed = true;
    }
  }
  if (changed) {
    m.AddExpression(g, std::move(out));
  }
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
    m.AddExpression(bg, MakeLE(Op::kSelection, {in_id}, std::move(bp)));
    branches.push_back(bg);
  }
  m.AddExpression(g, MakeLE(Op::kUnionAll, std::move(branches)));
}

void DistEagerOverJoin(const Bindings& bd, Memo& m, GId g, const LE& /*expr*/) {
  const GId in_id = bd.at("input");
  ForEachSingleRelJoinSide(
      m, in_id, true, false,
      [&](const LE& j, int s, GId pid, GId oid, const Str& pr, const Str& or_) {
        const auto has_non_binary_col = [](const LE& pe) {
          for (size_t i = 0; i < pe.output_schema.ColumnCount(); ++i) {
            if (pe.output_schema.GetColumn(i).GetCollation() != 0) {
              return true;
            }
          }
          return false;
        };
        const bool coll =
            RelationHasNonBinaryCollation(m, pr) ||
            rg::any_of(m.Get(pid).expressions, has_non_binary_col);
        if (coll || HasOp(m, pid, Op::kDistinct)) {
          return;
        }
        StrSet ocols;
        CollectEquiJoinCols(SplitConjuncts(*j.predicate), pr, or_, nullptr,
                            &ocols);
        if (ocols.empty() || !m.Get(oid).logical_properties.IsUniqueOn(ocols)) {
          return;
        }
        const GId pd =
            Derive(m, m.Get(pid).relations,
                   "distinct_eager:" + pr + ':' + IntegerToString(pid),
                   MakeLE(Op::kDistinct, {pid}), {pid, g});
        LE pj = ReplaceJoinSide(j, s, pd, oid);
        const Str jtag = "distinct_eager_join:" + pr + ":" +
                         (*j.predicate)->ToString() + ":" +
                         GroupIdsTag(pj.children);
        const GId pjg =
            Derive(m, m.Get(in_id).relations, jtag, std::move(pj), {g, in_id});
        EmitIf(m, g, MakeLE(Op::kDistinct, {pjg}));
      });
}

void TopNPushUnionAll(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const auto total = ValidTotalLimit(m, expr, true);
  if (!total) {
    return;
  }
  const TVec keys = expr.target_list;
  const auto asc = expr.sort_ascending;
  const auto nf = expr.sort_nulls_first;
  const Str ksig = EncodeTopNKeySignature(keys, asc, nf);
  const size_t cnt = expr.limit_count, off = expr.limit_offset;
  auto keys_match = [&](const LE& c, const TVec& expected) {
    return c.sort_ascending == asc && c.sort_nulls_first == nf &&
           rg::equal(c.target_list, expected, [](const NE& a, const NE& b) {
             return a.name == b.name &&
                    ExprText(a.expression) == ExprText(b.expression);
           });
  };
  const GId in_id = bd.at("input");
  if (Tagged(m, in_id, "topn_union_pushed:")) {
    return;
  }
  const std::vector<LE> ucands = m.Get(in_id).expressions;
  for (const LE& u : ucands) {
    if (u.operation != Op::kUnionAll || u.children.size() < 2) {
      continue;
    }
    const auto ucols = UnionOutputColumnNames(m, u);
    std::vector<GId> capped;
    const bool ok = rg::all_of(u.children, [&](GId cid) {
      TVec bkeys = keys;
      const auto bo = ucols ? BranchOutputColumns(m, m.Get(cid)) : std::nullopt;
      auto rm = [&](Expr& s) { return RemapInPlace(*ucols, *bo, false, s); };
      if ((bo && (bo->size() != ucols->size() ||
                  !rg::all_of(bkeys, rm, &NE::expression))) ||
          rg::any_of(m.Get(cid).expressions, [&](const LE& ex) {
            return ex.operation == Op::kTopN && ex.limit_offset == 0 &&
                   ex.limit_count <= *total && keys_match(ex, bkeys);
          })) {
        return false;
      }
      const Str ctag = "topn_union_child:" + IntegerToString(cid) + ':' +
                       IntegerToString(*total) + ':' +
                       TargetListFingerprint(bkeys) + '/' + ksig;
      const GId cg = Derive(
          m, m.Get(cid).relations, ctag,
          MakeLimitOrTopN(Op::kTopN, cid, std::move(bkeys), asc, nf, *total, 0),
          {cid, g});
      capped.push_back(cg);
      return cg != kInvalidGroup;
    });
    if (ok) {
      LE cu = u;
      cu.children = std::move(capped);
      const Str ptag = "topn_union_pushed:" + IntegerToString(*total) + ':' +
                       ksig + ':' + u.Fingerprint();
      const GId cug =
          Derive(m, m.Get(in_id).relations, ptag, std::move(cu), {g, in_id});
      EmitIf(m, g, MakeLimitOrTopN(Op::kTopN, cug, keys, asc, nf, cnt, off));
    }
  }
}

void SplitWindow(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || expr.target_list.size() < 2) {
    return;
  }
  std::vector<std::pair<Str, TVec>> runs;
  for (const NE& t : expr.target_list) {
    if (!t.expression || t.expression->Type() != Tag::kWindowFunctionExp) {
      return;
    }
    const auto& call = t.expression->AsWindowFunctionCallExpression();
    Str spec = IntegerToString(call.partition_by.size()) + ':';
    for (const Expr& p : call.partition_by) {
      const Str text = ExprText(p);
      spec += IntegerToString(text.size()) + '/' + text + ';';
    }
    if (runs.empty() || runs.back().first != spec) {
      runs.emplace_back(std::move(spec), TVec{t});
    } else {
      runs.back().second.push_back(t);
    }
  }
  if (runs.size() < 2) {
    return;
  }
  const StrVec& rels = m.Get(in_id).relations;
  GId cur = in_id;
  for (size_t s = 0; s < runs.size(); ++s) {
    TVec& lt = runs[s].second;
    auto lp = lt[0].expression->AsWindowFunctionCallExpression().partition_by;
    if (s + 1 == runs.size()) {
      LE outer = expr;
      outer.children = {cur};
      outer.target_list = std::move(lt);
      outer.partition_by = std::move(lp);
      EmitIf(m, g, std::move(outer));
    } else {
      const Str sig = "window-split:" + GroupIdsTag({cur}) + ":" +
                      TargetListFingerprint(lt);
      cur = Derive(m, rels, sig,
                   {.operation = Op::kWindow,
                    .children = {cur},
                    .target_list = std::move(lt),
                    .partition_by = std::move(lp)},
                   {g, cur});
    }
  }
}

void ValuesFoldUnion(const Bindings& /*bd*/, Memo& m, GId g, const LE& expr) {
  if (expr.children.size() < 2) {
    return;
  }
  std::vector<Row> folded;
  Schema fsch;
  for (GId cid : expr.children) {
    const auto& ex = m.Get(cid).expressions;
    const auto it =
        rg::find_if(ex, [](const LE& b) { return b.operation == Op::kValues; });
    if (it == ex.end()) {
      return;
    }
    if (folded.empty()) {
      fsch = it->output_schema;
    }
    const auto& rows = it->ValuesRows();
    const size_t w = fsch.ColumnCount();
    if (it->output_schema.ColumnCount() != w || rows.size() != 1) {
      return;
    }
    for (size_t c = 0; c < w; ++c) {
      const Column& bc = it->output_schema.GetColumn(c);
      const Column& fc = fsch.GetColumn(c);
      const bool col_ok = bc.Type() == fc.Type() &&
                          bc.IsUnsigned() == fc.IsUnsigned() &&
                          bc.IsInterval() == fc.IsInterval() &&
                          bc.GetTextDomain() == fc.GetTextDomain() &&
                          bc.GetCollation() == fc.GetCollation();
      const bool val_ok = c >= rows[0].Count() || rows[0][c].IsNull() ||
                          (rows[0][c].type == fc.Type() &&
                           rows[0][c].IsUnsigned() == fc.IsUnsigned() &&
                           rows[0][c].IsInterval() == ColumnIsInterval(fc) &&
                           rows[0][c].Collation() == fc.GetCollation());
      if (!col_ok || !val_ok) {
        return;
      }
    }
    folded.push_back(rows[0]);
  }
  LE merged = expr;
  merged.operation = Op::kValues;
  merged.children.clear();
  merged.values = std::move(folded);
  merged.output_schema = std::move(fsch);
  m.AddExpression(g, std::move(merged));
}

void CastPushOnCmp(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  const StrVec& rels = m.Get(in_id).relations;
  const auto& sc = m.GetTableSchemas();
  const auto sit = rels.size() == 1 ? sc.find(rels[0]) : sc.end();
  if (in_id == g || !expr.predicate.has_value() || !*expr.predicate ||
      sit == sc.end() || rels[0].empty()) {
    return;
  }
  const Str& rel = rels[0];
  const Schema& sch = sit->second;
  RewriteSelConjuncts(
      m, g, in_id, *expr.predicate, [&](const Expr& c) -> OptExpr {
        const auto hit = MatchTypedConstBin(c, Tag::kCastExp, false);
        if (!hit || !IsCmpOp(hit->raw_op) ||
            ContainsParameterSlot(*hit->cside)) {
          return std::nullopt;
        }
        const auto& cast = (*hit->side)->AsCastExpression();
        const Value& cv = ValOf(*hit->cside);
        const Column* cm = !cv.IsNull() && IsCol(cast.Child()) &&
                                   ColOf(cast.Child()).schema == rel
                               ? LookupSchemaCol(sch, ColOf(cast.Child()).name)
                               : nullptr;
        if (cm == nullptr) {
          return std::nullopt;
        }
        const VT src = cm->Type();
        const Str up = AsciiToUpper(cast.TargetTypeName());
        const char* back =
            (src == VT::kInt64 && !cm->IsUnsigned() &&
             OneOf(up, "INT64", "INT", "INTEGER"))
                ? "INT64"
            : (src == VT::kVarChar && !cm->IsInterval() &&
               cm->GetCollation() == 0 && cv.Collation() == 0 &&
               OneOf(up, "STRING", "VARCHAR", "TEXT"))
                ? "STRING"
            : (src == VT::kDouble && OneOf(up, "FLOAT64", "DOUBLE")) ? "FLOAT64"
            : (src == VT::kDate && OneOf(up, "DATE", "TIMESTAMP", "DATETIME"))
                ? "DATE"
            : (src == VT::kTimestamp && up == "TIMESTAMP") ? "TIMESTAMP"
            : (src == VT::kDatetime && up == "DATETIME")   ? "DATETIME"
            : (src == VT::kTime && up == "TIME")           ? "TIME"
            : (src == VT::kInterval && up == "INTERVAL")   ? "INTERVAL"
                                                           : nullptr;
        if (back == nullptr) {
          return std::nullopt;
        }
        if (cv.type == src && OneOf(src, VT::kTimestamp, VT::kDatetime,
                                    VT::kTime, VT::kInterval)) {
          return hit->on_left ? BinaryExpressionExp(cast.Child(), hit->raw_op,
                                                    *hit->cside)
                              : BinaryExpressionExp(*hit->cside, hit->raw_op,
                                                    cast.Child());
        }
        auto eval_cast = [&](const Expr& x, const Str& t) {
          return CastExpressionExp(x, t, cast.ReturnNullOnError())
              ->TryEvaluate(Row(), Schema());
        };
        const auto folded = eval_cast(*hit->cside, back);
        if (!folded.HasValue() || folded.Value().IsNull() ||
            folded.Value().type != src) {
          return std::nullopt;
        }
        const Expr nar = ConstantValueExp(folded.Value());
        const auto rt = eval_cast(nar, cast.TargetTypeName());
        if (!rt.HasValue() || rt.Value().type != cv.type ||
            rt.Value().IsUnsigned() != cv.IsUnsigned() || !(rt.Value() == cv)) {
          return std::nullopt;
        }
        return hit->on_left
                   ? BinaryExpressionExp(cast.Child(), hit->raw_op, nar)
                   : BinaryExpressionExp(nar, hit->raw_op, cast.Child());
      });
}

void ExtractYearSarg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  if (!SelectionMayStrengthenSharedScans(m, g) || !expr.predicate.has_value() ||
      !*expr.predicate || bd.at("input") == g || m.GetTableSchemas().empty() ||
      m.Get(g).relations.size() != 1) {
    return;
  }
  for (const Expr& conj : SplitConjuncts(*expr.predicate)) {
    const auto hit = MatchTypedConstBin(conj, Tag::kFunctionCallExp, false);
    if (!hit || ContainsParameterSlot(*hit->cside)) {
      continue;
    }
    const auto& call = (*hit->side)->AsFunctionCallExpression();
    const Value& yv = ValOf(*hit->cside);
    const BO op = hit->on_left ? hit->raw_op : MirrorCmp(hit->raw_op);
    if ((op != BO::kEquals && !IsOrderOp(op)) ||
        call.FuncName() != "extract_year" || call.Args().size() != 1 ||
        !IsCol(call.Args()[0]) || yv.IsNull() || yv.type != VT::kInt64) {
      continue;
    }
    const int64_t yr = yv.value.int_value;
    const Col& cn = ColOf(call.Args()[0]);
    const Column* cm = LookupMemoCol(m, cn);
    if (yr < 1 || yr > 9998 || cm == nullptr || cm->Type() != VT::kDate) {
      continue;
    }
    const auto lo_s = Value::TryDate(std::to_string(yr) + "-01-01");
    const auto hi_s = Value::TryDate(std::to_string(yr + 1) + "-01-01");
    if (!lo_s.HasValue() || !hi_s.HasValue()) {
      continue;
    }
    const Expr col = ColumnValueExp(cn);
    const Expr lo = ConstantValueExp(lo_s.Value());
    const Expr hi = ConstantValueExp(hi_s.Value());
    const Expr bound =
        op == BO::kEquals
            ? CombineConjuncts(
                  {BinaryExpressionExp(col, BO::kGreaterThanEquals, lo),
                   BinaryExpressionExp(col, BO::kLessThan, hi)})
            : BinaryExpressionExp(
                  col,
                  OneOf(op, BO::kGreaterThan, BO::kGreaterThanEquals)
                      ? BO::kGreaterThanEquals
                      : BO::kLessThan,
                  OneOf(op, BO::kLessThan, BO::kGreaterThanEquals) ? lo : hi);
    m.MergeScanFilter(g, bound);
  }
}

void CmpSelfPreds(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  const GId in_id = bd.at("input");
  if (in_id == g || !expr.predicate.has_value() || !*expr.predicate ||
      m.GetTableSchemas().empty()) {
    return;
  }
  RewriteSelConjuncts(
      m, g, in_id, *expr.predicate, [&](const Expr& c) -> OptExpr {
        if (!c || c->Type() != Tag::kBinaryExp) {
          return std::nullopt;
        }
        const auto& b = c->AsBinaryExpression();
        const BO op = b.Op();
        if ((op != BO::kEquals && !IsOrderOp(op)) || !IsCol(b.Left()) ||
            !IsCol(b.Right()) || ColOf(b.Left()) != ColOf(b.Right())) {
          return std::nullopt;
        }
        const Col& cn = ColOf(b.Left());
        const Column* cm = LookupMemoCol(m, cn);
        if (cm == nullptr ||
            (!OneOf(cm->Type(), VT::kInt64, VT::kDate, VT::kVarChar,
                    VT::kTimestamp, VT::kDatetime, VT::kTime, VT::kInterval) &&
             (cm->Type() != VT::kBytes || cm->IsVector()))) {
          return std::nullopt;
        }
        const Expr col = ColumnValueExp(cn);
        return op == BO::kEquals
                   ? UnaryExpressionExp(col, UO::kIsNotNull)
                   : CaseExpressionExp({{UnaryExpressionExp(col, UO::kIsNull),
                                         ConstantValueExp(Value())}},
                                       ConstantValueExp(Value(
                                           OneOf(op, BO::kLessThanEquals,
                                                 BO::kGreaterThanEquals))));
      });
}

void PushExtSelThruAgg(const Bindings& bd, Memo& m, GId g, const LE& expr) {
  if (!expr.predicate.has_value() || !*expr.predicate) {
    return;
  }
  const auto conjs = SplitConjuncts(*expr.predicate);
  const std::vector<LE> acands = m.Get(bd.at("agg")).expressions;
  for (const LE& agg : acands) {
    if (agg.operation != Op::kAggregation || agg.children.empty() ||
        agg.grouping_sets.empty() ||
        Tagged(m, agg.children[0], "sel-below-agg:")) {
      continue;
    }
    std::vector<Col> gkeys;
    for (const Expr& k : agg.grouping_sets) {
      if (IsCol(k)) {
        gkeys.push_back(ColOf(k));
      }
    }
    if (gkeys.empty()) {
      continue;
    }
    TVec grouping;
    for (const NE& out : agg.target_list) {
      if (!out.expression || ContainsAggregate(out.expression)) {
        continue;
      }
      const auto tc = out.expression->TouchedColumns();
      if (!tc.empty() &&
          rg::all_of(tc, [&](const Col& c) { return InColList(gkeys, c); })) {
        grouping.push_back(out);
      }
    }
    for (const Expr& k : agg.grouping_sets) {
      if (IsCol(k) && !rg::any_of(grouping, [&](const NE& o) {
            return OutputMatchesColumn(o, ColOf(k));
          })) {
        grouping.emplace_back(ColOf(k).ToString(), k);
      }
    }
    auto map_col = [&](const Col& col) -> OptExpr {
      const auto it = rg::find_if(
          grouping, [&](const NE& o) { return OutputMatchesColumn(o, col); });
      if (it != grouping.end() || !col.schema.empty()) {
        return it != grouping.end() ? OptExpr(it->expression) : std::nullopt;
      }
      OptExpr uniq;
      for (const NE& o : grouping) {
        if ((!o.name.empty() && o.name == col.name) ||
            (IsCol(o.expression) && ColOf(o.expression).name == col.name)) {
          if (uniq && (*uniq)->ToString() != o.expression->ToString()) {
            return std::nullopt;
          }
          uniq = o.expression;
        }
      }
      return uniq;
    };
    std::vector<Expr> pushed, residual;
    bool any_ext = false;
    const auto& arels = m.Get(agg.children[0]).relations;
    const auto has_non_binary_coll = [&](const Expr& x) {
      if (CollationOfExpression(x) != Collation::kNone) {
        return true;
      }
      return rg::any_of(x->TouchedColumns(), [&](const Col& col) {
        return !col.schema.empty()
                   ? ColumnHasNonBinaryCollation(m, col)
                   : rg::any_of(arels, [&](const auto& r) {
                       return ColumnHasNonBinaryCollation(m, Col(r, col.name));
                     });
      });
    };
    for (const Expr& c : conjs) {
      OptExpr rw = c && IsPureImmutableExpr(c)
                       ? RewriteColumnsWithMap(c, map_col)
                       : std::nullopt;
      if (rw && !ContainsAggregate(*rw) && !has_non_binary_coll(*rw) &&
          SafeExtendedPlannerExpr(m, *rw)) {
        any_ext = any_ext || !SafePlannerExpression(m, *rw);
        pushed.push_back(std::move(*rw));
      } else {
        residual.push_back(c);
      }
    }
    if (!pushed.empty() && any_ext) {
      EmitSelectionPushThroughAggregation(m, g, agg, pushed, residual);
    }
  }
}

}  // namespace

void RegisterPredicateAndJoinRules(RuleSet& built) {
  using namespace dsl;
  const Pattern in = Any("input"), si = Selection(in), ai = Aggregation(in);
  const Pattern sc = Selection(Any("child")), di = Distinct(in);
  const Pattern pr = Any("probe"), bl = Any("build"),
                cte = Selection(Any("cte"));
  auto add = [&](const char* n, Pattern p, Rule::Transform f) {
    built.Add(Rule(n, std::move(p), std::move(f)));
  };
  add("push_not_through_expression", si, &PushNot);
  built.Add(Rule("no_op_window_elimination", Pattern::Any(), &NoOpWinElim,
                 {Op::kWindow, Op::kProjection}));
  add("dynamic_filter_pushdown_join", Join(bl, pr), &DynamicFilterProbeTag);
  add("join_predicate_transitivity", Join(), &JoinPredTrans);
  add("redundant_join_predicate_elimination", Join(), &RedundantJoinPred);
  add("unnest_filter_pushdown", Selection(Unnest(Any(), "unnest")), &UnPush);
  add("constant_unnest_to_values", Unnest(in, "unnest"), &ConstUnnestToVals);
  add("recursive_termination_predicate_pushdown", cte, &RecTermPredPush);
  add("in_list_to_semi_join", sc, &InListToSemiJoin);
  add("functional_dependency_filter_reduction", sc, &FdFilterReduction);
  add("filter_aggregate_pushdown", Aggregation(Selection(in, "sel")), &FiltAgg);
  add("aggregate_union_transpose", ai, &AggUnionTranspose);
  add("pk_unique_distinct_elimination", di, &PkUniqueDistElim);
  add("not_null_is_not_null_elimination", si, &NotNullElim);
  add("join_identity_dummy", CrossJoin(Any("left"), Any("right")), &JoinDummy);
  add("count_star_rewrite_on_not_null", ai, &CountStarNotNull);
  add("topn_push_through_proven_one_to_one_join", TopN(in), &Push1To1<true>);
  add("limit_push_through_proven_one_to_one_join", Limit(in), &Push1To1<false>);
  add("or_to_union", si, &OrToUnion);
  add("distinct_eager_over_join", di, &DistEagerOverJoin);
  add("topn_push_through_union_all", TopN(in), &TopNPushUnionAll);
  add("split_window", Window(in), &SplitWindow);
  add("values_fold_into_union", UnionAll(), &ValuesFoldUnion);
  add("cast_pushdown_on_comparison", si, &CastPushOnCmp);
  add("extract_year_sargable", si, &ExtractYearSarg);
  add("comparison_self_predicates", si, &CmpSelfPreds);
  add("push_extended_selection_through_aggregation",
      Selection(Aggregation(Any(), "agg")), &PushExtSelThruAgg);
}

}  // namespace tinylamb::cascades::rule_detail
