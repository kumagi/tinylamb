/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/log_message.hpp"
#include "common/platform/process.hpp"
#include "common/statement_deadline.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/join_order/dphyp.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/interval.hpp"
#include "type/value.hpp"

namespace tinylamb::cascades {
using namespace rule_detail;
namespace rule_detail {

constexpr size_t kMaxJoinEnumerationRelations = 16;

namespace {

namespace rg = std::ranges;
using LO = LogicalOperator;
using BO = BinaryOperation;
using UO = UnaryOperation;
using TT = TypeTag;
using VT = ValueType;
using AT = AggregationType;
using LE = LogicalExpression;
using Expr = Expression;
using OptExpr = std::optional<Expression>;
using NE = NamedExpression;
using Col = ColumnName;
using StrVec = std::vector<std::string>;
using StrSet = std::unordered_set<std::string>;

bool SameExpr(const Expr& a, const Expr& b) {
  return (!a && !b) ||
         (a && b && ExpressionIdentity(a) == ExpressionIdentity(b));
}
bool IsSetOp(LO op) {
  return OneOf(op, LO::kUnion, LO::kUnionAll, LO::kIntersect, LO::kIntersectAll,
               LO::kExcept, LO::kExceptAll);
}
bool SameColRef(const Col& a, const Col& b) {
  return (a.schema.empty() || b.schema.empty()
              ? (a.schema.empty() && b.schema.empty())
              : IdentifierEquals(a.schema, b.schema)) &&
         IdentifierEquals(a.name, b.name);
}
template <typename Range>
std::string FormatIds(const Range& ids, char prefix, char suffix) {
  std::string out;
  out.reserve(2 + (ids.size() * 21));
  if (prefix != '\0') {
    out.push_back(prefix);
  }
  for (const GroupId id : ids) {
    AppendInteger(out, id);
    out.push_back(',');
  }
  if (suffix != '\0') {
    out.push_back(suffix);
  }
  return out;
}
const Column* FindCol(const Memo& m, const std::string& rel,
                      const std::string& name) {
  return LookupMemoCol(m, Col(rel, name));
}
const Schema* FindSchemaByKeyOrName(const Memo& m, const std::string& rel) {
  const auto& schemas = m.GetTableSchemas();
  if (const auto it = schemas.find(rel); it != schemas.end()) {
    return &it->second;
  }
  const auto it = rg::find_if(
      schemas, [&](const auto& kv) { return kv.second.Name() == rel; });
  return it == schemas.end() ? nullptr : &it->second;
}
bool HasExactMask(const Group& g) {
  return g.relation_mask != 0 &&
         static_cast<size_t>(std::popcount(g.relation_mask)) ==
             g.relations.size();
}
bool ChildrenPartitionGroup(const Group& l, const Group& r, const Group& tgt) {
  if (HasExactMask(l) && HasExactMask(r) && HasExactMask(tgt)) {
    return (l.relation_mask & r.relation_mask) == 0 &&
           (l.relation_mask | r.relation_mask) == tgt.relation_mask;
  }
  return RelsDisjoint(l.relations, r.relations) &&
         UnionRels(l.relations, r.relations) == tgt.relations;
}
uint64_t ExprPrefixHash(const LE& e) {
  uint64_t h = 14695981039346656037ULL;
  auto mix = [&](uint64_t v) { h = (h ^ v) * 1099511628211ULL; };
  mix(static_cast<uint64_t>(e.operation));
  mix(e.table.size());
  for (unsigned char c : e.table) {
    mix(c);
  }
  mix(e.children.size());
  for (GroupId c : e.children) {
    mix(c);
  }
  return h;
}

template <typename T>
bool EmptyRangeOrEq(BO oi, T a, BO oj, T b) {
  const auto gt = [](BO o) {
    return OneOf(o, BO::kGreaterThan, BO::kGreaterThanEquals);
  };
  const auto lt = [](BO o) {
    return OneOf(o, BO::kLessThan, BO::kLessThanEquals);
  };
  if (gt(oi) && lt(oj)) {
    return a > b || (a == b && (oi == BO::kGreaterThan || oj == BO::kLessThan));
  }
  if (lt(oi) && gt(oj)) {
    return b > a || (b == a && (oj == BO::kGreaterThan || oi == BO::kLessThan));
  }
  return (oi == BO::kEquals && oj == BO::kEquals && a != b) ||
         (a == b && ((oi == BO::kNotEquals && oj == BO::kEquals) ||
                     (oj == BO::kNotEquals && oi == BO::kEquals)));
}

bool ConjunctionIsContradictory(const std::vector<Expr>& conjuncts) {
  struct ColPred {
    std::string col;
    BO op{};
    Value val;
    uint8_t kind{0};  // 0=cmp, 1=null_test, 2=bool_test
    bool flag{false};
  };
  std::vector<ColPred> preds;
  preds.reserve(conjuncts.size());
  for (const auto& c : conjuncts) {
    if (!c) {
      continue;
    }
    if (c->Type() == TT::kUnaryExp) {
      const auto& u = c->AsUnaryExpression();
      const bool nt = OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull);
      const bool bt = OneOf(u.Op(), UO::kIsTrue, UO::kIsFalse);
      if (IsCol(u.Child()) && (nt || bt)) {
        preds.push_back({ColOf(u.Child()).ToString(),
                         {},
                         {},
                         static_cast<uint8_t>(nt ? 1 : 2),
                         OneOf(u.Op(), UO::kIsNull, UO::kIsTrue)});
      }
    } else if (c->Type() == TT::kBinaryExp && !ContainsParameterSlot(c)) {
      const auto& b = c->AsBinaryExpression();
      if (IsCol(b.Left()) && IsConst(b.Right())) {
        preds.push_back({ColOf(b.Left()).ToString(), b.Op(), ValOf(b.Right())});
      } else if (IsConst(b.Left()) && IsCol(b.Right())) {
        preds.push_back(
            {ColOf(b.Right()).ToString(), MirrorCmp(b.Op()), ValOf(b.Left())});
      }
    }
  }
  const auto null_eq = [](const ColPred& a, const ColPred& b) {
    return a.kind == 1 && a.flag && b.kind == 0 && b.op == BO::kEquals &&
           !b.val.IsNull();
  };
  constexpr int64_t kMaxI = int64_t{1} << 53;
  constexpr uint64_t kMaxU = uint64_t{1} << 53;
  for (size_t i = 0; i < preds.size(); ++i) {
    for (size_t j = i + 1; j < preds.size(); ++j) {
      const auto& a = preds[i];
      const auto& b = preds[j];
      if (a.col != b.col) {
        continue;
      }
      if ((a.kind != 0 && a.kind == b.kind && a.flag != b.flag) ||
          null_eq(a, b) || null_eq(b, a)) {
        return true;
      }
      if (a.kind != 0 || b.kind != 0 || a.val.type != b.val.type ||
          a.val.IsUnsigned() != b.val.IsUnsigned() ||
          !OneOf(a.val.type, VT::kInt64, VT::kDate, VT::kDouble, VT::kTimestamp,
                 VT::kDatetime, VT::kTime, VT::kInterval)) {
        continue;
      }
      if (a.val.type == VT::kDouble) {
        if (EmptyRangeOrEq(a.op, a.val.value.double_value, b.op,
                           b.val.value.double_value)) {
          return true;
        }
      } else if (OneOf(a.val.type, VT::kTimestamp, VT::kDatetime)) {
        if (EmptyRangeOrEq(a.op, a.val.value.timestamp_value, b.op,
                           b.val.value.timestamp_value)) {
          return true;
        }
      } else if (a.val.type == VT::kInterval) {
        if (EmptyRangeOrEq(a.op, a.val.AsInterval(), b.op,
                           b.val.AsInterval())) {
          return true;
        }
      } else if (a.val.IsUnsigned()) {
        const auto ua = static_cast<uint64_t>(a.val.value.int_value);
        const auto ub = static_cast<uint64_t>(b.val.value.int_value);
        if (ua <= kMaxU && ub <= kMaxU && EmptyRangeOrEq(a.op, ua, b.op, ub)) {
          return true;
        }
      } else {
        const int64_t sa = a.val.value.int_value;
        const int64_t sb = b.val.value.int_value;
        if ((OneOf(a.val.type, VT::kDate, VT::kTime) ||
             (sa >= -kMaxI && sa <= kMaxI && sb >= -kMaxI && sb <= kMaxI)) &&
            EmptyRangeOrEq(a.op, sa, b.op, sb)) {
          return true;
        }
      }
    }
  }
  return false;
}

bool ExpressionIsAlwaysFalse(const Expr& e) {
  if (!e || ContainsParameterSlot(e)) {
    return false;
  }
  if (e->Type() == TT::kConstantValue) {
    return ValOf(e).IsNull() || !ValOf(e).Truthy();
  }
  if (e->Type() != TT::kBinaryExp) {
    return false;
  }
  const BO op = e->AsBinaryExpression().Op();
  if (op == BO::kAnd) {
    const auto cs = SplitConjuncts(e);
    return ConjunctionIsContradictory(cs) ||
           rg::any_of(cs, ExpressionIsAlwaysFalse);
  }
  if (op == BO::kOr) {
    const auto ds = relational_detail::SplitDisjuncts(e);
    return !ds.empty() && rg::all_of(ds, ExpressionIsAlwaysFalse);
  }
  return false;
}

int ConjunctCostClass(const Expr& c) {
  if (!c) {
    return 4;
  }
  const TT t = c->Type();
  if (t == TT::kConstantValue) {
    return 0;
  }
  if (t == TT::kColumnValue) {
    return 1;
  }
  if (t == TT::kUnaryExp) {
    return OneOf(c->AsUnaryExpression().Op(), UO::kIsNull, UO::kIsNotNull,
                 UO::kIsTrue, UO::kIsNotTrue, UO::kIsFalse, UO::kIsNotFalse)
               ? 2
               : 6;
  }
  if (t == TT::kBinaryExp) {
    const auto& b = c->AsBinaryExpression();
    const BO op = b.Op();
    if (op == BO::kOr || op == BO::kAnd || OneOf(op, BO::kLike, BO::kNotLike)) {
      return op == BO::kOr ? 7 : (op == BO::kAnd ? 6 : 5);
    }
    const bool lc = IsCol(b.Left());
    const bool rc = IsCol(b.Right());
    if ((lc && IsConst(b.Right())) || (IsConst(b.Left()) && rc)) {
      return IsOrdCmp(op) ? 1 : 3;
    }
    return (lc && rc && IsOrdCmp(op)) ? 2 : 4;
  }
  return OneOf(t, TT::kInExp, TT::kCastExp) ? 3
         : t == TT::kFunctionCallExp        ? 5
         : t == TT::kCaseExp                ? 6
         : OneOf(t, TT::kQueryExp, TT::kAggregateExp, TT::kWindowFunctionExp)
             ? 8
             : 4;
}

bool SafeToDeduplicateConjunct(const Expr& e) {  // NOLINT(misc-no-recursion)
  return e && !OneOf(e->Type(), TT::kQueryExp, TT::kAggregateExp) &&
         (e->Type() != TT::kFunctionCallExp ||
          GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) ==
              Volatility::kImmutable) &&
         rg::all_of(ExpressionChildren(e), SafeToDeduplicateConjunct);
}

}  // namespace

std::vector<std::pair<std::string, Expr>> ExtractOrLocalEnvelopes(
    const Expr& or_expr,
    const std::function<bool(const Expr&)>& is_safe_conjunct,
    const std::function<std::optional<std::string>(const Expr&)>&
        single_relation_of) {
  std::vector<std::pair<std::string, Expr>> out;
  if (!or_expr || or_expr->Type() != TT::kBinaryExp ||
      or_expr->AsBinaryExpression().Op() != BO::kOr) {
    return out;
  }
  const auto branches = relational_detail::SplitDisjuncts(or_expr);
  if (branches.size() < 2 || branches.size() > 64) {
    return out;
  }
  // Pre-classify each branch's safe single-relation conjuncts.
  std::vector<std::unordered_map<std::string, std::vector<Expr>>> per_branch(
      branches.size());
  std::vector<std::string> candidate_rels;
  for (size_t bi = 0; bi < branches.size(); ++bi) {
    for (const Expr& c : SplitConjuncts(branches[bi])) {
      if (!c || !is_safe_conjunct(c)) {
        continue;
      }
      const auto rel = single_relation_of(c);
      if (!rel || rel->empty()) {
        continue;
      }
      auto& bucket = per_branch[bi][*rel];
      if (bi == 0 && bucket.empty()) {
        candidate_rels.push_back(*rel);
      }
      bucket.push_back(c);
    }
    if (bi == 0 && candidate_rels.empty()) {
      return out;
    }
  }
  rg::sort(candidate_rels);
  for (const std::string& tbl : candidate_rels) {
    std::vector<Expr> locals;
    StrSet seen_locals;
    locals.reserve(branches.size());
    bool all_branches = true;
    for (size_t bi = 0; bi < branches.size(); ++bi) {
      const auto it = per_branch[bi].find(tbl);
      if (it == per_branch[bi].end() || it->second.empty()) {
        all_branches = false;
        break;
      }
      Expr combined = CombineConjuncts(it->second);
      if (seen_locals.insert(ExpressionIdentity(combined)).second) {
        locals.push_back(std::move(combined));
      }
    }
    if (all_branches && !locals.empty()) {
      out.emplace_back(tbl, locals.size() == 1
                                ? std::move(locals.front())
                                : relational_detail::CombineDisjuncts(locals));
    }
  }
  return out;
}

namespace {

void PushOrLocalConditions(Memo& memo, const Expr& or_expr) {
  if (!or_expr) {
    return;
  }
  StrSet all_rels;
  for (const Col& col : or_expr->TouchedColumns()) {
    if (!col.schema.empty()) {
      all_rels.insert(col.schema);
    }
  }
  if (all_rels.size() < 2) {
    return;
  }
  const auto envs = ExtractOrLocalEnvelopes(
      or_expr, [&](const Expr& c) { return SafePlannerExpression(memo, c); },
      [&](const Expr& c) -> std::optional<std::string> {
        const auto cols = c->TouchedColumns();
        if (cols.empty()) {
          return std::nullopt;
        }
        const std::string& first = cols.begin()->schema;
        if (first.empty() || !memo.ContainsRelation({first}) ||
            !rg::all_of(cols,
                        [&](const Col& x) { return x.schema == first; })) {
          return std::nullopt;
        }
        return first;
      });
  for (const auto& [tbl, env] : envs) {
    memo.MergeScanFilter(memo.EnsureGroup({tbl}), env);
  }
}

void PushSingleRelationConjuncts(Memo& memo, GroupId input, const Expr& pred) {
  for (const Expr& c : SplitConjuncts(pred)) {
    if (!c) {
      continue;
    }
    const auto cols = c->TouchedColumns();
    const bool unqual =
        rg::any_of(cols, [](const Col& x) { return x.schema.empty(); });
    const Expr cand = unqual ? QualifyScanConjunct(memo, input, c) : c;
    if (!cand) {
      continue;
    }
    StrSet touched;
    for (const auto& x : unqual ? cand->TouchedColumns() : cols) {
      touched.insert(x.schema);
    }
    if (touched.size() == 1 && memo.ContainsRelation({*touched.begin()}) &&
        ((!unqual && SafePlannerExpression(memo, cand)) ||
         SafeExtendedScanConjunct(memo, cand))) {
      memo.MergeScanFilter(memo.EnsureGroup({*touched.begin()}), cand);
    } else if (!unqual && touched.size() > 1 && c->Type() == TT::kBinaryExp &&
               c->AsBinaryExpression().Op() == BO::kOr &&
               SafePlannerExpression(memo, c)) {
      PushOrLocalConditions(memo, c);
    }
  }
}

OptExpr RewriteThroughOutputsImpl(  // NOLINT(misc-no-recursion)
    const Expr& e, const std::vector<NE>& outs, bool for_having) {
  if (!e || (for_having && e->Type() == TT::kAggregateExp)) {
    return e;
  }
  if (for_having && OneOf(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
    return std::nullopt;
  }
  if (e->Type() == TT::kColumnValue) {
    const auto it = rg::find_if(
        outs, [&](const NE& o) { return OutputMatchesColumn(o, ColOf(e)); });
    return it == outs.end() ? std::nullopt : OptExpr(it->expression);
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& ch : kids) {
    auto mapped = RewriteThroughOutputsImpl(ch, outs, for_having);
    if (!mapped) {
      return std::nullopt;
    }
    ch = std::move(*mapped);
  }
  return WithExpressionChildren(e, std::move(kids));
}

OptExpr RewriteThroughOutputs(const Expr& e, const std::vector<NE>& outs) {
  return RewriteThroughOutputsImpl(e, outs, /*for_having=*/false);
}

Expr BuildEqualityOnAllColumns(const Memo& memo, const LE& expr, GroupId lid,
                               GroupId rid) {
  if (expr.predicate && *expr.predicate) {
    return CanonicalizeConjuncts(*expr.predicate);
  }
  const Group& lg = memo.Get(lid);
  const Group& rg_ = memo.Get(rid);
  const std::string lrel = lg.relations.empty() ? "" : lg.relations.front();
  const std::string rrel = rg_.relations.empty() ? "" : rg_.relations.front();
  const auto nan_free = [](VT t) {
    return OneOf(t, VT::kInt64, VT::kVarChar, VT::kDate, VT::kBytes,
                 VT::kTimestamp, VT::kDatetime, VT::kTime, VT::kInterval);
  };
  const auto safe = [&](const Col& c, std::optional<VT> known) {
    if (const Column* meta = LookupMemoCol(memo, c)) {
      return !meta->IsVector() && nan_free(meta->Type());
    }
    return known && *known != VT::kNull && nan_free(*known);
  };
  const auto qualify = [](Col& c, const Group& g, const std::string& rel) {
    if (c.schema.empty() && g.relations.size() <= 1 && !rel.empty()) {
      c.schema = rel;
    }
    return !c.schema.empty() || g.relations.size() <= 1;
  };
  const auto resolve = [&](const Group& g, size_t i, Col col,
                           const std::string& rel) -> std::optional<Col> {
    const auto it = rg::find_if(
        g.expressions, [](const LE& e) { return !e.target_list.empty(); });
    if (it != g.expressions.end()) {
      if (i >= it->target_list.size() ||
          !IsCol(it->target_list[i].expression)) {
        return std::nullopt;
      }
      col = ColOf(it->target_list[i].expression);
    } else if (g.relations.size() == 1 && !rel.empty()) {
      const auto& schemas = memo.GetTableSchemas();
      if (const auto si = schemas.find(rel); si != schemas.end()) {
        if (i >= si->second.ColumnCount()) {
          return std::nullopt;
        }
        col = si->second.GetColumn(i).Name();
      }
    }
    return qualify(col, g, rel) ? std::optional(col) : std::nullopt;
  };
  std::vector<Expr> cs;
  const auto push = [&](const Col& lc, const Col& rc, std::optional<VT> lt,
                        std::optional<VT> rt) {
    if (!safe(lc, lt) || !safe(rc, rt)) {
      return false;
    }
    cs.push_back(BinaryExpressionExp(ColumnValueExp(lc), BO::kIsNotDistinctFrom,
                                     ColumnValueExp(rc)));
    return true;
  };
  const bool use_sch = expr.output_schema.ColumnCount() > 0;
  if (use_sch || !expr.target_list.empty()) {
    const size_t n =
        use_sch ? expr.output_schema.ColumnCount() : expr.target_list.size();
    cs.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      if (use_sch && expr.output_schema.GetColumn(i).IsVector()) {
        return {};
      }
      const Col name = use_sch ? expr.output_schema.GetColumn(i).Name()
                               : Col(expr.target_list[i].name);
      const std::optional<VT> kt =
          use_sch ? std::optional(expr.output_schema.GetColumn(i).Type())
                  : std::nullopt;
      const auto lc = resolve(lg, i, name, lrel);
      const auto rc = resolve(rg_, i, name, rrel);
      if (!lc || !rc || !push(*lc, *rc, kt, kt)) {
        return {};
      }
    }
  } else {
    const auto meta = [](const Group& g) -> std::pair<Schema, std::vector<NE>> {
      const auto it = rg::find_if(g.expressions, [](const LE& e) {
        return e.output_schema.ColumnCount() > 0 || !e.target_list.empty();
      });
      return it == g.expressions.end()
                 ? std::pair<Schema, std::vector<NE>>{}
                 : std::pair{it->output_schema, it->target_list};
    };
    auto [ls, lt] = meta(lg);
    auto [rs, rt] = meta(rg_);
    if (!lt.empty() && lt.size() == rt.size()) {
      for (size_t i = 0; i < lt.size(); ++i) {
        if (!IsCol(lt[i].expression) || !IsCol(rt[i].expression) ||
            !push(ColOf(lt[i].expression), ColOf(rt[i].expression),
                  std::nullopt, std::nullopt)) {
          return {};
        }
      }
    } else if (ls.ColumnCount() > 0 && ls.ColumnCount() == rs.ColumnCount()) {
      for (size_t i = 0; i < ls.ColumnCount(); ++i) {
        Col lc = ls.GetColumn(i).Name();
        Col rc = rs.GetColumn(i).Name();
        if (!qualify(lc, lg, lrel) || !qualify(rc, rg_, rrel) ||
            !push(lc, rc, ls.GetColumn(i).Type(), rs.GetColumn(i).Type())) {
          return {};
        }
      }
    }
  }
  return cs.empty() ? Expr{} : CanonicalizeConjuncts(CombineConjuncts(cs));
}

bool AreFiltersEquivalent(const Memo& m, const Expr& f1, const std::string& r1,
                          const Expr& f2, const std::string& r2) {
  if (!f1 || !f2) {
    return !f1 && !f2;
  }
  if (!SafePlannerExpression(m, f1) || !SafePlannerExpression(m, f2) ||
      ContainsParameterSlot(f1) || ContainsParameterSlot(f2)) {
    return false;
  }
  auto rebind = [](auto& self, const Expr& e,  // NOLINT(misc-no-recursion)
                   const std::string& from) -> Expr {
    if (!e) {
      return e;
    }
    if (e->Type() == TT::kColumnValue) {
      Col c = ColOf(e);
      if (c.schema == from || (c.schema.empty() && !from.empty())) {
        c.schema = "$T";
      }
      return ColumnValueExp(c);
    }
    auto kids = ExpressionChildren(e);
    if (kids.empty()) {
      return e;
    }
    for (Expr& ch : kids) {
      ch = self(self, ch, from);
    }
    return WithExpressionChildren(e, std::move(kids));
  };
  return ExpressionIdentity(rebind(rebind, f1, r1)) ==
         ExpressionIdentity(rebind(rebind, f2, r2));
}

std::optional<std::string> SingleUniqueKeyEquality(const Memo& memo,
                                                   const Expr& pred,
                                                   const std::string& r1,
                                                   const std::string& r2,
                                                   const std::string& urel) {
  if (!pred) {
    return std::nullopt;
  }
  const auto cs = SplitConjuncts(pred);
  const auto eq = cs.size() == 1 ? MatchColEq(cs[0]) : std::nullopt;
  if (!eq) {
    return std::nullopt;
  }
  const auto& [c1, c2] = *eq;
  const bool fwd = c1.schema == r1 && c2.schema == r2;
  if ((!fwd && !(c1.schema == r2 && c2.schema == r1)) || c1.name != c2.name) {
    return std::nullopt;
  }
  const Column* uc = FindCol(memo, urel, c1.name);
  if (uc == nullptr || !uc->GetConstraint().IsUnique()) {
    return std::nullopt;
  }
  const std::string& orel = urel == r1 ? r2 : r1;
  if (memo.GetTableSchemas().contains(orel)) {
    const Column* oc = FindCol(memo, orel, c1.name);
    if (oc == nullptr || uc->Type() != oc->Type() ||
        uc->IsUnsigned() != oc->IsUnsigned() ||
        uc->GetCollation() != oc->GetCollation() ||
        CollationOf(uc->GetCollation()) == Collation::kCaseInsensitive) {
      return std::nullopt;
    }
  }
  return c1.name;
}

template <typename EmitFn>
void MatchTransferableFilter(const Expr& c, bool norm_eq_left, EmitFn&& emit) {
  if (!c) {
    return;
  }
  if (c->Type() == TT::kInExp) {
    const auto& in = c->AsInExpression();
    if (IsCol(in.child_) && !in.list_.empty() &&
        rg::all_of(in.list_, IsConst)) {
      emit(ColOf(in.child_), false, [&](const Col& to) {
        return InExpressionExp(ColumnValueExp(to), in.list_);
      });
    }
    return;
  }
  if (c->Type() == TT::kUnaryExp) {
    const auto& u = c->AsUnaryExpression();
    if (u.Op() == UO::kIsNotNull && IsCol(u.Child())) {
      emit(ColOf(u.Child()), false, [](const Col& to) {
        return UnaryExpressionExp(ColumnValueExp(to), UO::kIsNotNull);
      });
    }
    return;
  }
  if (c->Type() != TT::kBinaryExp) {
    return;
  }
  const auto& b = c->AsBinaryExpression();
  const BO op = b.Op();
  if (op == BO::kLike && IsCol(b.Left()) && IsConst(b.Right()) &&
      !ValOf(b.Right()).IsNull() && ValOf(b.Right()).type == VT::kVarChar) {
    emit(ColOf(b.Left()), false, [&](const Col& to) {
      return BinaryExpressionExp(ColumnValueExp(to), BO::kLike, b.Right());
    });
  } else if (IsOrdCmp(op) && IsCol(b.Left()) && IsConst(b.Right())) {
    emit(ColOf(b.Left()), op == BO::kEquals, [&](const Col& to) {
      return BinaryExpressionExp(ColumnValueExp(to), op, b.Right());
    });
  } else if (IsOrdCmp(op) && IsCol(b.Right()) && IsConst(b.Left())) {
    emit(ColOf(b.Right()), op == BO::kEquals, [&](const Col& to) {
      return (norm_eq_left && op == BO::kEquals)
                 ? BinaryExpressionExp(ColumnValueExp(to), op, b.Left())
                 : BinaryExpressionExp(b.Left(), op, ColumnValueExp(to));
    });
  }
}

void InferJoinPredicates(Memo& memo, const Expr& join_pred) {
  if (!join_pred) {
    return;
  }
  const auto push = [&](const Col& from, const Col& to) {
    if (from.schema.empty() || to.schema.empty() ||
        !memo.ContainsRelation({from.schema, to.schema})) {
      return;
    }
    const GroupId from_gid = memo.EnsureGroup({from.schema});
    const Group& from_grp = memo.Get(from_gid);
    const Expr f = from_grp.filter;
    if (!f) {
      return;
    }
    std::string infer_key;
    infer_key.reserve(from.schema.size() + from.name.size() + to.schema.size() +
                      to.name.size() + 4);
    infer_key.append(from.schema).push_back('.');
    infer_key.append(from.name).append("->");
    infer_key.append(to.schema).push_back('.');
    infer_key.append(to.name);
    if (!memo.MarkJoinFilterInferred(infer_key, from_grp.filter_version)) {
      return;
    }
    bool inferred_eq = false;
    for (const Expr& fc : SplitConjuncts(f)) {
      MatchTransferableFilter(
          fc, true, [&](const Col& col, bool is_eq, const auto& mk) {
            if (col == from && !(is_eq && inferred_eq)) {
              inferred_eq |= is_eq;
              memo.MergeScanFilter(memo.EnsureGroup({to.schema}), mk(to));
            }
          });
    }
  };
  for (const Expr& c : SplitConjuncts(join_pred)) {
    if (const auto eq = MatchColEq(c);
        eq && !ColumnsProvenDifferentType(memo, eq->first, eq->second)) {
      push(eq->first, eq->second);
      push(eq->second, eq->first);
    }
  }
}

std::pair<StrVec, StrVec> SplitAround(const StrVec& rels,
                                      const std::string& pivot) {
  StrVec right;
  right.reserve(rels.size() - 1);
  for (const std::string& r : rels) {
    if (r != pivot) {
      right.push_back(r);
    }
  }
  return {StrVec{pivot}, std::move(right)};
}

std::pair<StrVec, StrVec> ChooseSplit(const Memo& memo, const StrVec& rels,
                                      bool greedy) {
  const uint64_t within = memo.RelationMask(rels);
  const bool connected = memo.InducedSubgraphConnected(within);
  std::string best = rels.front();
  double largest = -1.0;
  for (const std::string& p : rels) {
    const uint64_t pm = memo.RelationMask({p});
    if (connected && !memo.InducedSubgraphConnected(within & ~pm)) {
      continue;
    }
    if (!greedy) {
      if (memo.CutConnected(pm, within)) {
        return SplitAround(rels, p);
      }
    } else if (const double rows = memo.RelationRows(p); rows > largest) {
      largest = rows;
      best = p;
    }
  }
  return greedy ? SplitAround(rels, best)
                : std::pair<StrVec, StrVec>{
                      {rels.front()}, StrVec(rels.begin() + 1, rels.end())};
}

class IdBuf {
 public:
  void Reserve(size_t cap) { s_.reserve(cap); }
  IdBuf& operator<<(std::string_view t) {
    s_.append(t);
    return *this;
  }
  IdBuf& operator<<(const char* t) { return *this << std::string_view(t); }
  IdBuf& operator<<(char c) {
    s_.push_back(c);
    return *this;
  }
  IdBuf& operator<<(bool v) { return *this << static_cast<unsigned>(v); }
  template <std::integral I>
  IdBuf& operator<<(I v) {
    static_assert(sizeof(I) <= sizeof(uint64_t));
    std::array<char, 32> b{};
    const auto r = std::to_chars(b.data(), b.data() + b.size(), v);
    s_.append(b.data(), static_cast<size_t>(r.ptr - b.data()));
    return *this;
  }
  IdBuf& Str(std::string_view t) { return *this << t.size() << ':' << t; }
  IdBuf& OptLim(std::optional<size_t> lim) {
    *this << lim.has_value() << ':';
    if (lim) {
      *this << *lim;
    }
    return *this;
  }
  IdBuf& Val(const Value& v) {
    *this << 'v' << static_cast<int>(v.type) << ':'
          << static_cast<unsigned>(v.Collation()) << ':'
          << static_cast<int>(v.IsUnsigned()) << ':';
    switch (v.type) {
      case VT::kNull:
        return *this;
      case VT::kInt64:
      case VT::kDate:
      case VT::kTime:
        return *this << v.value.int_value;
      case VT::kTimestamp:
      case VT::kDatetime:
        return *this << v.value.timestamp_value.seconds << ':'
                     << v.value.timestamp_value.nanos;
      case VT::kInterval: {
        const IntervalValue& iv = v.AsInterval();
        return *this << iv.months << ':' << iv.days << ':' << iv.nanos;
      }
      case VT::kDouble:
        return *this << std::bit_cast<uint64_t>(v.value.double_value);
      case VT::kNumeric:
        return *this << v.value.numeric_value.RawHi() << ':'
                     << v.value.numeric_value.RawLo() << ':'
                     << static_cast<unsigned>(v.value.numeric_value.Scale());
      case VT::kVarChar:
      case VT::kBytes:
        return Str(v.value.varchar_value);
      case VT::kArray:
        *this << v.ArrayElements().size() << ':';
        for (const Value& el : v.ArrayElements()) {
          Val(el) << ';';
        }
        return Str(v.ArrayElementSqlType());
      case VT::kStruct:
        *this << v.StructFields().size() << ':';
        for (const auto& [name, field] : v.StructFields()) {
          (Str(name) << '=').Val(field) << ';';
        }
        return *this;
    }
    return *this;
  }
  IdBuf& E(const Expr& e);
  IdBuf& List(const std::vector<Expr>& list) {
    for (const Expr& e : list) {
      E(e) << ';';
    }
    return *this;
  }
  IdBuf& Orders(const std::vector<WindowOrderTerm>& terms) {
    for (const auto& t : terms) {
      E(t.expression) << ':' << t.ascending << ':'
                      << (!t.nulls_first ? 'd' : (*t.nulls_first ? 'f' : 'l'))
                      << ';';
    }
    return *this;
  }
  [[nodiscard]] std::string Take() && { return std::move(s_); }

 private:
  std::string s_;
};

IdBuf& IdBuf::E(const Expr& e) {
  if (!e) {
    return *this << "<null>";
  }
  *this << 'e' << static_cast<int>(e->Type()) << ':';
  switch (e->Type()) {
    case TT::kColumnValue:
      return (Str(ColOf(e).schema) << ':').Str(ColOf(e).name);
    case TT::kConstantValue:
      if (const auto* slot = dynamic_cast<const ParameterSlot*>(e.get())) {
        return *this << "param:" << slot->Index() << ';';
      }
      return Val(ValOf(e));
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      return ((*this << static_cast<int>(b.Op()) << ':').E(b.Left()) << ':')
          .E(b.Right());
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      return (*this << static_cast<int>(u.Op()) << ':').E(u.Child());
    }
    case TT::kAggregateExp: {
      const auto& a = e->AsAggregateExpression();
      *this << static_cast<int>(a.GetType()) << ':' << a.Distinct() << ':'
            << static_cast<int>(a.GetNullHandling()) << ':'
            << static_cast<int>(a.Having()) << ':';
      (((((E(a.Child()) << ':').E(a.HavingCondition()) << ':')
             .E(a.SecondaryArg())
         << ':')
            .List(a.TrailingArgs())
        << ':')
           .E(a.WhereFilter())
       << ':')
              .Str(a.ArrayElementSqlType())
          << ':';
      (OptLim(a.InnerLimit()) << ':').Orders(a.InnerOrderBy()) << ':';
      return List(a.InnerGroupBy());
    }
    case TT::kFunctionCallExp: {
      const auto& fn = e->AsFunctionCallExpression();
      return (Str(fn.FuncName()) << ':' << fn.Args().size() << ':')
          .List(fn.Args());
    }
    case TT::kQueryExp: {
      const auto& q = e->AsQueryExpression();
      if (q.Query()) {
        Str(q.Query()->Fingerprint()) << ':';
      } else {
        *this << "<null>:";
      }
      *this << q.Exists() << ':' << q.Negated() << ':'
            << static_cast<int>(q.Op()) << ':' << static_cast<int>(q.Mode())
            << ':' << q.ArrayResult() << ':';
      return (Str(q.ArrayElementSqlType()) << ':').E(q.Test());
    }
    case TT::kWindowFunctionExp: {
      const auto& w = e->AsWindowFunctionCallExpression();
      Str(w.function) << ':' << w.distinct << ':' << w.respect_nulls << ':'
                      << w.ignore_nulls << ':';
      ((List(w.args) << ':').E(w.where_filter) << ':').List(w.partition_by)
          << ':';
      Orders(w.order_by) << ':' << static_cast<int>(w.frame_unit) << ':'
                         << static_cast<int>(w.frame_start.type) << ':';
      E(w.frame_start.offset)
          << ':' << static_cast<int>(w.frame_end.type) << ':';
      E(w.frame_end.offset)
          << ':' << w.has_frame << ':' << static_cast<int>(w.exclusion) << ':';
      return (OptLim(w.inner_limit) << ':').Orders(w.inner_order_by);
    }
    case TT::kCastExp: {
      const auto& c = e->AsCastExpression();
      return (Str(c.TargetTypeName())
              << ':' << static_cast<int>(c.TargetValueType()) << ':'
              << c.ReturnNullOnError() << ':')
          .E(c.Child());
    }
    case TT::kCaseExp: {
      const auto& c = e->AsCaseExpression();
      *this << c.IsFromIf() << ':' << c.when_clauses_.size() << ':';
      for (const auto& [cond, then_e] : c.when_clauses_) {
        (E(cond) << ':').E(then_e) << ';';
      }
      return E(c.else_clause_);
    }
    case TT::kInExp: {
      const auto& in = e->AsInExpression();
      return (E(in.child_) << ':' << in.list_.size() << ':').List(in.list_);
    }
    case TT::kArrayExp: {
      const auto& a = e->AsArrayExpression();
      return (Str(a.ElementSqlType()) << ':' << a.Elements().size() << ':')
          .List(a.Elements());
    }
    default:
      return Str(e->ToString());
  }
}

std::string OuterJoinTypeName(uint8_t jt) {
  static constexpr std::array<std::string_view, 3> kN{"left", "right", "full"};
  return jt < kN.size()
             ? std::string(kN[jt])
             : "unknown:" + std::to_string(static_cast<unsigned>(jt));
}

std::string LogicalOperatorName(LO op) {
  static constexpr std::array<std::string_view, kLogicalOperatorCount> kN{
      "scan",          "join",       "outer_join", "cross_join",
      "semi_join",     "anti_join",  "selection",  "projection",
      "aggregation",   "sort",       "topn",       "distinct",
      "union",         "union_all",  "intersect",  "intersect_all",
      "except",        "except_all", "limit",      "empty",
      "values",        "dummy_scan", "window",     "unnest",
      "recursive_cte", "apply",      "sample",     "derived_plan"};
  const auto i = static_cast<size_t>(op);
  return i < kN.size() ? std::string(kN[i])
                       : "unknown:" + std::to_string(static_cast<unsigned>(op));
}

}  // namespace

void InsertColumnMatcherNames(StrSet& out, const Col& col) {
  if (!col.schema.empty()) {
    out.insert(col.ToString());
  }
  out.insert(col.name);
}
std::string TargetListFingerprint(const std::vector<NE>& targets) {
  std::string out;
  out.reserve(targets.size() * 32);
  for (const NE& t : targets) {
    AppendLen(out, t.name);
    AppendLen(out, ExprText(t.expression));
  }
  return out;
}
std::string GroupIdsTag(std::initializer_list<GroupId> ids) {
  return FormatIds(ids, '@', '\0');
}
std::string GroupIdsTag(const std::vector<GroupId>& ids) {
  return FormatIds(ids, '@', '\0');
}
std::string PredicateTag(const OptExpr& p) {
  return p && *p ? (*p)->ToString() : std::string("<none>");
}
std::shared_ptr<AggregateExpression> CloneAggregate(
    const AggregateExpression& s, bool distinct,
    const std::optional<Expr>& child_override) {
  auto c = std::make_shared<AggregateExpression>(
      s.GetType(), child_override.value_or(s.Child()), distinct);
  c->SetNullHandling(s.GetNullHandling());
  if (s.Having() != AggregateHavingModifier::kNone) {
    c->SetHaving(s.Having(), s.HavingCondition());
  }
  c->SetInnerOrderBy(s.InnerOrderBy());
  c->SetInnerLimit(s.InnerLimit());
  c->SetSecondaryArg(s.SecondaryArg());
  c->SetTrailingArgs(s.TrailingArgs());
  if (s.HasWhereFilter()) {
    c->SetWhereFilter(s.WhereFilter());
  }
  c->SetArrayElementSqlType(s.ArrayElementSqlType());
  c->SetInnerGroupBy(s.InnerGroupBy());
  return c;
}
bool TreeContainsWindowCall(const Expr& expr) {
  if (!expr) {
    return false;
  }
  std::vector<Expr> stack{expr};
  while (!stack.empty()) {
    Expr cur = std::move(stack.back());
    stack.pop_back();
    if (!cur || cur->Type() == TT::kQueryExp) {
      continue;
    }
    if (cur->Type() == TT::kWindowFunctionExp) {
      return true;
    }
    for (const Expr& ch : ExpressionChildren(cur)) {
      if (ch) {
        stack.push_back(ch);
      }
    }
  }
  return false;
}
Expr CanonicalizeConjuncts(const Expr& pred) {
  if (!pred) {
    return nullptr;
  }
  auto cs = SplitConjuncts(pred);
  const auto reorder_safe = [](const Expr& c) {
    return c && IsPureImmutableExpr(c) && ExpressionCannotThrowForPlanner(c);
  };
  const auto cmp = [](const Expr& a, const Expr& b) {
    if (const int la = ConjunctCostClass(a), lb = ConjunctCostClass(b);
        la != lb) {
      return la < lb;
    }
    const std::string ia = ExpressionIdentity(a), ib = ExpressionIdentity(b);
    return ia != ib ? ia < ib : a->ToString() < b->ToString();
  };
  // Only reorder within contiguous non-throwing, pure runs so short-circuit
  // guards (e.g. x != 0 AND 10 / x > 1) and first-error order are preserved.
  for (size_t i = 0; i < cs.size();) {
    if (!reorder_safe(cs[i])) {
      ++i;
      continue;
    }
    size_t j = i + 1;
    while (j < cs.size() && reorder_safe(cs[j])) {
      ++j;
    }
    if (j - i > 1) {
      std::sort(cs.begin() + static_cast<std::ptrdiff_t>(i),
                cs.begin() + static_cast<std::ptrdiff_t>(j), cmp);
    }
    i = j;
  }
  // Keep the first occurrence of each deterministic duplicate (even across an
  // unsorted boundary, the first occurrence has already evaluated before it).
  StrSet seen;
  std::vector<Expr> dedup;
  dedup.reserve(cs.size());
  for (Expr& c : cs) {
    if (SafeToDeduplicateConjunct(c) &&
        !seen.insert(ExpressionIdentity(c)).second) {
      continue;
    }
    dedup.push_back(std::move(c));
  }
  // Only collapse to FALSE when a leading non-throwing pure prefix already
  // proves FALSE, so a preceding throwing/volatile conjunct is never hidden.
  std::vector<Expr> safe_prefix;
  for (const Expr& c : dedup) {
    if (!reorder_safe(c)) {
      break;
    }
    safe_prefix.push_back(c);
  }
  if (!safe_prefix.empty()) {
    // When unsafe/volatile conjuncts follow, NULL does NOT short-circuit AND
    // (NeedsBooleanRight returns true on NULL), so only a guaranteed non-null
    // boolean FALSE may hide the tail; when the whole conjunction is safe,
    // NULL-or-FALSE contradictions (e.g. x = 1 AND x = 2) also collapse.
    const bool proven_false =
        safe_prefix.size() == dedup.size()
            ? (ConjunctionIsContradictory(safe_prefix) ||
               rg::any_of(safe_prefix, ExpressionIsAlwaysFalse))
            : rg::any_of(safe_prefix, [](const Expr& c) {
                if (!c || !IsConst(c) || ContainsParameterSlot(c)) {
                  return false;
                }
                const Value& v = ValOf(c);
                return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
                       v.value.int_value == 0;
              });
    if (proven_false) {
      return ConstantValueExp(Value(false));
    }
  }
  return CombineConjuncts(dedup);
}
bool SelectionMayStrengthenSharedScans(const Memo& m, GroupId selection_group) {
  return !m.Get(selection_group).branch_local;
}
void InheritBranchLocal(Memo& m, GroupId derived, GroupId source) {
  if (m.Get(source).branch_local) {
    m.Get(derived).branch_local = true;
  }
}
bool AttachDerivedScanFilter(Memo& m, GroupId derived, GroupId input,
                             const Expr& predicate) {
  if (derived == kInvalidGroup || input == kInvalidGroup || derived == input ||
      derived >= m.GroupCount() || input >= m.GroupCount() || !predicate ||
      m.Get(derived).relations.size() != 1 || m.Get(input).sample_barrier ||
      m.Get(derived).sample_barrier || !HasOp(m, input, LO::kScan)) {
    return false;
  }
  const auto has_query = [](auto&& self, const Expr& n) -> bool {
    return n && (n->Type() == TT::kQueryExp ||
                 rg::any_of(ExpressionChildren(n),
                            [&](const Expr& c) { return self(self, c); }));
  };
  if (has_query(has_query, predicate)) {
    return false;
  }
  const Expr in_filter = m.Get(input).filter;
  if ((in_filter && !m.MergeScanFilter(derived, in_filter)) ||
      !m.MergeScanFilter(derived, predicate)) {
    return false;
  }
  ForEachOp(m, input, LO::kScan, 0,
            [&](const LE& s) { m.AddExpression(derived, s); });
  return true;
}
bool ContainsAggregate(const Expr& e) {
  return e && (e->Type() == TT::kAggregateExp ||
               rg::any_of(ExpressionChildren(e), ContainsAggregate));
}
bool ColumnsProvenDifferentType(const Memo& m, const Col& l, const Col& r) {
  const Column* lc = LookupMemoCol(m, l);
  const Column* rc = LookupMemoCol(m, r);
  return lc != nullptr && rc != nullptr &&
         (lc->Type() != rc->Type() ||
          lc->GetCollation() != rc->GetCollation() ||
          lc->IsUnsigned() != rc->IsUnsigned() ||
          lc->IsVector() != rc->IsVector());
}
void ForEachTransferableFilter(
    const Expr& conjunct, bool norm_eq_left,
    const std::function<void(const Col&, bool,
                             const std::function<Expr(const Col&)>&)>& emit) {
  if (!conjunct || ContainsParameterSlot(conjunct)) {
    return;
  }
  MatchTransferableFilter(conjunct, norm_eq_left,
                          [&](const Col& col, bool is_eq, const auto& mk) {
                            emit(col, is_eq, mk);
                          });
}
bool ColumnHasNonBinaryCollation(const Memo& m, const Col& col) {
  const Column* c = LookupMemoCol(m, col);
  return c != nullptr && c->GetCollation() != 0;
}
bool RelationHasNonBinaryCollation(const Memo& m, const std::string& rel) {
  const auto& schemas = m.GetTableSchemas();
  const auto it = schemas.find(rel);
  if (it == schemas.end()) {
    return false;
  }
  for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
    if (it->second.GetColumn(i).GetCollation() != 0) {
      return true;
    }
  }
  return false;
}
bool ColumnIsDeclaredNonNull(const Memo& m, const std::string& rel,
                             const Col& col) {
  const Column* c = FindCol(m, rel, col.name);
  return c != nullptr && c->IsNotNull();
}
std::string ExpressionIdentity(const Expr& e) {
  IdBuf out;
  out.E(e);
  return std::move(out).Take();
}

}  // namespace rule_detail

std::string LogicalExpression::Fingerprint() const {
  IdBuf out;
  out.Reserve(128);
  out << LogicalOperatorName(operation) << ':' << table;
  for (GroupId c : children) {
    out << ':' << c;
  }
  if (OneOf(operation, LO::kOuterJoin, LO::kUnnest)) {
    out << "#j:" << OuterJoinTypeName(join_type);
  } else if (OneOf(operation, LO::kJoin, LO::kAntiJoin, LO::kApply) &&
             join_type != 0) {
    out << "#j:" << static_cast<unsigned>(join_type);
  }
  if (predicate && *predicate) {
    (out << "#p:").E(*predicate);
  }
  for (const NE& item : target_list) {
    out << "#t:" << item.name << '=';
    if (item.expression) {
      out.E(item.expression);
    }
  }
  if (OneOf(operation, LO::kSort, LO::kTopN)) {
    out << "#s:";
    for (size_t i = 0; i < target_list.size(); ++i) {
      const auto nf = NullsAt(sort_nulls_first, i);
      out << (i < sort_ascending.size() && sort_ascending[i] ? 'a' : 'd')
          << (nf ? (*nf ? 'f' : 'l') : 'd');
    }
  }
  if (OneOf(operation, LO::kLimit, LO::kTopN)) {
    out << "#l:" << limit_offset << ',' << limit_count;
    if (prior_limit_offset != 0) {
      out << ",prior=" << prior_limit_offset;
    }
    if (with_ties) {
      out << ",ties";
    }
  }
  const auto stmt = [&](std::string_view tag) {
    out << tag;
    if (relational_statement) {
      out.Str(relational_statement->Fingerprint());
    } else {
      out << "<null>";
    }
  };
  if (operation == LO::kDerivedPlan) {
    out << "#derived:" << table << ':';
    if (derived_plan) {
      std::ostringstream dump;
      derived_plan->Dump(dump, 0);
      out.Str(dump.str());
    } else {
      out << "<null>";
    }
  } else if (operation == LO::kValues) {
    const auto& rows = ValuesRows();
    out << "#v:" << output_schema.ColumnCount() << ':' << rows.size();
    for (const Row& row : rows) {
      out << ':' << row.Count() << ':';
      for (size_t c = 0; c < row.Count(); ++c) {
        out.Val(row[c]) << ';';
      }
    }
  }
  if (output_schema.ColumnCount() > 0) {
    out << "#sc:";
    for (size_t i = 0; i < output_schema.ColumnCount(); ++i) {
      const auto& col = output_schema.GetColumn(i);
      out << col.Name().ToString() << ':' << static_cast<int>(col.Type()) << ':'
          << static_cast<int>(col.GetConstraint().ctype) << ':'
          << (col.IsNotNull() ? 1 : 0) << ':' << (col.IsUnsigned() ? 1 : 0)
          << ':' << static_cast<int>(col.GetCollation()) << ':'
          << static_cast<int>(col.IntegerBits()) << ';';
    }
  }
  if (!correlated_columns.empty()) {
    out << "#corr:";
    for (const Col& c : correlated_columns) {
      out << c.ToString() << ';';
    }
  }
  const auto evec = [&](std::string_view tag, const std::vector<Expr>& v) {
    out << tag;
    for (const Expr& e : v) {
      if (e) {
        out.E(e);
      }
      out << ';';
    }
  };
  if (!partition_by.empty() &&
      (operation != LO::kAggregation || grouping_sets.empty())) {
    evec("#pb:", partition_by);
  }
  if (!grouping_sets.empty()) {
    evec("#gs:", grouping_sets);
  }
  if (!unnest_alias.empty()) {
    out << "#u:" << unnest_alias;
  }
  if (!offset_alias.empty()) {
    out << "#uo:" << offset_alias;
  }
  if (!cte_name.empty()) {
    out << "#cte:" << cte_name << ':' << depth_limit;
  }
  if (depth_spec) {
    out << "#ds:" << depth_spec->column << ':' << depth_spec->lower << ':'
        << depth_spec->upper;
  }
  if (operation == LO::kRecursiveCte) {
    stmt("#rcte:");
  } else if (operation == LO::kApply) {
    stmt("#apply:");
    out << ':' << OuterJoinTypeName(join_type);
  } else if (operation == LO::kSample) {
    out << "#sample:" << TableSampleMethodName(sample_method) << ':'
        << TableSampleUnitName(sample_unit) << ':';
    if (sample_size) {
      out.E(sample_size);
    }
    out << ':';
    if (sample_seed && *sample_seed) {
      out.E(*sample_seed);
    }
    out << ':' << sample_with_weight << ':' << sample_weight_alias
        << ":pn=" << partition_by.size();
    for (const Expr& p : partition_by) {
      out << ":p=";
      if (p) {
        out.E(p);
      }
      out << ';';
    }
  }
  return std::move(out).Take();
}

std::string Memo::GroupKey(const StrVec& relations) {
  std::string key;
  key.reserve(relations.size() * 32);
  for (const std::string& r : relations) {
    AppendLen(key, r);
    key.push_back(';');
  }
  return key;
}
StatusOr<GroupId> Memo::TryBuild(const StrVec& relations) {
  return TryBuild(relations, {});
}
StatusOr<GroupId> Memo::TryBuild(const StrVec& relations,
                                 const std::vector<ConjunctInfo>& conjuncts) {
  const StrVec& rels = relations;
  const auto bad = [](const char* msg) {
    return StatusError(StatusCode::kInvalidArgument, msg);
  };
  if (rels.empty()) {
    return bad("empty join graph");
  }
  const StrVec norm = NormalizeRels(rels);
  if (norm.size() != rels.size()) {
    return bad("duplicate relation in join graph");
  }
  if (rels.size() >= std::numeric_limits<uint64_t>::digits) {
    return bad("join graph is too large for enumeration");
  }
  if (relation_index_.empty()) {
    for (size_t i = 0; i < norm.size(); ++i) {
      relation_index_.emplace(norm[i], i);
    }
  } else if (!ContainsRelation(norm)) {
    return bad("join graph relations differ from the existing memo");
  }
  conjuncts_.clear();
  conjunct_masks_.clear();
  conjunct_root_only_.clear();
  for (const ConjunctInfo& info : conjuncts) {
    uint64_t mask = 0;
    bool outside = false;
    for (const std::string& r : info.relations) {
      if (const auto it = relation_index_.find(r);
          it != relation_index_.end()) {
        mask |= uint64_t{1} << it->second;
      } else {
        outside = true;
      }
    }
    conjunct_masks_.push_back(mask);
    conjunct_root_only_.push_back(outside ? 1 : 0);
    conjuncts_.push_back(info.conjunct);
  }
  const uint64_t build_mask = RelationMask(norm);
  for (Group& g : groups_) {
    if (!g.tag.empty() || (g.relation_mask & ~build_mask) != 0) {
      continue;
    }
    bool changed = false;
    if (g.relations.size() == 1) {
      if (const Expr ref = ScanFilterFor(g); !SameExpr(g.filter, ref)) {
        g.filter = ref;
        ++g.filter_version;
        changed = true;
      }
    } else if (g.relations.size() > 1) {
      for (LE& e : g.expressions.expressions_) {
        if (e.operation != LO::kJoin || e.join_type != 0 ||
            e.children.size() != 2) {
          continue;
        }
        const Expr ref =
            JoinConditionFor(Get(e.children[0]), Get(e.children[1]));
        if (!SameExpr(e.predicate.value_or(Expr{}), ref)) {
          e.predicate = ref ? OptExpr(ref) : std::nullopt;
          changed = true;
        }
      }
    }
    if (changed) {
      g.logical_properties_expression_count.reset();
      g.logical_properties_stale = true;
      ++revision_;
      touched_groups_.push_back(g.id);
      DeriveLogicalProperties(g.id);
    }
  }
  return TryEnsureGroup(rels);
}
StatusOr<uint64_t> Memo::TryRelationMask(const StrVec& relations) const {
  uint64_t mask = 0;
  for (const std::string& r : relations) {
    const auto it = relation_index_.find(r);
    if (it == relation_index_.end()) {
      return StatusError(StatusCode::kNotExists,
                         "relation outside the join graph: " + r);
    }
    mask |= uint64_t{1} << it->second;
  }
  return mask;
}
uint64_t Memo::RelationMask(const StrVec& relations) const {
  const auto m = TryRelationMask(relations);
  if (!m.HasValue()) {
    LOG(WARN) << "Memo::RelationMask: " << m.GetStatus().GetMessage();
    return 0;
  }
  return m.Value();
}
bool Memo::ContainsRelation(const StrVec& relations) const {
  return rg::all_of(relations, [this](const std::string& r) {
    return relation_index_.contains(r);
  });
}
Expr Memo::ScanFilterFor(const Group& g) const {
  std::vector<Expr> out;
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    if (conjunct_root_only_[i] == 0U && conjunct_masks_[i] == g.relation_mask) {
      out.push_back(conjuncts_[i]);
    }
  }
  return out.empty() ? nullptr : CanonicalizeConjuncts(CombineConjuncts(out));
}
Expr Memo::JoinConditionFor(const Group& l, const Group& r) const {
  const uint64_t u = l.relation_mask | r.relation_mask;
  std::vector<Expr> out;
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    const uint64_t m = conjunct_masks_[i];
    if (conjunct_root_only_[i] == 0U && m != 0 && (m & ~u) == 0 &&
        (m & ~l.relation_mask) != 0 && (m & ~r.relation_mask) != 0) {
      out.push_back(conjuncts_[i]);
    }
  }
  return out.empty() ? nullptr : CanonicalizeConjuncts(CombineConjuncts(out));
}
LE Memo::NewJoin(GroupId l, GroupId r, const Expr& inherited) const {
  LE j{.operation = LO::kJoin, .children = {l, r}};
  if (const Expr c = inherited ? CanonicalizeConjuncts(inherited)
                               : JoinConditionFor(Get(l), Get(r))) {
    j.predicate = c;
  }
  return j;
}
LE Memo::NewOuterJoin(GroupId l, GroupId r, Expr on, uint8_t join_type) {
  LE j{.operation = LO::kOuterJoin, .children = {l, r}, .join_type = join_type};
  if (on) {
    j.predicate = std::move(on);
  }
  return j;
}
bool Memo::MergeScanFilter(GroupId group, const Expr& pred) {
  Group& tgt = Get(group);
  if (tgt.sample_barrier) {
    return false;
  }
  if (tgt.relations.size() != 1) {
    LOG(WARN) << "MergeScanFilter: expected a single-relation group, got "
              << tgt.relations.size() << " (tag=" << tgt.tag << ")";
    return false;
  }
  const Expr next = CanonicalizeConjuncts(
      tgt.filter ? BinaryExpressionExp(tgt.filter, BO::kAnd, pred) : pred);
  if (!SameExpr(tgt.filter, next)) {
    tgt.filter = next;
    ++tgt.filter_version;
    tgt.logical_properties_expression_count.reset();
    tgt.logical_properties_stale = true;
    ++revision_;
    touched_groups_.push_back(group);
    DeriveLogicalProperties(group);
  }
  return true;
}
bool Memo::CutConnected(uint64_t left_mask, uint64_t within) const {
  const uint64_t rm = within & ~left_mask;
  if (left_mask == 0 || rm == 0) {
    return false;
  }
  for (size_t i = 0; i < conjunct_masks_.size(); ++i) {
    const uint64_t m = conjunct_masks_[i];
    if (conjunct_root_only_[i] == 0U && (m & left_mask) != 0 && (m & rm) != 0 &&
        (m & ~within) == 0) {
      return true;
    }
  }
  return false;
}
bool Memo::JoinGraphConnected() const {
  uint64_t all = 0;
  for (const auto& [rel, idx] : relation_index_) {
    (void)rel;
    const uint64_t bit = uint64_t{1} << idx;
    if ((aux_relation_mask_ & bit) == 0) {
      all |= bit;
    }
  }
  return all != 0 && InducedSubgraphConnected(all);
}
bool Memo::HasBinarySpanningGraph() const {
  uint64_t all = 0;
  for (const auto& [rel, idx] : relation_index_) {
    (void)rel;
    const uint64_t bit = uint64_t{1} << idx;
    if ((aux_relation_mask_ & bit) == 0) {
      all |= bit;
    }
  }
  if (all == 0 || std::popcount(all) <= 1) {
    return all != 0;
  }
  uint64_t seen = all & (~all + 1);
  for (uint64_t f = seen; f != 0; seen |= f) {
    uint64_t nb = 0;
    for (size_t i = 0; i < conjunct_masks_.size(); ++i) {
      const uint64_t m = conjunct_masks_[i];
      if (conjunct_root_only_[i] == 0U && std::popcount(m) == 2 &&
          (m & ~all) == 0 && (m & f) != 0) {
        nb |= m & all & ~f;
      }
    }
    f = nb & ~seen;
  }
  return seen == all;
}
bool Memo::HasColumnEqualityConjunct() const {
  for (size_t i = 0; i < conjuncts_.size() && i < conjunct_masks_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U || std::popcount(conjunct_masks_[i]) < 2 ||
        !conjuncts_[i] || conjuncts_[i]->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& b = conjuncts_[i]->AsBinaryExpression();
    if (OneOf(b.Op(), BO::kEquals, BO::kIsNotDistinctFrom) && IsCol(b.Left()) &&
        IsCol(b.Right())) {
      return true;
    }
  }
  return false;
}
uint64_t Memo::NeighborBits(uint64_t subset, uint64_t within) const {
  if (subset == 0 || within == 0) {
    return 0;
  }
  uint64_t nb = 0;
  for (size_t i = 0; i < conjunct_masks_.size(); ++i) {
    const uint64_t m = conjunct_masks_[i];
    if (conjunct_root_only_[i] == 0U && std::popcount(m) >= 2 &&
        (m & ~within) == 0 && (m & subset) != 0) {
      nb |= m & within & ~subset;
    }
  }
  return nb;
}
bool Memo::InducedSubgraphConnected(uint64_t within) const {
  if (within == 0 || std::popcount(within) <= 1) {
    return within != 0;
  }
  uint64_t seen = within & (~within + 1);
  for (uint64_t f = seen; f != 0; seen |= f) {
    f = NeighborBits(f, within) & ~seen;
  }
  return seen == within;
}
bool Memo::ClaimJoinEnumeration(GroupId g) {
  if (join_enumerated_.size() < groups_.size()) {
    join_enumerated_.resize(groups_.size());
  }
  if (g >= join_enumerated_.size() || join_enumerated_[g] != 0) {
    return false;
  }
  join_enumerated_[g] = 1;
  return true;
}
std::vector<GroupId> Memo::DrainTouchedGroups() {
  std::vector<GroupId> out;
  std::swap(out, touched_groups_);
  return out;
}
GroupId Memo::FindGroup(const StrVec& relations) const {
  const StrVec rels = NormalizeRels(relations);
  if (rels.empty()) {
    return kInvalidGroup;
  }
  const auto it = groups_by_key_.find(GroupKey(rels));
  return it != groups_by_key_.end() ? it->second : kInvalidGroup;
}
StatusOr<GroupId> Memo::TryEnsureGroup(
    StrVec relations) {  // NOLINT(misc-no-recursion)
  const StrVec rels = NormalizeRels(std::move(relations));
  if (rels.empty()) {
    return StatusError(StatusCode::kInvalidArgument, "empty memo group");
  }
  const std::string key = GroupKey(rels);
  if (const auto it = groups_by_key_.find(key); it != groups_by_key_.end()) {
    return it->second;
  }
  ASSIGN_OR_RETURN(uint64_t, mask, TryRelationMask(rels));
  const GroupId id = groups_.size();
  groups_by_key_.emplace(key, id);
  groups_.push_back(Group{.id = id, .relations = rels, .relation_mask = mask});
  if (rels.size() == 1) {
    groups_.back().filter = ScanFilterFor(groups_.back());
    RETURN_IF_FAIL(
        TryAddExpression(id, LE{.operation = LO::kScan, .table = rels.front()})
            .GetStatus());
    return id;
  }
  auto [l, r] =
      ChooseSplit(*this, rels, rels.size() > kMaxJoinEnumerationRelations);
  ASSIGN_OR_RETURN(GroupId, lg, TryEnsureGroup(std::move(l)));
  ASSIGN_OR_RETURN(GroupId, rg_, TryEnsureGroup(std::move(r)));
  RETURN_IF_FAIL(TryAddExpression(id, NewJoin(lg, rg_)).GetStatus());
  return id;
}
GroupId Memo::EnsureGroup(StrVec relations) {
  auto res = TryEnsureGroup(std::move(relations));
  if (!res.HasValue()) {
    LOG(WARN) << "Memo::EnsureGroup: " << res.GetStatus().GetMessage();
    return kInvalidGroup;
  }
  return res.Value();
}
bool Memo::RegisterAuxRelation(const std::string& name) {
  if (relation_index_.contains(name)) {
    return true;
  }
  if (relation_index_.size() >= 63) {
    return false;
  }
  const size_t idx = relation_index_.size();
  relation_index_.emplace(name, idx);
  aux_relation_mask_ |= uint64_t{1} << idx;
  return true;
}
GroupId Memo::EnsureDerivedGroup(const StrVec& relations,
                                 std::string_view tag) {
  const StrVec norm = NormalizeRels(relations);
  std::string key(tag);
  key.push_back('|');
  key.append(GroupKey(norm));
  if (const auto it = groups_by_key_.find(key); it != groups_by_key_.end()) {
    return it->second;
  }
  const GroupId id = groups_.size();
  groups_by_key_.emplace(std::move(key), id);
  groups_.push_back(Group{.id = id,
                          .relations = norm,
                          .relation_mask = RelationMask(norm),
                          .tag = std::string(tag)});
  return id;
}

StatusOr<bool> Memo::TryAddExpression(GroupId group, LE expr) {
  auto bad = [](const char* msg) {
    return StatusError(StatusCode::kInvalidArgument, msg);
  };
  if (group >= groups_.size()) {
    return bad("memo group out of range");
  }
  Group& tgt = groups_[group];
  if (expr.predicate && !*expr.predicate) {
    expr.predicate.reset();
  }
  if (expr.operation == LO::kAggregation && expr.grouping_sets.empty() &&
      !expr.partition_by.empty()) {
    expr.grouping_sets = std::move(expr.partition_by);
  }
  auto valid = [&](GroupId id) { return id < groups_.size(); };
  auto same_rels = [](const Group& a, const Group& b) {
    return (HasExactMask(a) && HasExactMask(b))
               ? a.relation_mask == b.relation_mask
               : (a.relations.size() == b.relations.size() &&
                  rg::all_of(a.relations, [&](const std::string& r) {
                    return Has(b.relations, r);
                  }));
  };
  const LO op = expr.operation;
  const auto& kids = expr.children;
  if (op == LO::kScan) {
    auto scans = [&](const std::string& r) {
      if (r == expr.table) {
        return true;
      }
      const auto it = table_schemas_.find(r);
      return it != table_schemas_.end() && it->second.Name() == expr.table;
    };
    if (expr.table.empty() || !kids.empty() || expr.predicate ||
        !rg::all_of(tgt.relations, scans)) {
      return bad("scan does not belong to memo group");
    }
  } else if (OneOf(op, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin, LO::kApply,
                   LO::kRecursiveCte)) {
    const bool rcte = op == LO::kRecursiveCte;
    const bool allow_unary = rcte || op == LO::kApply;
    if (kids.size() == 1 && allow_unary) {
      if (!rcte && kids[0] == tgt.id) {
        return bad("logical operator references its own group");
      }
      if (!valid(kids[0])) {
        return bad(rcte ? "recursive cte child group out of range"
                        : "apply child group out of range");
      }
    } else if (!(rcte && kids.empty())) {
      if (kids.size() != 2) {
        return bad(rcte ? "recursive cte must have at most two child groups"
                   : op == LO::kApply
                       ? "apply must have one or two child groups"
                       : "join must have two child groups");
      }
      if (!valid(kids[0]) || !valid(kids[1])) {
        return bad(rcte ? "recursive cte child group out of range"
                        : "apply child group out of range");
      }
      if (!rcte && (kids[0] == group || kids[1] == group)) {
        return bad("logical operator references its own group");
      }
      if (!ChildrenPartitionGroup(groups_[kids[0]], groups_[kids[1]], tgt) &&
          (!rcte || tgt.tag.empty())) {
        return bad(rcte ? "join children are not equivalent to group"
                        : "apply children are not equivalent to group");
      }
    }
  } else if (OneOf(op, LO::kSemiJoin, LO::kAntiJoin)) {
    if (kids.size() != 2) {
      return bad("semi/anti join must have two child groups");
    }
    if (!valid(kids[0]) || !valid(kids[1])) {
      return bad("semi/anti join child group out of range");
    }
    if (kids[0] == group || kids[1] == group) {
      return bad("logical operator references its own group");
    }
    const Group& l = groups_[kids[0]];
    const Group& r = groups_[kids[1]];
    const bool eq =
        (HasExactMask(l) && HasExactMask(r) && HasExactMask(tgt))
            ? (l.relation_mask == tgt.relation_mask ||
               (l.relation_mask | r.relation_mask) == tgt.relation_mask)
            : (l.relations == tgt.relations ||
               UnionRels(l.relations, r.relations) == tgt.relations);
    if (!eq) {
      return bad("join children are not equivalent to group");
    }
  } else if (IsSetOp(op)) {
    if (kids.size() < 2) {
      return bad("set operation needs at least two children");
    }
    bool exact = HasExactMask(tgt);
    uint64_t cm = 0;
    for (GroupId c : kids) {
      if (!valid(c)) {
        return bad("set operation child group out of range");
      }
      if (c == group) {
        return bad("logical operator references its own group");
      }
      exact = exact && HasExactMask(groups_[c]);
      cm |= groups_[c].relation_mask;
    }
    bool ok = exact && cm == tgt.relation_mask;
    if (!exact) {
      StrVec rels;
      for (GroupId c : kids) {
        rels = UnionRels(rels, groups_[c].relations);
      }
      ok = rels == tgt.relations;
    }
    if (!ok) {
      return bad("set operation children are not equivalent to group");
    }
  } else if (OneOf(op, LO::kSelection, LO::kProjection, LO::kAggregation,
                   LO::kSort, LO::kTopN, LO::kDistinct, LO::kLimit, LO::kEmpty,
                   LO::kWindow, LO::kUnnest, LO::kSample)) {
    if (kids.size() != 1) {
      return bad("single-child logical operator");
    }
    if (kids[0] == group) {
      return bad("logical operator references its own group");
    }
    if (!valid(kids[0])) {
      return bad("single-child logical operator child out of range");
    }
    if (!same_rels(groups_[kids[0]], tgt)) {
      return bad("operator must preserve the group's relation set");
    }
    if (op == LO::kSelection && !HasPred(expr)) {
      return bad("selection must carry a predicate");
    }
    if (OneOf(op, LO::kProjection, LO::kAggregation) &&
        expr.target_list.empty()) {
      return bad("projection/aggregation needs a target list");
    }
    if (OneOf(op, LO::kSort, LO::kTopN) &&
        (expr.target_list.empty() ||
         expr.target_list.size() != expr.sort_ascending.size())) {
      return bad("sort needs one direction per key");
    }
    if (op == LO::kTopN && expr.limit_count == 0) {
      return bad("top-n needs a finite limit");
    }
  }
  constexpr size_t kNoNext = std::numeric_limits<size_t>::max();
  const auto link = [&](uint64_t h, size_t idx) {
    if (auto [it, ins] = tgt.expr_bucket_head.emplace(h, idx); !ins) {
      tgt.expr_bucket_next[idx] = it->second;
      it->second = idx;
    }
  };
  if (tgt.expr_bucket_next.size() != tgt.expressions.size()) {
    tgt.expr_bucket_head.clear();
    tgt.expr_bucket_next.assign(tgt.expressions.size(), kNoNext);
    for (size_t i = 0; i < tgt.expressions.size(); ++i) {
      link(ExprPrefixHash(tgt.expressions[i]), i);
    }
  }
  const uint64_t ph = ExprPrefixHash(expr);
  std::optional<std::string> fp;
  if (const auto head = tgt.expr_bucket_head.find(ph);
      head != tgt.expr_bucket_head.end()) {
    for (size_t i = head->second; i != kNoNext; i = tgt.expr_bucket_next[i]) {
      const auto& ex = tgt.expressions[i];
      if (ex.operation == op && ex.table == expr.table && ex.children == kids) {
        if (!fp) {
          fp = expr.Fingerprint();
        }
        if (ex.Fingerprint() == *fp) {
          return false;
        }
      }
    }
  }
  if (tgt.expressions.size() >= expression_cap_) {
    if (!degraded_) {
      LOG(WARN) << "Cascades memo group " << group
                << " reached expression cap (" << expression_cap_
                << "); dropping additional alternatives";
    }
    degraded_ = true;
    return false;
  }
  if (tgt.logical_properties_expression_count != tgt.expressions.size()) {
    tgt.logical_properties_expression_count.reset();
    tgt.logical_properties_stale = true;
  }
  for (GroupId c : kids) {
    if (c < groups_.size() && c != group &&
        !Has(groups_[c].logical_property_dependents, group)) {
      groups_[c].logical_property_dependents.push_back(group);
    }
  }
  const size_t new_idx = tgt.expressions.size();
  tgt.expressions.PushBack(std::move(expr));
  tgt.expr_bucket_next.push_back(kNoNext);
  link(ph, new_idx);
  ++revision_;
  touched_groups_.push_back(group);
  DeriveLogicalProperties(group);
  return true;
}
bool Memo::AddExpression(GroupId g, LE expr) {
  auto r = TryAddExpression(g, std::move(expr));
  if (!r.HasValue()) {
    LOG(WARN) << "Memo::AddExpression: " << r.GetStatus().GetMessage();
    return false;
  }
  return r.Value();
}
const Group& Memo::Get(GroupId g) const {
  if (g >= groups_.size()) {
    throw std::out_of_range("memo group out of range");
  }
  return groups_[g];
}
Group& Memo::Get(GroupId g) {
  if (g >= groups_.size()) {
    throw std::out_of_range("memo group out of range");
  }
  return groups_[g];
}
size_t Memo::ExpressionCount(GroupId g) const {
  return Get(g).expressions.size();
}
void Memo::Dump(std::ostream& out) const {
  for (const Group& g : groups_) {
    out << "group " << g.id << " relations={";
    for (size_t i = 0; i < g.relations.size(); ++i) {
      out << (i > 0 ? "," : "") << g.relations[i];
    }
    out << "}";
    if (!g.tag.empty()) {
      out << " tag=" << g.tag;
    }
    if (g.filter) {
      out << " filter=" << *g.filter;
    }
    out << " expressions=" << g.expressions.size() << "\n";
    for (const LE& e : g.expressions) {
      out << "  [" << e.Fingerprint() << "]\n";
    }
  }
}

bool IsStrictOnRelations(const Expr& e, const StrVec& relations) {
  return IsNullStrictWhere(
      e, [&](const Col& c) { return Has(relations, c.schema); }, false);
}
bool ExpressionRejectsNullsOnRelations(const Expr& e, const StrVec& relations) {
  return ExpressionRejectsNullsWhere(
      e, [&](const Col& c) { return Has(relations, c.schema); }, false);
}
bool ExpressionRejectsNullsOnColumn(const Expr& e, const std::string& name) {
  return ExpressionRejectsNullsWhere(
      e, [&](const Col& c) { return c.name == name || c.ToString() == name; },
      false);
}

namespace rule_detail {
namespace {

bool HasCanonicalStoredJoinPred(const Memo& m, GroupId l, GroupId r,
                                const LE& e) {
  const Expr stored = m.JoinConditionFor(m.Get(l), m.Get(r));
  return (!e.predicate || !*e.predicate)
             ? !stored
             : (stored && ExpressionIdentity(CanonicalizeConjuncts(
                              *e.predicate)) == ExpressionIdentity(stored));
}

void EmitBipartition(Memo& m, GroupId g, const StrVec& rels, uint64_t mask) {
  StrVec l, r;
  const auto lc = static_cast<size_t>(std::popcount(mask));
  l.reserve(lc);
  r.reserve(rels.size() - lc);
  for (size_t i = 0; i < rels.size(); ++i) {
    (((mask >> i) & 1U) != 0 ? l : r).push_back(rels[i]);
  }
  const GroupId lg = m.EnsureGroup(std::move(l));
  const GroupId rg_ = m.EnsureGroup(std::move(r));
  m.AddExpression(g, m.NewJoin(lg, rg_));
  m.AddExpression(g, m.NewJoin(rg_, lg));
}

bool IsBaseInnerJoinGroup(const Memo& m, GroupId g) {
  if (g >= m.GroupCount()) {
    return false;
  }
  const Group& grp = m.Get(g);
  if (!grp.tag.empty() || grp.branch_local || grp.expressions.empty()) {
    return false;
  }
  bool has_base_op = false;
  for (const LE& expr : grp.expressions) {
    if (expr.operation == LO::kScan ||
        (expr.operation == LO::kJoin && expr.join_type == 0) ||
        expr.operation == LO::kCrossJoin ||
        expr.operation == LO::kDerivedPlan || expr.operation == LO::kValues ||
        expr.operation == LO::kRecursiveCte) {
      has_base_op = true;
      continue;
    }
    if (expr.operation == LO::kSelection) {
      continue;
    }
    return false;
  }
  return has_base_op;
}

void EnumerateJoinGroup(Memo& m, GroupId g, const LE& e) {
  const StrVec rels = m.Get(g).relations;
  const size_t n = rels.size();
  if (e.join_type != 0 || n < 3 || n >= std::numeric_limits<uint64_t>::digits ||
      !m.Get(g).tag.empty() || m.Get(g).branch_local ||
      e.children.size() != 2 || !IsBaseInnerJoinGroup(m, e.children[0]) ||
      !IsBaseInnerJoinGroup(m, e.children[1]) ||
      !HasCanonicalStoredJoinPred(m, e.children[0], e.children[1], e) ||
      !m.ClaimJoinEnumeration(g)) {
    return;
  }
  const uint64_t within = m.Get(g).relation_mask;
  const bool connected = m.InducedSubgraphConnected(within);
  const bool cap = m.RelationCount() > 10 && n < m.RelationCount();
  const auto hit_cap = [&] { return cap && m.GroupCount() >= 256; };
  const auto commute = [&] {
    m.AddExpression(g, m.NewJoin(e.children[1], e.children[0]));
  };
  if (hit_cap() || (!connected && n > kMaxJoinEnumerationRelations)) {
    m.MarkJoinEnumerationDegraded();
    commute();
    return;
  }
  std::array<uint64_t, 64> gbit{};
  for (size_t i = 0; i < n; ++i) {
    gbit[i] = m.RelationMask({rels[i]});
  }
  const size_t max_pairs = n <= 8 ? 2048 : (n <= 12 ? 256 : 64);

  // Build local hyperedges (both binary edges from adjacency and n-ary
  // hyperedges from multi-relation conjuncts) for DPhyp enumeration.
  std::vector<HyperEdge> hyper_edges;
  for (size_t a = 0; a < n; ++a) {
    const uint64_t nb = m.NeighborBits(gbit[a], within);
    for (size_t b = a + 1; b < n; ++b) {
      if ((nb & gbit[b]) != 0) {
        hyper_edges.push_back(
            HyperEdge{.left = uint64_t{1} << a, .right = uint64_t{1} << b});
      }
    }
  }
  for (const uint64_t cm : m.ConjunctMasks()) {
    if (cm == 0 || (cm & within) != cm || std::popcount(cm) < 3) {
      continue;
    }
    uint64_t loc = 0;
    for (size_t i = 0; i < n; ++i) {
      if ((cm & gbit[i]) != 0) {
        loc |= uint64_t{1} << i;
      }
    }
    if (std::popcount(loc) >= 3) {
      const uint64_t first = loc & (~loc + 1);
      hyper_edges.push_back(HyperEdge{.left = first, .right = loc & ~first});
    }
  }

  if (!connected) {
    const bool prune = m.HasBinarySpanningGraph();
    const uint64_t lim = uint64_t{1} << n;
    size_t em = 0;
    bool hit_limit = false;
    for (uint64_t loc = 1; loc + 1 < lim; loc += 2) {
      if (em >= 2048 || hit_cap()) {
        hit_limit = true;
        break;
      }
      uint64_t lg = 0;
      for (size_t i = 0; i < n; ++i) {
        if (((loc >> i) & 1U) != 0) {
          lg |= gbit[i];
        }
      }
      if (!prune || m.CutConnected(lg, within)) {
        EmitBipartition(m, g, rels, loc);
        ++em;
      }
    }
    if (hit_limit) {
      m.MarkJoinEnumerationDegraded();
    }
    commute();
    return;
  }

  // Project global Memo conflict rules (TES/SES for outer/semi/anti joins)
  // onto this group's local bit coordinates 0..n-1.
  std::vector<ConflictRule> local_conflicts;
  for (const ConflictRule& cr : m.ConflictRules()) {
    uint64_t lfrom = 0;
    uint64_t lto = 0;
    for (size_t i = 0; i < n; ++i) {
      if ((cr.from & gbit[i]) != 0) {
        lfrom |= uint64_t{1} << i;
      }
      if ((cr.to & gbit[i]) != 0) {
        lto |= uint64_t{1} << i;
      }
    }
    if (lfrom != 0 && lto != 0) {
      local_conflicts.push_back(ConflictRule{.from = lfrom, .to = lto});
    }
  }

  const bool complete = ::tinylamb::cascades::EnumerateHypergraphPairs(
      n, hyper_edges, local_conflicts, max_pairs,
      [&](uint64_t s1, uint64_t /*s2*/) {
        if (hit_cap()) {
          return false;
        }
        EmitBipartition(m, g, rels, s1);
        return true;
      });
  if (!complete) {
    m.MarkJoinEnumerationDegraded();
    // Phase 5A: seed Memo with bottom-up DPhyp / GOO join tree when exhaustive
    // bipartition hits the cap so large join graphs still get a good plan.
    join_order::HyperGraph hg;
    hg.num_relations = n;
    hg.base_rows.assign(n, 1000.0);
    for (const HyperEdge& he : hyper_edges) {
      join_order::HyperEdge je;
      je.left = he.left;
      je.right = he.right;
      je.kind = JoinKind::kInner;
      for (const ConflictRule& cr : local_conflicts) {
        je.rules.push_back(
            join_order::ConflictRule{.trigger = cr.from, .required = cr.to});
      }
      hg.edges.push_back(std::move(je));
    }
    join_order::DpHypSolver solver(hg, /*max_pairs=*/4096);
    if (auto res = solver.Solve();
        res.root && res.root->left && res.root->right) {
      auto emit_tree = [&](const auto& self,
                           const std::shared_ptr<join_order::DpJoinNode>& node,
                           GroupId target_g) -> void {
        if (!node || !node->left || !node->right) {
          return;
        }
        StrVec lrels;
        StrVec rrels;
        for (size_t i = 0; i < n; ++i) {
          if (((node->left->rels >> i) & 1U) != 0) {
            lrels.push_back(rels[i]);
          } else if (((node->right->rels >> i) & 1U) != 0) {
            rrels.push_back(rels[i]);
          }
        }
        if (lrels.empty() || rrels.empty()) {
          return;
        }
        const GroupId lg = m.EnsureGroup(std::move(lrels));
        const GroupId rg_ = m.EnsureGroup(std::move(rrels));
        m.AddExpression(target_g, m.NewJoin(lg, rg_));
        m.AddExpression(target_g, m.NewJoin(rg_, lg));
        self(self, node->left, lg);
        self(self, node->right, rg_);
      };
      emit_tree(emit_tree, res.root, g);
    }
  }
  commute();
}

std::optional<size_t> TryNonNegInt64Const(const Expr& e) {
  if (!IsConst(e) || ContainsParameterSlot(e)) {
    return std::nullopt;
  }
  const Value& v = ValOf(e);
  return (!v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned() &&
          v.value.int_value >= 0)
             ? std::optional(static_cast<size_t>(v.value.int_value))
             : std::nullopt;
}

std::string WindowSpecSig(const WindowFunctionCallExpression& call) {
  std::string sig = std::to_string(call.partition_by.size()) + ":";
  for (const Expr& k : call.partition_by) {
    AppendLen(sig, ExprText(k), '/');
    sig.push_back(';');
  }
  sig += std::to_string(call.order_by.size()) + ":";
  for (const auto& t : call.order_by) {
    AppendLen(sig, ExprText(t.expression), '/');
    sig += t.ascending ? "/a1/n" : "/a0/n";
    sig += !t.nulls_first ? "d;" : (*t.nulls_first ? "1;" : "0;");
  }
  sig += (call.has_frame ? "frame:1:" : "frame:0:") +
         std::to_string(static_cast<int>(call.frame_unit)) + ":";
  for (const auto* b : {&call.frame_start, &call.frame_end}) {
    sig += std::to_string(static_cast<int>(b->type)) + "/";
    AppendLen(sig, ExprText(b->offset), '/');
    sig.push_back(';');
  }
  return sig + std::to_string(static_cast<int>(call.exclusion)) + ":";
}

bool WindowStableUnderTrunc(const WindowFunctionCallExpression& call) {
  const std::string fn = AsciiToUpper(call.function);
  if (OneOf(std::string_view(fn), "ROW_NUMBER", "RANK", "DENSE_RANK", "LAG")) {
    return true;
  }
  if (OneOf(std::string_view(fn), "NTILE", "PERCENT_RANK", "CUME_DIST", "LEAD",
            "PERCENTILE_CONT", "PERCENTILE_DISC") ||
      !call.has_frame || call.frame_unit != WindowFrameUnit::kRows) {
    return false;
  }
  const auto ok = [](const WindowFrameBound& b) {
    return OneOf(b.type, WindowFrameBoundType::kUnboundedPreceding,
                 WindowFrameBoundType::kCurrentRow) ||
           (b.type == WindowFrameBoundType::kOffsetPreceding &&
            TryNonNegInt64Const(b.offset).has_value());
  };
  return ok(call.frame_start) && ok(call.frame_end);
}

struct WinGate {
  std::string spec, identity;
  size_t order_terms{0};
  bool stable{true};
};

std::optional<WinGate> WindowPrefixGate(const LE& win) {
  if (win.children.size() != 1 || win.target_list.empty()) {
    return std::nullopt;
  }
  WinGate gate;
  for (const NE& t : win.target_list) {
    if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
      return std::nullopt;
    }
    const auto& call = t.expression->AsWindowFunctionCallExpression();
    const std::string spec = WindowSpecSig(call);
    if (gate.spec.empty()) {
      gate.spec = spec;
      gate.order_terms = call.order_by.size();
    } else if (gate.spec != spec) {
      return std::nullopt;
    }
    AppendLen(gate.identity, t.name, '/');
    gate.identity.push_back('/');
    AppendLen(gate.identity, ExpressionIdentity(t.expression), '/');
    gate.identity += call.respect_nulls ? ";/R" : ";/r";
    gate.identity += call.ignore_nulls ? "/I" : "/i";
    gate.stable = gate.stable && WindowStableUnderTrunc(call);
  }
  return gate;
}

std::string WindowNodeIdentity(const LE& w) {
  std::string out = "out:";
  AppendInteger(out, w.output_schema.ColumnCount());
  for (size_t i = 0; i < w.output_schema.ColumnCount(); ++i) {
    const auto& c = w.output_schema.GetColumn(i);
    AppendLen(out,
              c.Name().ToString() + ':' +
                  std::to_string(static_cast<int>(c.Type())) + ':' +
                  std::to_string(static_cast<int>(c.GetConstraint().ctype)) +
                  ':' + (c.IsNotNull() ? "1" : "0"),
              '/');
  }
  out += ":pb:";
  AppendInteger(out, w.partition_by.size());
  for (const Expr& k : w.partition_by) {
    AppendLen(out, k ? ExpressionIdentity(k) : std::string("<null>"), '/');
  }
  return out;
}

bool ReachableChildHasWindow(const Memo& m, GroupId start) {
  std::vector<char> seen(m.GroupCount(), 0);
  std::vector<GroupId> pending{start};
  for (size_t visited = 0; !pending.empty();) {
    const GroupId cur = pending.back();
    pending.pop_back();
    if (cur >= seen.size() || seen[cur] != 0) {
      continue;
    }
    seen[cur] = 1;
    if (++visited > 4096) {
      return true;
    }
    for (const LE& e : m.Get(cur).expressions) {
      if (e.operation == LO::kWindow) {
        return true;
      }
      pending.insert(pending.end(), e.children.begin(), e.children.end());
    }
  }
  return false;
}

bool SortDeliversWindowSpec(const LE& sort,
                            const WindowFunctionCallExpression& call) {
  const size_t np = call.partition_by.size();
  if (sort.target_list.size() != sort.sort_ascending.size() ||
      sort.target_list.size() != np + call.order_by.size()) {
    return false;
  }
  for (size_t i = 0; i < np; ++i) {
    if (!sort.target_list[i].expression ||
        sort.target_list[i].expression->ToString() !=
            ExprText(call.partition_by[i])) {
      return false;
    }
  }
  for (size_t j = 0; j < call.order_by.size(); ++j) {
    const auto& t = call.order_by[j];
    const size_t i = np + j;
    if (!t.expression || !sort.target_list[i].expression ||
        t.expression->ToString() !=
            sort.target_list[i].expression->ToString() ||
        t.ascending != sort.sort_ascending[i] ||
        t.nulls_first.value_or(t.ascending) !=
            NullsAt(sort.sort_nulls_first, i)
                .value_or(sort.sort_ascending[i])) {
      return false;
    }
  }
  return true;
}

constexpr bool IsIdempotentAgg(AT t) noexcept {
  return OneOf(t, AT::kMin, AT::kMax, AT::kLogicalAnd, AT::kLogicalOr,
               AT::kBitAnd, AT::kBitOr);
}

Expr SubstUnmatchedAggs(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return e;
  }
  if (e->Type() == TT::kAggregateExp) {
    return e->AsAggregateExpression().GetType() == AT::kCount
               ? ConstantValueExp(Value(int64_t{0}))
               : ColumnValueExp(Col("__unmatched_having__", "val"));
  }
  auto kids = ExpressionChildren(e);
  if (kids.empty()) {
    return e;
  }
  for (Expr& ch : kids) {
    ch = SubstUnmatchedAggs(ch);
  }
  Expr rb = WithExpressionChildren(e, std::move(kids));
  if (rb && rb->Type() == TT::kBinaryExp) {
    const auto& b = rb->AsBinaryExpression();
    if (IsConst(b.Left()) && IsConst(b.Right()) &&
        !ContainsParameterSlot(b.Left()) && !ContainsParameterSlot(b.Right())) {
      const Value& lv = ValOf(b.Left());
      const Value& rv = ValOf(b.Right());
      if (!lv.IsNull() && !rv.IsNull() && lv.type == VT::kInt64 &&
          rv.type == VT::kInt64) {
        if (const auto ev = TryEvaluateBinary(b.Op(), lv, rv); ev.HasValue()) {
          return ConstantValueExp(ev.Value());
        }
      }
    }
  }
  return rb;
}

bool PlannerCmpCompat(const Memo& m, const Col& col, const Value& v) {
  const auto ct = ResolveMemoColumnType(m, col);
  if (OneOf(v.type, VT::kStruct, VT::kArray) ||
      (ct && OneOf(*ct, VT::kStruct, VT::kArray))) {
    return false;
  }
  if (!ct) {
    return m.GetTableSchemas().empty();
  }
  if (v.IsNull()) {
    return true;
  }
  const Column* c = LookupMemoCol(m, col);
  if (*ct == v.type) {
    if (*ct == VT::kVarChar && c != nullptr && c->GetCollation() != 0 &&
        v.Collation() != 0 && c->GetCollation() != v.Collation()) {
      return false;
    }
    return true;
  }
  return OneOf(*ct, VT::kInt64, VT::kDouble, VT::kNumeric) &&
         OneOf(v.type, VT::kInt64, VT::kDouble, VT::kNumeric);
}

bool SchemaFreeSafe(const Memo& m,
                    const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e || ContainsParameterSlot(e)) {
    return false;
  }
  switch (e->Type()) {
    case TT::kConstantValue:
    case TT::kColumnValue:
      return true;
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      return OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull) &&
             SchemaFreeSafe(m, u.Child());
    }
    case TT::kInExp: {
      const auto& in = e->AsInExpression();
      if (!IsCol(in.child_) && !IsConst(in.child_)) {
        return false;
      }
      return SchemaFreeSafe(m, in.child_) &&
             rg::all_of(in.list_, [&](const Expr& it) {
               if (!SchemaFreeSafe(m, it)) {
                 return false;
               }
               if (IsCol(in.child_) && IsConst(it)) {
                 return PlannerCmpCompat(m, ColOf(in.child_), ValOf(it));
               }
               if (IsConst(in.child_) && IsCol(it)) {
                 return PlannerCmpCompat(m, ColOf(it), ValOf(in.child_));
               }
               if (IsCol(in.child_) && IsCol(it)) {
                 const auto lt = ResolveMemoColumnType(m, ColOf(in.child_));
                 const auto rt = ResolveMemoColumnType(m, ColOf(it));
                 if ((!lt || !rt) && !m.GetTableSchemas().empty()) {
                   return false;
                 }
                 return (!lt || *lt != VT::kStruct) &&
                        (!rt || *rt != VT::kStruct) &&
                        !ColumnsProvenDifferentType(m, ColOf(in.child_),
                                                    ColOf(it));
               }
               return IsConst(in.child_) && IsConst(it) &&
                      TryEvaluateBinary(BO::kEquals, ValOf(in.child_),
                                        ValOf(it))
                          .HasValue();
             });
    }
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      if (OneOf(b.Op(), BO::kAnd, BO::kOr, BO::kXor)) {
        return SchemaFreeSafe(m, b.Left()) && SchemaFreeSafe(m, b.Right());
      }
      if (!IsAnyCmp(b.Op()) || !SchemaFreeSafe(m, b.Left()) ||
          !SchemaFreeSafe(m, b.Right())) {
        return false;
      }
      if (IsConst(b.Left()) && IsConst(b.Right())) {
        return ExpressionCannotThrowForPlanner(e);
      }
      if (IsCol(b.Left()) && IsCol(b.Right())) {
        const auto lt = ResolveMemoColumnType(m, ColOf(b.Left()));
        const auto rt = ResolveMemoColumnType(m, ColOf(b.Right()));
        if ((!lt || !rt) && !m.GetTableSchemas().empty()) {
          return false;
        }
        const auto is_t = [](std::optional<VT> x, VT t) {
          return x && *x == t;
        };
        return !is_t(lt, VT::kStruct) && !is_t(rt, VT::kStruct) &&
               !(IsRangeCmp(b.Op()) &&
                 (is_t(lt, VT::kArray) || is_t(rt, VT::kArray))) &&
               !ColumnsProvenDifferentType(m, ColOf(b.Left()),
                                           ColOf(b.Right()));
      }
      if (IsCol(b.Left()) && IsConst(b.Right())) {
        return PlannerCmpCompat(m, ColOf(b.Left()), ValOf(b.Right()));
      }
      if (IsCol(b.Right()) && IsConst(b.Left())) {
        return PlannerCmpCompat(m, ColOf(b.Right()), ValOf(b.Left()));
      }
      return false;
    }
    default:
      return false;
  }
}

void WalkAggScope(const Expr& e,  // NOLINT(misc-no-recursion)
                  std::vector<const AggregateExpression*>* aggs,
                  std::vector<Col>* cols, bool* ok) {
  if (!e || !*ok) {
    return;
  }
  if (OneOf(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
    *ok = false;
    return;
  }
  if (e->Type() == TT::kAggregateExp) {
    if (aggs != nullptr) {
      aggs->push_back(&e->AsAggregateExpression());
    }
    return;
  }
  if (cols != nullptr && e->Type() == TT::kColumnValue) {
    cols->push_back(ColOf(e));
    return;
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    WalkAggScope(ch, aggs, cols, ok);
  }
}

}  // namespace

bool IsMultiplicityInsensitiveAggregate(const AggregateExpression& a) {
  return !a.NeedsGroupContext() && a.InnerGroupBy().empty() &&
         (IsIdempotentAgg(a.GetType()) ||
          (a.Distinct() && a.Child() != nullptr &&
           OneOf(a.GetType(), AT::kCount, AT::kSum, AT::kAvg)));
}
Expr StripRedundantDistinctInExpr(const Expr& e,  // NOLINT(misc-no-recursion)
                                  bool* changed) {
  if (!e || OneOf(e->Type(), TT::kWindowFunctionExp, TT::kQueryExp)) {
    return e;
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& a = e->AsAggregateExpression();
    if (a.Distinct() && !a.NeedsGroupContext() &&
        IsIdempotentAgg(a.GetType())) {
      *changed = true;
      return CloneAggregate(a, false);
    }
    return e;
  }
  auto kids = ExpressionChildren(e);
  bool cc = false;
  for (Expr& ch : kids) {
    ch = StripRedundantDistinctInExpr(ch, &cc);
  }
  if (!cc) {
    return e;
  }
  *changed = true;
  return WithExpressionChildren(e, std::move(kids));
}
void CollectAggregatesAndValidate(const Expr& e,
                                  std::vector<const AggregateExpression*>* out,
                                  bool* ok) {
  WalkAggScope(e, out, nullptr, ok);
}
void CollectNonAggregateColumns(const Expr& e, std::vector<Col>* cols,
                                bool* ok) {
  WalkAggScope(e, nullptr, cols, ok);
}
OptExpr ResolveHavingThroughOutputs(const Expr& e,
                                    const std::vector<NE>& outputs) {
  return RewriteThroughOutputsImpl(e, outputs, /*for_having=*/true);
}
bool HavingConjunctRejectsUnmatchedGroup(const Expr& resolved) {
  const Expr probe = resolved ? SubstUnmatchedAggs(resolved) : nullptr;
  if (!probe || ContainsParameterSlot(probe)) {
    return false;
  }
  return probe->Type() == TT::kConstantValue
             ? (ValOf(probe).IsNull() || !ValOf(probe).Truthy())
             : ExpressionRejectsNullsOnRelations(probe,
                                                 {"__unmatched_having__"});
}
std::optional<VT> ResolveMemoColumnType(const Memo& m, const Col& col) {
  const Column* c = col.name == "*" ? nullptr : LookupMemoCol(m, col);
  return c != nullptr ? std::optional(c->Type()) : std::nullopt;
}
bool IsPureImmutableExpr(const Expr& e) {  // NOLINT(misc-no-recursion)
  return e &&
         !OneOf(e->Type(), TT::kQueryExp, TT::kAggregateExp,
                TT::kWindowFunctionExp, TT::kLambdaExp) &&
         (e->Type() != TT::kFunctionCallExp ||
          GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) ==
              Volatility::kImmutable) &&
         rg::all_of(ExpressionChildren(e), IsPureImmutableExpr);
}
bool SafePlannerExpression(const Memo& m, const Expr& e) {
  return IsPureImmutableExpr(e) &&
         (ExpressionCannotThrowForPlanner(e) || SchemaFreeSafe(m, e));
}
bool GroupSubtreeHasVolatileOrSample(const Memo& m, GroupId root) {
  std::vector<GroupId> stack{root};
  std::vector<uint8_t> seen(m.GroupCount(), 0);
  while (!stack.empty()) {
    const GroupId cur = stack.back();
    stack.pop_back();
    if (cur >= m.GroupCount() || seen[cur] != 0) {
      continue;
    }
    seen[cur] = 1;
    const Group& grp = m.Get(cur);
    if (grp.sample_barrier ||
        (grp.filter && ContainsVolatileCall(grp.filter))) {
      return true;
    }
    for (const LE& ce : grp.expressions) {
      if (OneOf(ce.operation, LO::kSample, LO::kLimit, LO::kApply) ||
          (ce.operation == LO::kTopN && !ce.with_ties) ||
          (ce.operation == LO::kDerivedPlan &&
           (!ce.derived_plan ||
            ce.derived_plan->NodeKind() != PlanKind::kValues)) ||
          (HasPred(ce) && ContainsVolatileCall(*ce.predicate)) ||
          (ce.sample_size && ContainsVolatileCall(ce.sample_size)) ||
          (ce.sample_seed && *ce.sample_seed &&
           ContainsVolatileCall(*ce.sample_seed)) ||
          rg::any_of(ce.target_list,
                     [](const NE& t) {
                       return t.expression &&
                              ContainsVolatileCall(t.expression);
                     }) ||
          rg::any_of(ce.partition_by, ContainsVolatileCall) ||
          rg::any_of(ce.grouping_sets, ContainsVolatileCall)) {
        return true;
      }
      for (GroupId ch : ce.children) {
        stack.push_back(ch);
      }
    }
  }
  return false;
}

}  // namespace rule_detail

namespace {

enum class ConstTruth : uint8_t { kNotConst, kTrue, kFalseOrNull };
ConstTruth EvalConstPred(const OptExpr& p) {
  if (!p || !IsConst(*p) || ContainsParameterSlot(*p)) {
    return ConstTruth::kNotConst;
  }
  return (!ValOf(*p).IsNull() && ValOf(*p).Truthy()) ? ConstTruth::kTrue
                                                     : ConstTruth::kFalseOrNull;
}
bool EnvEnabled(const char* name) {
  const char* v = ::tinylamb::platform::GetEnv(name);
  return v != nullptr && v[0] != '\0' && v[0] != '0';
}
bool TouchesOnlyTwo(const Expr& p, const StrVec& a, const StrVec& b) {
  return rg::all_of(p->TouchedColumns(), [&](const Col& c) {
    return Has(a, c.schema) || Has(b, c.schema);
  });
}
bool MatchesGroupKey(const Expr& k, const Expr& p) {
  if (!k || !p) {
    return false;
  }
  if (IsCol(k) && IsCol(p)) {
    const Col& kc = ColOf(k);
    const Col& pc = ColOf(p);
    return kc == pc ||
           ((kc.schema.empty() || pc.schema.empty()) && kc.name == pc.name);
  }
  return k.get() == p.get() || k->ToString() == p->ToString();
}
std::vector<Col> ExtractCols(const std::vector<Expr>& exprs) {
  std::vector<Col> out;
  for (const Expr& e : exprs) {
    if (IsCol(e)) {
      out.push_back(ColOf(e));
    }
  }
  return out;
}
bool HasColRef(const std::vector<Col>& cols, const Col& tgt) {
  return rg::any_of(cols, [&](const Col& c) { return SameColRef(tgt, c); });
}
LE MakeUnary(LO op, GroupId c) { return {.operation = op, .children = {c}}; }
LE MakeSel(GroupId c, Expr p, std::vector<NE> tl = {}, Schema sc = {}) {
  return MakeLE(LO::kSelection, {c}, std::move(p), std::move(tl),
                std::move(sc));
}
LE MakeProj(GroupId c, std::vector<NE> tl, Schema sc = {}) {
  return MakeLE(LO::kProjection, {c}, {}, std::move(tl), std::move(sc));
}
LE MakeLimit(GroupId c, size_t count, size_t offset = 0) {
  return {.operation = LO::kLimit,
          .children = {c},
          .limit_count = count,
          .limit_offset = offset};
}
LE MakeTopN(GroupId c, const LE& src, size_t count, size_t offset, bool ties,
            size_t prior = 0, Schema sc = {},
            std::optional<std::vector<NE>> keys = std::nullopt) {
  return {.operation = LO::kTopN,
          .children = {c},
          .target_list = std::move(keys).value_or(src.target_list),
          .sort_ascending = src.sort_ascending,
          .sort_nulls_first = src.sort_nulls_first,
          .limit_count = count,
          .limit_offset = offset,
          .prior_limit_offset = prior,
          .with_ties = ties,
          .output_schema = std::move(sc)};
}
void AddEmptyForGroup(Memo& m, GroupId g) {
  if (const GroupId base = m.EnsureGroup(m.Get(g).relations); base != g) {
    m.AddExpression(g, MakeUnary(LO::kEmpty, base));
  }
}

using Bld = RuleBuilder;

void AppendOrderSig(const std::vector<NE>& targets,
                    const std::vector<bool>& asc,
                    const std::vector<std::optional<bool>>& nfs,
                    std::string* out) {
  for (size_t j = 0; j < targets.size(); ++j) {
    AppendLen(*out, targets[j].expression->ToString());
    out->push_back(asc[j] ? '+' : '-');
    const auto nf = NullsAt(nfs, j);
    out->push_back(nf ? (*nf ? '1' : '0') : '?');
  }
}

Schema ResolveGroupSchema(const Memo& m, GroupId c) {
  const auto& ex = m.Get(c).expressions;
  const auto it = rg::find_if(
      ex, [](const LE& x) { return x.output_schema.ColumnCount() != 0; });
  Schema s = it != ex.end() ? it->output_schema : Schema();
  const StrVec& rels = m.Get(c).relations;
  if (s.ColumnCount() == 0 && rels.size() == 1) {
    if (const auto si = m.GetTableSchemas().find(rels[0]);
        si != m.GetTableSchemas().end()) {
      s = si->second;
    }
  }
  if (rels.size() != 1) {
    return s;
  }
  std::vector<Column> cols;
  cols.reserve(s.ColumnCount());
  for (size_t i = 0; i < s.ColumnCount(); ++i) {
    Column col = s.GetColumn(i);
    col.Name() = Col(rels[0], col.Name().name);
    cols.push_back(std::move(col));
  }
  return {"", std::move(cols)};
}

void AddJoinAssociativity(const Bindings& b, Memo& m, GroupId g, const LE& e,
                          const char* la, const char* ra, const char* ob_name,
                          bool left_outer) {
  const Group& gg = m.Get(g);
  if (e.join_type != 0 || e.children.size() != 2 || !gg.tag.empty() ||
      gg.branch_local || m.JoinEnumerationClaimed(g) ||
      !HasCanonicalStoredJoinPred(m, e.children[0], e.children[1], e)) {
    return;
  }
  const GroupId a_id = b.at(la);
  const GroupId c_id = b.at(ra);
  const Group& a = m.Get(a_id);
  const Group& c = m.Get(c_id);
  const GroupId ob = b.at(ob_name);
  const Group& ob_g = m.Get(ob);
  const GroupId ig_id = e.children[left_outer ? 0 : 1];
  const Group& ig = m.Get(ig_id);
  if (!a.tag.empty() || !c.tag.empty() || !ob_g.tag.empty() ||
      !ig.tag.empty() || a.branch_local || c.branch_local ||
      ob_g.branch_local || ig.branch_local) {
    return;
  }
  const GroupId exp_l = left_outer ? ob : c_id;
  const GroupId exp_r = left_outer ? a_id : ob;
  const bool inner_ok = rg::any_of(ig.expressions, [&](const LE& ie) {
    return ie.operation == LO::kJoin && ie.join_type == 0 &&
           ie.children.size() == 2 && ie.children[0] == exp_l &&
           ie.children[1] == exp_r &&
           HasCanonicalStoredJoinPred(m, exp_l, exp_r, ie);
  });
  if (!inner_ok) {
    return;
  }
  if (m.JoinGraphConnected()) {
    const uint64_t mask = a.relation_mask | c.relation_mask;
    if (mask != 0 && !m.InducedSubgraphConnected(mask)) {
      return;
    }
  }
  const GroupId inner = m.EnsureGroup(UnionRels(a.relations, c.relations));
  m.AddExpression(g, left_outer ? m.NewJoin(ob, inner) : m.NewJoin(inner, ob));
}

template <bool kLeft>
void RuleJoinAssoc(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  AddJoinAssociativity(b, m, g, e, kLeft ? "lr" : "left",
                       kLeft ? "right" : "rl", kLeft ? "ll" : "rr", kLeft);
}

template <bool kOrdered>
void RuleLimitPrefixWindow(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  size_t prefix = 0;
  if (e.with_ties || e.limit_count == 0 ||
      __builtin_add_overflow(e.limit_count, e.limit_offset, &prefix)) {
    return;
  }
  const GroupId sg = kOrdered ? b.at("sort") : kInvalidGroup;
  const GroupId wg = b.at("window");
  if (wg == g || m.Get(wg).tag.starts_with("window-prefix-window:") ||
      (kOrdered &&
       (sg == g || m.Get(sg).tag.starts_with("window-prefix-limit:")))) {
    return;
  }
  const Bld bld{m, g};
  for (const LE& win : m.Get(wg).expressions) {
    if (win.operation != LO::kWindow || win.children.size() != 1) {
      continue;
    }
    const GroupId in = win.children[0];
    if (kOrdered ? (in != sg) : (in == g)) {
      continue;
    }
    const auto gate = WindowPrefixGate(win);
    if (!gate || !gate->stable || (gate->order_terms == 0) == kOrdered ||
        (!kOrdered && m.Get(in).tag.starts_with("window-prefix-limit:")) ||
        ReachableChildHasWindow(m, in)) {
      continue;
    }
    const LE* sn = nullptr;
    if constexpr (kOrdered) {
      const auto rit = rg::find_if(
          win.target_list, [](const NE& t) { return t.expression != nullptr; });
      if (rit == win.target_list.end()) {
        continue;
      }
      const auto& ref = rit->expression->AsWindowFunctionCallExpression();
      const auto& sexprs = m.Get(sg).expressions;
      const auto sit = rg::find_if(sexprs, [&](const LE& s) {
        return s.operation == LO::kSort && s.children.size() == 1 &&
               s.children[0] != g && SortDeliversWindowSpec(s, ref);
      });
      if (sit == sexprs.end()) {
        continue;
      }
      sn = &*sit;
    }
    std::string sig = (kOrdered ? GroupIdsTag({wg, sg}) : GroupIdsTag({in})) +
                      gate->spec + gate->identity + WindowNodeIdentity(win);
    if constexpr (kOrdered) {
      AppendLen(sig, win.Fingerprint(), '/');
      AppendLen(sig, sn->Fingerprint(), '/');
    }
    sig += std::to_string(e.limit_count) + ':' + std::to_string(e.limit_offset);
    const GroupId extra = kOrdered ? sg : in;
    const StrVec& rels = m.Get(kOrdered ? wg : in).relations;
    LE inner = MakeLimit(in, prefix);
    if constexpr (kOrdered) {
      inner = MakeTopN(sn->children[0], *sn, prefix, 0, false);
    }
    const GroupId lim = bld.Derive(rels, "window-prefix-limit:" + sig,
                                   std::move(inner), {extra, wg});
    const GroupId wnd = bld.Derive(rels, "window-prefix-window:" + sig,
                                   LE{.operation = LO::kWindow,
                                      .children = {lim},
                                      .target_list = win.target_list,
                                      .output_schema = win.output_schema,
                                      .partition_by = win.partition_by},
                                   {wg, extra, lim});
    bld.Emit(MakeLimit(wnd, e.limit_count, e.limit_offset));
  }
}

template <LO kOuterOp, bool kCheckSafe>
void RuleSemiLeftRotate(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != kOuterOp || e.children.size() != 2 ||
      (kOuterOp == LO::kJoin && e.join_type != 0)) {
    return;
  }
  const GroupId in_id =
      b.at(kOuterOp == LO::kJoin ? "semi_child" : "inner_semi");
  const GroupId t_id = b.at("t");
  const char* pfx =
      kOuterOp == LO::kJoin ? "semi_inner_reorder_rt:" : "semi_comm_rt:";
  const Bld bld{m, g};
  const std::vector<LE> semi_cands = m.Get(in_id).expressions;
  for (const LE& semi : semi_cands) {
    if (semi.operation != LO::kSemiJoin || semi.children.size() != 2 ||
        (kCheckSafe && semi.predicate && *semi.predicate &&
         !SafePlannerExpression(m, *semi.predicate))) {
      continue;
    }
    const GroupId r = semi.children[0], s = semi.children[1];
    const auto& rr = m.Get(r).relations;
    const auto& tr = m.Get(t_id).relations;
    if (e.predicate && *e.predicate && !TouchesOnlyTwo(*e.predicate, rr, tr)) {
      continue;
    }
    const GroupId rt = bld.DeriveBin(UnionRels(rr, tr), pfx, kOuterOp, r, t_id,
                                     e.predicate, {r, t_id});
    bld.Emit(MakeBin(LO::kSemiJoin, rt, s, semi.predicate, e.target_list,
                     e.output_schema));
  }
}

void RulePushFilterPastSetop(const Bindings& b, Memo& m, GroupId g,
                             const LE& e) {
  // Check purity up front; error-safety is verified per branch after positional
  // remapping so unqualified union output columns (ambiguous across branches in
  // table_schemas_) resolve to their concrete branch column types.
  if (!HasPred(e) || !IsPureImmutableExpr(*e.predicate)) {
    return;
  }
  auto br_outs = [&](const Group& br) -> std::optional<std::vector<NE>> {
    if (auto bo = BranchOutputColumns(m, br)) {
      return bo;
    }
    if (br.relations.size() == 1) {
      if (const Schema* s = FindSchemaByKeyOrName(m, br.relations[0])) {
        std::vector<NE> cols;
        cols.reserve(s->ColumnCount());
        for (size_t i = 0; i < s->ColumnCount(); ++i) {
          Col cn = s->GetColumn(i).Name();
          if (cn.schema.empty()) {
            cn.schema = br.relations[0];
          }
          cols.emplace_back(cn.name, ColumnValueExp(cn));
        }
        return cols;
      }
    }
    return std::nullopt;
  };
  auto resolves = [&](const Group& br, const Col& col) {
    auto has_col = [&](const std::string& rel) {
      const Schema* s = FindSchemaByKeyOrName(m, rel);
      return s && s->Offset(Col("", col.name)) >= 0;
    };
    return !col.schema.empty()
               ? (Has(br.relations, col.schema) && has_col(col.schema))
               : (!m.GetTableSchemas().empty() &&
                  rg::count_if(br.relations, has_col) == 1);
  };
  const auto touched = (*e.predicate)->TouchedColumns();
  const Bld bld{m, g};
  const std::vector<LE> setop_cands = m.Get(b.at("input")).expressions;
  for (const LE& setop : setop_cands) {
    if (!IsSetOp(setop.operation) || setop.children.empty()) {
      continue;
    }
    auto names = UnionOutputColumnNames(m, setop);
    if (!names) {
      if (const auto b0 = br_outs(m.Get(setop.children.front()))) {
        names.emplace();
        for (const auto& t : *b0) {
          names->push_back(t.name);
        }
      }
    }
    const bool pos = names && rg::all_of(setop.children, [&](GroupId cid) {
                       const auto bo = br_outs(m.Get(cid));
                       return bo && bo->size() == names->size();
                     });
    std::vector<Expr> bpreds;
    bpreds.reserve(setop.children.size());
    for (GroupId c : setop.children) {
      if (pos && names.has_value()) {
        const auto bo = br_outs(m.Get(c));
        auto rm = bo ? RemapUnionExprToBranch(*e.predicate, *names, *bo, false)
                     : std::nullopt;
        if (!rm || !SafePlannerExpression(m, *rm)) {
          break;
        }
        bpreds.push_back(std::move(*rm));
      } else {
        const Group& cg = m.Get(c);
        if (!SafePlannerExpression(m, *e.predicate) ||
            !rg::all_of(touched,
                        [&](const Col& x) { return resolves(cg, x); })) {
          break;
        }
        bpreds.push_back(*e.predicate);
      }
    }
    if (bpreds.size() != setop.children.size()) {
      continue;
    }
    std::vector<GroupId> kids;
    for (size_t i = 0; i < setop.children.size(); ++i) {
      const GroupId c = setop.children[i];
      const GroupId f = m.EnsureDerivedGroup(
          m.Get(c).relations, "setop-filter:" + std::to_string(c) + ":" +
                                  ExpressionIdentity(bpreds[i]));
      if (f == c || f == g) {
        return;
      }
      m.Get(f).branch_local = true;
      m.AddExpression(f, MakeSel(c, bpreds[i]));
      kids.push_back(f);
    }
    bld.Emit(WithKids(setop, std::move(kids)));
  }
}

void RulePushProjThroughUnion(const Bindings& b, Memo& m, GroupId g,
                              const LE& e) {
  const Bld bld{m, g};
  ForEachOp(m, b.at("input"), LO::kUnionAll, 0, [&](const LE& setop) {
    if (setop.children.empty()) {
      return;
    }
    const auto names = UnionOutputColumnNames(m, setop);
    std::vector<GroupId> kids;
    for (GroupId c : setop.children) {
      auto tl = e.target_list;
      if (names) {
        const auto bo = BranchOutputColumns(m, m.Get(c));
        if (!bo || bo->size() != names->size()) {
          return;
        }
        for (NE& t : tl) {
          auto rm = RemapUnionExprToBranch(t.expression, *names, *bo, false);
          if (!rm) {
            return;
          }
          t.expression = std::move(*rm);
        }
      }
      const std::string tag = "setop-projection:" + std::to_string(c) + ":" +
                              TargetListFingerprint(tl);
      const GroupId p =
          bld.Derive(m.Get(c).relations, tag, MakeProj(c, std::move(tl)), {c});
      if (p == kInvalidGroup) {
        return;
      }
      kids.push_back(p);
    }
    LE out = WithKids(setop, std::move(kids));
    out.output_schema = e.output_schema;
    bld.Emit(std::move(out));
  });
}

void RulePushProjThroughJoin(const Bindings& b, Memo& m, GroupId g,
                             const LE& e) {
  const Group& in = m.Get(b.at("input"));
  if (in.tag.starts_with("join-project-join:")) {
    return;
  }
  const Bld bld{m, g};
  const std::vector<LE> join_cands = in.expressions;
  for (const LE& j : join_cands) {
    if (j.operation != LO::kJoin || j.join_type != 0 ||
        j.children.size() != 2 ||
        m.Get(j.children[0]).tag.starts_with("join-project-left:") ||
        m.Get(j.children[1]).tag.starts_with("join-project-right:")) {
      continue;
    }
    const StrVec& lr = m.Get(j.children[0]).relations;
    const StrVec& rr = m.Get(j.children[1]).relations;
    std::array<std::vector<Col>, 2> req;
    const auto collect = [&](const Expr& item) {
      return !item || rg::all_of(item->TouchedColumns(), [&](const Col& c) {
        const bool il = !c.schema.empty() && Has(lr, c.schema);
        const bool ir = !c.schema.empty() && Has(rr, c.schema);
        if (c.schema.empty() || il == ir) {
          return false;
        }
        auto& side = req[il ? 0 : 1];
        if (!Has(side, c)) {
          side.push_back(c);
        }
        return true;
      });
    };
    if (!rg::all_of(e.target_list,
                    [&](const NE& o) { return collect(o.expression); }) ||
        (j.predicate && !collect(*j.predicate)) || req[0].empty() ||
        req[1].empty()) {
      continue;
    }
    std::string sig;
    for (const auto& cols : req) {
      sig += '|' + std::to_string(cols.size()) + ':';
      for (const Col& c : cols) {
        AppendLen(sig, c.ToString());
      }
    }
    const auto side = [&](size_t s, const StrVec& rels, const char* pfx) {
      const GroupId cid = j.children[s];
      const GroupId pg =
          m.EnsureDerivedGroup(rels, pfx + GroupIdsTag({cid}) + sig);
      if (pg != cid) {
        std::vector<NE> tl;
        tl.reserve(req[s].size());
        for (const Col& c : req[s]) {
          tl.emplace_back(c);
        }
        m.AddExpression(pg, MakeProj(cid, std::move(tl)));
      }
      return pg;
    };
    const GroupId pl = side(0, lr, "join-project-left:");
    const GroupId pr = side(1, rr, "join-project-right:");
    const bool in_base_card = in.HasBaseCardinality();
    const GroupId pj = bld.Derive(
        in.relations,
        "join-project-join:" + GroupIdsTag({j.children[0], j.children[1]}) +
            PredicateTag(j.predicate) + sig,
        WithKids(j, {pl, pr}));
    if (pj != kInvalidGroup && in_base_card && !m.Get(pj).branch_local &&
        !m.Get(pj).sample_barrier) {
      m.Get(pj).preserves_base_cardinality = true;
    }
    bld.Emit(MakeProj(pj, e.target_list, e.output_schema));
  }
}

void RuleTopNPushThroughProj(const Bindings& b, Memo& m, GroupId g,
                             const LE& e) {
  const Bld bld{m, g};
  ForEachOp(m, b.at("proj"), LO::kProjection, 1, [&](const LE& p) {
    if (!rg::all_of(p.target_list, [&](const NE& ne) {
          return ne.expression && SafePlannerExpression(m, ne.expression);
        })) {
      return;
    }
    std::vector<NE> keys;
    for (const NE& k : e.target_list) {
      auto t = RewriteThroughOutputs(k.expression, p.target_list);
      if (!t || !*t || !SafePlannerExpression(m, *t)) {
        return;
      }
      keys.emplace_back("", *t);
    }
    if (keys.empty()) {
      return;
    }
    const GroupId in = p.children[0];
    std::string sig =
        "topn-below-proj:" + GroupIdsTag({in}) + std::to_string(e.limit_count) +
        ":" + std::to_string(e.limit_offset) +
        (e.prior_limit_offset != 0 ? ":p" + std::to_string(e.prior_limit_offset)
                                   : "") +
        "|";
    AppendOrderSig(keys, e.sort_ascending, e.sort_nulls_first, &sig);
    sig += (e.with_ties ? "|ties:1|p:" : "|ties:0|p:") +
           TargetListFingerprint(p.target_list) + "|sc:";
    for (size_t i = 0; i < p.output_schema.ColumnCount(); ++i) {
      const auto& c = p.output_schema.GetColumn(i);
      AppendLen(sig, c.Name().ToString() + ":" +
                         std::to_string(static_cast<int>(c.Type())));
    }
    bld.Emit(MakeProj(
        bld.Derive(m.Get(in).relations, sig,
                   MakeTopN(in, e, e.limit_count, e.limit_offset, e.with_ties,
                            e.prior_limit_offset, {}, std::move(keys)),
                   {in}),
        p.target_list, p.output_schema));
  });
}

void RuleUnionAllPushLimit(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  const GroupId in = b.at("input");
  size_t cap = 0;
  if (e.with_ties || e.limit_count == 0 ||
      __builtin_add_overflow(e.limit_offset, e.limit_count, &cap) ||
      Tagged(m, in, "union-limit-setop:")) {
    return;
  }
  const Bld bld{m, g};
  const std::string cs = std::to_string(cap);
  ForEachOp(m, in, LO::kUnionAll, 0, [&](const LE& setop) {
    if (setop.children.size() < 2) {
      return;
    }
    std::vector<GroupId> kids;
    for (GroupId c : setop.children) {
      const GroupId lim = bld.Derive(
          m.Get(c).relations, "union-limit:" + std::to_string(c) + ":" + cs,
          MakeLimit(c, cap), {c});
      if (lim == kInvalidGroup) {
        return;
      }
      kids.push_back(lim);
    }
    const GroupId capped =
        bld.Derive(m.Get(in).relations,
                   "union-limit-setop:" + std::to_string(in) + ":" + cs,
                   WithKids(setop, std::move(kids)));
    bld.Emit(MakeLimit(capped, e.limit_count, e.limit_offset));
  });
}

void RulePushSelThroughAgg(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (!e.predicate || !*e.predicate) {
    return;
  }
  const std::vector<LE> agg_cands = m.Get(b.at("agg")).expressions;
  for (const LE& agg : agg_cands) {
    if (agg.operation != LO::kAggregation || agg.children.empty() ||
        agg.grouping_sets.empty() ||
        m.Get(agg.children[0]).tag.starts_with("sel-below-agg:")) {
      continue;
    }
    const auto gcols = ExtractCols(agg.grouping_sets);
    std::vector<NE> grouping;
    for (const NE& out : agg.target_list) {
      if (!out.expression || ContainsAggregate(out.expression)) {
        continue;
      }
      const auto tc = out.expression->TouchedColumns();
      if (!tc.empty() &&
          rg::all_of(tc, [&](const Col& c) { return HasColRef(gcols, c); })) {
        grouping.push_back(out);
      }
    }
    ReserveGeometric(grouping, gcols.size() * 2);
    for (const Expr& k : agg.grouping_sets) {
      if (!IsCol(k)) {
        continue;
      }
      const Col& kc = ColOf(k);
      if (rg::none_of(grouping, [&](const NE& o) {
            return OutputMatchesColumn(o, kc);
          })) {
        grouping.emplace_back(kc.ToString(), k);
      }
      if (!kc.schema.empty() &&
          rg::count_if(
              gcols, [&](const Col& gc) { return gc.name == kc.name; }) == 1 &&
          rg::none_of(agg.target_list,
                      [&](const NE& o) { return o.name == kc.name; }) &&
          rg::none_of(grouping, [&](const NE& o) {
            return OutputMatchesColumn(o, Col("", kc.name));
          })) {
        grouping.emplace_back(kc.name, k);
      }
    }
    const auto has_non_binary_coll = [&](const Expr& x) {
      if (CollationOfExpression(x) != Collation::kNone) {
        return true;
      }
      return rg::any_of(x->TouchedColumns(), [&](const Col& col) {
        if (!col.schema.empty()) {
          return ColumnHasNonBinaryCollation(m, col);
        }
        const auto& rels = m.Get(agg.children[0]).relations;
        return rg::any_of(rels, [&](const auto& r) {
          return ColumnHasNonBinaryCollation(m, Col(r, col.name));
        });
      });
    };
    std::vector<Expr> pushed, residual;
    for (const Expr& c : SplitConjuncts(*e.predicate)) {
      auto rw = (c && IsPureImmutableExpr(c))
                    ? RewriteThroughOutputs(c, grouping)
                    : std::nullopt;
      if (rw && !ContainsAggregate(*rw) && SafePlannerExpression(m, *rw) &&
          !has_non_binary_coll(*rw)) {
        pushed.push_back(*rw);
      } else {
        residual.push_back(c);
      }
    }
    if (!pushed.empty()) {
      EmitSelectionPushThroughAggregation(m, g, agg, pushed, residual);
    }
  }
}

void RuleMergeLimits(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.prior_limit_offset != 0 || e.with_ties) {
    return;
  }
  const std::vector<LE> lim_cands = m.Get(b.at("inner")).expressions;
  for (const LE& in : lim_cands) {
    size_t off = 0;
    if (in.operation != LO::kLimit || in.children.empty() ||
        in.children[0] == g || in.prior_limit_offset != 0 || in.with_ties ||
        __builtin_add_overflow(in.limit_offset, e.limit_offset, &off)) {
      continue;
    }
    if (in.limit_count != 0 && e.limit_offset >= in.limit_count) {
      m.AddExpression(g, MakeUnary(LO::kEmpty, in.children[0]));
      continue;
    }
    const size_t rem =
        in.limit_count == 0 ? 0 : in.limit_count - e.limit_offset;
    const size_t cnt = in.limit_count == 0  ? e.limit_count
                       : e.limit_count == 0 ? rem
                                            : std::min(e.limit_count, rem);
    m.AddExpression(g, MakeLimit(in.children[0], cnt, off));
  }
}

void RuleSortMerge(const Bindings& b, Memo& m, GroupId g, const LE& outer) {
  if (outer.target_list.size() != outer.sort_ascending.size()) {
    return;
  }
  const auto is_pfx = [](const LE& p, const LE& f) {
    if (p.target_list.size() > f.target_list.size()) {
      return false;
    }
    for (size_t i = 0; i < p.target_list.size(); ++i) {
      if (!p.target_list[i].expression || !f.target_list[i].expression ||
          p.target_list[i].expression->ToString() !=
              f.target_list[i].expression->ToString() ||
          p.sort_ascending[i] != f.sort_ascending[i] ||
          NullsAt(p.sort_nulls_first, i) != NullsAt(f.sort_nulls_first, i)) {
        return false;
      }
    }
    return true;
  };
  const std::vector<LE> lim_cands = m.Get(b.at("inner")).expressions;
  for (const LE& in : lim_cands) {
    if (in.operation != LO::kSort || in.children.size() != 1 ||
        in.children[0] == g ||
        in.target_list.size() != in.sort_ascending.size()) {
      continue;
    }
    if (is_pfx(outer, in)) {
      m.AddExpression(g, in);
    } else if (is_pfx(in, outer)) {
      m.AddExpression(g, WithKids(outer, in.children));
    }
  }
}

void RuleSetopEmptyIdentity(const Bindings& /*b*/, Memo& m, GroupId g,
                            const LE& e) {
  const bool is_u = OneOf(e.operation, LO::kUnionAll, LO::kUnion);
  const bool is_x = OneOf(e.operation, LO::kExcept, LO::kExceptAll);
  const auto empty = [&](GroupId c) { return HasOp(m, c, LO::kEmpty); };
  if (e.children.size() < 2 || (!is_u && !is_x) ||
      !rg::any_of(e.children, empty)) {
    return;
  }
  const auto single = [&](GroupId c) {
    if (c == g) {
      return;
    }
    if (OneOf(e.operation, LO::kUnionAll, LO::kExceptAll)) {
      CopyChildGroupAlternatives(m, g, c);
    } else {
      m.AddExpression(g, MakeUnary(LO::kDistinct, c));
    }
  };
  if (is_x) {
    if (empty(e.children.front())) {
      AddEmptyForGroup(m, g);
      return;
    }
    // Drop only empty RHS branches so A EXCEPT B EXCEPT EMPTY becomes
    // A EXCEPT B rather than discarding B.
    std::vector<GroupId> surv{e.children.front()};
    StrVec srels = m.Get(e.children.front()).relations;
    for (size_t i = 1; i < e.children.size(); ++i) {
      if (!empty(e.children[i])) {
        surv.push_back(e.children[i]);
        srels = UnionRels(srels, m.Get(e.children[i]).relations);
      }
    }
    if (surv.size() == e.children.size() || srels != m.Get(g).relations) {
      return;
    }
    if (surv.size() == 1) {
      single(surv[0]);
    } else {
      m.AddExpression(g, LE{.operation = e.operation,
                            .children = std::move(surv),
                            .output_schema = e.output_schema});
    }
    return;
  }
  std::vector<GroupId> surv;
  StrVec srels;
  for (GroupId c : e.children) {
    if (!empty(c)) {
      surv.push_back(c);
      srels = UnionRels(srels, m.Get(c).relations);
    }
  }
  if (surv.empty()) {
    AddEmptyForGroup(m, g);
    return;
  }
  if (srels != m.Get(g).relations) {
    return;
  }
  if (surv.size() == 1) {
    single(surv[0]);
  } else if (e.operation == LO::kUnionAll) {
    m.AddExpression(g, LE{.operation = LO::kUnionAll,
                          .children = std::move(surv),
                          .output_schema = e.output_schema});
  } else {
    const GroupId ua = m.EnsureDerivedGroup(
        m.Get(g).relations, "setop-empty-union-all:" + GroupIdsTag(surv));
    if (ua == g) {
      return;
    }
    m.AddExpression(ua, LE{.operation = LO::kUnionAll,
                           .children = surv,
                           .output_schema = e.output_schema});
    m.AddExpression(g, MakeUnary(LO::kDistinct, ua));
  }
}

void RulePushFilterThroughLeftJoin(const Bindings& b, Memo& m, GroupId g,
                                   const LE& e) {
  const GroupId jid = b.at("join"), lid = b.at("left"), rid = b.at("right");
  if (!HasPred(e) || !SafePlannerExpression(m, *e.predicate) ||
      m.Get(jid).tag.starts_with("left-join-filtered-join:")) {
    return;
  }
  const Expr pred = *e.predicate;
  const auto& lv = m.Get(lid).relations;
  const auto& rv = m.Get(rid).relations;
  const StrSet lset(lv.begin(), lv.end());
  if (lset.empty() || !ReferencesOnly(pred, lset)) {
    return;
  }
  const StrSet rset(rv.begin(), rv.end());
  const auto same = [](const StrVec& a, const StrSet& s) {
    return a.size() == s.size() &&
           rg::all_of(a, [&](const std::string& r) { return s.contains(r); });
  };
  std::vector<LE> guarded;
  for (const LE& j : m.Get(jid).expressions) {
    if (j.operation != LO::kOuterJoin || j.children.size() != 2) {
      continue;
    }
    if (j.join_type != 0 || !same(m.Get(j.children[0]).relations, lset) ||
        !same(m.Get(j.children[1]).relations, rset) ||
        (HasPred(j) && !SafePlannerExpression(m, *j.predicate))) {
      return;
    }
    guarded.push_back(j);
  }
  if (guarded.empty()) {
    return;
  }
  const Bld bld{m, g};
  const GroupId fl = bld.DeriveSel("left-join-filter:", lid, pred);
  if (fl == kInvalidGroup) {
    return;
  }
  const GroupId fj = m.EnsureDerivedGroup(
      m.Get(jid).relations,
      "left-join-filtered-join:" + GroupIdsTag({jid, fl}) + pred->ToString());
  if (fj == jid || fj == g) {
    return;
  }
  InheritBranchLocal(m, fj, g);
  for (const LE& j : guarded) {
    m.AddExpression(fj, MakeBin(LO::kOuterJoin, fl, rid, j.predicate,
                                j.target_list, j.output_schema, j.join_type));
  }
  m.AddExpression(g, MakeSel(fj, pred));
}

void RuleDistinctOverGroupBy(const Bindings& b, Memo& m, GroupId g,
                             const LE& /*e*/) {
  const std::vector<LE> agg_cands = m.Get(b.at("agg")).expressions;
  for (const LE& agg : agg_cands) {
    const auto& keys =
        agg.grouping_sets.empty() ? agg.partition_by : agg.grouping_sets;
    if (agg.operation != LO::kAggregation || Has(agg.children, g) ||
        keys.empty()) {
      continue;
    }
    std::vector<bool> used(agg.target_list.size(), false);
    const bool all = rg::all_of(keys, [&](const Expr& k) {
      if (!k) {
        return false;
      }
      for (size_t j = 0; j < agg.target_list.size(); ++j) {
        if (!used[j] && MatchesGroupKey(k, agg.target_list[j].expression)) {
          used[j] = true;
          return true;
        }
      }
      return false;
    });
    if (all) {
      m.AddExpression(g, agg);
      return;
    }
  }
}

void RulePushProjThroughAgg(const Bindings& b, Memo& m, GroupId g,
                            const LE& e) {
  const GroupId aid = b.at("agg");
  if (e.target_list.empty() || aid == g ||
      !rg::all_of(e.target_list,
                  [](const NE& t) { return IsCol(t.expression); })) {
    return;
  }
  const std::vector<LE> agg_cands = m.Get(aid).expressions;
  for (const LE& agg : agg_cands) {
    if (agg.operation != LO::kAggregation || agg.children.empty() ||
        OneOf(agg.children[0], aid, g) ||
        m.Get(agg.children[0]).tag.starts_with("proj_below_agg:")) {
      continue;
    }
    const GroupId ac = agg.children[0];
    std::string tag = "proj_below_agg:" + GroupIdsTag({ac}) +
                      "|proj:" + TargetListFingerprint(e.target_list) +
                      "|agg:" + TargetListFingerprint(agg.target_list);
    std::unordered_set<Col> needed;
    const auto collect = [&](const Expr& x) {
      if (x) {
        for (const Col& c : x->TouchedColumns()) {
          if (c.name != "*") {
            needed.insert(c);
          }
        }
      }
    };
    rg::for_each(agg.grouping_sets, collect);
    for (const NE& t : agg.target_list) {
      collect(t.expression);
    }
    if (const auto& pred = agg.predicate; pred.has_value() && *pred) {
      const Expr& having = *pred;
      collect(having);
      tag += "|having=" + having->ToString();
    }
    if (needed.empty()) {
      continue;
    }
    std::vector<Col> sorted(needed.begin(), needed.end());
    rg::sort(sorted, [](const Col& x, const Col& y) {
      return x.schema != y.schema ? x.schema < y.schema : x.name < y.name;
    });
    std::vector<NE> below;
    below.reserve(sorted.size());
    for (const Col& c : sorted) {
      below.emplace_back("", ColumnValueExp(c));
    }
    const auto& rels = m.Get(ac).relations;
    const GroupId pb = m.EnsureDerivedGroup(rels, tag);
    const GroupId na = m.EnsureDerivedGroup(rels, tag + "|agg");
    InheritBranchLocal(m, pb, g);
    InheritBranchLocal(m, na, g);
    if (!OneOf(pb, ac, aid, g) && !OneOf(na, aid, g)) {
      m.AddExpression(pb, MakeProj(ac, std::move(below)));
      m.AddExpression(na, LE{.operation = LO::kAggregation,
                             .children = {pb},
                             .predicate = agg.predicate,
                             .target_list = agg.target_list,
                             .output_schema = agg.output_schema,
                             .partition_by = agg.grouping_sets.empty()
                                                 ? agg.partition_by
                                                 : std::vector<Expr>{},
                             .grouping_sets = agg.grouping_sets});
      m.AddExpression(g, MakeProj(na, e.target_list, e.output_schema));
    }
    return;
  }
}

bool ExprOrderInsensitive(const Expr& e) {  // NOLINT(misc-no-recursion)
  static constexpr std::array<AT, 29> kSafe{AT::kCount,
                                            AT::kSum,
                                            AT::kAvg,
                                            AT::kMin,
                                            AT::kMax,
                                            AT::kLogicalAnd,
                                            AT::kLogicalOr,
                                            AT::kCountIf,
                                            AT::kVarSamp,
                                            AT::kVarPop,
                                            AT::kStddevSamp,
                                            AT::kStddevPop,
                                            AT::kCovarSamp,
                                            AT::kCovarPop,
                                            AT::kCorr,
                                            AT::kBitAnd,
                                            AT::kBitOr,
                                            AT::kBitXor,
                                            AT::kApproxCountDistinct,
                                            AT::kMode,
                                            AT::kRegrSlope,
                                            AT::kRegrIntercept,
                                            AT::kRegrCount,
                                            AT::kRegrR2,
                                            AT::kRegrAvgX,
                                            AT::kRegrAvgY,
                                            AT::kRegrSxx,
                                            AT::kRegrSyy,
                                            AT::kRegrSxy};
  if (!e) {
    return true;
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& a = e->AsAggregateExpression();
    if (!a.InnerOrderBy().empty() || !Has(kSafe, a.GetType())) {
      return false;
    }
  }
  return rg::all_of(ExpressionChildren(e), ExprOrderInsensitive);
}

void RuleElimSortUnderAgg(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if ((e.predicate && *e.predicate && !ExprOrderInsensitive(*e.predicate)) ||
      !rg::all_of(e.target_list, [](const NE& t) {
        return ExprOrderInsensitive(t.expression);
      })) {
    return;
  }
  const std::vector<LE> lim_cands = m.Get(b.at("inner")).expressions;
  for (const LE& in : lim_cands) {
    if (in.operation == LO::kSort && !in.children.empty() &&
        in.children[0] != g) {
      m.AddExpression(g, LE{.operation = LO::kAggregation,
                            .children = in.children,
                            .predicate = e.predicate,
                            .target_list = e.target_list,
                            .output_schema = e.output_schema,
                            .partition_by = e.partition_by,
                            .grouping_sets = e.grouping_sets});
    }
  }
}

void RuleSetopToExistenceJoin(const Bindings& /*b*/, Memo& m, GroupId g,
                              const LE& e) {
  const bool inter = e.operation == LO::kIntersect;
  if ((!inter && e.operation != LO::kExcept) || e.children.size() != 2) {
    return;
  }
  const GroupId l = e.children[0], r = e.children[1];
  const auto& lr = m.Get(l).relations;
  const auto& rr = m.Get(r).relations;
  if (!RelsDisjoint(lr, rr) || UnionRels(lr, rr) != m.Get(g).relations) {
    return;
  }
  const Expr eq = BuildEqualityOnAllColumns(m, e, l, r);
  if (!eq) {
    return;
  }
  const std::string tag =
      (inter ? "intersect-semi:" : "except-anti:") +
      FormatIds(e.children, '\0', '|') + TargetListFingerprint(e.target_list) +
      ":" +
      (e.predicate && *e.predicate ? (*e.predicate)->ToString()
                                   : std::string("null"));
  const Bld bld{m, g};
  const GroupId jg =
      bld.Derive(m.Get(g).relations, tag,
                 MakeBin(inter ? LO::kSemiJoin : LO::kAntiJoin, l, r, eq,
                         e.target_list, e.output_schema),
                 {l, r});
  bld.Emit(MakeUnary(LO::kDistinct, jg));
}

void RuleDistinctGroupByInterchange(const Bindings& /*b*/, Memo& m, GroupId g,
                                    const LE& e) {
  if (e.children.size() != 1) {
    return;
  }
  if (e.operation == LO::kDistinct) {
    for (const LE& in : m.Get(e.children[0]).expressions) {
      if (in.operation != LO::kProjection || in.children.size() != 1 ||
          in.children[0] == g || in.target_list.empty()) {
        continue;
      }
      std::vector<Expr> gs;
      gs.reserve(in.target_list.size());
      for (const NE& t : in.target_list) {
        gs.push_back(t.expression);
      }
      m.AddExpression(g, LE{.operation = LO::kAggregation,
                            .children = in.children,
                            .target_list = in.target_list,
                            .output_schema = in.output_schema,
                            .grouping_sets = std::move(gs)});
    }
    return;
  }
  if (e.operation != LO::kAggregation || e.target_list.empty() ||
      e.grouping_sets.empty() || HasPred(e) ||
      rg::any_of(e.target_list,
                 [](const NE& t) { return ContainsAggregate(t.expression); }) ||
      !rg::all_of(e.grouping_sets,
                  [&](const Expr& k) {
                    return k && rg::any_of(e.target_list, [&](const NE& t) {
                             return MatchesGroupKey(k, t.expression);
                           });
                  }) ||
      !rg::all_of(e.target_list, [&](const NE& t) {
        return t.expression && rg::any_of(e.grouping_sets, [&](const Expr& k) {
                 return MatchesGroupKey(k, t.expression);
               });
      })) {
    return;
  }
  const GroupId c = e.children[0];
  const Bld bld{m, g};
  const GroupId pg =
      bld.Derive(m.Get(c).relations,
                 "distinct-group-by-proj:" + std::to_string(c) + ":" +
                     TargetListFingerprint(e.target_list),
                 MakeProj(c, e.target_list, e.output_schema), {c});
  bld.Emit(MakeUnary(LO::kDistinct, pg));
}

void RuleSelfJoinElim(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != LO::kJoin || e.join_type != 0 || e.children.size() != 2 ||
      e.target_list.empty()) {
    return;
  }
  const Group& lg = m.Get(b.at("left"));
  const Group& rg_ = m.Get(b.at("right"));
  if (lg.relations.size() != 1 || rg_.relations.size() != 1) {
    return;
  }
  const std::string& r1 = lg.relations[0];
  const std::string& r2 = rg_.relations[0];
  const auto tbl = [](const Group& grp, const std::string& fb) {
    const auto it = rg::find_if(grp.expressions, [](const LE& x) {
      return x.operation == LO::kScan && !x.table.empty();
    });
    return it == grp.expressions.end() ? fb : it->table;
  };
  const std::string t1 = tbl(lg, r1);
  if (t1 != tbl(rg_, r2) ||
      !AreFiltersEquivalent(m, lg.filter, r1, rg_.filter, r2)) {
    return;
  }
  const auto uk =
      SingleUniqueKeyEquality(m, e.predicate.value_or(Expr{}), r1, r2, r1);
  if (!uk || !ColumnIsDeclaredNonNull(m, r1, Col("", *uk)) ||
      ResolveMemoColumnType(m, Col(r1, *uk)) == VT::kDouble) {
    return;
  }
  if (rg::any_of(e.target_list, [&](const NE& t) {
        return t.expression &&
               rg::any_of(t.expression->TouchedColumns(), [&](const Col& c) {
                 return (!c.schema.empty() && c.schema == r2) ||
                        (c.schema.empty() && !c.name.empty());
               });
      })) {
    return;
  }
  const LE scan{.operation = LO::kScan,
                .table = t1,
                .target_list = e.target_list,
                .output_schema = e.output_schema};
  if (!lg.filter) {
    m.AddExpression(g, scan);
    return;
  }
  const Bld bld{m, g};
  const GroupId sg = bld.Derive(
      m.Get(g).relations,
      "self_join_scan:" + t1 + ":" + ExpressionIdentity(lg.filter), scan);
  bld.Emit(MakeSel(sg, lg.filter, e.target_list, e.output_schema));
}

void RuleOuterToAntiJoin(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != LO::kSelection || e.children.size() != 1 || !e.predicate ||
      !*e.predicate) {
    return;
  }
  const GroupId in = b.at("input");
  const std::string& tag = m.Get(in).tag;
  if (in == g || tag.starts_with("outer_to_anti_base:") ||
      tag.starts_with("outer_to_anti_base_thru:") ||
      HasOp(m, in, LO::kAntiJoin)) {
    return;
  }
  const std::vector<LE> cands = m.Get(in).expressions;
  const StrVec in_rels = m.Get(in).relations;
  const Expr sp = *e.predicate;
  const auto st = e.target_list;
  const Schema ss = e.output_schema;
  const Bld bld{m, g};
  for (const LE& je : cands) {
    if (je.operation != LO::kOuterJoin || je.children.size() != 2 ||
        je.join_type != 0) {
      continue;
    }
    const GroupId lid = je.children[0], rid = je.children[1];
    const auto& lv = m.Get(lid).relations;
    const auto& rv = m.Get(rid).relations;
    const StrSet lrels(lv.begin(), lv.end()), rrels(rv.begin(), rv.end());
    std::vector<Expr> res;
    if (!ClassifyOuterToAntiConjuncts(m, sp, je, rid, lrels, rrels, nullptr,
                                      &res)) {
      continue;
    }
    const auto& at = st.empty() ? je.target_list : st;
    if (rg::any_of(at, [&](const NE& t) {
          return t.expression &&
                 rg::any_of(t.expression->TouchedColumns(), [&](const Col& c) {
                   return !c.schema.empty() && rrels.contains(c.schema);
                 });
        })) {
      continue;
    }
    if (res.empty()) {
      m.AddExpression(g,
                      MakeBin(LO::kAntiJoin, lid, rid, je.predicate, at, ss));
    } else {
      const GroupId ag = bld.Derive(
          in_rels,
          "outer_to_anti_base:" + GroupIdsTag({lid, rid}) +
              PredicateTag(je.predicate),
          MakeBin(LO::kAntiJoin, lid, rid, je.predicate, je.target_list), {in},
          /*inherit=*/true);
      bld.Emit(
          MakeSel(ag, CanonicalizeConjuncts(CombineConjuncts(res)), st, ss));
    }
  }
}

void RuleFullOuterDecomp(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != LO::kOuterJoin || e.children.size() != 2 ||
      e.join_type != 2 ||
      (HasPred(e) && !SafePlannerExpression(m, *e.predicate))) {
    return;
  }
  const GroupId lid = b.at("left"), rid = b.at("right");
  if (GroupSubtreeHasVolatileOrSample(m, lid) ||
      GroupSubtreeHasVolatileOrSample(m, rid)) {
    return;
  }
  const Schema ls = ResolveGroupSchema(m, lid), rs = ResolveGroupSchema(m, rid);
  if (ls.ColumnCount() == 0 || rs.ColumnCount() == 0) {
    return;
  }
  const Schema full = ls + rs;
  std::vector<NE> padded;
  padded.reserve(static_cast<size_t>(ls.ColumnCount() + rs.ColumnCount()));
  for (size_t i = 0; i < ls.ColumnCount(); ++i) {
    padded.emplace_back(ls.GetColumn(i).Name().name, ConstantValueExp(Value()));
  }
  for (size_t i = 0; i < rs.ColumnCount(); ++i) {
    const Col cn = rs.GetColumn(i).Name();
    padded.emplace_back(cn.name, ColumnValueExp(cn));
  }
  const std::string sfx =
      std::to_string(lid) + ":" + std::to_string(rid) + ":" +
      (e.predicate ? (*e.predicate)->ToString() : std::string("<null>")) + ":" +
      TargetListFingerprint(e.target_list);
  const StrVec& rels = m.Get(g).relations;
  const GroupId lo = m.EnsureDerivedGroup(rels, "full_to_left_outer:" + sfx);
  const GroupId aj = m.EnsureDerivedGroup(rels, "full_to_anti_join:" + sfx);
  const GroupId pg = m.EnsureDerivedGroup(rels, "full_to_padded_anti:" + sfx);
  if (OneOf(g, lo, aj, pg)) {
    return;
  }
  m.AddExpression(lo, MakeBin(LO::kOuterJoin, lid, rid, e.predicate,
                              e.target_list, full, 0));
  m.AddExpression(aj, MakeBin(LO::kAntiJoin, rid, lid, e.predicate, {}, rs));
  m.AddExpression(pg, MakeProj(aj, std::move(padded), full));
  m.AddExpression(
      g, MakeBin(LO::kUnionAll, lo, pg, std::nullopt, e.target_list, full));
}

void RuleOuterToInner(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != LO::kSelection || e.children.size() != 1 || !HasPred(e)) {
    return;
  }
  const GroupId in = b.at("input");
  const Bld bld{m, g};
  ForEachOp(m, in, LO::kOuterJoin, 2, [&](const LE& je) {
    if (je.join_type > 2) {
      return;
    }
    const GroupId l = je.children[0], r = je.children[1];
    if ((je.join_type != 0 && !ExpressionRejectsNullsOnRelations(
                                  *e.predicate, m.Get(l).relations)) ||
        (je.join_type != 1 && !ExpressionRejectsNullsOnRelations(
                                  *e.predicate, m.Get(r).relations))) {
      return;
    }
    const GroupId ig = bld.Derive(
        m.Get(in).relations,
        "outer_to_inner:" + GroupIdsTag({l, r}) + PredicateTag(je.predicate),
        MakeBin(LO::kJoin, l, r, je.predicate, je.target_list,
                je.output_schema),
        {in});
    bld.Emit(MakeSel(ig, *e.predicate, e.target_list, e.output_schema));
  });
}

void RuleOuterJoinAssoc(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != LO::kOuterJoin || e.children.size() != 2 ||
      e.join_type != 0 || !HasPred(e) ||
      !SafePlannerExpression(m, *e.predicate)) {
    return;
  }
  const GroupId cid = b.at("c");
  const Bld bld{m, g};
  ForEachOp(m, b.at("input"), LO::kOuterJoin, 2, [&](const LE& in) {
    if (in.join_type != 0 ||
        (HasPred(in) && !SafePlannerExpression(m, *in.predicate))) {
      return;
    }
    const GroupId aid = in.children[0], bid = in.children[1];
    const auto& br = m.Get(bid).relations;
    const auto& cr = m.Get(cid).relations;
    if (!TouchesOnlyTwo(*e.predicate, br, cr) ||
        !ExpressionRejectsNullsOnRelations(*e.predicate, br)) {
      return;
    }
    const GroupId bc =
        bld.DeriveBin(UnionRels(br, cr), "oj_assoc_bc:", LO::kOuterJoin, bid,
                      cid, e.predicate, {bid, cid});
    bld.Emit(MakeBin(LO::kOuterJoin, aid, bc, in.predicate, e.target_list,
                     e.output_schema));
  });
}

void RulePushSelThroughWindow(const Bindings& b, Memo& m, GroupId g,
                              const LE& e) {
  if (e.operation != LO::kSelection || e.children.size() != 1 || !e.predicate ||
      !*e.predicate) {
    return;
  }
  const GroupId in = b.at("input");
  const Bld bld{m, g};
  ForEachOp(m, in, LO::kWindow, 1, [&](const LE& win) {
    if (win.partition_by.empty()) {
      return;
    }
    auto pcols = ExtractCols(win.partition_by);
    auto intersect = [&](auto& self,
                         const Expr& x) -> void {  // NOLINT(misc-no-recursion)
      if (!x) {
        return;
      }
      if (x->Type() == TT::kWindowFunctionExp) {
        const auto cc =
            ExtractCols(x->AsWindowFunctionCallExpression().partition_by);
        std::erase_if(pcols, [&](const Col& c) { return !HasColRef(cc, c); });
        return;
      }
      for (const Expr& ch : ExpressionChildren(x)) {
        self(self, ch);
      }
    };
    StrSet outs;
    if (!rg::all_of(win.target_list,
                    [&](const NE& t) {
                      if (!t.expression) {
                        return false;
                      }
                      intersect(intersect, t.expression);
                      outs.insert(AsciiToLower(t.name));
                      return true;
                    }) ||
        pcols.empty()) {
      return;
    }
    std::vector<Expr> push, rem;
    for (const Expr& c : SplitConjuncts(*e.predicate)) {
      if (!c) {
        continue;
      }
      const auto tc = c->TouchedColumns();
      const auto& wrels = m.Get(win.children[0]).relations;
      const bool ok =
          SafePlannerExpression(m, c) &&
          CollationOfExpression(c) == Collation::kNone && !tc.empty() &&
          rg::all_of(tc, [&](const Col& col) {
            const bool non_bin =
                !col.schema.empty()
                    ? ColumnHasNonBinaryCollation(m, col)
                    : rg::any_of(wrels, [&](const auto& r) {
                        return ColumnHasNonBinaryCollation(m, Col(r, col.name));
                      });
            return !non_bin && !outs.contains(AsciiToLower(col.name)) &&
                   HasColRef(pcols, col);
          });
      (ok ? push : rem).push_back(c);
    }
    if (push.empty()) {
      return;
    }
    const GroupId wcf = bld.DeriveSel("win_part_push:", win.children[0],
                                      CombineConjuncts(push));
    if (rem.empty()) {
      bld.Emit(WithKids(win, {wcf}));
    } else {
      const GroupId nwg = bld.Derive(m.Get(in).relations,
                                     "win_pushed:" + GroupIdsTag({wcf}) +
                                         TargetListFingerprint(win.target_list),
                                     WithKids(win, {wcf}), {in});
      bld.Emit(MakeSel(nwg, CombineConjuncts(rem)));
    }
  });
}

void RuleInferFilterFromEq(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  if (e.operation != LO::kSelection || e.children.size() != 1 || !e.predicate ||
      !*e.predicate) {
    return;
  }
  const GroupId in = b.at("input");
  const auto& ecs = m.Get(in).logical_properties.equivalence_classes;
  if (ecs.empty()) {
    return;
  }
  std::unordered_map<std::string, size_t> nodes;
  std::vector<size_t> parent;
  const auto root = [&](size_t n) {
    while (parent[n] != n) {
      n = parent[n] = parent[parent[n]];
    }
    return n;
  };
  const auto id_of = [&](const std::string& s) {
    const auto [it, ins] = nodes.emplace(s, parent.size());
    if (ins) {
      parent.push_back(parent.size());
    }
    return it->second;
  };
  for (const auto& ec : ecs) {
    if (ec.size() < 2) {
      continue;
    }
    auto it = ec.begin();
    const size_t first = id_of(*it);
    for (++it; it != ec.end(); ++it) {
      const size_t r = root(id_of(*it));
      parent[root(first)] = r;
    }
  }
  auto existing = SplitConjuncts(*e.predicate);
  StrSet known;
  for (const Expr& x : existing) {
    if (x) {
      known.insert(x->ToString());
    }
  }
  std::vector<Expr> inf;
  for (const Expr& c : existing) {
    MatchTransferableFilter(c, false,
                            [&](const Col& col, bool, const auto& mk) {
                              const std::string cs = col.ToString();
                              const auto it = nodes.find(cs);
                              if (it == nodes.end()) {
                                return;
                              }
                              const size_t r = root(it->second);
                              for (const auto& [mem, node] : nodes) {
                                if (mem != cs && root(node) == r) {
                                  Expr cand = mk(Col(mem));
                                  if (known.insert(cand->ToString()).second) {
                                    inf.push_back(std::move(cand));
                                  }
                                }
                              }
                            });
  }
  if (!inf.empty()) {
    ReserveGeometric(existing, inf.size());
    existing.insert(existing.end(), std::make_move_iterator(inf.begin()),
                    std::make_move_iterator(inf.end()));
    m.AddExpression(g, MakeSel(in, CombineConjuncts(existing)));
  }
}

void RuleSemiJoinInnerJoinReorder(const Bindings& /*b*/, Memo& m, GroupId g,
                                  const LE& e) {
  if (e.children.size() != 2) {
    return;
  }
  const Bld bld{m, g};
  if (e.operation == LO::kJoin) {
    if (e.join_type != 0) {
      return;
    }
    const GroupId in_id = e.children[0], t_id = e.children[1];
    const std::vector<LE> semi_cands = m.Get(in_id).expressions;
    for (const LE& semi : semi_cands) {
      if (semi.operation != LO::kSemiJoin || semi.children.size() != 2 ||
          (semi.predicate && *semi.predicate &&
           !SafePlannerExpression(m, *semi.predicate))) {
        continue;
      }
      const GroupId r = semi.children[0], s = semi.children[1];
      const auto& rr = m.Get(r).relations;
      const auto& tr = m.Get(t_id).relations;
      if (e.predicate && *e.predicate &&
          !TouchesOnlyTwo(*e.predicate, rr, tr)) {
        continue;
      }
      const GroupId rt =
          bld.DeriveBin(UnionRels(rr, tr), "semi_inner_join:", LO::kJoin, r,
                        t_id, e.predicate, {r, t_id});
      bld.Emit(MakeBin(LO::kSemiJoin, rt, s, semi.predicate, e.target_list,
                       e.output_schema));
    }
    return;
  }
  if (e.operation != LO::kSemiJoin || !e.predicate || !*e.predicate ||
      !SafePlannerExpression(m, *e.predicate)) {
    return;
  }
  const GroupId cid = e.children[1];
  const StrVec cr = m.Get(cid).relations;
  const std::vector<LE> joins = m.Get(e.children[0]).expressions;
  for (const LE& je : joins) {
    if (je.operation != LO::kJoin || je.join_type != 0 ||
        je.children.size() != 2) {
      continue;
    }
    const GroupId aid = je.children[0], bid = je.children[1];
    const StrVec& ar = m.Get(aid).relations;
    const StrVec& br = m.Get(bid).relations;
    bool ta = false, tb = false;
    const bool valid =
        rg::all_of((*e.predicate)->TouchedColumns(), [&](const Col& col) {
          const bool ia = Has(ar, col.schema), ib = Has(br, col.schema);
          ta |= ia;
          tb |= ib;
          return ia || ib || Has(cr, col.schema);
        });
    if (!valid || ta == tb) {
      continue;
    }
    const GroupId sid = ta ? aid : bid, oid = ta ? bid : aid;
    const StrVec& orels = ta ? br : ar;
    const StrVec scr = UnionRels(ta ? ar : br, cr);
    if (!RelsDisjoint(scr, orels) ||
        UnionRels(scr, orels) != m.Get(g).relations) {
      continue;
    }
    const GroupId sc =
        bld.Derive(scr,
                   "semi_inner_semi:" + GroupIdsTag({sid, cid}) +
                       PredicateTag(e.predicate),
                   MakeBin(LO::kSemiJoin, sid, cid, e.predicate), {sid, cid},
                   /*inherit=*/true);
    bld.Emit(MakeBin(LO::kJoin, ta ? sc : oid, ta ? oid : sc, je.predicate,
                     e.target_list, e.output_schema));
  }
}

void RulePushLimitThroughLeftJoin(const Bindings& b, Memo& m, GroupId g,
                                  const LE& e) {
  size_t total = 0;
  if (e.operation != LO::kLimit || e.children.size() != 1 || e.with_ties ||
      e.limit_count == 0 || !e.sort_ascending.empty() ||
      !e.sort_nulls_first.empty() || !e.target_list.empty() ||
      __builtin_add_overflow(e.limit_count, e.limit_offset, &total) ||
      total == 0) {
    return;
  }
  const GroupId in = b.at("input");
  const Bld bld{m, g};
  ForEachOp(m, in, LO::kOuterJoin, 2, [&](const LE& oj) {
    if (oj.join_type != 0 || !HasPred(oj) ||
        !SafeToReduceEvaluationCount(*oj.predicate) ||
        !ExpressionCannotThrowForPlanner(*oj.predicate)) {
      return;
    }
    const GroupId lid = oj.children[0], rid = oj.children[1];
    const auto& lr = m.Get(lid).relations;
    const auto& rr = m.Get(rid).relations;
    if (lr.size() != 1 || rr.size() != 1 || !m.IsProvenOneToOne(lr[0], rr[0]) ||
        rg::any_of(m.Get(lid).expressions, [&](const LE& le) {
          return le.operation == LO::kLimit && le.limit_count <= total;
        })) {
      return;
    }
    StrSet rcols;
    const bool exact =
        rg::all_of(SplitConjuncts(*oj.predicate), [&](const Expr& c) {
          const auto eq = MatchColEq(c);
          if (!eq) {
            return false;
          }
          if (eq->first.schema == lr[0] && eq->second.schema == rr[0]) {
            InsertColumnMatcherNames(rcols, eq->second);
            return true;
          }
          if (eq->first.schema == rr[0] && eq->second.schema == lr[0]) {
            InsertColumnMatcherNames(rcols, eq->first);
            return true;
          }
          return false;
        });
    if (!exact || rcols.empty() ||
        !m.Get(rid).logical_properties.IsUniqueOn(rcols)) {
      return;
    }
    const std::string sfx = std::to_string(total) + ":" + std::to_string(lid) +
                            ":" + std::to_string(rid) + ":" +
                            (*oj.predicate)->ToString();
    const GroupId ll =
        bld.Derive(lr, "ojoin_limit_left:" + sfx, MakeLimit(lid, total), {lid});
    const GroupId noj =
        bld.Derive(m.Get(in).relations, "ojoin_limited_left:" + sfx,
                   WithKids(oj, {ll, rid}), {in});
    bld.Emit(MakeLimit(noj, e.limit_count, e.limit_offset));
  });
}

void RuleWindowHaloTopN(const Bindings& b, Memo& m, GroupId g, const LE& e) {
  size_t end_excl = 0;
  if (EnvEnabled("TINYLAMB_DISABLE_WINDOW_HALO") || e.operation != LO::kTopN ||
      e.children.size() != 1 || e.with_ties || e.limit_count == 0 ||
      e.prior_limit_offset != 0 || e.target_list.empty() ||
      e.target_list.size() != e.sort_ascending.size() ||
      __builtin_add_overflow(e.limit_offset, e.limit_count, &end_excl)) {
    return;
  }
  const GroupId wg = b.at("window");
  const std::string& wtag = m.Get(wg).tag;
  if (wg == g || wtag.starts_with("window-halo-window:") ||
      wtag.starts_with("window-prefix-window:")) {
    return;
  }
  const std::vector<LE> wins = m.Get(wg).expressions;
  // Snapshot e: bld.Emit appends to g.expressions, which may alias e.
  // NOLINTNEXTLINE(performance-unnecessary-copy-initialization)
  const LE topn = e;
  const Bld bld{m, g};
  for (const LE& win : wins) {
    if (win.operation != LO::kWindow || win.children.size() != 1 ||
        !win.partition_by.empty() || win.target_list.empty()) {
      continue;
    }
    const GroupId in = win.children[0];
    if (OneOf(in, g, wg) || m.Get(in).tag.starts_with("window-halo-topn:") ||
        ReachableChildHasWindow(m, in)) {
      continue;
    }
    const StrVec& rels = m.Get(in).relations;
    const auto cmatch = [&](const Col& x, const Col& y) {
      return SameColRef(x, y) ||
             (rels.size() == 1 && (x.schema.empty() || y.schema.empty()) &&
              (x.schema.empty() || IdentifierEquals(x.schema, rels[0])) &&
              (y.schema.empty() || IdentifierEquals(y.schema, rels[0])) &&
              IdentifierEquals(x.name, y.name));
    };
    size_t max_p = 0, max_f = 0;
    const auto bound_ok = [&](const WindowFrameBound& fb) {
      if (fb.type == WindowFrameBoundType::kCurrentRow) {
        return true;
      }
      if (!OneOf(fb.type, WindowFrameBoundType::kOffsetPreceding,
                 WindowFrameBoundType::kOffsetFollowing)) {
        return false;
      }
      const auto off = TryNonNegInt64Const(fb.offset);
      if (!off) {
        return false;
      }
      size_t& dst =
          fb.type == WindowFrameBoundType::kOffsetPreceding ? max_p : max_f;
      dst = std::max(dst, *off);
      return true;
    };
    const bool ok = rg::all_of(win.target_list, [&](const NE& t) {
      if (!t.expression || t.expression->Type() != TT::kWindowFunctionExp) {
        return false;
      }
      const auto& call = t.expression->AsWindowFunctionCallExpression();
      const std::string fn = AsciiToUpper(call.function);
      if (!call.partition_by.empty() || !call.has_frame ||
          call.frame_unit != WindowFrameUnit::kRows ||
          call.exclusion != WindowFrameExclusion::kNone || call.where_filter ||
          !call.inner_order_by.empty() || call.inner_limit ||
          !OneOf(std::string_view(fn), "SUM", "COUNT", "AVG", "MIN", "MAX") ||
          call.order_by.size() != topn.target_list.size() ||
          !rg::all_of(call.args,
                      [&](const Expr& a) {
                        return a && SafePlannerExpression(m, a);
                      }) ||
          !bound_ok(call.frame_start) || !bound_ok(call.frame_end)) {
        return false;
      }
      for (size_t j = 0; j < call.order_by.size(); ++j) {
        const auto& wt = call.order_by[j];
        const Expr& tk = topn.target_list[j].expression;
        if (!wt.expression || !tk) {
          return false;
        }
        const bool eq = (IsCol(wt.expression) && IsCol(tk))
                            ? cmatch(ColOf(wt.expression), ColOf(tk))
                            : wt.expression->ToString() == tk->ToString();
        if (!eq || wt.ascending != topn.sort_ascending[j] ||
            wt.nulls_first.value_or(wt.ascending) !=
                NullsAt(topn.sort_nulls_first, j).value_or(wt.ascending) ||
            CollationOfExpression(wt.expression) != CollationOfExpression(tk)) {
          return false;
        }
      }
      return true;
    });
    if (!ok || !rg::all_of(topn.target_list, [&](const NE& tk) {
          return tk.expression && SafePlannerExpression(m, tk.expression);
        })) {
      continue;
    }
    const size_t lo = topn.limit_offset > max_p ? topn.limit_offset - max_p : 0;
    size_t hi = 0;
    if (__builtin_add_overflow(end_excl, max_f, &hi) || hi == lo) {
      continue;
    }
    // When boundary halo rows exist, require proven uniqueness of the sort
    // keys (non-null, no explicit COLLATE override, no DOUBLE -0.0/NaN ties)
    // so an outer TopN cannot reorder ties and promote a frame-truncated halo
    // row into the output slice.
    if (lo < topn.limit_offset || max_f > 0) {
      m.EnsureLogicalProperties(in);
      const auto& lp = m.Get(in).logical_properties;
      if (!lp.max_1_row) {
        StrSet uniq_cols;
        for (const NE& tk : topn.target_list) {
          if (!IsCol(tk.expression) ||
              CollationOfExpression(tk.expression) != Collation::kNone) {
            continue;
          }
          Col col = ColOf(tk.expression);
          if (col.schema.empty() && rels.size() == 1) {
            col.schema = rels[0];
          }
          const auto ct = ResolveMemoColumnType(m, col);
          if (!ct || *ct == VT::kDouble) {
            continue;
          }
          const std::string cs = col.ToString();
          if (lp.IsNotNull(cs)) {
            uniq_cols.insert(cs);
          }
        }
        if (!lp.IsUniqueOn(uniq_cols)) {
          continue;
        }
      }
    }
    const size_t cnt = hi - lo;
    std::string sig = GroupIdsTag({in}) + "|" + WindowNodeIdentity(win) + "|" +
                      win.Fingerprint() + std::to_string(lo) + ":" +
                      std::to_string(cnt) + "|";
    AppendOrderSig(topn.target_list, topn.sort_ascending, topn.sort_nulls_first,
                   &sig);
    const GroupId htg =
        bld.Derive(rels, "window-halo-topn:" + sig,
                   MakeTopN(in, topn, cnt, lo, false), {wg, in});
    const GroupId hwg = bld.Derive(rels, "window-halo-window:" + sig,
                                   WithKids(win, {htg}), {wg, in, htg});
    bld.Emit(MakeTopN(hwg, topn, topn.limit_count, topn.limit_offset - lo,
                      false, lo, topn.output_schema));
  }
}

bool IsPureJoinSideExpr(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    return false;
  }
  switch (e->Type()) {
    case TT::kColumnValue:
      return true;
    case TT::kConstantValue:
      return dynamic_cast<const ParameterSlot*>(e.get()) == nullptr;
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      return (IsAnyCmp(b.Op()) || OneOf(b.Op(), BO::kAnd, BO::kOr, BO::kXor)) &&
             IsPureJoinSideExpr(b.Left()) && IsPureJoinSideExpr(b.Right());
    }
    case TT::kUnaryExp:
      return e->AsUnaryExpression().Op() != UO::kMinus &&
             IsPureJoinSideExpr(e->AsUnaryExpression().Child());
    case TT::kInExp:
    case TT::kCaseExp: {
      const auto ch = ExpressionChildren(e);
      return !ch.empty() && rg::all_of(ch, IsPureJoinSideExpr);
    }
    default:
      return false;
  }
}

void RulePushTopNTiesThroughLeftJoin(const Bindings& b, Memo& m, GroupId g,
                                     const LE& e) {
  size_t total = 0;
  if (EnvEnabled("TINYLAMB_DISABLE_OUTER_FETCH_TIES") ||
      e.operation != LO::kTopN || e.children.size() != 1 ||
      e.limit_count == 0 || e.prior_limit_offset != 0 ||
      e.target_list.empty() ||
      e.target_list.size() != e.sort_ascending.size() ||
      __builtin_add_overflow(e.limit_count, e.limit_offset, &total) ||
      total == 0) {
    return;
  }
  const GroupId in = b.at("input");
  if (in == g || m.Get(in).tag.starts_with("ojoin_topn_ties_join:")) {
    return;
  }
  const std::vector<LE> in_exprs = m.Get(in).expressions;
  const StrVec& jrels = m.Get(in).relations;
  const auto has_ci = [](const StrVec& rels, const std::string& s) {
    return rg::any_of(
        rels, [&](const std::string& r) { return IdentifierEquals(r, s); });
  };
  const Bld bld{m, g};
  for (const LE& oj : in_exprs) {
    if (oj.operation != LO::kOuterJoin || oj.join_type != 0 ||
        oj.children.size() != 2 || !oj.predicate.has_value() ||
        !*oj.predicate || !IsPureJoinSideExpr(*oj.predicate)) {
      continue;
    }
    const Expr& oj_pred = *oj.predicate;
    const GroupId lid = oj.children[0], rid = oj.children[1];
    if (m.Get(lid).tag.starts_with("ojoin_topn_ties_left:") ||
        rg::any_of(m.Get(lid).expressions, [&](const LE& le) {
          return le.limit_offset == 0 && le.limit_count <= total &&
                 (le.operation == LO::kLimit ||
                  (le.operation == LO::kTopN && le.with_ties));
        })) {
      continue;
    }
    const StrVec& lr = m.Get(lid).relations;
    const StrVec& rr = m.Get(rid).relations;
    bool any = false;
    const bool left_only = rg::all_of(e.target_list, [&](const NE& k) {
      return IsPureJoinSideExpr(k.expression) &&
             rg::all_of(k.expression->TouchedColumns(), [&](const Col& c) {
               any = true;
               return !c.schema.empty() && has_ci(lr, c.schema) &&
                      !has_ci(rr, c.schema);
             });
    });
    if (!left_only || !any) {
      continue;
    }
    std::string sig = std::to_string(total) + ":" + std::to_string(lid) + ":" +
                      std::to_string(rid) + ":";
    AppendLen(sig, oj_pred->ToString(), '/');
    sig.push_back('|');
    AppendOrderSig(e.target_list, e.sort_ascending, e.sort_nulls_first, &sig);
    const GroupId tl = bld.Derive(lr, "ojoin_topn_ties_left:" + sig,
                                  MakeTopN(lid, e, total, 0, true), {lid, in});
    const GroupId noj = bld.Derive(jrels, "ojoin_topn_ties_join:" + sig,
                                   WithKids(oj, {tl, rid}), {in, tl});
    bld.Emit(WithKids(e, {noj}));
  }
}

void RuleMergeAdjacentWindows(const Bindings& b, Memo& m, GroupId g,
                              const LE& e) {
  if (e.operation != LO::kWindow || e.children.size() != 1) {
    return;
  }
  for (const LE& in : m.Get(b.at("input")).expressions) {
    if (in.operation != LO::kWindow || in.children.size() != 1 ||
        in.children[0] == g || e.sort_ascending != in.sort_ascending ||
        e.sort_nulls_first != in.sort_nulls_first ||
        !rg::equal(e.partition_by, in.partition_by, {}, ExprText, ExprText)) {
      continue;
    }
    StrSet outs;
    for (const NE& t : in.target_list) {
      outs.insert(t.name);
    }
    if (rg::any_of(e.target_list, [&](const NE& t) {
          return t.expression &&
                 rg::any_of(t.expression->TouchedColumns(), [&](const Col& c) {
                   return outs.contains(c.name);
                 });
        })) {
      continue;
    }
    LE merged = WithKids(e, in.children);
    merged.target_list = in.target_list;
    ReserveGeometric(merged.target_list, e.target_list.size());
    merged.target_list.insert(merged.target_list.end(), e.target_list.begin(),
                              e.target_list.end());
    m.AddExpression(g, std::move(merged));
  }
}

}  // namespace

const RuleSet& RuleSet::Default() {
  static const RuleSet rules = [] {
    using namespace dsl;
    RuleSet built;
    using RuleFn = void (*)(const Bindings&, Memo&, GroupId, const LE&);
    const auto add = [&](const char* n, Pattern p, RuleFn fn) {
      built.Add(Rule(n, std::move(p), fn));
    };
    const auto add_ops = [&](const char* n, Pattern p, RuleFn fn,
                             std::initializer_list<LO> ops) {
      built.Add(Rule(n, std::move(p), fn, ops));
    };
    add("join_enumeration", Join(),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          EnumerateJoinGroup(m, g, e);
        });
    add("join_commutativity", Join(Any("left"), Any("right")),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          if (e.join_type == 0 && !m.JoinEnumerationClaimed(g)) {
            m.AddExpression(g, m.NewJoin(e.children[1], e.children[0],
                                         e.predicate.value_or(Expr{})));
          }
        });
    add("join_associativity_left",
        Join(Pattern::Op(LO::kJoin, {Any("ll"), Any("lr")}, "left"),
             Any("right")),
        RuleJoinAssoc<true>);
    add("join_associativity_right",
        Join(Any("left"),
             Pattern::Op(LO::kJoin, {Any("rl"), Any("rr")}, "right")),
        RuleJoinAssoc<false>);
    add("join_to_cross_if_no_predicate", Join(Any("left"), Any("right")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.join_type == 0 && !e.predicate) {
            m.AddExpression(
                g, MakeBin(LO::kCrossJoin, b.at("left"), b.at("right")));
          }
        });
    add("eliminate_false_selection", Selection(Any()),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          if (EvalConstPred(e.predicate) == ConstTruth::kFalseOrNull) {
            m.AddExpression(
                g, LE{.operation = LO::kEmpty, .children = e.children});
          }
        });
    add("merge_selections", Selection(Selection(Any(), "inner")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          ForEachOp(m, b.at("inner"), LO::kSelection, 0, [&](const LE& in) {
            if (!in.children.empty() && in.children[0] != g) {
              m.AddExpression(
                  g, MakeSel(in.children[0],
                             CanonicalizeConjuncts(BinaryExpressionExp(
                                 *in.predicate, BO::kAnd, *e.predicate))));
            }
          });
        });
    add("push_selection_into_scan", SelectionWithin(0, Scan("scan")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          const GroupId in = b.at("scan");
          const auto has_query = [](auto&& self, const Expr& n) -> bool {
            return n && (n->Type() == TT::kQueryExp ||
                         rg::any_of(ExpressionChildren(n), [&](const Expr& c) {
                           return self(self, c);
                         }));
          };
          if (m.Get(in).sample_barrier || m.Get(g).sample_barrier ||
              !e.predicate || !*e.predicate ||
              has_query(has_query, *e.predicate) ||
              (m.Get(in).filter && !m.MergeScanFilter(g, m.Get(in).filter)) ||
              !m.MergeScanFilter(g, *e.predicate)) {
            return;
          }
          ForEachOp(m, in, LO::kScan, 0,
                    [&](const LE& s) { m.AddExpression(g, s); });
        });
    const auto subtree_blocks_scan_push = [](const Memo& m, GroupId root) {
      std::vector<GroupId> stack{root};
      std::vector<uint8_t> seen(m.GroupCount(), 0);
      while (!stack.empty()) {
        const GroupId cur = stack.back();
        stack.pop_back();
        if (cur >= m.GroupCount() || seen[cur] != 0) continue;
        seen[cur] = 1;
        const Group& cg = m.Get(cur);
        if (cg.sample_barrier) return true;
        for (const LE& ce : cg.expressions) {
          if (OneOf(ce.operation, LO::kOuterJoin, LO::kAntiJoin, LO::kWindow,
                    LO::kAggregation, LO::kLimit, LO::kTopN, LO::kSample,
                    LO::kUnion, LO::kUnionAll, LO::kIntersect,
                    LO::kIntersectAll, LO::kExcept, LO::kExceptAll,
                    LO::kRecursiveCte, LO::kApply, LO::kUnnest) ||
              (ce.operation == LO::kJoin && ce.join_type != 0)) {
            return true;
          }
          for (GroupId ch : ce.children) stack.push_back(ch);
        }
      }
      return false;
    };
    built.Add(Rule(
        "split_selection_over_join", Selection(Join(Any(), Any(), "input")),
        [subtree_blocks_scan_push](const Bindings& b, Memo& m, GroupId g,
                                   const LE& e) {
          const GroupId in = b.at("input");
          if (HasPred(e) && SelectionMayStrengthenSharedScans(m, g) &&
              !subtree_blocks_scan_push(m, in)) {
            PushSingleRelationConjuncts(m, in, *e.predicate);
          }
        }));
    add("push_filter_past_setop", Selection(Any("input")),
        RulePushFilterPastSetop);
    add("push_filter_through_distinct", Selection(Distinct(Any(), "input")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (!HasPred(e) || !SafePlannerExpression(m, *e.predicate)) {
            return;
          }
          const Bld bld{m, g};
          ForEachOp(m, b.at("input"), LO::kDistinct, 1, [&](const LE& d) {
            bld.Emit(MakeUnary(LO::kDistinct,
                               bld.DeriveSel("filter-before-distinct:",
                                             d.children[0], *e.predicate)));
          });
        });
    add("push_projection_through_union", Projection(Any("input")),
        RulePushProjThroughUnion);
    add("push_projection_through_join", Projection(Any("input")),
        RulePushProjThroughJoin);
    add("merge_projections", Projection(Projection(Any(), "inner")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          ForEachOp(m, b.at("inner"), LO::kProjection, 0, [&](const LE& in) {
            if (in.children.empty() || in.children[0] == g) {
              return;
            }
            std::vector<uint8_t> in_safe(in.target_list.size(), 0);
            bool all_in_safe = true;
            for (size_t i = 0; i < in.target_list.size(); ++i) {
              const bool s =
                  in.target_list[i].expression &&
                  SafePlannerExpression(m, in.target_list[i].expression);
              in_safe[i] = s ? 1U : 0U;
              all_in_safe = all_in_safe && s;
            }
            if (!all_in_safe) {
              // Any volatile or potentially-throwing inner output may only be
              // merged when every such output is evaluated strictly (not under
              // a short-circuiting or conditional branch), exactly once, in its
              // original left-to-right order, and before any volatile or
              // potentially-throwing outer operation (preserving evaluation
              // count and first-error order).
              const auto advance = [&](size_t from) {
                while (from < in_safe.size() && in_safe[from] != 0) {
                  ++from;
                }
                return from;
              };
              size_t next_unsafe = advance(0);
              bool seen_outer_unsafe = false;
              bool order_ok = true;
              const auto outer_safe = [&](const Expr& x) {
                const auto rw = RewriteThroughOutputs(x, in.target_list);
                return rw.has_value() && SafePlannerExpression(m, *rw);
              };
              auto visit = [&](auto& self, const Expr& x, bool strict) -> void {
                if (!order_ok || !x) {
                  order_ok = false;
                  return;
                }
                if (IsCol(x)) {
                  const auto it = rg::find_if(in.target_list, [&](const NE& o) {
                    return OutputMatchesColumn(o, ColOf(x));
                  });
                  if (it == in.target_list.end()) {
                    return;
                  }
                  if (rg::find_if(it + 1, in.target_list.end(),
                                  [&](const NE& o) {
                                    return OutputMatchesColumn(o, ColOf(x));
                                  }) != in.target_list.end()) {
                    order_ok = false;
                    return;
                  }
                  const auto idx =
                      static_cast<size_t>(it - in.target_list.begin());
                  if (in_safe[idx] == 0) {
                    if (!strict || seen_outer_unsafe || idx != next_unsafe) {
                      order_ok = false;
                      return;
                    }
                    next_unsafe = advance(idx + 1);
                  }
                  return;
                }
                if (x->Type() == TT::kConstantValue) {
                  return;
                }
                if (x->Type() == TT::kUnaryExp) {
                  const auto& u = x->AsUnaryExpression();
                  self(self, u.Child(), strict);
                  if (!OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull) &&
                      !outer_safe(x)) {
                    seen_outer_unsafe = true;
                  }
                  return;
                }
                if (x->Type() == TT::kBinaryExp) {
                  const auto& bin = x->AsBinaryExpression();
                  const bool sc = OneOf(bin.Op(), BO::kAnd, BO::kOr);
                  self(self, bin.Left(), strict);
                  if (sc && !outer_safe(x)) {
                    seen_outer_unsafe = true;
                  }
                  self(self, bin.Right(), strict && !sc);
                  if (!outer_safe(x)) {
                    seen_outer_unsafe = true;
                  }
                  return;
                }
                for (const Expr& ch : ExpressionChildren(x)) {
                  self(self, ch, false);
                }
                if (!outer_safe(x)) {
                  seen_outer_unsafe = true;
                }
              };
              for (const NE& out : e.target_list) {
                visit(visit, out.expression, true);
                if (!order_ok) {
                  return;
                }
              }
              if (next_unsafe != in_safe.size()) {
                return;
              }
            }
            std::vector<NE> comp;
            for (const NE& out : e.target_list) {
              auto rw = RewriteThroughOutputs(out.expression, in.target_list);
              if (!rw) {
                return;
              }
              comp.emplace_back(out.name, *rw);
            }
            if (!comp.empty()) {
              m.AddExpression(g, MakeProj(in.children[0], std::move(comp),
                                          e.output_schema));
            }
          });
        });
    add("push_selection_through_projection",
        Selection(Projection(Any(), "proj")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (!HasPred(e)) {
            return;
          }
          const Bld bld{m, g};
          ForEachOp(m, b.at("proj"), LO::kProjection, 1, [&](const LE& p) {
            if (!rg::all_of(p.target_list, [&](const NE& ne) {
                  return ne.expression &&
                         SafePlannerExpression(m, ne.expression);
                })) {
              return;
            }
            if (auto rw = RewriteThroughOutputs(*e.predicate, p.target_list);
                rw && *rw && SafePlannerExpression(m, *rw)) {
              bld.Emit(
                  MakeProj(bld.DeriveSel("sel-below-proj:", p.children[0], *rw),
                           p.target_list, p.output_schema));
            }
          });
        });
    add("push_limit_through_projection", Limit(Projection(Any(), "proj")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.with_ties) {
            return;
          }
          const Bld bld{m, g};
          ForEachOp(m, b.at("proj"), LO::kProjection, 0, [&](const LE& p) {
            const GroupId in = p.children[0];
            bld.Emit(MakeProj(
                bld.Derive(m.Get(in).relations,
                           "lim-below-proj:" + GroupIdsTag({in}) +
                               std::to_string(e.limit_count) + ":" +
                               std::to_string(e.limit_offset) + ":no-ties",
                           MakeLimit(in, e.limit_count, e.limit_offset), {in}),
                p.target_list, p.output_schema));
          });
        });
    add("topn_push_through_projection", TopN(Projection(Any(), "proj")),
        RuleTopNPushThroughProj);
    add("union_all_push_limit", Limit(Any("input")), RuleUnionAllPushLimit);
    add("push_selection_through_aggregation",
        Selection(Aggregation(Any(), "agg")), RulePushSelThroughAgg);
    built.Add(Rule("infer_join_predicates", Join(),
                   [subtree_blocks_scan_push](const Bindings&, Memo& m,
                                              GroupId g, const LE& e) {
                     if (e.join_type == 0 && HasPred(e) &&
                         SelectionMayStrengthenSharedScans(m, g) &&
                         !subtree_blocks_scan_push(m, g)) {
                       InferJoinPredicates(m, *e.predicate);
                       for (const Expr& c : SplitConjuncts(*e.predicate)) {
                         if (c && c->Type() == TT::kBinaryExp &&
                             c->AsBinaryExpression().Op() == BO::kOr &&
                             SafePlannerExpression(m, c)) {
                           PushOrLocalConditions(m, c);
                         }
                       }
                     }
                   }));
    add("merge_limits", Limit(Limit(Any(), "inner")), RuleMergeLimits);
    add("sort_merge_of_compatible_orders", Sort(Sort(Any(), "inner")),
        RuleSortMerge);
    add("eliminate_true_selection", Selection(Any("input")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (EvalConstPred(e.predicate) == ConstTruth::kTrue) {
            CopyChildGroupAlternatives(m, g, b.at("input"));
          }
        });
    add_ops("setop_empty_simplification", Pattern::Any(),
            [](const Bindings&, Memo& m, GroupId g, const LE& e) {
              const bool inter =
                  OneOf(e.operation, LO::kIntersect, LO::kIntersectAll);
              if (e.children.size() >= 2 &&
                  (inter ? rg::any_of(e.children,
                                      [&](GroupId c) {
                                        return HasOp(m, c, LO::kEmpty);
                                      })
                         : HasOp(m, e.children.front(), LO::kEmpty))) {
                AddEmptyForGroup(m, g);
              }
            },
            {LO::kIntersect, LO::kIntersectAll, LO::kExcept, LO::kExceptAll});
    add_ops("setop_empty_identity", Pattern::Any(), RuleSetopEmptyIdentity,
            {LO::kUnion, LO::kUnionAll, LO::kExcept, LO::kExceptAll});
    add("union_to_union_all_plus_distinct", Union(),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          const GroupId ua = m.EnsureDerivedGroup(
              m.Get(g).relations,
              "union-all-for-distinct:" + GroupIdsTag(e.children));
          m.AddExpression(
              ua, LE{.operation = LO::kUnionAll, .children = e.children});
          m.AddExpression(g, MakeUnary(LO::kDistinct, ua));
        });
    add("union_all_merge", UnionAll(),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          std::vector<GroupId> flat;
          bool changed = false;
          for (GroupId c : e.children) {
            const auto& ex = m.Get(c).expressions;
            const auto it = rg::find_if(
                ex, [](const LE& x) { return x.operation == LO::kUnionAll; });
            if (it == ex.end()) {
              flat.push_back(c);
            } else {
              flat.insert(flat.end(), it->children.begin(), it->children.end());
              changed = true;
            }
          }
          if (changed && flat.size() >= 2) {
            m.AddExpression(
                g, LE{.operation = LO::kUnionAll, .children = std::move(flat)});
          }
        });
    add("push_filter_through_left_join_left_side",
        Selection(OuterJoin(Any("left"), Any("right"), "join")),
        RulePushFilterThroughLeftJoin);
    add("join_on_false_to_empty", Join(Any("left"), Any("right")),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          if (e.join_type == 0 &&
              EvalConstPred(e.predicate) == ConstTruth::kFalseOrNull) {
            AddEmptyForGroup(m, g);
          }
        });
    add("distinct_over_group_by", Distinct(Aggregation(Any(), "agg")),
        RuleDistinctOverGroupBy);
    add("push_projection_through_aggregation",
        Projection(Aggregation(Any(), "agg")), RulePushProjThroughAgg);
    add("limit_push_through_sort", Limit(Sort(Any(), "sort")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.limit_count == 0 || e.limit_offset != 0) {
            return;
          }
          ForEachOp(m, b.at("sort"), LO::kSort, 1, [&](const LE& s) {
            if (s.children[0] != g) {
              m.AddExpression(g, MakeTopN(s.children[0], s, e.limit_count, 0,
                                          e.with_ties, 0, s.output_schema));
            }
          });
        });
    add("limit_prefix_unordered_window", Limit(Window(Any("input"), "window")),
        RuleLimitPrefixWindow<false>);
    add("limit_prefix_ordered_window",
        Limit(Window(Sort(Any(), "sort"), "window")),
        RuleLimitPrefixWindow<true>);
    add("push_filter_through_sort", Selection(Sort(Any(), "sort")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (!e.predicate) {
            return;
          }
          const Bld bld{m, g};
          ForEachOp(m, b.at("sort"), LO::kSort, 1, [&](const LE& s) {
            if (const GroupId f = bld.DeriveSel(
                    "filter-before-sort:", s.children[0], *e.predicate);
                f != kInvalidGroup) {
              m.AddExpression(g, WithKids(s, {f}));
            }
          });
        });
    add("eliminate_sort_under_unordered_consumer",
        Aggregation(Sort(Any(), "inner")), RuleElimSortUnderAgg);
    add("distinct_over_distinct", Distinct(Distinct(Any(), "inner")),
        [](const Bindings& b, Memo& m, GroupId g, const LE&) {
          ForEachOp(m, b.at("inner"), LO::kDistinct, 1, [&](const LE& in) {
            if (in.children[0] != g) {
              m.AddExpression(g, in);
            }
          });
        });
    add("cross_to_inner_with_predicate",
        Selection(CrossJoin(Any("left"), Any("right"))),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.predicate) {
            m.AddExpression(g, MakeBin(LO::kJoin, b.at("left"), b.at("right"),
                                       e.predicate));
          }
        });
    add_ops("join_empty_simplification", Pattern::Any(),
            [](const Bindings&, Memo& m, GroupId g, const LE& e) {
              const bool preserves_left_on_empty_right =
                  e.operation == LO::kAntiJoin ||
                  (e.operation == LO::kJoin && e.join_type != 0);
              if (e.children.size() >= 2 &&
                  (HasOp(m, e.children[0], LO::kEmpty) ||
                   (!preserves_left_on_empty_right &&
                    HasOp(m, e.children[1], LO::kEmpty)))) {
                AddEmptyForGroup(m, g);
              }
            },
            {LO::kJoin, LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin});
    add_ops("setop_to_existence_join", Pattern::Any(), RuleSetopToExistenceJoin,
            {LO::kIntersect, LO::kExcept});
    add_ops("distinct_and_group_by_interchange", Pattern::Any(),
            RuleDistinctGroupByInterchange, {LO::kDistinct, LO::kAggregation});
    add("self_join_elimination", Join(Any("left"), Any("right")),
        RuleSelfJoinElim);
    add("unique_semi_to_inner", SemiJoin(Any("left"), Any("right")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.operation != LO::kSemiJoin || e.children.size() != 2 ||
              !e.predicate) {
            return;
          }
          const GroupId l = b.at("left"), r = b.at("right");
          const auto& lr = m.Get(l).relations;
          const auto& rr = m.Get(r).relations;
          if (rr.size() == 1 && UnionRels(lr, rr) == m.Get(g).relations &&
              SingleUniqueKeyEquality(m, *e.predicate, lr.empty() ? "" : lr[0],
                                      rr[0], rr[0])) {
            m.AddExpression(g, MakeBin(LO::kJoin, l, r, e.predicate,
                                       e.target_list, e.output_schema));
          }
        });
    add("outer_to_anti_join", Selection(Any("input")), RuleOuterToAntiJoin);
    add("right_to_left_outer_join", OuterJoin(Any("left"), Any("right")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.operation == LO::kOuterJoin && e.children.size() == 2 &&
              e.join_type == 1) {
            m.AddExpression(
                g, MakeBin(LO::kOuterJoin, b.at("right"), b.at("left"),
                           e.predicate, e.target_list, e.output_schema, 0));
          }
        });
    add("full_outer_join_decomposition", OuterJoin(Any("left"), Any("right")),
        RuleFullOuterDecomp);
    add("outer_to_inner_join_on_null_rejecting_filter", Selection(Any("input")),
        RuleOuterToInner);
    add("outer_join_associativity", OuterJoin(Any("input"), Any("c")),
        RuleOuterJoinAssoc);
    add_ops("semi_join_inner_join_reorder", Pattern::Any(),
            RuleSemiJoinInnerJoinReorder, {LO::kJoin, LO::kSemiJoin});
    add("semi_join_commutativity", SemiJoin(Any("inner_semi"), Any("t")),
        RuleSemiLeftRotate<LO::kSemiJoin, false>);
    add("push_selection_through_window", Selection(Any("input")),
        RulePushSelThroughWindow);
    add("infer_filter_from_equivalence_class", Selection(Any("input")),
        RuleInferFilterFromEq);
    add("push_limit_through_left_join", Limit(Any("input")),
        RulePushLimitThroughLeftJoin);
    add("window_halo_topn", TopN(Window(Any(), "window")), RuleWindowHaloTopN);
    add("push_topn_with_ties_through_left_join", TopN(Any("input")),
        RulePushTopNTiesThroughLeftJoin);
    add("merge_adjacent_windows", Window(Any("input")),
        RuleMergeAdjacentWindows);

    rule_detail::RegisterPredicateAndJoinRules(built);
    rule_detail::RegisterAggregateAndDistinctRules(built);
    return built;
  }();
  return rules;
}

bool EnumerateHypergraphPairs(
    size_t n, const std::vector<HyperEdge>& edges,
    const std::vector<ConflictRule>& conflict_rules, size_t max_pairs,
    const std::function<bool(uint64_t, uint64_t)>& on_pair) {
  if (n < 2 || n >= 64) {
    return true;
  }
  const uint64_t full = (uint64_t{1} << n) - 1;
  std::array<uint64_t, 64> bin_adj{};
  std::vector<HyperEdge> hyper_edges;
  for (const HyperEdge& he : edges) {
    const uint64_t u = he.left & full;
    const uint64_t v = he.right & full;
    if (u == 0 || v == 0 || (u & v) != 0) {
      continue;
    }
    if (std::popcount(u) == 1 && std::popcount(v) == 1) {
      const size_t a = static_cast<size_t>(std::countr_zero(u));
      const size_t b = static_cast<size_t>(std::countr_zero(v));
      bin_adj[a] |= v;
      bin_adj[b] |= u;
    } else {
      hyper_edges.push_back(HyperEdge{.left = u, .right = v});
    }
  }
  auto is_connected_subset = [&](uint64_t s) -> bool {
    if (s == 0) {
      return false;
    }
    if (std::popcount(s) == 1) {
      return true;
    }
    uint64_t comp = s & (~s + 1);
    bool progress = true;
    while (progress) {
      progress = false;
      uint64_t next = 0;
      for (uint64_t bits = comp; bits != 0; bits &= bits - 1) {
        next |= bin_adj[static_cast<size_t>(std::countr_zero(bits))];
      }
      next &= (s & ~comp);
      if (next != 0) {
        comp |= next;
        progress = true;
      }
      for (const HyperEdge& he : hyper_edges) {
        const uint64_t fm = he.Full();
        if ((fm & s) != fm) {
          continue;
        }
        if ((fm & comp) != 0 && (fm & ~comp) != 0) {
          comp |= fm;
          progress = true;
        }
      }
    }
    return comp == s;
  };
  auto edge_spans = [&](uint64_t s1, uint64_t s2) -> bool {
    for (uint64_t bits = s1; bits != 0; bits &= bits - 1) {
      if ((bin_adj[static_cast<size_t>(std::countr_zero(bits))] & s2) != 0) {
        return true;
      }
    }
    const uint64_t both = s1 | s2;
    for (const HyperEdge& he : hyper_edges) {
      const uint64_t fm = he.Full();
      if ((fm & both) == fm && (fm & s1) != 0 && (fm & s2) != 0) {
        return true;
      }
    }
    return false;
  };
  auto satisfies_conflicts = [&](uint64_t s1, uint64_t s2) -> bool {
    const uint64_t both = s1 | s2;
    for (const ConflictRule& cr : conflict_rules) {
      if ((both & cr.from) != 0 && (both & cr.to) != cr.to) {
        return false;
      }
    }
    return true;
  };
  auto neighbors = [&](uint64_t s, uint64_t forbidden) -> uint64_t {
    uint64_t nb = 0;
    for (uint64_t bits = s; bits != 0; bits &= bits - 1) {
      nb |= bin_adj[static_cast<size_t>(std::countr_zero(bits))];
    }
    nb &= ~(s | forbidden);
    for (const HyperEdge& he : hyper_edges) {
      const uint64_t fm = he.Full();
      if ((fm & s) != 0 && (fm & forbidden) == 0) {
        const uint64_t rem = fm & ~s;
        if (rem != 0) {
          nb |= (rem & (~rem + 1));
        }
      }
    }
    return nb & full;
  };

  constexpr size_t kMaxVisitedNodes = 32768;
  const size_t max_visits = max_pairs > kMaxVisitedNodes / 16
                                ? kMaxVisitedNodes
                                : std::max<size_t>(4096, max_pairs * 16);
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  const std::atomic<bool>* const cancel_flag = ThreadStatementCancelFlag();
  const auto deadline_expired = [&]() -> bool {
    if (cancel_flag != nullptr &&
        cancel_flag->load(std::memory_order_relaxed)) {
      return true;
    }
    if (deadline_ns <= 0) {
      return false;
    }
    const int64_t now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    return now_ns >= deadline_ns;
  };
  if (deadline_expired()) {
    return false;
  }

  // Exact O(n) enumeration for connected acyclic binary graphs (trees: chains,
  // stars, snowflakes): every connected bipartition (S1, S2) of a tree removes
  // a unique tree edge, avoiding 2^deg(hub) subset enumeration on large stars.
  if (hyper_edges.empty()) {
    size_t deg_sum = 0;
    for (size_t i = 0; i < n; ++i) {
      deg_sum += static_cast<size_t>(std::popcount(bin_adj[i]));
    }
    if (deg_sum == 2 * (n - 1)) {
      std::array<size_t, 64> order{};
      std::array<size_t, 64> parent{};
      std::array<uint64_t, 64> subtree{};
      uint64_t seen = uint64_t{1};
      size_t qlen = 1;
      order[0] = 0;
      parent[0] = 0;
      for (size_t qi = 0; qi < qlen; ++qi) {
        const size_t u = order[qi];
        for (uint64_t nb = bin_adj[u] & ~seen; nb != 0; nb &= nb - 1) {
          const size_t v = static_cast<size_t>(std::countr_zero(nb));
          seen |= uint64_t{1} << v;
          parent[v] = u;
          order[qlen++] = v;
        }
      }
      if (seen == full) {
        for (size_t i = n; i > 0; --i) {
          const size_t v = order[i - 1];
          subtree[v] |= uint64_t{1} << v;
          if (v != 0) {
            subtree[parent[v]] |= subtree[v];
          }
        }
        size_t emitted = 0;
        for (size_t i = 1; i < n; ++i) {
          const uint64_t s2 = subtree[order[i]];
          const uint64_t s1 = full & ~s2;
          if (!satisfies_conflicts(s1, s2)) {
            continue;
          }
          if (emitted >= max_pairs || !on_pair(s1, s2)) {
            return false;
          }
          ++emitted;
        }
        return true;
      }
    }
  }

  size_t emitted = 0;
  size_t visited = 0;
  bool stop = false;
  bool truncated = false;
  std::function<void(uint64_t, uint64_t)> enum_csg = [&](uint64_t s1,
                                                         uint64_t forbidden) {
    if (stop) {
      return;
    }
    if (visited >= max_visits ||
        ((visited & 63U) == 0 && visited > 0 && deadline_expired())) {
      stop = true;
      truncated = true;
      return;
    }
    ++visited;
    const uint64_t s2 = full & ~s1;
    if (s2 != 0 && is_connected_subset(s1) && is_connected_subset(s2) &&
        edge_spans(s1, s2) && satisfies_conflicts(s1, s2)) {
      if (emitted >= max_pairs || !on_pair(s1, s2)) {
        stop = true;
        truncated = true;
        return;
      }
      ++emitted;
    }
    const uint64_t nb = neighbors(s1, forbidden);
    if (nb == 0) {
      return;
    }
    std::vector<uint64_t> nbits;
    for (uint64_t b = nb; b != 0; b &= b - 1) {
      nbits.push_back(b & (~b + 1));
    }
    const uint64_t next_forb = forbidden | nb;
    const size_t k = nbits.size();
    const size_t k_cap = std::min<size_t>(k, 20);
    if (k > k_cap) {
      // Mark incomplete without aborting exploration of the first k_cap
      // neighbors so callers still receive candidate pairs up to the cap.
      truncated = true;
    }
    const uint64_t sub_lim = uint64_t{1} << k_cap;
    for (uint64_t mask = 1; mask < sub_lim && !stop; ++mask) {
      uint64_t add = 0;
      for (size_t i = 0; i < k_cap; ++i) {
        if (((mask >> i) & 1U) != 0) {
          add |= nbits[i];
        }
      }
      if ((s1 | add) != full) {
        enum_csg(s1 | add, next_forb);
      }
    }
  };
  enum_csg(uint64_t{1}, uint64_t{1});
  return !truncated;
}

}  // namespace tinylamb::cascades
