/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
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
#include "common/hash.hpp"
#include "common/literal_like_pattern.hpp"
#include "common/log_message.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/query_parallelism.hpp"
#include "common/statement_deadline.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "executor/detail/cost_model.hpp"
#include "executor/detail/query_memory.hpp"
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
#include "expression/interval_expression.hpp"
#include "expression/lambda_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "expression/window_function_expression.hpp"
#include "plan/cascades_rules_internal.hpp"
#include "plan/join_order/dphyp.hpp"
#include "plan/product_plan.hpp"
#include "type/collation.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/date.hpp"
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

bool ExprStructEq(const Expr& a, const Expr& b);
bool SameExpr(const Expr& a, const Expr& b) { return ExprStructEq(a, b); }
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
bool HasExactBits(const Group& g) {
  return !g.rel_bits.Empty() && g.rel_bits.PopCount() == g.relations.size();
}
bool ChildrenPartitionGroup(const Group& l, const Group& r, const Group& tgt) {
  if (HasExactBits(l) && HasExactBits(r) && HasExactBits(tgt)) {
    return l.rel_bits.Disjoint(r.rel_bits) &&
           l.rel_bits.Union(r.rel_bits) == tgt.rel_bits;
  }
  return RelsDisjoint(l.relations, r.relations) &&
         UnionRels(l.relations, r.relations) == tgt.relations;
}
bool MemoDeadlineExpired() {
  const std::atomic<bool>* const cancel = ThreadStatementCancelFlag();
  if (cancel != nullptr && cancel->load(std::memory_order_relaxed)) {
    return true;
  }
  const int64_t deadline_ns = ThreadStatementDeadlineNs();
  if (deadline_ns <= 0) {
    return false;
  }
  const int64_t now_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count();
  return now_ns >= deadline_ns;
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
        preds.push_back({ColOf(b.Right()).ToString(), FlipComparison(b.Op()),
                         ValOf(b.Left())});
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
      return IsRelationalComparison(op) ? 1 : 3;
    }
    return (lc && rc && IsRelationalComparison(op)) ? 2 : 4;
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

struct NonNullConstEqSet {
  std::string col_key;
  StrSet vals;
  uint8_t rank{2};  // 0 = single '=', 1 = IN, 2 = multi-branch OR.
};

std::optional<NonNullConstEqSet> ExtractNonNullConstEqSet(
    const Expr& e, bool match_unqualified_name) {
  if (!e) {
    return std::nullopt;
  }
  const auto col_key = [match_unqualified_name](const Expr& c) -> std::string {
    if (!c || c->Type() != TT::kColumnValue) {
      return {};
    }
    return match_unqualified_name ? c->AsColumnValue().GetColumnName().name
                                  : ExpressionIdentity(c);
  };
  const auto is_non_null_const = [](const Expr& v) {
    return v && v->Type() == TT::kConstantValue && !ContainsParameterSlot(v) &&
           !v->AsConstantValue().GetValue().IsNull();
  };
  if (e->Type() == TT::kInExp) {
    const auto& in = e->AsInExpression();
    const std::string ck = col_key(in.child_);
    if (ck.empty() || in.list_.empty()) {
      return std::nullopt;
    }
    NonNullConstEqSet out{.col_key = ck, .vals = {}, .rank = 1};
    out.vals.reserve(in.list_.size());
    for (const Expr& item : in.list_) {
      if (!is_non_null_const(item)) {
        return std::nullopt;
      }
      out.vals.insert(ExpressionIdentity(item));
    }
    return out;
  }
  const auto disjs = relational_detail::SplitDisjuncts(e);
  if (disjs.empty()) {
    return std::nullopt;
  }
  NonNullConstEqSet out{
      .col_key = {},
      .vals = {},
      .rank = static_cast<uint8_t>(disjs.size() == 1 ? 0 : 2)};
  out.vals.reserve(disjs.size());
  for (const Expr& d : disjs) {
    if (!d || d->Type() != TT::kBinaryExp ||
        d->AsBinaryExpression().Op() != BO::kEquals) {
      return std::nullopt;
    }
    const auto& b = d->AsBinaryExpression();
    std::string ck;
    const Expr* val = nullptr;
    if (b.Left() && b.Left()->Type() == TT::kColumnValue &&
        is_non_null_const(b.Right())) {
      ck = col_key(b.Left());
      val = &b.Right();
    } else if (b.Right() && b.Right()->Type() == TT::kColumnValue &&
               is_non_null_const(b.Left())) {
      ck = col_key(b.Right());
      val = &b.Left();
    } else {
      return std::nullopt;
    }
    if (ck.empty() || (!out.col_key.empty() && out.col_key != ck)) {
      return std::nullopt;
    }
    out.col_key = std::move(ck);
    out.vals.insert(ExpressionIdentity(*val));
  }
  return out;
}

bool FilterImpliesEqOr(const Expr& filter, const Expr& env,
                       bool match_unqualified_name) {
  if (!filter || !env) {
    return false;
  }
  const auto env_set = ExtractNonNullConstEqSet(env, match_unqualified_name);
  if (!env_set || env_set->vals.empty()) {
    return false;
  }
  const auto col_key = [match_unqualified_name](const Expr& c) -> std::string {
    if (!c || c->Type() != TT::kColumnValue) {
      return {};
    }
    return match_unqualified_name ? c->AsColumnValue().GetColumnName().name
                                  : ExpressionIdentity(c);
  };
  const auto is_subset = [&](const StrSet& sub) {
    return !sub.empty() && sub.size() <= env_set->vals.size() &&
           rg::all_of(sub, [&](const std::string& v) {
             return env_set->vals.contains(v);
           });
  };
  for (const Expr& cand : SplitConjuncts(filter)) {
    if (!cand) {
      continue;
    }
    if (const auto cs = ExtractNonNullConstEqSet(cand, match_unqualified_name);
        cs && cs->col_key == env_set->col_key && is_subset(cs->vals)) {
      return true;
    }
    // Predicate-context IN with NULL entries still rejects every value outside
    // its non-null subset, so skip emitting a redundant wider envelope.
    if (cand->Type() == TT::kInExp) {
      const auto& in = cand->AsInExpression();
      if (!in.child_ || col_key(in.child_) != env_set->col_key ||
          in.list_.empty()) {
        continue;
      }
      bool has_non_null = false;
      bool all_in = true;
      for (const Expr& item : in.list_) {
        if (!item || item->Type() != TT::kConstantValue ||
            ContainsParameterSlot(item)) {
          all_in = false;
          break;
        }
        if (item->AsConstantValue().GetValue().IsNull()) {
          continue;
        }
        has_non_null = true;
        if (!env_set->vals.contains(ExpressionIdentity(item))) {
          all_in = false;
          break;
        }
      }
      if (has_non_null && all_in) {
        return true;
      }
    }
  }
  return false;
}

namespace {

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

struct SetopEqPlan {
  Expr eq{};
  bool alias_sides{false};
  std::vector<Column> left_cols{};
  std::vector<Column> right_cols{};
  std::vector<std::string> out_names{};
};

SetopEqPlan BuildEqualityOnAllColumns(const Memo& memo, const LE& expr,
                                      GroupId lid, GroupId rid) {
  const Group& lg = memo.Get(lid);
  const Group& rg_ = memo.Get(rid);
  const std::string lrel = lg.relations.empty() ? "" : lg.relations.front();
  const std::string rrel = rg_.relations.empty() ? "" : rg_.relations.front();
  // ResolveOffset matches any qualified column against a neutral-schema
  // projection column of the same name at slot 0 in EvalJoinPair's combined
  // schema (e.g. `s1.x <=> s2.x` reads `s1.x` twice). When either side emits a
  // neutral column that collides case-insensitively with the other side,
  // RuleSetopToExistenceJoin wraps both sides in disjoint kCteConsumer aliases
  // so every column in EvalJoinPair's combined schema carries a unique
  // qualifier.
  const auto has_neutral_collision = [&](const Group& a, const Group& b,
                                         const std::string& brel) {
    std::vector<std::string> neutral_a;
    for (const LE& ge : a.expressions) {
      if (!ge.target_list.empty() && ge.output_schema.Name().empty()) {
        for (const NE& ne : ge.target_list) {
          if (!ne.name.empty()) {
            neutral_a.push_back(ne.name);
          } else if (IsCol(ne.expression)) {
            neutral_a.push_back(ColOf(ne.expression).name);
          }
        }
      } else if (ge.output_schema.ColumnCount() > 0 &&
                 ge.output_schema.Name().empty()) {
        for (size_t i = 0; i < ge.output_schema.ColumnCount(); ++i) {
          const Col& cn = ge.output_schema.GetColumn(i).Name();
          if (cn.schema.empty()) {
            neutral_a.push_back(cn.name);
          }
        }
      }
    }
    if (neutral_a.empty()) {
      return false;
    }
    std::vector<std::string> b_names;
    bool has_explicit = false;
    bool has_scan_only = false;
    for (const LE& ge : b.expressions) {
      if (!ge.target_list.empty() || ge.output_schema.ColumnCount() > 0) {
        has_explicit = true;
      } else if (ge.operation == LO::kScan) {
        has_scan_only = true;
      }
      for (const NE& ne : ge.target_list) {
        if (!ne.name.empty()) {
          b_names.push_back(ne.name);
        } else if (IsCol(ne.expression)) {
          b_names.push_back(ColOf(ne.expression).name);
        }
      }
      for (size_t i = 0; i < ge.output_schema.ColumnCount(); ++i) {
        b_names.push_back(ge.output_schema.GetColumn(i).Name().name);
      }
    }
    if ((!has_explicit || has_scan_only) && b.relations.size() == 1 &&
        !brel.empty()) {
      if (const auto si = memo.GetTableSchemas().find(brel);
          si != memo.GetTableSchemas().end()) {
        for (size_t i = 0; i < si->second.ColumnCount(); ++i) {
          b_names.push_back(si->second.GetColumn(i).Name().name);
        }
      }
    }
    return rg::any_of(neutral_a, [&](const std::string& na) {
      return rg::any_of(b_names, [&](const std::string& nb) {
        return IdentifierEquals(na, nb);
      });
    });
  };
  const bool neutral_collision = has_neutral_collision(lg, rg_, rrel) ||
                                 has_neutral_collision(rg_, lg, lrel);
  if (neutral_collision && expr.predicate && *expr.predicate) {
    return {};
  }
  if (expr.predicate && *expr.predicate) {
    return {.eq = CanonicalizeConjuncts(*expr.predicate)};
  }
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
  const auto col_matches_output = [](const NE& ne) {
    if (!IsCol(ne.expression)) {
      return false;
    }
    return ne.name.empty() ||
           IdentifierEquals(ne.name, ColOf(ne.expression).name);
  };
  const auto resolve_with_meta =
      [&](const Group& g, size_t i, Col col,
          const std::string& rel) -> std::optional<std::pair<Col, Column>> {
    std::optional<Column> meta_out;
    const auto it = rg::find_if(
        g.expressions, [](const LE& e) { return !e.target_list.empty(); });
    if (it != g.expressions.end()) {
      if (i >= it->target_list.size() ||
          !col_matches_output(it->target_list[i])) {
        return std::nullopt;
      }
      col = ColOf(it->target_list[i].expression);
      const std::string out_name =
          !it->target_list[i].name.empty() ? it->target_list[i].name : col.name;
      if (const Column* meta = LookupMemoCol(memo, col)) {
        Column c = *meta;
        c.Name() = Col(out_name);
        meta_out = std::move(c);
      } else if (i < it->output_schema.ColumnCount()) {
        Column c = it->output_schema.GetColumn(i);
        c.Name() = Col(out_name);
        meta_out = std::move(c);
      }
    } else if (g.relations.size() == 1 && !rel.empty()) {
      const auto& schemas = memo.GetTableSchemas();
      if (const auto si = schemas.find(rel); si != schemas.end()) {
        if (i >= si->second.ColumnCount()) {
          return std::nullopt;
        }
        col = si->second.GetColumn(i).Name();
        meta_out = si->second.GetColumn(i);
      }
    }
    if (!qualify(col, g, rel)) {
      return std::nullopt;
    }
    if (!meta_out) {
      if (const Column* meta = LookupMemoCol(memo, col)) {
        meta_out = *meta;
      } else {
        meta_out = Column(col.name, VT::kNull);
      }
    }
    return std::pair{std::move(col), std::move(*meta_out)};
  };
  SetopEqPlan out;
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
      const auto lp = resolve_with_meta(lg, i, name, lrel);
      const auto rp = resolve_with_meta(rg_, i, name, rrel);
      if (!lp || !rp || !push(lp->first, rp->first, kt, kt)) {
        return {};
      }
      if (neutral_collision) {
        if (lp->second.Name().name.empty() || rp->second.Name().name.empty()) {
          return {};
        }
        out.left_cols.push_back(lp->second);
        out.right_cols.push_back(rp->second);
        out.out_names.push_back(!name.name.empty() ? name.name
                                                   : lp->second.Name().name);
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
        if (!col_matches_output(lt[i]) || !col_matches_output(rt[i]) ||
            !push(ColOf(lt[i].expression), ColOf(rt[i].expression),
                  std::nullopt, std::nullopt)) {
          return {};
        }
        if (neutral_collision) {
          const Col lc = ColOf(lt[i].expression);
          const Col rc = ColOf(rt[i].expression);
          const std::string ln = !lt[i].name.empty() ? lt[i].name : lc.name;
          const std::string rn = !rt[i].name.empty() ? rt[i].name : rc.name;
          const Column* lm = LookupMemoCol(memo, lc);
          const Column* rm = LookupMemoCol(memo, rc);
          if (ln.empty() || rn.empty() || lm == nullptr || rm == nullptr) {
            return {};
          }
          Column lcol = *lm;
          lcol.Name() = Col(ln);
          Column rcol = *rm;
          rcol.Name() = Col(rn);
          out.left_cols.push_back(std::move(lcol));
          out.right_cols.push_back(std::move(rcol));
          out.out_names.push_back(ln);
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
        if (neutral_collision) {
          if (lc.name.empty() || rc.name.empty()) {
            return {};
          }
          out.left_cols.push_back(ls.GetColumn(i));
          out.right_cols.push_back(rs.GetColumn(i));
          out.out_names.push_back(lc.name);
        }
      }
    }
  }
  if (cs.empty()) {
    return {};
  }
  if (neutral_collision) {
    auto has_dup_name = [](const std::vector<Column>& cols) {
      for (size_t i = 0; i < cols.size(); ++i) {
        for (size_t j = i + 1; j < cols.size(); ++j) {
          if (IdentifierEquals(cols[i].Name().name, cols[j].Name().name)) {
            return true;
          }
        }
      }
      return false;
    };
    if (has_dup_name(out.left_cols) || has_dup_name(out.right_cols)) {
      return {};
    }
    out.alias_sides = true;
    return out;
  }
  out.eq = CanonicalizeConjuncts(CombineConjuncts(cs));
  return out;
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
  } else if (IsRelationalComparison(op) && IsCol(b.Left()) &&
             IsConst(b.Right())) {
    emit(ColOf(b.Left()), op == BO::kEquals, [&](const Col& to) {
      return BinaryExpressionExp(ColumnValueExp(to), op, b.Right());
    });
  } else if (IsRelationalComparison(op) && IsCol(b.Right()) &&
             IsConst(b.Left())) {
    emit(ColOf(b.Right()), op == BO::kEquals, [&](const Col& to) {
      return (norm_eq_left && op == BO::kEquals)
                 ? BinaryExpressionExp(ColumnValueExp(to), op, b.Left())
                 : BinaryExpressionExp(b.Left(), op, ColumnValueExp(to));
    });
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
  const plan_ir::RelBitSet within = memo.RelBits(rels);
  const bool connected = memo.InducedSubgraphConnected(within);
  std::string best = rels.front();
  double largest = -1.0;
  for (const std::string& p : rels) {
    const plan_ir::RelBitSet pm = memo.RelBits({p});
    if (connected && !memo.InducedSubgraphConnected(within.Difference(pm))) {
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
          << static_cast<int>(v.IsUnsigned()) << ':'
          << static_cast<int>(v.IsJson()) << ':'
          << static_cast<int>(v.IsVector()) << ':';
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
        return *this << "param:" << slot->Index() << ':'
                     << static_cast<int>(slot->ExpectedType()) << ':'
                     << slot->UsesPreparedValues() << ';';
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
            << static_cast<int>(a.Having()) << ':'
            << static_cast<int>(a.GetPartialMode()) << ':';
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
    case TT::kIntervalExp: {
      const auto& iv = e->AsIntervalExpression();
      const IntervalValue& v = iv.GetIntervalValue();
      ((*this << iv.Amount() << ':').Str(iv.Unit()) << ':').Str(iv.RawAmount());
      return *this << ':' << v.months << ':' << v.days << ':' << v.nanos;
    }
    case TT::kLambdaExp: {
      const auto& lm = e->AsLambdaExpression();
      *this << lm.Parameters().size() << ':';
      for (const std::string& p : lm.Parameters()) {
        Str(p) << ';';
      }
      return E(lm.Body());
    }
    default:
      return Str(e->ToString());
  }
}

struct StructHasher {
  uint64_t h{0x9E3779B97F4A7C15ULL};

  void U64(uint64_t v) noexcept {
    h = HashCombine64(h, SplitMix64Finalizer(v));
  }
  void I64(int64_t v) noexcept { U64(static_cast<uint64_t>(v)); }
  void Bool(bool v) noexcept { U64(v ? 1ULL : 0ULL); }
  void Str(std::string_view sv) noexcept {
    h = HashCombine64(h, HashBytes64(sv));
  }
  void OptSize(std::optional<size_t> v) noexcept {
    Bool(v.has_value());
    if (v) {
      U64(static_cast<uint64_t>(*v));
    }
  }
  void OptBool(std::optional<bool> v) noexcept {
    U64(!v ? 0ULL : (*v ? 1ULL : 2ULL));
  }
  void Val(const Value& v) noexcept {  // NOLINT(misc-no-recursion)
    const uint64_t meta = (static_cast<uint64_t>(v.type) << 16) |
                          (static_cast<uint64_t>(v.Collation()) << 8) |
                          (v.IsUnsigned() ? 1ULL : 0ULL) |
                          (v.IsJson() ? 2ULL : 0ULL) |
                          (v.IsVector() ? 4ULL : 0ULL);
    U64(meta);
    switch (v.type) {
      case VT::kNull:
        return;
      case VT::kInt64:
      case VT::kDate:
      case VT::kTime:
        I64(v.value.int_value);
        return;
      case VT::kTimestamp:
      case VT::kDatetime:
        I64(v.value.timestamp_value.seconds);
        I64(v.value.timestamp_value.nanos);
        return;
      case VT::kInterval: {
        const IntervalValue& iv = v.AsInterval();
        I64(iv.months);
        I64(iv.days);
        I64(iv.nanos);
        return;
      }
      case VT::kDouble:
        U64(std::bit_cast<uint64_t>(v.value.double_value));
        return;
      case VT::kNumeric:
        I64(v.value.numeric_value.RawHi());
        U64(v.value.numeric_value.RawLo());
        U64(v.value.numeric_value.Scale());
        return;
      case VT::kVarChar:
      case VT::kBytes:
        Str(v.value.varchar_value);
        return;
      case VT::kArray:
        U64(v.ArrayElements().size());
        for (const Value& el : v.ArrayElements()) {
          Val(el);
        }
        Str(v.ArrayElementSqlType());
        return;
      case VT::kStruct:
        U64(v.StructFields().size());
        for (const auto& [name, field] : v.StructFields()) {
          Str(name);
          Val(field);
        }
        return;
    }
  }
  void E(const Expr& e);
  void List(const std::vector<Expr>& list) {
    U64(list.size());
    for (const Expr& e : list) {
      E(e);
    }
  }
  void Orders(const std::vector<WindowOrderTerm>& terms) {
    U64(terms.size());
    for (const auto& t : terms) {
      E(t.expression);
      Bool(t.ascending);
      OptBool(t.nulls_first);
    }
  }
  void ColMeta(const Column& col) {  // NOLINT(misc-no-recursion)
    Str(col.Name().schema);
    Str(col.Name().name);
    const uint64_t packed =
        (static_cast<uint64_t>(col.Type()) & 0xFFULL) |
        ((static_cast<uint64_t>(col.GetConstraint().ctype) & 0xFFULL) << 8) |
        (static_cast<uint64_t>(col.GetCollation()) << 16) |
        (static_cast<uint64_t>(col.IntegerBits()) << 24) |
        (static_cast<uint64_t>(col.NumericPrecision()) << 32) |
        (static_cast<uint64_t>(col.NumericScale()) << 40) |
        ((static_cast<uint64_t>(col.GetDeclaredNumericKind()) & 0xFFULL)
         << 48) |
        (col.IsNotNull() ? (1ULL << 56) : 0ULL) |
        (col.IsUnsigned() ? (1ULL << 57) : 0ULL) |
        (col.IsVector() ? (1ULL << 58) : 0ULL) |
        (col.IsBool() ? (1ULL << 59) : 0ULL);
    U64(packed);
    U64(col.VectorDimension());
    U64(col.MaxLength());
    const auto def = col.DefaultValue();
    Bool(def.has_value());
    if (def.has_value()) {
      Val(*def);
    }
    const auto& nested = col.NestedColumns();
    U64(nested.size());
    for (const Column& ch : nested) {
      ColMeta(ch);
    }
  }
  [[nodiscard]] uint64_t Finish() const noexcept {
    return SplitMix64Finalizer(h);
  }
};

void StructHasher::E(const Expr& e) {  // NOLINT(misc-no-recursion)
  if (!e) {
    U64(0xFFFFFFFFFFFFFFFFULL);
    return;
  }
  U64(static_cast<uint64_t>(e->Type()));
  switch (e->Type()) {
    case TT::kColumnValue:
      Str(ColOf(e).schema);
      Str(ColOf(e).name);
      return;
    case TT::kConstantValue:
      if (const auto* slot = dynamic_cast<const ParameterSlot*>(e.get())) {
        U64(1);
        U64(slot->Index());
        U64(static_cast<uint64_t>(slot->ExpectedType()));
        Bool(slot->UsesPreparedValues());
        return;
      }
      U64(0);
      Val(ValOf(e));
      return;
    case TT::kBinaryExp: {
      const auto& b = e->AsBinaryExpression();
      U64(static_cast<uint64_t>(b.Op()));
      E(b.Left());
      E(b.Right());
      return;
    }
    case TT::kUnaryExp: {
      const auto& u = e->AsUnaryExpression();
      U64(static_cast<uint64_t>(u.Op()));
      E(u.Child());
      return;
    }
    case TT::kAggregateExp: {
      const auto& a = e->AsAggregateExpression();
      U64(static_cast<uint64_t>(a.GetType()));
      Bool(a.Distinct());
      U64(static_cast<uint64_t>(a.GetNullHandling()));
      U64(static_cast<uint64_t>(a.Having()));
      U64(static_cast<uint64_t>(a.GetPartialMode()));
      E(a.Child());
      E(a.HavingCondition());
      E(a.SecondaryArg());
      List(a.TrailingArgs());
      E(a.WhereFilter());
      Str(a.ArrayElementSqlType());
      OptSize(a.InnerLimit());
      Orders(a.InnerOrderBy());
      List(a.InnerGroupBy());
      return;
    }
    case TT::kFunctionCallExp: {
      const auto& fn = e->AsFunctionCallExpression();
      Str(fn.FuncName());
      List(fn.Args());
      return;
    }
    case TT::kQueryExp: {
      const auto& q = e->AsQueryExpression();
      Bool(q.Query() != nullptr);
      if (q.Query()) {
        Str(q.Query()->Fingerprint());
      }
      Bool(q.Exists());
      Bool(q.Negated());
      U64(static_cast<uint64_t>(q.Op()));
      U64(static_cast<uint64_t>(q.Mode()));
      Bool(q.ArrayResult());
      Str(q.ArrayElementSqlType());
      E(q.Test());
      return;
    }
    case TT::kWindowFunctionExp: {
      const auto& w = e->AsWindowFunctionCallExpression();
      Str(w.function);
      Bool(w.distinct);
      Bool(w.respect_nulls);
      Bool(w.ignore_nulls);
      List(w.args);
      E(w.where_filter);
      List(w.partition_by);
      Orders(w.order_by);
      U64(static_cast<uint64_t>(w.frame_unit));
      U64(static_cast<uint64_t>(w.frame_start.type));
      E(w.frame_start.offset);
      U64(static_cast<uint64_t>(w.frame_end.type));
      E(w.frame_end.offset);
      Bool(w.has_frame);
      U64(static_cast<uint64_t>(w.exclusion));
      OptSize(w.inner_limit);
      Orders(w.inner_order_by);
      return;
    }
    case TT::kCastExp: {
      const auto& c = e->AsCastExpression();
      Str(c.TargetTypeName());
      U64(static_cast<uint64_t>(c.TargetValueType()));
      Bool(c.ReturnNullOnError());
      E(c.Child());
      return;
    }
    case TT::kCaseExp: {
      const auto& c = e->AsCaseExpression();
      Bool(c.IsFromIf());
      U64(c.when_clauses_.size());
      for (const auto& [cond, then_e] : c.when_clauses_) {
        E(cond);
        E(then_e);
      }
      E(c.else_clause_);
      return;
    }
    case TT::kInExp: {
      const auto& in = e->AsInExpression();
      E(in.child_);
      List(in.list_);
      return;
    }
    case TT::kArrayExp: {
      const auto& a = e->AsArrayExpression();
      Str(a.ElementSqlType());
      List(a.Elements());
      return;
    }
    case TT::kIntervalExp: {
      const auto& iv = e->AsIntervalExpression();
      const IntervalValue& v = iv.GetIntervalValue();
      I64(iv.Amount());
      Str(iv.Unit());
      Str(iv.RawAmount());
      I64(v.months);
      I64(v.days);
      I64(v.nanos);
      return;
    }
    case TT::kLambdaExp: {
      const auto& lm = e->AsLambdaExpression();
      U64(lm.Parameters().size());
      for (const std::string& p : lm.Parameters()) {
        Str(p);
      }
      E(lm.Body());
      return;
    }
    default:
      U64(static_cast<uint64_t>(reinterpret_cast<std::uintptr_t>(e.get())));
      return;
  }
}

bool ValueStructEq(const Value& a,
                   const Value& b) noexcept {  // NOLINT(misc-no-recursion)
  if (a.type != b.type || a.Collation() != b.Collation() ||
      a.IsUnsigned() != b.IsUnsigned() || a.IsJson() != b.IsJson() ||
      a.IsVector() != b.IsVector()) {
    return false;
  }
  switch (a.type) {
    case VT::kNull:
      return true;
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return a.value.int_value == b.value.int_value;
    case VT::kTimestamp:
    case VT::kDatetime:
      return a.value.timestamp_value.seconds ==
                 b.value.timestamp_value.seconds &&
             a.value.timestamp_value.nanos == b.value.timestamp_value.nanos;
    case VT::kInterval: {
      const IntervalValue& ia = a.AsInterval();
      const IntervalValue& ib = b.AsInterval();
      return ia.months == ib.months && ia.days == ib.days &&
             ia.nanos == ib.nanos;
    }
    case VT::kDouble:
      return std::bit_cast<uint64_t>(a.value.double_value) ==
             std::bit_cast<uint64_t>(b.value.double_value);
    case VT::kNumeric:
      return a.value.numeric_value.RawHi() == b.value.numeric_value.RawHi() &&
             a.value.numeric_value.RawLo() == b.value.numeric_value.RawLo() &&
             a.value.numeric_value.Scale() == b.value.numeric_value.Scale();
    case VT::kVarChar:
    case VT::kBytes:
      return a.value.varchar_value == b.value.varchar_value;
    case VT::kArray: {
      const auto& ea = a.ArrayElements();
      const auto& eb = b.ArrayElements();
      if (ea.size() != eb.size() ||
          a.ArrayElementSqlType() != b.ArrayElementSqlType()) {
        return false;
      }
      for (size_t i = 0; i < ea.size(); ++i) {
        if (!ValueStructEq(ea[i], eb[i])) {
          return false;
        }
      }
      return true;
    }
    case VT::kStruct: {
      const auto& fa = a.StructFields();
      const auto& fb = b.StructFields();
      if (fa.size() != fb.size()) {
        return false;
      }
      for (size_t i = 0; i < fa.size(); ++i) {
        if (fa[i].first != fb[i].first ||
            !ValueStructEq(fa[i].second, fb[i].second)) {
          return false;
        }
      }
      return true;
    }
  }
  return false;
}

bool ExprListStructEq(const std::vector<Expr>& a, const std::vector<Expr>& b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (!ExprStructEq(a[i], b[i])) {
      return false;
    }
  }
  return true;
}

bool OrdersStructEq(const std::vector<WindowOrderTerm>& a,
                    const std::vector<WindowOrderTerm>& b) {
  if (a.size() != b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (a[i].ascending != b[i].ascending ||
        a[i].nulls_first != b[i].nulls_first ||
        !ExprStructEq(a[i].expression, b[i].expression)) {
      return false;
    }
  }
  return true;
}

bool ColumnStructEq(const Column& a,
                    const Column& b) {  // NOLINT(misc-no-recursion)
  if (a.Name().schema != b.Name().schema || a.Name().name != b.Name().name ||
      a.Type() != b.Type() ||
      a.GetConstraint().ctype != b.GetConstraint().ctype ||
      a.IsNotNull() != b.IsNotNull() || a.IsUnsigned() != b.IsUnsigned() ||
      a.GetCollation() != b.GetCollation() ||
      a.IntegerBits() != b.IntegerBits() ||
      a.NumericPrecision() != b.NumericPrecision() ||
      a.NumericScale() != b.NumericScale() || a.IsVector() != b.IsVector() ||
      a.VectorDimension() != b.VectorDimension() ||
      a.MaxLength() != b.MaxLength() || a.IsBool() != b.IsBool() ||
      a.GetDeclaredNumericKind() != b.GetDeclaredNumericKind()) {
    return false;
  }
  const auto da = a.DefaultValue();
  const auto db = b.DefaultValue();
  if (da.has_value() != db.has_value() ||
      (da.has_value() && !ValueStructEq(*da, *db))) {
    return false;
  }
  const auto& na = a.NestedColumns();
  const auto& nb = b.NestedColumns();
  if (na.size() != nb.size()) {
    return false;
  }
  for (size_t i = 0; i < na.size(); ++i) {
    if (!ColumnStructEq(na[i], nb[i])) {
      return false;
    }
  }
  return true;
}

bool ExprStructEq(const Expr& a, const Expr& b) {  // NOLINT(misc-no-recursion)
  if (a.get() == b.get()) {
    return true;
  }
  if (!a || !b || a->Type() != b->Type()) {
    return false;
  }
  switch (a->Type()) {
    case TT::kColumnValue:
      return ColOf(a).schema == ColOf(b).schema &&
             ColOf(a).name == ColOf(b).name;
    case TT::kConstantValue: {
      const auto* sa = dynamic_cast<const ParameterSlot*>(a.get());
      const auto* sb = dynamic_cast<const ParameterSlot*>(b.get());
      if ((sa != nullptr) != (sb != nullptr)) {
        return false;
      }
      if (sa != nullptr) {
        return sa->Index() == sb->Index() &&
               sa->ExpectedType() == sb->ExpectedType() &&
               sa->UsesPreparedValues() == sb->UsesPreparedValues();
      }
      return ValueStructEq(ValOf(a), ValOf(b));
    }
    case TT::kBinaryExp: {
      const auto& ba = a->AsBinaryExpression();
      const auto& bb = b->AsBinaryExpression();
      return ba.Op() == bb.Op() && ExprStructEq(ba.Left(), bb.Left()) &&
             ExprStructEq(ba.Right(), bb.Right());
    }
    case TT::kUnaryExp: {
      const auto& ua = a->AsUnaryExpression();
      const auto& ub = b->AsUnaryExpression();
      return ua.Op() == ub.Op() && ExprStructEq(ua.Child(), ub.Child());
    }
    case TT::kAggregateExp: {
      const auto& aa = a->AsAggregateExpression();
      const auto& ab = b->AsAggregateExpression();
      return aa.GetType() == ab.GetType() && aa.Distinct() == ab.Distinct() &&
             aa.GetNullHandling() == ab.GetNullHandling() &&
             aa.Having() == ab.Having() &&
             aa.GetPartialMode() == ab.GetPartialMode() &&
             aa.InnerLimit() == ab.InnerLimit() &&
             aa.ArrayElementSqlType() == ab.ArrayElementSqlType() &&
             ExprStructEq(aa.Child(), ab.Child()) &&
             ExprStructEq(aa.HavingCondition(), ab.HavingCondition()) &&
             ExprStructEq(aa.SecondaryArg(), ab.SecondaryArg()) &&
             ExprListStructEq(aa.TrailingArgs(), ab.TrailingArgs()) &&
             ExprStructEq(aa.WhereFilter(), ab.WhereFilter()) &&
             OrdersStructEq(aa.InnerOrderBy(), ab.InnerOrderBy()) &&
             ExprListStructEq(aa.InnerGroupBy(), ab.InnerGroupBy());
    }
    case TT::kFunctionCallExp: {
      const auto& fa = a->AsFunctionCallExpression();
      const auto& fb = b->AsFunctionCallExpression();
      return fa.FuncName() == fb.FuncName() &&
             ExprListStructEq(fa.Args(), fb.Args());
    }
    case TT::kQueryExp: {
      const auto& qa = a->AsQueryExpression();
      const auto& qb = b->AsQueryExpression();
      if (qa.Exists() != qb.Exists() || qa.Negated() != qb.Negated() ||
          qa.Op() != qb.Op() || qa.Mode() != qb.Mode() ||
          qa.ArrayResult() != qb.ArrayResult() ||
          qa.ArrayElementSqlType() != qb.ArrayElementSqlType() ||
          !ExprStructEq(qa.Test(), qb.Test())) {
        return false;
      }
      if (qa.Query().get() == qb.Query().get()) {
        return true;
      }
      return qa.Query() && qb.Query() &&
             qa.Query()->Fingerprint() == qb.Query()->Fingerprint();
    }
    case TT::kWindowFunctionExp: {
      const auto& wa = a->AsWindowFunctionCallExpression();
      const auto& wb = b->AsWindowFunctionCallExpression();
      return wa.function == wb.function && wa.distinct == wb.distinct &&
             wa.respect_nulls == wb.respect_nulls &&
             wa.ignore_nulls == wb.ignore_nulls &&
             wa.frame_unit == wb.frame_unit &&
             wa.frame_start.type == wb.frame_start.type &&
             wa.frame_end.type == wb.frame_end.type &&
             wa.has_frame == wb.has_frame && wa.exclusion == wb.exclusion &&
             wa.inner_limit == wb.inner_limit &&
             ExprListStructEq(wa.args, wb.args) &&
             ExprStructEq(wa.where_filter, wb.where_filter) &&
             ExprListStructEq(wa.partition_by, wb.partition_by) &&
             OrdersStructEq(wa.order_by, wb.order_by) &&
             ExprStructEq(wa.frame_start.offset, wb.frame_start.offset) &&
             ExprStructEq(wa.frame_end.offset, wb.frame_end.offset) &&
             OrdersStructEq(wa.inner_order_by, wb.inner_order_by);
    }
    case TT::kCastExp: {
      const auto& ca = a->AsCastExpression();
      const auto& cb = b->AsCastExpression();
      return ca.TargetValueType() == cb.TargetValueType() &&
             ca.ReturnNullOnError() == cb.ReturnNullOnError() &&
             ca.TargetTypeName() == cb.TargetTypeName() &&
             ExprStructEq(ca.Child(), cb.Child());
    }
    case TT::kCaseExp: {
      const auto& ca = a->AsCaseExpression();
      const auto& cb = b->AsCaseExpression();
      if (ca.IsFromIf() != cb.IsFromIf() ||
          ca.when_clauses_.size() != cb.when_clauses_.size()) {
        return false;
      }
      for (size_t i = 0; i < ca.when_clauses_.size(); ++i) {
        if (!ExprStructEq(ca.when_clauses_[i].first,
                          cb.when_clauses_[i].first) ||
            !ExprStructEq(ca.when_clauses_[i].second,
                          cb.when_clauses_[i].second)) {
          return false;
        }
      }
      return ExprStructEq(ca.else_clause_, cb.else_clause_);
    }
    case TT::kInExp: {
      const auto& ia = a->AsInExpression();
      const auto& ib = b->AsInExpression();
      return ExprStructEq(ia.child_, ib.child_) &&
             ExprListStructEq(ia.list_, ib.list_);
    }
    case TT::kArrayExp: {
      const auto& aa = a->AsArrayExpression();
      const auto& ab = b->AsArrayExpression();
      return aa.ElementSqlType() == ab.ElementSqlType() &&
             ExprListStructEq(aa.Elements(), ab.Elements());
    }
    case TT::kIntervalExp: {
      const auto& ia = a->AsIntervalExpression();
      const auto& ib = b->AsIntervalExpression();
      const IntervalValue& va = ia.GetIntervalValue();
      const IntervalValue& vb = ib.GetIntervalValue();
      return ia.Amount() == ib.Amount() && ia.Unit() == ib.Unit() &&
             ia.RawAmount() == ib.RawAmount() && va.months == vb.months &&
             va.days == vb.days && va.nanos == vb.nanos;
    }
    case TT::kLambdaExp: {
      const auto& la = a->AsLambdaExpression();
      const auto& lb = b->AsLambdaExpression();
      return la.Parameters() == lb.Parameters() &&
             ExprStructEq(la.Body(), lb.Body());
    }
    default:
      return false;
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
      "scan",          "join",         "outer_join",   "cross_join",
      "semi_join",     "anti_join",    "selection",    "projection",
      "aggregation",   "sort",         "topn",         "distinct",
      "union",         "union_all",    "intersect",    "intersect_all",
      "except",        "except_all",   "limit",        "empty",
      "values",        "dummy_scan",   "window",       "unnest",
      "recursive_cte", "apply",        "sample",       "derived_plan",
      "cte_anchor",    "cte_producer", "cte_consumer", "vector_search"};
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
  c->SetPartialMode(s.GetPartialMode());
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
    return c && SummarizeEffects(c).SafeToDuplicateOrDrop();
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
void InheritBranchLocal(Memo& m, GroupId derived, GroupId source) {
  if (m.Get(source).branch_local && !m.Get(derived).tag.empty()) {
    m.Get(derived).branch_local = true;
  }
}
bool AttachDerivedScanFilter(Memo& m, GroupId derived, GroupId input,
                             const Expr& predicate) {
  if (derived == kInvalidGroup || input == kInvalidGroup ||
      derived >= m.GroupCount() || input >= m.GroupCount() || !predicate) {
    return false;
  }
  derived = m.FindGroup(derived);
  input = m.FindGroup(input);
  if (derived == input || m.Get(derived).relations.size() != 1 ||
      m.Get(input).sample_barrier || m.Get(derived).sample_barrier ||
      !HasOp(m, input, LO::kScan)) {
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

bool ColumnStructEquals(const Column& a, const Column& b) {
  return ColumnStructEq(a, b);
}

bool ExprStructEquals(const Expression& a, const Expression& b) {
  return ExprStructEq(a, b);
}

std::string LogicalExpression::Fingerprint() const {
  IdBuf out;
  out.Reserve(128);
  (out << LogicalOperatorName(operation) << ':').Str(table);
  for (GroupId c : children) {
    out << ':' << c;
  }
  if (OneOf(operation, LO::kOuterJoin, LO::kUnnest)) {
    out << "#j:" << OuterJoinTypeName(join_type);
  } else if (join_type != 0) {
    out << "#j:" << static_cast<unsigned>(join_type);
  }
  if (predicate && *predicate) {
    (out << "#p:").E(*predicate);
  }
  for (const NE& item : target_list) {
    (out << "#t:").Str(item.name) << '=';
    if (item.expression) {
      out.E(item.expression);
    } else {
      out << "<null>";
    }
  }
  if (OneOf(operation, LO::kSort, LO::kTopN) || !sort_ascending.empty() ||
      !sort_nulls_first.empty()) {
    const size_t nsort = std::max(
        {target_list.size(), sort_ascending.size(), sort_nulls_first.size()});
    out << "#s:" << sort_ascending.size() << ',' << sort_nulls_first.size()
        << ':';
    for (size_t i = 0; i < nsort; ++i) {
      const auto nf = NullsAt(sort_nulls_first, i);
      out << (i < sort_ascending.size() && sort_ascending[i] ? 'a' : 'd')
          << (nf ? (*nf ? 'f' : 'l') : 'd');
    }
  }
  if (OneOf(operation, LO::kLimit, LO::kTopN) || with_ties) {
    out << "#l:" << limit_offset << ',';
    if (limit_count.has_value()) {
      out << *limit_count;
    } else {
      out << "none";
    }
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
    (out << "#derived:").Str(table) << ':';
    if (derived_plan) {
      std::ostringstream dump;
      derived_plan->Dump(dump, 0);
      out.Str(dump.str());
    } else {
      out << "<null>";
    }
  } else if (operation == LO::kVectorSearch) {
    out << "#vs:";
    if (vector_search) {
      out.Str(vector_search->table)
          << ':' << vector_search->vector_col_idx << ':';
      out.Str(vector_search->index_name) << ':';
      out.Str(vector_search->vector_column)
          << ':' << vector_search->top_k << ':' << vector_search->ef_search
          << ':';
      out.Val(vector_search->query_vector) << ':';
      if (vector_search->pushed_where) {
        out.E(vector_search->pushed_where);
      } else {
        out << "<null>";
      }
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
    auto append_col = [&](auto&& self, const Column& col) -> void {
      out.Str(col.Name().ToString())
          << ':' << static_cast<int>(col.Type()) << ':'
          << static_cast<int>(col.GetConstraint().ctype) << ':'
          << col.IsNotNull() << ':' << col.IsUnsigned() << ':'
          << static_cast<int>(col.GetCollation()) << ':'
          << static_cast<int>(col.IntegerBits()) << ':'
          << static_cast<int>(col.NumericPrecision()) << ':'
          << static_cast<int>(col.NumericScale()) << ':' << col.IsVector()
          << ':' << col.VectorDimension() << ':' << col.MaxLength() << ':'
          << col.IsBool() << ':'
          << static_cast<int>(col.GetDeclaredNumericKind());
      const auto def = col.DefaultValue();
      out << ':' << def.has_value();
      if (def.has_value()) {
        out << ':';
        out.Val(*def);
      }
      const auto& nested = col.NestedColumns();
      out << ":n=" << nested.size() << '[';
      for (const Column& ch : nested) {
        self(self, ch);
      }
      out << "];";
    };
    (out << "#sc:").Str(output_schema.Name())
        << ':' << output_schema.ColumnCount() << ':';
    for (size_t i = 0; i < output_schema.ColumnCount(); ++i) {
      append_col(append_col, output_schema.GetColumn(i));
    }
  }
  if (!correlated_columns.empty()) {
    out << "#corr:" << correlated_columns.size() << ':';
    for (const Col& c : correlated_columns) {
      out.Str(c.ToString()) << ';';
    }
  }
  if (demand_guard && *demand_guard) {
    (out << "#dg:").E(*demand_guard);
  }
  if (!mark_column.schema.empty() || !mark_column.name.empty() ||
      mark_null_aware) {
    (out << "#mk:").Str(mark_column.ToString()) << ':' << mark_null_aware;
  }
  const auto evec = [&](std::string_view tag, const std::vector<Expr>& v) {
    out << tag << v.size() << ':';
    for (const Expr& e : v) {
      if (e) {
        out.E(e);
      } else {
        out << "<null>";
      }
      out << ';';
    }
  };
  if (!partition_by.empty()) {
    evec("#pb:", partition_by);
  }
  if (!grouping_sets.empty()) {
    evec("#gs:", grouping_sets);
  }
  if (ranking_limit.has_value()) {
    out << "#rl:" << *ranking_limit;
  }
  if (ranking_limit_slot.has_value()) {
    out << "#rls:" << *ranking_limit_slot;
  }
  if (!unnest_alias.empty()) {
    (out << "#u:").Str(unnest_alias);
  }
  if (!offset_alias.empty()) {
    (out << "#uo:").Str(offset_alias);
  }
  if (!cte_name.empty()) {
    ((out << "#cte:").Str(cte_name) << ':') << depth_limit;
  }
  if (cte_id != plan_ir::kInvalidCteId) {
    out << "#cid:" << cte_id;
  }
  if (depth_spec) {
    (out << "#ds:").Str(depth_spec->column)
        << ':' << depth_spec->lower << ':' << depth_spec->upper;
  }
  if (operation == LO::kRecursiveCte) {
    stmt("#rcte:");
  } else if (operation == LO::kApply) {
    stmt("#apply:");
    out << ':' << static_cast<unsigned>(join_type);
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
    (out << ':' << sample_with_weight << ':').Str(sample_weight_alias)
        << ":pn=" << partition_by.size();
    for (const Expr& p : partition_by) {
      out << ":p=";
      if (p) {
        out.E(p);
      } else {
        out << "<null>";
      }
      out << ';';
    }
  }
  return std::move(out).Take();
}

uint64_t LogicalExpression::StructuralHash() const {
  StructHasher sh;
  sh.U64(static_cast<uint64_t>(operation));
  sh.U64(join_type);
  sh.Str(table);
  sh.U64(children.size());
  for (GroupId c : children) {
    sh.U64(c);
  }
  const Expr pred = (predicate && *predicate) ? *predicate : Expr{};
  sh.E(pred);
  sh.U64(target_list.size());
  for (const NE& item : target_list) {
    sh.Str(item.name);
    sh.E(item.expression);
  }
  sh.U64(sort_ascending.size());
  for (bool asc : sort_ascending) {
    sh.Bool(asc);
  }
  sh.U64(sort_nulls_first.size());
  for (std::optional<bool> nf : sort_nulls_first) {
    sh.OptBool(nf);
  }
  sh.Bool(with_ties);
  if (OneOf(operation, LO::kLimit, LO::kTopN) || with_ties) {
    sh.U64(limit_offset);
    sh.OptSize(limit_count);
    sh.U64(prior_limit_offset);
  }
  if (operation == LO::kDerivedPlan) {
    sh.U64(derived_plan ? derived_plan->ResourceId() : 0ULL);
  } else if (operation == LO::kVectorSearch) {
    sh.Bool(vector_search != nullptr);
    if (vector_search) {
      sh.Str(vector_search->table);
      sh.Str(vector_search->index_name);
      sh.Str(vector_search->vector_column);
      sh.U64(vector_search->vector_col_idx);
      sh.Val(vector_search->query_vector);
      sh.U64(vector_search->top_k);
      sh.U64(vector_search->ef_search);
      sh.E(vector_search->pushed_where);
    }
  } else if (operation == LO::kValues) {
    const auto& rows = ValuesRows();
    sh.U64(rows.size());
    for (const Row& row : rows) {
      sh.U64(row.Count());
      for (size_t c = 0; c < row.Count(); ++c) {
        sh.Val(row[c]);
      }
    }
  }
  sh.U64(output_schema.ColumnCount());
  if (output_schema.ColumnCount() > 0) {
    sh.Str(output_schema.Name());
    for (size_t i = 0; i < output_schema.ColumnCount(); ++i) {
      sh.ColMeta(output_schema.GetColumn(i));
    }
  }
  sh.U64(correlated_columns.size());
  for (const Col& c : correlated_columns) {
    sh.Str(c.schema);
    sh.Str(c.name);
  }
  sh.E((demand_guard && *demand_guard) ? *demand_guard : Expr{});
  sh.Str(mark_column.schema);
  sh.Str(mark_column.name);
  sh.Bool(mark_null_aware);
  sh.List(partition_by);
  sh.List(grouping_sets);
  sh.OptSize(ranking_limit);
  sh.OptSize(ranking_limit_slot);
  sh.Str(unnest_alias);
  sh.Str(offset_alias);
  sh.Str(cte_name);
  sh.U64(cte_id);
  sh.U64(depth_limit);
  sh.Bool(depth_spec.has_value());
  if (depth_spec) {
    sh.Str(depth_spec->column);
    sh.I64(depth_spec->lower);
    sh.I64(depth_spec->upper);
  }
  sh.Bool(relational_statement != nullptr);
  if (relational_statement) {
    sh.Str(relational_statement->Fingerprint());
  }
  if (operation == LO::kSample) {
    sh.U64(static_cast<uint64_t>(sample_method));
    sh.U64(static_cast<uint64_t>(sample_unit));
    sh.E(sample_size);
    sh.E((sample_seed && *sample_seed) ? *sample_seed : Expr{});
    sh.Bool(sample_with_weight);
    sh.Str(sample_weight_alias);
  }
  return sh.Finish();
}

bool LogicalExpression::StructurallyEquals(const LogicalExpression& o) const {
  if (this == &o) {
    return true;
  }
  if (operation != o.operation || join_type != o.join_type ||
      with_ties != o.with_ties || mark_null_aware != o.mark_null_aware ||
      mark_column.schema != o.mark_column.schema ||
      mark_column.name != o.mark_column.name || children != o.children ||
      table != o.table || target_list.size() != o.target_list.size() ||
      sort_ascending != o.sort_ascending ||
      sort_nulls_first != o.sort_nulls_first ||
      ranking_limit != o.ranking_limit ||
      ranking_limit_slot != o.ranking_limit_slot ||
      unnest_alias != o.unnest_alias || offset_alias != o.offset_alias ||
      cte_name != o.cte_name || cte_id != o.cte_id ||
      depth_limit != o.depth_limit ||
      output_schema.ColumnCount() != o.output_schema.ColumnCount() ||
      correlated_columns.size() != o.correlated_columns.size() ||
      depth_spec.has_value() != o.depth_spec.has_value() ||
      (relational_statement != nullptr) !=
          (o.relational_statement != nullptr)) {
    return false;
  }
  if ((OneOf(operation, LO::kLimit, LO::kTopN) || with_ties) &&
      (limit_offset != o.limit_offset || limit_count != o.limit_count ||
       prior_limit_offset != o.prior_limit_offset)) {
    return false;
  }
  if (depth_spec && (depth_spec->column != o.depth_spec->column ||
                     depth_spec->lower != o.depth_spec->lower ||
                     depth_spec->upper != o.depth_spec->upper)) {
    return false;
  }
  for (size_t i = 0; i < correlated_columns.size(); ++i) {
    if (correlated_columns[i].schema != o.correlated_columns[i].schema ||
        correlated_columns[i].name != o.correlated_columns[i].name) {
      return false;
    }
  }
  const Expr pa = (predicate && *predicate) ? *predicate : Expr{};
  const Expr pb = (o.predicate && *o.predicate) ? *o.predicate : Expr{};
  if (!ExprStructEq(pa, pb)) {
    return false;
  }
  const Expr dga = (demand_guard && *demand_guard) ? *demand_guard : Expr{};
  const Expr dgb =
      (o.demand_guard && *o.demand_guard) ? *o.demand_guard : Expr{};
  if (!ExprStructEq(dga, dgb)) {
    return false;
  }
  for (size_t i = 0; i < target_list.size(); ++i) {
    if (target_list[i].name != o.target_list[i].name ||
        !ExprStructEq(target_list[i].expression, o.target_list[i].expression)) {
      return false;
    }
  }
  if (!ExprListStructEq(partition_by, o.partition_by) ||
      !ExprListStructEq(grouping_sets, o.grouping_sets)) {
    return false;
  }
  if (operation == LO::kDerivedPlan) {
    const uint64_t ida = derived_plan ? derived_plan->ResourceId() : 0ULL;
    const uint64_t idb = o.derived_plan ? o.derived_plan->ResourceId() : 0ULL;
    if (ida != idb) {
      return false;
    }
  } else if (operation == LO::kVectorSearch) {
    if ((vector_search != nullptr) != (o.vector_search != nullptr)) {
      return false;
    }
    if (vector_search != nullptr &&
        (vector_search->table != o.vector_search->table ||
         vector_search->index_name != o.vector_search->index_name ||
         vector_search->vector_column != o.vector_search->vector_column ||
         vector_search->vector_col_idx != o.vector_search->vector_col_idx ||
         vector_search->top_k != o.vector_search->top_k ||
         vector_search->ef_search != o.vector_search->ef_search ||
         !ValueStructEq(vector_search->query_vector,
                        o.vector_search->query_vector) ||
         !ExprStructEq(vector_search->pushed_where,
                       o.vector_search->pushed_where))) {
      return false;
    }
  } else if (operation == LO::kValues) {
    if (!(shared_values && shared_values == o.shared_values)) {
      const auto& ra = ValuesRows();
      const auto& rb = o.ValuesRows();
      if (ra.size() != rb.size()) {
        return false;
      }
      for (size_t r = 0; r < ra.size(); ++r) {
        if (ra[r].Count() != rb[r].Count()) {
          return false;
        }
        for (size_t c = 0; c < ra[r].Count(); ++c) {
          if (!ValueStructEq(ra[r][c], rb[r][c])) {
            return false;
          }
        }
      }
    }
  }
  if (output_schema.ColumnCount() > 0) {
    if (output_schema.Name() != o.output_schema.Name()) {
      return false;
    }
    for (size_t i = 0; i < output_schema.ColumnCount(); ++i) {
      if (!ColumnStructEq(output_schema.GetColumn(i),
                          o.output_schema.GetColumn(i))) {
        return false;
      }
    }
  }
  if (operation == LO::kSample) {
    if (sample_method != o.sample_method || sample_unit != o.sample_unit ||
        sample_with_weight != o.sample_with_weight ||
        sample_weight_alias != o.sample_weight_alias ||
        !ExprStructEq(sample_size, o.sample_size) ||
        !ExprStructEq(
            (sample_seed && *sample_seed) ? *sample_seed : Expr{},
            (o.sample_seed && *o.sample_seed) ? *o.sample_seed : Expr{})) {
      return false;
    }
  }
  if (relational_statement &&
      relational_statement.get() != o.relational_statement.get() &&
      relational_statement->Fingerprint() !=
          o.relational_statement->Fingerprint()) {
    return false;
  }
  return true;
}

void AppendGroupKey(std::string& key, const StrVec& relations) {
  for (const std::string& r : relations) {
    AppendLen(key, r);
    key.push_back(';');
  }
}
std::string Memo::GroupKey(const StrVec& relations) {
  std::string key;
  key.reserve(relations.size() * 32);
  AppendGroupKey(key, relations);
  return key;
}
StatusOr<GroupId> Memo::TryBuild(const StrVec& relations) {
  return TryBuild(relations, {});
}
plan_ir::TableOccId Memo::EnsureTableOccurrence(const std::string& rel) {
  if (const auto it = table_occ_by_rel_.find(rel);
      it != table_occ_by_rel_.end()) {
    return it->second;
  }
  std::string phys_name = rel;
  if (const auto si = table_schemas_.find(rel);
      si != table_schemas_.end() && !si->second.Name().empty()) {
    phys_name = si->second.Name();
  }
  const plan_ir::TableOccId occ =
      column_registry_.RegisterTable(std::move(phys_name), rel);
  table_occ_by_rel_.emplace(rel, occ);
  if (const auto si = table_schemas_.find(rel); si != table_schemas_.end()) {
    for (size_t i = 0; i < si->second.ColumnCount(); ++i) {
      const Column& col = si->second.GetColumn(i);
      column_registry_.RegisterColumn(occ, col.Name().name, rel,
                                      plan_ir::ColumnMeta::FromColumn(col));
    }
  }
  return occ;
}

void Memo::RegisterKnownSchemaColumns() {
  for (const auto& [rel, occ] : table_occ_by_rel_) {
    const auto si = table_schemas_.find(rel);
    if (si == table_schemas_.end()) {
      continue;
    }
    for (size_t i = 0; i < si->second.ColumnCount(); ++i) {
      const Column& col = si->second.GetColumn(i);
      column_registry_.RegisterColumn(occ, col.Name().name, rel,
                                      plan_ir::ColumnMeta::FromColumn(col));
    }
  }
}

std::optional<plan_ir::TableOccId> Memo::TableOccFor(
    std::string_view rel) const {
  if (const auto it = table_occ_by_rel_.find(std::string(rel));
      it != table_occ_by_rel_.end()) {
    return it->second;
  }
  return std::nullopt;
}

std::optional<plan_ir::ColumnId> Memo::ResolveColumnId(
    const ColumnName& col, const StrVec* scope_rels) const {
  if (col.name.empty()) {
    return std::nullopt;
  }
  if (!col.schema.empty()) {
    if (const auto occ = TableOccFor(col.schema)) {
      return column_registry_.FindColumn(*occ, col.name);
    }
    return column_registry_.FindColumn(col.schema, col.name);
  }
  if (scope_rels != nullptr) {
    std::optional<plan_ir::ColumnId> found;
    for (const std::string& r : *scope_rels) {
      const auto occ = TableOccFor(r);
      if (!occ) {
        return std::nullopt;
      }
      if (const auto cid = column_registry_.FindColumn(*occ, col.name)) {
        if (found.has_value() && *found != *cid) {
          return std::nullopt;
        }
        found = cid;
      }
    }
    return found;
  }
  return column_registry_.FindColumn("", col.name);
}

bool Memo::ValidateSubsetSchemaCompatible(const Group& tgt,
                                          const LE& expr) const {
  // Fail closed unless an established output schema exists on `tgt` and `expr`
  // provides an explicit, fully compatible output_schema.
  const Schema* ref = nullptr;
  for (const LE& existing : tgt.expressions) {
    if (existing.output_schema.ColumnCount() > 0) {
      ref = &existing.output_schema;
      break;
    }
  }
  if (ref == nullptr || expr.output_schema.ColumnCount() == 0 ||
      expr.output_schema.ColumnCount() != ref->ColumnCount()) {
    return false;
  }
  auto cols_compatible = [&](auto&& self, const Column& a,
                             const Column& b) -> bool {
    if (a.Type() != b.Type() || a.IsUnsigned() != b.IsUnsigned() ||
        a.GetCollation() != b.GetCollation() ||
        a.NumericScale() != b.NumericScale() || a.IsVector() != b.IsVector() ||
        a.VectorDimension() != b.VectorDimension()) {
      return false;
    }
    const auto& na = a.NestedColumns();
    const auto& nb = b.NestedColumns();
    if (na.size() != nb.size()) {
      return false;
    }
    for (size_t k = 0; k < na.size(); ++k) {
      if (!self(self, na[k], nb[k])) {
        return false;
      }
    }
    return true;
  };
  for (size_t i = 0; i < ref->ColumnCount(); ++i) {
    const Column& a = ref->GetColumn(i);
    const Column& b = expr.output_schema.GetColumn(i);
    if (!cols_compatible(cols_compatible, a, b)) {
      return false;
    }
    const auto ida = ResolveColumnId(a.Name(), &tgt.relations);
    const auto idb = ResolveColumnId(b.Name(), &tgt.relations);
    if (ida.has_value() && idb.has_value()) {
      if (*ida != *idb) {
        return false;
      }
    } else if (a.Name() != b.Name()) {
      return false;
    }
  }
  return true;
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
  if (relation_index_.empty()) {
    for (size_t i = 0; i < norm.size(); ++i) {
      relation_index_.emplace(norm[i], i);
      EnsureTableOccurrence(norm[i]);
    }
  } else if (!ContainsRelation(norm)) {
    return bad("join graph relations differ from the existing memo");
  }
  conjuncts_.clear();
  conjunct_bits_.clear();
  conjunct_root_only_.clear();
  conjuncts_.reserve(conjuncts.size());
  conjunct_bits_.reserve(conjuncts.size());
  conjunct_root_only_.reserve(conjuncts.size());
  for (const ConjunctInfo& info : conjuncts) {
    plan_ir::RelBitSet bits;
    bool outside = false;
    for (const std::string& r : info.relations) {
      if (const auto it = relation_index_.find(r);
          it != relation_index_.end()) {
        bits.Set(it->second);
      } else {
        outside = true;
      }
    }
    conjunct_bits_.push_back(std::move(bits));
    conjunct_root_only_.push_back(outside ? 1 : 0);
    conjuncts_.push_back(info.conjunct);
  }
  const plan_ir::RelBitSet build_bits = RelBits(norm);
  for (Group& g : groups_) {
    if (!g.tag.empty() || IsMergedAway(g.id) ||
        !g.rel_bits.IsSubsetOf(build_bits)) {
      continue;
    }
    bool changed = false;
    if (g.relations.size() == 1) {
      if (const Expr ref = ScanFilterFor(g); !SameExpr(g.filter, ref)) {
        EraseGroupCongruence(g.id);
        g.filter = ref;
        ++g.filter_version;
        InsertGroupCongruence(g.id);
        changed = true;
      }
    } else if (g.relations.size() > 1) {
      for (size_t ei = 0; ei < g.expressions.expressions_.size(); ++ei) {
        LE& e = g.expressions.expressions_[ei];
        if (e.operation != LO::kJoin || e.join_type != 0 ||
            e.children.size() != 2) {
          continue;
        }
        const Expr ref =
            JoinConditionFor(Get(e.children[0]), Get(e.children[1]));
        if (!SameExpr(e.predicate.value_or(Expr{}), ref)) {
          const uint64_t old_h = expr_hashes_[g.id][ei];
          EraseGroupExpr(g.id, ei, old_h);
          congruence_table_.Erase(CongruenceHash(g, old_h),
                                  ExprLoc{.group = g.id, .index = ei});
          e.predicate = ref ? OptExpr(ref) : std::nullopt;
          const uint64_t nh = e.StructuralHash();
          expr_hashes_[g.id][ei] = nh;
          InsertGroupExpr(g.id, ei, nh);
          if (IsCongruenceEligible(g, e) &&
              rg::none_of(e.children, [&](GroupId ch) {
                return ch < groups_.size() &&
                       groups_[ch].tag.starts_with("mv_");
              })) {
            congruence_table_.Insert(CongruenceHash(g, nh),
                                     ExprLoc{.group = g.id, .index = ei});
          }
          changed = true;
        }
      }
    }
    if (changed) {
      g.logical_properties_expression_count.reset();
      g.logical_properties_stale = true;
      ++revision_;
      touched_groups_.push_back(g.id);
      InvalidateLogicalPropertyDependents(g.id);
      DeriveLogicalProperties(g.id);
    }
  }
  return TryEnsureGroup(rels);
}
StatusOr<plan_ir::RelBitSet> Memo::TryRelBits(const StrVec& relations) const {
  plan_ir::RelBitSet bits;
  for (const std::string& r : relations) {
    const auto it = relation_index_.find(r);
    if (it == relation_index_.end()) {
      return StatusError(StatusCode::kNotExists,
                         "relation outside the join graph: " + r);
    }
    bits.Set(it->second);
  }
  return bits;
}
plan_ir::RelBitSet Memo::RelBits(const StrVec& relations) const {
  const auto m = TryRelBits(relations);
  if (!m.HasValue()) {
    LOG(WARN) << "Memo::RelBits: " << m.GetStatus().GetMessage();
    return {};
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
    if (conjunct_root_only_[i] == 0U && conjunct_bits_[i] == g.rel_bits) {
      out.push_back(conjuncts_[i]);
    }
  }
  return out.empty() ? nullptr : CanonicalizeConjuncts(CombineConjuncts(out));
}
Expr Memo::JoinConditionFor(const Group& l, const Group& r) const {
  const plan_ir::RelBitSet u = l.rel_bits.Union(r.rel_bits);
  std::vector<Expr> out;
  for (size_t i = 0; i < conjuncts_.size(); ++i) {
    const plan_ir::RelBitSet& m = conjunct_bits_[i];
    if (conjunct_root_only_[i] == 0U && !m.Empty() && m.IsSubsetOf(u) &&
        !m.IsSubsetOf(l.rel_bits) && !m.IsSubsetOf(r.rel_bits)) {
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
  Expr next = CanonicalizeConjuncts(
      tgt.filter ? BinaryExpressionExp(tgt.filter, BO::kAnd, pred) : pred);
  if (auto cs = SplitConjuncts(next); cs.size() >= 2) {
    std::vector<uint8_t> drop(cs.size(), 0);
    bool any_dropped = false;
    for (size_t lo = 0; lo < cs.size();) {
      if (!SafePlannerPushdownExpression(*this, cs[lo])) {
        ++lo;
        continue;
      }
      size_t hi = lo + 1;
      while (hi < cs.size() && SafePlannerPushdownExpression(*this, cs[hi])) {
        ++hi;
      }
      if (hi - lo >= 2) {
        std::vector<std::optional<NonNullConstEqSet>> sets(hi - lo);
        size_t count = 0;
        for (size_t k = lo; k < hi; ++k) {
          sets[k - lo] =
              ExtractNonNullConstEqSet(cs[k], /*match_unqualified_name=*/true);
          if (sets[k - lo].has_value()) {
            ++count;
          }
        }
        if (count >= 2) {
          for (size_t i = lo; i < hi; ++i) {
            const auto& si = sets[i - lo];
            if (!si.has_value()) {
              continue;
            }
            for (size_t j = lo; j < hi; ++j) {
              if (i == j || drop[j] != 0 || !sets[j - lo].has_value()) {
                continue;
              }
              const auto& sj = *sets[j - lo];
              if (sj.col_key != si->col_key ||
                  sj.vals.size() > si->vals.size() ||
                  !rg::all_of(sj.vals, [&](const std::string& v) {
                    return si->vals.contains(v);
                  })) {
                continue;
              }
              if (sj.vals.size() < si->vals.size() || sj.rank < si->rank ||
                  (sj.rank == si->rank && j < i)) {
                drop[i] = 1;
                any_dropped = true;
                break;
              }
            }
          }
        }
      }
      lo = hi;
    }
    if (any_dropped) {
      std::vector<Expr> kept;
      kept.reserve(cs.size());
      for (size_t i = 0; i < cs.size(); ++i) {
        if (drop[i] == 0) {
          kept.push_back(std::move(cs[i]));
        }
      }
      next = CanonicalizeConjuncts(CombineConjuncts(kept));
    }
  }
  if (!SameExpr(tgt.filter, next)) {
    const GroupId gid = tgt.id;
    EraseGroupCongruence(gid);
    tgt.filter = next;
    ++tgt.filter_version;
    InsertGroupCongruence(gid);
    tgt.logical_properties_expression_count.reset();
    tgt.logical_properties_stale = true;
    ++revision_;
    touched_groups_.push_back(gid);
    InvalidateLogicalPropertyDependents(gid);
    DeriveLogicalProperties(gid);
  }
  return true;
}
bool Memo::CutConnected(const plan_ir::RelBitSet& left_bits,
                        const plan_ir::RelBitSet& within) const {
  const plan_ir::RelBitSet rm = within.Difference(left_bits);
  if (left_bits.Empty() || rm.Empty()) {
    return false;
  }
  for (size_t i = 0; i < conjunct_bits_.size(); ++i) {
    const plan_ir::RelBitSet& m = conjunct_bits_[i];
    if (conjunct_root_only_[i] == 0U && m.Intersects(left_bits) &&
        m.Intersects(rm) && m.IsSubsetOf(within)) {
      return true;
    }
  }
  return false;
}
bool Memo::HasBinarySpanningGraph() const {
  plan_ir::RelBitSet all;
  for (const auto& [rel, idx] : relation_index_) {
    (void)rel;
    if (!aux_relation_bits_.Test(idx)) {
      all.Set(idx);
    }
  }
  const size_t n_rels = all.PopCount();
  if (n_rels <= 1) {
    return n_rels == 1;
  }
  plan_ir::RelBitSet seen = plan_ir::RelBitSet::Single(*all.MinBit());
  plan_ir::RelBitSet frontier = seen;
  while (!frontier.Empty()) {
    plan_ir::RelBitSet nb;
    for (size_t i = 0; i < conjunct_bits_.size(); ++i) {
      const plan_ir::RelBitSet& m = conjunct_bits_[i];
      if (conjunct_root_only_[i] == 0U && m.PopCount() == 2 &&
          m.IsSubsetOf(all) && m.Intersects(frontier)) {
        nb = nb.Union(m.Difference(frontier));
      }
    }
    frontier = nb.Difference(seen);
    seen = seen.Union(frontier);
  }
  return seen == all;
}
bool Memo::HasColumnEqualityConjunct() const {
  for (size_t i = 0; i < conjuncts_.size() && i < conjunct_bits_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U || conjunct_bits_[i].PopCount() < 2 ||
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
plan_ir::RelBitSet Memo::NeighborBits(const plan_ir::RelBitSet& subset,
                                      const plan_ir::RelBitSet& within) const {
  plan_ir::RelBitSet nb;
  if (subset.Empty() || within.Empty()) {
    return nb;
  }
  for (size_t i = 0; i < conjunct_bits_.size(); ++i) {
    const plan_ir::RelBitSet& m = conjunct_bits_[i];
    if (conjunct_root_only_[i] == 0U && m.PopCount() >= 2 &&
        m.IsSubsetOf(within) && m.Intersects(subset)) {
      nb = nb.Union(m.Difference(subset));
    }
  }
  return nb;
}
bool Memo::InducedSubgraphConnected(const plan_ir::RelBitSet& within) const {
  const size_t cnt = within.PopCount();
  if (cnt <= 1) {
    return cnt == 1;
  }
  plan_ir::RelBitSet seen = plan_ir::RelBitSet::Single(*within.MinBit());
  plan_ir::RelBitSet frontier = seen;
  while (!frontier.Empty()) {
    frontier = NeighborBits(frontier, within).Difference(seen);
    seen = seen.Union(frontier);
  }
  return seen == within;
}
bool Memo::ClaimJoinEnumeration(GroupId g) {
  if (g >= groups_.size()) {
    return false;
  }
  g = FindGroupCompress(g);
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
std::vector<GroupId> Memo::DrainInvalidatedGroups() {
  std::vector<GroupId> out;
  std::swap(out, invalidated_groups_);
  return out;
}
GroupId Memo::FindGroup(GroupId g) const noexcept {
  if (g >= group_parent_.size()) {
    return g;
  }
  while (g < group_parent_.size() && group_parent_[g] != g) {
    g = group_parent_[g];
  }
  return g;
}
GroupId Memo::FindGroupCompress(GroupId g) noexcept {
  if (g >= group_parent_.size()) {
    return g;
  }
  GroupId root = g;
  while (group_parent_[root] != root) {
    root = group_parent_[root];
  }
  while (group_parent_[g] != root) {
    const GroupId next = group_parent_[g];
    group_parent_[g] = root;
    g = next;
  }
  return root;
}
bool Memo::IsMergedAway(GroupId g) const noexcept {
  return g < group_parent_.size() && FindGroup(g) != g;
}
void Memo::EnsureGroupSlot(GroupId id) {
  while (group_parent_.size() <= id) {
    const GroupId next = group_parent_.size();
    group_parent_.push_back(next);
  }
  if (use_list_.size() <= id) {
    use_list_.resize(id + 1);
  }
  if (expr_hashes_.size() <= id) {
    expr_hashes_.resize(id + 1);
  }
}
bool Memo::CheckMemoLimits(bool adding_group, size_t est_bytes) {
  if (adding_group && max_memo_groups_ > 0 &&
      groups_.size() >= max_memo_groups_) {
    if (!limit_reached_) {
      LOG(WARN) << "Cascades memo reached max_memo_groups (" << max_memo_groups_
                << ")";
    }
    limit_reached_ = true;
    degraded_ = true;
    return false;
  }
  if (!adding_group && max_memo_exprs_ > 0 &&
      total_expressions_ >= max_memo_exprs_) {
    if (!limit_reached_) {
      LOG(WARN) << "Cascades memo reached max_memo_exprs (" << max_memo_exprs_
                << ")";
    }
    limit_reached_ = true;
    degraded_ = true;
    return false;
  }
  if ((++memo_ops_ & 63U) == 0 && MemoDeadlineExpired()) {
    limit_reached_ = true;
    degraded_ = true;
    return false;
  }
  if (est_bytes > 0 && !mem_charge_.TryAccount(est_bytes)) {
    if (!limit_reached_) {
      LOG(WARN) << "Cascades memo reached process query memory limit";
    }
    limit_reached_ = true;
    degraded_ = true;
    return false;
  }
  return true;
}
void Memo::ExprLocBucket::Insert(uint64_t key, ExprLoc loc) {
  if (!primary.try_emplace(key, loc).second) {
    overflow.emplace_back(key, loc);
  }
}
void Memo::ExprLocBucket::Erase(uint64_t key, ExprLoc loc) {
  const auto it = primary.find(key);
  if (it == primary.end()) {
    return;
  }
  if (it->second == loc) {
    for (size_t i = 0; i < overflow.size(); ++i) {
      if (overflow[i].first == key) {
        it->second = overflow[i].second;
        overflow[i] = overflow.back();
        overflow.pop_back();
        return;
      }
    }
    primary.erase(it);
    return;
  }
  for (size_t i = 0; i < overflow.size(); ++i) {
    if (overflow[i].first == key && overflow[i].second == loc) {
      overflow[i] = overflow.back();
      overflow.pop_back();
      return;
    }
  }
}
uint64_t Memo::GroupExprHash(GroupId group, uint64_t expr_hash) noexcept {
  return HashCombine64(SplitMix64(group), expr_hash);
}
bool Memo::HasGroupExpr(GroupId group, uint64_t expr_hash,
                        const LE& expr) const {
  if (group >= groups_.size() || group >= expr_hashes_.size()) {
    return false;
  }
  const uint64_t key = GroupExprHash(group, expr_hash);
  return expr_table_
      .FindIf(key,
              [&](ExprLoc loc) {
                return loc.group == group &&
                       loc.index < groups_[group].expressions.size() &&
                       expr_hashes_[group][loc.index] == expr_hash &&
                       groups_[group].expressions[loc.index].StructurallyEquals(
                           expr);
              })
      .has_value();
}
void Memo::InsertGroupExpr(GroupId group, size_t index, uint64_t expr_hash) {
  expr_table_.Insert(GroupExprHash(group, expr_hash),
                     ExprLoc{.group = group, .index = index});
}
void Memo::EraseGroupExpr(GroupId group, size_t index, uint64_t expr_hash) {
  expr_table_.Erase(GroupExprHash(group, expr_hash),
                    ExprLoc{.group = group, .index = index});
}
bool Memo::IsCongruenceEligible(const Group& group, const LE& expr) {
  if (group.sample_barrier || group.branch_local ||
      group.tag.starts_with("mv_")) {
    return false;
  }
  // kScan is excluded until Group::filter moves into ScanOp::filter because
  // callers may invoke MergeScanFilter after AddExpression(g, kScan).
  if (OneOf(expr.operation, LO::kScan, LO::kSample, LO::kDerivedPlan,
            LO::kVectorSearch, LO::kCteAnchor, LO::kCteProducer,
            LO::kCteConsumer) ||
      expr.relational_statement != nullptr) {
    return false;
  }
  const auto unsafe_expr = [](const Expr& x) {
    return x && (ContainsVolatileCall(x) || ExpressionContainsQuery(x));
  };
  if (unsafe_expr(group.filter) ||
      (HasPred(expr) && unsafe_expr(*expr.predicate)) ||
      unsafe_expr(expr.sample_size) ||
      (expr.sample_seed && unsafe_expr(*expr.sample_seed)) ||
      rg::any_of(expr.target_list,
                 [&](const NE& t) { return unsafe_expr(t.expression); }) ||
      rg::any_of(expr.partition_by, unsafe_expr) ||
      rg::any_of(expr.grouping_sets, unsafe_expr)) {
    return false;
  }
  return true;
}
uint64_t Memo::CongruenceHash(const Group& group, uint64_t expr_hash) {
  StructHasher sh;
  sh.U64(group.relations.size());
  for (const std::string& r : group.relations) {
    sh.Str(r);
  }
  sh.E(group.filter);
  sh.U64(expr_hash);
  return sh.Finish();
}
GroupId Memo::FindCongruentGroup(const Group& group, uint64_t expr_hash,
                                 const LE& expr, uint64_t ck) const {
  const auto hit = congruence_table_.FindIf(ck, [&](ExprLoc loc) {
    if (loc.group >= groups_.size() || loc.group == group.id ||
        IsMergedAway(loc.group)) {
      return false;
    }
    const Group& og = groups_[loc.group];
    if (og.sample_barrier || og.branch_local ||
        loc.index >= og.expressions.size() ||
        expr_hashes_[loc.group][loc.index] != expr_hash) {
      return false;
    }
    return og.relations == group.relations &&
           SameExpr(og.filter, group.filter) &&
           og.expressions[loc.index].StructurallyEquals(expr);
  });
  return hit ? hit->group : kInvalidGroup;
}
void Memo::EraseGroupCongruence(GroupId group) {
  if (group >= groups_.size() || group >= expr_hashes_.size()) {
    return;
  }
  const Group& grp = groups_[group];
  for (size_t i = 0; i < grp.expressions.size(); ++i) {
    congruence_table_.Erase(CongruenceHash(grp, expr_hashes_[group][i]),
                            ExprLoc{.group = group, .index = i});
  }
}
void Memo::InsertGroupCongruence(GroupId group) {
  if (group >= groups_.size() || group >= expr_hashes_.size()) {
    return;
  }
  const Group& grp = groups_[group];
  for (size_t i = 0; i < grp.expressions.size(); ++i) {
    if (IsCongruenceEligible(grp, grp.expressions[i]) &&
        rg::none_of(grp.expressions[i].children, [&](GroupId ch) {
          return ch < groups_.size() && groups_[ch].tag.starts_with("mv_");
        })) {
      congruence_table_.Insert(CongruenceHash(grp, expr_hashes_[group][i]),
                               ExprLoc{.group = group, .index = i});
    }
  }
}
std::pair<GroupId, GroupId> Memo::OrderMergePair(GroupId a,
                                                 GroupId b) const noexcept {
  const bool a_untagged = groups_[a].tag.empty();
  const bool b_untagged = groups_[b].tag.empty();
  if (a_untagged != b_untagged) {
    return a_untagged ? std::pair{a, b} : std::pair{b, a};
  }
  return a <= b ? std::pair{a, b} : std::pair{b, a};
}
void Memo::RecordUse(GroupId parent, const std::vector<GroupId>& children) {
  for (GroupId c : children) {
    if (c >= groups_.size() || c == parent) {
      continue;
    }
    EnsureGroupSlot(c);
    if (!Has(use_list_[c], parent)) {
      use_list_[c].push_back(parent);
    }
    if (!Has(groups_[c].logical_property_dependents, parent)) {
      groups_[c].logical_property_dependents.push_back(parent);
    }
  }
}
void Memo::RewriteGroupExpressionsForMerge(
    GroupId raw_parent, std::vector<std::pair<GroupId, GroupId>>* pending) {
  const GroupId p = FindGroupCompress(raw_parent);
  if (p >= groups_.size()) {
    return;
  }
  Group& pg = groups_[p];
  std::vector<LE> old_exprs;
  std::vector<uint64_t> old_hashes;
  old_exprs.swap(pg.expressions.expressions_);
  old_hashes.swap(expr_hashes_[p]);
  for (size_t i = 0; i < old_exprs.size(); ++i) {
    EraseGroupExpr(p, i, old_hashes[i]);
    congruence_table_.Erase(CongruenceHash(pg, old_hashes[i]),
                            ExprLoc{.group = p, .index = i});
  }
  bool changed = false;
  for (size_t i = 0; i < old_exprs.size(); ++i) {
    LE& e = old_exprs[i];
    bool self_loop = false;
    bool expr_changed = false;
    for (GroupId& ch : e.children) {
      const GroupId canon = FindGroupCompress(ch);
      if (canon != ch) {
        changed = true;
        expr_changed = true;
        ch = canon;
      }
      if (canon == p) {
        self_loop = true;
      }
    }
    if (self_loop) {
      changed = true;
      if (total_expressions_ > 0) {
        --total_expressions_;
      }
      continue;
    }
    const uint64_t h = expr_changed ? e.StructuralHash() : old_hashes[i];
    if (HasGroupExpr(p, h, e)) {
      changed = true;
      if (total_expressions_ > 0) {
        --total_expressions_;
      }
      continue;
    }
    const size_t new_idx = pg.expressions.size();
    RecordUse(p, e.children);
    pg.expressions.PushBack(std::move(e));
    expr_hashes_[p].push_back(h);
    InsertGroupExpr(p, new_idx, h);
    if (IsCongruenceEligible(pg, pg.expressions[new_idx]) &&
        rg::none_of(pg.expressions[new_idx].children, [&](GroupId ch) {
          return ch < groups_.size() && groups_[ch].tag.starts_with("mv_");
        })) {
      const uint64_t ck = CongruenceHash(pg, h);
      const GroupId other =
          FindCongruentGroup(pg, h, pg.expressions[new_idx], ck);
      if (other != kInvalidGroup && other != p) {
        pending->push_back(OrderMergePair(other, p));
      }
      congruence_table_.Insert(ck, ExprLoc{.group = p, .index = new_idx});
    }
  }
  if (changed) {
    ++pg.merge_epoch;
    pg.logical_properties_expression_count.reset();
    pg.logical_properties_stale = true;
    ++revision_;
    touched_groups_.push_back(p);
    invalidated_groups_.push_back(p);
    InvalidateLogicalPropertyDependents(p);
  }
}
GroupId Memo::MergeGroups(GroupId raw_keep, GroupId raw_drop) {
  if (raw_keep >= groups_.size() || raw_drop >= groups_.size()) {
    return raw_keep < groups_.size() ? FindGroupCompress(raw_keep)
                                     : kInvalidGroup;
  }
  const GroupId first_keep = FindGroupCompress(raw_keep);
  if (first_keep == FindGroupCompress(raw_drop)) {
    return first_keep;
  }
  std::vector<std::pair<GroupId, GroupId>> pending{{raw_keep, raw_drop}};
  bool first_pair = true;
  while (!pending.empty()) {
    auto [rk, rd] = pending.back();
    pending.pop_back();
    GroupId keep = FindGroupCompress(rk);
    GroupId drop = FindGroupCompress(rd);
    if (keep == drop || keep >= groups_.size() || drop >= groups_.size()) {
      continue;
    }
    if (!first_pair) {
      const auto [nk, nd] = OrderMergePair(keep, drop);
      keep = nk;
      drop = nd;
    }
    first_pair = false;
    EnsureGroupSlot(keep);
    EnsureGroupSlot(drop);
    group_parent_[drop] = keep;
    bool je_changed = false;
    if (drop < join_enumerated_.size() && join_enumerated_[drop] != 0) {
      if (join_enumerated_.size() <= keep) {
        join_enumerated_.resize(keep + 1, 0);
      }
      if (join_enumerated_[keep] == 0) {
        join_enumerated_[keep] = 1;
        je_changed = true;
      }
    }
    Group& kg = groups_[keep];
    Group& dg = groups_[drop];
    // Erase `kg`'s old congruence keys before updating flags/filter
    // so no stale context keys survive in the congruence table.
    const bool new_sample = kg.sample_barrier || dg.sample_barrier;
    const bool new_branch = kg.branch_local || dg.branch_local;
    Expr merged_filter = kg.filter;
    bool filter_changed = false;
    if (dg.filter) {
      const Expr next = CanonicalizeConjuncts(
          kg.filter ? BinaryExpressionExp(kg.filter, BO::kAnd, dg.filter)
                    : dg.filter);
      if (!SameExpr(kg.filter, next)) {
        merged_filter = next;
        filter_changed = true;
      }
    }
    const bool new_preserves =
        !new_sample && !new_branch &&
        ((kg.preserves_base_cardinality && !filter_changed) ||
         (dg.preserves_base_cardinality && SameExpr(merged_filter, dg.filter)));
    const bool preserves_changed =
        new_preserves != kg.preserves_base_cardinality;
    kg.preserves_base_cardinality = new_preserves;
    const bool ctx_changed = (new_sample != kg.sample_barrier) ||
                             (new_branch != kg.branch_local) || filter_changed;
    if (ctx_changed) {
      EraseGroupCongruence(keep);
      kg.sample_barrier = new_sample;
      kg.branch_local = new_branch;
      if (filter_changed) {
        kg.filter = std::move(merged_filter);
        ++kg.filter_version;
      }
      for (size_t i = 0; i < kg.expressions.size(); ++i) {
        if (!IsCongruenceEligible(kg, kg.expressions[i]) ||
            rg::any_of(kg.expressions[i].children, [&](GroupId ch) {
              return ch < groups_.size() && groups_[ch].tag.starts_with("mv_");
            })) {
          continue;
        }
        const uint64_t h = expr_hashes_[keep][i];
        const uint64_t new_ck = CongruenceHash(kg, h);
        const GroupId other =
            FindCongruentGroup(kg, h, kg.expressions[i], new_ck);
        if (other != kInvalidGroup && other != keep) {
          pending.push_back(OrderMergePair(other, keep));
        }
        congruence_table_.Insert(new_ck, ExprLoc{.group = keep, .index = i});
      }
    }
    // Move drop's expressions into keep, canonicalizing children and removing
    // self-loops (`child == keep`).
    std::vector<LE> moved;
    std::vector<uint64_t> moved_hashes;
    moved.swap(dg.expressions.expressions_);
    moved_hashes.swap(expr_hashes_[drop]);
    for (size_t i = 0; i < moved.size(); ++i) {
      EraseGroupExpr(drop, i, moved_hashes[i]);
      congruence_table_.Erase(CongruenceHash(dg, moved_hashes[i]),
                              ExprLoc{.group = drop, .index = i});
    }
    bool added_to_keep = false;
    for (size_t i = 0; i < moved.size(); ++i) {
      LE& oe = moved[i];
      bool self_loop = false;
      bool expr_changed = false;
      for (GroupId& ch : oe.children) {
        const GroupId canon = FindGroupCompress(ch);
        if (canon != ch) {
          expr_changed = true;
          ch = canon;
        }
        if (ch == keep) {
          self_loop = true;
        }
      }
      if (self_loop) {
        if (total_expressions_ > 0) {
          --total_expressions_;
        }
        continue;
      }
      const uint64_t h = expr_changed ? oe.StructuralHash() : moved_hashes[i];
      if (HasGroupExpr(keep, h, oe)) {
        if (total_expressions_ > 0) {
          --total_expressions_;
        }
        continue;
      }
      const size_t new_idx = kg.expressions.size();
      RecordUse(keep, oe.children);
      kg.expressions.PushBack(std::move(oe));
      expr_hashes_[keep].push_back(h);
      InsertGroupExpr(keep, new_idx, h);
      added_to_keep = true;
      if (IsCongruenceEligible(kg, kg.expressions[new_idx]) &&
          rg::none_of(kg.expressions[new_idx].children, [&](GroupId ch) {
            return ch < groups_.size() && groups_[ch].tag.starts_with("mv_");
          })) {
        const uint64_t ck = CongruenceHash(kg, h);
        const GroupId other =
            FindCongruentGroup(kg, h, kg.expressions[new_idx], ck);
        if (other != kInvalidGroup && other != keep) {
          pending.push_back(OrderMergePair(other, keep));
        }
        congruence_table_.Insert(ck, ExprLoc{.group = keep, .index = new_idx});
      }
    }
    if (added_to_keep) {
      ++kg.merge_epoch;
    }
    // Transfer logical property dependents and clear self-reference.
    const bool had_deps = !dg.logical_property_dependents.empty();
    for (GroupId dep : dg.logical_property_dependents) {
      const GroupId cd = FindGroupCompress(dep);
      if (cd != keep && !Has(kg.logical_property_dependents, cd)) {
        kg.logical_property_dependents.push_back(cd);
      }
    }
    dg.logical_property_dependents.clear();
    // Rewrite parent groups referencing `drop` (or `keep` itself if `keep`
    // referenced `drop`) and collect cascading congruence merges.
    std::vector<GroupId> parents;
    parents.swap(use_list_[drop]);
    for (GroupId raw_p : parents) {
      const GroupId cp = FindGroupCompress(raw_p);
      if (cp != keep && !Has(use_list_[keep], cp)) {
        use_list_[keep].push_back(cp);
      }
      RewriteGroupExpressionsForMerge(cp, &pending);
    }
    const bool keep_changed = ctx_changed || added_to_keep ||
                              !parents.empty() || had_deps ||
                              preserves_changed || je_changed;
    const bool drop_join_enum =
        drop < join_enumerated_.size() && join_enumerated_[drop] != 0;
    const bool empty_unreferenced_derived =
        !keep_changed && !dg.tag.empty() && moved.empty() && !drop_join_enum;
    // Avoid re-touching/invalidating `keep` or its ancestors when an empty,
    // unreferenced fresh derived group simply aliases onto `keep` via
    // TryAddExpression (pushing `drop` would resolve to `keep` in
    // drain_memo_events and trigger a full ancestor wipe and frame rebuild).
    if (!empty_unreferenced_derived) {
      invalidated_groups_.push_back(drop);
    }
    if (keep_changed) {
      kg.logical_properties_expression_count.reset();
      kg.logical_properties_stale = true;
      ++revision_;
      touched_groups_.push_back(keep);
      invalidated_groups_.push_back(keep);
      InvalidateLogicalPropertyDependents(keep);
      DeriveLogicalProperties(keep);
    }
  }
  return FindGroupCompress(first_keep);
}
GroupId Memo::FindGroup(const StrVec& relations) const {
  const StrVec rels = NormalizeRels(relations);
  if (rels.empty()) {
    return kInvalidGroup;
  }
  const auto it = groups_by_key_.find(GroupKey(rels));
  return it != groups_by_key_.end() ? FindGroup(it->second) : kInvalidGroup;
}
StatusOr<GroupId> Memo::TryEnsureGroup(
    StrVec relations) {  // NOLINT(misc-no-recursion)
  const StrVec rels = NormalizeRels(std::move(relations));
  if (rels.empty()) {
    return StatusError(StatusCode::kInvalidArgument, "empty memo group");
  }
  const std::string key = GroupKey(rels);
  if (const auto it = groups_by_key_.find(key); it != groups_by_key_.end()) {
    return FindGroupCompress(it->second);
  }
  const size_t grp_bytes = sizeof(Group) + key.size() + 64;
  if (!CheckMemoLimits(/*adding_group=*/true,
                       rels.size() == 1 ? grp_bytes : 0) ||
      !CheckMemoLimits(/*adding_group=*/false)) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "memo limit or deadline exceeded");
  }
  ASSIGN_OR_RETURN(plan_ir::RelBitSet, bits, TryRelBits(rels));
  GroupId lg = kInvalidGroup;
  GroupId rg_ = kInvalidGroup;
  if (rels.size() > 1) {
    // Ensure child groups before inserting `id` so a child failure never
    // leaves an empty parent group, and `id` stays at `groups_.back()` for
    // rollback if inserting the initial join expression fails.
    auto [l, r] =
        ChooseSplit(*this, rels, rels.size() > kMaxJoinEnumerationRelations);
    ASSIGN_OR_RETURN(GroupId, left_g, TryEnsureGroup(std::move(l)));
    ASSIGN_OR_RETURN(GroupId, right_g, TryEnsureGroup(std::move(r)));
    lg = left_g;
    rg_ = right_g;
    if (const auto it = groups_by_key_.find(key); it != groups_by_key_.end()) {
      return FindGroupCompress(it->second);
    }
    if (!CheckMemoLimits(/*adding_group=*/true, grp_bytes) ||
        !CheckMemoLimits(/*adding_group=*/false)) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "memo limit or deadline exceeded");
    }
  }
  const GroupId id = groups_.size();
  EnsureGroupSlot(id);
  groups_by_key_.emplace(key, id);
  groups_.push_back(
      Group{.id = id, .relations = rels, .rel_bits = std::move(bits)});
  const auto rollback = [&]() {
    groups_by_key_.erase(key);
    if (id + 1 == groups_.size()) {
      groups_.pop_back();
      if (group_parent_.size() == id + 1) {
        group_parent_.pop_back();
      }
      if (use_list_.size() == id + 1) {
        use_list_.pop_back();
      }
      if (expr_hashes_.size() == id + 1) {
        expr_hashes_.pop_back();
      }
    }
  };
  if (rels.size() == 1) {
    groups_.back().filter = ScanFilterFor(groups_.back());
  }
  LE init_expr = rels.size() == 1
                     ? LE{.operation = LO::kScan, .table = rels.front()}
                     : NewJoin(lg, rg_);
  StatusOr<bool> added = TryAddExpression(id, std::move(init_expr));
  if (!added.HasValue()) {
    rollback();
    return added.GetStatus();
  }
  if (!added.Value() && (limit_reached_ || degraded_)) {
    rollback();
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "memo expression limit or deadline exceeded");
  }
  return FindGroupCompress(id);
}
GroupId Memo::EnsureGroup(StrVec relations) {
  auto res = TryEnsureGroup(std::move(relations));
  if (!res.HasValue()) {
    LOG(WARN) << "Memo::EnsureGroup: " << res.GetStatus().GetMessage();
    return kInvalidGroup;
  }
  return res.Value();
}
GroupId Memo::EnsureJoinGroup(GroupId left, GroupId right) {
  if (left >= groups_.size() || right >= groups_.size()) {
    return kInvalidGroup;
  }
  left = FindGroupCompress(left);
  right = FindGroupCompress(right);
  if (left == right || !groups_[left].tag.empty() ||
      !groups_[right].tag.empty() ||
      !RelsDisjoint(groups_[left].relations, groups_[right].relations)) {
    return kInvalidGroup;
  }
  StrVec rels = UnionRels(groups_[left].relations, groups_[right].relations);
  const std::string key = GroupKey(rels);
  if (const auto it = groups_by_key_.find(key); it != groups_by_key_.end()) {
    return FindGroupCompress(it->second);
  }
  if (!CheckMemoLimits(/*adding_group=*/true,
                       sizeof(Group) + key.size() + 64) ||
      !CheckMemoLimits(/*adding_group=*/false)) {
    return kInvalidGroup;
  }
  plan_ir::RelBitSet bits =
      groups_[left].rel_bits.Union(groups_[right].rel_bits);
  const GroupId id = groups_.size();
  EnsureGroupSlot(id);
  groups_by_key_.emplace(key, id);
  groups_.push_back(Group{
      .id = id, .relations = std::move(rels), .rel_bits = std::move(bits)});
  const auto rollback = [&]() {
    groups_by_key_.erase(key);
    if (id + 1 == groups_.size()) {
      groups_.pop_back();
      if (group_parent_.size() == id + 1) {
        group_parent_.pop_back();
      }
      if (use_list_.size() == id + 1) {
        use_list_.pop_back();
      }
      if (expr_hashes_.size() == id + 1) {
        expr_hashes_.pop_back();
      }
    }
  };
  StatusOr<bool> added = TryAddExpression(id, NewJoin(left, right));
  if (!added.HasValue() || (!added.Value() && (limit_reached_ || degraded_))) {
    rollback();
    return kInvalidGroup;
  }
  return FindGroupCompress(id);
}
bool Memo::RegisterBaseRelation(const std::string& name) {
  if (name.empty()) {
    return false;
  }
  if (const auto it = relation_index_.find(name); it != relation_index_.end()) {
    aux_relation_bits_.Reset(it->second);
    EnsureTableOccurrence(name);
    return true;
  }
  const size_t idx = relation_index_.size();
  relation_index_.emplace(name, idx);
  EnsureTableOccurrence(name);
  return true;
}
bool Memo::CloneBaseRelationMeta(const std::string& src,
                                 const std::string& dst) {
  if (src.empty() || dst.empty() || !RegisterBaseRelation(dst)) {
    return false;
  }
  if (const auto sit = table_schemas_.find(src); sit != table_schemas_.end()) {
    table_schemas_.try_emplace(dst, sit->second);
    const plan_ir::TableOccId occ = EnsureTableOccurrence(dst);
    for (size_t i = 0; i < sit->second.ColumnCount(); ++i) {
      const Column& col = sit->second.GetColumn(i);
      if (!col.Name().name.empty()) {
        (void)column_registry_.RegisterColumn(
            occ, col.Name().name, dst, plan_ir::ColumnMeta::FromColumn(col));
      }
    }
  }
  if (const auto uit = table_unique_keys_.find(src);
      uit != table_unique_keys_.end()) {
    table_unique_keys_.try_emplace(dst, uit->second);
  }
  if (const auto fit = table_foreign_keys_.find(src);
      fit != table_foreign_keys_.end()) {
    table_foreign_keys_.try_emplace(dst, fit->second);
  }
  if (const auto rit = relation_rows_.find(src); rit != relation_rows_.end()) {
    relation_rows_.try_emplace(dst, rit->second);
  }
  if (const auto urit = unfiltered_relation_rows_.find(src);
      urit != unfiltered_relation_rows_.end()) {
    unfiltered_relation_rows_.try_emplace(dst, urit->second);
  }
  return true;
}
bool Memo::RegisterAuxRelation(const std::string& name) {
  if (relation_index_.contains(name)) {
    return true;
  }
  const size_t idx = relation_index_.size();
  relation_index_.emplace(name, idx);
  aux_relation_bits_.Set(idx);
  EnsureTableOccurrence(name);
  return true;
}
bool Memo::RegisterAuxTableAlias(const std::string& alias,
                                 const std::string& source_rel) {
  if (alias.empty() || !RegisterAuxRelation(alias)) {
    return false;
  }
  aux_table_aliases_.try_emplace(alias, source_rel);
  auto sit = table_schemas_.find(source_rel);
  if (sit == table_schemas_.end()) {
    for (auto it = table_schemas_.begin(); it != table_schemas_.end(); ++it) {
      if (it->second.Name() == source_rel) {
        sit = it;
        break;
      }
    }
  }
  const std::string& resolved_src =
      (sit != table_schemas_.end()) ? sit->first : source_rel;
  if (!table_schemas_.contains(alias) && sit != table_schemas_.end()) {
    table_schemas_.emplace(alias, sit->second);
  }
  if (!table_unique_keys_.contains(alias)) {
    auto uit = table_unique_keys_.find(resolved_src);
    if (uit == table_unique_keys_.end() && resolved_src != source_rel) {
      uit = table_unique_keys_.find(source_rel);
    }
    if (uit != table_unique_keys_.end()) {
      table_unique_keys_.emplace(alias, uit->second);
    }
  }
  if (!relation_rows_.contains(alias)) {
    auto rit = relation_rows_.find(resolved_src);
    if (rit == relation_rows_.end() && resolved_src != source_rel) {
      rit = relation_rows_.find(source_rel);
    }
    if (rit != relation_rows_.end()) {
      relation_rows_.emplace(alias, rit->second);
    }
  }
  if (const auto si = table_schemas_.find(alias); si != table_schemas_.end()) {
    const plan_ir::TableOccId occ = EnsureTableOccurrence(alias);
    for (size_t i = 0; i < si->second.ColumnCount(); ++i) {
      const Column& col = si->second.GetColumn(i);
      column_registry_.RegisterColumn(occ, col.Name().name, alias,
                                      plan_ir::ColumnMeta::FromColumn(col));
    }
  }
  return true;
}
bool Memo::RegisterAuxTableSchema(
    const std::string& alias, const Schema& schema,
    const std::vector<std::vector<std::string>>& unique_keys) {
  if (alias.empty() || !RegisterAuxRelation(alias)) {
    return false;
  }
  const auto [sit, inserted] = table_schemas_.try_emplace(alias, schema);
  if (inserted) {
    const plan_ir::TableOccId occ = EnsureTableOccurrence(alias);
    for (size_t i = 0; i < sit->second.ColumnCount(); ++i) {
      const Column& col = sit->second.GetColumn(i);
      if (!col.Name().name.empty()) {
        (void)column_registry_.RegisterColumn(
            occ, col.Name().name, alias, plan_ir::ColumnMeta::FromColumn(col));
      }
    }
  }
  if (!unique_keys.empty() && !table_unique_keys_.contains(alias)) {
    table_unique_keys_.emplace(alias, unique_keys);
  }
  return true;
}
GroupId Memo::EnsureDerivedGroup(const StrVec& relations,
                                 std::string_view tag) {
  const StrVec norm = NormalizeRels(relations);
  std::string key;
  key.reserve(tag.size() + 16 + (norm.size() * 24));
  AppendLen(key, tag);
  key.push_back('|');
  AppendGroupKey(key, norm);
  if (const auto it = groups_by_key_.find(key); it != groups_by_key_.end()) {
    return FindGroupCompress(it->second);
  }
  if (!CheckMemoLimits(/*adding_group=*/true,
                       sizeof(Group) + key.size() + 64)) {
    return kInvalidGroup;
  }
  plan_ir::RelBitSet bits = RelBits(norm);
  const GroupId id = groups_.size();
  EnsureGroupSlot(id);
  groups_by_key_.emplace(std::move(key), id);
  groups_.push_back(Group{.id = id,
                          .relations = norm,
                          .rel_bits = std::move(bits),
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
  group = FindGroupCompress(group);
  for (GroupId& ch : expr.children) {
    if (ch < groups_.size()) {
      ch = FindGroupCompress(ch);
    }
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
    return (HasExactBits(a) && HasExactBits(b))
               ? a.rel_bits == b.rel_bits
               : (a.relations.size() == b.relations.size() &&
                  rg::all_of(a.relations, [&](const std::string& r) {
                    return Has(b.relations, r);
                  }));
  };
  auto is_subset_rels = [](const Group& sub, const Group& sup) {
    if (sub.relations.empty()) {
      return false;
    }
    return (HasExactBits(sub) && HasExactBits(sup))
               ? sub.rel_bits.IsSubsetOf(sup.rel_bits)
               : rg::all_of(sub.relations, [&](const std::string& r) {
                   return Has(sup.relations, r);
                 });
  };
  const LO op = expr.operation;
  const auto& kids = expr.children;
  if (op == LO::kScan) {
    auto scans = [&](const std::string& r) {
      if (r == expr.table) {
        return true;
      }
      if (const auto ait = aux_table_aliases_.find(r);
          ait != aux_table_aliases_.end() && ait->second == expr.table) {
        return true;
      }
      const auto it = table_schemas_.find(r);
      return it != table_schemas_.end() && it->second.Name() == expr.table;
    };
    const bool is_self_join_win = tgt.tag.starts_with("self_join_win_base:");
    if (expr.table.empty() || !kids.empty() || expr.predicate ||
        !(is_self_join_win ? rg::any_of(tgt.relations, scans)
                           : rg::all_of(tgt.relations, scans))) {
      return bad("scan does not belong to memo group");
    }
  } else if (op == LO::kVectorSearch) {
    if (!kids.empty() || expr.vector_search == nullptr ||
        expr.vector_search->index_name.empty() ||
        expr.vector_search->top_k == 0) {
      return bad("vector_search requires leaf spec with index and top_k > 0");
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
      const Group& l = groups_[kids[0]];
      const Group& r = groups_[kids[1]];
      const bool exact_part = ChildrenPartitionGroup(l, r, tgt);
      const bool je_subset = !rcte && op != LO::kApply &&
                             is_subset_rels(l, tgt) && is_subset_rels(r, tgt) &&
                             ((HasExactBits(l) && HasExactBits(r))
                                  ? l.rel_bits.Disjoint(r.rel_bits)
                                  : RelsDisjoint(l.relations, r.relations)) &&
                             ValidateSubsetSchemaCompatible(tgt, expr);
      if (!exact_part && !je_subset && (!rcte || tgt.tag.empty())) {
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
        (HasExactBits(l) && HasExactBits(r) && HasExactBits(tgt))
            ? (l.rel_bits == tgt.rel_bits ||
               l.rel_bits.Union(r.rel_bits) == tgt.rel_bits)
            : (l.relations == tgt.relations ||
               UnionRels(l.relations, r.relations) == tgt.relations);
    const bool je_subset = !eq && is_subset_rels(l, tgt) &&
                           is_subset_rels(r, tgt) &&
                           ValidateSubsetSchemaCompatible(tgt, expr);
    if (!eq && !je_subset) {
      return bad("join children are not equivalent to group");
    }
  } else if (IsSetOp(op)) {
    if (kids.size() < 2) {
      return bad("set operation needs at least two children");
    }
    bool exact = HasExactBits(tgt);
    plan_ir::RelBitSet cm;
    for (GroupId c : kids) {
      if (!valid(c)) {
        return bad("set operation child group out of range");
      }
      if (c == group) {
        return bad("logical operator references its own group");
      }
      exact = exact && HasExactBits(groups_[c]);
      cm = cm.Union(groups_[c].rel_bits);
    }
    bool ok = exact && cm == tgt.rel_bits;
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
  } else if (op == LO::kCteAnchor) {
    if (kids.size() != 2 || expr.cte_id == plan_ir::kInvalidCteId) {
      return bad("cte_anchor needs producer, body, and valid cte_id");
    }
    if (!valid(kids[0]) || !valid(kids[1])) {
      return bad("cte_anchor child group out of range");
    }
    if (kids[0] == group || kids[1] == group) {
      return bad("logical operator references its own group");
    }
    if (!same_rels(groups_[kids[1]], tgt)) {
      return bad("cte_anchor must preserve consumer scope relation set");
    }
  } else if (op == LO::kCteProducer) {
    if (kids.size() != 1 || expr.cte_id == plan_ir::kInvalidCteId) {
      return bad("cte_producer needs one child and valid cte_id");
    }
    if (!valid(kids[0]) || kids[0] == group) {
      return bad("cte_producer child group invalid");
    }
    if (!same_rels(groups_[kids[0]], tgt)) {
      return bad("cte_producer must preserve body relation set");
    }
  } else if (op == LO::kCteConsumer) {
    if (kids.size() > 1 || (expr.cte_id == plan_ir::kInvalidCteId &&
                            !(kids.size() == 1 && !expr.table.empty()))) {
      return bad(
          "cte_consumer needs valid cte_id (or 1-child non-empty table) and "
          "0 or 1 child");
    }
    if (kids.size() == 1 && (!valid(kids[0]) || kids[0] == group)) {
      return bad("cte_consumer inlined child group invalid");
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
    const bool is_mv_bridge =
        op == LO::kProjection && groups_[kids[0]].tag.starts_with("mv_");
    if (!same_rels(groups_[kids[0]], tgt) && !is_mv_bridge &&
        !(is_subset_rels(groups_[kids[0]], tgt) &&
          ValidateSubsetSchemaCompatible(tgt, expr))) {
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
    if (op == LO::kTopN &&
        (!expr.limit_count.has_value() || *expr.limit_count == 0)) {
      return bad("top-n needs a finite limit");
    }
  }
  const uint64_t expr_hash = expr.StructuralHash();
  if (HasGroupExpr(group, expr_hash, expr)) {
    return false;
  }
  const bool cong_eligible =
      IsCongruenceEligible(tgt, expr) &&
      rg::none_of(expr.children, [&](GroupId ch) {
        return ch < groups_.size() && groups_[ch].tag.starts_with("mv_");
      });
  const uint64_t cong_hash =
      cong_eligible ? CongruenceHash(tgt, expr_hash) : 0ULL;
  if (cong_eligible) {
    const GroupId other = FindCongruentGroup(tgt, expr_hash, expr, cong_hash);
    if (other != kInvalidGroup && other != group) {
      const auto [keep, drop] = OrderMergePair(other, group);
      (void)MergeGroups(keep, drop);
      return true;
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
  const size_t expr_bytes = sizeof(LE) + sizeof(ExprLoc) + sizeof(uint64_t) +
                            (expr.children.size() * sizeof(GroupId)) +
                            (expr.target_list.size() * sizeof(NE)) + 64;
  if (!CheckMemoLimits(/*adding_group=*/false, expr_bytes)) {
    return false;
  }
  if (tgt.logical_properties_expression_count != tgt.expressions.size()) {
    tgt.logical_properties_expression_count.reset();
    tgt.logical_properties_stale = true;
  }
  const size_t new_idx = tgt.expressions.size();
  RecordUse(group, expr.children);
  tgt.expressions.PushBack(std::move(expr));
  expr_hashes_[group].push_back(expr_hash);
  InsertGroupExpr(group, new_idx, expr_hash);
  if (cong_eligible) {
    congruence_table_.Insert(cong_hash,
                             ExprLoc{.group = group, .index = new_idx});
  }
  ++total_expressions_;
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
  return groups_[FindGroup(g)];
}
Group& Memo::Get(GroupId g) {
  if (g >= groups_.size()) {
    throw std::out_of_range("memo group out of range");
  }
  return groups_[FindGroupCompress(g)];
}
size_t Memo::ExpressionCount(GroupId g) const {
  return Get(g).expressions.size();
}
namespace {

JoinKind DecodeLogicalJoinKind(const LE& e) noexcept {
  if (e.operation == LO::kOuterJoin) {
    return e.join_type == 0   ? JoinKind::kLeftOuter
           : e.join_type == 1 ? JoinKind::kRightOuter
                              : JoinKind::kFullOuter;
  }
  if (e.operation == LO::kSemiJoin) {
    return JoinKind::kSemi;
  }
  if (e.operation == LO::kAntiJoin) {
    return e.join_type == 0 ? JoinKind::kAnti : JoinKind::kNullAwareAnti;
  }
  if (e.operation == LO::kJoin) {
    if (e.join_type == static_cast<uint8_t>(JoinKind::kMark)) {
      return JoinKind::kMark;
    }
    if (e.join_type == static_cast<uint8_t>(JoinKind::kSingle)) {
      return JoinKind::kSingle;
    }
  }
  return JoinKind::kInner;
}

bool ColumnIsSingleUnique(const Memo& m, const Col& col) {
  if (col.schema.empty() || col.name.empty()) {
    return false;
  }
  const Column* meta = LookupMemoCol(m, col);
  if (meta != nullptr &&
      (meta->GetConstraint().ctype == Constraint::kPrimaryKey ||
       (meta->GetConstraint().ctype == Constraint::kUnique &&
        meta->IsNotNull()))) {
    return true;
  }
  if ((meta == nullptr && m.GetTableSchemas().empty()) ||
      (meta != nullptr && meta->IsNotNull())) {
    const auto& uks = m.GetTableUniqueKeys();
    if (const auto it = uks.find(col.schema); it != uks.end()) {
      for (const auto& key_cols : it->second) {
        if (key_cols.size() == 1 && key_cols.front() == col.name) {
          return true;
        }
      }
    }
  }
  return false;
}

double EstimateEdgeSelectivity(const Memo& m, const Expr& pred, double lhs_rows,
                               double rhs_rows) {
  if (!pred) {
    return 1.0;
  }
  const double lrows = std::max(1.0, std::isfinite(lhs_rows) ? lhs_rows : 1.0);
  const double rrows = std::max(1.0, std::isfinite(rhs_rows) ? rhs_rows : 1.0);
  double sel = 1.0;
  for (const Expr& c : SplitConjuncts(pred)) {
    if (!c) {
      continue;
    }
    if (const auto eq = MatchColEq(c)) {
      const auto& [c1, c2] = *eq;
      const auto base_rows_of = [&](const Col& col, double fallback) {
        if (col.schema.empty() || !m.ContainsRelation({col.schema})) {
          return fallback;
        }
        const double r = m.UnfilteredRelationRows(col.schema);
        return (std::isfinite(r) && r >= 1.0) ? r : 1.0;
      };
      const double b1 = base_rows_of(c1, lrows);
      const double b2 = base_rows_of(c2, rrows);
      const bool u1 = ColumnIsSingleUnique(m, c1);
      const bool u2 = ColumnIsSingleUnique(m, c2);
      // FK-PK join: divide by the unfiltered unique (PK) side's domain size,
      // not max(|fact|, |dim|), so fact(1M) x dim(10 of 100) estimates 100K
      // rather than collapsing to 10 rows.
      if (u1 && u2) {
        sel *= 1.0 / std::max(b1, b2);
      } else if (u1) {
        sel *= 1.0 / b1;
      } else if (u2) {
        sel *= 1.0 / b2;
      } else if (m.IsProvenOneToOne(c1.schema, c2.schema) ||
                 m.IsProvenOneToOne(c2.schema, c1.schema)) {
        sel *= 1.0 / std::max(b1, b2);
      } else {
        sel *= std::clamp(1.0 / std::sqrt(std::min(b1, b2)), 1e-6, 0.25);
      }
    } else if (c->Type() == TT::kBinaryExp &&
               c->AsBinaryExpression().Op() == BO::kEquals) {
      sel *= 0.1;
    } else {
      sel *= 0.33;
    }
  }
  return std::clamp(sel, 1e-300, 1.0);
}

bool IsUnsafeCdcPredicate(const Memo& m, const Expr& e, const StrVec& scope) {
  if (!e) {
    return false;
  }
  const auto& schemas = m.GetTableSchemas();
  const EffectSummary eff =
      SummarizeEffects(e, [&](const Col& col) -> const Column* {
        if (col.name == "*") {
          return nullptr;
        }
        if (!col.schema.empty()) {
          return LookupMemoCol(m, col);
        }
        const Column* hit = nullptr;
        for (const std::string& r : scope) {
          const auto sit = schemas.find(r);
          if (sit == schemas.end()) {
            return nullptr;
          }
          if (const Column* c = LookupSchemaCol(sit->second, col.name)) {
            if (hit != nullptr) {
              return nullptr;
            }
            hit = c;
          }
        }
        return hit;
      });
  if (!eff.IsPure()) {
    return true;
  }
  return eff.may_throw && SummarizeEffects(e).may_throw;
}

const Column* LookupCdcScopeCol(const Memo& m, const Col& col,
                                const StrVec& scope) {
  if (col.name == "*") {
    return nullptr;
  }
  if (!col.schema.empty()) {
    return LookupMemoCol(m, col);
  }
  const auto& schemas = m.GetTableSchemas();
  const Column* hit = nullptr;
  for (const std::string& r : scope) {
    const auto sit = schemas.find(r);
    if (sit == schemas.end()) {
      return nullptr;
    }
    if (const Column* c = LookupSchemaCol(sit->second, col.name)) {
      if (hit != nullptr) {
        return nullptr;
      }
      hit = c;
    }
  }
  return hit;
}

bool IsDateScopeCol(const Memo& m, const Expr& e, const StrVec& scope) {
  if (!e || e->Type() != TT::kColumnValue) {
    return false;
  }
  const Column* c =
      LookupCdcScopeCol(m, e->AsColumnValue().GetColumnName(), scope);
  return c != nullptr && c->Type() == VT::kDate && !c->IsUnsigned() &&
         !c->IsBool();
}

// Matches a constant day-only shift of a DATE column (`d +/- k`, `k + d`,
// `d +/- INTERVAL`, `INTERVAL + d`, or `DATE_ADD`/`DATE_SUB` with DAY/WEEK).
bool ExtractCdcDateDayShift(const Memo& m, const Expr& expr,
                            const StrVec& scope, Expr* out_col,
                            int64_t* out_days) {
  using I128 = __int128_t;
  constexpr int64_t kMaxSpan = kDateMaxDays - kDateMinDays;
  if (!expr || ContainsParameterSlot(expr)) {
    return false;
  }
  auto check_span = [](I128 d, int64_t* out) -> bool {
    if (d < -kMaxSpan || d > kMaxSpan) {
      return false;
    }
    *out = static_cast<int64_t>(d);
    return true;
  };
  if (expr->Type() == TT::kFunctionCallExp) {
    const auto& fn = expr->AsFunctionCallExpression();
    const std::string low = AsciiToLower(fn.FuncName());
    if ((low != "date_add" && low != "date_sub") || fn.Args().size() != 2 ||
        !IsDateScopeCol(m, fn.Args()[0], scope) ||
        fn.Args()[1]->Type() != TT::kIntervalExp) {
      return false;
    }
    const auto& iv = fn.Args()[1]->AsIntervalExpression();
    if (!iv.RawAmount().empty() ||
        (low == "date_sub" &&
         iv.Amount() == std::numeric_limits<int64_t>::min())) {
      return false;
    }
    const I128 amt = low == "date_sub" ? -static_cast<I128>(iv.Amount())
                                       : static_cast<I128>(iv.Amount());
    const std::string unit = AsciiToUpper(iv.Unit());
    I128 days = 0;
    if (unit == "DAY" || unit == "DAYS") {
      days = amt;
    } else if (unit == "WEEK" || unit == "WEEKS") {
      days = amt * 7;
    } else {
      return false;
    }
    if (!check_span(days, out_days)) {
      return false;
    }
    *out_col = fn.Args()[0];
    return true;
  }
  if (expr->Type() != TT::kBinaryExp) {
    return false;
  }
  const auto& b = expr->AsBinaryExpression();
  if (b.Op() != BO::kAdd && b.Op() != BO::kSubtract) {
    return false;
  }
  const bool sub = b.Op() == BO::kSubtract;
  auto extract_days = [&](const Expr& off, int64_t* days) -> bool {
    if (!off || ContainsParameterSlot(off)) {
      return false;
    }
    if (off->Type() == TT::kConstantValue) {
      const Value& v = off->AsConstantValue().GetValue();
      if (v.IsNull()) {
        return false;
      }
      if (v.type == VT::kInt64) {
        const I128 raw =
            v.IsUnsigned()
                ? static_cast<I128>(static_cast<uint64_t>(v.value.int_value))
                : static_cast<I128>(v.value.int_value);
        return check_span(sub ? -raw : raw, days);
      }
      if (v.type == VT::kInterval) {
        const IntervalValue& iv = v.AsInterval();
        if (iv.months != 0 || iv.nanos != 0) {
          return false;
        }
        const I128 raw = static_cast<I128>(iv.days);
        return check_span(sub ? -raw : raw, days);
      }
      return false;
    }
    if (off->Type() == TT::kIntervalExp) {
      const auto& iv_exp = off->AsIntervalExpression();
      if (!iv_exp.RawAmount().empty()) {
        return false;
      }
      const IntervalValue iv = iv_exp.GetIntervalValue();
      if (iv.months != 0 || iv.nanos != 0) {
        return false;
      }
      const I128 raw = static_cast<I128>(iv.days);
      return check_span(sub ? -raw : raw, days);
    }
    return false;
  };
  if (IsDateScopeCol(m, b.Left(), scope) && extract_days(b.Right(), out_days)) {
    *out_col = b.Left();
    return true;
  }
  if (!sub && IsDateScopeCol(m, b.Right(), scope) &&
      extract_days(b.Left(), out_days)) {
    *out_col = b.Right();
    return true;
  }
  return false;
}

// Builds a total (non-throwing) predicate implied by `e` for early inner-join
// filtering while leaving `e` itself in the residual to preserve exact SQL
// error semantics:
//   `d_other op (d_base + delta)`  ==>  `(d_base overflows) OR ((d_other -
//   d_base) op delta)`
// For every stored DATE in `[kDateMinDays, kDateMaxDays]`:
//   - when `d_base + delta` is in range, the guard is FALSE and the difference
//     comparison has the identical 3VL value (including NULL propagation);
//   - when `d_base + delta` overflows/underflows, the guard is TRUE (even if
//     `d_other` is NULL), so the row survives to the original residual (which
//     throws iff it survives all remaining inner joins, and never throws if a
//     later inner join eliminates it);
//   - when `d_base` is NULL, both disjuncts are NULL (dropped cleanly).
Expr TryBuildSafeImpliedCdcPredicate(const Memo& m, const Expr& e,
                                     const StrVec& scope) {
  if (!e || e->Type() != TT::kBinaryExp || ContainsParameterSlot(e)) {
    return {};
  }
  const auto& b = e->AsBinaryExpression();
  BO op = b.Op();
  if (!OneOf(op, BO::kEquals, BO::kNotEquals, BO::kLessThan,
             BO::kLessThanEquals, BO::kGreaterThan, BO::kGreaterThanEquals)) {
    return {};
  }
  Expr d_base;
  Expr d_other;
  int64_t delta = 0;
  if (IsDateScopeCol(m, b.Left(), scope) &&
      ExtractCdcDateDayShift(m, b.Right(), scope, &d_base, &delta)) {
    d_other = b.Left();
  } else if (IsDateScopeCol(m, b.Right(), scope) &&
             ExtractCdcDateDayShift(m, b.Left(), scope, &d_base, &delta)) {
    d_other = b.Right();
    op = FlipComparison(op);
  } else {
    return {};
  }
  if (delta == 0) {
    return BinaryExpressionExp(d_other, op, d_base);
  }
  const Expr diff = BinaryExpressionExp(d_other, BO::kSubtract, d_base);
  const Expr cmp =
      BinaryExpressionExp(diff, op, ConstantValueExp(Value(delta)));
  const Expr guard =
      delta > 0
          ? BinaryExpressionExp(
                d_base, BO::kGreaterThan,
                ConstantValueExp(Value::DateFromDays(kDateMaxDays - delta)))
          : BinaryExpressionExp(
                d_base, BO::kLessThan,
                ConstantValueExp(Value::DateFromDays(kDateMinDays - delta)));
  return BinaryExpressionExp(guard, BO::kOr, cmp);
}

struct CdcJoinBlock {
  struct MarkMeta {
    Col mark_column{};
    bool mark_null_aware{false};
  };
  struct SplitInnerEdge {
    size_t pred_id{0};
    plan_ir::RelBitSet ses;
    plan_ir::RelBitSet left;
    plan_ir::RelBitSet right;
    double selectivity{0.1};
    // Non-splittable conjuncts of the node; see join_order::CdcEdge::residual.
    bool residual{false};
  };
  struct SplitDescOp {
    size_t pred_id{0};
    JoinKind kind{JoinKind::kInner};
    plan_ir::RelBitSet left_rels;
    plan_ir::RelBitSet right_rels;
    bool unsafe_strict{false};
  };
  struct SplitInnerGroup {
    std::vector<SplitInnerEdge> edges;
    plan_ir::RelBitSet left_leaf_bits;
    plan_ir::RelBitSet right_leaf_bits;
    bool has_non_inner{false};
    std::vector<SplitDescOp> left_desc_ops;
    std::vector<SplitDescOp> right_desc_ops;
  };
  std::vector<GroupId> leaf_groups;
  std::vector<StrVec> leaf_rels;
  std::vector<uint8_t> leaf_in_root_rels;
  std::vector<double> leaf_rows;
  std::vector<double> leaf_payload_bytes;
  std::shared_ptr<join_order::CdcNode> root;
  std::vector<Expr> preds;
  std::vector<MarkMeta> pred_mark_meta;
  std::vector<StrVec> pred_scopes;
  FlatHashMap<size_t, SplitInnerGroup> split_inner_edges;
  StrVec all_rels;
  bool has_non_inner{false};
  bool has_any_pred{false};
};

double EstimateLeafGroupRows(const Memo& m, const Group& grp) {
  for (const LE& ex : grp.expressions) {
    if (ex.operation == LO::kDerivedPlan && ex.derived_plan != nullptr) {
      return std::max(1.0,
                      static_cast<double>(ex.derived_plan->EmitRowCount()));
    }
    if (ex.operation == LO::kVectorSearch && ex.vector_search != nullptr) {
      const double base =
          grp.relations.empty()
              ? static_cast<double>(ex.vector_search->top_k)
              : std::max(1.0, m.RelationRows(grp.relations.front()));
      return std::max(
          1.0, std::min(base, static_cast<double>(ex.vector_search->top_k)));
    }
  }
  double rows = 1.0;
  for (const std::string& r : grp.relations) {
    const double next = rows * std::max(1.0, m.RelationRows(r));
    rows = std::isfinite(next) ? next : std::numeric_limits<double>::max();
  }
  return std::max(1.0, rows);
}

// Matches PlanMemorySettings::ConfiguredEffectiveDop(): resolves 0 ("auto") to
// the configured worker cap without dividing by transient in-flight counts.
[[nodiscard]] size_t ConfiguredJoinCostDop(size_t effective_dop) noexcept {
  if (effective_dop > 0) {
    return effective_dop;
  }
  const auto budget = query_parallelism_budget;
  size_t cap = 1;
  if (budget.outstanding != nullptr) {
    const ScopedQueryParallelismBudget uncontended(nullptr, 1);
    cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
    cap = std::min(cap, std::max<size_t>(1, budget.cpu_slots));
  } else {
    cap = ParallelWorkerCount(std::numeric_limits<size_t>::max());
  }
  return std::max<size_t>(1, cap);
}

// Matches `EffectivePlannerDop` work-size partitioning (16384 rows per task)
// when `effective_dop == 0` ("auto") so small joins do not assume full cap.
[[nodiscard]] size_t JoinCostWorkTasks(double rows) noexcept {
  if (!std::isfinite(rows) || !(rows > 0.0)) {
    return 1;
  }
  if (rows >= 1e15) {
    return std::numeric_limits<size_t>::max();
  }
  return std::max<size_t>(1, static_cast<size_t>((rows + 16383.0) / 16384.0));
}

double EstimateSingleRelPayloadBytes(const Memo& m, const std::string& rel) {
  const auto& schemas = m.GetTableSchemas();
  const auto it = schemas.find(rel);
  if (it == schemas.end()) {
    return 48.0;
  }
  const Schema& base_sc = it->second;
  const RuleContext* rc = m.ActiveRuleContext();
  Schema projected_sc("", {});
  const Schema* eff_sc = &base_sc;
  if (rc != nullptr) {
    if (const auto sp = rc->scan_projections.find(rel);
        sp != rc->scan_projections.end() && !sp->second.empty()) {
      bool scan_proj_ok = true;
      if (const GroupId rg_id = m.FindGroup({rel});
          rg_id != kInvalidGroup && rg_id < m.GroupCount()) {
        const Group& rgrp = m.Get(rg_id);
        scan_proj_ok = !rgrp.sample_barrier &&
                       !rgrp.tag.starts_with("self_join_win_base:") &&
                       (rgrp.expressions.empty() ||
                        rg::any_of(rgrp.expressions, [](const LE& ex) {
                          return ex.operation == LO::kScan;
                        }));
      }
      if (scan_proj_ok) {
        std::vector<Column> pcols;
        pcols.reserve(sp->second.size());
        bool all_resolved = true;
        for (const NE& ne : sp->second) {
          if (!ne.expression ||
              ne.expression->Type() != TypeTag::kColumnValue) {
            all_resolved = false;
            break;
          }
          const Col& cn = ne.expression->AsColumnValue().GetColumnName();
          int off = base_sc.Offset(cn);
          if (off < 0) {
            off = base_sc.Offset(Col(base_sc.Name(), cn.name));
          }
          if (off < 0) {
            off = base_sc.Offset(Col(cn.name));
          }
          if (off < 0) {
            all_resolved = false;
            break;
          }
          pcols.push_back(base_sc.GetColumn(static_cast<size_t>(off)));
        }
        if (all_resolved && !pcols.empty()) {
          projected_sc = Schema(base_sc.Name(), std::move(pcols));
          eff_sc = &projected_sc;
        }
      }
    }
  }
  const Schema& sc = *eff_sc;
  size_t raw = 0;
  if (rc != nullptr && !rc->statistics.empty() && sc.ColumnCount() > 0) {
    const bool all_match_rel =
        sc.Name() == rel &&
        rg::all_of(
            std::views::iota(size_t{0}, sc.ColumnCount()),
            [&](size_t i) { return sc.GetColumn(i).Name().schema == rel; });
    if (all_match_rel) {
      raw = EffectiveEstimatedRowBytes(*rc, sc, 0);
    } else {
      std::vector<Column> cols;
      cols.reserve(sc.ColumnCount());
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        Column c = sc.GetColumn(i);
        c.Name() = Col(rel, c.Name().name);
        cols.push_back(std::move(c));
      }
      raw = EffectiveEstimatedRowBytes(*rc, Schema(rel, std::move(cols)), 0);
      if (raw == 0) {
        raw = EffectiveEstimatedRowBytes(*rc, sc, 0);
      }
    }
  }
  if (raw == 0) {
    raw = EstimateSchemaRowBytes(sc, 0);
  }
  return static_cast<double>(raw > 16 ? (raw - 16) : std::max<size_t>(8, raw));
}

double EstimateLeafPayloadBytes(const Memo& m, const StrVec& rels) {
  double bytes = 0.0;
  for (const std::string& r : rels) {
    bytes += EstimateSingleRelPayloadBytes(m, r);
  }
  return bytes > 0.0 ? bytes : 48.0;
}

bool GroupHasDisqualifyingNonJoinOp(const Group& grp) {
  for (const LE& ex : grp.expressions) {
    if (!OneOf(ex.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
               LO::kAntiJoin, LO::kCrossJoin, LO::kUnionAll)) {
      return true;
    }
  }
  return false;
}

std::optional<CdcJoinBlock> ExtractCdcJoinBlock(
    const Memo& m, GroupId root, const LE* forced_root_expr,
    const StrVec* forced_single_rels, bool allow_opaque_leaves) {
  if (root >= m.GroupCount()) {
    return std::nullopt;
  }
  root = m.FindGroup(root);
  const Group& root_grp = m.Get(root);
  if (allow_opaque_leaves &&
      (root_grp.sample_barrier || root_grp.branch_local ||
       root_grp.filter != nullptr || root_grp.tag.starts_with("cdc_sub:") ||
       root_grp.relations.empty() ||
       GroupHasDisqualifyingNonJoinOp(root_grp))) {
    return std::nullopt;
  }

  CdcJoinBlock blk;
  FlatHashMap<std::string, size_t> rel_to_leaf;
  if (forced_single_rels != nullptr) {
    const StrVec& rels = *forced_single_rels;
    blk.leaf_groups.assign(rels.size(), kInvalidGroup);
    blk.leaf_rels.resize(rels.size());
    blk.leaf_in_root_rels.assign(rels.size(), 1U);
    blk.leaf_rows.assign(rels.size(), 1.0);
    blk.leaf_payload_bytes.assign(rels.size(), 48.0);
    for (size_t i = 0; i < rels.size(); ++i) {
      rel_to_leaf.emplace(rels[i], i);
      blk.leaf_rels[i] = {rels[i]};
      blk.leaf_rows[i] = std::max(1.0, m.RelationRows(rels[i]));
      blk.leaf_payload_bytes[i] = EstimateLeafPayloadBytes(m, blk.leaf_rels[i]);
    }
  }

  struct InternalRec {
    join_order::CdcNode* node{nullptr};
    GroupId gid{kInvalidGroup};
    const LE* chosen{nullptr};
    GroupId lg{kInvalidGroup};
    GroupId rg{kInvalidGroup};
  };
  struct BuildFrame {
    GroupId gid{kInvalidGroup};
    std::shared_ptr<join_order::CdcNode> node;
  };

  std::vector<uint8_t> visited(m.GroupCount(), 0);
  std::vector<InternalRec> internals;
  blk.root = std::make_shared<join_order::CdcNode>();
  std::vector<BuildFrame> stack;
  stack.push_back(BuildFrame{.gid = root, .node = blk.root});

  auto is_ineligible_opaque_join = [](const LE& ex) {
    if (!ex.target_list.empty() || ex.output_schema.ColumnCount() > 0 ||
        !ex.correlated_columns.empty() || ex.demand_guard.has_value()) {
      return true;
    }
    // CdcCutDropsEdge rejects non-inner joins without a predicate; keep them
    // opaque when allowed (and fail closed otherwise) so they stay untouched
    // without degrading the enclosing block.
    return DecodeLogicalJoinKind(ex) != JoinKind::kInner && !HasPred(ex);
  };
  auto pick_join_expr = [&](GroupId gid, const Group& grp) -> const LE* {
    if (gid == root && forced_root_expr != nullptr) {
      const LE* e = forced_root_expr;
      if (!OneOf(e->operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                 LO::kAntiJoin, LO::kCrossJoin) ||
          e->children.size() != 2 || is_ineligible_opaque_join(*e)) {
        return nullptr;
      }
      return e;
    }
    for (const LE& ex : grp.expressions) {
      if (!OneOf(ex.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                 LO::kAntiJoin, LO::kCrossJoin) ||
          ex.children.size() != 2) {
        continue;
      }
      if (is_ineligible_opaque_join(ex)) {
        if (!allow_opaque_leaves) {
          return nullptr;
        }
        continue;
      }
      return &ex;
    }
    return nullptr;
  };

  while (!stack.empty()) {
    BuildFrame f = std::move(stack.back());
    stack.pop_back();
    if (f.gid >= m.GroupCount()) {
      return std::nullopt;
    }
    f.gid = m.FindGroup(f.gid);
    if (visited[f.gid] != 0) {
      return std::nullopt;
    }
    visited[f.gid] = 1;
    const Group& grp = m.Get(f.gid);

    const LE* chosen = nullptr;
    bool can_expand = true;
    if (forced_single_rels != nullptr && grp.relations.size() == 1) {
      can_expand = false;
    } else if (allow_opaque_leaves && f.gid != root &&
               (grp.sample_barrier || grp.branch_local ||
                grp.filter != nullptr || grp.tag.starts_with("cdc_sub:") ||
                GroupHasDisqualifyingNonJoinOp(grp))) {
      can_expand = false;
    }
    if (can_expand) {
      chosen = pick_join_expr(f.gid, grp);
      if (chosen != nullptr) {
        const GroupId lg = m.FindGroup(chosen->children[0]);
        const GroupId rg_ = m.FindGroup(chosen->children[1]);
        if (lg >= m.GroupCount() || rg_ >= m.GroupCount() || lg == rg_ ||
            m.Get(lg).relations.empty() || m.Get(rg_).relations.empty() ||
            !RelsDisjoint(m.Get(lg).relations, m.Get(rg_).relations)) {
          chosen = nullptr;
        }
      }
    }

    if (chosen == nullptr) {
      if (f.gid == root) {
        return std::nullopt;
      }
      if (forced_single_rels != nullptr) {
        if (grp.relations.size() != 1) {
          return std::nullopt;
        }
        const auto it = rel_to_leaf.find(grp.relations.front());
        if (it == rel_to_leaf.end()) {
          return std::nullopt;
        }
        blk.leaf_groups[it->second] = f.gid;
        f.node->rel_idx = static_cast<int>(it->second);
        continue;
      }
      if (!allow_opaque_leaves || grp.relations.empty()) {
        return std::nullopt;
      }
      const size_t leaf_idx = blk.leaf_groups.size();
      size_t in_root_cnt = 0;
      for (const std::string& r : grp.relations) {
        if (!rel_to_leaf.emplace(r, leaf_idx).second) {
          return std::nullopt;
        }
        if (Has(root_grp.relations, r)) {
          ++in_root_cnt;
        }
      }
      if (in_root_cnt != 0 && in_root_cnt != grp.relations.size()) {
        return std::nullopt;
      }
      blk.leaf_groups.push_back(f.gid);
      blk.leaf_rels.push_back(grp.relations);
      blk.leaf_in_root_rels.push_back(
          in_root_cnt == grp.relations.size() ? uint8_t{1} : uint8_t{0});
      blk.leaf_rows.push_back(EstimateLeafGroupRows(m, grp));
      blk.leaf_payload_bytes.push_back(
          EstimateLeafPayloadBytes(m, grp.relations));
      f.node->rel_idx = static_cast<int>(leaf_idx);
      continue;
    }

    const GroupId lg = m.FindGroup(chosen->children[0]);
    const GroupId rg_ = m.FindGroup(chosen->children[1]);
    f.node->kind = DecodeLogicalJoinKind(*chosen);
    if (f.node->kind != JoinKind::kInner) {
      blk.has_non_inner = true;
    }
    f.node->left = std::make_shared<join_order::CdcNode>();
    f.node->right = std::make_shared<join_order::CdcNode>();
    internals.push_back(InternalRec{
        .node = f.node.get(),
        .gid = f.gid,
        .chosen = chosen,
        .lg = lg,
        .rg = rg_,
    });
    stack.push_back(BuildFrame{.gid = rg_, .node = f.node->right});
    stack.push_back(BuildFrame{.gid = lg, .node = f.node->left});
  }

  for (const StrVec& lrs : blk.leaf_rels) {
    blk.all_rels = UnionRels(blk.all_rels, lrs);
  }

  // Post-order pass: resolve every predicate's touched columns (including
  // unqualified base columns and synthetic kMark columns), compute
  // `unsafe_pred`, and record per-predicate relation scopes. Fail closed on any
  // unmapped or ambiguous column reference.
  std::unordered_map<const join_order::CdcNode*, StrVec> node_rels;
  std::unordered_map<const join_order::CdcNode*, plan_ir::RelBitSet>
      subtree_leaf_bits;
  std::unordered_map<const join_order::CdcNode*, bool> subtree_non_inner;
  std::unordered_map<const join_order::CdcNode*,
                     std::vector<CdcJoinBlock::SplitDescOp>>
      subtree_desc_ops;
  std::unordered_map<const join_order::CdcNode*,
                     FlatHashMap<std::string, std::optional<size_t>>>
      subtree_marks;

  auto get_node_rels = [&](const join_order::CdcNode* n) -> const StrVec& {
    if (n->rel_idx >= 0) {
      return blk.leaf_rels[static_cast<size_t>(n->rel_idx)];
    }
    return node_rels.at(n);
  };
  auto get_node_leaf_bits =
      [&](const join_order::CdcNode* n) -> plan_ir::RelBitSet {
    if (n->rel_idx >= 0) {
      return plan_ir::RelBitSet::Single(static_cast<size_t>(n->rel_idx));
    }
    return subtree_leaf_bits.at(n);
  };
  auto node_has_non_inner = [&](const join_order::CdcNode* n) -> bool {
    if (n->rel_idx >= 0) {
      return false;
    }
    return subtree_non_inner.at(n);
  };
  auto resolve_unqualified_leaf =
      [&](const Col& col, const StrVec& scope) -> std::optional<size_t> {
    const auto& schemas = m.GetTableSchemas();
    for (const std::string& r : scope) {
      if (!schemas.contains(r)) {
        return std::nullopt;
      }
    }
    if (const auto cid = m.ResolveColumnId(col, &scope)) {
      if (const auto* info = m.Columns().LookupColumn(*cid); info != nullptr) {
        if (const auto* tbl = m.Columns().LookupTable(info->table_occ);
            tbl != nullptr) {
          if (!tbl->alias.empty()) {
            if (const auto it = rel_to_leaf.find(tbl->alias);
                it != rel_to_leaf.end()) {
              return it->second;
            }
          }
          if (!tbl->relation_name.empty()) {
            if (const auto it = rel_to_leaf.find(tbl->relation_name);
                it != rel_to_leaf.end()) {
              return it->second;
            }
          }
        }
        if (!info->qualifier.empty()) {
          if (const auto it = rel_to_leaf.find(info->qualifier);
              it != rel_to_leaf.end()) {
            return it->second;
          }
        }
      }
    }
    std::optional<size_t> found_leaf;
    for (const std::string& r : scope) {
      const auto sit = schemas.find(r);
      if (sit == schemas.end()) {
        return std::nullopt;
      }
      if (LookupSchemaCol(sit->second, col.name) == nullptr) {
        continue;
      }
      const auto lit = rel_to_leaf.find(r);
      if (lit == rel_to_leaf.end()) {
        return std::nullopt;
      }
      if (found_leaf.has_value() && *found_leaf != lit->second) {
        return std::nullopt;
      }
      found_leaf = lit->second;
    }
    return found_leaf;
  };
  auto scope_may_shadow_mark = [&](const Col& col,
                                   const StrVec& scope) -> bool {
    const auto& schemas = m.GetTableSchemas();
    for (const std::string& r : scope) {
      const auto sit = schemas.find(r);
      if (sit == schemas.end() ||
          LookupSchemaCol(sit->second, col.name) != nullptr) {
        return true;
      }
    }
    return false;
  };

  for (size_t ii = internals.size(); ii > 0; --ii) {
    const InternalRec& rec = internals[ii - 1];
    const StrVec scope = UnionRels(get_node_rels(rec.node->left.get()),
                                   get_node_rels(rec.node->right.get()));
    FlatHashMap<std::string, std::optional<size_t>> pred_marks;
    auto merge_pred_marks = [&](const join_order::CdcNode* ch) {
      if (const auto it = subtree_marks.find(ch); it != subtree_marks.end()) {
        for (const auto& [k, v] : it->second) {
          auto [mit, ins] = pred_marks.emplace(k, v);
          if (!ins) {
            mit->second = std::nullopt;
          }
        }
      }
    };
    merge_pred_marks(rec.node->left.get());
    merge_pred_marks(rec.node->right.get());

    const Group& grp = m.Get(rec.gid);
    Expr pred = rec.chosen->predicate ? *rec.chosen->predicate : Expr{};
    if (!pred && rec.chosen->operation == LO::kJoin &&
        rec.chosen->join_type == 0 && grp.tag.empty()) {
      pred = m.JoinConditionFor(m.Get(rec.lg), m.Get(rec.rg));
    }
    if (pred) {
      blk.has_any_pred = true;
    }
    plan_ir::RelBitSet ses;
    if (pred) {
      for (const Col& col : pred->TouchedColumns()) {
        if (!col.schema.empty()) {
          const auto it = rel_to_leaf.find(col.schema);
          if (it == rel_to_leaf.end()) {
            return std::nullopt;
          }
          ses.Set(it->second);
          continue;
        }
        const std::string low_name = AsciiToLower(col.name);
        if (const auto mit = pred_marks.find(low_name);
            mit != pred_marks.end()) {
          if (!mit->second.has_value() || scope_may_shadow_mark(col, scope)) {
            return std::nullopt;
          }
          if (!Has(rec.node->required_pred_ids, *mit->second)) {
            rec.node->required_pred_ids.push_back(*mit->second);
          }
          continue;
        }
        const auto leaf = resolve_unqualified_leaf(col, scope);
        if (!leaf.has_value()) {
          return std::nullopt;
        }
        ses.Set(*leaf);
      }
    }

    double lrows = 0.0;
    for (const std::string& r : get_node_rels(rec.node->left.get())) {
      lrows += std::max(1.0, m.RelationRows(r));
    }
    double rrows = 0.0;
    for (const std::string& r : get_node_rels(rec.node->right.get())) {
      rrows += std::max(1.0, m.RelationRows(r));
    }
    const size_t pid = blk.preds.size();
    rec.node->pred_id = pid;
    rec.node->ses = std::move(ses);
    rec.node->unsafe_pred = IsUnsafeCdcPredicate(m, pred, scope);
    rec.node->selectivity = EstimateEdgeSelectivity(m, pred, lrows, rrows);
    blk.preds.push_back(pred);
    blk.pred_mark_meta.push_back(
        CdcJoinBlock::MarkMeta{.mark_column = rec.chosen->mark_column,
                               .mark_null_aware = rec.chosen->mark_null_aware});
    blk.pred_scopes.push_back(scope);

    const plan_ir::RelBitSet left_leaf_bits =
        get_node_leaf_bits(rec.node->left.get());
    const plan_ir::RelBitSet right_leaf_bits =
        get_node_leaf_bits(rec.node->right.get());
    const bool cur_has_non_inner = rec.node->kind != JoinKind::kInner ||
                                   node_has_non_inner(rec.node->left.get()) ||
                                   node_has_non_inner(rec.node->right.get());

    // Split conjunctive AND predicates on INNER JOIN nodes into individual
    // binary edges so `{A, B} <-> {C}` does not block reordering (while keeping
    // the full combined TES on `rec.node` so any ancestor outer join still
    // receives complete conflict rules). When a non-inner join sits below this
    // INNER JOIN, require the whole predicate to be pure/non-throwing (never
    // move unsafe evaluations across a non-inner join) and record descendant
    // non-inner/unsafe operators so `ExpandSplitInnerCdcEdges` computes exact
    // per-conjunct CD-C conflict rules and TES (never inheriting a weaker TES).
    if (rec.node->kind == JoinKind::kInner && pred &&
        rec.node->required_pred_ids.empty() &&
        (!cur_has_non_inner || !rec.node->unsafe_pred)) {
      const auto conjs = SplitConjuncts(pred);
      if (!conjs.empty()) {
        struct PendingSplit {
          Expr expr;
          plan_ir::RelBitSet ses;
          plan_ir::RelBitSet left;
          plan_ir::RelBitSet right;
          double selectivity{0.1};
        };
        std::vector<PendingSplit> pending;
        pending.reserve(conjs.size());
        std::vector<Expr> residual;
        bool can_split = true;
        for (const Expr& c : conjs) {
          if (!c) {
            can_split = false;
            break;
          }
          plan_ir::RelBitSet c_ses;
          for (const Col& col : c->TouchedColumns()) {
            if (!col.schema.empty()) {
              const auto it = rel_to_leaf.find(col.schema);
              if (it == rel_to_leaf.end()) {
                can_split = false;
                break;
              }
              c_ses.Set(it->second);
              continue;
            }
            if (pred_marks.contains(AsciiToLower(col.name))) {
              can_split = false;
              break;
            }
            const auto leaf = resolve_unqualified_leaf(col, scope);
            if (!leaf.has_value()) {
              can_split = false;
              break;
            }
            c_ses.Set(*leaf);
          }
          if (!can_split) {
            break;
          }
          const plan_ir::RelBitSet c_left = c_ses.Intersect(left_leaf_bits);
          const plan_ir::RelBitSet c_right = c_ses.Intersect(right_leaf_bits);
          const bool unsafe_c = IsUnsafeCdcPredicate(m, c, scope);
          if (c_ses.PopCount() != 2 || c_left.PopCount() != 1 ||
              c_right.PopCount() != 1 || unsafe_c) {
            if (!cur_has_non_inner && c_ses.PopCount() == 2 && unsafe_c) {
              if (Expr implied = TryBuildSafeImpliedCdcPredicate(m, c, scope)) {
                const bool dup =
                    rg::any_of(conjs,
                               [&](const Expr& x) {
                                 return x && SameExpr(x, implied);
                               }) ||
                    rg::any_of(pending, [&](const PendingSplit& p) {
                      return p.expr && SameExpr(p.expr, implied);
                    });
                if (!dup && !IsUnsafeCdcPredicate(m, implied, scope)) {
                  const size_t b0 = *c_ses.MinBit();
                  plan_ir::RelBitSet rem_bits = c_ses;
                  rem_bits.Reset(b0);
                  const size_t b1 = *rem_bits.MinBit();
                  plan_ir::RelBitSet lbit;
                  plan_ir::RelBitSet rbit;
                  if (left_leaf_bits.Test(b1) && right_leaf_bits.Test(b0)) {
                    lbit.Set(b1);
                    rbit.Set(b0);
                  } else {
                    lbit.Set(b0);
                    rbit.Set(b1);
                  }
                  const size_t li = *lbit.MinBit();
                  const size_t ri = *rbit.MinBit();
                  const double cl_rows =
                      li < blk.leaf_rows.size() ? blk.leaf_rows[li] : lrows;
                  const double cr_rows =
                      ri < blk.leaf_rows.size() ? blk.leaf_rows[ri] : rrows;
                  const double sel =
                      EstimateEdgeSelectivity(m, implied, cl_rows, cr_rows);
                  pending.push_back(PendingSplit{
                      .expr = std::move(implied),
                      .ses = c_ses,
                      .left = std::move(lbit),
                      .right = std::move(rbit),
                      .selectivity = sel,
                  });
                }
              }
            }
            residual.push_back(c);
            continue;
          }
          const size_t li = *c_left.MinBit();
          const size_t ri = *c_right.MinBit();
          const double cl_rows =
              li < blk.leaf_rows.size() ? blk.leaf_rows[li] : lrows;
          const double cr_rows =
              ri < blk.leaf_rows.size() ? blk.leaf_rows[ri] : rrows;
          pending.push_back(PendingSplit{
              .expr = c,
              .ses = std::move(c_ses),
              .left = c_left,
              .right = c_right,
              .selectivity = EstimateEdgeSelectivity(m, c, cl_rows, cr_rows),
          });
        }
        if (can_split && !pending.empty() &&
            (pending.size() >= 2 || !residual.empty())) {
          std::vector<CdcJoinBlock::SplitInnerEdge> splits;
          splits.reserve(pending.size() + 1);
          for (PendingSplit& sp : pending) {
            const size_t sp_pid = blk.preds.size();
            blk.preds.push_back(std::move(sp.expr));
            blk.pred_mark_meta.push_back(CdcJoinBlock::MarkMeta{});
            blk.pred_scopes.push_back(scope);
            splits.push_back(CdcJoinBlock::SplitInnerEdge{
                .pred_id = sp_pid,
                .ses = std::move(sp.ses),
                .left = std::move(sp.left),
                .right = std::move(sp.right),
                .selectivity = sp.selectivity,
            });
          }
          if (!residual.empty()) {
            Expr rest = CanonicalizeConjuncts(CombineConjuncts(residual));
            const double sel = EstimateEdgeSelectivity(m, rest, lrows, rrows);
            const size_t r_pid = blk.preds.size();
            blk.preds.push_back(std::move(rest));
            blk.pred_mark_meta.push_back(CdcJoinBlock::MarkMeta{});
            blk.pred_scopes.push_back(scope);
            splits.push_back(CdcJoinBlock::SplitInnerEdge{
                .pred_id = r_pid,
                .ses = left_leaf_bits.Union(right_leaf_bits),
                .left = left_leaf_bits,
                .right = right_leaf_bits,
                .selectivity = sel,
                .residual = true,
            });
            if (!cur_has_non_inner) {
              rec.node->unsafe_isolated_in_residual =
                  SummarizeEffects(blk.preds[r_pid]).IsPure();
            }
          }
          CdcJoinBlock::SplitInnerGroup sgrp;
          sgrp.edges = std::move(splits);
          sgrp.left_leaf_bits = left_leaf_bits;
          sgrp.right_leaf_bits = right_leaf_bits;
          sgrp.has_non_inner = cur_has_non_inner;
          if (cur_has_non_inner) {
            if (const auto lit = subtree_desc_ops.find(rec.node->left.get());
                lit != subtree_desc_ops.end()) {
              sgrp.left_desc_ops = lit->second;
            }
            if (const auto rit = subtree_desc_ops.find(rec.node->right.get());
                rit != subtree_desc_ops.end()) {
              sgrp.right_desc_ops = rit->second;
            }
          }
          blk.split_inner_edges.emplace(pid, std::move(sgrp));
        }
      }
    }
    subtree_leaf_bits.emplace(rec.node, left_leaf_bits.Union(right_leaf_bits));
    subtree_non_inner.emplace(rec.node, cur_has_non_inner);
    {
      const bool cur_unsafe_strict =
          rec.node->unsafe_pred && !(rec.node->kind == JoinKind::kInner &&
                                     rec.node->unsafe_isolated_in_residual);
      std::vector<CdcJoinBlock::SplitDescOp> dops;
      size_t total_dops =
          (rec.node->kind != JoinKind::kInner || cur_unsafe_strict) ? 1U : 0U;
      const auto lit = subtree_desc_ops.find(rec.node->left.get());
      const auto rit = subtree_desc_ops.find(rec.node->right.get());
      if (lit != subtree_desc_ops.end()) {
        total_dops += lit->second.size();
      }
      if (rit != subtree_desc_ops.end()) {
        total_dops += rit->second.size();
      }
      if (total_dops > 0) {
        dops.reserve(total_dops);
        if (lit != subtree_desc_ops.end()) {
          dops.insert(dops.end(), lit->second.begin(), lit->second.end());
        }
        if (rit != subtree_desc_ops.end()) {
          dops.insert(dops.end(), rit->second.begin(), rit->second.end());
        }
        if (rec.node->kind != JoinKind::kInner || cur_unsafe_strict) {
          JoinKind ck = rec.node->kind;
          plan_ir::RelBitSet cl = left_leaf_bits;
          plan_ir::RelBitSet cr = right_leaf_bits;
          if (ck == JoinKind::kRightOuter) {
            ck = JoinKind::kLeftOuter;
            std::swap(cl, cr);
          }
          dops.push_back(CdcJoinBlock::SplitDescOp{
              .pred_id = pid,
              .kind = ck,
              .left_rels = std::move(cl),
              .right_rels = std::move(cr),
              .unsafe_strict = cur_unsafe_strict,
          });
        }
        subtree_desc_ops.emplace(rec.node, std::move(dops));
      }
    }

    // Propagate output-visible kMark columns only (semi/anti/mark hide RHS).
    // Fail closed if two visible kMark joins share an output column name,
    // because reordering can swap identically-named output slots.
    FlatHashMap<std::string, std::optional<size_t>> out_marks;
    if (const auto it = subtree_marks.find(rec.node->left.get());
        it != subtree_marks.end()) {
      out_marks = it->second;
    }
    const bool hides_rhs =
        OneOf(rec.node->kind, JoinKind::kSemi, JoinKind::kAnti,
              JoinKind::kNullAwareAnti, JoinKind::kMark);
    if (!hides_rhs) {
      if (const auto it = subtree_marks.find(rec.node->right.get());
          it != subtree_marks.end()) {
        for (const auto& [k, v] : it->second) {
          if (!out_marks.emplace(k, v).second) {
            return std::nullopt;
          }
        }
      }
    }
    if (rec.node->kind == JoinKind::kMark) {
      const Col mk =
          !rec.chosen->mark_column.name.empty() ? rec.chosen->mark_column
          : rec.chosen->output_schema.ColumnCount() > 0
              ? rec.chosen->output_schema
                    .GetColumn(rec.chosen->output_schema.ColumnCount() - 1)
                    .Name()
              : Col("", "__mark");
      const std::string low_mk = AsciiToLower(mk.name);
      if (!out_marks.emplace(low_mk, pid).second) {
        return std::nullopt;
      }
    }
    node_rels.emplace(rec.node, std::move(scope));
    if (!out_marks.empty()) {
      subtree_marks.emplace(rec.node, std::move(out_marks));
    }
  }
  return blk;
}

join_order::NullRejectPredicate MakeDefaultCdcNullReject(
    const Memo& m, const CdcJoinBlock& blk) {
  return [&m, &blk](size_t pred_id, const plan_ir::RelBitSet& nulled_rels) {
    if (pred_id >= blk.preds.size() || !blk.preds[pred_id]) {
      return false;
    }
    StrVec nulled_names;
    nulled_rels.ForEachBit([&](size_t b) {
      if (b < blk.leaf_rels.size()) {
        for (const std::string& r : blk.leaf_rels[b]) {
          nulled_names.push_back(r);
        }
      }
    });
    if (nulled_names.empty()) {
      return false;
    }
    const StrVec& scope = pred_id < blk.pred_scopes.size()
                              ? blk.pred_scopes[pred_id]
                              : blk.all_rels;
    return ExpressionRejectsNullsWhere(
        blk.preds[pred_id],
        [&](const Col& col) {
          if (!col.schema.empty()) {
            return Has(nulled_names, col.schema);
          }
          if (const auto cid = m.ResolveColumnId(col, &scope)) {
            if (const auto* info = m.Columns().LookupColumn(*cid);
                info != nullptr) {
              if (const auto* tbl = m.Columns().LookupTable(info->table_occ);
                  tbl != nullptr) {
                if (!tbl->alias.empty() && Has(nulled_names, tbl->alias)) {
                  return true;
                }
                if (!tbl->relation_name.empty() &&
                    Has(nulled_names, tbl->relation_name)) {
                  return true;
                }
              }
              if (!info->qualifier.empty() &&
                  Has(nulled_names, info->qualifier)) {
                return true;
              }
            }
          }
          return false;
        },
        false);
  };
}

void ExpandSplitInnerCdcEdges(const CdcJoinBlock& blk,
                              std::vector<join_order::CdcEdge>* edges) {
  if (blk.split_inner_edges.empty() || edges == nullptr) {
    return;
  }
  FlatHashMap<size_t, plan_ir::RelBitSet> pred_to_tes;
  pred_to_tes.reserve(edges->size());
  for (const join_order::CdcEdge& ce : *edges) {
    pred_to_tes.emplace(ce.pred_id, ce.tes);
  }
  auto append_unique_rule = [](std::vector<join_order::RelConflictRule>* rules,
                               plan_ir::RelBitSet trigger,
                               plan_ir::RelBitSet required) {
    if (trigger.Empty() || required.Empty() ||
        (trigger.PopCount() == 1 && required.IsSubsetOf(trigger))) {
      return;
    }
    join_order::RelConflictRule cand{.trigger = std::move(trigger),
                                     .required = std::move(required)};
    if (rg::find(*rules, cand) == rules->end()) {
      rules->push_back(std::move(cand));
    }
  };
  auto required_anchor = [](const plan_ir::RelBitSet& side,
                            const plan_ir::RelBitSet& oa_tes,
                            bool strict_barrier) -> plan_ir::RelBitSet {
    if (strict_barrier) {
      return side;
    }
    plan_ir::RelBitSet inter = side.Intersect(oa_tes);
    return inter.Empty() ? side : inter;
  };
  std::vector<join_order::CdcEdge> expanded;
  expanded.reserve(edges->size() + blk.split_inner_edges.size());
  for (join_order::CdcEdge& ce : *edges) {
    if (ce.kind == JoinKind::kInner) {
      if (const auto it = blk.split_inner_edges.find(ce.pred_id);
          it != blk.split_inner_edges.end() && !it->second.edges.empty()) {
        const CdcJoinBlock::SplitInnerGroup& sgrp = it->second;
        if (!sgrp.has_non_inner) {
          if (ce.rules.empty()) {
            for (const CdcJoinBlock::SplitInnerEdge& sp : sgrp.edges) {
              expanded.push_back(join_order::CdcEdge{
                  .pred_id = sp.pred_id,
                  .kind = JoinKind::kInner,
                  .ses = sp.ses,
                  .tes = sp.ses,
                  .left = sp.left,
                  .right = sp.right,
                  .rules = {},
                  .selectivity = sp.selectivity,
                  .residual = sp.residual,
              });
            }
            continue;
          }
        } else {
          // For an INNER JOIN above non-inner/unsafe descendants, recompute
          // exact per-conjunct conflict rules and TES using the same CD-C
          // identities as `GenerateCdc` (for `ob == kInner`, associativity and
          // asscom never depend on null-rejection of `ob`).
          std::vector<join_order::RelConflictRule> raw_rules;
          for (const CdcJoinBlock::SplitDescOp& oa : sgrp.left_desc_ops) {
            const auto tit = pred_to_tes.find(oa.pred_id);
            const plan_ir::RelBitSet oa_tes =
                tit != pred_to_tes.end() ? tit->second
                                         : oa.left_rels.Union(oa.right_rels);
            if (oa.unsafe_strict ||
                !join_order::CanAssociate(oa.kind, JoinKind::kInner, false,
                                          false)) {
              append_unique_rule(
                  &raw_rules, oa.right_rels,
                  required_anchor(oa.left_rels, oa_tes, oa.unsafe_strict));
            }
            if (oa.unsafe_strict ||
                !join_order::CanLeftAsscom(oa.kind, JoinKind::kInner, false,
                                           false)) {
              append_unique_rule(
                  &raw_rules, oa.left_rels,
                  required_anchor(oa.right_rels, oa_tes, oa.unsafe_strict));
            }
          }
          for (const CdcJoinBlock::SplitDescOp& oa : sgrp.right_desc_ops) {
            const auto tit = pred_to_tes.find(oa.pred_id);
            const plan_ir::RelBitSet oa_tes =
                tit != pred_to_tes.end() ? tit->second
                                         : oa.left_rels.Union(oa.right_rels);
            if (oa.unsafe_strict ||
                !join_order::CanAssociate(JoinKind::kInner, oa.kind, false,
                                          false)) {
              append_unique_rule(
                  &raw_rules, oa.left_rels,
                  required_anchor(oa.right_rels, oa_tes, oa.unsafe_strict));
            }
            if (oa.unsafe_strict ||
                !join_order::CanRightAsscom(JoinKind::kInner, oa.kind, false,
                                            false)) {
              append_unique_rule(
                  &raw_rules, oa.right_rels,
                  required_anchor(oa.left_rels, oa_tes, oa.unsafe_strict));
            }
          }
          for (const CdcJoinBlock::SplitInnerEdge& sp : sgrp.edges) {
            plan_ir::RelBitSet sp_tes = sp.ses;
            bool changed = true;
            while (changed) {
              changed = false;
              for (const join_order::RelConflictRule& rule : raw_rules) {
                if (sp_tes.Intersects(rule.trigger) &&
                    !rule.required.IsSubsetOf(sp_tes)) {
                  sp_tes = sp_tes.Union(rule.required);
                  changed = true;
                }
              }
              if (sp_tes.Disjoint(sgrp.left_leaf_bits)) {
                sp_tes = sp_tes.Union(sgrp.left_leaf_bits);
                changed = true;
              }
              if (sp_tes.Disjoint(sgrp.right_leaf_bits)) {
                sp_tes = sp_tes.Union(sgrp.right_leaf_bits);
                changed = true;
              }
            }
            std::vector<join_order::RelConflictRule> pruned;
            for (const join_order::RelConflictRule& rule : raw_rules) {
              plan_ir::RelBitSet req = rule.required;
              req.AndNot(sp_tes);
              append_unique_rule(&pruned, rule.trigger, std::move(req));
            }
            plan_ir::RelBitSet sp_left = sp_tes.Intersect(sgrp.left_leaf_bits);
            plan_ir::RelBitSet sp_right =
                sp_tes.Intersect(sgrp.right_leaf_bits);
            expanded.push_back(join_order::CdcEdge{
                .pred_id = sp.pred_id,
                .kind = JoinKind::kInner,
                .ses = sp.ses,
                .tes = std::move(sp_tes),
                .left = std::move(sp_left),
                .right = std::move(sp_right),
                .rules = std::move(pruned),
                .selectivity = sp.selectivity,
                .residual = sp.residual,
            });
          }
          continue;
        }
      }
    }
    expanded.push_back(std::move(ce));
  }
  *edges = std::move(expanded);
}

std::vector<join_order::RelHyperGraph::EquivColPair> BuildCdcEquivColPairs(
    const Memo& m, const std::vector<join_order::CdcEdge>& cdc_edges,
    const std::vector<Expr>& preds,
    const std::vector<StrVec>* pred_scopes = nullptr) {
  std::vector<join_order::RelHyperGraph::EquivColPair> pairs(cdc_edges.size());
  std::unordered_map<std::string, uint64_t> col_ids;
  const auto& schemas = m.GetTableSchemas();
  const auto resolve_col = [&](const Col& raw,
                               const StrVec* scope) -> std::optional<Col> {
    if (!raw.schema.empty()) {
      return raw;
    }
    if (scope == nullptr) {
      return std::nullopt;
    }
    if (const auto cid = m.ResolveColumnId(raw, scope)) {
      if (const auto* info = m.Columns().LookupColumn(*cid); info != nullptr) {
        if (const auto* tbl = m.Columns().LookupTable(info->table_occ);
            tbl != nullptr && !tbl->alias.empty()) {
          return Col(tbl->alias, info->name);
        }
        if (!info->qualifier.empty()) {
          return Col(info->qualifier, info->name);
        }
      }
    }
    std::optional<Col> hit;
    for (const std::string& r : *scope) {
      const auto sit = schemas.find(r);
      if (sit == schemas.end()) {
        return std::nullopt;
      }
      if (LookupSchemaCol(sit->second, raw.name) != nullptr) {
        if (hit.has_value()) {
          return std::nullopt;
        }
        hit = Col(r, raw.name);
      }
    }
    return hit;
  };
  const auto col_id = [&](const Col& c) -> uint64_t {
    const std::string key = c.schema + '\0' + c.name;
    const auto [it, ins] = col_ids.emplace(key, col_ids.size());
    return it->second;
  };
  for (size_t i = 0; i < cdc_edges.size(); ++i) {
    const join_order::CdcEdge& ce = cdc_edges[i];
    if (ce.kind != JoinKind::kInner || !ce.rules.empty() ||
        ce.pred_id >= preds.size() || !preds[ce.pred_id]) {
      continue;
    }
    const auto eq = MatchColEq(preds[ce.pred_id]);
    if (!eq) {
      continue;
    }
    const StrVec* scope =
        (pred_scopes != nullptr && ce.pred_id < pred_scopes->size())
            ? &(*pred_scopes)[ce.pred_id]
            : nullptr;
    const auto c1_res = resolve_col(eq->first, scope);
    const auto c2_res = resolve_col(eq->second, scope);
    if (!c1_res || !c2_res) {
      continue;
    }
    const Column* c1 = LookupMemoCol(m, *c1_res);
    const Column* c2 = LookupMemoCol(m, *c2_res);
    const bool compat = c1 == nullptr || c2 == nullptr
                            ? schemas.empty()
                            : (c1->Type() == c2->Type() &&
                               c1->IsUnsigned() == c2->IsUnsigned() &&
                               c1->GetCollation() == c2->GetCollation());
    if (!compat) {
      continue;
    }
    pairs[i] = join_order::RelHyperGraph::EquivColPair{
        .lhs_col = col_id(*c1_res),
        .rhs_col = col_id(*c2_res),
        .valid = true,
    };
  }
  return pairs;
}

}  // namespace

std::optional<std::vector<join_order::CdcEdge>> Memo::GenerateCdcForRoot(
    GroupId root, const StrVec& scope_rels,
    const join_order::NullRejectPredicate& rejects_null,
    std::vector<Expr>* out_preds) const {
  if (root >= groups_.size()) {
    return std::nullopt;
  }
  const StrVec rels =
      scope_rels.empty() ? Get(root).relations : NormalizeRels(scope_rels);
  if (rels.size() < 2) {
    return std::vector<join_order::CdcEdge>{};
  }
  auto blk = ExtractCdcJoinBlock(*this, root, nullptr, &rels,
                                 /*allow_opaque_leaves=*/false);
  if (!blk.has_value() || !blk->root) {
    return std::nullopt;
  }
  join_order::NullRejectPredicate effective_reject =
      rejects_null ? rejects_null : MakeDefaultCdcNullReject(*this, *blk);
  auto res = join_order::GenerateCdc(*blk->root, effective_reject);
  if (res.has_value()) {
    ExpandSplitInnerCdcEdges(*blk, &*res);
    if (out_preds != nullptr) {
      *out_preds = std::move(blk->preds);
    }
  }
  return res;
}

join_order::RelHyperGraph Memo::BuildRelHyperGraph(
    const StrVec& rels,
    const std::vector<join_order::CdcEdge>* cdc_edges) const {
  const size_t n = rels.size();
  join_order::RelHyperGraph hg;
  hg.num_relations = n;
  hg.base_rows.resize(n, 1.0);
  FlatHashMap<std::string, size_t> rel_to_local;
  plan_ir::RelBitSet within;
  for (size_t i = 0; i < n; ++i) {
    hg.base_rows[i] = std::max(1.0, RelationRows(rels[i]));
    rel_to_local.emplace(rels[i], i);
    if (const auto it = relation_index_.find(rels[i]);
        it != relation_index_.end()) {
      within.Set(it->second);
    }
  }
  if (cdc_edges != nullptr && !cdc_edges->empty()) {
    std::vector<join_order::RelHyperGraph::EquivColPair> equiv_pairs;
    if (!conjuncts_.empty()) {
      equiv_pairs.resize(cdc_edges->size());
      std::unordered_map<std::string, uint64_t> col_ids;
      const auto col_id = [&](const Col& c) -> uint64_t {
        const std::string key = c.schema + '\0' + c.name;
        const auto [it, ins] = col_ids.emplace(key, col_ids.size());
        return it->second;
      };
      for (size_t ei = 0; ei < cdc_edges->size(); ++ei) {
        const join_order::CdcEdge& ce = (*cdc_edges)[ei];
        if (ce.kind != JoinKind::kInner || !ce.rules.empty() ||
            ce.left.PopCount() != 1 || ce.right.PopCount() != 1) {
          continue;
        }
        const size_t li = *ce.left.MinBit();
        const size_t ri = *ce.right.MinBit();
        if (li >= n || ri >= n) {
          continue;
        }
        const auto lit = relation_index_.find(rels[li]);
        const auto rit = relation_index_.find(rels[ri]);
        if (lit == relation_index_.end() || rit == relation_index_.end()) {
          continue;
        }
        plan_ir::RelBitSet pair_bits;
        pair_bits.Set(lit->second);
        pair_bits.Set(rit->second);
        std::optional<std::pair<Col, Col>> unique_eq;
        bool ambiguous = false;
        for (size_t ci = 0;
             ci < conjuncts_.size() && ci < conjunct_bits_.size(); ++ci) {
          if (conjunct_root_only_[ci] != 0U ||
              conjunct_bits_[ci] != pair_bits) {
            continue;
          }
          if (const auto eq = MatchColEq(conjuncts_[ci])) {
            if (unique_eq.has_value()) {
              ambiguous = true;
              break;
            }
            unique_eq = *eq;
          }
        }
        if (!ambiguous && unique_eq.has_value()) {
          const Column* c1 = LookupMemoCol(*this, unique_eq->first);
          const Column* c2 = LookupMemoCol(*this, unique_eq->second);
          const bool compat = c1 == nullptr || c2 == nullptr
                                  ? table_schemas_.empty()
                                  : (c1->Type() == c2->Type() &&
                                     c1->IsUnsigned() == c2->IsUnsigned() &&
                                     c1->GetCollation() == c2->GetCollation());
          if (compat) {
            equiv_pairs[ei] = join_order::RelHyperGraph::EquivColPair{
                .lhs_col = col_id(unique_eq->first),
                .rhs_col = col_id(unique_eq->second),
                .valid = true,
            };
          }
        }
      }
    }
    return join_order::RelHyperGraph::FromCdcEdges(n, std::move(hg.base_rows),
                                                   *cdc_edges, equiv_pairs);
  }
  // Build hyperedges directly from multi-relation conjuncts (no binary-clique
  // flattening) with EC deduplication for transitive inner column equalities.
  std::unordered_map<std::string, size_t> col_idx;
  std::vector<size_t> dsu;
  auto get_col = [&](const Col& c) -> size_t {
    const std::string k = c.schema + '\0' + c.name;
    auto [it, ins] = col_idx.emplace(k, dsu.size());
    if (ins) {
      dsu.push_back(dsu.size());
    }
    return it->second;
  };
  auto dsu_find = [&](size_t x) {
    while (dsu[x] != x) {
      dsu[x] = dsu[dsu[x]];
      x = dsu[x];
    }
    return x;
  };
  std::vector<size_t> edge_dsu_col;
  for (size_t i = 0; i < conjuncts_.size() && i < conjunct_bits_.size(); ++i) {
    if (conjunct_root_only_[i] != 0U) {
      continue;
    }
    const plan_ir::RelBitSet& cm = conjunct_bits_[i];
    if (cm.PopCount() < 2 || !cm.IsSubsetOf(within)) {
      continue;
    }
    plan_ir::RelBitSet loc;
    for (size_t r = 0; r < n; ++r) {
      if (const auto it = relation_index_.find(rels[r]);
          it != relation_index_.end() && cm.Test(it->second)) {
        loc.Set(r);
      }
    }
    if (loc.PopCount() < 2) {
      continue;
    }
    const size_t first = *loc.MinBit();
    plan_ir::RelBitSet left = plan_ir::RelBitSet::Single(first);
    plan_ir::RelBitSet right = loc.Difference(left);
    double lrows = hg.base_rows[first];
    double rrows = 1.0;
    right.ForEachBit([&](size_t b) {
      const double next = rrows * hg.base_rows[b];
      rrows = std::isfinite(next) ? next : std::numeric_limits<double>::max();
    });
    join_order::RelHyperEdge he;
    he.left = std::move(left);
    he.right = std::move(right);
    he.kind = JoinKind::kInner;
    he.symmetric = loc.PopCount() >= 3;
    he.selectivity =
        EstimateEdgeSelectivity(*this, conjuncts_[i], lrows, rrows);
    size_t ec_node = std::numeric_limits<size_t>::max();
    if (const auto eq = MatchColEq(conjuncts_[i])) {
      const Column* c1 = LookupMemoCol(*this, eq->first);
      const Column* c2 = LookupMemoCol(*this, eq->second);
      const bool compat = c1 == nullptr || c2 == nullptr
                              ? table_schemas_.empty()
                              : (c1->Type() == c2->Type() &&
                                 c1->IsUnsigned() == c2->IsUnsigned() &&
                                 c1->GetCollation() == c2->GetCollation());
      if (compat) {
        const size_t a = dsu_find(get_col(eq->first));
        const size_t b = dsu_find(get_col(eq->second));
        if (a != b) {
          dsu[b] = a;
        }
        ec_node = a;
      }
    }
    edge_dsu_col.push_back(ec_node);
    hg.edges.push_back(std::move(he));
  }
  std::unordered_map<size_t, int32_t> root_to_ec;
  int32_t next_ec = 0;
  for (size_t ei = 0; ei < hg.edges.size(); ++ei) {
    if (edge_dsu_col[ei] == std::numeric_limits<size_t>::max()) {
      continue;
    }
    const size_t r = dsu_find(edge_dsu_col[ei]);
    auto [it, ins] = root_to_ec.emplace(r, next_ec);
    if (ins) {
      ++next_ec;
    }
    hg.edges[ei].equiv_class = it->second;
  }
  return hg;
}

join_order::RelDpHypResult Memo::SolveJoinOrder(
    const StrVec& rels, size_t max_pairs,
    const std::vector<join_order::CdcEdge>* cdc_edges,
    const join_order::RelHyperGraph* prebuilt_graph,
    join_order::EmitPairFn emit_pair_fn,
    const std::vector<double>* leaf_payload_bytes,
    const std::vector<StrVec>* leaf_rels,
    const std::vector<Expr>* cdc_preds) const {
  std::optional<join_order::RelHyperGraph> owned_hg;
  if (prebuilt_graph == nullptr) {
    owned_hg = BuildRelHyperGraph(rels, cdc_edges);
  }
  const join_order::RelHyperGraph& hg =
      prebuilt_graph != nullptr ? *prebuilt_graph : *owned_hg;
  join_order::DpHypOptions opts;
  opts.max_pairs = max_pairs;
  opts.max_visits = join_order::RelDpHypSolver::DefaultMaxVisits(max_pairs);
  opts.emit_pair_fn = std::move(emit_pair_fn);
  if (const auto& cb = JoinCardinalityCallback()) {
    constexpr size_t kUnmappedLeaf = std::numeric_limits<size_t>::max();
    std::vector<size_t> local_to_global;
    plan_ir::RelBitSet seen_global;
    size_t mapped_count = 0;
    if (leaf_rels != nullptr && leaf_rels->size() == hg.num_relations) {
      local_to_global.assign(leaf_rels->size(), kUnmappedLeaf);
      for (size_t i = 0; i < leaf_rels->size(); ++i) {
        const StrVec& lrs = (*leaf_rels)[i];
        if (lrs.size() != 1) {
          continue;
        }
        const auto it = relation_index_.find(lrs[0]);
        if (it == relation_index_.end() || seen_global.Test(it->second)) {
          continue;
        }
        seen_global.Set(it->second);
        local_to_global[i] = it->second;
        ++mapped_count;
      }
    } else if (leaf_payload_bytes == nullptr &&
               rels.size() == hg.num_relations) {
      local_to_global.assign(rels.size(), kUnmappedLeaf);
      for (size_t i = 0; i < rels.size(); ++i) {
        const auto it = relation_index_.find(rels[i]);
        if (it == relation_index_.end() || seen_global.Test(it->second)) {
          continue;
        }
        seen_global.Set(it->second);
        local_to_global[i] = it->second;
        ++mapped_count;
      }
    }
    if (mapped_count >= 2) {
      opts.cardinality_fn =
          [cb, map = std::move(local_to_global)](
              const join_order::JoinCardinalityInput& in) -> double {
        bool all_mapped = true;
        plan_ir::RelBitSet gl;
        plan_ir::RelBitSet gr;
        in.lhs_rels.ForEachBit([&](size_t b) {
          if (b >= map.size() || map[b] == kUnmappedLeaf) {
            all_mapped = false;
          } else {
            gl.Set(map[b]);
          }
        });
        in.rhs_rels.ForEachBit([&](size_t b) {
          if (b >= map.size() || map[b] == kUnmappedLeaf) {
            all_mapped = false;
          } else {
            gr.Set(map[b]);
          }
        });
        if (!all_mapped) {
          const double sel =
              join_order::detail::SanitizeSelectivity(in.combined_selectivity);
          const double log_l = join_order::detail::SafeLog(in.lhs_rows);
          const double log_r = join_order::detail::SafeLog(in.rhs_rows);
          return std::max(1.0, join_order::detail::SafeExp(
                                   join_order::detail::EstimateJoinLogRows(
                                       log_l, log_r, std::log(sel), in.kind)));
        }
        return cb(join_order::JoinCardinalityInput{
            .lhs_rels = gl,
            .rhs_rels = gr,
            .lhs_rows = in.lhs_rows,
            .rhs_rows = in.rhs_rows,
            .kind = in.kind,
            .combined_selectivity = in.combined_selectivity,
            .edge_indices = in.edge_indices,
        });
      };
    }
  }
  std::vector<double> rel_payload_bytes;
  if (leaf_payload_bytes != nullptr) {
    rel_payload_bytes = *leaf_payload_bytes;
    rel_payload_bytes.resize(hg.num_relations, 48.0);
  } else {
    rel_payload_bytes.assign(rels.size(), 48.0);
    for (size_t i = 0; i < rels.size(); ++i) {
      rel_payload_bytes[i] = EstimateSingleRelPayloadBytes(*this, rels[i]);
    }
  }
  // Precompute leading-index probe eligibility per local leaf so DPhyp can
  // recognize IndexJoin-favorable shapes (especially for k > 10 where only top
  // seed trees reach Memo physical exploration) alongside HashJoin. Inner and
  // non-inner (LEFT/SEMI/ANTI) edges are tracked separately so non-inner cuts
  // never misfire on unrelated inner conjuncts, and per-index leaf-page stats
  // are retained for fanout and leaf-scan I/O costing.
  struct LeadIndexInfo {
    double leaf_pages{0.0};
    double bloat{1.0};

    [[nodiscard]] static bool IsBetter(const LeadIndexInfo& cand,
                                       const LeadIndexInfo& cur) noexcept {
      const bool cand_measured =
          std::isfinite(cand.leaf_pages) && cand.leaf_pages > 0.0;
      const bool cur_measured =
          std::isfinite(cur.leaf_pages) && cur.leaf_pages > 0.0;
      if (cand_measured != cur_measured) {
        return cand_measured;
      }
      if (!cand_measured) {
        return false;
      }
      const double cand_cost = cand.leaf_pages * cand.bloat;
      const double cur_cost = cur.leaf_pages * cur.bloat;
      return std::isfinite(cand_cost) &&
             (!std::isfinite(cur_cost) || cand_cost < cur_cost);
    }
  };
  struct EdgeIndexProbe {
    size_t inner_leaf{0};
    size_t outer_leaf{0};
    JoinKind kind{JoinKind::kInner};
    LeadIndexInfo meta{};
  };
  const auto merge_lead_meta = [](FlatHashMap<size_t, LeadIndexInfo>& map,
                                  size_t outer_leaf,
                                  const LeadIndexInfo& cand) {
    const auto [it, ins] = map.try_emplace(outer_leaf, cand);
    if (!ins && LeadIndexInfo::IsBetter(cand, it->second)) {
      it->second = cand;
    }
  };
  std::vector<plan_ir::RelBitSet> inner_indexed_from(hg.num_relations);
  std::vector<FlatHashMap<size_t, LeadIndexInfo>> inner_probe_meta(
      hg.num_relations);
  std::vector<plan_ir::RelBitSet> non_inner_indexed_from(hg.num_relations);
  std::vector<FlatHashMap<size_t, LeadIndexInfo>> non_inner_probe_meta(
      hg.num_relations);
  const bool use_edge_index = cdc_edges != nullptr && cdc_preds != nullptr &&
                              cdc_edges->size() == hg.edges.size();
  std::vector<std::vector<EdgeIndexProbe>> edge_probes(
      use_edge_index ? cdc_edges->size() : 0U);
  std::vector<double> leaf_index_base_rows(hg.num_relations, 1.0);
  if (const RuleContext* rc = ActiveRuleContext();
      rc != nullptr && !rc->tables.empty()) {
    FlatHashMap<std::string, size_t> rel_to_local;
    std::vector<FlatHashMap<std::string, LeadIndexInfo>> lead_keys(
        hg.num_relations);
    bool any_indexed = false;
    for (size_t i = 0; i < hg.num_relations; ++i) {
      std::string rname;
      if (leaf_rels != nullptr && leaf_rels->size() == hg.num_relations) {
        if ((*leaf_rels)[i].size() == 1) {
          rname = (*leaf_rels)[i][0];
        }
      } else if (leaf_payload_bytes == nullptr &&
                 rels.size() == hg.num_relations) {
        rname = rels[i];
      }
      if (rname.empty()) {
        continue;
      }
      rel_to_local.emplace(rname, i);
      const auto tit = rc->tables.find(rname);
      if (tit == rc->tables.end() || tit->second == nullptr ||
          tit->second->IndexCount() == 0) {
        continue;
      }
      const auto sit = rc->statistics.find(rname);
      const TableStatistics* st =
          (sit != rc->statistics.end()) ? sit->second.get() : nullptr;
      const auto* idx_stats_vec = st != nullptr ? st->Indexes() : nullptr;
      const auto lookup_idx_meta = [&](const Index& idx) -> LeadIndexInfo {
        if (idx_stats_vec == nullptr) {
          return {};
        }
        const uint64_t root = static_cast<uint64_t>(idx.Root());
        const IndexStats* hit = nullptr;
        for (const IndexStats& is : *idx_stats_vec) {
          if (root != 0 && is.root_pid != 0) {
            if (is.root_pid == root) {
              hit = &is;
              break;
            }
            continue;
          }
          if (!idx.sc_.name_.empty() &&
              IdentifierEquals(is.index_name, idx.sc_.name_)) {
            hit = &is;
            break;
          }
        }
        if (hit == nullptr || hit->leaf_pages() == 0) {
          return {};
        }
        const double raw_bloat = hit->entry_count > 0 ? hit->BloatRatio() : 1.0;
        return LeadIndexInfo{
            .leaf_pages = static_cast<double>(hit->leaf_pages()),
            .bloat = std::isfinite(raw_bloat) ? std::clamp(raw_bloat, 1.0, 4.0)
                                              : 1.0,
        };
      };
      const Schema& tsc = tit->second->GetSchema();
      for (size_t io = 0; io < tit->second->IndexCount(); ++io) {
        const Index& idx = tit->second->GetIndex(io);
        if (!idx.sc_.key_.empty() && idx.sc_.key_[0] < tsc.ColumnCount()) {
          const std::string klow =
              AsciiToLower(tsc.GetColumn(idx.sc_.key_[0]).Name().name);
          const LeadIndexInfo meta = lookup_idx_meta(idx);
          const auto [lit, ins] = lead_keys[i].try_emplace(klow, meta);
          if (!ins && LeadIndexInfo::IsBetter(meta, lit->second)) {
            lit->second = meta;
          }
        }
      }
      if (!lead_keys[i].empty()) {
        any_indexed = true;
        double brows = i < hg.base_rows.size() ? hg.base_rows[i] : 1.0;
        if (st != nullptr && st->LiveRows() > 0) {
          brows = std::max(brows, static_cast<double>(st->LiveRows()));
        }
        leaf_index_base_rows[i] = std::max(1.0, brows);
      }
    }
    if (any_indexed) {
      const auto resolve_local_leaf =
          [&](const Col& c) -> std::optional<size_t> {
        if (!c.schema.empty()) {
          const auto it = rel_to_local.find(c.schema);
          return it != rel_to_local.end() ? std::optional<size_t>(it->second)
                                          : std::nullopt;
        }
        if (const auto cid = ResolveColumnId(c, &rels)) {
          if (const auto* info = column_registry_.LookupColumn(*cid);
              info != nullptr && !info->qualifier.empty()) {
            const auto it = rel_to_local.find(info->qualifier);
            if (it != rel_to_local.end()) {
              return it->second;
            }
          }
        }
        return std::nullopt;
      };
      const auto eq_types_compat = [&](const Col& c1_name, const Col& c2_name) {
        const Column* c1 = LookupMemoCol(*this, c1_name);
        const Column* c2 = LookupMemoCol(*this, c2_name);
        if (c1 == nullptr || c2 == nullptr) {
          return true;
        }
        if (OneOf(c1->Type(), VT::kStruct, VT::kArray) ||
            OneOf(c2->Type(), VT::kStruct, VT::kArray)) {
          return false;
        }
        return c1->Type() == c2->Type() &&
               c1->IsUnsigned() == c2->IsUnsigned() &&
               c1->GetCollation() == c2->GetCollation();
      };
      if (use_edge_index) {
        for (size_t ei = 0; ei < cdc_edges->size(); ++ei) {
          const join_order::CdcEdge& ce = (*cdc_edges)[ei];
          if (!OneOf(ce.kind, JoinKind::kInner, JoinKind::kLeftOuter,
                     JoinKind::kSemi, JoinKind::kAnti) ||
              ce.pred_id >= cdc_preds->size() || !(*cdc_preds)[ce.pred_id]) {
            continue;
          }
          for (const Expr& conj : SplitConjuncts((*cdc_preds)[ce.pred_id])) {
            const auto eq = MatchColEq(conj);
            if (!eq) {
              continue;
            }
            const auto u = resolve_local_leaf(eq->first);
            const auto v = resolve_local_leaf(eq->second);
            if (!u.has_value() || !v.has_value() || *u == *v ||
                !eq_types_compat(eq->first, eq->second)) {
              continue;
            }
            const auto try_add = [&](size_t outer_i, size_t inner_i,
                                     const std::string& inner_col) {
              if (ce.kind != JoinKind::kInner &&
                  (!ce.right.Test(inner_i) || ce.right.Test(outer_i))) {
                return;
              }
              const auto kit = lead_keys[inner_i].find(AsciiToLower(inner_col));
              if (kit != lead_keys[inner_i].end()) {
                edge_probes[ei].push_back(EdgeIndexProbe{
                    .inner_leaf = inner_i,
                    .outer_leaf = outer_i,
                    .kind = ce.kind,
                    .meta = kit->second,
                });
              }
            };
            try_add(*u, *v, eq->second.name);
            try_add(*v, *u, eq->first.name);
          }
        }
      } else {
        for (size_t ci = 0; ci < conjuncts_.size(); ++ci) {
          if (ci < conjunct_root_only_.size() &&
              conjunct_root_only_[ci] != 0U) {
            continue;
          }
          const auto eq = MatchColEq(conjuncts_[ci]);
          if (!eq) {
            continue;
          }
          const auto u = resolve_local_leaf(eq->first);
          const auto v = resolve_local_leaf(eq->second);
          if (!u.has_value() || !v.has_value() || *u == *v ||
              !eq_types_compat(eq->first, eq->second)) {
            continue;
          }
          if (const auto kit =
                  lead_keys[*v].find(AsciiToLower(eq->second.name));
              kit != lead_keys[*v].end()) {
            inner_indexed_from[*v].Set(*u);
            merge_lead_meta(inner_probe_meta[*v], *u, kit->second);
          }
          if (const auto kit = lead_keys[*u].find(AsciiToLower(eq->first.name));
              kit != lead_keys[*u].end()) {
            inner_indexed_from[*u].Set(*v);
            merge_lead_meta(inner_probe_meta[*u], *v, kit->second);
          }
        }
        for (const Group& grp : groups_) {
          if (IsMergedAway(grp.id)) {
            continue;
          }
          for (const LE& e : grp.expressions) {
            const bool is_left_or_semi_anti =
                (e.operation == LO::kOuterJoin && e.join_type == 0) ||
                e.operation == LO::kSemiJoin ||
                (e.operation == LO::kAntiJoin &&
                 e.join_type != static_cast<uint8_t>(JoinKind::kNullAwareAnti));
            const bool is_right_outer =
                e.operation == LO::kOuterJoin && e.join_type == 1;
            if ((!is_left_or_semi_anti && !is_right_outer) ||
                e.children.size() != 2 || !e.predicate || !*e.predicate) {
              continue;
            }
            const GroupId outer_g =
                FindGroup(e.children[is_right_outer ? 1 : 0]);
            const GroupId inner_g =
                FindGroup(e.children[is_right_outer ? 0 : 1]);
            if (outer_g >= groups_.size() || inner_g >= groups_.size()) {
              continue;
            }
            const StrVec& orels = groups_[outer_g].relations;
            const StrVec& irels = groups_[inner_g].relations;
            for (const Expr& conj : SplitConjuncts(*e.predicate)) {
              const auto eq = MatchColEq(conj);
              if (!eq) {
                continue;
              }
              const auto u = resolve_local_leaf(eq->first);
              const auto v = resolve_local_leaf(eq->second);
              if (!u.has_value() || !v.has_value() || *u == *v ||
                  !eq_types_compat(eq->first, eq->second)) {
                continue;
              }
              const auto try_ni = [&](const Col& oc, size_t oi, const Col& ic,
                                      size_t ii) {
                const bool in_side =
                    (!ic.schema.empty() && Has(irels, ic.schema)) ||
                    (ic.schema.empty() && irels.size() == 1);
                const bool out_side =
                    (!oc.schema.empty() && Has(orels, oc.schema)) ||
                    (oc.schema.empty() && orels.size() == 1);
                if (!in_side || !out_side) {
                  return;
                }
                if (const auto kit = lead_keys[ii].find(AsciiToLower(ic.name));
                    kit != lead_keys[ii].end()) {
                  non_inner_indexed_from[ii].Set(oi);
                  merge_lead_meta(non_inner_probe_meta[ii], oi, kit->second);
                }
              };
              try_ni(eq->first, *u, eq->second, *v);
              try_ni(eq->second, *v, eq->first, *u);
            }
          }
        }
      }
    }
  }
  const RuleContext* active_rc = ActiveRuleContext();
  size_t mem_budget_bytes = join_cost_mem_bytes_;
  if (mem_budget_bytes == 0) {
    const size_t ops =
        active_rc != nullptr ? active_rc->concurrent_blocking_ops : 1;
    const size_t def_mem = DefaultPlannerOperatorMemoryBudgetBytes(ops);
    const size_t bb = active_rc != nullptr ? EffectiveOperatorMemoryBudgetBytes(
                                                 *active_rc, def_mem)
                                           : def_mem;
    const bool has_explicit_ctx_mem =
        active_rc != nullptr && active_rc->operator_memory_budget_bytes > 0;
    const size_t gl =
        has_explicit_ctx_mem ? 0 : QueryMemoryBudget::Global().Limit();
    mem_budget_bytes = gl > 0 ? std::min(bb, gl / 4) : bb;
  }
  const double mem_budget = static_cast<double>(mem_budget_bytes);
  const size_t explicit_dop =
      join_cost_dop_ > 0
          ? join_cost_dop_
          : (active_rc != nullptr ? active_rc->effective_dop : size_t{0});
  const size_t dop_cap = ConfiguredJoinCostDop(explicit_dop);
  const bool scale_dop_by_work = (active_rc != nullptr)
                                     ? (active_rc->effective_dop == 0)
                                     : (join_cost_dop_ == 0);
  opts.cost_fn = [rel_payload_bytes = std::move(rel_payload_bytes),
                  inner_indexed_from = std::move(inner_indexed_from),
                  inner_probe_meta = std::move(inner_probe_meta),
                  non_inner_indexed_from = std::move(non_inner_indexed_from),
                  non_inner_probe_meta = std::move(non_inner_probe_meta),
                  edge_probes = std::move(edge_probes), use_edge_index,
                  leaf_index_base_rows = std::move(leaf_index_base_rows),
                  mem_budget, dop_cap, scale_dop_by_work](
                     const join_order::JoinCostInput& in) -> double {
    const double lr = std::max(0.0, in.lhs_rows);
    const double rr = std::max(0.0, in.rhs_rows);
    const double out = std::max(0.0, in.out_rows);
    const auto& w = cost_model::kDefaultWeights;
    if (in.is_cross) {
      const double br = std::min(lr, rr);
      const double pr = std::max(lr, rr);
      return ((br * w.hash_build_row) + (pr * w.hash_probe_row) +
              (out * w.seq_row_scan)) *
             1000.0;
    }
    const auto side_bytes = [&](const plan_ir::RelBitSet* bs) -> double {
      if (bs == nullptr || bs->Empty()) {
        return 64.0;
      }
      double bytes = 16.0;
      bs->ForEachBit([&](size_t idx) {
        bytes += idx < rel_payload_bytes.size() ? rel_payload_bytes[idx] : 48.0;
      });
      return std::max(64.0, bytes);
    };
    const double lb = side_bytes(in.lhs_rels);
    const double rb = side_bytes(in.rhs_rels);
    bool build_left = (lr * lb) <= (rr * rb);
    switch (in.kind) {
      case JoinKind::kSemi:
      case JoinKind::kAnti:
        build_left = (lr * 4.0 < rr && rr >= 256.0);
        break;
      case JoinKind::kNullAwareAnti:
      case JoinKind::kMark:
      case JoinKind::kSingle:
        build_left = false;
        break;
      default:
        break;
    }
    const double br = build_left ? lr : rr;
    const double bb = build_left ? lb : rb;
    const double pr = build_left ? rr : lr;
    const double pb = build_left ? rb : lb;
    const double build_work =
        br * w.hash_build_row * std::sqrt(std::max(1.0, bb / 128.0));
    const double probe_work =
        pr * w.hash_probe_row * std::sqrt(std::max(1.0, pb / 128.0));
    const double emit_excess =
        (std::isfinite(out) && out > (lr + rr)) ? (out - (lr + rr)) : 0.0;
    const double emit_work = emit_excess * w.seq_row_scan;
    double cpu = build_work + probe_work + emit_work;
    const double work_rows = br + pr;
    if (dop_cap > 1 && work_rows >= 1024.0) {
      const size_t step_dop =
          scale_dop_by_work ? std::min(dop_cap, JoinCostWorkTasks(work_rows))
                            : dop_cap;
      if (step_dop > 1) {
        cpu /= cost_model::ParallelSpeedup(step_dop, 0.88);
      }
    }
    double spill = 0.0;
    const double build_bytes = br * bb;
    if (mem_budget > 0.0 && build_bytes > mem_budget) {
      MemoryBudget mb;
      mb.max_memory_bytes = mem_budget;
      mb.row_size_bytes = bb;
      // EstimateMemorySpillCost(kHashJoin) applies a 2x factor for callers that
      // only pass the build side; price both explicit build and probe streams
      // at the 1x per-stream kSort rate to match EstimateHashJoinSpillCost.
      spill = EstimateMemorySpillCost(OperatorCostKind::kSort, br, mb);
      if (std::isfinite(build_bytes) && pr > 0.0) {
        const double spill_frac =
            std::clamp((build_bytes - mem_budget) / build_bytes, 0.0, 1.0);
        const double fan = std::clamp(mem_budget / 65536.0, 2.0, 32.0);
        const double passes =
            std::log(build_bytes / mem_budget) / std::log(fan);
        const double probe_spill =
            pr * pb * spill_frac * (1.0 + passes) * w.spill_byte_factor;
        if (std::isfinite(probe_spill)) {
          spill += probe_spill;
        }
      }
      spill += br * 0.05;
    }
    double best_cost = cpu + spill;
    if (in.lhs_rels != nullptr && in.rhs_rels != nullptr) {
      const auto try_index_join = [&](const plan_ir::RelBitSet* outer_rels,
                                      double outer_rows,
                                      const plan_ir::RelBitSet* inner_rels,
                                      double inner_bytes) {
        if (inner_rels->PopCount() != 1) {
          return;
        }
        const size_t j = *inner_rels->MinBit();
        bool matched = false;
        LeadIndexInfo best_meta{};
        const auto consider_meta = [&](const LeadIndexInfo& m) {
          if (!matched || LeadIndexInfo::IsBetter(m, best_meta)) {
            best_meta = m;
            matched = true;
          }
        };
        if (use_edge_index && !in.edge_indices.empty()) {
          for (const size_t ei : in.edge_indices) {
            if (ei >= edge_probes.size()) {
              continue;
            }
            for (const EdgeIndexProbe& ep : edge_probes[ei]) {
              if (ep.inner_leaf == j && ep.kind == in.kind &&
                  outer_rels->Test(ep.outer_leaf)) {
                consider_meta(ep.meta);
              }
            }
          }
        } else {
          const auto& idx_from = in.kind == JoinKind::kInner
                                     ? inner_indexed_from
                                     : non_inner_indexed_from;
          const auto& meta_map = in.kind == JoinKind::kInner
                                     ? inner_probe_meta
                                     : non_inner_probe_meta;
          if (j < idx_from.size() && outer_rels->Intersects(idx_from[j])) {
            outer_rels->Intersect(idx_from[j]).ForEachBit([&](size_t oi) {
              if (const auto mit = meta_map[j].find(oi);
                  mit != meta_map[j].end()) {
                consider_meta(mit->second);
              } else {
                consider_meta(LeadIndexInfo{});
              }
            });
          }
        }
        if (!matched) {
          return;
        }
        const double inner_base = std::max(2.0, leaf_index_base_rows[j]);
        const double est_fanout =
            (outer_rows > 0.0 &&
             (in.kind == JoinKind::kInner || in.kind == JoinKind::kLeftOuter))
                ? std::max(1.0, out / outer_rows)
                : 1.0;
        const double fanout = std::clamp(est_fanout, 1.0, inner_base);
        const double probe_scale =
            best_meta.leaf_pages > 0.0
                ? std::max(1.0,
                           std::log2(std::max(2.0, best_meta.leaf_pages)) / 4.0)
                : 1.0;
        const double probe_depth =
            ((std::log2(inner_base) * 0.5) + 1.0) * probe_scale;
        const double width_scale =
            std::sqrt(std::max(1.0, inner_bytes / 128.0));
        const double leaf_scan_io =
            (best_meta.leaf_pages > 0.0 && inner_base > 0.0)
                ? (best_meta.leaf_pages *
                   std::clamp(fanout / inner_base, 0.0, 1.0) * 0.5 *
                   best_meta.bloat)
                : 0.0;
        const double per_probe = (probe_depth * w.sort_compare * 2.0) +
                                 (fanout * w.random_heap_fetch * width_scale) +
                                 leaf_scan_io;
        const double ij = (outer_rows * per_probe) + emit_work;
        if (std::isfinite(ij) && ij < best_cost) {
          best_cost = ij;
        }
      };
      if (in.kind == JoinKind::kInner) {
        try_index_join(in.lhs_rels, lr, in.rhs_rels, rb);
        try_index_join(in.rhs_rels, rr, in.lhs_rels, lb);
      } else if (OneOf(in.kind, JoinKind::kLeftOuter, JoinKind::kSemi,
                       JoinKind::kAnti)) {
        try_index_join(in.lhs_rels, lr, in.rhs_rels, rb);
      }
    }
    return best_cost;
  };
  opts.deadline_fn = MemoDeadlineExpired;
  join_order::RelDpHypSolver solver(hg, std::move(opts));
  join_order::RelDpHypResult res = solver.Solve();
  dphyp_pairs_evaluated_ += res.pairs_evaluated;
  dphyp_visits_ += res.visits;
  return res;
}

void Memo::Dump(std::ostream& out) const {
  if (dphyp_pairs_evaluated_ > 0 || dphyp_visits_ > 0) {
    out << "dphyp pairs=" << dphyp_pairs_evaluated_
        << " visits=" << dphyp_visits_ << "\n";
  }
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
             : (stored &&
                SameExpr(CanonicalizeConjuncts(*e.predicate), stored));
}

void EmitBipartition(Memo& m, GroupId g, const StrVec& rels,
                     const plan_ir::RelBitSet& left_local) {
  StrVec l, r;
  const size_t lc = left_local.PopCount();
  l.reserve(lc);
  r.reserve(rels.size() - lc);
  for (size_t i = 0; i < rels.size(); ++i) {
    (left_local.Test(i) ? l : r).push_back(rels[i]);
  }
  if (l.empty() || r.empty()) {
    return;
  }
  const GroupId lg = m.EnsureGroup(std::move(l));
  const GroupId rg_ = m.EnsureGroup(std::move(r));
  if (lg == kInvalidGroup || rg_ == kInvalidGroup) {
    return;
  }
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
        expr.operation == LO::kDerivedPlan ||
        expr.operation == LO::kVectorSearch || expr.operation == LO::kValues ||
        expr.operation == LO::kRecursiveCte) {
      has_base_op = true;
      continue;
    }
    if (expr.operation == LO::kSelection) {
      continue;
    }
    // `in_list_to_semi_join` adds a kSemiJoin(in_list_base, in_list_table)
    // alternative directly into a base kScan group; do not let it disqualify
    // the group from join enumeration.
    if (expr.operation == LO::kSemiJoin && expr.children.size() == 2 &&
        expr.children[1] < m.GroupCount() &&
        m.Get(expr.children[1]).relations.empty() &&
        m.Get(expr.children[1]).tag.starts_with("in_list_table:")) {
      continue;
    }
    // `or_to_union` adds a kUnionAll(or_union_branch:...) alternative directly
    // into a base kScan group; keep the group eligible for join enumeration.
    if (expr.operation == LO::kUnionAll && expr.children.size() >= 2 &&
        rg::all_of(expr.children, [&](GroupId cid) {
          return cid < m.GroupCount() &&
                 m.Get(cid).tag.starts_with("or_union_branch:");
        })) {
      continue;
    }
    return false;
  }
  return has_base_op;
}

std::string RelBitSetTag(const plan_ir::RelBitSet& bs) {
  std::string out;
  bool first = true;
  bs.ForEachBit([&](size_t b) {
    if (!first) {
      out.push_back('_');
    }
    first = false;
    AppendInteger(out, b);
  });
  return out;
}

plan_ir::RelBitSet Mask64ToRelBitSet(uint64_t mask) {
  plan_ir::RelBitSet bs;
  for (uint64_t m = mask; m != 0; m &= (m - 1)) {
    bs.Set(static_cast<size_t>(std::countr_zero(m)));
  }
  return bs;
}

Expr ResolveCdcCutPredicate(const plan_ir::RelBitSet& lhs,
                            const plan_ir::RelBitSet& rhs, JoinKind kind,
                            const std::vector<join_order::CdcEdge>* cdc_edges,
                            const std::vector<Expr>* cdc_preds) {
  if (cdc_edges == nullptr || cdc_preds == nullptr) {
    return {};
  }
  const bool comm = join_order::detail::IsCommutativeJoin(kind);
  std::vector<Expr> matched;
  for (const join_order::CdcEdge& ce : *cdc_edges) {
    if (ce.kind != kind || ce.pred_id >= cdc_preds->size() ||
        !(*cdc_preds)[ce.pred_id]) {
      continue;
    }
    if (ce.residual) {
      // Exactly the cut that first covers the residual's whole subtree.
      if (ce.tes.IsSubsetOf(lhs.Union(rhs)) && !ce.tes.IsSubsetOf(lhs) &&
          !ce.tes.IsSubsetOf(rhs)) {
        matched.push_back((*cdc_preds)[ce.pred_id]);
      }
      continue;
    }
    const bool fwd = ce.left.IsSubsetOf(lhs) && ce.right.IsSubsetOf(rhs);
    const bool bwd =
        comm && ce.left.IsSubsetOf(rhs) && ce.right.IsSubsetOf(lhs);
    if (fwd || bwd) {
      matched.push_back((*cdc_preds)[ce.pred_id]);
    }
  }
  return matched.empty() ? Expr{}
                         : CanonicalizeConjuncts(CombineConjuncts(matched));
}

// Fail-closed guard for emitted CD-C join trees. In any binary join tree the
// only cut that can apply an edge (see ResolveCdcCutPredicate) is the lowest
// one covering the edge's whole TES, so a predicate is applied exactly once
// iff that cut has the edge's kind and splits its TES endpoints. A cut that
// first covers some edge but does not apply it would silently drop the
// predicate (or change a non-inner join's kind); callers must not emit it.
// Inner edges without a predicate are plain cross products and never dropped.
bool CdcCutDropsEdge(const plan_ir::RelBitSet& lhs,
                     const plan_ir::RelBitSet& rhs, JoinKind kind,
                     const std::vector<join_order::CdcEdge>* cdc_edges,
                     const std::vector<Expr>* cdc_preds) {
  if (cdc_edges == nullptr || cdc_preds == nullptr) {
    return false;
  }
  const plan_ir::RelBitSet both = lhs.Union(rhs);
  const bool comm = join_order::detail::IsCommutativeJoin(kind);
  for (const join_order::CdcEdge& ce : *cdc_edges) {
    const bool has_pred =
        ce.pred_id < cdc_preds->size() && (*cdc_preds)[ce.pred_id];
    if (!has_pred && ce.kind == JoinKind::kInner) {
      continue;
    }
    const plan_ir::RelBitSet cover =
        ce.residual ? ce.tes : ce.tes.Union(ce.ses);
    if (cover.Empty() || !cover.IsSubsetOf(both) || cover.IsSubsetOf(lhs) ||
        cover.IsSubsetOf(rhs)) {
      continue;
    }
    if (!has_pred || ce.kind != kind) {
      return true;
    }
    if (ce.residual) {
      continue;
    }
    const bool fwd = ce.left.IsSubsetOf(lhs) && ce.right.IsSubsetOf(rhs);
    const bool bwd =
        comm && ce.left.IsSubsetOf(rhs) && ce.right.IsSubsetOf(lhs);
    if (!fwd && !bwd) {
      return true;
    }
  }
  return false;
}

bool CdcJoinTreeDropsEdge(const join_order::RelDpJoinNode* root,
                          const std::vector<join_order::CdcEdge>* cdc_edges,
                          const std::vector<Expr>* cdc_preds) {
  if (cdc_edges == nullptr || cdc_preds == nullptr) {
    return false;
  }
  std::vector<const join_order::RelDpJoinNode*> stack{root};
  while (!stack.empty()) {
    const join_order::RelDpJoinNode* cur = stack.back();
    stack.pop_back();
    if (cur == nullptr || !cur->left || !cur->right) {
      continue;
    }
    if (CdcCutDropsEdge(cur->left->rels, cur->right->rels, cur->kind, cdc_edges,
                        cdc_preds)) {
      return true;
    }
    stack.push_back(cur->left.get());
    stack.push_back(cur->right.get());
  }
  return false;
}

GroupId EnsureCdcIntermediateGroup(
    Memo& m, GroupId root_group, const plan_ir::RelBitSet& merged_bits,
    const plan_ir::RelBitSet& lhs_bits, const plan_ir::RelBitSet& rhs_bits,
    GroupId lg, GroupId rg_, JoinKind kind, const StrVec& fallback_rels,
    const std::vector<StrVec>* leaf_rels,
    const std::vector<uint8_t>* leaf_in_root_rels,
    const std::vector<join_order::CdcEdge>* cdc_edges,
    const std::vector<Expr>* cdc_preds) {
  lg = m.FindGroup(lg);
  rg_ = m.FindGroup(rg_);
  if (lg == kInvalidGroup || rg_ == kInvalidGroup) {
    return kInvalidGroup;
  }
  if (cdc_edges == nullptr) {
    return m.FindGroup(m.EnsureJoinGroup(lg, rg_));
  }
  bool all_in_root = true;
  if (leaf_in_root_rels != nullptr) {
    merged_bits.ForEachBit([&](size_t b) {
      if (b < leaf_in_root_rels->size() && (*leaf_in_root_rels)[b] == 0) {
        all_in_root = false;
      }
    });
  }
  if (all_in_root && kind == JoinKind::kInner && IsBaseInnerJoinGroup(m, lg) &&
      IsBaseInnerJoinGroup(m, rg_)) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    if (on && SameExpr(on, m.JoinConditionFor(m.Get(lg), m.Get(rg_)))) {
      return m.FindGroup(m.EnsureJoinGroup(lg, rg_));
    }
  }
  StrVec crels;
  merged_bits.ForEachBit([&](size_t b) {
    if (leaf_in_root_rels != nullptr && b < leaf_in_root_rels->size() &&
        (*leaf_in_root_rels)[b] == 0) {
      return;
    }
    if (leaf_rels != nullptr && b < leaf_rels->size()) {
      crels = UnionRels(crels, (*leaf_rels)[b]);
    } else if (b < fallback_rels.size()) {
      crels = UnionRels(crels, {fallback_rels[b]});
    }
  });
  if (crels.empty()) {
    return kInvalidGroup;
  }
  const std::string tag = "cdc_sub:" + GroupIdsTag({m.FindGroup(root_group)}) +
                          ":" + RelBitSetTag(merged_bits);
  return m.FindGroup(m.EnsureDerivedGroup(crels, tag));
}

GroupId EmitJoinCut(
    Memo& m, GroupId target, GroupId lg, GroupId rg_, JoinKind kind,
    const plan_ir::RelBitSet& lhs_bits, const plan_ir::RelBitSet& rhs_bits,
    const std::vector<join_order::CdcEdge>* cdc_edges,
    const std::vector<Expr>* cdc_preds,
    const std::vector<CdcJoinBlock::MarkMeta>* cdc_mark_meta = nullptr) {
  target = m.FindGroup(target);
  lg = m.FindGroup(lg);
  rg_ = m.FindGroup(rg_);
  if (target == kInvalidGroup || lg == kInvalidGroup || rg_ == kInvalidGroup ||
      lg == target || rg_ == target) {
    return target;
  }
  auto add_canon = [&](LE expr) {
    target = m.FindGroup(target);
    m.AddExpression(target, std::move(expr));
    target = m.FindGroup(target);
  };
  if (kind == JoinKind::kInner) {
    if (cdc_edges != nullptr) {
      const Expr on = ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind,
                                             cdc_edges, cdc_preds);
      if (on) {
        add_canon(m.NewJoin(lg, rg_, on));
        lg = m.FindGroup(lg);
        rg_ = m.FindGroup(rg_);
        add_canon(m.NewJoin(rg_, lg, on));
      } else {
        add_canon(LE{.operation = LO::kCrossJoin, .children = {lg, rg_}});
        lg = m.FindGroup(lg);
        rg_ = m.FindGroup(rg_);
        add_canon(LE{.operation = LO::kCrossJoin, .children = {rg_, lg}});
      }
    } else {
      add_canon(m.NewJoin(lg, rg_));
      lg = m.FindGroup(lg);
      rg_ = m.FindGroup(rg_);
      add_canon(m.NewJoin(rg_, lg));
    }
  } else if (kind == JoinKind::kLeftOuter) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    add_canon(Memo::NewOuterJoin(lg, rg_, on, 0));
  } else if (kind == JoinKind::kRightOuter) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    add_canon(Memo::NewOuterJoin(lg, rg_, on, 1));
  } else if (kind == JoinKind::kFullOuter) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    add_canon(Memo::NewOuterJoin(lg, rg_, on, 2));
    lg = m.FindGroup(lg);
    rg_ = m.FindGroup(rg_);
    add_canon(Memo::NewOuterJoin(rg_, lg, on, 2));
  } else if (kind == JoinKind::kSemi) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    add_canon(MakeBin(LO::kSemiJoin, lg, rg_, on));
  } else if (kind == JoinKind::kAnti || kind == JoinKind::kNullAwareAnti) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    const uint8_t anti_jt =
        kind == JoinKind::kAnti
            ? uint8_t{0}
            : static_cast<uint8_t>(JoinKind::kNullAwareAnti);
    add_canon(MakeBin(LO::kAntiJoin, lg, rg_, on, {}, {}, anti_jt));
  } else if (kind == JoinKind::kMark || kind == JoinKind::kSingle) {
    const Expr on =
        ResolveCdcCutPredicate(lhs_bits, rhs_bits, kind, cdc_edges, cdc_preds);
    LE expr =
        MakeBin(LO::kJoin, lg, rg_, on, {}, {}, static_cast<uint8_t>(kind));
    if (kind == JoinKind::kMark && cdc_edges != nullptr &&
        cdc_mark_meta != nullptr) {
      for (const join_order::CdcEdge& ce : *cdc_edges) {
        if (ce.kind == JoinKind::kMark && ce.pred_id < cdc_mark_meta->size() &&
            ce.left.IsSubsetOf(lhs_bits) && ce.right.IsSubsetOf(rhs_bits)) {
          expr.mark_column = (*cdc_mark_meta)[ce.pred_id].mark_column;
          expr.mark_null_aware = (*cdc_mark_meta)[ce.pred_id].mark_null_aware;
          break;
        }
      }
    }
    add_canon(std::move(expr));
  }
  return m.FindGroup(target);
}

void EmitJoinTreeIterative(
    Memo& m, GroupId root_group, const StrVec& rels,
    const std::shared_ptr<join_order::RelDpJoinNode>& root_node,
    const std::vector<join_order::CdcEdge>* cdc_edges = nullptr,
    const std::vector<Expr>* cdc_preds = nullptr,
    bool claim_large_subgroups = false,
    const std::vector<GroupId>* leaf_groups = nullptr,
    const std::vector<StrVec>* leaf_rels = nullptr,
    const std::vector<uint8_t>* leaf_in_root_rels = nullptr,
    const std::vector<CdcJoinBlock::MarkMeta>* cdc_mark_meta = nullptr) {
  if (!root_node || !root_node->left || !root_node->right) {
    return;
  }
  if (CdcJoinTreeDropsEdge(root_node.get(), cdc_edges, cdc_preds)) {
    // Keep the written join order already in `root_group`.
    m.MarkJoinEnumerationDegraded();
    return;
  }
  root_group = m.FindGroup(root_group);
  // Post-order emission creates each internal join group directly from its
  // already-created children (O(N) groups instead of O(N^2) ChooseSplit
  // chains). Mixed/CD-C intermediates use tagged `cdc_sub:` groups unless they
  // are exact canonical inner joins over untagged base groups.
  struct Frame {
    const join_order::RelDpJoinNode* node{nullptr};
    bool expanded{false};
  };
  std::unordered_map<const join_order::RelDpJoinNode*, GroupId> node_group;
  std::vector<Frame> stack;
  stack.push_back(Frame{.node = root_node.get(), .expanded = false});
  while (!stack.empty()) {
    Frame& f = stack.back();
    const join_order::RelDpJoinNode* cur = f.node;
    if (cur == nullptr) {
      stack.pop_back();
      continue;
    }
    if (!cur->left || !cur->right) {
      GroupId leaf_g = kInvalidGroup;
      size_t leaf_idx = std::numeric_limits<size_t>::max();
      if (cur->rel_idx >= 0) {
        leaf_idx = static_cast<size_t>(cur->rel_idx);
      } else if (cur->rels.PopCount() == 1) {
        leaf_idx = *cur->rels.MinBit();
      }
      if (leaf_groups != nullptr && leaf_idx < leaf_groups->size()) {
        leaf_g = m.FindGroup((*leaf_groups)[leaf_idx]);
      } else if (leaf_idx < rels.size()) {
        leaf_g = m.FindGroup(m.EnsureGroup({rels[leaf_idx]}));
      } else if (!cur->rels.Empty()) {
        StrVec lrels;
        cur->rels.ForEachBit([&](size_t b) {
          if (b < rels.size()) {
            lrels.push_back(rels[b]);
          }
        });
        if (!lrels.empty()) {
          leaf_g = m.FindGroup(m.EnsureGroup(std::move(lrels)));
        }
      }
      node_group.emplace(cur, leaf_g);
      stack.pop_back();
      continue;
    }
    if (!f.expanded) {
      f.expanded = true;
      stack.push_back(Frame{.node = cur->right.get(), .expanded = false});
      stack.push_back(Frame{.node = cur->left.get(), .expanded = false});
      continue;
    }
    stack.pop_back();
    const GroupId lg = m.FindGroup(node_group[cur->left.get()]);
    const GroupId rg_ = m.FindGroup(node_group[cur->right.get()]);
    if (lg == kInvalidGroup || rg_ == kInvalidGroup) {
      node_group.emplace(cur, kInvalidGroup);
      continue;
    }
    GroupId target = kInvalidGroup;
    if (cur == root_node.get()) {
      target = m.FindGroup(root_group);
    } else {
      target = EnsureCdcIntermediateGroup(
          m, root_group, cur->rels, cur->left->rels, cur->right->rels, lg, rg_,
          cur->kind, rels, leaf_rels, leaf_in_root_rels, cdc_edges, cdc_preds);
    }
    if (target == kInvalidGroup) {
      node_group.emplace(cur, kInvalidGroup);
      continue;
    }
    target = EmitJoinCut(m, target, lg, rg_, cur->kind, cur->left->rels,
                         cur->right->rels, cdc_edges, cdc_preds, cdc_mark_meta);
    node_group.emplace(cur, target);
    if (claim_large_subgroups && cur != root_node.get() &&
        target != kInvalidGroup) {
      if (cdc_edges == nullptr && cur->kind == JoinKind::kInner &&
          cur->rels.PopCount() >= 7) {
        (void)m.ClaimJoinEnumeration(target);
      } else if (cdc_edges != nullptr && !m.Get(target).tag.empty() &&
                 cur->rels.PopCount() >= 3) {
        (void)m.ClaimJoinEnumeration(target);
      }
    }
  }
}

void SolveAndEmitDphypCuts(
    Memo& m, GroupId root_group, size_t k, const StrVec& rels,
    const join_order::RelHyperGraph& hg, size_t max_pairs,
    const std::vector<join_order::CdcEdge>* cdc_edges,
    const std::vector<Expr>* cdc_preds, const std::vector<GroupId>* leaf_groups,
    const std::vector<StrVec>* leaf_rels,
    const std::vector<uint8_t>* leaf_in_root_rels,
    const std::vector<double>* leaf_payload_bytes,
    const std::vector<CdcJoinBlock::MarkMeta>* cdc_mark_meta = nullptr) {
  constexpr size_t kMemoEmitPairCap = 512;
  const size_t top_alt_root_cuts = k > 10 ? 8U : 4U;
  constexpr size_t kTopProbeAltRootCuts = 2;

  struct RecordedCut {
    uint64_t l_mask{0};
    uint64_t r_mask{0};
    JoinKind kind{JoinKind::kInner};
  };
  struct AltRootCut {
    uint64_t canon_l{0};
    uint64_t canon_r{0};
    JoinKind kind{JoinKind::kInner};
    std::shared_ptr<join_order::RelDpJoinNode> node;
  };
  const uint64_t full_mask =
      k <= 64 ? join_order::detail::FullMask64(k) : uint64_t{0};
  const bool collect_all_cuts = k >= 3 && k <= 10;
  std::vector<RecordedCut> cuts;
  bool cuts_overflow = false;
  std::vector<AltRootCut> alt_roots;
  alt_roots.reserve(top_alt_root_cuts + 2);
  std::vector<AltRootCut> probe_alt_roots;
  probe_alt_roots.reserve(kTopProbeAltRootCuts + 1);

  const auto cheaper_alt_node = [](const join_order::RelDpJoinNode& a,
                                   const join_order::RelDpJoinNode& b) {
    if (a.cost < 1e300 && b.cost < 1e300) {
      if (a.cost != b.cost) {
        return a.cost < b.cost;
      }
    }
    if (a.log_cost != b.log_cost) {
      return a.log_cost < b.log_cost;
    }
    return a.log_rows < b.log_rows;
  };
  join_order::EmitPairFn emit_fn;
  if (k <= 64) {
    emit_fn = [&](const std::shared_ptr<join_order::RelDpJoinNode>& cand) {
      if (!cand || !cand->left || !cand->right) {
        return;
      }
      const uint64_t lm =
          join_order::detail::RelBitSetToMask64(cand->left->rels);
      const uint64_t rm =
          join_order::detail::RelBitSetToMask64(cand->right->rels);
      if (lm == 0 || rm == 0) {
        return;
      }
      const bool comm = join_order::detail::IsCommutativeJoin(cand->kind);
      if (collect_all_cuts && !cuts_overflow && (!comm || lm < rm)) {
        if (cuts.size() < kMemoEmitPairCap) {
          cuts.push_back(
              RecordedCut{.l_mask = lm, .r_mask = rm, .kind = cand->kind});
        } else {
          cuts_overflow = true;
          cuts.clear();
        }
      }
      if ((lm | rm) == full_mask) {
        const uint64_t cl = comm ? std::min(lm, rm) : lm;
        const uint64_t cr = comm ? std::max(lm, rm) : rm;
        auto record_alt = [&](std::vector<AltRootCut>& pool, size_t cap) {
          for (AltRootCut& existing : pool) {
            if (existing.canon_l == cl && existing.canon_r == cr &&
                existing.kind == cand->kind) {
              if (cheaper_alt_node(*cand, *existing.node)) {
                existing.node = cand;
              }
              return;
            }
          }
          if (pool.size() < cap) {
            pool.push_back(AltRootCut{.canon_l = cl,
                                      .canon_r = cr,
                                      .kind = cand->kind,
                                      .node = cand});
          } else {
            size_t worst = 0;
            for (size_t i = 1; i < pool.size(); ++i) {
              if (cheaper_alt_node(*pool[worst].node, *pool[i].node)) {
                worst = i;
              }
            }
            if (cheaper_alt_node(*cand, *pool[worst].node)) {
              pool[worst] = AltRootCut{.canon_l = cl,
                                       .canon_r = cr,
                                       .kind = cand->kind,
                                       .node = cand};
            }
          }
        };
        record_alt(alt_roots, top_alt_root_cuts + 1);
        if (k > 10 && (std::popcount(lm) == 1 || std::popcount(rm) == 1)) {
          record_alt(probe_alt_roots, kTopProbeAltRootCuts);
        }
      }
    };
  }

  std::vector<StrVec> filtered_cb_leaf_rels;
  const std::vector<StrVec>* cb_leaf_rels = leaf_rels;
  if (cb_leaf_rels != nullptr && leaf_groups != nullptr &&
      leaf_groups->size() == cb_leaf_rels->size()) {
    filtered_cb_leaf_rels.resize(cb_leaf_rels->size());
    size_t mapped_base_leaves = 0;
    for (size_t i = 0; i < leaf_groups->size(); ++i) {
      const GroupId lg = m.FindGroup((*leaf_groups)[i]);
      if (lg >= m.GroupCount()) {
        continue;
      }
      const Group& lgrp = m.Get(lg);
      const bool is_base_scan_leaf =
          !lgrp.sample_barrier && !lgrp.branch_local &&
          lgrp.HasBaseCardinality() && lgrp.relations.size() == 1 &&
          !lgrp.expressions.empty() &&
          rg::any_of(lgrp.expressions,
                     [](const LE& ex) { return ex.operation == LO::kScan; });
      if (is_base_scan_leaf) {
        filtered_cb_leaf_rels[i] = (*cb_leaf_rels)[i];
        ++mapped_base_leaves;
      }
    }
    cb_leaf_rels = mapped_base_leaves >= 2 ? &filtered_cb_leaf_rels : nullptr;
  }
  const join_order::RelDpHypResult res =
      m.SolveJoinOrder(rels, max_pairs, cdc_edges, &hg, std::move(emit_fn),
                       leaf_payload_bytes, cb_leaf_rels, cdc_preds);
  if (res.truncated || res.deadline_exceeded) {
    m.MarkJoinEnumerationDegraded();
  }
  root_group = m.FindGroup(root_group);
  const bool has_root_cut =
      collect_all_cuts && !res.truncated && !res.deadline_exceeded &&
      !cuts_overflow && res.root != nullptr &&
      rg::any_of(cuts,
                 [&](const RecordedCut& c) {
                   return (c.l_mask | c.r_mask) == full_mask;
                 }) &&
      rg::none_of(cuts, [&](const RecordedCut& c) {
        return CdcCutDropsEdge(Mask64ToRelBitSet(c.l_mask),
                               Mask64ToRelBitSet(c.r_mask), c.kind, cdc_edges,
                               cdc_preds);
      });
  if (has_root_cut) {
    rg::sort(cuts, [](const RecordedCut& a, const RecordedCut& b) {
      const int pa = std::popcount(a.l_mask | a.r_mask);
      const int pb = std::popcount(b.l_mask | b.r_mask);
      if (pa != pb) {
        return pa < pb;
      }
      const uint64_t ma = a.l_mask | a.r_mask;
      const uint64_t mb = b.l_mask | b.r_mask;
      if (ma != mb) {
        return ma < mb;
      }
      if (a.l_mask != b.l_mask) {
        return a.l_mask < b.l_mask;
      }
      if (a.r_mask != b.r_mask) {
        return a.r_mask < b.r_mask;
      }
      return static_cast<uint8_t>(a.kind) < static_cast<uint8_t>(b.kind);
    });
    FlatHashMap<uint64_t, GroupId> mask_group;
    mask_group.reserve(cuts.size() + k + 1);
    for (size_t i = 0; i < k; ++i) {
      GroupId lg = kInvalidGroup;
      if (leaf_groups != nullptr && i < leaf_groups->size()) {
        lg = m.FindGroup((*leaf_groups)[i]);
      } else if (i < rels.size()) {
        lg = m.FindGroup(m.EnsureGroup({rels[i]}));
      }
      if (lg != kInvalidGroup) {
        mask_group.emplace(uint64_t{1} << i, lg);
      }
    }
    mask_group.emplace(full_mask, root_group);
    bool emitted_root = false;
    bool hit_cap = false;
    for (const RecordedCut& cut : cuts) {
      const auto it_l = mask_group.find(cut.l_mask);
      const auto it_r = mask_group.find(cut.r_mask);
      if (it_l == mask_group.end() || it_r == mask_group.end()) {
        continue;
      }
      const GroupId lg = m.FindGroup(it_l->second);
      const GroupId rg_ = m.FindGroup(it_r->second);
      const uint64_t merged = cut.l_mask | cut.r_mask;
      const plan_ir::RelBitSet lbits = Mask64ToRelBitSet(cut.l_mask);
      const plan_ir::RelBitSet rbits = Mask64ToRelBitSet(cut.r_mask);
      GroupId target = kInvalidGroup;
      if (merged == full_mask) {
        target = m.FindGroup(root_group);
      } else if (const auto it_m = mask_group.find(merged);
                 it_m != mask_group.end()) {
        target = m.FindGroup(it_m->second);
      } else {
        target = EnsureCdcIntermediateGroup(
            m, root_group, Mask64ToRelBitSet(merged), lbits, rbits, lg, rg_,
            cut.kind, rels, leaf_rels, leaf_in_root_rels, cdc_edges, cdc_preds);
      }
      if (target == kInvalidGroup) {
        hit_cap = true;
        break;
      }
      target = EmitJoinCut(m, target, lg, rg_, cut.kind, lbits, rbits,
                           cdc_edges, cdc_preds, cdc_mark_meta);
      if (m.Get(target).expressions.empty()) {
        hit_cap = true;
        break;
      }
      mask_group[merged] = target;
      if (merged == full_mask) {
        emitted_root = true;
      } else if (std::popcount(merged) >= 3) {
        if (cdc_edges == nullptr || !m.Get(target).tag.empty()) {
          (void)m.ClaimJoinEnumeration(target);
        }
      }
    }
    if (!hit_cap && emitted_root) {
      return;
    }
  }

  const bool claim_sub = (cdc_edges != nullptr) || k > 10;
  EmitJoinTreeIterative(m, root_group, rels, res.root, cdc_edges, cdc_preds,
                        claim_sub, leaf_groups, leaf_rels, leaf_in_root_rels,
                        cdc_mark_meta);
  if (!res.root || (alt_roots.empty() && probe_alt_roots.empty()) ||
      (k > 10 && m.GroupCount() >= 240)) {
    return;
  }
  rg::sort(alt_roots, [&](const AltRootCut& a, const AltRootCut& b) {
    return cheaper_alt_node(*a.node, *b.node);
  });
  rg::sort(probe_alt_roots, [&](const AltRootCut& a, const AltRootCut& b) {
    return cheaper_alt_node(*a.node, *b.node);
  });
  uint64_t best_cl = 0;
  uint64_t best_cr = 0;
  if (res.root->left && res.root->right) {
    const uint64_t bl =
        join_order::detail::RelBitSetToMask64(res.root->left->rels);
    const uint64_t br =
        join_order::detail::RelBitSetToMask64(res.root->right->rels);
    const bool bcomm = join_order::detail::IsCommutativeJoin(res.root->kind);
    best_cl = bcomm ? std::min(bl, br) : bl;
    best_cr = bcomm ? std::max(bl, br) : br;
  }
  std::vector<std::tuple<uint64_t, uint64_t, JoinKind>> emitted_keys;
  if (res.root->left && res.root->right) {
    emitted_keys.emplace_back(best_cl, best_cr, res.root->kind);
  }
  size_t emitted_alts = 0;
  auto emit_pool = [&](const std::vector<AltRootCut>& pool, size_t max_add) {
    size_t added = 0;
    for (const AltRootCut& alt : pool) {
      if (added >= max_add || (k > 10 && m.GroupCount() >= 264)) {
        break;
      }
      const auto key = std::tuple{alt.canon_l, alt.canon_r, alt.kind};
      if (rg::find(emitted_keys, key) != emitted_keys.end()) {
        continue;
      }
      emitted_keys.push_back(key);
      EmitJoinTreeIterative(m, root_group, rels, alt.node, cdc_edges, cdc_preds,
                            claim_sub, leaf_groups, leaf_rels,
                            leaf_in_root_rels, cdc_mark_meta);
      ++added;
      ++emitted_alts;
    }
  };
  emit_pool(alt_roots, top_alt_root_cuts);
  emit_pool(probe_alt_roots, kTopProbeAltRootCuts);
  (void)emitted_alts;
}

void EnumerateMixedJoinGroup(Memo& m, GroupId g, const LE& e) {
  g = m.FindGroup(g);
  const Group& gg = m.Get(g);
  if (m.JoinEnumerationClaimed(g) || gg.branch_local || gg.sample_barrier ||
      gg.filter != nullptr || gg.tag.starts_with("cdc_sub:") ||
      e.children.size() != 2) {
    return;
  }
  auto blk = ExtractCdcJoinBlock(m, g, &e, /*forced_single_rels=*/nullptr,
                                 /*allow_opaque_leaves=*/true);
  if (!blk.has_value() || !blk->root || blk->leaf_groups.size() < 3 ||
      (!blk->has_non_inner && gg.tag.empty()) || !blk->has_any_pred) {
    return;
  }
  auto cdc_edges =
      join_order::GenerateCdc(*blk->root, MakeDefaultCdcNullReject(m, *blk));
  if (!cdc_edges.has_value() || cdc_edges->empty() ||
      !m.ClaimJoinEnumeration(g)) {
    return;
  }
  ExpandSplitInnerCdcEdges(*blk, &*cdc_edges);
  const size_t k = blk->leaf_groups.size();
  const auto equiv_pairs =
      BuildCdcEquivColPairs(m, *cdc_edges, blk->preds, &blk->pred_scopes);
  const join_order::RelHyperGraph hg = join_order::RelHyperGraph::FromCdcEdges(
      k, blk->leaf_rows, *cdc_edges, equiv_pairs);
  const size_t max_pairs =
      k <= 8 ? 2048
             : (k <= 16 ? 4096 : join_order::DpHypOptions::kDefaultMaxPairs);
  SolveAndEmitDphypCuts(m, g, k, blk->all_rels, hg, max_pairs, &*cdc_edges,
                        &blk->preds, &blk->leaf_groups, &blk->leaf_rels,
                        &blk->leaf_in_root_rels, &blk->leaf_payload_bytes,
                        &blk->pred_mark_meta);
  g = m.FindGroup(g);
  const GroupId l = m.FindGroup(e.children[0]);
  const GroupId r = m.FindGroup(e.children[1]);
  if (e.operation == LO::kJoin && e.join_type == 0) {
    if (e.predicate && *e.predicate) {
      m.AddExpression(g, m.NewJoin(r, l, *e.predicate));
    } else {
      m.AddExpression(g, MakeBin(LO::kJoin, r, l));
    }
  } else if (e.operation == LO::kCrossJoin) {
    m.AddExpression(g, LE{.operation = LO::kCrossJoin, .children = {r, l}});
  } else if (e.operation == LO::kOuterJoin && e.join_type == 2) {
    m.AddExpression(g,
                    Memo::NewOuterJoin(r, l, e.predicate.value_or(Expr{}), 2));
  }
}

bool TryEmitTreeCuts(Memo& m, GroupId g, const StrVec& rels,
                     const join_order::RelHyperGraph& hg, size_t max_pairs,
                     size_t max_connected_subgraphs) {
  const size_t n = rels.size();
  if (n < 2 || hg.edges.size() < n - 1) {
    return false;
  }
  // Deduplicate parallel binary edges so composite-key join trees are
  // recognized as trees rather than rejected by `edges.size() != n - 1`.
  std::vector<std::pair<size_t, size_t>> uniq_edges;
  uniq_edges.reserve(hg.edges.size());
  for (const join_order::RelHyperEdge& he : hg.edges) {
    if (he.kind != JoinKind::kInner || he.left.PopCount() != 1 ||
        he.right.PopCount() != 1) {
      return false;
    }
    const size_t u = *he.left.MinBit();
    const size_t v = *he.right.MinBit();
    if (u >= n || v >= n || u == v) {
      return false;
    }
    uniq_edges.emplace_back(std::min(u, v), std::max(u, v));
  }
  rg::sort(uniq_edges);
  uniq_edges.erase(std::unique(uniq_edges.begin(), uniq_edges.end()),
                   uniq_edges.end());
  if (uniq_edges.size() != n - 1) {
    return false;
  }
  std::vector<std::vector<size_t>> adj(n);
  for (const auto& [u, v] : uniq_edges) {
    adj[u].push_back(v);
    adj[v].push_back(u);
  }
  std::vector<size_t> order;
  std::vector<size_t> parent(n, n);
  std::vector<uint8_t> seen(n, 0);
  order.reserve(n);
  order.push_back(0);
  parent[0] = 0;
  seen[0] = 1;
  for (size_t qi = 0; qi < order.size(); ++qi) {
    const size_t u = order[qi];
    for (size_t v : adj[u]) {
      if (seen[v] == 0) {
        seen[v] = 1;
        parent[v] = u;
        order.push_back(v);
      }
    }
  }
  if (order.size() != n) {
    return false;
  }
  // Exact connected-subgraph count via bottom-up tree DP:
  //   sub_cnt[u] = prod_{c in children(u)} (1 + sub_cnt[c])
  //   total      = sum_u sub_cnt[u]
  // Chains stay O(n^2) (e.g. n=22 -> 253), whereas 10..32-table stars grow as
  // 2^(n-1) and would immediately hit the Memo GroupCount() >= 256 cap without
  // ever invoking RelDpHypSolver; return false so they route to RelDpHypSolver.
  const size_t sat = max_connected_subgraphs + 1;
  std::vector<size_t> sub_cnt(n, 1);
  size_t total_subgraphs = 0;
  for (size_t i = n; i > 0; --i) {
    const size_t v = order[i - 1];
    total_subgraphs = std::min(sat, total_subgraphs + sub_cnt[v]);
    if (total_subgraphs > max_connected_subgraphs) {
      return false;
    }
    if (v != 0) {
      const size_t p = parent[v];
      const size_t factor = std::min(sat, sub_cnt[v] + 1);
      sub_cnt[p] = sub_cnt[p] > sat / factor ? sat : sub_cnt[p] * factor;
    }
  }
  std::vector<plan_ir::RelBitSet> subtree(n);
  plan_ir::RelBitSet full;
  for (size_t i = 0; i < n; ++i) {
    full.Set(i);
  }
  for (size_t i = n; i > 0; --i) {
    const size_t v = order[i - 1];
    subtree[v].Set(v);
    if (v != 0) {
      subtree[parent[v]] = subtree[parent[v]].Union(subtree[v]);
    }
  }
  size_t emitted = 0;
  for (size_t i = 1; i < n; ++i) {
    if (emitted >= max_pairs) {
      return false;
    }
    const plan_ir::RelBitSet& s2 = subtree[order[i]];
    const plan_ir::RelBitSet s1 = full.Difference(s2);
    bool allowed = true;
    for (const join_order::RelHyperEdge& he : hg.edges) {
      if (he.left.Intersects(s1) && he.right.Intersects(s2) &&
          !join_order::ConflictRulesSatisfied(s1.Union(s2), he.rules)) {
        allowed = false;
        break;
      }
    }
    if (!allowed) {
      continue;
    }
    EmitBipartition(m, g, rels, s1);
    ++emitted;
  }
  return true;
}

size_t UntaggedGroupCount(const Memo& m) {
  size_t count = 0;
  for (GroupId i = 0; i < m.GroupCount(); ++i) {
    if (m.FindGroup(i) == i && m.Get(i).tag.empty()) {
      ++count;
    }
  }
  return count;
}

void EnumerateJoinGroup(Memo& m, GroupId g, const LE& e) {
  g = m.FindGroup(g);
  if (m.Get(g).tag.starts_with("mv_")) {
    return;
  }
  const StrVec rels = m.Get(g).relations;
  const size_t n = rels.size();
  const bool is_inner_or_cross =
      (e.operation == LO::kJoin && e.join_type == 0) ||
      e.operation == LO::kCrossJoin;
  const bool is_base_inner =
      is_inner_or_cross && n >= 3 && m.Get(g).tag.empty() &&
      !m.Get(g).branch_local && e.children.size() == 2 &&
      IsBaseInnerJoinGroup(m, e.children[0]) &&
      IsBaseInnerJoinGroup(m, e.children[1]) &&
      HasCanonicalStoredJoinPred(m, e.children[0], e.children[1], e);
  if (!is_base_inner) {
    EnumerateMixedJoinGroup(m, g, e);
    return;
  }
  if (!m.ClaimJoinEnumeration(g)) {
    return;
  }
  const auto commute = [&] {
    m.AddExpression(g, m.NewJoin(e.children[1], e.children[0]));
  };
  const bool cap = m.RelationCount() > 10 && n < m.RelationCount();
  if (cap && UntaggedGroupCount(m) >= 256) {
    m.MarkJoinEnumerationDegraded();
    commute();
    return;
  }

  // Fast pre-check matching GenerateCdcForRoot's chosen-expression walk so
  // pure inner-join trees skip allocating FlatHashMap/CdcNode/predicates.
  bool maybe_non_inner = false;
  if (n >= 2) {
    std::vector<GroupId> st{m.FindGroup(g)};
    std::unordered_set<GroupId> seen_cdc;
    while (!st.empty() && !maybe_non_inner) {
      const GroupId gid = st.back();
      st.pop_back();
      if (gid >= m.GroupCount() || !seen_cdc.insert(gid).second) {
        continue;
      }
      const Group& grp = m.Get(gid);
      if (grp.relations.size() <= 1) {
        continue;
      }
      for (const LE& ex : grp.expressions) {
        if (OneOf(ex.operation, LO::kJoin, LO::kOuterJoin, LO::kSemiJoin,
                  LO::kAntiJoin, LO::kCrossJoin) &&
            ex.children.size() == 2) {
          if (ex.operation != LO::kJoin || ex.join_type != 0) {
            maybe_non_inner = true;
          } else {
            st.push_back(m.FindGroup(ex.children[1]));
            st.push_back(m.FindGroup(ex.children[0]));
          }
          break;
        }
      }
    }
  }
  std::vector<Expr> cdc_preds;
  const auto cdc_edges = maybe_non_inner
                             ? m.GenerateCdcForRoot(g, rels, {}, &cdc_preds)
                             : std::nullopt;
  const bool has_non_inner_or_rules =
      cdc_edges.has_value() &&
      rg::any_of(*cdc_edges, [](const join_order::CdcEdge& ce) {
        return ce.kind != JoinKind::kInner || !ce.rules.empty();
      });
  const std::vector<join_order::CdcEdge>* active_cdc =
      has_non_inner_or_rules ? &*cdc_edges : nullptr;
  join_order::RelHyperGraph hg;
  if (active_cdc != nullptr) {
    std::vector<double> base_rows(n, 1.0);
    for (size_t i = 0; i < n; ++i) {
      base_rows[i] = std::max(1.0, m.RelationRows(rels[i]));
    }
    const auto equiv_pairs = BuildCdcEquivColPairs(m, *active_cdc, cdc_preds);
    hg = join_order::RelHyperGraph::FromCdcEdges(n, std::move(base_rows),
                                                 *active_cdc, equiv_pairs);
  } else {
    hg = m.BuildRelHyperGraph(rels, nullptr);
  }
  const plan_ir::RelBitSet within = m.Get(g).rel_bits;
  const bool connected = m.InducedSubgraphConnected(within);
  const size_t max_pairs =
      n <= 8 ? 2048
             : (n <= 16 ? 4096 : join_order::DpHypOptions::kDefaultMaxPairs);

  // For connected binary inner-join trees (including composite keys) whose
  // total connected-subgraph count fits the Memo budget, emit all O(n)
  // tree-edge cuts directly. High-degree stars (e.g. 10..32 tables, 2^(n-1)
  // subgraphs) bypass TryEmitTreeCuts and route straight to RelDpHypSolver
  // instead of hitting the 256-group cap mid-BFS. For small cyclic/hyperedge
  // graphs (n <= 6), emit valid connected bipartitions. For disconnected graphs
  // with
  // <= 6 connected components (n <= 12), emit only whole-component cuts so
  // connected components are never torn apart by cross joins. Everything else
  // runs the single adaptive RelDpHypSolver reusing the already-built `hg`.
  const size_t max_tree_subgraphs = cap ? 64U : 256U;
  if (!has_non_inner_or_rules && connected && n <= 32 &&
      TryEmitTreeCuts(m, g, rels, hg, max_pairs, max_tree_subgraphs)) {
    commute();
    return;
  }
  if (!has_non_inner_or_rules && !connected && n <= 12) {
    join_order::detail::Dsu dsu(n);
    for (const join_order::RelHyperEdge& he : hg.edges) {
      if (he.left.Empty() || he.right.Empty()) continue;
      const size_t anchor = *he.left.MinBit();
      if (anchor >= n) continue;
      he.left.ForEachBit([&](size_t b) {
        if (b < n) dsu.Unite(anchor, b);
      });
      he.right.ForEachBit([&](size_t b) {
        if (b < n) dsu.Unite(anchor, b);
      });
    }
    std::unordered_map<size_t, plan_ir::RelBitSet> cmap;
    for (size_t i = 0; i < n; ++i) {
      cmap[dsu.Find(i)].Set(i);
    }
    if (cmap.size() >= 2 && cmap.size() <= 6) {
      std::vector<plan_ir::RelBitSet> comps;
      comps.reserve(cmap.size());
      for (auto& [_, bs] : cmap) comps.push_back(std::move(bs));
      rg::sort(comps, [](const auto& a, const auto& b) {
        return *a.MinBit() < *b.MinBit();
      });
      const size_t total_cmasks = size_t{1} << comps.size();
      size_t emitted = 0;
      for (size_t cm = 1; cm + 1 < total_cmasks; cm += 2) {
        if (emitted >= max_pairs || (cap && UntaggedGroupCount(m) >= 256)) {
          m.MarkJoinEnumerationDegraded();
          break;
        }
        plan_ir::RelBitSet left_local;
        for (size_t ci = 0; ci < comps.size(); ++ci) {
          if (((cm >> ci) & 1U) != 0) {
            left_local = left_local.Union(comps[ci]);
          }
        }
        EmitBipartition(m, g, rels, left_local);
        ++emitted;
      }
      commute();
      return;
    }
  }
  if (!has_non_inner_or_rules && n <= 6) {
    const size_t total_locs = size_t{1} << n;
    size_t emitted = 0;
    const bool prune_disc = !connected && m.HasBinarySpanningGraph();
    for (size_t loc = 1; loc + 1 < total_locs; loc += 2) {
      if (emitted >= max_pairs || (cap && UntaggedGroupCount(m) >= 256)) {
        m.MarkJoinEnumerationDegraded();
        break;
      }
      plan_ir::RelBitSet left_local;
      plan_ir::RelBitSet left_global;
      for (size_t i = 0; i < n; ++i) {
        if (((loc >> i) & 1U) != 0) {
          left_local.Set(i);
          left_global = left_global.Union(m.RelBits({rels[i]}));
        }
      }
      const plan_ir::RelBitSet right_global = within.Difference(left_global);
      if (connected) {
        const bool require_sub_conn = m.HasBinarySpanningGraph();
        if ((require_sub_conn && (!m.InducedSubgraphConnected(left_global) ||
                                  !m.InducedSubgraphConnected(right_global))) ||
            !m.CutConnected(left_global, within)) {
          continue;
        }
      } else if (prune_disc && m.CutConnected(left_global, within)) {
        continue;
      }
      EmitBipartition(m, g, rels, left_local);
      ++emitted;
    }
    commute();
    return;
  }

  SolveAndEmitDphypCuts(m, g, n, rels, hg, max_pairs, active_cdc,
                        active_cdc != nullptr ? &cdc_preds : nullptr,
                        /*leaf_groups=*/nullptr, /*leaf_rels=*/nullptr,
                        /*leaf_in_root_rels=*/nullptr,
                        /*leaf_payload_bytes=*/nullptr);
  commute();
}

constexpr bool IsIdempotentAgg(AT t) noexcept {
  const AggregateTraits tr = GetAggregateTraits(t);
  return tr.idempotent_distinct && tr.is_deterministic;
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
OptExpr RewriteThroughOutputs(const Expr& e, const std::vector<NE>& outputs) {
  return RewriteThroughOutputsImpl(e, outputs, /*for_having=*/false);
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
bool SafePlannerExpression(const Memo& m, const Expr& e) {
  if (!e) {
    return false;
  }
  const EffectSummary eff =
      SummarizeEffects(e, [&](const ColumnName& col) -> const Column* {
        return col.name == "*" ? nullptr : LookupMemoCol(m, col);
      });
  if (!eff.IsPure() || eff.has_param_slot) {
    return false;
  }
  return !eff.may_throw || !SummarizeEffects(e).may_throw;
}
bool SafePlannerPushdownExpression(const Memo& m, const Expr& e) {
  if (!e) {
    return false;
  }
  if (SafePlannerExpression(m, e)) {
    return true;
  }
  const EffectSummary eff =
      SummarizeEffects(e, [&](const ColumnName& col) -> const Column* {
        return col.name == "*" ? nullptr : LookupMemoCol(m, col);
      });
  if (!eff.IsPure() || !eff.has_param_slot || eff.has_query ||
      eff.has_aggregate || eff.has_window || eff.has_lambda) {
    return false;
  }
  struct SafeType {
    VT type{VT::kNull};
    bool is_bool{false};
    bool is_unsigned{false};
    bool is_json{false};
    uint32_t collation{0};
  };
  const auto is_base_type = [](VT t) {
    return OneOf(t, VT::kInt64, VT::kDouble, VT::kNumeric, VT::kDate,
                 VT::kVarChar, VT::kBytes, VT::kTimestamp, VT::kDatetime,
                 VT::kTime, VT::kInterval);
  };
  constexpr uint32_t kMaxCollation =
      static_cast<uint32_t>(Collation::kCaseInsensitive);
  const auto valid_collation = [kMaxCollation](uint32_t c) {
    return c <= kMaxCollation;
  };
  const auto comparable = [&](const SafeType& a, const SafeType& b) {
    if (a.is_json || b.is_json || !valid_collation(a.collation) ||
        !valid_collation(b.collation) ||
        (a.collation != 0 && b.collation != 0 && a.collation != b.collation)) {
      return false;
    }
    const auto is_num = [](VT t) {
      return OneOf(t, VT::kInt64, VT::kDouble, VT::kNumeric);
    };
    return a.type == VT::kNull || b.type == VT::kNull ||
           (is_num(a.type) && is_num(b.type)) ||
           (a.type == b.type &&
            (a.type != VT::kDate || (!a.is_unsigned && !b.is_unsigned)) &&
            OneOf(a.type, VT::kDate, VT::kTimestamp, VT::kDatetime, VT::kTime,
                  VT::kInterval, VT::kBytes, VT::kVarChar));
  };
  const auto infer = [&](auto& self, const Expr& x,
                         size_t depth) -> std::optional<SafeType> {
    if (!x || depth > 64) {
      return std::nullopt;
    }
    switch (x->Type()) {
      case TT::kConstantValue: {
        if (const auto* slot = dynamic_cast<const ParameterSlot*>(x.get())) {
          if (slot->UsesPreparedValues()) {
            return std::nullopt;
          }
          const Value& v = slot->GetValue();
          if (v.IsNull()) {
            return SafeType{.type = VT::kNull, .is_bool = true};
          }
          if (!is_base_type(v.type) || v.IsVector()) {
            return std::nullopt;
          }
          const uint32_t coll =
              v.type == VT::kVarChar && !v.IsJson() ? v.Collation() : 0U;
          if (!valid_collation(coll)) {
            return std::nullopt;
          }
          return SafeType{.type = v.type,
                          .is_bool = false,
                          .is_unsigned = v.IsUnsigned(),
                          .is_json = v.IsJson(),
                          .collation = coll};
        }
        const Value& v = ValOf(x);
        if (v.IsNull()) {
          return SafeType{.type = VT::kNull, .is_bool = true};
        }
        if (!is_base_type(v.type) || v.IsVector()) {
          return std::nullopt;
        }
        const bool is_b = v.type == VT::kInt64 && !v.IsUnsigned() &&
                          (v.value.int_value == 0 || v.value.int_value == 1);
        const uint32_t coll =
            v.type == VT::kVarChar && !v.IsJson() ? v.Collation() : 0U;
        if (!valid_collation(coll)) {
          return std::nullopt;
        }
        return SafeType{.type = v.type,
                        .is_bool = is_b,
                        .is_unsigned = v.IsUnsigned(),
                        .is_json = v.IsJson(),
                        .collation = coll};
      }
      case TT::kColumnValue: {
        const Col& col = ColOf(x);
        const Column* c = col.name == "*" ? nullptr : LookupMemoCol(m, col);
        if (c == nullptr || !is_base_type(c->Type())) {
          return std::nullopt;
        }
        const uint32_t coll =
            c->Type() == VT::kVarChar ? c->GetCollation() : 0U;
        if (!valid_collation(coll)) {
          return std::nullopt;
        }
        return SafeType{.type = c->Type(),
                        .is_bool = c->IsBool(),
                        .is_unsigned = c->IsUnsigned(),
                        .is_json = false,
                        .collation = coll};
      }
      case TT::kUnaryExp: {
        const auto& u = x->AsUnaryExpression();
        const auto ct = self(self, u.Child(), depth + 1);
        if (!ct) {
          return std::nullopt;
        }
        if (OneOf(u.Op(), UO::kIsNull, UO::kIsNotNull)) {
          return SafeType{.type = VT::kInt64, .is_bool = true};
        }
        if (OneOf(u.Op(), UO::kNot, UO::kIsTrue, UO::kIsNotTrue, UO::kIsFalse,
                  UO::kIsNotFalse) &&
            (ct->is_bool || ct->type == VT::kNull)) {
          return SafeType{.type = VT::kInt64, .is_bool = true};
        }
        return std::nullopt;
      }
      case TT::kBinaryExp: {
        const auto& b = x->AsBinaryExpression();
        const auto lt = self(self, b.Left(), depth + 1);
        const auto rt = self(self, b.Right(), depth + 1);
        if (!lt || !rt) {
          return std::nullopt;
        }
        if (OneOf(b.Op(), BO::kAnd, BO::kOr)) {
          return (lt->is_bool && rt->is_bool)
                     ? std::optional(
                           SafeType{.type = VT::kInt64, .is_bool = true})
                     : std::nullopt;
        }
        if (OneOf(b.Op(), BO::kEquals, BO::kNotEquals, BO::kLessThan,
                  BO::kLessThanEquals, BO::kGreaterThan, BO::kGreaterThanEquals,
                  BO::kIsDistinctFrom, BO::kIsNotDistinctFrom) &&
            comparable(*lt, *rt)) {
          return SafeType{.type = VT::kInt64, .is_bool = true};
        }
        if (OneOf(b.Op(), BO::kLike, BO::kNotLike)) {
          if (lt->is_json || rt->is_json ||
              !OneOf(lt->type, VT::kVarChar, VT::kNull) ||
              !OneOf(rt->type, VT::kVarChar, VT::kNull) ||
              (lt->collation != 0 && rt->collation != 0 &&
               lt->collation != rt->collation)) {
            return std::nullopt;
          }
          if (lt->type == VT::kNull || rt->type == VT::kNull) {
            return SafeType{.type = VT::kInt64, .is_bool = true};
          }
          // Only allow a direct literal or non-prepared ParameterSlot pattern
          // (prepared-value slots are already rejected above). Expressions like
          // TRIM($1), COALESCE(...), or column RHS can synthesize a throwing
          // trailing '\' at runtime.
          if (b.Right()->Type() != TT::kConstantValue) {
            return std::nullopt;
          }
          const Value& pat = ValOf(b.Right());
          if (pat.type != VT::kVarChar ||
              HasTrailingUnescapedBackslash(pat.value.varchar_value)) {
            return std::nullopt;
          }
          const bool is_slot =
              dynamic_cast<const ParameterSlot*>(b.Right().get()) != nullptr;
          const bool ci = CollationOf(static_cast<uint8_t>(lt->collation)) ==
                              Collation::kCaseInsensitive ||
                          CollationOf(static_cast<uint8_t>(rt->collation)) ==
                              Collation::kCaseInsensitive;
          // Fail closed on case-insensitive parameterized LIKE and on any
          // unescaped '_' in a case-insensitive or slotted pattern (matches
          // SqlTemplate's extraction/bind guard).
          if ((is_slot && ci) ||
              ((ci || is_slot) &&
               HasUnescapedLikeUnderscore(pat.value.varchar_value))) {
            return std::nullopt;
          }
          return SafeType{.type = VT::kInt64, .is_bool = true};
        }
        return std::nullopt;
      }
      case TT::kInExp: {
        const auto& in = x->AsInExpression();
        const auto ct = self(self, in.child_, depth + 1);
        if (!ct) {
          return std::nullopt;
        }
        for (const Expr& item : in.list_) {
          const auto it = self(self, item, depth + 1);
          if (!it || !comparable(*ct, *it)) {
            return std::nullopt;
          }
        }
        return SafeType{.type = VT::kInt64, .is_bool = true};
      }
      case TT::kFunctionCallExp: {
        const auto& fn = x->AsFunctionCallExpression();
        const std::string name = AsciiToLower(fn.FuncName());
        if (fn.Args().size() == 1 &&
            (name == "lower" || name == "upper" || name == "trim" ||
             name == "ltrim" || name == "rtrim")) {
          const auto at = self(self, fn.Args()[0], depth + 1);
          if (at && !at->is_json &&
              (at->type == VT::kVarChar || at->type == VT::kNull)) {
            return SafeType{.type = VT::kVarChar,
                            .is_bool = false,
                            .is_unsigned = false,
                            .is_json = false,
                            .collation = at->collation};
          }
        }
        if ((name == "coalesce" && !fn.Args().empty()) ||
            (name == "ifnull" && fn.Args().size() == 2)) {
          std::optional<SafeType> merged;
          for (const Expr& arg : fn.Args()) {
            const auto at = self(self, arg, depth + 1);
            if (!at) {
              return std::nullopt;
            }
            if (at->type == VT::kNull) {
              continue;
            }
            if (!merged) {
              merged = *at;
            } else if (merged->type != at->type ||
                       merged->is_unsigned != at->is_unsigned ||
                       merged->is_json != at->is_json ||
                       merged->collation != at->collation) {
              return std::nullopt;
            } else {
              merged->is_bool &= at->is_bool;
            }
          }
          return merged.value_or(SafeType{.type = VT::kNull, .is_bool = true});
        }
        return std::nullopt;
      }
      default:
        return std::nullopt;
    }
  };
  return infer(infer, e, 0).has_value();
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
      if (OneOf(ce.operation, LO::kSample, LO::kLimit, LO::kApply,
                LO::kVectorSearch) ||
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

LE MakeUnary(LO op, GroupId c) { return {.operation = op, .children = {c}}; }
LE MakeProj(GroupId c, std::vector<NE> tl, Schema sc = {}) {
  return MakeLE(LO::kProjection, {c}, {}, std::move(tl), std::move(sc));
}
using Bld = RuleBuilder;

bool GroupHasSchemaChangingOp(const Memo& m, GroupId c,
                              std::string_view expected_rel) {
  std::vector<GroupId> stack{m.FindGroup(c)};
  std::unordered_set<GroupId> visited;
  while (!stack.empty()) {
    const GroupId gid = m.FindGroup(stack.back());
    stack.pop_back();
    if (gid == kInvalidGroup || gid >= m.GroupCount()) {
      return true;
    }
    if (!visited.insert(gid).second) {
      continue;
    }
    if (visited.size() > 64) {
      return true;
    }
    const Group& g = m.Get(gid);
    if (g.expressions.empty()) {
      return true;
    }
    for (const LE& x : g.expressions) {
      if (x.operation == LO::kScan) {
        if (!IdentifierEquals(x.table, expected_rel)) {
          return true;
        }
        continue;
      }
      if (OneOf(x.operation, LO::kSelection, LO::kSort, LO::kTopN, LO::kLimit,
                LO::kDistinct, LO::kCteProducer, LO::kEmpty) &&
          x.children.size() == 1) {
        stack.push_back(x.children[0]);
      } else if (x.operation == LO::kSample && !x.sample_with_weight &&
                 x.children.size() == 1) {
        stack.push_back(x.children[0]);
      } else if (OneOf(x.operation, LO::kSemiJoin, LO::kAntiJoin) &&
                 x.children.size() == 2) {
        stack.push_back(x.children[0]);
      } else if (x.operation == LO::kCteAnchor && x.children.size() >= 2) {
        stack.push_back(x.children[1]);
      } else {
        // Schema-changing operators (kProjection, kAggregation, kWindow,
        // kUnnest, kApply, kCteConsumer, kValues, kDummyScan, kDerivedPlan,
        // kVectorSearch, kRecursiveCte, set ops, joins) or malformed children
        // (including 0-child kEmpty or mismatched kScan) cannot safely fall
        // back to `table_schemas[rels[0]]`.
        return true;
      }
    }
  }
  return false;
}

Schema ResolveGroupSchema(const Memo& m, GroupId c) {
  if (c == kInvalidGroup || c >= m.GroupCount()) {
    return Schema();
  }
  c = m.FindGroup(c);
  const auto& ex = m.Get(c).expressions;
  const auto it = rg::find_if(
      ex, [](const LE& x) { return x.output_schema.ColumnCount() != 0; });
  Schema s = it != ex.end() ? it->output_schema : Schema();
  const StrVec& rels = m.Get(c).relations;
  if (s.ColumnCount() == 0 && rels.size() == 1 &&
      !GroupHasSchemaChangingOp(m, c, rels[0])) {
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

// Collects every unqualified/derived column name that `gid` could emit.
// Returns false conservatively if any expression in `gid` has an opaque or
// unresolvable output schema, so RulePushProjThroughJoin never mistakes a
// bare LHS derived column (e.g. a stacked kSingle's `__sq_0`) for an RHS col.
bool CollectBareOutputCols(  // NOLINT(misc-no-recursion)
    const Memo& m, GroupId gid, std::unordered_set<std::string>* bare_out,
    std::unordered_set<GroupId>* visited, int depth) {
  if (depth > 16) {
    return false;
  }
  const GroupId canon = m.FindGroup(gid);
  if (!visited->insert(canon).second) {
    return true;
  }
  const Group& g = m.Get(canon);
  if (g.expressions.empty()) {
    return false;
  }
  for (const LE& ex : g.expressions) {
    for (size_t ci = 0; ci < ex.output_schema.ColumnCount(); ++ci) {
      const Col& cn = ex.output_schema.GetColumn(ci).Name();
      if (cn.schema.empty() && !cn.name.empty()) {
        bare_out->insert(AsciiToLower(cn.name));
      }
    }
    switch (ex.operation) {
      case LO::kScan:
        break;
      case LO::kSelection:
      case LO::kSort:
      case LO::kTopN:
      case LO::kLimit:
      case LO::kDistinct:
      case LO::kEmpty:
        if (ex.children.size() != 1 ||
            !CollectBareOutputCols(m, ex.children[0], bare_out, visited,
                                   depth + 1)) {
          return false;
        }
        break;
      case LO::kJoin:
      case LO::kOuterJoin:
      case LO::kCrossJoin: {
        if (ex.children.size() != 2 ||
            !CollectBareOutputCols(m, ex.children[0], bare_out, visited,
                                   depth + 1)) {
          return false;
        }
        const JoinKind jk = DecodeLogicalJoinKind(ex);
        if (jk == JoinKind::kMark) {
          if (ex.mark_column.name.empty()) {
            return false;
          }
          if (ex.mark_column.schema.empty()) {
            bare_out->insert(AsciiToLower(ex.mark_column.name));
          }
        } else if (ex.operation != LO::kSemiJoin &&
                   ex.operation != LO::kAntiJoin) {
          if (!CollectBareOutputCols(m, ex.children[1], bare_out, visited,
                                     depth + 1)) {
            return false;
          }
        }
        break;
      }
      case LO::kSemiJoin:
      case LO::kAntiJoin:
        if (ex.children.size() != 2 ||
            !CollectBareOutputCols(m, ex.children[0], bare_out, visited,
                                   depth + 1)) {
          return false;
        }
        break;
      case LO::kProjection:
      case LO::kAggregation:
        if (ex.operation == LO::kProjection) {
          for (const NE& t : ex.target_list) {
            if (!t.name.empty()) {
              bare_out->insert(AsciiToLower(t.name));
            } else if (t.expression &&
                       t.expression->Type() == TT::kColumnValue) {
              const Col& tc = t.expression->AsColumnValue().GetColumnName();
              if (tc.name.empty() || tc.name == "*") {
                return false;
              }
              if (tc.schema.empty()) {
                bare_out->insert(AsciiToLower(tc.name));
              }
            } else {
              return false;
            }
          }
        } else {
          for (const Expr& gs : ex.grouping_sets) {
            if (!gs) {
              return false;
            }
            if (gs->Type() == TT::kColumnValue) {
              const Col& gc = gs->AsColumnValue().GetColumnName();
              if (gc.name.empty() || gc.name == "*") {
                return false;
              }
              if (gc.schema.empty()) {
                bare_out->insert(AsciiToLower(gc.name));
              }
            }
          }
          for (const NE& t : ex.target_list) {
            if (!t.name.empty()) {
              bare_out->insert(AsciiToLower(t.name));
            } else if (t.expression &&
                       t.expression->Type() == TT::kColumnValue) {
              const Col& tc = t.expression->AsColumnValue().GetColumnName();
              if (tc.name.empty() || tc.name == "*") {
                return false;
              }
              if (tc.schema.empty()) {
                bare_out->insert(AsciiToLower(tc.name));
              }
            } else {
              return false;
            }
          }
        }
        break;
      default:
        return false;
    }
  }
  return true;
}

void RulePushProjThroughJoin(const Bindings& b, Memo& m, GroupId g,
                             const LE& e) {
  const GroupId in_id = b.at("input");
  const Group& in = m.Get(in_id);
  if (in.tag.starts_with("join-project-join:") ||
      in.tag.starts_with("join-project-sel:") || in.tag.starts_with("mv_")) {
    return;
  }
  struct JoinCand {
    std::optional<LE> sel;
    GroupId join_group = kInvalidGroup;
    LE join;
  };
  const auto collect_joins = [&](const Group& src, GroupId src_id,
                                 const std::optional<LE>& sel,
                                 std::vector<JoinCand>& out) {
    for (const LE& j : src.expressions) {
      const bool is_inner = j.operation == LO::kJoin && j.join_type == 0;
      const bool is_single =
          j.operation == LO::kJoin &&
          j.join_type == static_cast<uint8_t>(JoinKind::kSingle);
      const bool is_left_outer = j.operation == LO::kOuterJoin &&
                                 j.join_type == 0 &&
                                 j.output_schema.ColumnCount() == 0;
      if ((is_inner || is_single || is_left_outer) && j.children.size() == 2 &&
          !m.Get(j.children[0]).tag.starts_with("join-project-side:") &&
          !m.Get(j.children[1]).tag.starts_with("join-project-side:")) {
        out.push_back(JoinCand{.sel = sel, .join_group = src_id, .join = j});
      }
    }
  };
  std::vector<JoinCand> join_cands;
  collect_joins(in, in_id, std::nullopt, join_cands);
  // Also look through a single kSelection wrapper (e.g. a post-kSingle filter
  // on the scalar subquery output) so unused columns do not flow through the
  // entire LHS join tree.
  for (const LE& sel : in.expressions) {
    if (sel.operation == LO::kSelection && sel.children.size() == 1 &&
        sel.predicate && *sel.predicate &&
        !ExpressionContainsQuery(*sel.predicate) && sel.target_list.empty() &&
        sel.output_schema.ColumnCount() == 0) {
      const GroupId sel_gid = sel.children[0];
      const Group& sg = m.Get(sel_gid);
      if (!sg.tag.starts_with("join-project-join:") &&
          !sg.tag.starts_with("join-project-sel:")) {
        collect_joins(sg, sel_gid, sel, join_cands);
      }
    }
  }
  if (join_cands.empty()) {
    return;
  }
  std::vector<Col> target_cols;
  for (const NE& o : e.target_list) {
    if (!o.expression) {
      continue;
    }
    if (ExpressionContainsQuery(o.expression)) {
      return;
    }
    for (const Col& c : o.expression->TouchedColumns()) {
      if (!Has(target_cols, c)) {
        target_cols.push_back(c);
      }
    }
  }
  const Bld bld{m, g};
  for (const JoinCand& cand : join_cands) {
    const LE& j = cand.join;
    if (j.predicate && *j.predicate && ExpressionContainsQuery(*j.predicate)) {
      continue;
    }
    const bool allow_keep_right =
        (j.operation == LO::kJoin &&
         j.join_type == static_cast<uint8_t>(JoinKind::kSingle)) ||
        (j.operation == LO::kOuterJoin && j.join_type == 0);
    const StrVec& lr = m.Get(j.children[0]).relations;
    const StrVec& rr = m.Get(j.children[1]).relations;
    std::unordered_set<std::string> lhs_bare_cols;
    bool lhs_bare_computed = false;
    bool lhs_bare_ok = false;
    std::array<std::vector<Col>, 2> req;
    bool keep_right = false;
    const auto route_col = [&](const Col& c) {
      if (c.schema.empty()) {
        if (!allow_keep_right || lr.empty()) {
          return false;
        }
        if (!lhs_bare_computed) {
          lhs_bare_computed = true;
          std::unordered_set<GroupId> visited;
          lhs_bare_ok = CollectBareOutputCols(m, j.children[0], &lhs_bare_cols,
                                              &visited, 0);
        }
        if (!lhs_bare_ok || lhs_bare_cols.contains(AsciiToLower(c.name))) {
          return false;
        }
        // Only treat an unqualified output column as belonging to the RHS of a
        // kSingle/kLeftOuter join when no LHS base-table schema or derived LHS
        // expression defines it.
        const auto& tschemas = m.GetTableSchemas();
        for (const std::string& r : lr) {
          const auto it = tschemas.find(r);
          if (it == tschemas.end() || it->second.ColumnCount() == 0 ||
              it->second.Offset(Col("", c.name)) >= 0) {
            return false;
          }
        }
        keep_right = true;
        return true;
      }
      const bool il = Has(lr, c.schema);
      const bool ir = Has(rr, c.schema);
      if (il == ir) {
        return false;
      }
      auto& side = req[il ? 0 : 1];
      if (!Has(side, c)) {
        side.push_back(c);
      }
      return true;
    };
    const bool t_ok = rg::all_of(target_cols, route_col);
    const bool s_ok =
        t_ok &&
        (!cand.sel.has_value() ||
         rg::all_of((*cand.sel->predicate)->TouchedColumns(), route_col));
    const bool p_ok =
        s_ok && (!j.predicate || !*j.predicate ||
                 rg::all_of((*j.predicate)->TouchedColumns(), route_col));
    if (!p_ok || req[0].empty() || (!allow_keep_right && req[1].empty())) {
      continue;
    }
    if (allow_keep_right && req[1].empty()) {
      keep_right = true;
    }
    const auto col_less = [](const Col& lhs, const Col& rhs) {
      return lhs.schema != rhs.schema ? lhs.schema < rhs.schema
                                      : lhs.name < rhs.name;
    };
    rg::sort(req[0], col_less);
    rg::sort(req[1], col_less);
    const auto cols_sig = [](const std::vector<Col>& cols) {
      std::string s;
      s.reserve(cols.size() * 24 + 8);
      s.push_back('|');
      AppendInteger(s, cols.size());
      s.push_back(':');
      for (const Col& c : cols) {
        AppendLen(s, c.ToString());
      }
      return s;
    };
    // Key each side projection solely on (child group, sorted required columns
    // of that side) so equivalent projections are shared across left/right
    // positions, partner subsets, and column-order permutations.
    const auto side = [&](size_t s, const StrVec& rels) -> GroupId {
      const GroupId cid = j.children[s];
      const Group& cg = m.Get(cid);
      if (cg.tag.empty() && !cg.sample_barrier && !rels.empty() &&
          rg::none_of(cg.expressions, [](const LE& ex) {
            return ex.operation == LO::kDerivedPlan ||
                   ex.operation == LO::kVectorSearch;
          })) {
        size_t known_cols = 0;
        bool all_known = true;
        const auto& tschemas = m.GetTableSchemas();
        const RuleContext* rc = m.ActiveRuleContext();
        const auto scan_proj_for =
            [&](const std::string& r) -> const std::vector<NE>* {
          if (rc == nullptr || !rc->tables.contains(r)) {
            return nullptr;
          }
          const auto sp = rc->scan_projections.find(r);
          if (sp == rc->scan_projections.end() || sp->second.empty()) {
            return nullptr;
          }
          const GroupId rg_id = m.FindGroup({r});
          if (rg_id == kInvalidGroup || rg_id >= m.GroupCount()) {
            return nullptr;
          }
          const Group& rgrp = m.Get(rg_id);
          if (!rgrp.tag.empty() || rgrp.sample_barrier ||
              rgrp.expressions.empty() ||
              !rg::all_of(rgrp.expressions, [](const LE& ex) {
                return ex.operation == LO::kScan;
              })) {
            return nullptr;
          }
          for (const NE& ne : sp->second) {
            if (!ne.expression ||
                ne.expression->Type() != TypeTag::kColumnValue ||
                !ne.name.empty()) {
              return nullptr;
            }
          }
          return &sp->second;
        };
        for (const std::string& r : rels) {
          if (const std::vector<NE>* sp = scan_proj_for(r)) {
            known_cols += sp->size();
            continue;
          }
          const auto it = tschemas.find(r);
          if (it == tschemas.end() || it->second.ColumnCount() == 0) {
            all_known = false;
            break;
          }
          known_cols += it->second.ColumnCount();
        }
        if (all_known && req[s].size() >= known_cols) {
          bool covers_all = true;
          for (const std::string& r : rels) {
            if (const std::vector<NE>* sp = scan_proj_for(r)) {
              for (const NE& ne : *sp) {
                const std::string& cname =
                    ne.expression->AsColumnValue().GetColumnName().name;
                covers_all = rg::any_of(req[s], [&](const Col& rc_col) {
                  return rc_col.schema == r &&
                         IdentifierEquals(rc_col.name, cname);
                });
                if (!covers_all) {
                  break;
                }
              }
              if (!covers_all) {
                break;
              }
              continue;
            }
            const Schema& rsc = tschemas.at(r);
            for (size_t ci = 0; ci < rsc.ColumnCount() && covers_all; ++ci) {
              const std::string& cname = rsc.GetColumn(ci).Name().name;
              covers_all = rg::any_of(req[s], [&](const Col& rc_col) {
                return rc_col.schema == r &&
                       IdentifierEquals(rc_col.name, cname);
              });
            }
          }
          if (covers_all) {
            return cid;
          }
        }
      }
      const GroupId pg = m.EnsureDerivedGroup(
          rels, "join-project-side:" + GroupIdsTag({cid}) + cols_sig(req[s]));
      if (pg == kInvalidGroup) {
        return kInvalidGroup;
      }
      if (pg != cid && m.Get(pg).expressions.empty()) {
        std::vector<NE> tl;
        tl.reserve(req[s].size());
        for (const Col& c : req[s]) {
          tl.emplace_back(c);
        }
        m.AddExpression(pg, MakeProj(cid, std::move(tl)));
      }
      return m.FindGroup(pg);
    };
    const GroupId pl = side(0, lr);
    const GroupId pr = keep_right ? j.children[1] : side(1, rr);
    if (pl == kInvalidGroup || pr == kInvalidGroup ||
        (pl == j.children[0] && pr == j.children[1])) {
      continue;
    }
    // Share one projected-join group per (input join group, sorted surviving
    // column set) instead of cloning a separate group per bipartition.
    std::vector<Col> union_cols;
    union_cols.reserve(req[0].size() + req[1].size());
    std::merge(req[0].begin(), req[0].end(), req[1].begin(), req[1].end(),
               std::back_inserter(union_cols), col_less);
    const Group& jg = m.Get(cand.join_group);
    const bool in_base_card = jg.HasBaseCardinality();
    const GroupId pj =
        bld.Derive(jg.relations,
                   "join-project-join:" + GroupIdsTag({cand.join_group}) +
                       cols_sig(union_cols) + (keep_right ? "|Rk" : ""),
                   WithKids(j, {pl, pr}));
    if (pj == kInvalidGroup) {
      continue;
    }
    if (in_base_card && !m.Get(pj).branch_local && !m.Get(pj).sample_barrier) {
      m.Get(pj).preserves_base_cardinality = true;
    }
    GroupId out_in = pj;
    if (cand.sel.has_value()) {
      out_in = bld.Derive(in.relations,
                          "join-project-sel:" + GroupIdsTag({pj}) + "|" +
                              (*cand.sel->predicate)->ToString(),
                          WithKids(*cand.sel, {pj}));
      if (out_in == kInvalidGroup) {
        continue;
      }
    }
    bld.Emit(MakeProj(out_in, e.target_list, e.output_schema));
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
  SetopEqPlan plan = BuildEqualityOnAllColumns(m, e, l, r);
  const Bld bld{m, g};
  if (plan.alias_sides) {
    auto unique_alias = [&](std::string base) {
      auto taken = [&](const std::vector<std::string>& rels) {
        return rg::any_of(rels, [&](const std::string& rel) {
          return IdentifierEquals(rel, base);
        });
      };
      while (taken(lr) || taken(rr)) {
        base.push_back('_');
      }
      return base;
    };
    const std::string l_alias = unique_alias("$setop_l_" + std::to_string(l));
    const std::string r_alias = unique_alias("$setop_r_" + std::to_string(r));
    auto qualify_cols = [](const std::vector<Column>& cols,
                           const std::string& alias) {
      std::vector<Column> q;
      q.reserve(cols.size());
      for (const Column& c : cols) {
        Column qc = c;
        qc.Name() = Col(alias, c.Name().name);
        q.push_back(std::move(qc));
      }
      return Schema("", std::move(q));
    };
    const Schema l_schema = qualify_cols(plan.left_cols, l_alias);
    const Schema r_schema = qualify_cols(plan.right_cols, r_alias);
    std::vector<Expr> cs;
    std::vector<NE> restore_list;
    std::vector<Column> out_cols;
    cs.reserve(plan.left_cols.size());
    restore_list.reserve(plan.left_cols.size());
    out_cols.reserve(plan.left_cols.size());
    for (size_t i = 0; i < plan.left_cols.size(); ++i) {
      const Col lc(l_alias, plan.left_cols[i].Name().name);
      const Col rc(r_alias, plan.right_cols[i].Name().name);
      cs.push_back(BinaryExpressionExp(
          ColumnValueExp(lc), BO::kIsNotDistinctFrom, ColumnValueExp(rc)));
      restore_list.emplace_back(plan.out_names[i], ColumnValueExp(lc));
      Column oc = plan.left_cols[i];
      oc.Name() = Col(plan.out_names[i]);
      out_cols.push_back(std::move(oc));
    }
    const GroupId lw =
        bld.Derive(lr, "setop-alias:" + l_alias + ":" + std::to_string(l),
                   LE{.operation = LO::kCteConsumer,
                      .children = {l},
                      .table = l_alias,
                      .output_schema = l_schema},
                   {l});
    const GroupId rw =
        bld.Derive(rr, "setop-alias:" + r_alias + ":" + std::to_string(r),
                   LE{.operation = LO::kCteConsumer,
                      .children = {r},
                      .table = r_alias,
                      .output_schema = r_schema},
                   {r});
    const Expr eq = CanonicalizeConjuncts(CombineConjuncts(cs));
    const std::string tag =
        (inter ? "intersect-semi:" : "except-anti:") +
        FormatIds(std::array<GroupId, 2>{lw, rw}, '\0', '|') +
        TargetListFingerprint(e.target_list) + ":" + eq->ToString();
    const GroupId jg = bld.Derive(m.Get(g).relations, tag,
                                  MakeBin(inter ? LO::kSemiJoin : LO::kAntiJoin,
                                          lw, rw, eq, {}, l_schema),
                                  {lw, rw});
    const GroupId dg = bld.Derive(m.Get(g).relations, tag + ":distinct",
                                  MakeUnary(LO::kDistinct, jg), {jg});
    const Schema out_schema = e.output_schema.ColumnCount() > 0
                                  ? e.output_schema
                                  : Schema("", std::move(out_cols));
    bld.Emit(MakeProj(dg, std::move(restore_list), out_schema));
    return;
  }
  const Expr eq = std::move(plan.eq);
  if (!eq) {
    return;
  }
  const std::string tag =
      (inter ? "intersect-semi:" : "except-anti:") +
      FormatIds(e.children, '\0', '|') + TargetListFingerprint(e.target_list) +
      ":" +
      (e.predicate && *e.predicate ? (*e.predicate)->ToString()
                                   : std::string("null"));
  const GroupId jg =
      bld.Derive(m.Get(g).relations, tag,
                 MakeBin(inter ? LO::kSemiJoin : LO::kAntiJoin, l, r, eq,
                         e.target_list, e.output_schema),
                 {l, r});
  bld.Emit(MakeUnary(LO::kDistinct, jg));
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
  const Schema null_ls = plan_detail::MakeNullableSchema(ls);
  const Schema null_rs = plan_detail::MakeNullableSchema(rs);
  const Schema lo_schema = ls + null_rs;
  const Schema full = null_ls + null_rs;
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
  const StrVec rels = m.Get(g).relations;
  const GroupId lo = m.EnsureDerivedGroup(rels, "full_to_left_outer:" + sfx);
  const GroupId aj = m.EnsureDerivedGroup(rels, "full_to_anti_join:" + sfx);
  const GroupId pg = m.EnsureDerivedGroup(rels, "full_to_padded_anti:" + sfx);
  if (OneOf(kInvalidGroup, lo, aj, pg) || OneOf(g, lo, aj, pg)) {
    return;
  }
  m.AddExpression(lo, MakeBin(LO::kOuterJoin, lid, rid, e.predicate,
                              e.target_list, lo_schema, 0));
  m.AddExpression(aj, MakeBin(LO::kAntiJoin, rid, lid, e.predicate, {}, rs));
  m.AddExpression(pg, MakeProj(aj, std::move(padded), full));
  m.AddExpression(
      g, MakeBin(LO::kUnionAll, lo, pg, std::nullopt, e.target_list, full));
}

bool GroupPreservesSingleTableUniqueness(  // NOLINT(misc-no-recursion)
    const Memo& m, GroupId g, const std::string& rrel, int depth = 0) {
  if (depth > 8 || g == kInvalidGroup || g >= m.GroupCount()) {
    return false;
  }
  const GroupId canon = m.FindGroup(g);
  const Group& grp = m.Get(canon);
  if (grp.relations.size() != 1 || grp.relations[0] != rrel) {
    return false;
  }
  for (const LE& ex : grp.expressions) {
    if (ex.operation == LO::kScan) {
      return true;
    }
    if (OneOf(ex.operation, LO::kSelection, LO::kSort, LO::kLimit, LO::kTopN,
              LO::kDistinct) &&
        ex.children.size() == 1) {
      const GroupId child = m.FindGroup(ex.children[0]);
      if (child != canon &&
          GroupPreservesSingleTableUniqueness(m, child, rrel, depth + 1)) {
        return true;
      }
    }
  }
  return false;
}

struct ResolvedOutputColumn {
  const Column* col{nullptr};
  bool is_computed{false};
  bool is_renamed{false};
  bool shadows_input_name{false};
  std::optional<Col> source_col{};
};

ResolvedOutputColumn ResolveGroupOutputColumn(  // NOLINT(misc-no-recursion)
    const Memo& m, GroupId g, const Col& rc, int depth = 0) {
  if (depth > 8 || g == kInvalidGroup || g >= m.GroupCount() ||
      rc.name.empty()) {
    return {};
  }
  const GroupId canon = m.FindGroup(g);
  const Group& grp = m.Get(canon);
  const bool single_rel = grp.relations.size() == 1;
  const auto schema_compatible = [](const Column& a, const Column& b) {
    return a.Type() == b.Type() && a.IsUnsigned() == b.IsUnsigned() &&
           a.IsBool() == b.IsBool() &&
           a.GetDeclaredNumericKind() == b.GetDeclaredNumericKind() &&
           a.GetCollation() == b.GetCollation();
  };
  const auto lookup_in_schema = [&](const Schema& sc) -> const Column* {
    if (!rc.schema.empty()) {
      if (!sc.Name().empty() && !IdentifierEquals(sc.Name(), rc.schema)) {
        return nullptr;
      }
      const Column* exact = nullptr;
      size_t exact_count = 0;
      const Column* bare = nullptr;
      size_t bare_count = 0;
      for (size_t i = 0; i < sc.ColumnCount(); ++i) {
        const Column& c = sc.GetColumn(i);
        if (!IdentifierEquals(c.Name().name, rc.name)) {
          continue;
        }
        if (c.Name().schema.empty()) {
          bare = &c;
          ++bare_count;
        } else if (IdentifierEquals(c.Name().schema, rc.schema)) {
          exact = &c;
          ++exact_count;
        }
      }
      if (exact_count > 1) {
        return nullptr;
      }
      if (exact_count == 1) {
        if (bare_count > 0 && single_rel &&
            IdentifierEquals(grp.relations[0], rc.schema)) {
          return nullptr;
        }
        return exact;
      }
      if (single_rel && IdentifierEquals(grp.relations[0], rc.schema) &&
          bare_count == 1) {
        return bare;
      }
      return nullptr;
    }
    const Column* hit = nullptr;
    for (size_t i = 0; i < sc.ColumnCount(); ++i) {
      const Column& c = sc.GetColumn(i);
      if (IdentifierEquals(c.Name().name, rc.name)) {
        if (hit != nullptr) {
          return nullptr;
        }
        hit = &c;
      }
    }
    return hit;
  };
  const Schema* explicit_schema = nullptr;
  for (const LE& ex : grp.expressions) {
    if (ex.output_schema.ColumnCount() > 0) {
      explicit_schema = &ex.output_schema;
      break;
    }
  }
  const Column* schema_hit =
      explicit_schema != nullptr ? lookup_in_schema(*explicit_schema) : nullptr;
  if (explicit_schema != nullptr && schema_hit == nullptr) {
    // An explicit output_schema defines the group's output columns; do not
    // fall through to a shadowed base-table column when `rc` is absent or
    // ambiguous.
    return {};
  }
  for (const LE& ex : grp.expressions) {
    if (!OneOf(ex.operation, LO::kProjection, LO::kAggregation)) {
      continue;
    }
    const Column* ex_schema_hit = schema_hit;
    if (ex.output_schema.ColumnCount() > 0) {
      ex_schema_hit = lookup_in_schema(ex.output_schema);
      if (ex_schema_hit == nullptr) {
        return {};
      }
    }
    if (!ex.target_list.empty()) {
      const NE* matched = nullptr;
      size_t match_count = 0;
      std::string_view matched_bare;
      for (size_t i = 0; i < ex.target_list.size(); ++i) {
        const NE& ne = ex.target_list[i];
        std::string_view out_qual;
        std::string_view out_bare;
        if (!ne.name.empty()) {
          const std::string_view sv(ne.name);
          const size_t dot = sv.rfind('.');
          if (dot != std::string_view::npos) {
            out_qual = sv.substr(0, dot);
            out_bare = sv.substr(dot + 1);
          } else {
            out_bare = sv;
          }
        } else if (IsCol(ne.expression)) {
          out_qual = ColOf(ne.expression).schema;
          out_bare = ColOf(ne.expression).name;
        } else if (i < ex.output_schema.ColumnCount()) {
          out_qual = ex.output_schema.GetColumn(i).Name().schema;
          out_bare = ex.output_schema.GetColumn(i).Name().name;
        }
        if (out_bare == "*") {
          return {};
        }
        if (!IdentifierEquals(out_bare, rc.name)) {
          continue;
        }
        if (!rc.schema.empty() && !out_qual.empty() &&
            !IdentifierEquals(out_qual, rc.schema)) {
          continue;
        }
        matched = &ne;
        matched_bare = out_bare;
        ++match_count;
      }
      if (match_count != 1) {
        return {};
      }
      if (!IsCol(matched->expression)) {
        // A computed/aggregate output (e.g. SUM(x) AS k or COUNT(*) AS cnt) is
        // never a qualified input column and must not bind to a base/group CK.
        if (!rc.schema.empty() || ex_schema_hit == nullptr) {
          return {};
        }
        return ResolvedOutputColumn{.col = ex_schema_hit, .is_computed = true};
      }
      if (ex.children.size() != 1) {
        return {};
      }
      const Col& src = ColOf(matched->expression);
      const bool renamed = !IdentifierEquals(src.name, matched_bare);
      if (!rc.schema.empty()) {
        const bool same_qual = IdentifierEquals(src.schema, rc.schema) ||
                               (src.schema.empty() && single_rel &&
                                IdentifierEquals(grp.relations[0], rc.schema));
        if (renamed || !same_qual) {
          return {};
        }
      }
      const GroupId child = m.FindGroup(ex.children[0]);
      if (child == canon) {
        return {};
      }
      ResolvedOutputColumn child_res =
          ResolveGroupOutputColumn(m, child, src, depth + 1);
      if (child_res.col == nullptr) {
        return {};
      }
      if (ex_schema_hit != nullptr &&
          !schema_compatible(*ex_schema_hit, *child_res.col)) {
        return {};
      }
      if (renamed) {
        child_res.is_renamed = true;
        child_res.source_col.reset();
        const std::string out_name_str(matched_bare);
        if (rg::any_of(grp.relations, [&](const std::string& rel) {
              return FindCol(m, rel, out_name_str) != nullptr;
            })) {
          child_res.shadows_input_name = true;
        }
        if (ex.operation == LO::kAggregation) {
          for (const Expr& gs : ex.grouping_sets) {
            if (IsCol(gs) && IdentifierEquals(ColOf(gs).name, matched_bare)) {
              child_res.shadows_input_name = true;
              break;
            }
          }
        }
      }
      return child_res;
    }
    if (ex.operation == LO::kAggregation && ex.children.size() == 1) {
      std::optional<Col> matched_gc;
      bool ambiguous = false;
      for (const Expr& gs : ex.grouping_sets) {
        if (!IsCol(gs)) {
          continue;
        }
        const Col& gc = ColOf(gs);
        if (!IdentifierEquals(gc.name, rc.name)) {
          continue;
        }
        if (!rc.schema.empty()) {
          const bool same_qual =
              IdentifierEquals(gc.schema, rc.schema) ||
              (gc.schema.empty() && single_rel &&
               IdentifierEquals(grp.relations[0], rc.schema));
          if (!same_qual) {
            continue;
          }
        }
        if (matched_gc.has_value() && *matched_gc != gc) {
          ambiguous = true;
          break;
        }
        matched_gc = gc;
      }
      if (ambiguous) {
        return {};
      }
      if (matched_gc.has_value()) {
        const GroupId child = m.FindGroup(ex.children[0]);
        if (child == canon) {
          return {};
        }
        ResolvedOutputColumn child_res =
            ResolveGroupOutputColumn(m, child, *matched_gc, depth + 1);
        if (child_res.col == nullptr) {
          return {};
        }
        if (ex_schema_hit != nullptr &&
            !schema_compatible(*ex_schema_hit, *child_res.col)) {
          return {};
        }
        return child_res;
      }
    }
    if (ex_schema_hit != nullptr && rc.schema.empty()) {
      return ResolvedOutputColumn{.col = ex_schema_hit, .is_computed = true};
    }
    return {};
  }
  for (const LE& ex : grp.expressions) {
    if (ex.operation == LO::kScan) {
      if (rc.schema.empty() || rc.schema == ex.table) {
        if (const Column* hit = FindCol(m, ex.table, rc.name)) {
          if (schema_hit != nullptr && !schema_compatible(*schema_hit, *hit)) {
            return {};
          }
          return ResolvedOutputColumn{
              .col = hit, .source_col = Col(ex.table, hit->Name().name)};
        }
        if (schema_hit != nullptr && !m.GetTableSchemas().contains(ex.table)) {
          return ResolvedOutputColumn{
              .col = schema_hit,
              .source_col = Col(ex.table, schema_hit->Name().name)};
        }
      }
      continue;
    }
    if (OneOf(ex.operation, LO::kSelection, LO::kSort, LO::kLimit, LO::kTopN,
              LO::kDistinct, LO::kWindow, LO::kSample) &&
        ex.children.size() == 1) {
      const GroupId child = m.FindGroup(ex.children[0]);
      if (child != canon) {
        ResolvedOutputColumn hit =
            ResolveGroupOutputColumn(m, child, rc, depth + 1);
        if (hit.col != nullptr) {
          if (ex.operation == LO::kWindow &&
              rg::any_of(ex.target_list, [&](const NE& ne) {
                return !ne.name.empty() && IdentifierEquals(ne.name, rc.name);
              })) {
            return {};
          }
          // WITH WEIGHT appends a column that may shadow the child's.
          if (ex.operation == LO::kSample && ex.sample_with_weight &&
              (ex.sample_weight_alias.empty() ||
               IdentifierEquals(ex.sample_weight_alias, rc.name))) {
            return {};
          }
          if (schema_hit != nullptr &&
              !schema_compatible(*schema_hit, *hit.col)) {
            return {};
          }
          return hit;
        }
      }
      if (ex.operation == LO::kWindow && schema_hit != nullptr &&
          rc.schema.empty()) {
        return ResolvedOutputColumn{.col = schema_hit, .is_computed = true};
      }
      continue;
    }
    if (OneOf(ex.operation, LO::kJoin, LO::kOuterJoin, LO::kCrossJoin) &&
        ex.children.size() == 2 && !rc.schema.empty() &&
        Has(grp.relations, rc.schema)) {
      const bool mark_join =
          ex.operation == LO::kJoin &&
          ex.join_type == static_cast<uint8_t>(JoinKind::kMark);
      const size_t limit = mark_join ? 1U : 2U;
      for (size_t i = 0; i < limit; ++i) {
        const GroupId ch = m.FindGroup(ex.children[i]);
        if (ch != canon && Has(m.Get(ch).relations, rc.schema)) {
          ResolvedOutputColumn hit =
              ResolveGroupOutputColumn(m, ch, rc, depth + 1);
          if (hit.col != nullptr) {
            if (schema_hit != nullptr &&
                !schema_compatible(*schema_hit, *hit.col)) {
              return {};
            }
            return hit;
          }
        }
      }
      continue;
    }
    if (OneOf(ex.operation, LO::kSemiJoin, LO::kAntiJoin) &&
        ex.children.size() == 2) {
      const GroupId ch = m.FindGroup(ex.children[0]);
      if (ch != canon) {
        ResolvedOutputColumn hit =
            ResolveGroupOutputColumn(m, ch, rc, depth + 1);
        if (hit.col != nullptr) {
          if (schema_hit != nullptr &&
              !schema_compatible(*schema_hit, *hit.col)) {
            return {};
          }
          return hit;
        }
      }
    }
    if (schema_hit != nullptr &&
        !OneOf(ex.operation, LO::kScan, LO::kSelection, LO::kSort, LO::kLimit,
               LO::kTopN, LO::kDistinct, LO::kWindow, LO::kSample, LO::kJoin,
               LO::kOuterJoin, LO::kCrossJoin, LO::kSemiJoin, LO::kAntiJoin)) {
      return ResolvedOutputColumn{.col = schema_hit};
    }
  }
  return {};
}

bool HasUniqueRightKeyEquality(const Memo& memo, GroupId r, const Expr& pred,
                               const StrVec& lr, const Schema& ls,
                               const StrVec& rr,
                               bool single_table_unique_preserved) {
  if (!pred || lr.empty() || rr.empty()) {
    return false;
  }
  const auto cs = SplitConjuncts(pred);
  if (cs.empty()) {
    return false;
  }
  if (cs.size() > 1 && !SafePlannerExpression(memo, pred)) {
    return false;
  }
  const auto side_of = [&](const Col& c) -> int {
    if (!c.schema.empty()) {
      const bool in_l = Has(lr, c.schema);
      const bool in_r = Has(rr, c.schema);
      if (in_l && !in_r) {
        return 1;
      }
      if (in_r && !in_l) {
        return 2;
      }
      return 0;
    }
    // Attribute bare right-side aliases (e.g. from GROUP BY / Projection) only
    // when they cannot collide with any left-side column name.
    if (LookupSchemaCol(ls, c.name) != nullptr) {
      return 0;
    }
    for (const std::string& lrel : lr) {
      if (FindCol(memo, lrel, c.name) != nullptr) {
        return 0;
      }
    }
    return ResolveGroupOutputColumn(memo, r, c).col != nullptr ? 2 : 0;
  };
  const auto cols_compat = [](const Column& oc, const Column& uc) {
    if (OneOf(uc.Type(), VT::kNull, VT::kArray, VT::kStruct) || uc.IsVector() ||
        oc.IsVector()) {
      return false;
    }
    if (CollationOf(uc.GetCollation()) == Collation::kCaseInsensitive ||
        CollationOf(oc.GetCollation()) == Collation::kCaseInsensitive) {
      return false;
    }
    return uc.Type() == oc.Type() && uc.IsUnsigned() == oc.IsUnsigned() &&
           uc.IsBool() == oc.IsBool() &&
           uc.GetDeclaredNumericKind() == oc.GetDeclaredNumericKind() &&
           uc.GetCollation() == oc.GetCollation();
  };
  bool has_compat_eq = false;
  bool any_renamed = false;
  std::vector<std::string> matched_eq_rnames;
  std::unordered_set<std::string> matched_eq_rcols;
  std::unordered_set<std::string> matched_all_rcols;
  for (const Expr& c : cs) {
    if (!c || c->Type() != TT::kBinaryExp) {
      continue;
    }
    const auto& bin = c->AsBinaryExpression();
    if (!OneOf(bin.Op(), BO::kEquals, BO::kIsNotDistinctFrom) ||
        !IsCol(bin.Left()) || !IsCol(bin.Right())) {
      continue;
    }
    const bool null_safe = bin.Op() == BO::kIsNotDistinctFrom;
    const Col& c1 = ColOf(bin.Left());
    const Col& c2 = ColOf(bin.Right());
    const int s1 = side_of(c1);
    const int s2 = side_of(c2);
    Col lc;
    Col rc;
    if (s1 == 1 && s2 == 2) {
      lc = c1;
      rc = c2;
    } else if (s1 == 2 && s2 == 1) {
      lc = c2;
      rc = c1;
    } else {
      continue;
    }
    const ResolvedOutputColumn rcol = ResolveGroupOutputColumn(memo, r, rc);
    const Column* uc = rcol.col;
    if (uc == nullptr) {
      continue;
    }
    const Column* oc = nullptr;
    if (const int off = ls.Offset(lc); off >= 0) {
      oc = &ls.GetColumn(static_cast<size_t>(off));
    } else if (!lc.schema.empty()) {
      oc = FindCol(memo, lc.schema, lc.name);
    }
    if (oc == nullptr || !cols_compat(*oc, *uc)) {
      continue;
    }
    if (single_table_unique_preserved && !rcol.is_computed &&
        !rcol.is_renamed && uc->GetConstraint().IsUnique() &&
        (!null_safe || uc->GetConstraint().ctype == Constraint::kPrimaryKey ||
         uc->IsNotNull())) {
      return true;
    }
    has_compat_eq = true;
    if (rcol.is_computed || rcol.shadows_input_name) {
      continue;
    }
    if (rcol.is_renamed) {
      any_renamed = true;
    }
    const auto insert_key = [&](std::unordered_set<std::string>& dst) {
      dst.insert(rc.ToString());
      if (!rcol.is_renamed && !uc->Name().name.empty() &&
          IdentifierEquals(rc.name, uc->Name().name)) {
        dst.insert(rc.schema.empty() ? uc->Name().name
                                     : (rc.schema + "." + uc->Name().name));
      }
      if (!rcol.is_renamed && rc.schema.empty() &&
          rcol.source_col.has_value() && !rcol.source_col->schema.empty() &&
          IdentifierEquals(rc.name, rcol.source_col->name)) {
        dst.insert(rcol.source_col->ToString());
      }
    };
    insert_key(matched_all_rcols);
    if (!null_safe) {
      matched_eq_rnames.push_back(rc.name);
      insert_key(matched_eq_rcols);
    }
  }
  const LogicalProperties& rlp = memo.Get(r).logical_properties;
  if (has_compat_eq && (rlp.max_1_row || rlp.is_empty)) {
    return true;
  }
  if (matched_all_rcols.empty()) {
    return false;
  }
  // When any matched column was renamed (e.g. t.k AS a), disable
  // single_relation dot-stripping so a bare alias cannot bind to a raw
  // qualified base/group key.
  std::optional<LogicalProperties> strict_rlp;
  if (any_renamed && rlp.single_relation) {
    strict_rlp = rlp;
    strict_rlp->single_relation = false;
  }
  const LogicalProperties& check_rlp = strict_rlp ? *strict_rlp : rlp;
  if (!matched_eq_rcols.empty() &&
      check_rlp.IsUniqueOn(matched_eq_rcols, /*null_rejecting=*/true)) {
    return true;
  }
  if (check_rlp.IsUniqueOn(matched_all_rcols, /*null_rejecting=*/false)) {
    return true;
  }
  if (single_table_unique_preserved && !matched_eq_rnames.empty()) {
    const auto& uks = memo.GetTableUniqueKeys();
    if (const auto it = uks.find(rr[0]); it != uks.end()) {
      for (const std::vector<std::string>& key_cols : it->second) {
        if (!key_cols.empty() &&
            rg::all_of(key_cols, [&](const std::string& kc) {
              return rg::any_of(matched_eq_rnames, [&](const std::string& mc) {
                return IdentifierEquals(kc, mc);
              });
            })) {
          return true;
        }
      }
    }
  }
  return false;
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
    add_ops("join_enumeration", Pattern::Any(),
            [](const Bindings&, Memo& m, GroupId g, const LE& e) {
              EnumerateJoinGroup(m, g, e);
            },
            {LO::kJoin, LO::kOuterJoin, LO::kSemiJoin, LO::kAntiJoin,
             LO::kCrossJoin});
    add("join_commutativity", Join(Any("left"), Any("right")),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          if (e.join_type == 0 && !m.JoinEnumerationClaimed(g)) {
            m.AddExpression(g, m.NewJoin(e.children[1], e.children[0],
                                         e.predicate.value_or(Expr{})));
          }
        });
    add("push_projection_through_join", Projection(Any("input")),
        RulePushProjThroughJoin);
    add("union_to_union_all_plus_distinct", Union(),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          const GroupId ua = m.EnsureDerivedGroup(
              m.Get(g).relations,
              "union-all-for-distinct:" + GroupIdsTag(e.children));
          if (ua == kInvalidGroup || ua == g) {
            return;
          }
          m.AddExpression(
              ua, LE{.operation = LO::kUnionAll, .children = e.children});
          m.AddExpression(g, MakeUnary(LO::kDistinct, ua));
        });
    add_ops("setop_to_existence_join", Pattern::Any(), RuleSetopToExistenceJoin,
            {LO::kIntersect, LO::kExcept});
    add("unique_semi_to_inner", SemiJoin(Any("left"), Any("right")),
        [](const Bindings& b, Memo& m, GroupId g, const LE& e) {
          if (e.operation != LO::kSemiJoin || e.join_type != 0 ||
              e.mark_null_aware || !e.correlated_columns.empty() ||
              e.demand_guard.has_value() || e.children.size() != 2 ||
              !e.predicate || !*e.predicate ||
              m.Get(g).tag.starts_with("idempotent_agg_semi:")) {
            return;
          }
          const GroupId l = m.FindGroup(b.at("left"));
          GroupId r = m.FindGroup(b.at("right"));
          m.EnsureLogicalProperties(r);
          r = m.FindGroup(r);
          const StrVec lr = m.Get(l).relations;
          const StrVec rr = m.Get(r).relations;
          const StrVec grels = m.Get(g).relations;
          if (lr.empty() || rr.empty() || !RelsDisjoint(lr, rr) ||
              UnionRels(lr, rr) != grels) {
            return;
          }
          const bool single_table_unique_preserved =
              rr.size() == 1 &&
              GroupPreservesSingleTableUniqueness(m, r, rr[0]);
          const LogicalProperties& rlp = m.Get(r).logical_properties;
          const bool has_lp_uniqueness = rlp.max_1_row || rlp.is_empty ||
                                         !rlp.candidate_keys.empty() ||
                                         !rlp.nullable_candidate_keys.empty();
          if (!single_table_unique_preserved && !has_lp_uniqueness) {
            return;
          }
          Schema ls = ResolveGroupSchema(m, l);
          if (ls.ColumnCount() == 0 && e.output_schema.ColumnCount() > 0) {
            ls = e.output_schema;
            if (lr.size() == 1) {
              std::vector<Column> qcols;
              qcols.reserve(ls.ColumnCount());
              for (size_t i = 0; i < ls.ColumnCount(); ++i) {
                Column col = ls.GetColumn(i);
                if (col.Name().schema.empty()) {
                  col.Name() = Col(lr[0], col.Name().name);
                }
                qcols.push_back(std::move(col));
              }
              ls = Schema("", std::move(qcols));
            }
          }
          if (ls.ColumnCount() == 0 && lr.size() > 1 &&
              rule_detail::IsBaseInnerJoinGroup(m, l)) {
            const auto& tschemas = m.GetTableSchemas();
            bool all_known = true;
            std::vector<Column> qcols;
            for (const std::string& rel : lr) {
              const auto it = tschemas.find(rel);
              if (it == tschemas.end() || it->second.ColumnCount() == 0) {
                all_known = false;
                break;
              }
              for (size_t i = 0; i < it->second.ColumnCount(); ++i) {
                Column col = it->second.GetColumn(i);
                col.Name() = Col(rel, col.Name().name);
                qcols.push_back(std::move(col));
              }
            }
            if (all_known && !qcols.empty()) {
              ls = Schema("", std::move(qcols));
            }
          }
          if (ls.ColumnCount() == 0 ||
              !HasUniqueRightKeyEquality(m, r, *e.predicate, lr, ls, rr,
                                         single_table_unique_preserved)) {
            return;
          }
          std::vector<NE> proj_tl;
          proj_tl.reserve(ls.ColumnCount());
          for (size_t i = 0; i < ls.ColumnCount(); ++i) {
            const Col& cn = ls.GetColumn(i).Name();
            if (cn.schema.empty()) {
              return;
            }
            proj_tl.emplace_back(cn);
          }
          const LE join_expr =
              MakeBin(LO::kJoin, l, r, e.predicate, {}, Schema{});
          const GroupId canon_g = m.FindGroup(g);
          GroupId jg = kInvalidGroup;
          if (!m.Get(canon_g).branch_local && !m.Get(canon_g).sample_barrier &&
              rule_detail::IsBaseInnerJoinGroup(m, l) &&
              rule_detail::IsBaseInnerJoinGroup(m, r) &&
              rule_detail::HasCanonicalStoredJoinPred(m, l, r, join_expr)) {
            const GroupId cand = m.EnsureGroup(grels);
            if (cand != kInvalidGroup) {
              const GroupId ccand = m.FindGroup(cand);
              const Group& cg = m.Get(ccand);
              if (ccand != canon_g && ccand != l && ccand != r &&
                  cg.tag.empty() && !cg.branch_local && !cg.sample_barrier &&
                  cg.filter == nullptr &&
                  (cg.expressions.empty() ||
                   rule_detail::IsBaseInnerJoinGroup(m, ccand))) {
                m.AddExpression(ccand, m.NewJoin(l, r));
                const GroupId merged = m.FindGroup(ccand);
                if (merged != m.FindGroup(canon_g) &&
                    merged != m.FindGroup(l) && merged != m.FindGroup(r)) {
                  jg = merged;
                }
              }
            }
          }
          const Bld bld{m, g};
          if (jg == kInvalidGroup) {
            jg = bld.Derive(grels,
                            "unique_semi_inner:" + GroupIdsTag({l, r}) +
                                PredicateTag(e.predicate),
                            join_expr, {l, r}, /*inherit=*/true);
          }
          if (jg == kInvalidGroup) {
            return;
          }
          bld.Emit(MakeProj(jg, std::move(proj_tl), std::move(ls)));
        });
    add("full_outer_join_decomposition", OuterJoin(Any("left"), Any("right")),
        RuleFullOuterDecomp);
    add("cte_inline_consumer", CteConsumer(),
        [](const Bindings&, Memo& m, GroupId g, const LE& e) {
          if (!e.children.empty() || e.cte_id == plan_ir::kInvalidCteId) {
            return;
          }
          if (const auto* meta = m.Ctes().Find(e.cte_id);
              meta == nullptr || !meta->CanInline()) {
            return;
          }
          if (const auto& cb = m.CteInlineCallback()) {
            cb(m, g, e);
          }
        });

    rule_detail::RegisterPredicateAndJoinRules(built);
    rule_detail::RegisterAggregateAndDistinctRules(built);
    return built;
  }();
  return rules;
}

void EmitJoinTreeForTest(
    Memo& memo, GroupId root_group, const std::vector<std::string>& rels,
    const std::shared_ptr<join_order::RelDpJoinNode>& root_node,
    const std::vector<join_order::CdcEdge>* cdc_edges,
    const std::vector<Expression>* cdc_preds) {
  rule_detail::EmitJoinTreeIterative(memo, root_group, rels, root_node,
                                     cdc_edges, cdc_preds);
}

}  // namespace tinylamb::cascades
