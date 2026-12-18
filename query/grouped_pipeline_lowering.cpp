/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "query/grouped_pipeline_lowering.hpp"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/hash.hpp"
#include "common/log_message.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/string_util.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "executor/high_ir.hpp"
#include "executor/pipeline_lowering.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/array_expression.hpp"
#include "expression/binary_expression.hpp"
#include "expression/case_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/unary_expression.hpp"
#include "plan/group_by_plan.hpp"
#include "type/column.hpp"
#include "type/type.hpp"

namespace tinylamb {
namespace {
namespace pl = ::tinylamb::platform;
namespace rd = relational_detail;
namespace rg = std::ranges;
using std::make_shared, std::nullopt, std::optional, std::shared_ptr,
    std::string, std::string_view, std::to_string, std::unordered_map,
    std::unordered_set, std::vector;
using AT = AggregationType;
using BO = BinaryOperation;
using CN = ColumnName;
using Expr = Expression;
using NamedExpr = NamedExpression;
using SelStmt = SelectStatement;
using TT = TypeTag;
using UO = UnaryOperation;
using VT = ValueType;
const CN& AsCol(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
const auto& AsFn(const Expr& e) { return e->AsFunctionCallExpression(); }
const auto& AsAgg(const Expr& e) { return e->AsAggregateExpression(); }
const Value& AsConst(const Expr& e) { return e->AsConstantValue().GetValue(); }
bool EqCi(string_view a, string_view b) { return IdentifierEquals(a, b); }

int ColOffset(const Expr& expr, const Schema& schema) {
  if (!expr || expr->Type() != TT::kColumnValue) {
    return -1;
  }
  const int off = schema.Offset(AsCol(expr));
  return (off >= 0 && std::cmp_less(off, schema.ColumnCount())) ? off : -1;
}

Expr MakeSynthCol(const string& name) { return ColumnValueExp(CN("", name)); }

bool IsStarCol(const Expr& e) {
  return e && e->Type() == TT::kColumnValue && AsCol(e).name == "*";
}

ValueType InferExprValueType(  // NOLINT(misc-no-recursion)
    const Expr& expr, const Schema& schema) {
  if (!expr) {
    return VT::kVarChar;
  }
  auto is_struct = [&](const Expr& e) {
    return InferExprValueType(e, schema) == VT::kStruct;
  };
  switch (expr->Type()) {
    case TT::kColumnValue:
      if (const int off = ColOffset(expr, schema); off >= 0) {
        return schema.GetColumn(static_cast<size_t>(off)).Type();
      }
      break;
    case TT::kConstantValue:
      // Untyped NULL adopts its domain from the other set operands.
      return AsConst(expr).type;
    case TT::kCastExp:
      return expr->AsCastExpression().TargetValueType();
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      const string_view n = fn.FuncName();
      if (EqCi(n, "STRUCT") || EqCi(n, "NAMED_STRUCT") ||
          EqCi(n, "__struct_json__")) {
        return VT::kStruct;
      }
      if (EqCi(n, "IF") && fn.Args().size() >= 3) {
        if (is_struct(fn.Args()[1]) || is_struct(fn.Args()[2])) {
          return VT::kStruct;
        }
      } else if (EqCi(n, "COALESCE") || EqCi(n, "IFNULL")) {
        if (rg::any_of(fn.Args(), is_struct)) {
          return VT::kStruct;
        }
      } else if (EqCi(n, "NULLIF") && !fn.Args().empty() &&
                 is_struct(fn.Args()[0])) {
        return VT::kStruct;
      }
      break;
    }
    case TT::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      if (rg::any_of(ce.when_clauses_,
                     [&](const auto& p) { return is_struct(p.second); }) ||
          (ce.else_clause_ && is_struct(ce.else_clause_))) {
        return VT::kStruct;
      }
      break;
    }
    case TT::kAggregateExp: {
      const auto& a = AsAgg(expr);
      const AggregationType t = a.GetType();
      const bool preserve =
          t == AT::kMin || t == AT::kMax || t == AT::kAnyValue;
      if ((preserve || t == AT::kSum || t == AT::kAvg) &&
          a.Child() != nullptr) {
        const ValueType cvt = InferExprValueType(a.Child(), schema);
        if (cvt == VT::kNumeric ||
            (preserve && (cvt == VT::kBytes || cvt == VT::kStruct))) {
          return cvt;
        }
      }
      break;
    }
    case TT::kQueryExp:
      return expr->AsQueryExpression().ArrayResult() ? VT::kArray : VT::kNull;
    default:
      break;
  }
  const StatusOr<Type> rt = RunExceptionSafe(
      [&]() -> StatusOr<Type> { return expr->ResultType(schema); });
  if (!rt.HasValue()) {
    LOG(WARN) << "InferExprValueType: ResultType failed: " << rt.GetStatus();
    return VT::kVarChar;
  }
  switch (rt.Value().GetType()) {
    case TT::kInteger:
    case TT::kBigInt:
      return VT::kInt64;
    case TT::kDouble:
      return VT::kDouble;
    case TT::kDate:
      return VT::kDate;
    case TT::kArray:
      return VT::kArray;
    case TT::kBytes:
      return VT::kBytes;
    case TT::kNumeric:
      return VT::kNumeric;
    default:
      return VT::kVarChar;
  }
}

ValueType InferAggValueType(const AggregateExpression& agg,
                            const Schema& schema) {
  if (agg.GetType() == AT::kAvg && agg.Child() != nullptr &&
      InferExprValueType(agg.Child(), schema) == VT::kNumeric) {
    return VT::kNumeric;
  }
  if (const auto kind = CanonicalAggregateResultKind(agg.GetType());
      kind.has_value()) {
    return *kind;
  }
  return agg.Child() ? InferExprValueType(agg.Child(), schema) : VT::kInt64;
}

bool ValidateCoreExpr(const Expr& expr,  // NOLINT(misc-no-recursion)
                      const Schema& core_schema, bool* all_ok) {
  if (!expr) {
    return true;
  }
  auto fail = [&] {
    *all_ok = false;
    return false;
  };
  auto ok_e = [&](const Expr& e) {
    return ValidateCoreExpr(e, core_schema, all_ok);
  };
  auto ok_all = [&](const auto& r) { return rg::all_of(r, ok_e); };
  switch (expr->Type()) {
    case TT::kConstantValue:
    case TT::kIntervalExp:
      return true;
    case TT::kQueryExp:
      return ok_e(expr->AsQueryExpression().Test());
    case TT::kColumnValue: {
      const CN& col = AsCol(expr);
      return (col.name == "*" || core_schema.Offset(col) < 0) ? fail() : true;
    }
    case TT::kBinaryExp:
      return ok_e(expr->AsBinaryExpression().Left()) &&
             ok_e(expr->AsBinaryExpression().Right());
    case TT::kUnaryExp:
      return ok_e(expr->AsUnaryExpression().Child());
    case TT::kCastExp:
      return ok_e(expr->AsCastExpression().Child());
    case TT::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      return rg::all_of(ce.when_clauses_,
                        [&](const auto& p) {
                          return ok_e(p.first) && ok_e(p.second);
                        }) &&
             ok_e(ce.else_clause_);
    }
    case TT::kInExp: {
      const auto& ie = expr->AsInExpression();
      return ok_e(ie.child_) && ok_all(ie.list_);
    }
    case TT::kFunctionCallExp:
      return ok_all(AsFn(expr).Args());
    case TT::kArrayExp:
      return ok_all(expr->AsArrayExpression().Elements());
    default:
      return fail();
  }
}

uint64_t HashExpr(const Expr& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return 0;
  }
  uint64_t h = SplitMix64(static_cast<uint64_t>(expr->Type()));
  auto mix = [&](uint64_t v) { h = HashCombine64(h, v); };
  auto mix_e = [&](const Expr& e) { mix(HashExpr(e)); };
  auto mix_vec = [&](const auto& r) {
    mix(r.size());
    for (const Expr& e : r) {
      mix_e(e);
    }
  };
  switch (expr->Type()) {
    case TT::kConstantValue: {
      const Value& v = AsConst(expr);
      const uint64_t vh =
          HashCombine64(static_cast<uint64_t>(v.type), v.Collation());
      mix(HashCombine64(
          vh, v.IsNull() ? 0x9e3779b97f4a7c15ULL
                         : (v.type == VT::kDouble
                                ? std::bit_cast<uint64_t>(v.value.double_value)
                                : std::hash<Value>{}(v))));
      return h;
    }
    case TT::kColumnValue: {
      const CN& c = AsCol(expr);
      mix(Fnv1a64(c.schema));
      mix(Fnv1a64(c.name));
      return h;
    }
    case TT::kBinaryExp: {
      const auto& b = expr->AsBinaryExpression();
      mix(static_cast<uint64_t>(b.Op()));
      mix_e(b.Left());
      mix_e(b.Right());
      return h;
    }
    case TT::kUnaryExp: {
      const auto& u = expr->AsUnaryExpression();
      mix(static_cast<uint64_t>(u.Op()));
      mix_e(u.Child());
      return h;
    }
    case TT::kCastExp: {
      const auto& c = expr->AsCastExpression();
      mix(Fnv1a64(c.TargetTypeName()));
      mix(c.ReturnNullOnError() ? 1ULL : 0ULL);
      mix_e(c.Child());
      return h;
    }
    case TT::kCaseExp: {
      const auto& ce = expr->AsCaseExpression();
      mix(ce.when_clauses_.size());
      for (const auto& [cond, res] : ce.when_clauses_) {
        mix_e(cond);
        mix_e(res);
      }
      mix_e(ce.else_clause_);
      return h;
    }
    case TT::kInExp: {
      const auto& ie = expr->AsInExpression();
      mix_e(ie.child_);
      mix_vec(ie.list_);
      return h;
    }
    case TT::kFunctionCallExp: {
      const auto& fn = AsFn(expr);
      mix(Fnv1a64(fn.FuncName()));
      mix_vec(fn.Args());
      return h;
    }
    case TT::kArrayExp: {
      const auto& arr = expr->AsArrayExpression();
      mix(Fnv1a64(arr.ElementSqlType()));
      mix_vec(arr.Elements());
      return h;
    }
    case TT::kAggregateExp: {
      const auto& ae = AsAgg(expr);
      mix(static_cast<uint64_t>(ae.GetType()));
      mix(ae.Distinct() ? 1ULL : 0ULL);
      mix(static_cast<uint64_t>(ae.GetNullHandling()));
      mix(static_cast<uint64_t>(ae.Having()));
      mix_e(ae.HavingCondition());
      mix_e(ae.Child());
      mix_e(ae.SecondaryArg());
      mix_e(ae.WhereFilter());
      mix(Fnv1a64(ae.ArrayElementSqlType()));
      const auto inner_lim = ae.InnerLimit();
      mix(inner_lim.has_value() ? (*inner_lim + 1ULL) : 0ULL);
      mix_vec(ae.TrailingArgs());
      mix_vec(ae.InnerGroupBy());
      mix(ae.InnerOrderBy().size());
      for (const auto& t : ae.InnerOrderBy()) {
        mix_e(t.expression);
        mix(t.ascending ? 1ULL : 0ULL);
        mix(t.nulls_first.has_value() ? (*t.nulls_first ? 2ULL : 1ULL) : 0ULL);
      }
      return h;
    }
    default:
      mix(static_cast<uint64_t>(reinterpret_cast<uintptr_t>(expr.get())));
      return h;
  }
}

bool EqualExpr(const Expr& a,  // NOLINT(misc-no-recursion)
               const Expr& b) {
  if (a.get() == b.get()) {
    return true;
  }
  if (!a || !b || a->Type() != b->Type()) {
    return false;
  }
  auto eq_vec = [](const auto& x, const auto& y) {
    return rg::equal(x, y, EqualExpr);
  };
  switch (a->Type()) {
    case TT::kConstantValue: {
      const Value& av = AsConst(a);
      const Value& bv = AsConst(b);
      if (av.type != bv.type || av.Collation() != bv.Collation()) {
        return false;
      }
      if (av.IsNull() || bv.IsNull()) {
        return av.IsNull() && bv.IsNull();
      }
      return av.type == VT::kDouble
                 ? std::bit_cast<uint64_t>(av.value.double_value) ==
                       std::bit_cast<uint64_t>(bv.value.double_value)
                 : av == bv;
    }
    case TT::kColumnValue: {
      const CN& ac = AsCol(a);
      const CN& bc = AsCol(b);
      return ac.schema == bc.schema && ac.name == bc.name;
    }
    case TT::kBinaryExp: {
      const auto& ab = a->AsBinaryExpression();
      const auto& bb = b->AsBinaryExpression();
      return ab.Op() == bb.Op() && EqualExpr(ab.Left(), bb.Left()) &&
             EqualExpr(ab.Right(), bb.Right());
    }
    case TT::kUnaryExp: {
      const auto& au = a->AsUnaryExpression();
      const auto& bu = b->AsUnaryExpression();
      return au.Op() == bu.Op() && EqualExpr(au.Child(), bu.Child());
    }
    case TT::kCastExp: {
      const auto& ac = a->AsCastExpression();
      const auto& bc = b->AsCastExpression();
      return ac.TargetTypeName() == bc.TargetTypeName() &&
             ac.ReturnNullOnError() == bc.ReturnNullOnError() &&
             EqualExpr(ac.Child(), bc.Child());
    }
    case TT::kCaseExp: {
      const auto& ac = a->AsCaseExpression();
      const auto& bc = b->AsCaseExpression();
      return EqualExpr(ac.else_clause_, bc.else_clause_) &&
             rg::equal(ac.when_clauses_, bc.when_clauses_,
                       [](const auto& x, const auto& y) {
                         return EqualExpr(x.first, y.first) &&
                                EqualExpr(x.second, y.second);
                       });
    }
    case TT::kInExp: {
      const auto& ai = a->AsInExpression();
      const auto& bi = b->AsInExpression();
      return EqualExpr(ai.child_, bi.child_) && eq_vec(ai.list_, bi.list_);
    }
    case TT::kFunctionCallExp: {
      const auto& af = AsFn(a);
      const auto& bf = AsFn(b);
      return af.FuncName() == bf.FuncName() && eq_vec(af.Args(), bf.Args());
    }
    case TT::kArrayExp: {
      const auto& aa = a->AsArrayExpression();
      const auto& ba = b->AsArrayExpression();
      return aa.ElementSqlType() == ba.ElementSqlType() &&
             eq_vec(aa.Elements(), ba.Elements());
    }
    case TT::kAggregateExp: {
      const auto& x = AsAgg(a);
      const auto& y = AsAgg(b);
      return x.GetType() == y.GetType() && x.Distinct() == y.Distinct() &&
             x.GetNullHandling() == y.GetNullHandling() &&
             x.Having() == y.Having() && x.InnerLimit() == y.InnerLimit() &&
             x.ArrayElementSqlType() == y.ArrayElementSqlType() &&
             EqualExpr(x.Child(), y.Child()) &&
             EqualExpr(x.HavingCondition(), y.HavingCondition()) &&
             EqualExpr(x.SecondaryArg(), y.SecondaryArg()) &&
             EqualExpr(x.WhereFilter(), y.WhereFilter()) &&
             eq_vec(x.TrailingArgs(), y.TrailingArgs()) &&
             eq_vec(x.InnerGroupBy(), y.InnerGroupBy()) &&
             rg::equal(x.InnerOrderBy(), y.InnerOrderBy(),
                       [](const auto& tx, const auto& ty) {
                         return tx.ascending == ty.ascending &&
                                tx.nulls_first == ty.nulls_first &&
                                EqualExpr(tx.expression, ty.expression);
                       });
    }
    default:
      return false;
  }
}

struct ExprHash {
  size_t operator()(const Expr& e) const {
    return static_cast<size_t>(HashExpr(e));
  }
};
struct ExprEq {
  bool operator()(const Expr& a, const Expr& b) const {
    return EqualExpr(a, b);
  }
};

struct GroupedRewriter {
  const Schema& core_schema;
  TransactionContext* ctx;
  const PipelineContext::SubqueryExecuteFn* scope;
  vector<Expr> group_keys;
  unordered_map<Expr, size_t, ExprHash, ExprEq> group_by_expr;
  unordered_map<slot_t, size_t> group_by_core_slot;
  unordered_map<string, Expr> rewritten_select_aliases;
  vector<Expr> agg_exprs;
  unordered_map<Expr, size_t, ExprHash, ExprEq> agg_by_expr;
  bool valid{true};
  void RegisterGroupKey(const Expr& expr) {
    if (group_by_expr.contains(expr)) {
      return;
    }
    bool ok = true;
    if (!ValidateCoreExpr(expr, core_schema, &ok) || !ok) {
      valid = false;
      return;
    }
    const size_t idx = group_keys.size();
    group_keys.push_back(expr);
    group_by_expr.emplace(expr, idx);
    if (const int off = ColOffset(expr, core_schema); off >= 0) {
      group_by_core_slot.emplace(static_cast<slot_t>(off), idx);
    }
  }
  vector<Expr> MapVec(const vector<Expr>& in) {
    vector<Expr> out;
    out.reserve(in.size());
    for (const Expr& e : in) {
      out.push_back(Rewrite(e));
    }
    return out;
  }
  Expr Rewrite(const Expr& expr) {  // NOLINT(misc-no-recursion)
    if (!valid || !expr) {
      return expr;
    }
    auto fail = [&] {
      valid = false;
      return Expr{};
    };
    if (const auto it = group_by_expr.find(expr); it != group_by_expr.end()) {
      return MakeSynthCol("__tinylamb_grp_" + to_string(it->second));
    }
    switch (expr->Type()) {
      case TT::kConstantValue:
        return expr;
      case TT::kColumnValue: {
        const int off = core_schema.Offset(AsCol(expr));
        if (off >= 0) {
          if (const auto it = group_by_core_slot.find(static_cast<slot_t>(off));
              it != group_by_core_slot.end()) {
            return MakeSynthCol("__tinylamb_grp_" + to_string(it->second));
          }
          Expr rep = AggregateExpressionExp(AT::kAnyValue, expr);
          const auto [it, ins] = agg_by_expr.emplace(rep, agg_exprs.size());
          if (ins) {
            agg_exprs.push_back(std::move(rep));
          }
          return MakeSynthCol("__tinylamb_agg_" + to_string(it->second));
        }
        return fail();
      }
      case TT::kIntervalExp:
        return expr;
      case TT::kAggregateExp: {
        const auto& ae = AsAgg(expr);
        const bool count_star = ae.GetType() == AT::kCount && !ae.Distinct() &&
                                IsStarCol(ae.Child());
        if ((!count_star &&
             !ValidateCoreExpr(ae.Child(), core_schema, &valid)) ||
            !ValidateCoreExpr(ae.WhereFilter(), core_schema, &valid) ||
            !ValidateCoreExpr(ae.SecondaryArg(), core_schema, &valid) ||
            !ValidateCoreExpr(ae.HavingCondition(), core_schema, &valid) ||
            !rg::all_of(ae.TrailingArgs(),
                        [&](const Expr& t) {
                          return ValidateCoreExpr(t, core_schema, &valid);
                        }) ||
            !rg::all_of(ae.InnerOrderBy(),
                        [&](const auto& t) {
                          return ValidateCoreExpr(t.expression, core_schema,
                                                  &valid);
                        }) ||
            !valid) {
          return fail();
        }
        const auto [it, ins] = agg_by_expr.emplace(expr, agg_exprs.size());
        if (ins) {
          agg_exprs.push_back(expr);
        }
        return MakeSynthCol("__tinylamb_agg_" + to_string(it->second));
      }
      case TT::kBinaryExp: {
        const auto& b = expr->AsBinaryExpression();
        return BinaryExpressionExp(Rewrite(b.Left()), b.Op(),
                                   Rewrite(b.Right()));
      }
      case TT::kUnaryExp: {
        const auto& u = expr->AsUnaryExpression();
        return UnaryExpressionExp(Rewrite(u.Child()), u.Op());
      }
      case TT::kCastExp: {
        const auto& c = expr->AsCastExpression();
        return CastExpressionExp(Rewrite(c.Child()), c.TargetTypeName(),
                                 c.ReturnNullOnError());
      }
      case TT::kCaseExp: {
        const auto& c = expr->AsCaseExpression();
        vector<std::pair<Expr, Expr>> clauses;
        clauses.reserve(c.when_clauses_.size());
        for (const auto& [cond, res] : c.when_clauses_) {
          clauses.emplace_back(Rewrite(cond), Rewrite(res));
        }
        return CaseExpressionExp(std::move(clauses), Rewrite(c.else_clause_));
      }
      case TT::kInExp: {
        const auto& in = expr->AsInExpression();
        return InExpressionExp(Rewrite(in.child_), MapVec(in.list_));
      }
      case TT::kFunctionCallExp: {
        const auto& fn = AsFn(expr);
        return FunctionCallExp(fn.FuncName(), MapVec(fn.Args()));
      }
      case TT::kArrayExp: {
        const auto& arr = expr->AsArrayExpression();
        return ArrayExpressionExp(MapVec(arr.Elements()), arr.ElementSqlType());
      }
      case TT::kQueryExp: {
        const auto& qe = expr->AsQueryExpression();
        Expr new_test = qe.Test() ? Rewrite(qe.Test()) : Expr{};
        shared_ptr<SelStmt> new_sub = qe.Query();
        if (new_sub) {
          auto rewrite_sub =
              [&](auto&& self_s, const SelStmt& st,
                  unordered_set<string> shadow_rels,
                  unordered_set<string> shadow_cols) -> shared_ptr<SelStmt> {
            auto copy = make_shared<SelStmt>(st);
            for (const auto& s : copy->Sources()) {
              // Inner source columns shadow SELECT aliases of the enclosing
              // group.
              if (!s.table.empty() && !s.query && !s.unnest) {
                const Schema* sc = scope && scope->inherited_schema
                                       ? scope->inherited_schema(st, s.table)
                                       : nullptr;
                if (!sc && ctx) {
                  auto table = ctx->GetTable(s.table);
                  if (table.HasValue() && table.Value())
                    sc = &table.Value()->GetSchema();
                }
                if (sc) {
                  for (size_t i = 0; i < sc->ColumnCount(); ++i)
                    shadow_cols.insert(
                        AsciiToLower(sc->GetColumn(i).Name().name));
                }
                if (auto it = st.WithQueries().find(s.table);
                    it != st.WithQueries().end() && it->second)
                  for (auto& col : it->second->SelectList())
                    if (!col.name.empty())
                      shadow_cols.insert(AsciiToLower(col.name));
              }
              if (!s.alias.empty()) {
                shadow_rels.insert(AsciiToLower(s.alias));
              } else if (!s.table.empty()) {
                shadow_rels.insert(AsciiToLower(s.table));
              }
              if (s.unnest) {
                if (!s.alias.empty()) {
                  shadow_cols.insert(AsciiToLower(s.alias));
                }
                if (!s.offset_alias.empty()) {
                  shadow_cols.insert(AsciiToLower(s.offset_alias));
                }
              }
              if (s.query) {
                for (const auto& ne : s.query->SelectList()) {
                  if (!ne.name.empty()) {
                    shadow_cols.insert(AsciiToLower(ne.name));
                  }
                }
              }
            }
            auto rw_e = [&](auto&& self_e, const Expr& e) -> Expr {
              if (!e) {
                return e;
              }
              if (e->Type() == TT::kColumnValue) {
                const CN& c = AsCol(e);
                if (c.name == "*") {
                  return e;
                }
                if (!c.schema.empty() &&
                    shadow_rels.contains(AsciiToLower(c.schema))) {
                  return e;
                }
                if (c.schema.empty() &&
                    shadow_cols.contains(AsciiToLower(c.name))) {
                  return e;
                }
                if (c.schema.empty()) {
                  if (auto it =
                          rewritten_select_aliases.find(AsciiToLower(c.name));
                      it != rewritten_select_aliases.end() && it->second) {
                    return it->second;
                  }
                }
                if (auto it = group_by_expr.find(e);
                    it != group_by_expr.end()) {
                  return MakeSynthCol("__tinylamb_grp_" +
                                      to_string(it->second));
                }
                const int off = ColOffset(e, core_schema);
                if (off >= 0) {
                  if (auto it = group_by_core_slot.find(off);
                      it != group_by_core_slot.end()) {
                    return MakeSynthCol("__tinylamb_grp_" +
                                        to_string(it->second));
                  }
                }
                return e;
              }
              if (e->Type() == TT::kQueryExp) {
                const auto& iq = e->AsQueryExpression();
                Expr itest = iq.Test() ? self_e(self_e, iq.Test()) : Expr{};
                shared_ptr<SelStmt> isub =
                    iq.Query()
                        ? self_s(self_s, *iq.Query(), shadow_rels, shadow_cols)
                        : nullptr;
                auto cl = make_shared<QueryExpression>(
                    std::move(isub), std::move(itest), iq.Exists(),
                    iq.Negated(), iq.Op(), iq.Mode());
                if (iq.ArrayResult()) {
                  cl->SetArrayResult(true);
                  cl->SetArrayElementSqlType(iq.ArrayElementSqlType());
                }
                return cl;
              }
              vector<Expr> kids = ExpressionChildren(e);
              bool ch = false;
              for (Expr& k : kids) {
                Expr nk = self_e(self_e, k);
                if (nk != k) {
                  k = std::move(nk);
                  ch = true;
                }
              }
              return ch ? WithExpressionChildren(e, std::move(kids)) : e;
            };
            if (copy->WhereClause()) {
              copy->SetWhereClause(rw_e(rw_e, copy->WhereClause()));
            }
            if (copy->Having()) {
              copy->SetHaving(rw_e(rw_e, copy->Having()));
            }
            if (copy->Qualify()) {
              copy->SetQualify(rw_e(rw_e, copy->Qualify()));
            }
            if (!copy->SelectList().empty()) {
              vector<NamedExpr> sl = copy->SelectList();
              for (auto& ne : sl) {
                ne.expression = rw_e(rw_e, ne.expression);
              }
              copy->SetSelectList(std::move(sl));
            }
            if (!copy->GroupBy().empty()) {
              vector<Expr> gb = copy->GroupBy();
              for (auto& g : gb) {
                g = rw_e(rw_e, g);
              }
              copy->SetGroupBy(std::move(gb));
            }
            if (!copy->OrderBy().empty()) {
              auto ob = copy->OrderBy();
              for (auto& t : ob) {
                t.expression = rw_e(rw_e, t.expression);
              }
              copy->SetOrderBy(std::move(ob));
            }
            if (!copy->Sources().empty()) {
              auto srcs = copy->Sources();
              for (auto& s : srcs) {
                if (s.unnest) {
                  s.unnest = rw_e(rw_e, s.unnest);
                }
                if (s.join_condition) {
                  s.join_condition = rw_e(rw_e, s.join_condition);
                }
                if (s.query) {
                  s.query = self_s(self_s, *s.query, shadow_rels, shadow_cols);
                }
              }
              copy->SetSources(std::move(srcs));
            }
            if (!copy->UnionAll().empty()) {
              vector<shared_ptr<SelStmt>> nb;
              for (const auto& br : copy->UnionAll()) {
                nb.push_back(br ? self_s(self_s, *br, shadow_rels, shadow_cols)
                                : nullptr);
              }
              const auto kinds = copy->SetOperationKinds();
              const auto matches = copy->Matches();
              copy->ClearUnionAll();
              for (size_t i = 0; i < nb.size(); ++i) {
                copy->AddSetOperation(
                    i < kinds.size() ? kinds[i] : SetOperationKind::kUnionAll,
                    std::move(nb[i]),
                    i < matches.size() ? matches[i] : SetOperationMatch{});
              }
            }
            return copy;
          };
          new_sub = rewrite_sub(rewrite_sub, *new_sub, {}, {});
        }
        auto cl = make_shared<QueryExpression>(
            std::move(new_sub), std::move(new_test), qe.Exists(), qe.Negated(),
            qe.Op(), qe.Mode());
        if (qe.ArrayResult()) {
          cl->SetArrayResult(true);
          cl->SetArrayElementSqlType(qe.ArrayElementSqlType());
        }
        return cl;
      }
      default:
        return fail();
    }
  }
};

bool CanStreamGroupKeys(const vector<Expr>& group_keys,
                        const Schema& core_schema) {
  return !group_keys.empty() && rg::all_of(group_keys, [&](const Expr& key) {
    const int off = ColOffset(key, core_schema);
    if (off < 0) {
      return false;
    }
    const Column& col = core_schema.GetColumn(static_cast<size_t>(off));
    if (col.IsInterval()) {
      return false;
    }
    const ValueType vt = col.Type();
    return vt == VT::kInt64 || vt == VT::kDate || vt == VT::kVarChar ||
           vt == VT::kBytes || vt == VT::kNumeric;
  });
}

struct PreparedGroupedPlan {
  vector<Expr> group_keys, agg_exprs;
  Schema agg_schema;
  Expr having_rewritten;
  vector<NamedExpr> proj_items;
  Schema effective_proj_schema;
  vector<OocSortSink::KeySpec> order_keys;
  vector<NamedExpr> strip_items;
  Schema final_schema;
  bool use_stream_agg{false};
  bool distinct{false};
  bool with_ties{false};
  vector<slot_t> distinct_on_slots;
  optional<size_t> opt_limit;
  size_t offset{0};
  bool has_limit{false};
  size_t limit{0};
};

optional<PreparedGroupedPlan> TryPrepareGroupedPlan(
    const SelStmt& select, const Schema& core_schema,
    const std::function<Expr(const Expr&)>& resolve_alias,
    const Schema* override_output_schema = nullptr,
    const Plan& core_plan = nullptr, TransactionContext* ctx = nullptr,
    const PipelineContext::SubqueryExecuteFn* scope = nullptr) {
  if (select.AsStruct() || select.IsGroupByAll() || select.ForUpdate() ||
      !select.UnionAll().empty() || select.GetSetOperationTree() != nullptr ||
      rd::HasWindowFunctions(select) ||
      (override_output_schema != nullptr &&
       override_output_schema->ColumnCount() != select.SelectList().size())) {
    return nullopt;
  }
  for (const NamedExpr& item : select.SelectList()) {
    if (!item.expression || item.star_modifiers != nullptr ||
        IsStarCol(item.expression)) {
      return nullopt;
    }
    if (item.expression->Type() == TT::kFunctionCallExp) {
      const auto& call = AsFn(item.expression);
      if ((call.FuncName() == "__value_table_value" ||
           call.FuncName() == "__proto_new") &&
          call.Args().size() == 1 && IsStarCol(call.Args()[0])) {
        return nullopt;
      }
    }
  }
  GroupedRewriter rewriter{.core_schema = core_schema,
                           .ctx = ctx,
                           .scope = scope,
                           .group_keys = {},
                           .group_by_expr = {},
                           .group_by_core_slot = {},
                           .rewritten_select_aliases = {},
                           .agg_exprs = {},
                           .agg_by_expr = {},
                           .valid = true};
  unordered_map<string, Expr> select_aliases;
  unordered_set<string> ambiguous_select_aliases;
  for (const NamedExpr& item : select.SelectList()) {
    if (!item.name.empty() && item.expression) {
      const string key = AsciiToLower(item.name);
      if (ambiguous_select_aliases.contains(key)) {
        continue;
      }
      if (!select_aliases.emplace(key, item.expression).second) {
        select_aliases.erase(key);
        ambiguous_select_aliases.insert(key);
      }
    }
  }
  auto bind_field_path = [&](auto&& self, const Expr& e) -> Expr {
    if (!e) {
      return e;
    }
    if (e->Type() == TT::kColumnValue) {
      const CN& col = AsCol(e);
      if (col.schema.empty() && col.name != "*" &&
          core_schema.Offset(col) < 0) {
        vector<Expr> struct_args;
        for (slot_t i = 0; i < core_schema.ColumnCount(); ++i) {
          const CN& sc_col = core_schema.GetColumn(i).Name();
          if (!sc_col.schema.empty() && EqCi(sc_col.schema, col.name)) {
            struct_args.push_back(ConstantValueExp(Value(string(sc_col.name))));
            struct_args.push_back(ColumnValueExp(sc_col));
          }
        }
        if (!struct_args.empty()) {
          return FunctionCallExp("__struct_json__", std::move(struct_args));
        }
      }
      if (!col.schema.empty() && col.name != "*" &&
          core_schema.Offset(col) < 0) {
        const int base_off = core_schema.Offset(CN("", col.schema));
        if (base_off >= 0 &&
            std::cmp_less(base_off, core_schema.ColumnCount())) {
          const VT bt =
              core_schema.GetColumn(static_cast<slot_t>(base_off)).Type();
          if (bt == VT::kStruct || bt == VT::kArray || bt == VT::kVarChar ||
              bt == VT::kNull) {
            Expr cur = ColumnValueExp(
                core_schema.GetColumn(static_cast<slot_t>(base_off)).Name());
            string_view tail = col.name;
            while (!tail.empty()) {
              const size_t dot = tail.find('.');
              const string_view seg =
                  dot == string_view::npos ? tail : tail.substr(0, dot);
              if (!seg.empty()) {
                cur = FunctionCallExp(
                    "__get_field_safe",
                    {std::move(cur), ConstantValueExp(Value(string(seg)))});
              }
              if (dot == string_view::npos) {
                break;
              }
              tail.remove_prefix(dot + 1);
            }
            return cur;
          }
        }
      }
      return e;
    }
    if (e->Type() == TT::kAggregateExp) {
      const auto& ae = AsAgg(e);
      Expr nchild = self(self, ae.Child());
      Expr nwhere = self(self, ae.WhereFilter());
      Expr nsec = self(self, ae.SecondaryArg());
      Expr nhav = self(self, ae.HavingCondition());
      vector<Expr> ntrail = ae.TrailingArgs();
      bool ch = (nchild != ae.Child() || nwhere != ae.WhereFilter() ||
                 nsec != ae.SecondaryArg() || nhav != ae.HavingCondition());
      for (Expr& t : ntrail) {
        Expr nt = self(self, t);
        if (nt != t) {
          t = std::move(nt);
          ch = true;
        }
      }
      auto nord = ae.InnerOrderBy();
      for (auto& o : nord) {
        Expr no = self(self, o.expression);
        if (no != o.expression) {
          o.expression = std::move(no);
          ch = true;
        }
      }
      if (!ch) {
        return e;
      }
      auto copy = make_shared<AggregateExpression>(
          ae.GetType(), std::move(nchild), ae.Distinct());
      if (ae.IgnoreNulls()) {
        copy->SetIgnoreNulls(true);
      }
      if (ae.RespectNulls()) {
        copy->SetRespectNulls(true);
      }
      if (ae.InnerLimit().has_value()) {
        copy->SetInnerLimit(*ae.InnerLimit());
      }
      if (!ae.ArrayElementSqlType().empty()) {
        copy->SetArrayElementSqlType(ae.ArrayElementSqlType());
      }
      if (!ae.InnerGroupBy().empty()) {
        copy->SetInnerGroupBy(ae.InnerGroupBy());
      }
      copy->SetWhereFilter(std::move(nwhere));
      copy->SetSecondaryArg(std::move(nsec));
      if (ae.Having() != AggregateHavingModifier::kNone) {
        copy->SetHaving(ae.Having(), std::move(nhav));
      }
      copy->SetTrailingArgs(std::move(ntrail));
      copy->SetInnerOrderBy(std::move(nord));
      return copy;
    }
    vector<Expr> kids = ExpressionChildren(e);
    bool ch = false;
    for (Expr& k : kids) {
      Expr nk = self(self, k);
      if (nk != k) {
        k = std::move(nk);
        ch = true;
      }
    }
    return ch ? WithExpressionChildren(e, std::move(kids)) : e;
  };
  bool alias_overflow = false;
  auto expand = [&](const auto& self, const Expr& e, int depth) -> Expr {
    if (!e) {
      return e;
    }
    if (e->Type() == TT::kColumnValue) {
      const CN& col = AsCol(e);
      if (col.schema.empty() && !rewriter.group_by_expr.contains(e) &&
          core_schema.Offset(col) < 0) {
        if (const auto it = select_aliases.find(AsciiToLower(col.name));
            it != select_aliases.end() && it->second != e) {
          if (depth >= 8) {
            alias_overflow = true;
            return e;
          }
          return self(self, it->second, depth + 1);
        }
      }
      return bind_field_path(bind_field_path, e);
    }
    if (e->Type() == TT::kAggregateExp) {
      return bind_field_path(bind_field_path, e);
    }
    vector<Expr> kids = ExpressionChildren(e);
    bool changed = false;
    for (Expr& c : kids) {
      Expr next = self(self, c, depth);
      if (next != c) {
        changed = true;
        c = std::move(next);
      }
    }
    return changed ? WithExpressionChildren(e, std::move(kids)) : e;
  };
  rewriter.agg_exprs.reserve(select.SelectList().size());
  if (!select.IsGroupAll()) {
    rewriter.group_keys.reserve(select.GroupBy().size());
    for (const Expr& g : select.GroupBy()) {
      Expr gr = expand(expand, g, 0);
      if (alias_overflow) {
        return nullopt;
      }
      rewriter.RegisterGroupKey(gr);
      if (!rewriter.valid) {
        return nullopt;
      }
    }
  }
  vector<NamedExpr> proj_items;
  proj_items.reserve(select.SelectList().size() + select.OrderBy().size());
  for (size_t i = 0; i < select.SelectList().size(); ++i) {
    const NamedExpr& item = select.SelectList()[i];
    Expr rw =
        rewriter.Rewrite(bind_field_path(bind_field_path, item.expression));
    if (!rewriter.valid) {
      return nullopt;
    }
    if (!item.name.empty() && rw) {
      rewriter.rewritten_select_aliases.emplace(AsciiToLower(item.name), rw);
    }
    string out_name = item.name;
    if (override_output_schema != nullptr && out_name.empty()) {
      out_name = override_output_schema->GetColumn(i).Name().name;
    }
    if (out_name.empty()) {
      out_name = "__tinylamb_sel_" + to_string(i);
    }
    proj_items.emplace_back(std::move(out_name), std::move(rw));
  }
  Expr having_rewritten;
  if (select.Having()) {
    having_rewritten = rewriter.Rewrite(expand(expand, select.Having(), 0));
    if (alias_overflow || !rewriter.valid) {
      return nullopt;
    }
  }
  if (select.Qualify()) {
    Expr qual_rw = rewriter.Rewrite(expand(expand, select.Qualify(), 0));
    if (alias_overflow || !rewriter.valid) {
      return nullopt;
    }
    having_rewritten = having_rewritten
                           ? BinaryExpressionExp(std::move(having_rewritten),
                                                 BO::kAnd, std::move(qual_rw))
                           : std::move(qual_rw);
  }
  unordered_set<string> reserved;
  for (const auto& item : proj_items) {
    reserved.insert(AsciiToLower(item.name));
  }
  for (const auto& g : select.GroupBy()) {
    reserved.insert(AsciiToLower(g->ToString()));
  }
  auto ordinal_expr = [&](int64_t ord) -> Expr {
    if (ord < 1 || static_cast<size_t>(ord) > select.SelectList().size()) {
      return {};
    }
    return select.SelectList()[static_cast<size_t>(ord - 1)].expression;
  };
  vector<OocSortSink::KeySpec> order_keys;
  vector<Expr> order_rw;
  order_keys.reserve(select.OrderBy().size());
  order_rw.reserve(select.OrderBy().size());
  for (size_t i = 0; i < select.OrderBy().size(); ++i) {
    const auto& term = select.OrderBy()[i];
    Expr src = term.expression;
    if (!term.ordinal_resolved && src) {
      if (src->Type() == TT::kConstantValue &&
          AsConst(src).type == VT::kInt64) {
        Expr target = ordinal_expr(AsConst(src).value.int_value);
        if (!target) {
          return nullopt;
        }
        src = ReapplyCollation(target, src);
      } else if (const auto col_ord = AsCollatedOrdinal(src);
                 col_ord.has_value()) {
        Expr target = ordinal_expr(col_ord->ordinal);
        if (!target) {
          return nullopt;
        }
        src = ApplyCollationSpec(target, col_ord->spec);
      }
    }
    Expr rw = rewriter.Rewrite(
        expand(expand, resolve_alias ? resolve_alias(src) : src, 0));
    if (alias_overflow || !rewriter.valid) {
      return nullopt;
    }
    Collation coll = CollationOfExpression(rw);
    if (coll == Collation::kNone) {
      coll = CollationOfExpression(src);
    }
    string col_name = "__tinylamb_ord_" + to_string(i);
    while (reserved.contains(AsciiToLower(col_name))) {
      col_name.push_back('_');
    }
    reserved.insert(AsciiToLower(col_name));
    order_rw.push_back(rw);
    proj_items.emplace_back(col_name, std::move(rw));
    order_keys.push_back({
        .expression = MakeSynthCol(col_name),
        .ascending = term.ascending,
        .nulls_first = term.nulls_first,  // NOLINT(clang-diagnostic-error)
        .collation = coll,
    });
  }
  vector<slot_t> distinct_on_slots;
  if (select.HasDistinctOn()) {
    distinct_on_slots.reserve(select.DistinctOn().size());
    for (size_t i = 0; i < select.DistinctOn().size(); ++i) {
      const Expr& de = select.DistinctOn()[i];
      if (!de) {
        return nullopt;
      }
      Expr rw = rewriter.Rewrite(
          expand(expand, resolve_alias ? resolve_alias(de) : de, 0));
      if (alias_overflow || !rewriter.valid) {
        return nullopt;
      }
      string col_name = "__tinylamb_don_" + to_string(i);
      while (reserved.contains(AsciiToLower(col_name))) {
        col_name.push_back('_');
      }
      reserved.insert(AsciiToLower(col_name));
      distinct_on_slots.push_back(static_cast<slot_t>(proj_items.size()));
      proj_items.emplace_back(col_name, std::move(rw));
    }
  }
  if (rewriter.group_keys.empty() && rewriter.agg_exprs.empty()) {
    if (!select.IsGroupAll()) {
      return nullopt;
    }
    rewriter.agg_exprs.push_back(
        AggregateExpressionExp(AT::kCount, ColumnValueExp(CN("", "*"))));
  }
  bool use_stream_agg = false;
  if (core_plan != nullptr && !select.Distinct() && !order_keys.empty() &&
      order_keys.size() <= rewriter.group_keys.size() &&
      CanStreamGroupKeys(rewriter.group_keys, core_schema)) {
    bool matches = true;
    for (size_t i = 0; i < order_keys.size() && matches; ++i) {
      const Expr& oe = order_rw[i];
      if (!oe || oe->Type() != TT::kColumnValue || !order_keys[i].ascending) {
        matches = false;
        break;
      }
      const CN& oc = AsCol(oe);
      const int goff = ColOffset(rewriter.group_keys[i], core_schema);
      const Column& gcol = core_schema.GetColumn(static_cast<size_t>(goff));
      const Collation gc =
          CollationOfOrdering({rewriter.group_keys[i]}, core_schema);
      const Collation oc_coll = order_keys[i].collation;
      const bool coll_ok = (gc == Collation::kCaseInsensitive)
                               ? (oc_coll == Collation::kCaseInsensitive ||
                                  oc_coll == Collation::kNone)
                               : (oc_coll != Collation::kCaseInsensitive);
      matches =
          oc.schema.empty() && oc.name == "__tinylamb_grp_" + to_string(i) &&
          (order_keys[i].nulls_first.value_or(true) || gcol.IsNotNull()) &&
          coll_ok;
    }
    if (matches) {
      vector<Expr> canon;
      canon.reserve(rewriter.group_keys.size());
      for (const Expr& gk : rewriter.group_keys) {
        const auto off = static_cast<size_t>(ColOffset(gk, core_schema));
        canon.push_back(ColumnValueExp(core_schema.GetColumn(off).Name()));
      }
      const Collation gc = CollationOfOrdering(canon, core_schema);
      const Collation cc = core_plan->OrderCollation();
      const bool coll_ok = (gc == Collation::kCaseInsensitive)
                               ? (cc == Collation::kCaseInsensitive)
                               : (cc != Collation::kCaseInsensitive);
      if (coll_ok &&
          core_plan->IsOrderedBy(canon, vector<bool>(canon.size(), true),
                                 vector<optional<bool>>(canon.size(), true))) {
        use_stream_agg = true;
        proj_items.erase(proj_items.begin() + static_cast<std::ptrdiff_t>(
                                                  select.SelectList().size()),
                         proj_items.end());
        order_keys.clear();
        order_rw.clear();
      }
    }
  }
  vector<Column> agg_cols;
  agg_cols.reserve(rewriter.group_keys.size() + rewriter.agg_exprs.size());
  for (size_t i = 0; i < rewriter.group_keys.size(); ++i) {
    agg_cols.emplace_back(
        "__tinylamb_grp_" + to_string(i),
        InferExprValueType(rewriter.group_keys[i], core_schema));
  }
  for (size_t i = 0; i < rewriter.agg_exprs.size(); ++i) {
    agg_cols.emplace_back(
        "__tinylamb_agg_" + to_string(i),
        InferAggValueType(rewriter.agg_exprs[i]->AsAggregateExpression(),
                          core_schema));
  }
  Schema agg_schema("group_agg", std::move(agg_cols));
  vector<Column> proj_cols;
  proj_cols.reserve(proj_items.size());
  for (const auto& item : proj_items) {
    proj_cols.emplace_back(item.name,
                           InferExprValueType(item.expression, agg_schema));
  }
  Schema eff_proj("group_proj", proj_cols);
  const size_t vis = select.SelectList().size();
  vector<Column> final_cols;
  vector<NamedExpr> strip_items;
  if (!order_keys.empty()) {
    final_cols.assign(proj_cols.begin(),
                      proj_cols.begin() + static_cast<std::ptrdiff_t>(vis));
    strip_items.reserve(vis);
    for (size_t i = 0; i < vis; ++i) {
      strip_items.emplace_back(proj_items[i].name,
                               MakeSynthCol(proj_items[i].name));
    }
  } else {
    final_cols = proj_cols;
  }
  if (!order_keys.empty() || select.Distinct()) {
    unordered_set<string> seen;
    bool dup = false;
    for (size_t i = 0; i < vis && !dup; ++i) {
      dup = !seen.insert(AsciiToLower(proj_items[i].name)).second;
    }
    if (dup) {
      for (size_t i = 0; i < vis; ++i) {
        const string uname = "__tinylamb_sel_" + to_string(i);
        proj_items[i].name = uname;
        proj_cols[i] = Column(uname, proj_cols[i].Type());
        if (!order_keys.empty()) {
          strip_items[i] = {final_cols[i].Name().name, MakeSynthCol(uname)};
        }
      }
      eff_proj = Schema("group_proj", std::move(proj_cols));
    }
  }
  const optional<size_t> opt_limit =
      select.HasLimit() ? optional<size_t>(select.Limit()) : nullopt;
  return PreparedGroupedPlan{
      .group_keys = std::move(rewriter.group_keys),
      .agg_exprs = std::move(rewriter.agg_exprs),
      .agg_schema = std::move(agg_schema),
      .having_rewritten = std::move(having_rewritten),
      .proj_items = std::move(proj_items),
      .effective_proj_schema = std::move(eff_proj),
      .order_keys = std::move(order_keys),
      .strip_items = std::move(strip_items),
      .final_schema = override_output_schema != nullptr
                          ? *override_output_schema
                          : Schema("group_out", std::move(final_cols)),
      .use_stream_agg = use_stream_agg,
      .distinct = select.Distinct(),
      .with_ties = select.WithTies(),
      .distinct_on_slots = std::move(distinct_on_slots),
      .opt_limit = opt_limit,
      .offset = select.Offset(),
      .has_limit = select.HasLimit(),
      .limit = select.Limit(),
  };
}

bool RetainsGroupValues(const PreparedGroupedPlan& prep) {
  return std::ranges::any_of(prep.agg_exprs, [](const Expr& e) {
    if (!e || e->Type() != TypeTag::kAggregateExp) {
      return false;
    }
    const auto& ae = e->AsAggregateExpression();
    return ae.Distinct() || ae.NeedsGroupContext();
  });
}
size_t GroupedWorkingSet(const PreparedGroupedPlan& prep,
                         const Plan& core_plan) {
  const Schema& core_schema = core_plan->GetSchema();
  const bool has_varchar_group_key =
      std::ranges::any_of(prep.group_keys, [&](const Expr& gk) {
        return InferExprValueType(gk, core_schema) == ValueType::kVarChar;
      });
  const size_t raw_rows = core_plan->EmitRowCount();
  const size_t rows = std::max<size_t>(raw_rows, 1024);
  const size_t cols = std::max<size_t>(1, core_schema.ColumnCount());
  constexpr size_t kBytesPerCell = 24;
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  size_t est =
      rows > kMax / kBytesPerCell / cols ? kMax : rows * cols * kBytesPerCell;
  if (has_varchar_group_key) {
    // Wide/VARCHAR group keys (e.g. URL/Title/Referer) need headroom above
    // selective-filter or unknown EmitRowCount estimates so multi-worker
    // GroupAgg does not spill unnecessarily when memory is plentiful.
    const size_t acc = core_plan->AccessRowCount();
    if (acc > rows) {
      const size_t vc_bpr = std::max<size_t>(128, cols * 48);
      const size_t vc_est = acc > kMax / vc_bpr ? kMax : acc * vc_bpr;
      est = std::max(est, vc_est);
    }
    if (raw_rows == 0 || acc >= 4096) {
      est = std::max<size_t>(est, size_t{256U} << 20U);
    }
  }
  if (RetainsGroupValues(prep)) {
    // DISTINCT/collection aggregates retain per-group sets across parallel
    // workers; size headroom against AccessRowCount/2 so join underestimation
    // does not force unnecessary disk spills when memory is available.
    const size_t acc_rows = std::max(rows, core_plan->AccessRowCount() / 2);
    // An ordered collection can retain the input payload and its sort keys.
    const size_t bytes_per_row = std::max<size_t>(128, cols * 128);
    const size_t dist_est =
        acc_rows > kMax / bytes_per_row ? kMax : acc_rows * bytes_per_row;
    est = std::max(est, dist_est);
  }
  // EmitRowCount()==0 also means unknown cardinality; keep a 64 MiB floor.
  est = std::max<size_t>(est, size_t{raw_rows == 0 ? 64U : 4U} << 20U);
  return est;
}

HighProgram::Tail BindGroupedInstructions(PreparedGroupedPlan* prep,
                                          const Plan& core_plan) {
  const Schema& core_schema = core_plan->GetSchema();
  const size_t working_set = GroupedWorkingSet(*prep, core_plan);
  HighProgram::Tail tail;
  auto append = [&](HighOp op, const Schema& schema) -> auto& {
    auto& n = tail.emplace_back();
    n.op = op;
    n.schema = schema;
    return n;
  };
  auto reduce = [&](const Schema& schema, const vector<Expr>& keys,
                    const vector<Expr>& aggs, const char* label) {
    auto& n = append(HighOp::kReduce, schema);
    n.stream_aggregate = prep->use_stream_agg;
    n.ordered = prep->use_stream_agg;
    n.label = label;
    n.input_rows = core_plan->EmitRowCount();
    n.group_domain = keys.empty() ? 1 : std::max<size_t>(1, n.input_rows / 4);
    if (keys.size() == 1 && keys.front() &&
        keys.front()->Type() == TT::kColumnValue) {
      const int slot = core_schema.Offset(AsCol(keys.front()));
      const auto& stats = core_plan->GetStats();
      if (slot >= 0 && std::cmp_less(slot, stats.Columns())) {
        const auto& key = stats.Column(static_cast<size_t>(slot));
        if (!key.Unmeasured() && key.Distinct() > 1)
          n.group_domain = n.input_rows
                               ? std::min<size_t>(n.input_rows, key.Distinct())
                               : key.Distinct();
      }
    }
    for (const auto& key : keys) n.groups.emplace_back("", key);
    for (const auto& agg : aggs) n.columns.emplace_back("", agg);
  };
  if (!prep->use_stream_agg) {
    // 2-phase distinct aggregation lowering: when every aggregate is a plain
    // COUNT/SUM/AVG(DISTINCT col) over the same CompactState-eligible column
    // and (group_keys + 1) <= 8, deduplicate (group_keys..., col) first on
    // CompactState, then run the non-DISTINCT aggregate in stage 2.
    optional<slot_t> two_phase_distinct_slot;
    if (!prep->agg_exprs.empty() && prep->group_keys.size() + 1 <= 8) {
      auto is_compact_col = [](const Column& c) noexcept {
        return !c.IsUnsigned() && !c.IsInterval() &&
               static_cast<Collation>(c.GetCollation()) == Collation::kNone &&
               (c.Type() == VT::kInt64 || c.Type() == VT::kDate ||
                c.Type() == VT::kDouble || c.Type() == VT::kVarChar);
      };
      bool ok = true;
      for (const Expr& gk : prep->group_keys) {
        if (!gk || gk->Type() != TT::kColumnValue) {
          ok = false;
          break;
        }
        const int off = core_schema.Offset(AsCol(gk));
        if (off < 0 ||
            !is_compact_col(core_schema.GetColumn(static_cast<size_t>(off)))) {
          ok = false;
          break;
        }
      }
      optional<slot_t> shared_slot;
      for (const Expr& ae : prep->agg_exprs) {
        if (!ok || !ae || ae->Type() != TT::kAggregateExp) {
          ok = false;
          break;
        }
        const auto& agg = ae->AsAggregateExpression();
        const AT at = agg.GetType();
        if (!agg.Distinct() || agg.HasWhereFilter() ||
            agg.NeedsGroupContext() || !agg.InnerOrderBy().empty() ||
            agg.InnerLimit().has_value() ||
            (at != AT::kCount && at != AT::kSum && at != AT::kAvg) ||
            !agg.Child() || agg.Child()->Type() != TT::kColumnValue) {
          ok = false;
          break;
        }
        const int off = core_schema.Offset(AsCol(agg.Child()));
        if (off < 0 ||
            !is_compact_col(core_schema.GetColumn(static_cast<size_t>(off)))) {
          ok = false;
          break;
        }
        const auto slot = static_cast<slot_t>(off);
        if (!shared_slot.has_value()) {
          shared_slot = slot;
        } else if (*shared_slot != slot) {
          ok = false;
          break;
        }
      }
      if (ok && shared_slot.has_value()) {
        two_phase_distinct_slot = shared_slot;
      }
    }

    if (two_phase_distinct_slot.has_value()) {
      const size_t ng = prep->group_keys.size();
      const Column& dc = core_schema.GetColumn(*two_phase_distinct_slot);
      vector<Expr> dedup_keys = std::move(prep->group_keys);
      dedup_keys.push_back(ColumnValueExp(dc.Name()));
      vector<Column> dedup_cols;
      dedup_cols.reserve(ng + 1);
      for (size_t k = 0; k < ng; ++k) {
        dedup_cols.push_back(prep->agg_schema.GetColumn(k));
      }
      dedup_cols.emplace_back("__tinylamb_distinct_val", dc.Type());
      Schema dedup_schema("", std::move(dedup_cols));
      reduce(dedup_schema, dedup_keys, {}, "DistinctPreAgg");
      vector<Expr> stage2_keys;
      stage2_keys.reserve(ng);
      for (size_t k = 0; k < ng; ++k) {
        stage2_keys.push_back(ColumnValueExp(dedup_schema.GetColumn(k).Name()));
      }
      vector<Expr> stage2_aggs;
      stage2_aggs.reserve(prep->agg_exprs.size());
      for (const Expr& ae : prep->agg_exprs) {
        const auto& agg = ae->AsAggregateExpression();
        stage2_aggs.push_back(AggregateExpressionExp(
            agg.GetType(), ColumnValueExp("__tinylamb_distinct_val"),
            /*distinct=*/false));
      }
      prep->group_keys = std::move(stage2_keys);
      prep->agg_exprs = std::move(stage2_aggs);
    }
  }
  reduce(prep->agg_schema, prep->group_keys, prep->agg_exprs,
         prep->use_stream_agg ? "StreamAggregate" : "GroupAgg");
  tail.back().working_set_bytes = working_set;
  if (prep->having_rewritten)
    append(HighOp::kFilter, prep->agg_schema).predicate =
        prep->having_rewritten;
  const bool on = !prep->distinct_on_slots.empty();
  const bool sort = !prep->order_keys.empty();
  const bool hidden = !on && prep->distinct && sort &&
                      prep->effective_proj_schema.ColumnCount() >
                          prep->final_schema.ColumnCount();
  const Schema& projected =
      sort || on ? prep->effective_proj_schema : prep->final_schema;
  append(HighOp::kMap, projected).columns = std::move(prep->proj_items);
  if (!on && prep->distinct && !hidden) append(HighOp::kDistinct, projected);
  const bool slice_in_sort = sort && !hidden && !on;
  if (sort) {
    auto& n = append(
        slice_in_sort && prep->opt_limit ? HighOp::kTopN : HighOp::kOrder,
        projected);
    n.label = "Sort";
    if (slice_in_sort) {
      n.has_limit = prep->has_limit;
      n.limit = prep->limit;
      n.offset = prep->offset;
      n.with_ties = prep->with_ties;
    }
    for (const auto& k : prep->order_keys)
      n.order.push_back({k.expression, k.ascending, k.nulls_first, k.collation,
                         k.column_slot});
  }
  if (on)
    append(HighOp::kDistinct, projected).key_slots =
        std::move(prep->distinct_on_slots);
  if (sort || on)
    append(HighOp::kMap, prep->final_schema).columns =
        std::move(prep->strip_items);
  if (hidden) append(HighOp::kDistinct, prep->final_schema);
  if (!slice_in_sort && (prep->has_limit || prep->offset)) {
    auto& n = append(HighOp::kSlice, prep->final_schema);
    n.has_limit = prep->has_limit;
    n.limit = prep->limit;
    n.offset = prep->offset;
  }
  return tail;
}

}  // namespace

Plan BindGroupedPlan(const SelectStatement& select, const Plan& core,
                     TransactionContext& ctx,
                     const PipelineContext::SubqueryExecuteFn& scope,
                     const std::function<Expr(const Expr&)>& resolve_alias) {
  const auto& schema = core->GetSchema();
  auto prep = TryPrepareGroupedPlan(select, schema, resolve_alias, nullptr,
                                    core, &ctx, &scope);
  return prep ? BindHighTail(core, BindGroupedInstructions(&*prep, core))
              : Plan{};
}

HighBinder MakeGroupedBinder(HighBinder fallback) {
  return
      [fallback = std::move(fallback)](const Plan& plan) -> HighProgram::Tail {
        if (plan && plan->NodeKind() == PlanKind::kGroupBy) {
          const auto& gb = static_cast<const GroupByPlan&>(*plan);
          if (gb.Child() && gb.Statement()) {
            const auto& schema = gb.Child()->GetSchema();
            auto prep = TryPrepareGroupedPlan(*gb.Statement(), schema, {},
                                              &gb.GetSchema(), gb.Child());
            if (prep) return BindGroupedInstructions(&*prep, gb.Child());
          }
        }
        return fallback ? fallback(plan) : HighProgram::Tail{};
      };
}

StatusOr<optional<PipelineGraph>> TryLowerGroupedStatementToPipeline(
    const SelStmt& select, const Plan& core_plan, TransactionContext& ctx,
    std::function<string()> explain_text_producer,
    const std::function<Expr(const Expr&)>& resolve_alias, bool capture_explain,
    PipelineContext::SubqueryExecuteFn subquery) {
  if (!core_plan) {
    return optional<PipelineGraph>(nullopt);
  }
  const Schema& core_schema = core_plan->GetSchema();
  auto prep = TryPrepareGroupedPlan(select, core_schema, resolve_alias, nullptr,
                                    core_plan, &ctx, &subquery);
  if (!prep.has_value()) {
    return optional<PipelineGraph>(nullopt);
  }
  PipelineGraph graph;
  graph.capture_explain = capture_explain;
  graph.subquery_executor = std::move(subquery);
  if (capture_explain) {
    graph.plan_explain_producer = std::move(explain_text_producer);
  }
  const bool scalar = prep->group_keys.empty();
  const bool has_distinct_or_collection = RetainsGroupValues(*prep);
  const size_t raw_rows = core_plan->EmitRowCount();
  const size_t cols = core_schema.ColumnCount();
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  const size_t min_grant = std::clamp<size_t>(cols, 64, 256) << 10U;
  const auto work = std::max(core_plan->AccessRowCount(), raw_rows);
  auto query = PipelineLowering::Bind(
      core_plan, ctx, MakeGroupedBinder(),
      BindGroupedInstructions(&*prep, core_plan), graph.subquery_executor);
  query.memory.minimum = min_grant;
  query.memory.force_blocking = true;
  RETURN_IF_FAIL(PipelineLowering::LowerHigh(query, ctx, &graph));
  const bool is_pure_scalar_agg =
      scalar && !has_distinct_or_collection && graph.stages.size() == 2 &&
      graph.stages[0].sink != nullptr && graph.stages[1].sink == nullptr &&
      (graph.stages[1].source == nullptr ||
       !graph.stages[1].source->RequiresBufferMemoryGrant());
  if (is_pure_scalar_agg) {
    // Pure scalar aggregates without DISTINCT/collection accumulators hold O(1)
    // state per worker and do not need a multi-MiB pre-reserved query grant.
    graph.estimated_grant_bytes = 0;
    graph.min_grant_bytes = 0;
  }
  const auto& budget = ProcessMemoryBudget::Global();
  if (budget.AlwaysSpillEnabled()) {
    graph.requested_dop = 1;
  } else {
    size_t dop = ParallelWorkerCount(
        work == 0 ? kMax : std::max<size_t>(1, work / 4096));
    if (budget.OpMemoryOverrideBytes() > 0) {
      dop = QueryMemoryGrant::ComputeEffectiveDop(
          dop, budget.OpMemoryOverrideBytes(), graph.min_grant_bytes);
    }
    graph.requested_dop = std::max<size_t>(1, dop);
  }
  return optional<PipelineGraph>(std::move(graph));
}

}  // namespace tinylamb
