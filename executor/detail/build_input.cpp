/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/runtime_filter.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/build_input_internal.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/flat_int_key_map.hpp"
#include "executor/detail/join_driver_filter.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/relation.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/binary_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/parameter_slot.hpp"
#include "expression/query_expression.hpp"
#include "expression/rewrite.hpp"
#include "query/statement.hpp"
#include "table/lstable_bridge.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"
#include "table/tlcs_file.hpp"
#include "type/column.hpp"
#include "type/column_name.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::relational_detail {
namespace {

namespace rg = std::ranges;
using std::nullopt;
using BO = BinaryOperation;
using JT = JoinType;
using TT = TypeTag;
using VT = ValueType;
using Expr = Expression;
using CN = ColumnName;
using Src = SelectSource;
using Stmt = SelectStatement;
using PI = PredicateInfo;
using ExprVec = std::vector<Expr>;
using SlotVec = std::vector<slot_t>;
using IdxSet = std::unordered_set<size_t>;
using RfPtr = std::shared_ptr<const RuntimeFilterGroup>;
using OptRel = std::optional<Relation>;
using Clock = std::chrono::steady_clock;
constexpr size_t kMaxSz = std::numeric_limits<size_t>::max();
template <typename T>
using Vec = std::vector<T>;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Sp = std::shared_ptr<T>;
using Str = std::string;
using SV = std::string_view;
using Txn = TransactionContext;
using ER = ExecutionRuntime;
using NE = NamedExpression;

bool In(const auto& x, const auto&... xs) { return ((x == xs) || ...); }
bool IsIntOrDate(VT t) { return In(t, VT::kInt64, VT::kDate); }
bool IsSignedInt64(const Column& c) {
  return c.Type() == VT::kInt64 && !c.IsUnsigned();
}
bool IsSignedIntOrDate(const Column& c) {
  return !c.IsUnsigned() && !c.IsInterval() && IsIntOrDate(c.Type());
}
bool SameIntOrDate(const Column& a, const Column& b) {
  return a.Type() == b.Type() && a.IsUnsigned() == b.IsUnsigned() &&
         IsIntOrDate(a.Type());
}
bool SameSignedIntOrDate(const Column& a, const Column& b) {
  return a.Type() == b.Type() && IsSignedIntOrDate(a) && IsSignedIntOrDate(b);
}
bool IsPk(const Column& c) {
  return c.GetConstraint().ctype == Constraint::kPrimaryKey;
}
bool IsExactFilter(const RuntimeFilterGroup& f) {
  return f.has_dense_bits() || f.ExactKeys() != nullptr;
}
const CN& ColName(const Expr& e) { return e->AsColumnValue().GetColumnName(); }
bool IsStarExpr(const Expr& e) {
  return e && e->Type() == TT::kColumnValue && ColName(e).name == "*";
}
bool IsPlainColumnEq(const Expr& e) {
  return e && IsColumnEqualityPredicate(e) &&
         e->AsBinaryExpression().Op() == BO::kEquals;
}
bool IsJoinPred(const PI& p) {
  return p.resolved && !p.contains_query && p.sources.size() >= 2;
}
bool IsBinaryEqPred(const PI& p) {
  return p.resolved && !p.contains_query && p.sources.size() == 2 &&
         IsPlainColumnEq(p.expression);
}
bool IsBinaryEqOn(const PI& p, size_t rel) {
  return IsBinaryEqPred(p) && p.sources.contains(rel);
}
bool IsPlainExists(const QueryExpression& q) {
  return q.Exists() && !q.Test() && !q.ArrayResult() && q.Query() != nullptr;
}
bool IsInnerOrCross(JT t) { return In(t, JT::kInner, JT::kCross); }
bool IsPlainSource(const Src& s) {
  return !s.unnest && !s.is_lateral && !s.from_nested_join &&
         s.using_columns.empty();
}
bool IsReorderableSource(const Src& s) {
  return IsInnerOrCross(s.join_type) && IsPlainSource(s);
}
bool IsBaseSource(const Src& s, const CteMap& ctes) {
  return !s.query && !s.unnest && !ctes.contains(s.table);
}
const Str& SourceQual(const Src& s) {
  return s.alias.empty() ? s.table : s.alias;
}
Schema QualifyIf(const Schema& s, SV q) {
  return q.empty() ? s : QualifySchema(s, q);
}
bool IsSimpleSelect(const Stmt& q) {
  return q.WithQueries().empty() && q.GroupBy().empty() && !q.Having() &&
         !q.Qualify() && !q.Distinct() && !q.HasLimit() && q.Offset() == 0;
}
uint64_t PackKey(size_t a, size_t b) noexcept {
  return (static_cast<uint64_t>(a) << 32U) | static_cast<uint64_t>(b);
}
std::pair<size_t, size_t> BothSources(const IdxSet& s) {
  auto it = s.begin();
  const size_t first = *it++;
  return {first, *it};
}
size_t OtherSource(const IdxSet& s, size_t self) {
  const auto [a, b] = BothSources(s);
  return a == self ? b : a;
}
bool IsSubsetWith(const IdxSet& s, const IdxSet& j, size_t c) {
  return rg::all_of(s, [&](size_t x) { return x == c || j.contains(x); });
}
IdxSet AllExcept(size_t n, size_t skip) {
  IdxSet out;
  out.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    if (i != skip) {
      out.insert(i);
    }
  }
  return out;
}
template <typename Fn>
void ForEachBinaryEqOn(const Vec<PI>& preds, size_t rel, Fn&& fn) {
  for (const PI& p : preds) {
    if (IsBinaryEqOn(p, rel)) {
      fn(p, OtherSource(p.sources, rel));
    }
  }
}
void AppendScanFilter(ScanRuntimeFilter& dst, ScanRuntimeFilter f) {
  if (!dst.enabled()) {
    dst = std::move(f);
  } else if (dst.extra.size() < 7) {
    dst.extra.push_back(std::move(f));
  }
}
Opt<slot_t> ProjectedSlot(const SlotVec& proj, slot_t col) {
  const auto it = rg::find(proj, col);
  return it == proj.end() ? nullopt
                          : Opt<slot_t>(static_cast<slot_t>(it - proj.begin()));
}
template <typename T>
void AppendMove(Vec<T>& dst, Vec<T>&& src) {
  dst.insert(dst.end(), std::make_move_iterator(src.begin()),
             std::make_move_iterator(src.end()));
}
void RecordPlanningMs(Txn& ctx, Clock::time_point begin, double est_ms) {
  if (auto* rt = ctx.execution_runtime()) {
    rt->join_estimate_ms += est_ms;
    rt->planning_ms += ElapsedMs(begin) - est_ms;
  }
}

const TableKeyFilter* FindOwnedTableKeyFilter(Txn& ctx, const Src& src,
                                              const Stmt& owner,
                                              bool require_non_empty = true) {
  const auto* rt = ctx.execution_runtime();
  if (rt == nullptr) {
    return nullptr;
  }
  const auto it = rt->table_key_filters.find(TableKeyFilterKey(src));
  if (it == rt->table_key_filters.end() || !it->second.OwnedBy(owner) ||
      (require_non_empty && it->second.empty())) {
    return nullptr;
  }
  return &it->second;
}

void AssignTableKeyFilter(TableKeyFilter& dst, const RfPtr& filter, VT type,
                          size_t key_count, slot_t col, const Stmt& owner) {
  dst.filter = filter;
  dst.type = type;
  dst.key_count = key_count;
  dst.column = col;
  dst.SetOwner(owner);
}

enum class EqMatchMode { kDisjoint, kEitherExclusive, kPreferForward };

struct MatchedEqCols {
  slot_t a_col{0};
  slot_t b_col{0};
  CN a_name;
  CN b_name;
  bool forward{true};
};

Opt<MatchedEqCols> MatchEqColumns(const Schema& sa, const Schema& sb,
                                  const Expr& expr, EqMatchMode mode) {
  if (!IsPlainColumnEq(expr)) {
    return nullopt;
  }
  const auto& bin = expr->AsBinaryExpression();
  const CN& lhs = ColName(bin.Left());
  const CN& rhs = ColName(bin.Right());
  const auto al = LocalColumnOffset(sa, lhs), ar = LocalColumnOffset(sa, rhs);
  const auto bl = LocalColumnOffset(sb, lhs), br = LocalColumnOffset(sb, rhs);
  const bool disj = mode == EqMatchMode::kDisjoint;
  const bool fwd = al && br && (!disj || (!ar && !bl));
  const bool rev = ar && bl && (!disj || (!al && !br));
  if (mode == EqMatchMode::kPreferForward ? (!fwd && !rev) : (fwd == rev)) {
    return nullopt;
  }
  return MatchedEqCols{.a_col = static_cast<slot_t>(fwd ? *al : *ar),
                       .b_col = static_cast<slot_t>(fwd ? *br : *bl),
                       .a_name = fwd ? lhs : rhs,
                       .b_name = fwd ? rhs : lhs,
                       .forward = fwd};
}

// Equivalent to single-element EqualityKeys(sa, sb, {expr}) for plain `=`.
Opt<std::pair<slot_t, slot_t>> MatchSignedEqKey(const Schema& sa,
                                                const Schema& sb,
                                                const Expr& expr) {
  const auto m = MatchEqColumns(sa, sb, expr, EqMatchMode::kPreferForward);
  if (!m) {
    return nullopt;
  }
  const Column& lc = sa.GetColumn(m->a_col);
  const Column& rc = sb.GetColumn(m->b_col);
  if (lc.Type() != rc.Type() || lc.IsUnsigned() || rc.IsUnsigned()) {
    return nullopt;
  }
  return std::pair{m->a_col, m->b_col};
}

bool ColumnExistsInOtherRelation(const Vec<Relation>& rels, size_t skip,
                                 const CN& col) {
  for (size_t r = 0; r < rels.size(); ++r) {
    if (r != skip && LocalColumnOffset(rels[r].schema, col).has_value()) {
      return true;
    }
  }
  return false;
}

bool ExpressionUsesOnlyRelation(Txn& ctx, const Expr& expr,
                                const Schema& schema, const CteMap& ctes) {
  Vec<Relation> single(1);
  single[0].schema = schema;
  return ExpressionUsesOnlyScopes(ctx, expr, single, ctes);
}

struct UnionFind {
  Vec<size_t> parent;
  template <typename Map, typename K>
  size_t Intern(Map& m, const K& k) {
    auto [it, ins] = m.emplace(k, parent.size());
    if (ins) {
      parent.push_back(it->second);
    }
    return it->second;
  }
  size_t Find(size_t x) {
    while (parent[x] != x) {
      parent[x] = parent[parent[x]];
      x = parent[x];
    }
    return x;
  }
  void Unite(size_t a, size_t b) {
    a = Find(a);
    parent[Find(b)] = a;
  }
};

template <typename Builder>
Status FeedIntRuntimeFilter(const Relation& rel, slot_t col, Builder& builder,
                            bool observe_nulls) {
  auto on_null = [&] {
    if (observe_nulls) {
      builder.ObserveNull();
    }
  };
  auto on_val = [&](const Value& v) {
    if (v.IsNull()) {
      on_null();
    } else if (IsIntOrDate(v.type)) {
      builder.Observe(v.value.int_value);
    }
  };
  if (rel.HasVirtualNullRowsOnly()) {
    on_null();
    return Status::kSuccess;
  }
  return rel.ForEachRow([&](const Row& row) { on_val(row[col]); });
}

}  // namespace

Schema ConcatRelationSchemas(const Vec<Relation>& relations) {
  Schema out;
  for (const Relation& r : relations) {
    out = out.ColumnCount() == 0 ? r.schema : out + r.schema;
  }
  return out;
}

// Expands a lateral UNNEST/subquery source against the accumulated prefix.
// Suppress spurious GCC 15 -Wfree-nonheap-object in inlined vector teardown.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wfree-nonheap-object"

StatusOr<Relation> LateralExpandRelation(Txn& context, const Src& source,
                                         Relation& prefix, const Scope* outer,
                                         const CteMap& ctes) {
  Relation out(context.execution_runtime());
  const SV qual = source.alias.empty() ? SV("unnest") : SV(source.alias);
  const Expr& cond = source.join_condition;
  Vec<std::pair<size_t, CN>> using_eqs;
  ExprVec residual = cond ? SplitConjuncts(cond) : ExprVec{};
  if (!source.using_columns.empty() && cond) {
    auto declared = [&](const CN& cn) {
      return cn.schema.empty() &&
             ContainsIdentifier(source.using_columns, cn.name);
    };
    ExprVec kept;
    for (Expr& conj : residual) {
      if (IsColumnEqualityPredicate(conj)) {
        const auto& bin = conj->AsBinaryExpression();
        const CN &ln = ColName(bin.Left()), &rn = ColName(bin.Right());
        if (declared(ln) && declared(rn)) {
          const auto off = LocalColumnOffset(prefix.schema, ln);
          if (!off) {
            return StatusError(StatusCode::kInvalidArgument,
                               "unresolved LATERAL USING column: " + ln.name);
          }
          using_eqs.emplace_back(*off, rn);
          continue;
        }
      }
      kept.push_back(std::move(conj));
    }
    residual = std::move(kept);
  }
  const bool left_outer = In(source.join_type, JT::kLeft, JT::kFull);
  const bool right_nulls = In(source.join_type, JT::kRight, JT::kFull);
  const auto* using_ptr =
      source.using_columns.empty() ? nullptr : &source.using_columns;
  if (using_ptr != nullptr) {
    out.using_columns = std::make_shared<const Vec<Str>>(source.using_columns);
  }
  auto eval_elements = [&](const Scope& sc, Relation* owned,
                           const Relation* shared) -> Status {
    if (source.unnest) {
      ASSIGN_OR_RETURN(Value, arr,
                       TryEvaluate(source.unnest, sc, nullptr, context, ctes));
      *owned = UnnestValueToRelation(source, arr);
      owned->schema = QualifySchema(owned->schema, qual);
    } else if (source.query && shared == nullptr) {
      ASSIGN_OR_RETURN(Relation, qr,
                       ExecuteQuery(context, *source.query, &sc, ctes));
      *owned = std::move(qr);
      owned->schema = QualifyIf(owned->schema, source.alias);
    }
    return Status::kSuccess;
  };
  auto emit_left_null = [&](const Row& lr, size_t pad) {
    out.AddRow(ConcatRows(lr, Row(Vec<Value>(pad))));
  };
  auto emit_unmatched = [&](const Relation& rel,
                            const Vec<char>& flags) -> Status {
    if (flags.empty()) {
      return Status::kSuccess;
    }
    size_t idx = 0;
    return rel.ForEachRow([&](const Row& er) {
      if (const size_t cur = idx++; cur < flags.size() && flags[cur] == 0) {
        Row u = Row(Vec<Value>(prefix.schema.ColumnCount())) + er;
        u.values_.resize(out.schema.ColumnCount());
        out.AddRow(std::move(u));
      }
    });
  };
  bool has_schema = false;
  Opt<Schema> fallback_schema;
  Relation pending_nulls(context.execution_runtime());
  auto flush_pending = [&]() -> Status {
    if (pending_nulls.TotalRows() == 0) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(pending_nulls.FinishSpill());
    const size_t pad = out.schema.ColumnCount() - prefix.schema.ColumnCount();
    const Status st = pending_nulls.ForEachRow(
        [&](const Row& pr) { emit_left_null(pr, pad); });
    pending_nulls.ResetContents();
    return st;
  };
  const Relation* shared = nullptr;
  Schema shared_schema;
  Vec<char> shared_matched;
  if (right_nulls && source.query && !source.unnest &&
      source.query->WithQueries().empty() &&
      context.execution_runtime() != nullptr) {
    shared = ExecuteCachedUncorrelated(context, *source.query, ctes);
    if (shared != nullptr) {
      shared_schema = QualifyIf(shared->schema, source.alias);
      shared_matched.assign(shared->TotalRows(), 0);
    }
  }
  RETURN_IF_FAIL(prefix.FinishSpill());
  Status err = Status::kSuccess;
  auto set_err = [&](const Status& st) {
    if (err.ok()) {
      err = st;
    }
  };
  auto pass = [&](const StatusOr<Value>& v) {
    if (!v.HasValue()) {
      set_err(v.GetStatus());
      return false;
    }
    return Truthy(v.Value());
  };
  RETURN_IF_FAIL(prefix.ForEachRow([&](const Row& row) -> bool {
    Scope sc{.row = &row, .schema = &prefix.schema, .outer = outer};
    Relation elems(context.execution_runtime());
    if (const Status st = eval_elements(sc, &elems, shared); !st.ok()) {
      set_err(st);
      return false;
    }
    const Relation* view = shared != nullptr ? shared : &elems;
    const Schema& eschema = shared != nullptr ? shared_schema : elems.schema;
    if (err = const_cast<Relation*>(view)->FinishSpill(); !err.ok()) {
      return false;
    }
    if (!has_schema) {
      if (view->TotalRows() == 0) {
        if (!fallback_schema) {
          fallback_schema = eschema;
        }
        if (left_outer) {
          pending_nulls.AddRow(row);
        }
        return true;
      }
      out.schema = prefix.schema + eschema;
      has_schema = true;
      if (err = flush_pending(); !err.ok()) {
        return false;
      }
    }
    Vec<size_t> ecols;
    if (view->TotalRows() != 0) {
      ecols.reserve(using_eqs.size());
      for (const auto& [pcol, ename] : using_eqs) {
        (void)pcol;
        const auto col = LocalColumnOffset(eschema, ename);
        if (!col) {
          err = StatusError(StatusCode::kInvalidArgument,
                            "unresolved LATERAL USING column: " + ename.name);
          return false;
        }
        ecols.push_back(*col);
      }
    }
    Vec<char> row_matched(
        right_nulls && shared == nullptr ? view->TotalRows() : 0, 0);
    auto& flags = shared != nullptr ? shared_matched : row_matched;
    size_t eidx = 0;
    bool matched = false;
    const Status it_st = view->ForEachRow([&](const Row& er) {
      const size_t cur = eidx++;
      Row comb = row + er;
      if (comb.values_.size() > out.schema.ColumnCount()) {
        err = StatusError(StatusCode::kInvalidArgument,
                          "LATERAL element row is wider than output schema");
        return;
      }
      comb.values_.resize(out.schema.ColumnCount());
      if (cond) {
        Scope csc{.row = &comb,
                  .schema = &out.schema,
                  .outer = outer,
                  .using_columns = using_ptr};
        for (size_t k = 0; k < ecols.size(); ++k) {
          const size_t l = using_eqs[k].first, r = ecols[k];
          if (l >= row.values_.size() || r >= er.values_.size() ||
              !pass(TryEvaluateBinary(BO::kEquals, row[l], er[r]))) {
            return;
          }
        }
        if (!rg::all_of(residual, [&](const Expr& c) {
              return pass(TryEvaluate(c, csc, nullptr, context, ctes));
            })) {
          return;
        }
      }
      if (right_nulls && cur < flags.size()) {
        flags[cur] = 1;
      }
      matched = true;
      out.AddRow(std::move(comb));
    });
    if (!it_st.ok()) {
      err = it_st;
    }
    if (!err.ok()) {
      return false;
    }
    if (!matched && left_outer && (cond != nullptr || view->TotalRows() == 0)) {
      emit_left_null(row, out.schema.ColumnCount() - row.values_.size());
    }
    if (right_nulls && shared == nullptr) {
      err = emit_unmatched(*view, flags);
    }
    return err.ok();
  }));
  RETURN_IF_FAIL(err);
  if (!has_schema && fallback_schema) {
    out.schema = prefix.schema + *fallback_schema;
    has_schema = true;
  }
  if (has_schema) {
    RETURN_IF_FAIL(flush_pending());
  }
  if (shared != nullptr) {
    if (!has_schema) {
      out.schema = prefix.schema + shared_schema;
      has_schema = true;
    }
    RETURN_IF_FAIL(emit_unmatched(*shared, shared_matched));
  }
  if (!has_schema) {
    Row rep(Vec<Value>(prefix.schema.ColumnCount()));
    Scope sc{.row = &rep, .schema = &prefix.schema, .outer = outer};
    Relation elems(context.execution_runtime());
    RETURN_IF_FAIL(eval_elements(sc, &elems, nullptr));
    out.schema = prefix.schema + elems.schema;
  }
  RETURN_IF_FAIL(out.FinishSpill());
  return out;
}

#pragma GCC diagnostic pop

// Bounds the join key of every UNION ALL branch using a filtered dimension's
// snapshot range (necessary prefilter; keeps the original join & multiplicity).
Sp<Stmt> RestrictUnionInput(Txn& context, const Stmt& parent, size_t target,
                            const CteMap& ctes) {
  const auto& src = parent.Sources()[target];
  const Stmt* q = src.query.get();
  for (size_t depth = 0; q != nullptr && depth < 16; ++depth) {
    if (q->Sources().size() != 1 || !q->Sources()[0].query ||
        !q->UnionAll().empty() || q->GetSetOperationTree() ||
        !IsSimpleSelect(*q) || q->IsGroupAll() || q->WhereClause() ||
        !q->DistinctOn().empty() || !q->OrderBy().empty() || q->AsStruct() ||
        q->ForUpdate()) {
      break;
    }
    const auto& in = q->Sources()[0];
    const auto& nested = *in.query;
    if (!IsPlainSource(in) || in.sample || in.join_condition ||
        q->SelectList().empty() ||
        q->SelectList().size() != nested.SelectList().size()) {
      break;
    }
    std::unordered_set<Str> names;
    names.reserve(q->SelectList().size());
    bool identity = true;
    for (size_t i = 0; i < q->SelectList().size() && identity; ++i) {
      const auto& item = q->SelectList()[i];
      const auto name = ProjectionName(nested.SelectList()[i], i);
      const bool ok =
          item.expression && item.expression->Type() == TT::kColumnValue &&
          ProjectionName(item, i) == name && names.insert(name).second;
      const CN* cn = ok ? &ColName(item.expression) : nullptr;
      identity = cn != nullptr && cn->name == name && cn->name != "*" &&
                 (cn->schema.empty() || cn->schema == in.alias);
    }
    if (!identity) {
      break;
    }
    q = &nested;
  }
  if (q == nullptr || src.sample || q->UnionAll().empty() ||
      q->UnionAll().size() > 32 || !q->WithQueries().empty() || q->HasLimit() ||
      q->Offset() != 0 || q->UnionByName() ||
      (q->GetSetOperationTree() && q->GetSetOperationTree()->grouped) ||
      rg::any_of(q->SetOperationKinds(),
                 [](auto k) { return k != SetOperationKind::kUnionAll; })) {
    return nullptr;
  }
  for (size_t i = 0; i < q->UnionAll().size(); ++i) {
    const auto m = q->MatchFor(i);
    if (m.by_name || m.corresponding || !m.columns.empty()) {
      return nullptr;
    }
  }
  Vec<const Stmt*> parts{q};
  parts.reserve(q->UnionAll().size() + 1);
  for (const auto& br : q->UnionAll()) {
    parts.push_back(br.get());
  }
  if (!rg::all_of(parts, [&](const Stmt* part) {
        return part != nullptr &&
               part->SelectList().size() == q->SelectList().size() &&
               IsSimpleSelect(*part) && !part->IsGroupAll() &&
               (part == q || part->UnionAll().empty()) &&
               !HasWindowFunctions(*part) &&
               !StatementContainsVolatileFunction(*part) &&
               rg::all_of(part->Sources(),
                          [&](const auto& in) {
                            return IsBaseSource(in, ctes) && !in.sample &&
                                   !in.is_lateral;
                          }) &&
               rg::none_of(part->SelectList(), [](const auto& it) {
                 return ContainsAggregate(it.expression) ||
                        ContainsQuery(it.expression);
               });
      })) {
    return nullptr;
  }
  Vec<Schema> schemas(parent.Sources().size());
  for (size_t i = 0; i < parent.Sources().size(); ++i) {
    if (i == target) {
      continue;
    }
    const auto& other = parent.Sources()[i];
    if (!IsBaseSource(other, ctes) || other.sample) {
      return nullptr;
    }
    auto tbl = context.GetTable(other.table);
    if (!tbl.HasValue()) {
      return nullptr;
    }
    schemas[i] = QualifySchema(tbl.Value()->GetSchema(), SourceQual(other));
  }
  Vec<Column> projected;
  projected.reserve(q->SelectList().size());
  for (size_t i = 0; i < q->SelectList().size(); ++i) {
    const auto& item = q->SelectList()[i];
    if (!item.expression || IsStarExpr(item.expression)) {
      return nullptr;
    }
    projected.emplace_back(ProjectionName(item, i), VT::kNull);
  }
  schemas[target] = QualifySchema(Schema("", std::move(projected)), src.alias);
  const ExprVec where_terms = SplitConjuncts(parent.WhereClause());
  ExprVec preds = where_terms;
  for (const auto& item : parent.Sources()) {
    AppendMove(preds, SplitConjuncts(item.join_condition));
  }
  for (const auto& pred : preds) {
    if (!IsPlainColumnEq(pred)) {
      continue;
    }
    const auto& bin = pred->AsBinaryExpression();
    Expr key = bin.Left(), dim_key = bin.Right();
    if (!LocalColumnOffset(schemas[target], ColName(key))) {
      std::swap(key, dim_key);
    }
    const CN &kn = ColName(key), &dn = ColName(dim_key);
    const auto slot = LocalColumnOffset(schemas[target], kn);
    if (!slot || LocalColumnOffset(schemas[target], dn)) {
      continue;
    }
    size_t dim = schemas.size();
    Opt<size_t> dim_slot;
    bool ambig = false;
    for (size_t i = 0; i < schemas.size(); ++i) {
      if (i == target) {
        continue;
      }
      ambig |= LocalColumnOffset(schemas[i], kn).has_value();
      if (auto found = LocalColumnOffset(schemas[i], dn)) {
        ambig |= dim_slot.has_value();
        dim = i;
        dim_slot = found;
      }
    }
    if (ambig || !dim_slot ||
        !IsSignedInt64(schemas[dim].GetColumn(*dim_slot))) {
      continue;
    }
    ExprVec local;
    for (const auto& term : where_terms) {
      if (!IsNonThrowingScanComparison(term, schemas[dim])) {
        continue;
      }
      const auto touched = term->TouchedColumns();
      if (!touched.empty() && rg::all_of(touched, [&](const auto& cn) {
            return rg::count_if(schemas, [&](const Schema& s) {
                     return LocalColumnOffset(s, cn).has_value();
                   }) == 1;
          })) {
        local.push_back(term);
      }
    }
    if (local.empty()) {
      continue;
    }
    auto stats = context.GetStats(parent.Sources()[dim].table);
    const size_t srows = stats.HasValue() ? stats.Value()->Rows() : 0;
    const auto filter = CombineConjuncts(local);
    if (srows == 0 ||
        (srows > 100000 &&
         static_cast<double>(srows) *
                 stats.Value()->EstimateSelectivity(schemas[dim], filter) >
             4096)) {
      continue;
    }
    if (!rg::all_of(parts, [&](const Stmt* part) {
          const auto& expr = part->SelectList()[*slot].expression;
          if (!expr || expr->Type() != TT::kColumnValue) {
            return false;
          }
          size_t matches = 0;
          bool int_key = false;
          for (const auto& in : part->Sources()) {
            auto tbl = context.GetTable(in.table);
            if (!tbl.HasValue()) {
              continue;
            }
            const auto sc =
                QualifySchema(tbl.Value()->GetSchema(), SourceQual(in));
            if (const auto off = LocalColumnOffset(sc, ColName(expr))) {
              ++matches;
              int_key = IsSignedInt64(sc.GetColumn(*off));
            }
          }
          return matches == 1 && int_key;
        })) {
      continue;
    }
    auto dim_src = parent.Sources()[dim];
    dim_src.join_type = JT::kCross;
    dim_src.join_condition = nullptr;
    auto domain =
        std::make_shared<Stmt>(Vec<NE>{NE("key", dim_key)}, Vec<Str>{}, filter);
    domain->SetSources({dim_src});
    domain->SetLimit(4097);
    if (auto* rt = context.execution_runtime()) {
      rt->retained_statements.push_back(domain);
    }
    auto sel = ExecuteQuery(context, *domain, nullptr, ctes);
    if (!sel.HasValue() || sel.Value().TotalRows() > 4096 ||
        sel.Value().HasSpill()) {
      continue;
    }
    Opt<int64_t> lo, hi;
    for (const auto& row : sel.Value().InMemoryRows()) {
      if (!row[0].IsNull()) {
        const int64_t v = row[0].value.int_value;
        lo = lo ? std::min(*lo, v) : v;
        hi = hi ? std::max(*hi, v) : v;
      }
    }
    const auto restrict_part = [&](const Stmt& part) {
      auto res = std::make_shared<Stmt>(part);
      auto terms = SplitConjuncts(part.WhereClause());
      const auto& ik = part.SelectList()[*slot].expression;
      if (lo) {
        terms.push_back(BinaryExpressionExp(ik, BO::kGreaterThanEquals,
                                            ConstantValueExp(Value(*lo))));
        terms.push_back(BinaryExpressionExp(ik, BO::kLessThanEquals,
                                            ConstantValueExp(Value(*hi))));
      } else {
        terms.push_back(ConstantValueExp(Value(0)));
      }
      res->SetWhereClause(CombineConjuncts(terms));
      return res;
    };
    auto rewritten = restrict_part(*q);
    rewritten->ClearUnionAll();
    rewritten->SetSetOperationTree(nullptr);
    for (const auto& br : q->UnionAll()) {
      rewritten->AddSetOperation(SetOperationKind::kUnionAll,
                                 restrict_part(*br));
    }
    return rewritten;
  }
  return nullptr;
}

namespace {

void CollectColumnsRecursive(  // NOLINT(misc-no-recursion)
    const Expr& expr, std::unordered_set<CN>* cols) {
  if (!expr) {
    return;
  }
  if (expr->Type() == TT::kQueryExp) {
    const QueryExpression& q = expr->AsQueryExpression();
    CollectStatementColumns(*q.Query(), cols);
    CollectColumnsRecursive(q.Test(), cols);
    return;
  }
  cols->merge(expr->TouchedColumns());
  for (const Expr& child : ExpressionChildren(expr)) {
    CollectColumnsRecursive(child, cols);
  }
}

bool HasUniqueSchemaColumnNames(const Schema& schema) {
  std::unordered_set<Str> seen;
  seen.reserve(schema.ColumnCount());
  for (size_t c = 0; c < schema.ColumnCount(); ++c) {
    const CN& cn = schema.GetColumn(c).Name();
    if (!seen.insert(AsciiToLower(cn.schema) + "." + AsciiToLower(cn.name))
             .second) {
      return false;
    }
  }
  return true;
}

Status PruneRelationColumns(Relation* rel, const SlotVec& live) {
  if (rel == nullptr || live.size() >= rel->schema.ColumnCount()) {
    return Status::kSuccess;
  }
  if (!rel->HasVirtualNullRowsOnly()) {
    if (rel->HasSharedRowsOnly()) {
      RETURN_IF_FAIL(rel->EnsureRowsMaterialized());
    }
    const size_t nrows = rel->rows.size();
    const size_t nw = ParallelWorkerCount(nrows / 8192);
    // RequiredColumns is strictly ascending, so forward compaction is safe.
    RETURN_IF_FAIL(RunParallelTasks(nw, [&](size_t w) {
      const size_t end = nrows * (w + 1) / nw;
      for (size_t r = nrows * w / nw; r < end; ++r) {
        auto& vals = rel->rows[r].values_;
        for (size_t c = 0; c < live.size(); ++c) {
          if (c != live[c]) {
            vals[c] = std::move(vals[live[c]]);
          }
        }
        vals.resize(live.size());
      }
    }));
  }
  rel->schema = ProjectSchema(rel->schema, live);
  return Status::kSuccess;
}

bool SelectListOnlyCountsRows(const Stmt& stmt) {
  return !stmt.SelectList().empty() &&
         rg::all_of(stmt.SelectList(), [](const NE& it) {
           return it.expression && In(it.expression->Type(), TT::kAggregateExp,
                                      TT::kConstantValue);
         });
}

template <bool kSingle, typename Fn>
Status VisitNonNullIntKeys(const Relation& rel, std::span<const slot_t> cols,
                           Fn&& fn) {
  if (rel.HasVirtualNullRowsOnly()) {
    return Status::kSuccess;
  }
  const size_t nkeys = cols.size();
  size_t scanned = 0;
  Status st = Status::kSuccess;
  RETURN_IF_FAIL(rel.ForEachRow([&](const Row& row) -> bool {
    if ((++scanned & 4095U) == 0) {
      if (st = Transaction::CheckThreadStatementTimeout(); !st.ok()) {
        return false;
      }
    }
    if constexpr (kSingle) {
      const Value& v = row[cols[0]];
      return v.IsNull() || fn(v.value.int_value);
    } else {
      CompositeIntKey ck{};
      ck.count = static_cast<uint8_t>(nkeys);
      for (size_t k = 0; k < nkeys; ++k) {
        const Value& v = row[cols[k]];
        if (v.IsNull()) {
          return true;
        }
        ck.parts[k] = v.value.int_value;
      }
      return fn(ck);
    }
  }));
  RETURN_IF_FAIL(st);
  return Transaction::CheckThreadStatementTimeout();
}

bool CanPruneStmtColumns(const Stmt& stmt, const char* disable_env) {
  return !platform::EnvTruthy(disable_env) && !stmt.HasDistinctOn() &&
         !stmt.ForUpdate() && rg::all_of(stmt.Sources(), IsPlainSource);
}

bool CanPruneRelation(const Relation& r) {
  return !r.HasSpill() && r.using_columns == nullptr &&
         HasUniqueSchemaColumnNames(r.schema);
}

Status PruneColumnsForFuture(const Stmt& stmt, Vec<Src> rem_sources,
                             const Expr& rem_where, Relation* result) {
  Stmt future(stmt);
  future.SetSources(std::move(rem_sources));
  future.SetWhereClause(rem_where);
  SlotVec live = RequiredColumns(future, result->schema);
  if (live.empty() && result->schema.ColumnCount() > 0) {
    live.push_back(0);
  }
  return PruneRelationColumns(result, live);
}

StatusOr<OptRel> TryBuildCountOnlyInnerEquijoin(
    Txn& ctx, const Stmt& stmt, const Scope* outer, bool* where_fully_applied,
    const Vec<Relation>& rels, const Vec<PI>& preds,
    const Vec<ExprVec>& local_preds, const Vec<ExprVec>& post_exists_preds,
    ExprVec* join_residual, Clock::time_point planning_begin,
    double join_estimate_ms) {
  if (outer != nullptr || rels.size() != 2 || !*where_fully_applied ||
      rels[0].HasSpill() || rels[1].HasSpill() ||
      rels[0].using_columns != nullptr || rels[1].using_columns != nullptr ||
      stmt.Distinct() || stmt.HasDistinctOn() || stmt.ForUpdate() ||
      stmt.AsStruct() || stmt.WithTies() || stmt.IsGroupByAll() ||
      stmt.Qualify() != nullptr || StatementContainsVolatileFunction(stmt) ||
      !SelectListOnlyCountsRows(stmt)) {
    return OptRel{};
  }
  const Schema combined = rels[0].schema + rels[1].schema;
  Stmt non_where(stmt);
  non_where.SetSources({});
  non_where.SetWhereClause(nullptr);
  if (!RequiredColumns(non_where, combined, /*ignore_star=*/false).empty()) {
    return OptRel{};
  }
  std::unordered_set<const ExpressionBase*> applied;
  for (const ExprVec* list :
       {local_preds.data(), &local_preds[1], post_exists_preds.data(),
        &post_exists_preds[1]}) {
    for (const Expr& e : *list) {
      if (e) {
        applied.insert(e.get());
      }
    }
  }
  ExprVec join_preds;
  join_preds.reserve(preds.size());
  for (const PI& p : preds) {
    if (p.expression && applied.contains(p.expression.get())) {
      continue;
    }
    if (!p.resolved || p.contains_query || p.sources.size() != 2 ||
        !SafeToReduceEvaluationCountWithSchema(p.expression, combined)) {
      return OptRel{};
    }
    join_preds.push_back(p.expression);
  }
  if (join_preds.empty()) {
    return OptRel{};
  }
  const size_t bi = rels[0].TotalRows() <= rels[1].TotalRows() ? 0 : 1;
  const Relation &build = rels[bi], &probe = rels[1 - bi];
  const auto keys = EqualityKeys(build.schema, probe.schema, join_preds);
  if (keys.empty() ||
      !ResidualJoinPredicates(build.schema, probe.schema, join_preds).empty() ||
      HasMixedKeySignednessOrType(build, probe, keys)) {
    return OptRel{};
  }
  SlotVec bcols, pcols;
  bcols.reserve(keys.size());
  pcols.reserve(keys.size());
  bool all_int = keys.size() <= CompositeIntKey::kMaxParts;
  for (const EqualityKey& key : keys) {
    ASSIGN_OR_RETURN(bool, collated,
                     RequiresCollatedJoinComparison(build, probe, key));
    if (collated || key.null_safe || key.left_offset != 0 ||
        key.right_offset != 0 || key.left >= build.schema.ColumnCount() ||
        key.right >= probe.schema.ColumnCount()) {
      return OptRel{};
    }
    const Column &bc = build.schema.GetColumn(key.left),
                 &pc = probe.schema.GetColumn(key.right);
    if (bc.Type() == VT::kStruct || bc.Type() == VT::kArray ||
        pc.Type() == VT::kStruct || pc.Type() == VT::kArray) {
      return OptRel{};
    }
    all_int = all_int && SameSignedIntOrDate(bc, pc);
    bcols.push_back(static_cast<slot_t>(key.left));
    pcols.push_back(static_cast<slot_t>(key.right));
  }
  constexpr uint64_t kMaxFastCountRows = 10000000000ULL;
  uint64_t match_count = 0;
  bool bail = false;
  auto add_hit = [&](uint64_t hit) {
    if (match_count > kMaxFastCountRows - hit) {
      bail = true;
      return false;
    }
    match_count += hit;
    return true;
  };
  const size_t brows = build.TotalRows();
  if (all_int && keys.size() == 1) {
    FlatIntKeyMap<uint64_t> counts;
    QueryMemoryCharge charge;
    RETURN_IF_FAIL(VisitNonNullIntKeys<true>(build, bcols, [&](int64_t k) {
      bool ins = false;
      uint64_t* ptr = counts.TryEmplaceCharged(k, charge, &ins);
      if (ptr == nullptr) {
        bail = true;
        return false;
      }
      *ptr = ins ? 1ULL : (*ptr + 1ULL);
      return true;
    }));
    if (!bail && !counts.Empty()) {
      RETURN_IF_FAIL(VisitNonNullIntKeys<true>(probe, pcols, [&](int64_t k) {
        const uint64_t* hit = counts.Find(k);
        return hit == nullptr || add_hit(*hit);
      }));
    }
  } else if (all_int) {
    auto charge = TryReserveQueryMemory((brows * 80) + 256);
    if (!charge) {
      return OptRel{};
    }
    std::unordered_map<CompositeIntKey, uint64_t, CompositeIntKeyHash> counts;
    counts.reserve(std::max<size_t>(brows, 16));
    RETURN_IF_FAIL(VisitNonNullIntKeys<false>(build, bcols,
                                              [&](const CompositeIntKey& ck) {
                                                ++counts[ck];
                                                return true;
                                              }));
    if (!counts.empty()) {
      RETURN_IF_FAIL(VisitNonNullIntKeys<false>(
          probe, pcols, [&](const CompositeIntKey& ck) {
            const auto it = counts.find(ck);
            return it == counts.end() || add_hit(it->second);
          }));
    }
  } else {
    QueryMemoryCharge charge;
    if (brows > 262144 || !charge.TryAdd((brows * 16) + 256)) {
      return OptRel{};
    }
    std::unordered_map<Str, uint64_t> counts;
    counts.reserve(std::max<size_t>(brows, 16));
    RETURN_IF_FAIL(build.ForEachRow([&](const Row& row) -> bool {
      if (HasNullKey(row, bcols)) {
        return true;
      }
      auto [it, ins] = counts.emplace(EncodeJoinKey(row, bcols), 1ULL);
      if (!ins) {
        ++it->second;
      } else if (!charge.TryAdd(64 + it->first.size())) {
        bail = true;
        return false;
      }
      return true;
    }));
    RETURN_IF_FAIL(ctx.txn_.CheckThreadStatementTimeout());
    if (!bail && !counts.empty()) {
      RETURN_IF_FAIL(probe.ForEachRow([&](const Row& row) -> bool {
        if (HasNullKey(row, pcols)) {
          return true;
        }
        const auto it = counts.find(EncodeJoinKey(row, pcols));
        return it == counts.end() || add_hit(it->second);
      }));
      RETURN_IF_FAIL(ctx.txn_.CheckThreadStatementTimeout());
    }
  }
  if (bail) {
    return OptRel{};
  }
  Relation out(ctx.execution_runtime());
  out.schema = combined;
  if (match_count > 0) {
    out.SetVirtualNullRows(static_cast<size_t>(match_count));
  }
  ++out.hash_joins;
  ++out.in_memory_hash_joins;
  join_residual->clear();
  *where_fully_applied = true;
  RecordPlanningMs(ctx, planning_begin, join_estimate_ms);
  return OptRel(std::move(out));
}

StatusOr<Relation> BuildOrderedJoinInputImpl(
    Txn& ctx, const Stmt& stmt, const Scope* outer, const CteMap& ctes,
    bool* where_fully_applied, Vec<Relation>& rels,
    const Vec<bool>& base_sources, Vec<SlotVec>& projections) {
  const auto& srcs = stmt.Sources();
  const size_t n = rels.size();
  const bool no_reorder = platform::EnvTruthy("TINYLAMB_DISABLE_JOIN_REORDER");
  const Schema all_schema = ConcatRelationSchemas(rels);
  auto preds = AnalyzePredicates(stmt.WhereClause(), rels);
  const size_t where_count = preds.size();
  const auto placeable = [&](const PI& p) {
    return p.resolved && !p.contains_query &&
           SafeToReduceEvaluationCountWithSchema(p.expression, all_schema);
  };
  // Lift INNER ON predicates of the leading inner prefix; retain RIGHT/FULL
  // ONs.
  Vec<bool> lifted(n, false);
  size_t inner_end = 1;
  while (inner_end < srcs.size() && IsReorderableSource(srcs[inner_end])) {
    ++inner_end;
  }
  if (!no_reorder && inner_end > 2 &&
      !StatementContainsVolatileFunction(stmt) &&
      rg::all_of(srcs, [](const Src& s) {
        return s.join_type != JT::kRight && s.join_type != JT::kFull &&
               IsPlainSource(s);
      })) {
    Vec<PI> inner_preds;
    bool eligible = true;
    for (size_t i = 1; i < inner_end && eligible; ++i) {
      for (auto& p : AnalyzePredicates(srcs[i].join_condition, rels)) {
        if (!placeable(p) || p.sources.empty() ||
            !rg::all_of(p.sources, [&](size_t o) { return o < inner_end; })) {
          eligible = false;
          break;
        }
        inner_preds.push_back(std::move(p));
      }
    }
    if (eligible) {
      std::fill(lifted.begin() + 1,
                lifted.begin() + static_cast<ptrdiff_t>(inner_end), true);
      AppendMove(preds, std::move(inner_preds));
    }
  }
  for (const auto& s : srcs) {
    if (s.join_type == JT::kInner) {
      for (const auto& term : SplitConjuncts(s.join_condition)) {
        if (IsPlainColumnEq(term)) {
          AppendMove(preds, AnalyzePredicates(term, rels));
        }
      }
    }
  }
  AppendMove(preds, SynthesizeDisjunctEqualityPredicates(preds, rels));
  Vec<bool> placed(preds.size(), false);
  Vec<char> filter_safe(n, 1);
  Vec<size_t> last_null_ext(n, 0);
  for (size_t i = 1; i < srcs.size(); ++i) {
    const JT t = srcs[i].join_type;
    if (t == JT::kLeft || t == JT::kFull) {
      filter_safe[i] = 0;
      last_null_ext[i] = i;
    }
    if (t == JT::kRight || t == JT::kFull) {
      std::fill_n(filter_safe.begin(), i, 0);
      std::fill_n(last_null_ext.begin(), i, i);
    }
  }
  const auto all_where_placed = [&] {
    return std::all_of(placed.begin(),
                       placed.begin() + static_cast<ptrdiff_t>(where_count),
                       [](bool b) { return b; });
  };
  Vec<ExprVec> local(n);
  for (size_t p = 0; p < preds.size(); ++p) {
    const PI& pred = preds[p];
    if (placeable(pred) && pred.sources.size() == 1) {
      const size_t owner = *pred.sources.begin();
      if (filter_safe[owner] != 0 && !srcs[owner].sample.has_value()) {
        local[owner].push_back(pred.expression);
        placed[p] = true;
      }
    }
  }
  for (size_t i = 1; i < n; ++i) {
    if (srcs[i].join_type == JT::kLeft) {
      for (const Expr& pred : SplitConjuncts(srcs[i].join_condition)) {
        if (IsNonThrowingScanFilter(pred, rels[i].schema)) {
          local[i].push_back(pred);
        }
      }
    }
  }
  Vec<bool> loaded(n, false);
  const bool rel_filt_off =
      platform::EnvTruthy("TINYLAMB_DISABLE_RELATIVE_ORDERED_FILTERS");
  Vec<size_t> ord_rows(n, 0);
  size_t largest_scan = 0;
  for (size_t i = 0; i < n; ++i) {
    if (base_sources[i]) {
      if (const auto st = ctx.GetStats(srcs[i].table); st.HasValue()) {
        ord_rows[i] = st.Value()->Rows();
        largest_scan = std::max(largest_scan, ord_rows[i]);
      }
    }
  }
  Vec<Sp<QueryMemoryCharge>> filter_charges;
  const auto ordered_binding = [&](size_t i) {
    ScanRuntimeFilter binding;
    if (outer != nullptr || srcs[i].sample) {
      return binding;
    }
    const bool is_safe = filter_safe[i] != 0;
    const bool is_left =
        !is_safe && srcs[i].join_type == JT::kLeft && last_null_ext[i] == i &&
        srcs[i].using_columns.empty() && srcs[i].join_condition != nullptr;
    if (!is_safe && !is_left) {
      return binding;
    }
    const size_t max_rows = std::max<size_t>(
        4096,
        rel_filt_off ? 0 : (is_safe ? ord_rows[i] / 2 : (ord_rows[i] * 3) / 4));
    struct Cand {
      size_t other;
      slot_t lc;
      slot_t rc;
      size_t rows;
    };
    Vec<Cand> cands;
    const auto add_if_loaded = [&](size_t other, slot_t lc, slot_t rc) {
      const size_t rows = rels[other].TotalRows();
      if (other != i && loaded[other] && !rels[other].HasSpill() && rows > 0 &&
          rows <= max_rows) {
        cands.push_back({other, lc, rc, rows});
      }
    };
    if (is_safe) {
      ForEachBinaryEqOn(preds, i, [&](const PI& p, size_t other) {
        if (loaded[other] && filter_safe[other] != 0) {
          if (const auto k = MatchSignedEqKey(
                  rels[i].schema, rels[other].schema, p.expression)) {
            add_if_loaded(other, k->first, k->second);
          }
        }
      });
    } else {
      for (const Expr& conj : SplitConjuncts(srcs[i].join_condition)) {
        if (!IsPlainColumnEq(conj)) {
          continue;
        }
        const auto an = AnalyzePredicates(conj, rels);
        if (an.size() != 1 || !IsBinaryEqOn(an[0], i)) {
          continue;
        }
        const size_t other = OtherSource(an[0].sources, i);
        if (other >= i ||
            (filter_safe[other] == 0 && last_null_ext[other] != other)) {
          continue;
        }
        const auto k =
            MatchSignedEqKey(rels[i].schema, rels[other].schema, conj);
        if (!k) {
          continue;
        }
        add_if_loaded(other, k->first, k->second);
        if (filter_safe[other] == 0) {
          continue;
        }
        Vec<std::pair<size_t, slot_t>> q{{other, k->second}};
        std::set<std::pair<size_t, slot_t>> vis{{other, k->second}};
        for (size_t qi = 0; qi < q.size(); ++qi) {
          const auto [cr, cc] = q[qi];
          ForEachBinaryEqOn(preds, cr, [&](const PI& p, size_t pt) {
            if (pt == i || filter_safe[pt] == 0) {
              return;
            }
            const auto pk = MatchSignedEqKey(rels[cr].schema, rels[pt].schema,
                                             p.expression);
            if (pk && pk->first == cc && vis.insert({pt, pk->second}).second) {
              q.emplace_back(pt, pk->second);
              add_if_loaded(pt, k->first, pk->second);
            }
          });
        }
      }
    }
    rg::stable_sort(cands, {}, &Cand::rows);
    std::set<std::array<size_t, 3>> bound_edges;
    std::unordered_set<slot_t> bound_left;
    for (const auto& c : cands) {
      if (binding.enabled() && binding.extra.size() >= 7) {
        break;
      }
      const Column& left = rels[i].schema.GetColumn(c.lc);
      if ((is_left && bound_left.contains(c.lc)) ||
          !SameSignedIntOrDate(left, rels[c.other].schema.GetColumn(c.rc))) {
        continue;
      }
      const auto pcol = ProjectedSlot(projections[i], c.lc);
      if (!pcol || (!rel_filt_off &&
                    !bound_edges.insert({c.other, c.lc, c.rc}).second)) {
        continue;
      }
      Sp<QueryMemoryCharge> charge;
      if (c.rows > 4096) {
        const size_t tracked =
            std::min(c.rows, RuntimeFilterBuilder::kMaxJoinTrackedKeys);
        charge =
            TryReserveQueryMemory((tracked * (tracked > 1000000 ? 12 : 64)) +
                                  (RuntimeFilterGroup::kMaxDenseSpan / 8) + 8);
        if (!charge) {
          continue;
        }
      }
      RuntimeFilterBuilder builder(RuntimeFilterBuilder::kMaxJoinTrackedKeys);
      builder.Reserve(c.rows);
      if (!FeedIntRuntimeFilter(rels[c.other], c.rc, builder, false).ok()) {
        continue;
      }
      auto group = builder.Build(false);
      if (!group || group->empty()) {
        continue;
      }
      if (charge) {
        filter_charges.push_back(std::move(charge));
      }
      AppendScanFilter(
          binding,
          {.group = std::move(group), .column = *pcol, .type = left.Type()});
      if (is_left) {
        bound_left.insert(c.lc);
      }
    }
    return binding;
  };
  const auto load_base = [&](size_t i, const Scope* sc,
                             const ScanRuntimeFilter& b) -> Status {
    ASSIGN_OR_RETURN(Relation, r,
                     (LoadSource(ctx, srcs[i], sc, ctes, &projections[i],
                                 local[i].empty() ? nullptr : &local[i],
                                 b.enabled() ? &b : nullptr)));
    rels[i] = std::move(r);
    loaded[i] = true;
    return Status::kSuccess;
  };
  while (outer == nullptr) {
    size_t next = n, next_rows = kMaxSz;
    ScanRuntimeFilter next_binding;
    for (size_t i = 0; i < n; ++i) {
      const size_t r = ord_rows[i];
      if (loaded[i] || !base_sources[i] || filter_safe[i] == 0 ||
          srcs[i].sample || r == 0 || r >= next_rows ||
          (r > 100000 && (rel_filt_off || local[i].empty() || r > 500000 ||
                          r > largest_scan / 4)) ||
          !rg::all_of(local[i], [&](const auto& p) {
            return IsNonThrowingScanFilter(p, rels[i].schema);
          })) {
        continue;
      }
      auto b = ordered_binding(i);
      if (b.enabled() || !local[i].empty()) {
        next = i;
        next_rows = r;
        next_binding = std::move(b);
      }
    }
    if (next == n) {
      break;
    }
    RETURN_IF_FAIL(load_base(next, nullptr, next_binding));
  }
  for (size_t i = 0; i < n; ++i) {
    if (loaded[i]) {
      continue;
    }
    if (base_sources[i]) {
      RETURN_IF_FAIL(load_base(i, outer, ordered_binding(i)));
    } else if (!local[i].empty()) {
      RETURN_IF_FAIL(FilterRelation(ctx, &rels[i], local[i], outer, ctes));
    }
  }
  // Reorder maximal inner/cross runs greedily by connectivity, preserving
  // outer/USING/nested/lateral boundaries.
  Vec<size_t> visit_order;
  visit_order.reserve(n);
  {
    struct EqEdge {
      size_t a, b;
      slot_t ca, cb;
    };
    Vec<IdxSet> connectives, on_sources(n);
    Vec<EqEdge> eq_edges;
    auto add_eq = [&](const Expr& expr, const IdxSet& s) {
      if (s.size() != 2) {
        return;
      }
      const auto [s0, s1] = BothSources(s);
      if (const auto k =
              MatchSignedEqKey(rels[s0].schema, rels[s1].schema, expr)) {
        eq_edges.push_back({s0, s1, k->first, k->second});
      }
    };
    for (size_t i = 1; i < n; ++i) {
      const bool reord = IsReorderableSource(srcs[i]);
      for (const Expr& conj : SplitConjuncts(srcs[i].join_condition)) {
        if (!conj) {
          continue;
        }
        const auto an = AnalyzePredicates(conj, rels);
        if (an.size() != 1 || !an[0].resolved) {
          continue;
        }
        if (!lifted[i]) {
          on_sources[i].insert(an[0].sources.begin(), an[0].sources.end());
        }
        if (reord) {
          connectives.push_back(an[0].sources);
          add_eq(conj, an[0].sources);
        }
      }
    }
    for (size_t p = 0; p < preds.size(); ++p) {
      if (!placed[p] && placeable(preds[p]) && preds[p].sources.size() >= 2) {
        connectives.push_back(preds[p].sources);
        add_eq(preds[p].expression, preds[p].sources);
      }
    }
    const auto is_expansive = [&](size_t cand, const IdxSet& joined) -> bool {
      const size_t total = rels[cand].TotalRows();
      if (!loaded[cand] || rels[cand].HasSpill() || total <= 1 ||
          total > 65536) {
        return false;
      }
      Opt<slot_t> kc;
      for (const EqEdge& e : eq_edges) {
        const Opt<slot_t> hit =
            (e.a == cand && joined.contains(e.b))   ? std::optional(e.ca)
            : (e.b == cand && joined.contains(e.a)) ? std::optional(e.cb)
                                                    : nullopt;
        if (hit && kc && *kc != *hit) {
          return false;
        }
        if (hit) {
          kc = hit;
        }
      }
      if (!kc || rels[cand].schema.GetColumn(*kc).GetConstraint().IsUnique() ||
          !IsSignedIntOrDate(rels[cand].schema.GetColumn(*kc))) {
        return false;
      }
      constexpr size_t kMaxSample = 4096;
      Vec<int64_t> vals;
      vals.reserve(std::min(total, kMaxSample));
      const auto rows = rels[cand].InMemoryRows();
      for (const Row& r : rows.first(std::min(rows.size(), kMaxSample))) {
        if (!r[*kc].IsNull()) {
          vals.push_back(r[*kc].value.int_value);
        }
      }
      if (vals.size() <= 1) {
        return false;
      }
      const size_t nn = vals.size();
      rg::sort(vals);
      const auto dist =
          static_cast<size_t>(rg::unique(vals).begin() - vals.begin());
      return dist > 0 && nn > dist + (dist / 2);
    };
    for (size_t rb = 1; rb < n;) {
      if (no_reorder || !IsReorderableSource(srcs[rb])) {
        visit_order.push_back(rb++);
        continue;
      }
      size_t re = rb;
      while (re < n && IsReorderableSource(srcs[re])) {
        ++re;
      }
      IdxSet sim_joined;
      sim_joined.reserve(n);
      for (size_t i = 0; i < rb; ++i) {
        sim_joined.insert(i);
      }
      Vec<size_t> rem(re - rb);
      std::iota(rem.begin(), rem.end(), rb);
      for (bool first_pick = true; !rem.empty(); first_pick = false) {
        auto rank_of = [&](size_t c) {
          const bool b = IsSubsetWith(on_sources[c], sim_joined, c);
          const bool conn = b && rg::any_of(connectives, [&](const IdxSet& s) {
                              return s.size() >= 2 && s.contains(c) &&
                                     IsSubsetWith(s, sim_joined, c);
                            });
          const size_t r = rels[c].TotalRows();
          const size_t sc = (!first_pick && conn && is_expansive(c, sim_joined))
                                ? (1000000ULL + r)
                                : r;
          return std::tuple{!conn, !b, sc};
        };
        size_t next = rem.front();
        auto best_r = rank_of(next);
        for (size_t k = 1; k < rem.size(); ++k) {
          if (const auto cr = rank_of(rem[k]); cr < best_r) {
            best_r = cr;
            next = rem[k];
          }
        }
        if (std::get<1>(best_r)) {
          AppendMove(visit_order, std::move(rem));
          break;
        }
        visit_order.push_back(next);
        sim_joined.insert(next);
        std::erase(rem, next);
      }
      rb = re;
    }
  }
  Relation result = std::move(rels.front());
  IdxSet avail{0};
  const bool ord_prune_stmt =
      CanPruneStmtColumns(stmt, "TINYLAMB_DISABLE_ORDERED_COLUMN_PRUNE");
  for (const size_t i : visit_order) {
    avail.insert(i);
    Src step = srcs[i];
    if (lifted[i]) {
      step.join_condition.reset();
    }
    if (IsInnerOrCross(step.join_type) && step.using_columns.empty() &&
        !step.sample.has_value()) {
      ExprVec attached;
      const Schema step_schema = result.schema + rels[i].schema;
      for (size_t p = 0; p < preds.size(); ++p) {
        const PI& pred = preds[p];
        if (!placed[p] && placeable(pred) && pred.sources.size() >= 2 &&
            pred.sources.contains(i) && IsSubset(pred.sources, avail) &&
            rg::all_of(pred.sources,
                       [&](size_t u) { return filter_safe[u] != 0; }) &&
            IsNonThrowingScanFilter(pred.expression, step_schema)) {
          attached.push_back(pred.expression);
          placed[p] = true;
        }
      }
      if (!attached.empty()) {
        if (step.join_condition) {
          attached.push_back(step.join_condition);
        }
        step.join_condition = CombineConjuncts(attached);
        step.join_type = JT::kInner;
      }
    }
    ASSIGN_OR_RETURN(
        Relation, joined,
        (Join(ctx, std::move(result), std::move(rels[i]), step, outer, ctes)));
    result = std::move(joined);
    ExprVec post_join;
    for (size_t p = 0; p < where_count; ++p) {
      const auto& pred = preds[p];
      if (!placed[p] && placeable(pred) && !pred.sources.empty() &&
          IsSubset(pred.sources, avail) &&
          rg::all_of(pred.sources, [&](size_t u) {
            return avail.contains(last_null_ext[u]);
          })) {
        post_join.push_back(pred.expression);
        placed[p] = true;
      }
    }
    if (!post_join.empty()) {
      RETURN_IF_FAIL(FilterRelation(ctx, &result, post_join, outer, ctes));
    }
    if (ord_prune_stmt && avail.size() != n && CanPruneRelation(result)) {
      Vec<Src> rem_src;
      for (size_t r = 0; r < srcs.size(); ++r) {
        if (!avail.contains(r)) {
          rem_src.push_back(srcs[r]);
          if (lifted[r]) {
            rem_src.back().join_condition.reset();
          }
        }
      }
      ExprVec rem_preds;
      if (!all_where_placed() && stmt.WhereClause()) {
        rem_preds.push_back(stmt.WhereClause());
      }
      for (size_t p = 0; p < preds.size(); ++p) {
        if (!placed[p]) {
          rem_preds.push_back(preds[p].expression);
        }
      }
      RETURN_IF_FAIL(PruneColumnsForFuture(
          stmt, std::move(rem_src), CombineConjuncts(rem_preds), &result));
    }
  }
  *where_fully_applied = all_where_placed();
  return result;
}

StatusOr<OptRel> TryBuildLateralInput(Txn& ctx, const Stmt& stmt,
                                      const Scope* outer, const CteMap& ctes) {
  if (rg::none_of(stmt.Sources(), [](const Src& s) {
        if (s.is_lateral) {
          return true;
        }
        if (!s.unnest) {
          return false;
        }
        std::unordered_set<CN> touched;
        CollectColumnsRecursive(s.unnest, &touched);
        return !touched.empty();
      })) {
    return OptRel{};
  }
  Relation res(ctx.execution_runtime());
  bool first = true;
  for (const Src& s : stmt.Sources()) {
    if (s.unnest || s.is_lateral) {
      if (first) {
        res.schema = Schema("", Vec<Column>{});
        res.rows.emplace_back();
        res.peak_intermediate_rows = 1;
      }
      ASSIGN_OR_RETURN(Relation, exp,
                       LateralExpandRelation(ctx, s, res, outer, ctes));
      res = std::move(exp);
    } else {
      ASSIGN_OR_RETURN(Relation, rel, (LoadSource(ctx, s, outer, ctes)));
      if (!first) {
        ASSIGN_OR_RETURN(
            Relation, j,
            (Join(ctx, std::move(res), std::move(rel), s, outer, ctes)));
        rel = std::move(j);
      }
      res = std::move(rel);
    }
    first = false;
  }
  return OptRel(std::move(res));
}

StatusOr<OptRel> TryEarlyFilterCte(Txn& ctx, const Stmt& stmt, const Src& src,
                                   const RelationPtr& cte, const Scope* outer,
                                   const CteMap& ctes,
                                   bool ignore_projection_star) {
  if (cte->using_columns != nullptr) {
    return OptRel{};
  }
  const Str& qual = SourceQual(src);
  const Schema view = QualifySchema(cte->schema, qual);
  ExprVec early;
  for (const auto& pred : SplitConjuncts(stmt.WhereClause())) {
    const auto cols = pred->TouchedColumns();
    if (!cols.empty() &&
        rg::all_of(
            cols,
            [&](const CN& c) { return IdentifierEquals(c.schema, qual); }) &&
        IsNonThrowingScanComparison(pred, view)) {
      early.push_back(pred);
    }
  }
  const SlotVec kept = RequiredColumns(stmt, view, ignore_projection_star);
  bool copy_full = kept.size() == view.ColumnCount();
  for (size_t k = 0; k < kept.size() && copy_full; ++k) {
    copy_full = kept[k] == static_cast<slot_t>(k);
  }
  const bool vnull_fast =
      early.empty() && !cte->HasSpill() && cte->HasVirtualNullRowsOnly();
  if (!vnull_fast && early.empty() &&
      (cte->HasSpill() ||
       (kept.size() >= view.ColumnCount() &&
        (cte->HasSharedRowsOnly() || cte->rows.size() < 16384)))) {
    return OptRel{};
  }
  RETURN_IF_FAIL(cte->GetStatus());
  Relation out(ctx.execution_runtime());
  out.schema = ProjectSchema(view, kept);
  if (vnull_fast) {
    out.SetVirtualNullRows(cte->virtual_null_rows);
  } else {
    const FilterCompileEnv env{.context = &ctx,
                               .outer = outer,
                               .ctes = &ctes,
                               .input_rows = cte->TotalRows()};
    const auto filter = CompileScanFilter(early, view, &env);
    const auto append_proj = [&](Relation& dst, const Row& row) {
      if (copy_full) {
        dst.AddRow(row);
        return;
      }
      Vec<Value> vals;
      vals.reserve(kept.size());
      for (const slot_t c : kept) {
        vals.push_back(row[c]);
      }
      dst.AddRow(Row(std::move(vals)));
    };
    const bool no_filter = early.empty() && !filter.compile_decided_reject;
    const std::span<const Row> cte_rows = cte->InMemoryRows();
    const size_t nw = !cte->HasSpill() && !cte->HasVirtualNullRowsOnly() &&
                              !filter.needs_unsigned_tagging &&
                              filter.simple.size() == early.size()
                          ? ParallelWorkerCount(cte_rows.size() / 4096)
                          : 1;
    if (nw > 1) {
      Vec<ER> rts(nw);
      Vec<Relation> shards(nw);
      RETURN_IF_FAIL(RunParallelTasks(nw, [&](size_t w) {
        shards[w].set_runtime(&rts[w]);
        if (filter.compile_decided_reject) {
          return;
        }
        const size_t begin = cte_rows.size() * w / nw;
        const size_t end = cte_rows.size() * (w + 1) / nw;
        if (no_filter) {
          shards[w].rows.reserve(end - begin);
        }
        for (size_t r = begin; r < end; ++r) {
          if (no_filter || rg::all_of(filter.simple, [&](const auto& p) {
                return MatchSimpleCompare(cte_rows[r], p);
              })) {
            append_proj(shards[w], cte_rows[r]);
          }
        }
        shards[w].uniform_cell_types =
            cte->uniform_cell_types && !shards[w].HasSpill();
      }));
      if (out.runtime() != nullptr) {
        for (const auto& rt : rts) {
          out.runtime()->relation_spills += rt.relation_spills;
        }
      }
      RETURN_IF_FAIL(Relation::MergeShardsInto(shards, &out));
    } else {
      if (no_filter && !cte->HasSpill()) {
        out.rows.reserve(cte_rows.size());
      }
      Status err{Status::kSuccess};
      ColumnLookupCache lookup;
      RETURN_IF_FAIL(cte->ForEachRow([&](const Row& row) {
        if (err.ok() && MatchScanFilter(row, view, filter, outer, ctx, ctes,
                                        &err, &lookup)) {
          append_proj(out, row);
        }
      }));
      RETURN_IF_FAIL(err);
    }
    if (!cte->HasSpill() && cte->uniform_cell_types && !out.HasSpill()) {
      out.uniform_cell_types = true;
    }
  }
  RETURN_IF_FAIL(out.FinishSpill());
  RETURN_IF_FAIL(out.GetStatus());
  return OptRel(std::move(out));
}

Schema PromoteUniqueTableColumns(const Txn& ctx, const Table& table,
                                 Schema base) {
  if (ctx.txn_.HasAnyPageVersionChains()) {
    return base;
  }
  const uint64_t gen = table.LayoutGeneration();
  const page_id_t first_pid = table.FirstPageId();
  const bool clean_gen = gen != 0 && !table.RowsRewrittenInPlace() &&
                         (ctx.txn_.IsReadOnly() || ctx.txn_.WriteSetEmpty());
  const auto lst = table.GetLSTableStore();
  const bool valid_lst = lst != nullptr && lst->uncommitted_owner_txn == 0 &&
                         lst->layout_generation == gen &&
                         lst->first_pid == first_pid;
  const auto tlcs = table.GetBackingTlcsStore();
  const bool valid_tlcs =
      clean_gen && tlcs != nullptr && tlcs->LayoutGeneration() == gen &&
      tlcs->FirstPageId() == first_pid && tlcs->HasColumnSynopses();
  bool promoted = false;
  Vec<Column> cols;
  cols.reserve(base.ColumnCount());
  for (size_t ci = 0; ci < base.ColumnCount(); ++ci) {
    Column col = base.GetColumn(ci);
    if (col.GetConstraint().ctype == Constraint::kNothing &&
        ((valid_lst && ci < lst->column_is_unique_nonnull.size() &&
          lst->column_is_unique_nonnull[ci] != 0) ||
         (valid_tlcs && ci < tlcs->ColumnSynopses().size() &&
          tlcs->ColumnSynopses()[ci].is_unique_nonnull) ||
         (clean_gen && [&] {
           auto c = table.GetCachedLSTableColumn(static_cast<slot_t>(ci), gen);
           return c != nullptr && c->is_unique_nonnull;
         }()))) {
      col = Column(col.Name(), col.Type(), Constraint(Constraint::kPrimaryKey));
      promoted = true;
    }
    cols.push_back(std::move(col));
  }
  return promoted ? Schema(base.Name(), std::move(cols)) : base;
}

bool IsPrebuildableExistsTree(  // NOLINT(misc-no-recursion)
    Txn& ctx, const Expr& expr, const Schema& outer_schema, const CteMap& ctes,
    Vec<CN>* out_outer_cols) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TT::kBinaryExp) {
    const auto& bin = expr->AsBinaryExpression();
    return (bin.Op() == BO::kAnd || bin.Op() == BO::kOr) &&
           IsPrebuildableExistsTree(ctx, bin.Left(), outer_schema, ctes,
                                    out_outer_cols) &&
           IsPrebuildableExistsTree(ctx, bin.Right(), outer_schema, ctes,
                                    out_outer_cols);
  }
  if (expr->Type() != TT::kQueryExp) {
    return false;
  }
  const auto& q = expr->AsQueryExpression();
  if (!IsPlainExists(q)) {
    return false;
  }
  const Stmt& sub = *q.Query();
  if (sub.Sources().empty() || !IsSimpleSelect(sub) ||
      !sub.UnionAll().empty() || sub.GetSetOperationTree() ||
      !sub.OrderBy().empty() || sub.AsStruct() || sub.ForUpdate() ||
      sub.HasDistinctOn() || StatementContainsVolatileFunction(sub)) {
    return false;
  }
  Schema lschema;
  for (const auto& s : sub.Sources()) {
    if (s.query || s.unnest || s.sample || s.join_condition ||
        !IsInnerOrCross(s.join_type)) {
      return false;
    }
    Schema part;
    if (const auto it = ctes.find(s.table); it != ctes.end()) {
      if (it->second == nullptr) {
        return false;
      }
      part = QualifyIf(it->second->schema, SourceQual(s));
    } else {
      auto tbl = ctx.GetTable(s.table);
      auto st = ctx.GetStats(s.table);
      if (!tbl.HasValue() || !st.HasValue() || st.Value()->Rows() == 0) {
        return false;
      }
      part = QualifyIf(tbl.Value()->GetSchema(), SourceQual(s));
    }
    lschema = lschema.ColumnCount() == 0 ? std::move(part) : (lschema + part);
  }
  if (!rg::all_of(sub.SelectList(), [&](const NE& it) {
        const auto& e = it.expression;
        return e && (e->Type() == TT::kConstantValue ||
                     (e->Type() == TT::kColumnValue &&
                      (ColName(e).name == "*" ||
                       LocalColumnOffset(lschema, ColName(e)).has_value())));
      })) {
    return false;
  }
  Expr lk1, lk2, lw;
  CN ok1, ok2, ow;
  const bool allow_pair =
      sub.Sources().size() == 1 && ctes.contains(sub.Sources()[0].table);
  for (const auto& conj : SplitConjuncts(sub.WhereClause())) {
    if (!conj || ContainsQuery(conj) || ContainsParameterSlot(conj) ||
        ContainsVolatileCall(conj)) {
      return false;
    }
    if (conj->Type() == TT::kBinaryExp) {
      const auto& bin = conj->AsBinaryExpression();
      if ((bin.Op() == BO::kEquals || bin.Op() == BO::kNotEquals) &&
          bin.Left() && bin.Right() && bin.Left()->Type() == TT::kColumnValue &&
          bin.Right()->Type() == TT::kColumnValue) {
        const auto &ln = ColName(bin.Left()), &rn = ColName(bin.Right());
        const bool ll = LocalColumnOffset(lschema, ln).has_value();
        if (ll != LocalColumnOffset(lschema, rn).has_value()) {
          const bool neq = bin.Op() == BO::kNotEquals;
          Expr* dl = neq ? &lw : !lk1 ? &lk1 : allow_pair ? &lk2 : nullptr;
          CN* dc = neq ? &ow : !lk1 ? &ok1 : &ok2;
          if (dl == nullptr || *dl) {
            return false;
          }
          *dl = ll ? bin.Left() : bin.Right();
          *dc = ll ? rn : ln;
          continue;
        }
      }
    }
    if (!SafeToReduceEvaluationCountWithSchema(conj, lschema) ||
        !rg::all_of(conj->TouchedColumns(), [&](const CN& c) {
          return LocalColumnOffset(lschema, c).has_value();
        })) {
      return false;
    }
  }
  auto verify_corr = [&](const Expr& le, const CN& oc,
                         Opt<size_t> forbid = nullopt) -> Opt<size_t> {
    const auto probe = LocalColumnOffset(outer_schema, oc);
    const auto local = LocalColumnOffset(lschema, ColName(le));
    if (!probe || !local || local == forbid ||
        !SameSignedIntOrDate(lschema.GetColumn(*local),
                             outer_schema.GetColumn(*probe))) {
      return nullopt;
    }
    out_outer_cols->push_back(oc);
    return local;
  };
  const auto loc1 = lk1 ? verify_corr(lk1, ok1) : nullopt;
  return loc1.has_value() && (!lk2 || (!lw && verify_corr(lk2, ok2, loc1))) &&
         (!lw || verify_corr(lw, ow));
}

}  // namespace

StatusOr<Relation> BuildInput(Txn& context, const Stmt& statement,
                              const Scope* outer, const CteMap& ctes,
                              bool* where_fully_applied,
                              bool ignore_projection_star) {
  *where_fully_applied = false;
  const auto planning_begin = Clock::now();
  const auto& srcs = statement.Sources();
  const size_t nsrc = srcs.size();
  if (nsrc == 0) {
    Relation singleton;
    singleton.rows.emplace_back();
    singleton.peak_intermediate_rows = 1;
    return singleton;
  }
  ASSIGN_OR_RETURN(OptRel, lateral_rel,
                   TryBuildLateralInput(context, statement, outer, ctes));
  if (lateral_rel.has_value()) {
    return std::move(*lateral_rel);
  }
  Vec<Relation> relations(nsrc);
  Vec<bool> base_sources(nsrc, false);
  Vec<SlotVec> projections(nsrc);
  const bool pure_inner_join =
      nsrc >= 2 && rg::all_of(srcs, IsReorderableSource);
  for (size_t i = 0; i < nsrc; ++i) {
    const Src& src = srcs[i];
    base_sources[i] = IsBaseSource(src, ctes);
    if (!base_sources[i]) {
      const auto cte = ctes.find(src.table);
      if (pure_inner_join && outer == nullptr && !src.query && !src.unnest &&
          !src.sample && cte != ctes.end()) {
        ASSIGN_OR_RETURN(
            OptRel, early_cte,
            TryEarlyFilterCte(context, statement, src, cte->second, outer, ctes,
                              ignore_projection_star));
        if (early_cte.has_value()) {
          relations[i] = std::move(*early_cte);
          continue;
        }
      }
      const Stmt* derived = src.query.get();
      Src loading = src;
      if (pure_inner_join && outer == nullptr && derived != nullptr) {
        if (auto restricted = RestrictUnionInput(context, statement, i, ctes)) {
          loading.query = restricted;
          if (auto* rt = context.execution_runtime()) {
            rt->retained_statements.push_back(std::move(restricted));
          }
        }
      }
      ASSIGN_OR_RETURN(Relation, loaded_rel,
                       (LoadSource(context, loading, outer, ctes)));
      relations[i] = std::move(loaded_rel);
      if (derived != nullptr && derived->WhereClause() &&
          derived->WhereClause()->Type() == TT::kConstantValue &&
          !derived->WhereClause()->AsConstantValue().GetValue().Truthy() &&
          derived->GroupBy().empty() && !derived->Distinct() &&
          rg::none_of(derived->SelectList(), [](const NE& it) {
            return it.expression && ContainsAggregate(it.expression);
          })) {
        relations[i].ResetContents();
      }
      continue;
    }
    auto tbl = context.GetTable(src.table);
    if (!tbl.HasValue()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "table " + src.table + " not found");
    }
    relations[i].schema =
        QualifyIf(PromoteUniqueTableColumns(context, *tbl.Value(),
                                            tbl.Value()->GetSchema()),
                  SourceQual(src));
    projections[i] =
        RequiredColumns(statement, relations[i].schema, ignore_projection_star);
    const uint64_t col_rows = tbl.Value()->BackingColumnarRowCount();
    const auto* rt = context.execution_runtime();
    const bool indep_col = col_rows > 131072 &&
                           (rt == nullptr || rt->base_relation_arenas.empty());
    if (const SlotVec* shared =
            indep_col ? nullptr : ReusableProjection(context, src.table)) {
      SlotVec merged(projections[i]);
      merged.reserve(projections[i].size() + shared->size());
      for (const slot_t slot : *shared) {
        if (rg::find(merged, slot) == merged.end()) {
          merged.push_back(slot);
        }
      }
      if (col_rows <= 16384 || merged.size() <= projections[i].size() + 3) {
        rg::sort(merged);
        projections[i] = std::move(merged);
      }
    }
  }
  // Multi-alias tables share one projected cache entry: union required columns.
  {
    std::unordered_map<Str, std::set<slot_t>> col_union;
    Vec<size_t> reused;
    for (size_t i = 0; i < nsrc; ++i) {
      if (base_sources[i] && ReusesBaseRelation(context, srcs[i])) {
        col_union[srcs[i].table].insert(projections[i].begin(),
                                        projections[i].end());
        reused.push_back(i);
      }
    }
    for (size_t i : reused) {
      const auto& cols = col_union[srcs[i].table];
      projections[i].assign(cols.begin(), cols.end());
    }
  }
  bool all_outer_reducible = false;
  auto reduced_sources =
      ReduceOuterJoinsToInner(statement, relations, &all_outer_reducible);
  if (all_outer_reducible) {
    Stmt reduced(statement);
    reduced.SetSources(std::move(reduced_sources));
    return BuildInput(context, reduced, outer, ctes, where_fully_applied,
                      ignore_projection_star);
  }
  if (const auto nit = rg::find_if(srcs, &Src::from_nested_join);
      nit != srcs.end()) {
    const auto nested_begin = static_cast<size_t>(nit - srcs.begin());
    for (size_t i = 0; i < nsrc; ++i) {
      if (base_sources[i]) {
        ASSIGN_OR_RETURN(
            Relation, loaded_rel,
            (LoadSource(context, srcs[i], outer, ctes, &projections[i])));
        relations[i] = std::move(loaded_rel);
      }
    }
    auto join_range = [&](size_t begin, size_t end) -> StatusOr<Relation> {
      Relation acc = std::move(relations[begin]);
      for (size_t i = begin + 1; i < end; ++i) {
        ASSIGN_OR_RETURN(Relation, next_acc,
                         (Join(context, std::move(acc), std::move(relations[i]),
                               srcs[i], outer, ctes)));
        acc = std::move(next_acc);
      }
      return acc;
    };
    if (nested_begin == 0) {
      return join_range(0, nsrc);
    }
    ASSIGN_OR_RETURN(Relation, prefix, join_range(0, nested_begin));
    ASSIGN_OR_RETURN(Relation, nested, join_range(nested_begin, nsrc));
    return Join(context, std::move(prefix), std::move(nested),
                srcs[nested_begin], outer, ctes);
  }
  if (std::any_of(srcs.begin() + 1, srcs.end(), [](const Src& s) {
        return s.join_type == JT::kLeft || s.join_type == JT::kRight ||
               s.join_type == JT::kFull || s.unnest || !s.using_columns.empty();
      })) {
    return BuildOrderedJoinInputImpl(context, statement, outer, ctes,
                                     where_fully_applied, relations,
                                     base_sources, projections);
  }
  Schema empty_input_schema = ConcatRelationSchemas(relations);
  for (size_t i = 0; i < nsrc; ++i) {
    if (!base_sources[i] && relations[i].TotalRows() == 0) {
      for (size_t j = 1; j < nsrc; ++j) {
        RETURN_IF_FAIL(ValidateExpressionColumnsInScope(
            srcs[j].join_condition, empty_input_schema, outer));
      }
      Relation empty(context.execution_runtime());
      empty.schema = std::move(empty_input_schema);
      *where_fully_applied = true;
      if (auto* rt = context.execution_runtime()) {
        rt->empty_build_short_circuit = true;
      }
      return empty;
    }
  }
  ExprVec all_preds = SplitConjuncts(statement.WhereClause());
  std::unordered_set<const ExpressionBase*> from_joins;
  for (size_t i = 1; i < nsrc; ++i) {
    if (const Expr& cond = srcs[i].join_condition) {
      all_preds.push_back(cond);
      for (const Expr& c : SplitConjuncts(cond)) {
        if (c) {
          from_joins.insert(c.get());
        }
      }
    }
  }
  double join_estimate_ms = 0;
  ExprVec join_residual;
  auto mark_applied = [&join_residual](const Expr& expr) {
    if (expr) {
      std::erase_if(join_residual,
                    [&](const Expr& k) { return k.get() == expr.get(); });
    }
  };
  Vec<PI> predicates = AnalyzePredicates(
      all_preds.empty() ? Expr() : CombineConjuncts(all_preds), relations);
  AppendMove(predicates,
             SynthesizeDisjunctEqualityPredicates(predicates, relations));
  for (const PI& p : predicates) {
    if (!p.expression || !from_joins.contains(p.expression.get())) {
      continue;
    }
    if (!p.resolved) {
      RETURN_IF_FAIL(ValidateExpressionColumnsInScope(
          p.expression, empty_input_schema, outer));
    }
    join_residual.push_back(p.expression);
  }
  const auto where_predicates =
      AnalyzePredicates(statement.WhereClause(), relations);
  auto post_load_exists_owner = [&](const PI& p) -> Opt<size_t> {
    if (outer != nullptr || nsrc <= 1 || !p.resolved || p.sources.size() > 1 ||
        !p.contains_query ||
        ContainsOnlyUncorrelatedQueries(context, p.expression, ctes)) {
      return nullopt;
    }
    Opt<size_t> owner;
    for (size_t cand = 0; cand < nsrc; ++cand) {
      if (!p.sources.empty() && !p.sources.contains(cand)) {
        continue;
      }
      if (base_sources[cand]) {
        uint64_t est = 0;
        if (auto tbl = context.GetTable(srcs[cand].table);
            tbl.HasValue() && tbl.Value() != nullptr) {
          est = tbl.Value()->BackingColumnarRowCount();
        }
        if (auto st = context.GetStats(srcs[cand].table); st.HasValue()) {
          est = std::max<uint64_t>(est, st.Value()->Rows());
        }
        if (est > 250000) {
          continue;
        }
      }
      Vec<CN> outer_cols;
      if (!IsPrebuildableExistsTree(context, p.expression,
                                    relations[cand].schema, ctes,
                                    &outer_cols) ||
          outer_cols.empty() ||
          !ExpressionUsesOnlyRelation(context, p.expression,
                                      relations[cand].schema, ctes) ||
          rg::any_of(outer_cols, [&](const CN& c) {
            return ColumnExistsInOtherRelation(relations, cand, c);
          })) {
        continue;
      }
      if (owner) {
        return nullopt;
      }
      owner = cand;
    }
    return owner;
  };
  auto locally_evaluable = [&](const PI& p) {
    if (!p.resolved || p.sources.size() != 1) {
      return false;
    }
    if (!p.contains_query ||
        ContainsOnlyUncorrelatedQueries(context, p.expression, ctes)) {
      return true;
    }
    if (outer != nullptr || post_load_exists_owner(p)) {
      return false;
    }
    const size_t si = *p.sources.begin();
    if (nsrc > 1) {
      size_t est = base_sources[si] ? kMaxSz : relations[si].TotalRows();
      if (base_sources[si]) {
        if (auto st = context.GetStats(srcs[si].table); st.HasValue()) {
          est = st.Value()->Rows();
        }
      }
      if (est > 50000 ||
          !ExpressionUsesOnlyRelation(context, p.expression,
                                      relations[si].schema, ctes)) {
        return false;
      }
      std::unordered_set<CN> all_cols;
      CollectExpressionColumns(p.expression, &all_cols);
      return rg::none_of(all_cols, [&](const CN& c) {
        return c.name != "*" && ColumnExistsInOtherRelation(relations, si, c);
      });
    }
    if (!base_sources[si] || !p.expression) {
      return false;
    }
    Vec<CN> outer_cols;
    if (IsPrebuildableExistsTree(context, p.expression, relations[si].schema,
                                 ctes, &outer_cols) &&
        !outer_cols.empty() &&
        ExpressionUsesOnlyRelation(context, p.expression, relations[si].schema,
                                   ctes)) {
      return true;
    }
    if (p.expression->Type() != TT::kQueryExp) {
      return false;
    }
    const QueryExpression& q = p.expression->AsQueryExpression();
    return IsPlainExists(q) && q.Query()->Sources().size() == 1 &&
           IsBaseSource(q.Query()->Sources()[0], ctes) &&
           context.GetTable(srcs[si].table).HasValue() &&
           context.GetTable(q.Query()->Sources()[0].table).HasValue();
  };
  *where_fully_applied = rg::all_of(where_predicates, [&](const PI& p) {
    return locally_evaluable(p) || post_load_exists_owner(p).has_value() ||
           IsJoinPred(p);
  });
  Vec<ExprVec> local_predicates(nsrc), post_load_exists_predicates(nsrc);
  for (size_t i = 0; i < nsrc; ++i) {
    for (const PI& p : predicates) {
      if (p.sources.contains(i) && locally_evaluable(p)) {
        local_predicates[i].push_back(p.expression);
        mark_applied(p.expression);
      } else if (post_load_exists_owner(p) == i) {
        post_load_exists_predicates[i].push_back(p.expression);
        mark_applied(p.expression);
      } else if (IsJoinPred(p)) {
        if (Expr imp = NecessaryLocalDisjunction(p.expression, i, relations)) {
          local_predicates[i].push_back(std::move(imp));
        }
      }
    }
  }
  // Push uncorrelated `col IN (SELECT ...)` results as integer key filters.
  if (auto* rt = context.execution_runtime()) {
    for (const Expr& expr : SplitConjuncts(statement.WhereClause())) {
      if (!expr || expr->Type() != TT::kQueryExp) {
        continue;
      }
      const QueryExpression& q = expr->AsQueryExpression();
      if (q.Exists() || q.Negated() || !q.Test() ||
          q.Test()->Type() != TT::kColumnValue ||
          (q.Mode() != QuantifierMode::kIn &&
           (q.Mode() != QuantifierMode::kAny || q.Op() != BO::kEquals))) {
        continue;
      }
      rt->retained_statements.push_back(q.Query());
      const Relation* mem =
          ExecuteCachedUncorrelated(context, *q.Query(), ctes);
      if (mem == nullptr || mem->TotalRows() == 0) {
        continue;
      }
      Vec<int64_t> keys;
      keys.reserve(mem->TotalRows());
      VT mtype = VT::kNull;
      bool ok = true, saw_null = false, m_unsigned = false;
      RETURN_IF_FAIL(mem->ForEachRow([&](const Row& row) -> bool {
        if (row.values_.empty()) {
          return true;
        }
        const Value& v = row[0];
        if (v.IsNull()) {
          saw_null = true;
          return true;
        }
        if (!IsIntOrDate(v.type) ||
            (mtype != VT::kNull &&
             (mtype != v.type || m_unsigned != v.IsUnsigned()))) {
          ok = false;
          return false;
        }
        mtype = v.type;
        m_unsigned = v.IsUnsigned();
        keys.push_back(v.value.int_value);
        return true;
      }));
      if (!ok || keys.empty()) {
        continue;
      }
      RfPtr mf = RuntimeFilterBuilder::FromKeys(keys, 32768);
      if (!mf) {
        continue;
      }
      const bool exact_in = !saw_null && IsExactFilter(*mf);
      const size_t mkeys = mf->DistinctKeys();
      const CN& col_name = ColName(q.Test());
      for (size_t i = 0; i < nsrc; ++i) {
        const auto off = base_sources[i]
                             ? LocalColumnOffset(relations[i].schema, col_name)
                             : nullopt;
        if (!off) {
          continue;
        }
        const Column& col = relations[i].schema.GetColumn(*off);
        if (!IsSignedIntOrDate(col) || col.Type() != mtype) {
          continue;
        }
        auto& stored = rt->table_key_filters[TableKeyFilterKey(srcs[i])];
        if (stored.empty() || mkeys < stored.key_count) {
          AssignTableKeyFilter(stored, mf, mtype, mkeys,
                               static_cast<slot_t>(*off), statement);
          stored.source_expr = expr.get();
          stored.exact_in = exact_in && !m_unsigned;
        }
      }
    }
  }
  Vec<size_t> estimated_rows(relations.size(), kMaxSz);
  Vec<size_t> load_order(relations.size());
  std::iota(load_order.begin(), load_order.end(), 0);
  Vec<bool> loaded(relations.size(), false);
  for (size_t i = 0; i < relations.size(); ++i) {
    if (!base_sources[i]) {
      if (!local_predicates[i].empty()) {
        RETURN_IF_FAIL(FilterRelation(context, &relations[i],
                                      local_predicates[i], outer, ctes));
      }
      for (const Expr& ep : post_load_exists_predicates[i]) {
        RETURN_IF_FAIL(
            FilterRelation(context, &relations[i], {ep}, outer, ctes));
      }
      estimated_rows[i] = relations[i].TotalRows();
      loaded[i] = true;
      continue;
    }
    const Str& tname = statement.Sources()[i].table;
    if (auto st = context.GetStats(tname);
        st.HasValue() && st.Value()->Rows() > 0) {
      estimated_rows[i] = st.Value()->Rows();
    } else if (auto tbl = context.GetTable(tname); tbl.HasValue()) {
      if (const uint64_t bc = tbl.Value()->BackingColumnarRowCount(); bc > 0) {
        estimated_rows[i] = static_cast<size_t>(bc);
      } else if (const auto ls = tbl.Value()->GetLSTableStore();
                 ls != nullptr && ls->total_rows > 0) {
        estimated_rows[i] = static_cast<size_t>(ls->total_rows);
      } else if (const auto pls = tbl.Value()->GetProjectedLSTableStore();
                 pls != nullptr && pls->total_rows > 0) {
        estimated_rows[i] = static_cast<size_t>(pls->total_rows);
      }
    }
  }
  struct RelColKey {
    size_t rel{0};
    CN column;
    bool operator==(const RelColKey&) const = default;
  };
  struct RelColKeyHash {
    size_t operator()(const RelColKey& k) const noexcept {
      return (std::hash<size_t>{}(k.rel) * 0x9e3779b97f4a7c15ULL) ^
             std::hash<CN>{}(k.column);
    }
  };
  std::unordered_map<RelColKey, size_t, RelColKeyHash> key_class_node;
  UnionFind key_uf;
  const bool transitive_filter_disabled =
      platform::EnvTruthy("TINYLAMB_DISABLE_TRANSITIVE_KEY_FILTER");
  Vec<Vec<size_t>> filter_neighbours(nsrc);
  std::unordered_set<Str> known_pairs;
  for (const PI& p : predicates) {
    if (!IsBinaryEqPred(p)) {
      continue;
    }
    const auto [r0, r1] = BothSources(p.sources);
    const Schema& s0 = relations[r0].schema;
    const Schema& s1 = relations[r1].schema;
    if (!transitive_filter_disabled) {
      const auto& bin = p.expression->AsBinaryExpression();
      known_pairs.insert(
          EqualityPairKey(ColName(bin.Left()), ColName(bin.Right())));
      if (const auto m =
              MatchEqColumns(s0, s1, p.expression, EqMatchMode::kDisjoint)) {
        const Column& lc = s0.GetColumn(m->a_col);
        const Column& rc = s1.GetColumn(m->b_col);
        if (lc.Type() == rc.Type() && lc.IsUnsigned() == rc.IsUnsigned()) {
          key_uf.Unite(
              key_uf.Intern(key_class_node,
                            RelColKey{.rel = r0, .column = m->a_name}),
              key_uf.Intern(key_class_node,
                            RelColKey{.rel = r1, .column = m->b_name}));
        }
      }
    }
    if (const auto m =
            MatchEqColumns(s0, s1, p.expression, EqMatchMode::kPreferForward);
        m && SameIntOrDate(s0.GetColumn(m->a_col), s1.GetColumn(m->b_col))) {
      filter_neighbours[r0].push_back(r1);
      filter_neighbours[r1].push_back(r0);
    }
  }
  if (!transitive_filter_disabled && !key_class_node.empty()) {
    const bool synth = key_class_node.size() > 2;
    for (const auto& [ma, ida] : key_class_node) {
      const auto ca = LocalColumnOffset(relations[ma.rel].schema, ma.column);
      if (!ca) {
        continue;
      }
      const size_t rep = key_uf.Find(ida);
      for (const auto& [mb, idb] : key_class_node) {
        if (ma.rel >= mb.rel || key_uf.Find(idb) != rep) {
          continue;
        }
        const auto cb = LocalColumnOffset(relations[mb.rel].schema, mb.column);
        if (!cb || !SameIntOrDate(relations[ma.rel].schema.GetColumn(*ca),
                                  relations[mb.rel].schema.GetColumn(*cb))) {
          continue;
        }
        filter_neighbours[ma.rel].push_back(mb.rel);
        filter_neighbours[mb.rel].push_back(ma.rel);
        if (synth &&
            known_pairs.insert(EqualityPairKey(ma.column, mb.column)).second) {
          auto eq = BinaryExpressionExp(ColumnValueExp(ma.column), BO::kEquals,
                                        ColumnValueExp(mb.column));
          auto ae = AnalyzePredicates(eq, relations);
          if (ae.size() == 1 && IsBinaryEqPred(ae[0])) {
            predicates.push_back(std::move(ae[0]));
          }
        }
      }
    }
  }
  const auto is_derived_selective = [&](size_t i) {
    const auto& q = statement.Sources()[i].query;
    return !base_sources[i] && q != nullptr &&
           (q->WhereClause() != nullptr || !q->GroupBy().empty() ||
            q->Having() != nullptr || q->Distinct() || q->HasLimit());
  };
  const auto selective_source = [&](size_t i) {
    if (is_derived_selective(i)) {
      return true;
    }
    if (loaded[i] && estimated_rows[i] >= 100) {
      return relations[i].TotalRows() * 10 <= estimated_rows[i] * 8;
    }
    return !local_predicates[i].empty() ||
           !post_load_exists_predicates[i].empty() ||
           FindOwnedTableKeyFilter(context, statement.Sources()[i],
                                   statement) != nullptr;
  };
  Vec<uint8_t> selective(relations.size(), 0);
  Vec<uint8_t> small_domain_filtered(relations.size(), 0);
  Vec<double> small_domain_ratio(relations.size(), 1.0);
  const auto has_sel_nb = [&](size_t i) {
    return rg::any_of(filter_neighbours[i],
                      [&](size_t o) { return loaded[o] && selective[o] != 0; });
  };
  const auto effective_load_rows = [&](size_t i) -> double {
    double best_ratio = small_domain_ratio[i];
    for (size_t o : filter_neighbours[i]) {
      if (loaded[o] && selective[o] != 0 && estimated_rows[o] > 0) {
        best_ratio =
            std::min(best_ratio, static_cast<double>(relations[o].TotalRows()) /
                                     static_cast<double>(estimated_rows[o]));
      }
    }
    return static_cast<double>(estimated_rows[i]) * best_ratio;
  };
  const auto load_rank = [&](size_t i) {
    const bool sel_nb = has_sel_nb(i);
    const bool has_exists = !post_load_exists_predicates[i].empty();
    const bool awaits =
        (local_predicates[i].empty() || has_exists) &&
        rg::any_of(filter_neighbours[i], [&](size_t o) {
          return !loaded[o] &&
                 (!local_predicates[o].empty() ||
                  !post_load_exists_predicates[o].empty()) &&
                 estimated_rows[o] < estimated_rows[i] &&
                 (has_exists || !sel_nb || !has_sel_nb(o) ||
                  estimated_rows[o] < 5000000 ||
                  effective_load_rows(i) * 2.0 >= effective_load_rows(o));
        });
    if (((selective[i] != 0 && sel_nb) || small_domain_filtered[i] != 0) &&
        estimated_rows[i] <= 500000 && !awaits) {
      return -1;
    }
    return (selective[i] != 0 || sel_nb) ? (awaits ? 1 : 0) : 2;
  };
  Vec<Vec<std::pair<slot_t, size_t>>> exact_filtered_by(nsrc);
  struct CachedDriverFilter {
    RfPtr filter;  // non-null iff valid
    bool saw_null{false};
    bool exact{false};
  };
  std::unordered_map<uint64_t, CachedDriverFilter> driver_filter_cache;
  const auto get_driver_filter = [&](size_t drel,
                                     slot_t dcol) -> const CachedDriverFilter& {
    auto [it, inserted] = driver_filter_cache.try_emplace(PackKey(drel, dcol));
    CachedDriverFilter& entry = it->second;
    if (!inserted) {
      return entry;
    }
    JoinDriverFilterBuilder builder;
    if (builder.Reserve(relations[drel].TotalRows()) &&
        relations[drel].FinishSpill().ok() &&
        FeedIntRuntimeFilter(relations[drel], dcol, builder, true).ok()) {
      if (RfPtr f = builder.Finish();
          f && !f->empty() && !f->Has(RuntimeFilterKind::kRejectAll)) {
        const bool sn = builder.saw_null();
        const bool ex = !sn && IsExactFilter(*f);
        entry = {.filter = std::move(f), .saw_null = sn, .exact = ex};
      }
    }
    return entry;
  };
  const bool selects_star = rg::any_of(statement.SelectList(), [](const NE& p) {
    return IsStarExpr(p.expression);
  });
  const bool plain_inner_sources =
      rg::all_of(statement.Sources(), [](const Src& s) {
        return IsInnerOrCross(s.join_type) && s.join_condition == nullptr &&
               !s.sample.has_value();
      });
  std::set<std::pair<size_t, size_t>> pushed_small_domain_edges;
  const auto propagate_small_domain = [&](size_t src_idx) {
    const Relation& src_rel = relations[src_idx];
    if (outer != nullptr || !plain_inner_sources || src_rel.TotalRows() == 0 ||
        src_rel.TotalRows() > 128 || src_rel.HasSpill()) {
      return;
    }
    ForEachBinaryEqOn(predicates, src_idx, [&](const PI& pred, size_t other) {
      if (loaded[other] || !base_sources[other]) {
        return;
      }
      const auto m =
          MatchEqColumns(src_rel.schema, relations[other].schema,
                         pred.expression, EqMatchMode::kEitherExclusive);
      if (!m || pushed_small_domain_edges.contains({other, m->b_col})) {
        return;
      }
      const Column& own_c = src_rel.schema.GetColumn(m->a_col);
      const Column& other_c = relations[other].schema.GetColumn(m->b_col);
      const VT vt = own_c.Type();
      if (own_c.IsInterval() || other_c.IsInterval() || vt != other_c.Type() ||
          own_c.IsUnsigned() != other_c.IsUnsigned() ||
          (!In(vt, VT::kVarChar, VT::kDouble) &&
           (!own_c.IsUnsigned() || !IsIntOrDate(vt)))) {
        return;
      }
      ExprVec in_items;
      std::unordered_set<Str> seen_str;
      std::unordered_set<uint64_t> seen_bits;
      bool valid = true;
      auto push_val = [&](const Value& val) {
        if (in_items.size() >= 32) {
          valid = false;
          return false;
        }
        in_items.push_back(ConstantValueExp(val));
        return true;
      };
      const Status iter_st = src_rel.ForEachRow([&](const Row& row) -> bool {
        const Value& v = row[m->a_col];
        if (v.IsNull()) {
          return true;
        }
        if (vt == VT::kVarChar) {
          if (v.Collation() != 0) {
            valid = false;
            return false;
          }
          return !seen_str.emplace(v.value.varchar_value).second ||
                 push_val(Value(Str(v.value.varchar_value)));
        }
        if (vt == VT::kDouble) {
          const double d =
              v.value.double_value == 0.0 ? 0.0 : v.value.double_value;
          return std::isnan(d) ||
                 !seen_bits.insert(std::bit_cast<uint64_t>(d)).second ||
                 push_val(Value(d));
        }
        if (!seen_bits.insert(static_cast<uint64_t>(v.value.int_value))
                 .second) {
          return true;
        }
        Value c = vt == VT::kDate ? Value::DateFromDays(v.value.int_value)
                                  : Value(v.value.int_value);
        c.SetUnsigned();
        return push_val(c);
      });
      if (!iter_st.ok() || !valid || in_items.empty()) {
        return;
      }
      const auto& bin = pred.expression->AsBinaryExpression();
      const Expr& other_expr = m->forward ? bin.Right() : bin.Left();
      if (!IsNonThrowingScanComparison(
              BinaryExpressionExp(other_expr, BO::kEquals, in_items.front()),
              relations[other].schema)) {
        return;
      }
      pushed_small_domain_edges.emplace(other, m->b_col);
      local_predicates[other].push_back(InExpressionExp(other_expr, in_items));
      small_domain_filtered[other] = 1;
      const double est_other =
          std::max<double>(1.0, static_cast<double>(estimated_rows[other]));
      const double ratio = std::clamp(
          static_cast<double>(in_items.size()) / est_other, 0.001, 0.1);
      small_domain_ratio[other] = std::min(small_domain_ratio[other], ratio);
    });
  };
  for (size_t position = 0; position < load_order.size(); ++position) {
    for (size_t i = 0; i < selective.size(); ++i) {
      selective[i] = static_cast<uint8_t>(selective_source(i));
    }
    auto best = load_order.begin() + static_cast<std::ptrdiff_t>(position);
    for (auto cand = std::next(best); cand != load_order.end(); ++cand) {
      const int r = load_rank(*cand), br = load_rank(*best);
      if (r < br) {
        best = cand;
      } else if (r == br) {
        const double ce = effective_load_rows(*cand);
        const double be = effective_load_rows(*best);
        if (ce + 1e-6 < be || (std::abs(ce - be) <= 1e-6 &&
                               std::tie(estimated_rows[*cand], *cand) <
                                   std::tie(estimated_rows[*best], *best))) {
          best = cand;
        }
      }
    }
    std::iter_swap(load_order.begin() + static_cast<std::ptrdiff_t>(position),
                   best);
    const size_t idx = load_order[position];
    if (!base_sources[idx]) {
      loaded[idx] = true;
      propagate_small_domain(idx);
      continue;
    }
    const Src& idx_src = statement.Sources()[idx];
    const SlotVec& proj = projections[idx];
    const size_t est_idx = estimated_rows[idx];
    auto target_stats = context.GetStats(idx_src.table);
    struct DriverFilter {
      RfPtr filter;
      VT type{VT::kNull};
      slot_t pcol{0};
      size_t rows{kMaxSz};
      double cov{1.0};
      size_t rel{kMaxSz};
      bool exact{false};
      bool selective{false};
    };
    DriverFilter best_df;
    Vec<DriverFilter> col_filters;
    const auto better_cov = [](double c, size_t r, double bc, size_t br) {
      return c < bc - 1e-9 || (c <= bc + 1e-9 && r < br);
    };
    const auto record_secondary = [&](const DriverFilter& cand) {
      if (!cand.selective || cand.cov > 0.50) {
        return;
      }
      for (DriverFilter& sf : col_filters) {
        if (sf.pcol == cand.pcol) {
          if (better_cov(cand.cov, cand.rows, sf.cov, sf.rows)) {
            sf = cand;
          }
          return;
        }
      }
      col_filters.push_back(cand);
    };
    const auto consider_driver = [&](size_t drel, slot_t dcol, slot_t idx_col,
                                     bool is_trans) {
      const size_t drows = relations[drel].TotalRows();
      const bool has_local_or_tkf =
          !local_predicates[drel].empty() ||
          FindOwnedTableKeyFilter(context, srcs[drel], statement, false) !=
              nullptr;
      const bool ratio_ok = drows * 10 <= estimated_rows[drel] * 8;
      const bool dsel = is_derived_selective(drel) ||
                        (estimated_rows[drel] >= 100 && ratio_ok) ||
                        (has_local_or_tkf &&
                         (is_trans || estimated_rows[drel] < 100 || ratio_ok));
      if ((!is_trans && best_df.filter && best_df.selective && !dsel) ||
          (!dsel &&
           (drows > 250000 || (est_idx < kMaxSz && drows * 4 > est_idx))) ||
          (drows > 100000 && est_idx < kMaxSz && drows * 2 > est_idx)) {
        return;
      }
      const Column& ic = relations[idx].schema.GetColumn(idx_col);
      const Column& dc = relations[drel].schema.GetColumn(dcol);
      const auto pcol =
          SameIntOrDate(ic, dc) ? ProjectedSlot(proj, idx_col) : nullopt;
      if (!pcol || (IsPk(ic) && est_idx <= 100000 && drows >= est_idx * 2) ||
          (best_df.filter && best_df.pcol == *pcol && best_df.selective &&
           best_df.exact && drows >= best_df.rows)) {
        return;
      }
      const size_t cd =
          target_stats.HasValue() && idx_col < target_stats.Value()->Columns()
              ? target_stats.Value()->Column(idx_col).Distinct()
              : 0;
      if (!is_trans) {
        const auto& efb = exact_filtered_by[drel];
        if ((dsel && rg::any_of(efb,
                                [&](const auto& e) {
                                  return e.first == dcol && loaded[e.second] &&
                                         selective[e.second] != 0U &&
                                         relations[e.second].TotalRows() <
                                             drows;
                                })) ||
            (best_df.filter && best_df.selective && best_df.cov <= 0.25 &&
             local_predicates[drel].empty() && !IsPk(dc) && cd > 0 &&
             drows >= cd * 2 && rg::none_of(efb, [&](const auto& e) {
               return e.first == dcol;
             }))) {
          return;
        }
      }
      const CachedDriverFilter& built = get_driver_filter(drel, dcol);
      if (!built.filter) {
        return;
      }
      const size_t dk = built.filter->DistinctKeys();
      double cov = 1.0;
      if (built.filter->Hi() >= built.filter->Lo()) {
        double dom = static_cast<double>(built.filter->Hi()) -
                     static_cast<double>(built.filter->Lo()) + 1.0;
        if (!is_trans && dsel && IsPk(dc) && estimated_rows[drel] >= dk &&
            estimated_rows[drel] > 0) {
          dom = static_cast<double>(estimated_rows[drel]);
        } else if (dsel && cd >= dk && cd > 0) {
          dom = static_cast<double>(cd);
        }
        cov = std::min(1.0, static_cast<double>(dk) / std::max(1.0, dom));
      }
      if (!dsel && !built.saw_null && dk >= drows && drows >= 1000 &&
          !built.filter->Has(RuntimeFilterKind::kMinMax)) {
        return;
      }
      DriverFilter cand{.filter = built.filter,
                        .type = ic.Type(),
                        .pcol = *pcol,
                        .rows = drows,
                        .cov = cov,
                        .rel = drel,
                        .exact = built.exact,
                        .selective = dsel};
      record_secondary(cand);
      if (!best_df.filter || (dsel && !best_df.selective) ||
          (dsel == best_df.selective &&
           better_cov(cov, drows, best_df.cov, best_df.rows))) {
        best_df = std::move(cand);
      }
    };
    ForEachBinaryEqOn(predicates, idx, [&](const PI& pred, size_t other) {
      if (loaded[other]) {
        if (const auto m =
                MatchEqColumns(relations[idx].schema, relations[other].schema,
                               pred.expression, EqMatchMode::kPreferForward)) {
          consider_driver(other, m->b_col, m->a_col, false);
        }
      }
    });
    if (!transitive_filter_disabled) {
      ForEachBinaryEqOn(predicates, idx, [&](const PI& pred, size_t other) {
        const auto m =
            MatchEqColumns(relations[idx].schema, relations[other].schema,
                           pred.expression, EqMatchMode::kDisjoint);
        const auto nit = m && !m->b_name.Empty()
                             ? key_class_node.find({other, m->b_name})
                             : key_class_node.end();
        if (nit == key_class_node.end()) {
          return;
        }
        const size_t rep = key_uf.Find(nit->second);
        for (const auto& [mem, mid] : key_class_node) {
          if (mem.rel != idx && mem.rel != other && loaded[mem.rel] &&
              key_uf.Find(mid) == rep) {
            if (const auto mc =
                    LocalColumnOffset(relations[mem.rel].schema, mem.column)) {
              consider_driver(mem.rel, static_cast<slot_t>(*mc), m->a_col,
                              true);
            }
          }
        }
      });
    }
    const ExpressionBase* exact_in_source_expr = nullptr;
    RfPtr exact_in_filter;
    const TableKeyFilter* stored_tkf =
        FindOwnedTableKeyFilter(context, idx_src, statement);
    if (stored_tkf != nullptr) {
      if (stored_tkf->exact_in && stored_tkf->source_expr != nullptr) {
        exact_in_source_expr = stored_tkf->source_expr;
        exact_in_filter = stored_tkf->filter;
      }
      const auto spcol = ProjectedSlot(proj, stored_tkf->column);
      if (spcol && stored_tkf->column < relations[idx].schema.ColumnCount() &&
          relations[idx].schema.GetColumn(stored_tkf->column).Type() ==
              stored_tkf->type) {
        const auto est_cov = [&](const RuntimeFilterGroup& f, slot_t col,
                                 VT type) {
          if (!target_stats.HasValue() || target_stats.Value()->Rows() == 0 ||
              col >= target_stats.Value()->Columns()) {
            return 1.0;
          }
          const auto& cs = target_stats.Value()->Column(col);
          if (const auto* exact = f.ExactKeys();
              exact && !relations[idx].schema.GetColumn(col).IsUnsigned()) {
            double matches = 0;
            for (int64_t key : *exact) {
              if (!f.Reject(key)) {
                Value val(key);
                val.type = type;
                matches += cs.EstimateEqual(val);
              }
            }
            return std::clamp(
                matches / static_cast<double>(target_stats.Value()->Rows()),
                0.0, 1.0);
          }
          return std::min(
              1.0, static_cast<double>(f.DistinctKeys()) /
                       std::max(1.0, static_cast<double>(cs.Distinct())));
        };
        const double scov =
            est_cov(*stored_tkf->filter, stored_tkf->column, stored_tkf->type);
        record_secondary({.filter = stored_tkf->filter,
                          .type = stored_tkf->type,
                          .pcol = *spcol,
                          .rows = stored_tkf->key_count,
                          .cov = scov,
                          .selective = true});
        if (!best_df.filter ||
            scov < est_cov(*best_df.filter, proj[best_df.pcol], best_df.type)) {
          best_df.filter = stored_tkf->filter;
          best_df.type = stored_tkf->type;
          best_df.pcol = *spcol;
          best_df.exact = stored_tkf->exact_in;
          best_df.rel = kMaxSz;
        }
      }
    }
    ScanRuntimeFilter binding;
    const bool direct_base_scan = !idx_src.sample.has_value();
    auto* rt = context.execution_runtime();
    if (best_df.filter && rt != nullptr) {
      ++rt->key_filter_scans;
      rt->key_filter_keys += best_df.filter->DistinctKeys();
      rt->key_filter_minmax +=
          best_df.filter->Has(RuntimeFilterKind::kMinMax) ? 1 : 0;
      rt->key_filter_bloom +=
          best_df.filter->Has(RuntimeFilterKind::kBloom) ? 1 : 0;
      rt->key_filter_bytes += best_df.filter->MemoryBytes();
      auto& dst = rt->table_key_filters[TableKeyFilterKey(idx_src)];
      AssignTableKeyFilter(dst, best_df.filter, best_df.type,
                           best_df.filter->DistinctKeys(), proj[best_df.pcol],
                           statement);
      if (best_df.filter != exact_in_filter) {
        dst.source_expr = nullptr;
        dst.exact_in = false;
      }
      binding = {.group = best_df.filter,
                 .column = best_df.pcol,
                 .type = best_df.type};
      auto note_exact = [&](const DriverFilter& df) {
        if (direct_base_scan && df.exact && df.rel < relations.size()) {
          exact_filtered_by[idx].emplace_back(df.pcol, df.rel);
        }
      };
      note_exact(best_df);
      for (const DriverFilter& sf : col_filters) {
        if (sf.filter != best_df.filter && sf.filter && !sf.filter->empty()) {
          binding.extra.push_back(
              {.group = sf.filter, .column = sf.pcol, .type = sf.type});
          note_exact(sf);
        }
      }
    } else if (stored_tkf != nullptr) {
      if (const auto sp = ProjectedSlot(proj, stored_tkf->column)) {
        binding = {.group = stored_tkf->filter,
                   .column = *sp,
                   .type = stored_tkf->type};
      }
    }
    const ExprVec* load_preds = &local_predicates[idx];
    ExprVec filtered_local_preds;
    if (direct_base_scan && exact_in_source_expr != nullptr &&
        exact_in_filter != nullptr && exact_in_filter->has_dense_bits() &&
        exact_in_filter->DistinctKeys() >= 4096 &&
        (binding.group == exact_in_filter ||
         rg::any_of(binding.extra, [&](const ScanRuntimeFilter& ext) {
           return ext.group == exact_in_filter;
         }))) {
      filtered_local_preds.reserve(local_predicates[idx].size());
      for (const Expr& lp : local_predicates[idx]) {
        if (lp.get() != exact_in_source_expr) {
          filtered_local_preds.push_back(lp);
        }
      }
      load_preds = &filtered_local_preds;
    }
    ASSIGN_OR_RETURN(Relation, loaded_rel,
                     (LoadSource(context, idx_src, outer, ctes, &proj,
                                 load_preds, &binding)));
    relations[idx] = std::move(loaded_rel);
    loaded[idx] = true;
    RETURN_IF_FAIL(relations[idx].GetStatus());
    if (!post_load_exists_predicates[idx].empty() &&
        relations[idx].TotalRows() > 0) {
      ExprVec ordered_exists = post_load_exists_predicates[idx];
      rg::stable_sort(ordered_exists, {}, [](const Expr& e) {
        return !e || e->Type() != TT::kQueryExp;
      });
      for (const Expr& ep : ordered_exists) {
        RETURN_IF_FAIL(
            FilterRelation(context, &relations[idx], {ep}, outer, ctes));
        if (relations[idx].TotalRows() == 0) {
          break;
        }
      }
      RETURN_IF_FAIL(relations[idx].GetStatus());
    }
    if (relations[idx].TotalRows() == 0) {
      Relation empty(rt);
      empty.schema = std::move(empty_input_schema);
      *where_fully_applied = true;
      if (rt != nullptr) {
        rt->empty_build_short_circuit = true;
        rt->planning_ms += ElapsedMs(planning_begin);
      }
      return empty;
    }
    if (direct_base_scan && load_preds->empty() &&
        post_load_exists_predicates[idx].empty() && binding.group != nullptr &&
        binding.extra.empty() &&
        binding.column < relations[idx].schema.ColumnCount()) {
      const Column& bc = relations[idx].schema.GetColumn(binding.column);
      if (IsPk(bc) && !bc.IsUnsigned() &&
          relations[idx].TotalRows() == binding.group->DistinctKeys() &&
          IsExactFilter(*binding.group)) {
        driver_filter_cache[PackKey(idx, binding.column)] = {
            .filter = binding.group, .saw_null = false, .exact = true};
      }
    }
    propagate_small_domain(idx);
  }
  {
    ASSIGN_OR_RETURN(
        OptRel, count_only,
        (TryBuildCountOnlyInnerEquijoin(
            context, statement, outer, where_fully_applied, relations,
            predicates, local_predicates, post_load_exists_predicates,
            &join_residual, planning_begin, join_estimate_ms)));
    if (count_only.has_value()) {
      return std::move(*count_only);
    }
  }
  // Pick the best starting table using greedy join simulation.
  const bool legacy_planner = platform::EnvTruthy("TINYLAMB_LEGACY_PLANNER");
  std::unordered_map<const Relation*, Vec<JoinKeyFrequencyMaps>>
      frequency_cache;
  std::unordered_map<uint64_t, size_t> sim_pair_cache;
  const auto estimate_sim_pair = [&](size_t u, size_t v) -> Opt<size_t> {
    if (legacy_planner || relations.size() > 16 || relations[u].HasSpill() ||
        relations[v].HasSpill()) {
      return nullopt;
    }
    const auto [lo, hi] = std::minmax(u, v);
    const uint64_t key = PackKey(lo, hi);
    if (const auto it = sim_pair_cache.find(key); it != sim_pair_cache.end()) {
      return it->second;
    }
    ExprVec pair_preds;
    for (const PI& p : predicates) {
      if (p.resolved && !p.contains_query && p.sources.size() == 2 &&
          p.sources.contains(lo) && p.sources.contains(hi) &&
          IsColumnEqualityPredicate(p.expression)) {
        pair_preds.push_back(p.expression);
      }
    }
    if (pair_preds.empty()) {
      return nullopt;
    }
    const size_t est = EstimateJoinRowsCached(relations[lo], relations[hi],
                                              pair_preds, &frequency_cache);
    sim_pair_cache.emplace(key, est);
    return est;
  };
  using JoinRank = std::tuple<bool, bool, size_t, size_t>;
  size_t first = 0;
  std::tuple<size_t, size_t, size_t> best_sim{kMaxSz, kMaxSz, kMaxSz};
  for (size_t start = 0; start < relations.size(); ++start) {
    size_t sim_cur = relations[start].TotalRows();
    size_t sim_peak = sim_cur, sim_total = 0;
    IdxSet sim_joined{start}, sim_rem = AllExcept(nsrc, start);
    while (!sim_rem.empty()) {
      size_t sim_next = *sim_rem.begin();
      JoinRank best_r{true, true, kMaxSz, relations[sim_next].TotalRows()};
      for (size_t cand : sim_rem) {
        bool conn = false, has_equi = false;
        for (const PI& p : predicates) {
          if (IsJoinPred(p) && p.sources.contains(cand) &&
              IsSubsetWith(p.sources, sim_joined, cand)) {
            conn = true;
            has_equi = has_equi || IsColumnEqualityPredicate(p.expression);
          }
        }
        const size_t cand_rows = relations[cand].TotalRows();
        const size_t max_prod = SaturatingMul(sim_cur, cand_rows);
        size_t est = max_prod;
        if (has_equi && sim_cur > 0 && cand_rows > 0) {
          bool used_pair = false;
          size_t bound = max_prod;
          for (size_t u : sim_joined) {
            if (const auto pe = estimate_sim_pair(u, cand)) {
              used_pair = true;
              size_t b = *pe;
              if (sim_joined.size() > 1) {
                const size_t ur = std::max<size_t>(1, relations[u].TotalRows());
                const double scaled =
                    static_cast<double>(sim_cur) *
                    (static_cast<double>(*pe) / static_cast<double>(ur));
                b = scaled >= static_cast<double>(max_prod)
                        ? max_prod
                        : static_cast<size_t>(std::round(scaled));
              }
              bound = std::min(bound, b);
            }
          }
          est = used_pair ? bound : std::min(sim_cur, cand_rows);
        }
        if (const JoinRank cr{!has_equi, !conn, est, cand_rows}; cr < best_r) {
          best_r = cr;
          sim_next = cand;
        }
      }
      sim_cur = std::get<2>(best_r);
      sim_peak = std::max(sim_peak, sim_cur);
      sim_total = SaturatingAdd(sim_total, sim_cur);
      sim_joined.insert(sim_next);
      sim_rem.erase(sim_next);
    }
    if (const std::tuple cur{sim_peak, sim_total, relations[start].TotalRows()};
        cur < best_sim) {
      best_sim = cur;
      first = start;
    }
  }
  Vec<Schema> initial_schemas;
  initial_schemas.reserve(relations.size());
  for (const Relation& rel : relations) {
    initial_schemas.push_back(rel.schema);
  }
  Relation result = std::move(relations[first]);
  frequency_cache.erase(&relations[first]);
  IdxSet joined{first}, remaining = AllExcept(nsrc, first);
  const auto collect_applicable = [&](size_t tgt, bool mark) {
    ExprVec out;
    Vec<std::tuple<slot_t, size_t, slot_t>> seen;
    const Schema& ts = initial_schemas[tgt];
    std::unordered_map<uint64_t, size_t> uf_ids;
    UnionFind uf;
    if (!transitive_filter_disabled) {
      for (const PI& p : predicates) {
        if (!IsBinaryEqPred(p) || p.sources.contains(tgt)) {
          continue;
        }
        const auto [r0, r1] = BothSources(p.sources);
        if (!joined.contains(r0) || !joined.contains(r1)) {
          continue;
        }
        const Schema &s0 = initial_schemas[r0], &s1 = initial_schemas[r1];
        const auto m =
            MatchEqColumns(s0, s1, p.expression, EqMatchMode::kDisjoint);
        if (m && SameSignedIntOrDate(s0.GetColumn(m->a_col),
                                     s1.GetColumn(m->b_col))) {
          uf.Unite(uf.Intern(uf_ids, PackKey(r0, m->a_col)),
                   uf.Intern(uf_ids, PackKey(r1, m->b_col)));
        }
      }
    }
    for (const PI& p : predicates) {
      if (!IsJoinPred(p) || !p.sources.contains(tgt) ||
          !IsSubsetWith(p.sources, joined, tgt)) {
        continue;
      }
      if (mark) {
        mark_applied(p.expression);
      }
      if (!transitive_filter_disabled && IsBinaryEqPred(p)) {
        const size_t orel = OtherSource(p.sources, tgt);
        const Schema& os = initial_schemas[orel];
        if (const auto m =
                MatchEqColumns(ts, os, p.expression, EqMatchMode::kDisjoint)) {
          const Column& oc = os.GetColumn(m->b_col);
          const bool cur_int = SameSignedIntOrDate(ts.GetColumn(m->a_col), oc);
          const auto it_b =
              cur_int ? uf_ids.find(PackKey(orel, m->b_col)) : uf_ids.end();
          const bool dup = rg::any_of(seen, [&](const auto& prev) {
            const auto [pt, pr, pc] = prev;
            if (pt != m->a_col) {
              return false;
            }
            if (pr == orel) {
              return pc == m->b_col;
            }
            if (it_b == uf_ids.end() ||
                !SameSignedIntOrDate(initial_schemas[pr].GetColumn(pc), oc)) {
              return false;
            }
            const auto it_a = uf_ids.find(PackKey(pr, pc));
            return it_a != uf_ids.end() &&
                   uf.Find(it_a->second) == uf.Find(it_b->second);
          });
          if (dup) {
            continue;
          }
          seen.emplace_back(m->a_col, orel, m->b_col);
        }
      }
      out.push_back(p.expression);
    }
    return out;
  };
  const bool post_prune_stmt =
      outer == nullptr && !selects_star && !statement.AsStruct() &&
      CanPruneStmtColumns(statement,
                          "TINYLAMB_DISABLE_POST_JOIN_DEAD_COL_PRUNE");
  while (!remaining.empty()) {
    size_t next = *remaining.begin();
    if (remaining.size() > 1) {
      JoinRank best{true, true, kMaxSz, relations[next].TotalRows()};
      for (size_t cand : remaining) {
        const ExprVec app = collect_applicable(cand, false);
        const auto t0 = Clock::now();
        const size_t est = legacy_planner
                               ? EstimateJoinRows(result, relations[cand], app)
                               : EstimateJoinRowsCached(result, relations[cand],
                                                        app, &frequency_cache);
        join_estimate_ms += ElapsedMs(t0);
        const bool conn = !app.empty();
        const bool equi =
            conn &&
            !EqualityKeys(result.schema, relations[cand].schema, app).empty();
        if (const JoinRank r{!equi, !conn, est, relations[cand].TotalRows()};
            r < best) {
          best = r;
          next = cand;
        }
      }
    }
    const ExprVec app = collect_applicable(next, true);
    ASSIGN_OR_RETURN(Relation, result_r,
                     (InnerJoin(context, std::move(result),
                                std::move(relations[next]), app, outer, ctes)));
    result = std::move(result_r);
    joined.insert(next);
    remaining.erase(next);
    if (!remaining.empty() && post_prune_stmt && CanPruneRelation(result)) {
      Vec<Src> rem_src;
      rem_src.reserve(remaining.size());
      for (size_t r = 0; r < statement.Sources().size(); ++r) {
        if (remaining.contains(r)) {
          rem_src.push_back(statement.Sources()[r]);
        }
      }
      ExprVec rem_preds;
      for (const PI& p : predicates) {
        if (p.expression && (!p.resolved || !IsSubset(p.sources, joined))) {
          rem_preds.push_back(p.expression);
        }
      }
      for (const Expr& jr : join_residual) {
        if (jr) {
          rem_preds.push_back(jr);
        }
      }
      if (!*where_fully_applied && statement.WhereClause()) {
        rem_preds.push_back(statement.WhereClause());
      }
      RETURN_IF_FAIL(PruneColumnsForFuture(
          statement, std::move(rem_src), CombineConjuncts(rem_preds), &result));
    }
  }
  if (!join_residual.empty()) {
    RETURN_IF_FAIL(
        FilterRelation(context, &result, join_residual, outer, ctes));
  }
  if (post_prune_stmt && relations.size() > 1 &&
      rg::any_of(
          predicates,
          [](const PI& p) { return p.resolved && p.sources.size() >= 2; }) &&
      CanPruneRelation(result)) {
    RETURN_IF_FAIL(PruneColumnsForFuture(
        statement, {}, *where_fully_applied ? nullptr : statement.WhereClause(),
        &result));
  }
  RecordPlanningMs(context, planning_begin, join_estimate_ms);
  return result;
}

}  // namespace tinylamb::relational_detail
