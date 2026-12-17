/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/subquery_runtime.hpp"

#include <atomic>
#include <bit>
#include <charconv>
#include <cmath>
#include <functional>
#include <limits>
#include <span>
#include <tuple>

#include "common/constants.hpp"
#include "common/container_util.hpp"
#include "common/parallel_work.hpp"
#include "common/query_parallelism.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/planning_heuristics.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/window_eval.hpp"
#include "expression/aggregate_expression.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/named_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/sql_udf.hpp"
#include "expression/statement.hpp"
#include "expression/unary_expression.hpp"
#include "table/table.hpp"
#include "table/table_statistics.hpp"

namespace tinylamb::relational_detail {
namespace {

namespace rg = std::ranges;
using std::nullopt;
using AT = AggregationType;
using BO = BinaryOperation;
using CI = CorrelatedIndex;
using Col = ColumnName;
using Expr = Expression;
using Exprs = std::vector<Expression>;
using RT = ExecutionRuntime;
using SBRC = SharedBaseRelationCache;
using Src = SelectSource;
using Stmt = SelectStatement;
using StmtPtr = std::shared_ptr<SelectStatement>;
using Str = std::string;
using StrSet = std::unordered_set<std::string>;
using SV = std::string_view;
using TT = TypeTag;
using Txn = TransactionContext;
using VT = ValueType;
template <typename T>
using Opt = std::optional<T>;
template <typename T>
using Vec = std::vector<T>;

template <typename T, typename... Ts>
bool OneOf(T v, Ts... xs) {
  return ((v == xs) || ...);
}

const Col* AsCol(const Expr& e) {
  return (e != nullptr && e->Type() == TT::kColumnValue)
             ? &e->AsColumnValue().GetColumnName()
             : nullptr;
}

const BinaryExpression* AsBin(const Expr& e) {
  return (e != nullptr && e->Type() == TT::kBinaryExp)
             ? &e->AsBinaryExpression()
             : nullptr;
}

const BinaryExpression* AsEq(const Expr& e) {
  const auto* b = AsBin(e);
  return (b != nullptr && b->Op() == BO::kEquals) ? b : nullptr;
}

const Expr* FindSelectAlias(const Vec<NamedExpression>& sel, SV name) {
  for (const NamedExpression& it : sel) {
    if (!it.name.empty() && IdentifierEquals(it.name, name)) {
      return &it.expression;
    }
  }
  return nullptr;
}

Expr ResolveAliasInTree(const Expr& e, const Schema& schema,
                        const Vec<NamedExpression>& sel) {
  if (e == nullptr) {
    return e;
  }
  if (const auto* cn = AsCol(e); cn != nullptr) {
    if (!cn->schema.empty() || cn->name == "*" ||
        LocalColumnOffset(schema, *cn)) {
      return e;
    }
    const Expr* a = FindSelectAlias(sel, cn->name);
    return a != nullptr ? *a : e;
  }
  if (!OneOf(e->Type(), TT::kBinaryExp, TT::kUnaryExp, TT::kCaseExp, TT::kInExp,
             TT::kFunctionCallExp, TT::kArrayExp, TT::kCastExp)) {
    return e;
  }
  Exprs kids = ExpressionChildren(e);
  bool changed = false;
  for (Expr& ch : kids) {
    Expr next = ResolveAliasInTree(ch, schema, sel);
    changed |= next.get() != ch.get();
    ch = std::move(next);
  }
  return changed ? WithExpressionChildren(e, std::move(kids)) : e;
}

constexpr size_t kCacheShards = 16;
constexpr size_t kMaxEntriesPerShard = 32;

template <typename Ptr>
struct CacheBucket {
  std::unordered_map<Str, Ptr> entries;
  std::deque<std::pair<Str, size_t>> fifo;
  size_t bytes{0};
  std::unordered_map<Str, std::shared_ptr<std::condition_variable>> in_flight;
};

struct alignas(64) CacheShard {
  std::mutex mu;
  CacheBucket<RelationPtr> base;
};

size_t MaxBaseCacheBytes() noexcept {
  const auto& b = QueryMemoryBudget::Global();
  constexpr size_t kCap = size_t{256} << 20;
  return b.Unlimited() ? kCap : std::min<size_t>(kCap, b.Limit() / 8);
}

StrSet& ActiveThreadKeys() {
  thread_local StrSet keys;
  return keys;
}

Str ThreadTag(const void* self, const Str& key) {
  return std::to_string(reinterpret_cast<uintptr_t>(self)) + ":" + key;
}

template <typename MapT, typename ValT>
bool TryCacheBounded(CI* idx, MapT& map, const Str& key, ValT val) {
  if (map.contains(key)) {
    map.insert_or_assign(key, std::move(val));
    return true;
  }
  const size_t est = key.size() + 64;
  const size_t cap = CI::MaxCachedResultsBytes();
  if (map.size() >= CI::kMaxCachedResultsEntries || est > cap ||
      idx->cached_results_bytes + est > cap || !idx->cache_charge.TryAdd(est)) {
    return false;
  }
  idx->cached_results_bytes += est;
  map.insert_or_assign(key, std::move(val));
  return true;
}

}  // namespace

StmtPtr ResolveGroupingAliases(const Stmt& statement,
                               const Schema& input_schema) {
  const auto& sel = statement.SelectList();
  if (sel.empty()) {
    return nullptr;
  }
  bool changed = false;
  Exprs group_by;
  group_by.reserve(statement.GroupBy().size());
  for (const Expr& key : statement.GroupBy()) {
    Expr res = key;
    if (const auto* cn = AsCol(key); cn != nullptr) {
      if (cn->schema.empty() && cn->name != "*" &&
          !LocalColumnOffset(input_schema, *cn)) {
        if (const Expr* a = FindSelectAlias(sel, cn->name); a != nullptr) {
          res = *a;
          changed = true;
        } else {
          size_t ord = 0;
          const char* end = cn->name.data() + cn->name.size();
          const auto [p, ec] = std::from_chars(cn->name.data(), end, ord);
          if (ec == std::errc{} && p == end && ord >= 1 && ord <= sel.size()) {
            res = sel[ord - 1].expression;
            changed = true;
          }
        }
      }
    } else if (key != nullptr) {
      res = ResolveAliasInTree(key, input_schema, sel);
      changed |= !(res == key);
    }
    group_by.push_back(std::move(res));
  }
  Expr having = ResolveAliasInTree(statement.Having(), input_schema, sel);
  changed |= statement.Having() != nullptr && !(having == statement.Having());
  if (!changed) {
    return nullptr;
  }
  auto out = std::make_shared<Stmt>(statement);
  out->SetGroupBy(std::move(group_by));
  if (statement.Having() != nullptr) {
    out->SetHaving(std::move(having));
  }
  return out;
}

Value ProjectSubqueryRow(const Row& row, bool as_struct, const Schema* schema) {
  if (row.values_.empty() ||
      (as_struct && row.values_.size() == 1 && row.values_[0].IsNull())) {
    return {};
  }
  if (!as_struct) {
    return row[0];
  }
  Vec<std::pair<Str, Value>> fields;
  fields.reserve(row.Count());
  for (size_t i = 0; i < row.Count(); ++i) {
    Str fn = (schema != nullptr && i < schema->ColumnCount())
                 ? schema->GetColumn(i).Name().name
                 : Str{};
    if (fn.empty() || fn.starts_with("$expr")) {
      fn = "f" + std::to_string(i + 1);
    }
    fields.emplace_back(std::move(fn), row[i]);
  }
  return Value::Struct(std::move(fields));
}

double ElapsedMs(std::chrono::steady_clock::time_point begin) {
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - begin)
      .count();
}

struct SharedBaseRelationCache::Impl {
  std::array<CacheShard, kCacheShards> shards;

  CacheShard& Shard(SV key) noexcept {
    return shards[platform::StableHashBytes(key) % kCacheShards];
  }

  template <auto Member, typename Ptr>
  bool Acquire(const void* owner, const Str& key, Ptr* out_hit,
               bool track = false) {
    Str tag = track ? ThreadTag(owner, key) : Str{};
    if (track && ActiveThreadKeys().contains(tag)) {
      return false;
    }
    CacheShard& s = Shard(key);
    auto& b = s.*Member;
    std::unique_lock<std::mutex> lock(s.mu);
    for (;;) {
      if (auto it = b.entries.find(key); it != b.entries.end()) {
        *out_hit = it->second;
        return false;
      }
      auto infl = b.in_flight.find(key);
      if (infl == b.in_flight.end()) {
        b.in_flight.emplace(key, std::make_shared<std::condition_variable>());
        if (track) {
          ActiveThreadKeys().insert(std::move(tag));
        }
        return true;
      }
      auto cv = infl->second;
      cv->wait(lock);
    }
  }

  template <auto Member, typename Ptr>
  void Finish(const void* owner, const Str& key, Ptr entry, size_t est,
              size_t max_total, size_t max_shard, bool allow,
              bool track = false) {
    if (track) {
      ActiveThreadKeys().erase(ThreadTag(owner, key));
    }
    CacheShard& s = Shard(key);
    auto& b = s.*Member;
    std::shared_ptr<std::condition_variable> cv;
    {
      std::scoped_lock lock(s.mu);
      if (allow && entry != nullptr && est <= max_total &&
          !b.entries.contains(key)) {
        while (!b.fifo.empty() && (b.entries.size() >= kMaxEntriesPerShard ||
                                   b.bytes + est > max_shard)) {
          const auto& [ok, ob] = b.fifo.front();
          b.entries.erase(ok);
          b.bytes -= std::min(b.bytes, ob);
          b.fifo.pop_front();
        }
        if (b.bytes + est <= max_shard) {
          b.bytes += est;
          b.fifo.emplace_back(key, est);
          b.entries.emplace(key, std::move(entry));
        }
      }
      if (auto it = b.in_flight.find(key); it != b.in_flight.end()) {
        cv = std::move(it->second);
        b.in_flight.erase(it);
      }
    }
    if (cv != nullptr) {
      cv->notify_all();
    }
  }
  template <auto Member, typename Ptr>
  void Abandon(const void* owner, const Str& key, bool track = false) {
    Finish<Member>(owner, key, Ptr{}, 0, 0, 0, false, track);
  }
};

SBRC::SharedBaseRelationCache() : impl_(std::make_unique<Impl>()) {}
SBRC::~SharedBaseRelationCache() = default;
bool SBRC::AcquireBaseSlot(const Str& key, RelationPtr* out_hit) {
  return impl_->Acquire<&CacheShard::base>(this, key, out_hit, true);
}
void SBRC::PublishBase(const Str& key, RelationPtr rel) {
  const size_t cap = MaxBaseCacheBytes();
  const bool ok = rel != nullptr && !rel->HasSpill() && cap > 0;
  const size_t est = ok ? rel->EstimatedMemoryBytes() + key.size() + 64 : 0;
  impl_->Finish<&CacheShard::base>(this, key, std::move(rel), est, cap,
                                   std::max(est, cap / kCacheShards), ok, true);
}
void SBRC::AbandonBase(const Str& key) {
  impl_->Abandon<&CacheShard::base, RelationPtr>(this, key, true);
}

size_t CI::MaxCachedResultsBytes() noexcept {
  const auto& b = QueryMemoryBudget::Global();
  constexpr size_t kCap = size_t{32} << 20;
  return b.Unlimited()
             ? kCap
             : std::min(kCap, std::max(b.Limit() / 4,
                                       std::min<size_t>(b.Limit(), 16384)));
}
bool CI::TryCacheResult(const Str& key, RelationPtr rel) {
  return TryCacheBounded(this, cached_results, key, std::move(rel));
}
bool CI::TryCacheExistsResult(const Str& key, bool matched) {
  return TryCacheBounded(this, cached_exists_results, key, matched);
}

namespace {

template <typename Group>
class IntGroupMapAdapter {
 public:
  explicit IntGroupMapAdapter(bool use_flat = true) : use_flat_(use_flat) {}
  std::pair<Group*, bool> TryEmplace(int64_t key) {
    if (use_flat_) {
      bool ins = false;
      return {flat_.TryEmplace(key, &ins), ins};
    }
    auto [it, ins] = node_.try_emplace(key);
    return {&it->second, ins};
  }
  template <typename Fn>
  void ForEach(Fn&& fn) {
    if (use_flat_) {
      flat_.ForEach(std::forward<Fn>(fn));
      return;
    }
    for (auto& [k, g] : node_) {
      fn(k, g);
    }
  }
  void set_use_flat(bool v) { use_flat_ = v; }

 private:
  bool use_flat_;
  FlatIntKeyMap<Group> flat_;
  std::unordered_map<int64_t, Group> node_;
};

struct BatchedMemoryCharge {
  QueryMemoryCharge& charge;
  size_t pending{0};
  bool TryAdd(size_t bytes) {
    pending += bytes;
    return pending < 16384 || Flush();
  }
  bool Flush() {
    if (pending != 0 && !charge.TryAdd(pending)) {
      return false;
    }
    pending = 0;
    return true;
  }
};

const Str& SrcQual(const Src& s) { return s.alias.empty() ? s.table : s.alias; }
bool IsSignedInt64(const Column& c) {
  return c.Type() == VT::kInt64 && !c.IsUnsigned();
}
bool IsSignedInt64Val(const Value& v) {
  return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned();
}
template <typename T>
void SortUnique(Vec<T>& v) {
  rg::sort(v);
  v.erase(std::unique(v.begin(), v.end()), v.end());
}
bool IsPlainSource(const Src& s) {
  return !s.unnest && !s.sample && !s.is_lateral && !s.from_nested_join &&
         s.using_columns.empty();
}
bool IsInnerOrCross(JoinType t) {
  return t == JoinType::kInner || t == JoinType::kCross;
}
bool NoSetOp(const Stmt& s) {
  return s.UnionAll().empty() && s.GetSetOperationTree() == nullptr;
}
bool IsPlainMatch(const SetOperationMatch& m) {
  return !m.by_name && !m.corresponding && m.columns.empty();
}
bool IsPlainBody(const Stmt& s) {
  return !s.HasLimit() && s.Offset() == 0 && !s.HasDistinctOn() &&
         !s.Qualify() && !s.IsGroupAll() && !HasWindowFunctions(s);
}
bool IsSimpleScan(const Stmt& s) {
  return s.GroupBy().empty() && s.Having() == nullptr && !s.Distinct() &&
         !s.HasLimit() && s.Offset() == 0;
}
bool HasSelectAgg(const Stmt& s) {
  return rg::any_of(s.SelectList(), [](const auto& it) {
    return ContainsAggregate(it.expression);
  });
}
void AppendConjunct(Stmt* s, Expr e) {
  auto terms = SplitConjuncts(s->WhereClause());
  terms.push_back(std::move(e));
  s->SetWhereClause(CombineConjuncts(terms));
}
void AppendOrEqualsFilter(Stmt* s, const Expr& e, const Vec<int64_t>& vals) {
  Expr r;
  for (const int64_t v : vals) {
    Expr eq = BinaryExpressionExp(e, BO::kEquals, ConstantValueExp(Value(v)));
    r = r ? BinaryExpressionExp(std::move(r), BO::kOr, eq) : std::move(eq);
  }
  AppendConjunct(s, std::move(r));
}
Opt<size_t> FindProjSlot(const Vec<NamedExpression>& sel, SV name,
                         size_t* count = nullptr) {
  Opt<size_t> hit;
  size_t n = 0;
  for (size_t i = 0; i < sel.size(); ++i) {
    if (IdentifierEquals(ProjectionName(sel[i], i), name)) {
      if (!hit) {
        hit = i;
      }
      ++n;
    }
  }
  if (count != nullptr) {
    *count = n;
  }
  return hit;
}
bool HasUniqueOutputName(const Vec<NamedExpression>& sel, SV name) {
  size_t n = 0;
  FindProjSlot(sel, name, &n);
  return n == 1;
}

template <typename Fn>
bool AllStmtExprs(const Stmt& s, bool join_cond, bool extra_src, Fn&& fn,
                  bool distinct_on = true) {
  const auto ok = [&](const Expr& e) { return e == nullptr || fn(e); };
  const auto ok_item = [&](const auto& it) { return ok(it.expression); };
  if (!ok(s.WhereClause()) || !ok(s.Having()) || !ok(s.Qualify()) ||
      !rg::all_of(s.SelectList(), ok_item) || !rg::all_of(s.GroupBy(), ok) ||
      (distinct_on && !rg::all_of(s.DistinctOn(), ok)) ||
      !rg::all_of(s.OrderBy(), ok_item)) {
    return false;
  }
  if (!join_cond && !extra_src) {
    return true;
  }
  return rg::all_of(s.Sources(), [&](const Src& src) {
    if (join_cond && !ok(src.join_condition)) {
      return false;
    }
    if (!extra_src) {
      return true;
    }
    if (!ok(src.unnest)) {
      return false;
    }
    if (src.sample &&
        (!ok(src.sample->size) ||
         (src.sample->repeatable_seed && !ok(*src.sample->repeatable_seed)) ||
         !rg::all_of(src.sample->partition_by, ok))) {
      return false;
    }
    if (const auto& vs = src.vector_search;
        vs && (!ok(vs->query) || !ok(vs->top_k) || !ok(vs->ef_search))) {
      return false;
    }
    return true;
  });
}

bool HasClauseSubquery(const Stmt& s) {
  return !AllStmtExprs(
      s, false, false, [](const Expr& e) { return !ContainsQuery(e); }, false);
}

template <typename Fn>
bool ForEachSetOp(const Stmt& s, Fn&& fn,
                  std::unordered_set<const Stmt*>* seen = nullptr) {
  const auto visit = [&](const StmtPtr& op) {
    return op == nullptr ||
           (seen != nullptr && !seen->insert(op.get()).second) || fn(*op);
  };
  if (!rg::all_of(s.UnionAll(), visit)) {
    return false;
  }
  const auto& tree = s.GetSetOperationTree();
  return tree == nullptr || ((tree->first.get() == &s || visit(tree->first)) &&
                             rg::all_of(tree->branches, [&](const StmtPtr& b) {
                               return b.get() == &s || visit(b);
                             }));
}

Schema QualifySrc(const Src& s, const Schema& raw) {
  const Str& q = SrcQual(s);
  return q.empty() ? raw : QualifySchema(raw, q);
}

Opt<Schema> LoadBaseSchema(Txn& ctx, const Src& s) {
  auto t = ctx.GetTable(s.table);
  return t.HasValue() ? Opt<Schema>(QualifySrc(s, t.Value()->GetSchema()))
                      : nullopt;
}

Opt<Schema> ResolveDerivedSchema(const Stmt& d, SV single_alias = {}) {
  Vec<Column> cols;
  cols.reserve(d.SelectList().size());
  for (size_t i = 0; i < d.SelectList().size(); ++i) {
    const NamedExpression& it = d.SelectList()[i];
    const auto* cn = AsCol(it.expression);
    if (it.expression == nullptr || (cn != nullptr && cn->name == "*")) {
      return nullopt;
    }
    Str nm =
        (!single_alias.empty() && d.SelectList().size() == 1 && it.name.empty())
            ? Str(single_alias)
            : ProjectionName(it, i);
    cols.emplace_back(std::move(nm), VT::kNull);
  }
  return Schema("", std::move(cols));
}

Opt<Schema> ResolveSourceSchema(Txn& ctx, const Src& s, const CteMap& ctes,
                                bool allow_derived, SV single_alias = {}) {
  if (s.query != nullptr) {
    auto d =
        allow_derived ? ResolveDerivedSchema(*s.query, single_alias) : nullopt;
    return d ? Opt<Schema>(QualifySrc(s, *d)) : nullopt;
  }
  if (const auto it = ctes.find(s.table); it != ctes.end()) {
    return QualifySrc(s, it->second->schema);
  }
  return LoadBaseSchema(ctx, s);
}

Opt<std::pair<size_t, size_t>> ResolveUniqueOwner(const Vec<Schema>& schemas,
                                                  const Col& col) {
  Opt<std::pair<size_t, size_t>> res;
  for (size_t i = 0; i < schemas.size(); ++i) {
    if (const auto slot = LocalColumnOffset(schemas[i], col)) {
      if (res.has_value()) {
        return nullopt;
      }
      res = std::pair{i, *slot};
    }
  }
  return res;
}

struct CorrelatedEquality {
  slot_t local_slot;
  Col outer_col;
  Expr predicate;
};

bool IsCteRefBySibling(const Stmt& consumer, const Str& name) {
  return rg::any_of(consumer.WithQueries(), [&](const auto& kv) {
    StrSet refs;
    CollectCteBodyOuterRefs(consumer, kv.first, &refs);
    return refs.contains(name);
  });
}

void WalkStatementTableRefs(const Stmt& stmt, const StrSet& shadowed,
                            std::unordered_map<Str, size_t>* counts,
                            StrSet* names) {
  StrSet local = shadowed;
  local.reserve(shadowed.size() + stmt.WithQueries().size());
  for (const auto& [cte_name, _] : stmt.WithQueries()) {
    local.insert(cte_name);
  }
  const auto record = [&](const Str& t) {
    if (t.empty() || local.contains(t)) {
      return;
    }
    if (counts != nullptr) {
      ++(*counts)[t];
    }
    if (names != nullptr) {
      names->insert(t);
    }
  };
  const auto walk_expr = [&](auto& self, const Expr& e) -> void {
    if (e == nullptr) {
      return;
    }
    if (e->Type() == TT::kQueryExp) {
      const auto& q = e->AsQueryExpression();
      if (q.Query() != nullptr) {
        WalkStatementTableRefs(*q.Query(), local, counts, names);
      }
      self(self, q.Test());
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch);
    }
  };
  for (const Src& src : stmt.Sources()) {
    if (names != nullptr || (src.query == nullptr && src.unnest == nullptr)) {
      record(src.table);
    }
    if (src.query != nullptr) {
      WalkStatementTableRefs(*src.query, local, counts, names);
    }
    if (src.table.empty() && src.vector_search.has_value()) {
      record(src.vector_search->table);
    }
  }
  AllStmtExprs(stmt, true, true, [&](const Expr& e) {
    walk_expr(walk_expr, e);
    return true;
  });
  ForEachSetOp(stmt, [&](const Stmt& op) {
    WalkStatementTableRefs(op, local, counts, names);
    return true;
  });
  for (const auto& [cte_name, body] : stmt.WithQueries()) {
    if (body == nullptr) {
      continue;
    }
    auto scope = local;
    if (names != nullptr && !stmt.IsRecursiveWith(cte_name) &&
        !shadowed.contains(cte_name)) {
      scope.erase(cte_name);
    }
    WalkStatementTableRefs(*body, scope, counts, names);
  }
}

bool TableHasDirectSelectStar(const Stmt& stmt, SV table) {
  for (const NamedExpression& p : stmt.SelectList()) {
    const auto* cn = AsCol(p.expression);
    if (cn == nullptr || cn->name != "*") {
      continue;
    }
    if (rg::any_of(stmt.Sources(), [&](const Src& s) {
          return !s.query && !s.unnest && IdentifierEquals(s.table, table) &&
                 (cn->schema.empty() ||
                  IdentifierEquals(cn->schema, SrcQual(s)) ||
                  IdentifierEquals(cn->schema, s.table));
        })) {
      return true;
    }
  }
  return rg::any_of(stmt.Sources(),
                    [&](const Src& s) {
                      return s.query &&
                             TableHasDirectSelectStar(*s.query, table);
                    }) ||
         rg::any_of(stmt.WithQueries(),
                    [&](const auto& kv) {
                      return kv.second &&
                             TableHasDirectSelectStar(*kv.second, table);
                    }) ||
         !ForEachSetOp(stmt, [&](const Stmt& op) {
           return !TableHasDirectSelectStar(op, table);
         });
}

}  // namespace

void CountStatementTables(const Stmt& statement,
                          std::unordered_map<Str, size_t>* counts) {
  WalkStatementTableRefs(statement, {}, counts, nullptr);
}

bool ContainsOnlyUncorrelatedQueries(Txn& context, const Expr& expression,
                                     const CteMap& ctes) {
  if (expression == nullptr) {
    return true;
  }
  if (expression->Type() == TT::kQueryExp) {
    const auto& q = expression->AsQueryExpression();
    return StatementUsesOnlyScopes(context, *q.Query(), {}, ctes) &&
           ContainsOnlyUncorrelatedQueries(context, q.Test(), ctes);
  }
  return rg::all_of(ExpressionChildren(expression), [&](const Expr& c) {
    return ContainsOnlyUncorrelatedQueries(context, c, ctes);
  });
}

void EnsureReusableProjections(Txn& context, RT* runtime) {
  if (runtime == nullptr || runtime->root_statement == nullptr ||
      runtime->reusable_base_relations.empty() ||
      !runtime->reusable_projections.empty()) {
    return;
  }
  for (const Str& table : runtime->reusable_base_relations) {
    auto loaded = context.GetTable(table);
    if (!loaded.HasValue()) {
      continue;
    }
    const Schema& schema = loaded.Value()->GetSchema();
    if (TableHasDirectSelectStar(*runtime->root_statement, table)) {
      Vec<slot_t> all(schema.ColumnCount());
      for (slot_t i = 0; i < schema.ColumnCount(); ++i) {
        all[i] = i;
      }
      runtime->reusable_projections[table] = std::move(all);
    } else {
      runtime->reusable_projections[table] = RequiredColumns(
          *runtime->root_statement, schema, /*ignore_star=*/true);
    }
  }
}

const Vec<slot_t>* ReusableProjection(Txn& context, SV table) {
  RT* rt = context.execution_runtime();
  if (rt == nullptr) {
    return nullptr;
  }
  const auto it = rt->reusable_projections.find(Str(table));
  return (it == rt->reusable_projections.end() || it->second.empty())
             ? nullptr
             : &it->second;
}

namespace {

bool IsGroupedSetOp(const Stmt& s) {
  return s.GetSetOperationTree() != nullptr && s.GetSetOperationTree()->grouped;
}
bool IsSimpleCteBody(const Stmt& b) {
  return IsPlainBody(b) && NoSetOp(b) && b.WithQueries().empty() &&
         !ContainsQuery(b.WhereClause()) &&
         !StatementContainsVolatileFunction(b);
}
Opt<size_t> CountCteConsumerUses(const Stmt& consumer, const Str& name,
                                 bool allow_left) {
  size_t uses = 0;
  for (const Src& s : consumer.Sources()) {
    const bool join_ok =
        allow_left ? !OneOf(s.join_type, JoinType::kFull, JoinType::kRight)
                   : IsInnerOrCross(s.join_type);
    if (s.query || !IsPlainSource(s) || !join_ok ||
        ContainsQuery(s.join_condition) ||
        !consumer.WithQueries().contains(s.table)) {
      return nullopt;
    }
    uses += s.table == name ? 1U : 0U;
  }
  return uses;
}

bool HasDuplicateColumnNames(const Schema& schema) {
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    for (size_t j = 0; j < i; ++j) {
      if (IdentifierEquals(schema.GetColumn(i).Name().name,
                           schema.GetColumn(j).Name().name)) {
        return true;
      }
    }
  }
  return false;
}

bool IsUniqueBaseSignedInt64(Txn& ctx, const Vec<Src>& sources, const Col& col,
                             const Stmt& consumer, const Stmt* local_stmt,
                             bool strict) {
  size_t matches = 0;
  bool is_int = false;
  for (const Src& src : sources) {
    const bool bad = src.query != nullptr || src.unnest != nullptr ||
                     consumer.WithQueries().contains(src.table) ||
                     (local_stmt != nullptr &&
                      local_stmt->WithQueries().contains(src.table));
    auto schema = bad ? nullopt : LoadBaseSchema(ctx, src);
    if (!schema) {
      if (strict) {
        return false;
      }
      continue;
    }
    if (const auto off = LocalColumnOffset(*schema, col)) {
      ++matches;
      is_int = IsSignedInt64(schema->GetColumn(*off));
    }
  }
  return matches == 1 && is_int;
}

bool CollectJoinDomainBounds(Txn& /*ctx*/, const Stmt& /*consumer*/,
                             const Stmt& /*part*/, const Str& /*name*/,
                             const CteMap& /*ctes*/, const Stmt& /*cte_body*/,
                             const Str& /*target_col*/, bool /*is_date*/,
                             size_t* /*row_count*/, Opt<int64_t>* /*min_out*/,
                             Opt<int64_t>* /*max_out*/) {
  return false;
}

Opt<size_t> FindUniqueSourceOwner(Txn& ctx, const Stmt& part, const Col& col) {
  Opt<size_t> owner;
  for (size_t i = 0; i < part.Sources().size(); ++i) {
    const Src& src = part.Sources()[i];
    if (!col.schema.empty() && !IdentifierEquals(col.schema, SrcQual(src))) {
      continue;
    }
    size_t matches = 0;
    if (src.query != nullptr) {
      FindProjSlot(src.query->SelectList(), col.name, &matches);
    } else {
      auto t = ctx.GetTable(src.table);
      if (!t.HasValue()) {
        return nullopt;
      }
      const Schema& sc = t.Value()->GetSchema();
      for (size_t j = 0; j < sc.ColumnCount(); ++j) {
        matches +=
            IdentifierEquals(sc.GetColumn(j).Name().name, col.name) ? 1U : 0U;
      }
    }
    if (matches > 1 || (matches == 1 && owner.has_value())) {
      return nullopt;
    }
    if (matches == 1) {
      owner = i;
    }
  }
  return owner;
}

bool IsBaseSignedInt64Column(Txn& ctx, const Stmt& consumer, const Stmt& part,
                             const Col& col) {
  size_t matches = 0;
  bool is_int = false;
  for (const Src& src : part.Sources()) {
    if (src.query == nullptr) {
      auto sc = LoadBaseSchema(ctx, src);
      if (!sc) {
        return false;
      }
      if (const auto off = LocalColumnOffset(*sc, col)) {
        ++matches;
        is_int = IsSignedInt64(sc->GetColumn(*off));
      }
      continue;
    }
    if (!col.schema.empty() && !IdentifierEquals(col.schema, src.alias)) {
      continue;
    }
    const Stmt& d = *src.query;
    size_t cnt = 0;
    const auto dslot = FindProjSlot(d.SelectList(), col.name, &cnt);
    matches += cnt;
    if (!dslot || matches != 1) {
      return false;
    }
    const auto branch_ok = [&](const Stmt* br) {
      if (br == nullptr || !br->WithQueries().empty() || IsGroupedSetOp(*br) ||
          (br != &d && !br->UnionAll().empty()) ||
          br->SelectList().size() != d.SelectList().size()) {
        return false;
      }
      const auto* cn = AsCol(br->SelectList()[*dslot].expression);
      return cn != nullptr && IsUniqueBaseSignedInt64(ctx, br->Sources(), *cn,
                                                      consumer, nullptr, true);
    };
    is_int = branch_ok(&d);
    for (size_t j = 0; j < d.UnionAll().size(); ++j) {
      if (!IsPlainMatch(d.MatchFor(j))) {
        return false;
      }
      is_int = is_int && branch_ok(d.UnionAll()[j].get());
    }
  }
  return matches == 1 && is_int;
}

void TryPushIntoDerivedGroupedSource(Stmt* part, size_t slot,
                                     const Vec<int64_t>& values) {
  if (part->Sources().size() != 1 || part->Sources()[0].query == nullptr ||
      values.empty() || part->Having() || part->Distinct() ||
      part->HasDistinctOn()) {
    return;
  }
  const Src& src = part->Sources()[0];
  const Stmt& d = *src.query;
  const Col& cn =
      part->SelectList()[slot].expression->AsColumnValue().GetColumnName();
  if ((!cn.schema.empty() && !IdentifierEquals(cn.schema, src.alias)) ||
      !IsPlainBody(d)) {
    return;
  }
  const auto dslot = FindProjSlot(d.SelectList(), cn.name);
  if (!dslot) {
    return;
  }
  const bool is_union = !d.UnionAll().empty();
  if (is_union) {
    if (IsGroupedSetOp(d) || d.Having() || !d.WithQueries().empty() ||
        d.UnionByName() ||
        !rg::all_of(d.SetOperationKinds(), [](SetOperationKind k) {
          return OneOf(k, SetOperationKind::kUnion,
                       SetOperationKind::kUnionAll);
        })) {
      return;
    }
    for (size_t j = 0; j < d.UnionAll().size(); ++j) {
      const auto& br = d.UnionAll()[j];
      if (!IsPlainMatch(d.MatchFor(j)) || !br || !br->WithQueries().empty() ||
          !NoSetOp(*br) || br->Having() || !IsPlainBody(*br) ||
          br->SelectList().size() != d.SelectList().size()) {
        return;
      }
    }
  } else if (d.GetSetOperationTree() != nullptr) {
    return;
  }
  const auto can_push = [&](const Stmt& br) {
    const auto* ec = *dslot < br.SelectList().size()
                         ? AsCol(br.SelectList()[*dslot].expression)
                         : nullptr;
    if (br.HasDistinctOn() || ec == nullptr) {
      return false;
    }
    if (br.GroupBy().empty()) {
      return !br.Having() && !HasSelectAgg(br);
    }
    return rg::any_of(br.GroupBy(), [&](const Expr& gb) {
      const auto* gc = AsCol(gb);
      return gc != nullptr && IdentifierEquals(gc->name, ec->name) &&
             (ec->schema.empty() || gc->schema.empty() ||
              IdentifierEquals(gc->schema, ec->schema));
    });
  };
  if (!can_push(d) ||
      (is_union && !rg::all_of(d.UnionAll(),
                               [&](const auto& b) { return can_push(*b); }))) {
    return;
  }
  auto copy = std::make_shared<Stmt>(d);
  AppendOrEqualsFilter(copy.get(), copy->SelectList()[*dslot].expression,
                       values);
  if (is_union) {
    const auto& kinds = d.SetOperationKinds();
    const auto& matches = d.Matches();
    copy->ClearUnionAll();
    copy->SetSetOperationTree(nullptr);
    for (size_t j = 0; j < d.UnionAll().size(); ++j) {
      auto cb = std::make_shared<Stmt>(*d.UnionAll()[j]);
      AppendOrEqualsFilter(cb.get(), cb->SelectList()[*dslot].expression,
                           values);
      copy->AddSetOperation(
          j < kinds.size() ? kinds[j] : SetOperationKind::kUnionAll,
          std::move(cb), j < matches.size() ? matches[j] : SetOperationMatch{});
    }
  }
  Src updated = src;
  updated.query = std::move(copy);
  part->SetSources({std::move(updated)});
}

}  // namespace

StmtPtr PushGroupedCteJoinDomains(Txn& context, const Stmt& consumer,
                                  const Str& name, const CteMap& ctes) {
  const Stmt& body = *consumer.WithQueries().at(name);
  if (consumer.IsRecursiveWith(name) || body.GroupBy().empty() ||
      body.Distinct() || !IsSimpleCteBody(body) ||
      ContainsQuery(body.Having()) ||
      StatementContainsVolatileFunction(consumer) ||
      IsCteRefBySibling(consumer, name)) {
    return nullptr;
  }
  Vec<Schema> body_schemas;
  body_schemas.reserve(body.Sources().size());
  for (const Src& src : body.Sources()) {
    auto sc = (src.unnest || src.sample || src.is_lateral)
                  ? nullopt
                  : ResolveSourceSchema(context, src, ctes, true);
    if (!sc || HasDuplicateColumnNames(*sc)) {
      return nullptr;
    }
    body_schemas.push_back(std::move(*sc));
  }
  for (size_t ki = 0; ki < body.SelectList().size(); ++ki) {
    const Expr& key = body.SelectList()[ki].expression;
    const auto* kc = AsCol(key);
    const auto owner =
        kc != nullptr ? ResolveUniqueOwner(body_schemas, *kc) : nullopt;
    if (!owner ||
        !IsSignedInt64(body_schemas[owner->first].GetColumn(owner->second)) ||
        rg::none_of(body.GroupBy(), [&](const Expr& g) {
          const auto* gc = AsCol(g);
          return gc != nullptr &&
                 ResolveUniqueOwner(body_schemas, *gc) == owner;
        })) {
      continue;
    }
    const Str out = ProjectionName(body.SelectList()[ki], ki);
    size_t uses = 0;
    Opt<int64_t> lo, hi;
    if (!HasUniqueOutputName(body.SelectList(), out) ||
        !CollectJoinDomainBounds(context, consumer, consumer, name, ctes, body,
                                 out, true, &uses, &lo, &hi) ||
        uses < 2) {
      continue;
    }
    Expr cond = (lo && hi)
                    ? BinaryExpressionExp(
                          BinaryExpressionExp(key, BO::kGreaterThanEquals,
                                              ConstantValueExp(Value(*lo))),
                          BO::kAnd,
                          BinaryExpressionExp(key, BO::kLessThanEquals,
                                              ConstantValueExp(Value(*hi))))
                    : ConstantValueExp(Value(0));
    auto rewritten = std::make_shared<Stmt>(body);
    AppendConjunct(rewritten.get(), std::move(cond));
    return rewritten;
  }
  return nullptr;
}

StmtPtr PushSharedGroupedCtePredicates(Txn& context, const Stmt& consumer,
                                       const Str& name) {
  if (consumer.Sources().size() < 2 || !consumer.WhereClause() ||
      !NoSetOp(consumer) || consumer.IsRecursiveWith(name) ||
      HasClauseSubquery(consumer)) {
    return nullptr;
  }
  const auto uses = CountCteConsumerUses(consumer, name, false);
  if (!uses || *uses < 2 || IsCteRefBySibling(consumer, name)) {
    return nullptr;
  }
  const Stmt& body = *consumer.WithQueries().at(name);
  Vec<const Stmt*> parts{&body};
  parts.reserve(1 + body.UnionAll().size());
  for (size_t i = 0; i < body.UnionAll().size(); ++i) {
    if (!IsPlainMatch(body.MatchFor(i)) ||
        (i < body.SetOperationKinds().size() &&
         body.SetOperationKinds()[i] != SetOperationKind::kUnionAll)) {
      return nullptr;
    }
    parts.push_back(body.UnionAll()[i].get());
  }
  for (const Stmt* p : parts) {
    if (p == nullptr || !IsPlainBody(*p) || !p->WithQueries().empty() ||
        IsGroupedSetOp(*p) || (p != &body && !p->UnionAll().empty()) ||
        (p->Having() && (p->GroupBy().empty() || ContainsQuery(p->Having()))) ||
        (p->GroupBy().empty() && HasSelectAgg(*p)) ||
        StatementContainsVolatileFunction(*p) ||
        ContainsQuery(p->WhereClause()) ||
        p->SelectList().size() != body.SelectList().size() ||
        rg::any_of(
            p->SelectList(),
            [](const auto& it) { return ContainsQuery(it.expression); }) ||
        rg::any_of(p->Sources(), [&](const Src& s) {
          return (s.query && p->Sources().size() != 1) || s.unnest ||
                 s.sample || s.is_lateral ||
                 consumer.WithQueries().contains(s.table) ||
                 ContainsQuery(s.join_condition);
        })) {
      return nullptr;
    }
  }
  Vec<StmtPtr> rewritten;
  rewritten.reserve(parts.size());
  for (const Stmt* p : parts) {
    rewritten.push_back(std::make_shared<Stmt>(*p));
  }
  const auto where_terms = SplitConjuncts(consumer.WhereClause());
  bool changed = false;
  for (size_t slot = 0; slot < body.SelectList().size(); ++slot) {
    const Str out = ProjectionName(body.SelectList()[slot], slot);
    if (!HasUniqueOutputName(body.SelectList(), out)) {
      continue;
    }
    bool valid = rg::all_of(parts, [&](const Stmt* p) {
      const auto* lhs = AsCol(p->SelectList()[slot].expression);
      if (lhs == nullptr) {
        return false;
      }
      if (!p->GroupBy().empty() &&
          rg::none_of(p->GroupBy(), [&](const Expr& g) {
            const auto* rhs = AsCol(g);
            if (rhs == nullptr || !IdentifierEquals(lhs->name, rhs->name)) {
              return false;
            }
            const auto owner = FindUniqueSourceOwner(context, *p, *lhs);
            return owner && owner == FindUniqueSourceOwner(context, *p, *rhs);
          })) {
        return false;
      }
      return IsBaseSignedInt64Column(context, consumer, *p, *lhs);
    });
    if (!valid) {
      continue;
    }
    Vec<int64_t> values;
    values.reserve(*uses);
    for (const Src& s : consumer.Sources()) {
      if (s.table != name) {
        continue;
      }
      Opt<int64_t> val;
      const Str& alias = SrcQual(s);
      for (const Expr& term : where_terms) {
        const auto* bin = AsEq(term);
        if (bin == nullptr) {
          continue;
        }
        Expr col = bin->Left(), lit = bin->Right();
        if (AsCol(col) == nullptr) {
          std::swap(col, lit);
        }
        const auto* tgt = AsCol(col);
        if (tgt == nullptr || !IdentifierEquals(tgt->schema, alias) ||
            !IdentifierEquals(tgt->name, out) ||
            !lit->TouchedColumns().empty() || ContainsQuery(lit) ||
            ContainsAggregate(lit) || ContainsVolatileCall(lit)) {
          continue;
        }
        auto ev = lit->TryEvaluate(Row(), Schema());
        if (ev.HasValue() && IsSignedInt64Val(ev.Value())) {
          val = ev.Value().value.int_value;
          break;
        }
      }
      if (!val) {
        valid = false;
        break;
      }
      values.push_back(*val);
    }
    if (!valid) {
      continue;
    }
    SortUnique(values);
    for (auto& p : rewritten) {
      AppendOrEqualsFilter(p.get(), p->SelectList()[slot].expression, values);
      TryPushIntoDerivedGroupedSource(p.get(), slot, values);
    }
    changed = true;
  }
  if (!changed) {
    return nullptr;
  }
  auto result = rewritten.front();
  result->ClearUnionAll();
  result->SetSetOperationTree(nullptr);
  for (size_t i = 1; i < rewritten.size(); ++i) {
    result->AddSetOperation(SetOperationKind::kUnionAll, rewritten[i]);
  }
  return result;
}

StmtPtr GroupPresenceOnlyCte(const Stmt& consumer, const Str& name,
                             Txn* /*context*/) {
  const auto found = consumer.WithQueries().find(name);
  if (found == consumer.WithQueries().end() || !found->second ||
      consumer.IsRecursiveWith(name)) {
    return nullptr;
  }
  const Stmt& body = *found->second;
  if (body.Sources().size() < 2 || !IsSimpleScan(body) ||
      !IsSimpleCteBody(body) || !body.OrderBy().empty() ||
      rg::any_of(body.Sources(), [](const Src& s) {
        return s.query || s.unnest || s.sample || s.is_lateral ||
               s.from_nested_join || ContainsQuery(s.join_condition);
      })) {
    return nullptr;
  }
  Vec<Column> cols;
  cols.reserve(body.SelectList().size());
  StrSet seen_names;
  for (size_t i = 0; i < body.SelectList().size(); ++i) {
    const auto* cn = AsCol(body.SelectList()[i].expression);
    if (cn == nullptr || cn->name == "*") {
      return nullptr;
    }
    Str out = ProjectionName(body.SelectList()[i], i);
    if (!seen_names.insert(AsciiToLower(out)).second) {
      return nullptr;
    }
    cols.emplace_back(std::move(out), VT::kNull);
  }
  if (cols.empty()) {
    return nullptr;
  }
  bool safe = true;
  size_t sites = 0;
  Vec<bool> needed(cols.size(), false);
  const Schema out_schema(name, std::move(cols));
  std::function<void(const Stmt&, bool, size_t)> visit;
  const auto visit_expr = [&](auto& self, const Expr& e, size_t depth) -> void {
    if (e == nullptr || !safe) {
      return;
    }
    if (depth > 64) {
      safe = false;
      return;
    }
    if (e->Type() == TT::kQueryExp) {
      const auto& q = e->AsQueryExpression();
      if (q.Query() != nullptr) {
        const bool pres =
            !q.ArrayResult() &&
            (q.Exists() || (q.Test() && q.Mode() == QuantifierMode::kIn));
        visit(*q.Query(), pres, depth + 1);
      }
      self(self, q.Test(), depth + 1);
      return;
    }
    for (const Expr& ch : ExpressionChildren(e)) {
      self(self, ch, depth + 1);
    }
  };
  visit = [&](const Stmt& q, bool pres, size_t depth) {
    if (!safe || depth > 64 || (&q != &consumer && !q.WithQueries().empty())) {
      safe = false;
      return;
    }
    pres = pres && q.GroupBy().empty() && !q.Having() && !q.ForUpdate() &&
           IsPlainBody(q) && NoSetOp(q) &&
           !StatementContainsVolatileFunction(q) && !HasSelectAgg(q) &&
           rg::none_of(
               q.OrderBy(),
               [](const auto& t) { return ContainsAggregate(t.expression); }) &&
           rg::all_of(q.Sources(),
                      [](const auto& s) { return s.using_columns.empty(); });
    for (const Src& s : q.Sources()) {
      if (IdentifierEquals(s.table, name)) {
        if (!pres || !IsPlainSource(s)) {
          safe = false;
          return;
        }
        ++sites;
        for (const Str& qual : {s.alias.empty() ? name : s.alias, name}) {
          for (const slot_t c :
               RequiredColumns(q, QualifySchema(out_schema, qual))) {
            needed[c] = true;
          }
        }
      }
      if (s.query != nullptr) {
        visit(*s.query, pres, depth + 1);
      }
      visit_expr(visit_expr, s.join_condition, depth + 1);
      visit_expr(visit_expr, s.unnest, depth + 1);
    }
    AllStmtExprs(q, false, false, [&](const Expr& e) {
      visit_expr(visit_expr, e, depth + 1);
      return safe;
    });
    for (const auto& br : q.UnionAll()) {
      if (br != nullptr) {
        visit(*br, false, depth + 1);
      }
    }
    safe = safe && q.GetSetOperationTree() == nullptr;
    for (const auto& [entry, def] : q.WithQueries()) {
      if (entry != name && def != nullptr) {
        visit(*def, false, depth + 1);
      }
    }
  };
  visit(consumer, false, 0);
  if (!safe || sites == 0) {
    return nullptr;
  }
  Vec<NamedExpression> proj;
  Exprs keys;
  for (size_t i = 0; i < needed.size(); ++i) {
    if (needed[i]) {
      proj.push_back(body.SelectList()[i]);
      keys.push_back(body.SelectList()[i].expression);
    }
  }
  if (keys.empty()) {
    return nullptr;
  }
  auto grouped = std::make_shared<Stmt>(body);
  grouped->SetSelectList(std::move(proj));
  grouped->SetGroupBy(std::move(keys));
  return grouped;
}

StmtPtr PushSingleUseCtePredicates(Txn& context, const Stmt& consumer,
                                   const Str& name) {
  if (!consumer.WhereClause() || consumer.HasDistinctOn() ||
      !NoSetOp(consumer) || consumer.IsRecursiveWith(name) ||
      HasClauseSubquery(consumer)) {
    return nullptr;
  }
  if (CountCteConsumerUses(consumer, name, true) != 1U ||
      IsCteRefBySibling(consumer, name) ||
      rg::any_of(consumer.WithQueries(), [](const auto& kv) {
        return !ResolveDerivedSchema(*kv.second).has_value();
      })) {
    return nullptr;
  }
  const Stmt& body = *consumer.WithQueries().at(name);
  if (body.Having() || !IsSimpleCteBody(body)) {
    return nullptr;
  }
  struct Output {
    size_t source;
    Col name;
    Expr input;
    bool integer;
  };
  Vec<Output> outputs;
  for (size_t s = 0; s < consumer.Sources().size(); ++s) {
    const Src& src = consumer.Sources()[s];
    const Stmt& q = *consumer.WithQueries().at(src.table);
    const Str& qual = SrcQual(src);
    for (size_t i = 0; i < q.SelectList().size(); ++i) {
      const NamedExpression& it = q.SelectList()[i];
      const auto* cn = AsCol(it.expression);
      const bool is_int =
          cn != nullptr && IsUniqueBaseSignedInt64(context, q.Sources(), *cn,
                                                   consumer, &q, false);
      outputs.push_back(
          {s, Col(qual, ProjectionName(it, i)), it.expression, is_int});
    }
  }
  const auto resolve = [&](const Expr& e) -> Opt<size_t> {
    const auto* cn = AsCol(e);
    if (cn == nullptr) {
      return nullopt;
    }
    Opt<size_t> hit;
    for (size_t i = 0; i < outputs.size(); ++i) {
      const Col& c = outputs[i].name;
      if (IdentifierEquals(c.name, cn->name) &&
          (cn->schema.empty() || IdentifierEquals(c.schema, cn->schema))) {
        if (hit) {
          return nullopt;
        }
        hit = i;
      }
    }
    return (hit && outputs[*hit].integer) ? hit : nullopt;
  };
  Vec<Opt<Value>> consts(outputs.size());
  Vec<std::pair<size_t, size_t>> edges;
  const auto gather = [&](const Expr& pred, Opt<size_t> join) {
    for (const Expr& conj : SplitConjuncts(pred)) {
      const auto* bin = AsEq(conj);
      if (bin == nullptr) {
        continue;
      }
      auto l = resolve(bin->Left()), r = resolve(bin->Right());
      if (l && r) {
        if (!join) {
          edges.emplace_back(*l, *r);
          edges.emplace_back(*r, *l);
          continue;
        }
        if (outputs[*l].source == *join) {
          std::swap(l, r);
        }
        if (outputs[*l].source < *join && outputs[*r].source == *join) {
          edges.emplace_back(*l, *r);
          if (consumer.Sources()[*join].join_type == JoinType::kInner) {
            edges.emplace_back(*r, *l);
          }
        }
      } else if (!join && (l || r)) {
        const Expr& lit = l ? bin->Right() : bin->Left();
        if (lit->Type() == TT::kConstantValue &&
            IsSignedInt64Val(lit->AsConstantValue().GetValue())) {
          consts[l ? *l : *r] = lit->AsConstantValue().GetValue();
        }
      }
    }
  };
  gather(consumer.WhereClause(), nullopt);
  for (size_t i = 1; i < consumer.Sources().size(); ++i) {
    gather(consumer.Sources()[i].join_condition, i);
  }
  for (size_t pass = 0; pass < outputs.size(); ++pass) {
    bool chg = false;
    for (const auto& [from, to] : edges) {
      if (consts[from] && !consts[to]) {
        consts[to] = consts[from];
        chg = true;
      }
    }
    if (!chg) {
      break;
    }
  }
  Vec<Schema> body_schemas;
  bool schemas_ok = true;
  for (const Src& src : body.Sources()) {
    auto sc =
        (src.query || src.unnest || consumer.WithQueries().contains(src.table))
            ? nullopt
            : LoadBaseSchema(context, src);
    if (!sc) {
      schemas_ok = false;
      break;
    }
    body_schemas.push_back(std::move(*sc));
  }
  const auto body_col = [&](const Col& c) -> Opt<std::pair<size_t, size_t>> {
    auto o = schemas_ok ? ResolveUniqueOwner(body_schemas, c) : nullopt;
    return (o && IdentifierEquals(
                     body_schemas[o->first].GetColumn(o->second).Name().name,
                     c.name))
               ? o
               : nullopt;
  };
  Exprs preds = SplitConjuncts(body.WhereClause());
  const size_t orig = preds.size();
  const bool grouped = !body.GroupBy().empty();
  const bool ungrouped_agg = !grouped && HasSelectAgg(body);
  for (size_t i = 0; i < outputs.size(); ++i) {
    const Output& o = outputs[i];
    const Opt<Value>& cv = consts[i];
    if (!cv.has_value() || consumer.Sources()[o.source].table != name ||
        ungrouped_agg) {
      continue;
    }
    const Col& rhs = o.input->AsColumnValue().GetColumnName();
    if (grouped && rg::none_of(body.GroupBy(), [&](const Expr& k) {
          const auto* lhs = AsCol(k);
          if (lhs == nullptr) {
            return false;
          }
          if (*lhs == rhs) {
            return true;
          }
          const auto own = body_col(*lhs);
          return own && own == body_col(rhs);
        })) {
      continue;
    }
    preds.push_back(
        BinaryExpressionExp(o.input, BO::kEquals, ConstantValueExp(*cv)));
  }
  if (preds.size() == orig) {
    return nullptr;
  }
  auto res = std::make_shared<Stmt>(body);
  res->SetWhereClause(CombineConjuncts(preds));
  return res;
}

bool ExpressionContainsVolatile(const Expr& e) {
  if (e == nullptr) {
    return false;
  }
  if (e->Type() == TT::kFunctionCallExp &&
      GetFunctionVolatility(e->AsFunctionCallExpression().FuncName()) ==
          Volatility::kVolatile) {
    return true;
  }
  if (e->Type() == TT::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    return (q.Query() && StatementContainsVolatileFunction(*q.Query())) ||
           ExpressionContainsVolatile(q.Test());
  }
  if (e->Type() == TT::kAggregateExp) {
    const auto& a = e->AsAggregateExpression();
    return ExpressionContainsVolatile(a.Child()) ||
           ExpressionContainsVolatile(a.HavingCondition()) ||
           ExpressionContainsVolatile(a.SecondaryArg()) ||
           ExpressionContainsVolatile(a.WhereFilter()) ||
           rg::any_of(a.TrailingArgs(), ExpressionContainsVolatile) ||
           rg::any_of(a.InnerOrderBy(),
                      [](const auto& t) {
                        return ExpressionContainsVolatile(t.expression);
                      }) ||
           rg::any_of(a.InnerGroupBy(), ExpressionContainsVolatile);
  }
  return rg::any_of(ExpressionChildren(e), ExpressionContainsVolatile);
}

bool StatementVolatileImpl(const Stmt& s,
                           std::unordered_set<const Stmt*>* visited) {
  return !AllStmtExprs(
             s, true, true,
             [](const Expr& e) { return !ExpressionContainsVolatile(e); }) ||
         rg::any_of(
             s.Sources(),
             [&](const Src& src) {
               return src.sample ||
                      (src.query && StatementVolatileImpl(*src.query, visited));
             }) ||
         rg::any_of(s.WithQueries(),
                    [&](const auto& kv) {
                      return kv.second &&
                             StatementVolatileImpl(*kv.second, visited);
                    }) ||
         !ForEachSetOp(
             s,
             [&](const Stmt& op) {
               return !StatementVolatileImpl(op, visited);
             },
             visited);
}

void CollectCorrelatedRefsExpr(
    const Expr& e, bool inc_unqual, const StrSet& local_quals,
    std::unordered_set<Col>* out,
    const std::function<void(const Stmt&, bool)>& collect_stmt) {
  if (e == nullptr) {
    return;
  }
  if (e->Type() == TT::kQueryExp) {
    const auto& q = e->AsQueryExpression();
    CollectCorrelatedRefsExpr(q.Test(), inc_unqual, local_quals, out,
                              collect_stmt);
    if (q.Query() != nullptr) {
      collect_stmt(*q.Query(), false);
    }
    return;
  }
  for (const Col& c : e->TouchedColumns()) {
    if (c.schema.empty() ? inc_unqual
                         : !local_quals.contains(AsciiToLower(c.schema))) {
      out->insert(c);
    }
  }
  for (const Expr& ch : ExpressionChildren(e)) {
    CollectCorrelatedRefsExpr(ch, inc_unqual, local_quals, out, collect_stmt);
  }
}

bool ExpressionUsesOnlyScopes(Txn& context, const Expr& expression,
                              const Vec<Relation>& sources,
                              const CteMap& ctes) {
  if (expression == nullptr) {
    return true;
  }
  if (const auto* cn = AsCol(expression); cn != nullptr) {
    return cn->name == "*" || rg::any_of(sources, [&](const Relation& s) {
             return LocalColumnOffset(s.schema, *cn).has_value();
           });
  }
  if (expression->Type() == TT::kQueryExp) {
    const auto& q = expression->AsQueryExpression();
    return ExpressionUsesOnlyScopes(context, q.Test(), sources, ctes) &&
           StatementUsesOnlyScopes(context, *q.Query(), sources, ctes);
  }
  return rg::all_of(ExpressionChildren(expression), [&](const Expr& c) {
    return ExpressionUsesOnlyScopes(context, c, sources, ctes);
  });
}

bool StatementUsesOnlyScopes(Txn& context, const Stmt& statement,
                             const Vec<Relation>& outer_sources,
                             const CteMap& ctes) {
  Vec<Relation> scopes;
  scopes.reserve(outer_sources.size() + statement.Sources().size());
  for (const Relation& s : outer_sources) {
    scopes.emplace_back().schema = s.schema;
  }
  for (const Src& src : statement.Sources()) {
    if (src.unnest || src.is_lateral) {
      return false;
    }
    if (src.query != nullptr) {
      const Stmt& d = *src.query;
      if (src.alias.empty() || !d.WithQueries().empty() || !NoSetOp(d) ||
          d.Qualify() || !StatementUsesOnlyScopes(context, d, {}, ctes)) {
        return false;
      }
    }
    auto sc = ResolveSourceSchema(context, src, ctes, true);
    if (!sc) {
      return false;
    }
    scopes.emplace_back().schema = std::move(*sc);
    if (!ExpressionUsesOnlyScopes(context, src.join_condition, scopes, ctes)) {
      return false;
    }
  }
  return AllStmtExprs(statement, false, false, [&](const Expr& e) {
    return ExpressionUsesOnlyScopes(context, e, scopes, ctes);
  });
}

bool ExpressionsAreLocal(Txn& context, const Stmt& statement,
                         const Vec<Relation>& sources, const CteMap& ctes) {
  return AllStmtExprs(statement, true, false, [&](const Expr& e) {
    return ExpressionUsesOnlyScopes(context, e, sources, ctes);
  });
}

bool StatementContainsVolatileFunction(const Stmt& statement) {
  std::unordered_set<const Stmt*> visited;
  return StatementVolatileImpl(statement, &visited);
}

bool StatementContainsVolatileFunctionCached(RT* runtime,
                                             const Stmt& statement) {
  if (runtime == nullptr) {
    return StatementContainsVolatileFunction(statement);
  }
  const uint64_t id = statement.RuntimeId();
  auto [it, ins] = runtime->volatile_memo.try_emplace(&statement, id, false);
  if (ins || it->second.first != id) {
    it->second = {id, StatementContainsVolatileFunction(statement)};
  }
  return it->second.second;
}

void CollectStatementTableRefs(const Stmt& statement, const StrSet& shadowed,
                               StrSet* names) {
  WalkStatementTableRefs(statement, shadowed, nullptr, names);
}

void CollectCteBodyOuterRefs(const Stmt& statement, const Str& entry_name,
                             StrSet* names) {
  const auto it = statement.WithQueries().find(entry_name);
  if (it != statement.WithQueries().end() && it->second != nullptr) {
    CollectStatementTableRefs(*it->second, {}, names);
    names->erase(entry_name);
  }
}

Status CteCycleStatus(Vec<Str> names) {
  rg::sort(names);
  Str listed;
  for (const Str& n : names) {
    if (!listed.empty()) {
      listed += ", ";
    }
    listed += n;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "cyclic CTE reference among " + listed +
                         "; mutual references have no dependency order");
}

Status ValidateCteDependencies(const Stmt& statement) {
  StrSet pending;
  for (const auto& [name, _] : statement.WithQueries()) {
    pending.insert(name);
  }
  while (!pending.empty()) {
    const size_t erased = std::erase_if(pending, [&](const Str& name) {
      StrSet refs;
      CollectCteBodyOuterRefs(statement, name, &refs);
      return rg::none_of(refs,
                         [&](const Str& t) { return pending.contains(t); });
    });
    if (erased == 0) {
      return CteCycleStatus({pending.begin(), pending.end()});
    }
  }
  return Status::kSuccess;
}

bool ContainsQuery(const Expression& expr) {  // NOLINT(misc-no-recursion)
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    return true;
  }
  return std::ranges::any_of(ExpressionChildren(expr), ContainsQuery);
}

}  // namespace tinylamb::relational_detail
