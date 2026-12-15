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
#include "expression/unary_expression.hpp"
#include "query/statement.hpp"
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

Opt<std::pair<const Col*, const Col*>> MatchColEq(const Expr& e) {
  const auto* b = AsEq(e);
  const auto* l = b != nullptr ? AsCol(b->Left()) : nullptr;
  const auto* r = l != nullptr ? AsCol(b->Right()) : nullptr;
  return r != nullptr ? Opt<std::pair<const Col*, const Col*>>{{l, r}}
                      : nullopt;
}

bool BinaryStringText(SV text) {
  return PlainStringComparable(text) || rg::all_of(text, [](unsigned char c) {
           return c == ' ' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
         });
}

bool BinaryStringKey(const Value& v) {
  return v.type == VT::kVarChar && !v.IsCaseInsensitive() &&
         BinaryStringText(v.AsStringView());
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
  CacheBucket<SBRC::DensePkPtr> pk_dense;
  CacheBucket<SBRC::PkDictPtr> pk_dict;
  CacheBucket<SBRC::SplitRightDictPtr> split_right;
};

size_t MaxBaseCacheBytes() noexcept {
  const auto& b = QueryMemoryBudget::Global();
  constexpr size_t kCap = size_t{256} << 20;
  return b.Unlimited() ? kCap : std::min<size_t>(kCap, b.Limit() / 8);
}

size_t MaxAuxCacheBytesPerShard() noexcept {
  const auto& b = QueryMemoryBudget::Global();
  constexpr size_t kCap = size_t{8} << 20;
  return b.Unlimited() ? kCap
                       : std::clamp<size_t>(b.Limit() / (8 * kCacheShards),
                                            size_t{256} << 10, kCap);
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

template <typename Pred>
void AppendArenaNullBits(Vec<Vec<uint64_t>>& null_bits, size_t stride,
                         size_t first_row, size_t run_rows, Pred&& is_null) {
  const size_t words = ((first_row + run_rows - 1) >> 6) + 1;
  for (size_t c = 0; c < stride; ++c) {
    auto& bits = null_bits[c];
    bits.resize(words, 0);
    for (size_t r = 0; r < run_rows; ++r) {
      if (is_null(c, r)) {
        const size_t row = first_row + r;
        bits[row >> 6] |= uint64_t{1} << (row & 63);
      }
    }
  }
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
  void FinishAux(const void* owner, const Str& key, Ptr entry, size_t payload) {
    const size_t cap = MaxAuxCacheBytesPerShard();
    const size_t est = entry == nullptr ? 0 : key.size() + 64 + payload;
    Finish<Member>(owner, key, std::move(entry), est, cap, cap, true);
  }
  template <auto Member, typename Ptr>
  void Abandon(const void* owner, const Str& key, bool track = false) {
    Finish<Member>(owner, key, Ptr{}, 0, 0, 0, false, track);
  }
};

SBRC::SharedBaseRelationCache() : impl_(std::make_unique<Impl>()) {}
SBRC::~SharedBaseRelationCache() = default;
bool SBRC::AcquireSplitRightDictSlot(const Str& key,
                                     SplitRightDictPtr* out_hit) {
  return impl_->Acquire<&CacheShard::split_right>(this, key, out_hit);
}
void SBRC::PublishSplitRightDict(const Str& key, SplitRightDictPtr dict) {
  const size_t n = dict ? (dict->subgid.size() + dict->rep_idx.size()) * 4 : 0;
  impl_->FinishAux<&CacheShard::split_right>(this, key, std::move(dict), n);
}
void SBRC::AbandonSplitRightDict(const Str& key) {
  impl_->Abandon<&CacheShard::split_right, SplitRightDictPtr>(this, key);
}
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
bool SBRC::AcquirePkDenseSlot(const Str& key, DensePkPtr* out_hit) {
  return impl_->Acquire<&CacheShard::pk_dense>(this, key, out_hit);
}
void SBRC::PublishPkDense(const Str& key, DensePkPtr dense) {
  const size_t n = dense ? dense->size() * sizeof(DensePkEntry) : 0;
  impl_->FinishAux<&CacheShard::pk_dense>(this, key, std::move(dense), n);
}
void SBRC::AbandonPkDense(const Str& key) {
  impl_->Abandon<&CacheShard::pk_dense, DensePkPtr>(this, key);
}
bool SBRC::AcquirePkDictSlot(const Str& key, PkDictPtr* out_hit) {
  return impl_->Acquire<&CacheShard::pk_dict>(this, key, out_hit);
}
void SBRC::PublishPkDict(const Str& key, PkDictPtr dict) {
  const size_t n =
      dict ? (dict->remapped_dense.size() * sizeof(DensePkEntry)) +
                 ((dict->subgid.size() + (dict->subgid_rep_loc.size() * 2)) * 4)
           : 0;
  impl_->FinishAux<&CacheShard::pk_dict>(this, key, std::move(dict), n);
}
void SBRC::AbandonPkDict(const Str& key) {
  impl_->Abandon<&CacheShard::pk_dict, PkDictPtr>(this, key);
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

void BaseRelationArena::PrepareVarcharOrdinals() {
  if (varchar_ordinal_cache.size() == slot_types.size()) {
    return;
  }
  varchar_ordinal_cache.assign(slot_types.size(), 0);
  size_t ord = 0;
  for (size_t i = 0; i < slot_types.size(); ++i) {
    varchar_ordinal_cache[i] = ord;
    ord += slot_types[i] == VT::kVarChar ? 1U : 0U;
  }
}
size_t BaseRelationArena::VarcharOrdinalSlow(size_t column) const {
  return static_cast<size_t>(std::count(
      slot_types.begin(),
      slot_types.begin() + static_cast<std::ptrdiff_t>(column), VT::kVarChar));
}
void BaseRelationArena::AppendRun(const int64_t* run_cells,
                                  const uint8_t* run_nulls, size_t run_rows) {
  if (run_rows == 0) {
    return;
  }
  cells.insert(cells.end(), run_cells, run_cells + (run_rows * stride));
  AppendArenaNullBits(
      null_bits, stride, rows, run_rows,
      [&](size_t c, size_t r) { return run_nulls[(r * stride) + c] != 0; });
  rows += run_rows;
}
void BaseRelationArena::AppendTyped(const BaseRelationArena& run) {
  if (run.rows == 0) {
    return;
  }
  cells.insert(cells.end(), run.cells.begin(), run.cells.end());
  AppendArenaNullBits(null_bits, stride, rows, run.rows,
                      [&](size_t c, size_t r) { return run.IsNull(r, c); });
  for (size_t v = 0; v < varchars.size(); ++v) {
    VarcharRun& dst = varchars[v];
    const VarcharRun& src = run.varchars[v];
    const size_t base = dst.bytes.size();
    dst.bytes.insert(dst.bytes.end(), src.bytes.begin(), src.bytes.end());
    ReserveGeometric(dst.ends, src.ends.size());
    for (const size_t end : src.ends) {
      dst.AppendEnd(base, end);
    }
  }
  rows += run.rows;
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

bool EnvOff(const char* name) { return ::tinylamb::platform::EnvTruthy(name); }
const Str& SrcQual(const Src& s) { return s.alias.empty() ? s.table : s.alias; }
bool IsIntOrDate(VT t) { return t == VT::kInt64 || t == VT::kDate; }
bool IsSignedInt64(const Column& c) {
  return c.Type() == VT::kInt64 && !c.IsUnsigned();
}
bool IsSignedInt64Val(const Value& v) {
  return !v.IsNull() && v.type == VT::kInt64 && !v.IsUnsigned();
}
bool IsSignedIntOrDate(const Column& c) {
  return IsIntOrDate(c.Type()) && !c.IsUnsigned();
}
bool MatchesSignedPoint(const Value& v, VT t) {
  return v.type == t && (t == VT::kDate || !v.IsUnsigned());
}
bool IsIntOrDateValueForCol(const Column& c, const Value& v) {
  return c.Type() == v.type &&
         (v.type == VT::kDate ||
          (v.type == VT::kInt64 && c.IsUnsigned() == v.IsUnsigned()));
}
Value MakeIntOrDateValue(const Column& c, int64_t raw) {
  Value v = c.Type() == VT::kDate ? Value::DateFromDays(raw) : Value(raw);
  return c.IsUnsigned() ? v.WithUnsigned() : v;
}
bool TryPackTwoInt32(int64_t k0, int64_t k1, int64_t* out) {
  constexpr int64_t kLo = std::numeric_limits<int32_t>::min();
  constexpr int64_t kHi = std::numeric_limits<int32_t>::max();
  if (k0 < kLo || k0 > kHi || k1 < kLo || k1 > kHi) {
    return false;
  }
  const uint64_t u =
      (static_cast<uint64_t>(static_cast<uint32_t>(static_cast<int32_t>(k0)))
       << 32) |
      static_cast<uint64_t>(static_cast<uint32_t>(static_cast<int32_t>(k1)));
  *out = static_cast<int64_t>(u);
  return true;
}
bool EvalIntCmp(BO op, int64_t a, int64_t b) {
  return op == BO::kEquals           ? a == b
         : op == BO::kNotEquals      ? a != b
         : op == BO::kLessThan       ? a < b
         : op == BO::kLessThanEquals ? a <= b
         : op == BO::kGreaterThan    ? a > b
                                     : op == BO::kGreaterThanEquals && a >= b;
}
template <typename T>
void SortUnique(Vec<T>& v) {
  rg::sort(v);
  v.erase(std::unique(v.begin(), v.end()), v.end());
}
Opt<Relation> ToOpt(StatusOr<Relation> r) {
  return r.HasValue() ? Opt<Relation>(r.MoveValue()) : nullopt;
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

bool HasOuterRef(const Expr& e, const Schema& local) {
  return e != nullptr && rg::any_of(e->TouchedColumns(), [&](const Col& c) {
           return c.name != "*" && !LocalColumnOffset(local, c);
         });
}

struct CorrelatedEquality {
  slot_t local_slot;
  Col outer_col;
  Expr predicate;
};

Vec<CorrelatedEquality> ExtractCorrEqs(const Exprs& preds,
                                       const Schema& schema) {
  Vec<CorrelatedEquality> out;
  if (schema.ColumnCount() == 0) {
    return out;
  }
  for (const Expr& p : preds) {
    const auto eq = MatchColEq(p);
    if (!eq) {
      continue;
    }
    const auto lo = LocalColumnOffset(schema, *eq->first);
    const auto ro = LocalColumnOffset(schema, *eq->second);
    if (lo.has_value() != ro.has_value()) {
      out.push_back(
          lo ? CorrelatedEquality{.local_slot = static_cast<slot_t>(*lo),
                                  .outer_col = *eq->second,
                                  .predicate = p}
             : CorrelatedEquality{.local_slot = static_cast<slot_t>(*ro),
                                  .outer_col = *eq->first,
                                  .predicate = p});
    }
  }
  return out;
}

bool IsCteRefBySibling(const Stmt& consumer, const Str& name) {
  return rg::any_of(consumer.WithQueries(), [&](const auto& kv) {
    StrSet refs;
    CollectCteBodyOuterRefs(consumer, kv.first, &refs);
    return refs.contains(name);
  });
}

const Stmt* SelectStmtForExists(RT* rt, const Stmt& s, bool exists_only,
                                StmtPtr* holder, bool retain) {
  if (!exists_only) {
    return &s;
  }
  const bool needs_cap = !s.HasLimit() || s.Limit() > 1;
  if (!needs_cap && s.OrderBy().empty()) {
    return &s;
  }
  *holder = std::make_shared<Stmt>(s);
  (*holder)->SetOrderBy({});
  if (needs_cap) {
    (*holder)->SetLimit(1);
    if (rt != nullptr) {
      ++rt->exists_short_circuit_queries;
    }
  }
  if (retain && rt != nullptr) {
    rt->retained_statements.push_back(*holder);
  }
  return holder->get();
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

Exprs CollectWhereAndOn(const Stmt& s) {
  Exprs out = SplitConjuncts(s.WhereClause());
  for (const Src& src : s.Sources()) {
    if (src.join_condition != nullptr) {
      auto on = SplitConjuncts(src.join_condition);
      out.insert(out.end(), on.begin(), on.end());
    }
  }
  return out;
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

bool CollectJoinDomainBounds(Txn& ctx, const Stmt& consumer, const Stmt& part,
                             const Str& name, const CteMap& ctes,
                             const Stmt& body, const Str& output, bool root,
                             size_t* uses, Opt<int64_t>* lo, Opt<int64_t>* hi) {
  if ((!root && !part.WithQueries().empty()) || !NoSetOp(part) ||
      HasClauseSubquery(part)) {
    return false;
  }
  const auto& srcs = part.Sources();
  for (const Src& s : srcs) {
    if (!IsPlainSource(s) || !IsInnerOrCross(s.join_type) ||
        ContainsQuery(s.join_condition) ||
        (s.query &&
         !CollectJoinDomainBounds(ctx, consumer, *s.query, name, ctes, body,
                                  output, false, uses, lo, hi))) {
      return false;
    }
  }
  for (size_t site = 0; site < srcs.size(); ++site) {
    if (srcs[site].query || srcs[site].table != name) {
      continue;
    }
    ++(*uses);
    Vec<Relation> schemas(srcs.size());
    Vec<bool> is_base(srcs.size(), false);
    for (size_t i = 0; i < srcs.size(); ++i) {
      const Src& in = srcs[i];
      if (in.query) {
        return false;
      }
      if (auto cte = ctes.find(in.table); cte != ctes.end()) {
        schemas[i].schema = QualifySrc(in, cte->second->schema);
      } else if (in.table == name) {
        auto d = ResolveDerivedSchema(body);
        if (!d) {
          return false;
        }
        schemas[i].schema = QualifySrc(in, *d);
      } else {
        auto sc = consumer.WithQueries().contains(in.table)
                      ? nullopt
                      : LoadBaseSchema(ctx, in);
        if (!sc) {
          return false;
        }
        is_base[i] = true;
        schemas[i].schema = std::move(*sc);
      }
    }
    const auto preds =
        AnalyzePredicates(CombineConjuncts(CollectWhereAndOn(part)), schemas);
    bool bounded = false;
    for (const PredicateInfo& p : preds) {
      const auto eq =
          (p.resolved && !p.contains_query && p.sources.size() == 2 &&
           p.sources.contains(site) && IsColumnEqualityPredicate(p.expression))
              ? MatchColEq(p.expression)
              : nullopt;
      if (!eq) {
        continue;
      }
      auto [lhs, rhs] = *eq;
      if (!LocalColumnOffset(schemas[site].schema, *lhs)) {
        std::swap(lhs, rhs);
      }
      const size_t first = *p.sources.begin();
      const size_t dim = first == site ? *std::next(p.sources.begin()) : first;
      if (!IdentifierEquals(lhs->name, output) || !is_base[dim]) {
        continue;
      }
      auto stats = ctx.GetStats(srcs[dim].table);
      const auto off = LocalColumnOffset(schemas[dim].schema, *rhs);
      if (!stats.HasValue() || stats.Value()->Rows() > 100000 || !off ||
          !IsSignedInt64(schemas[dim].schema.GetColumn(*off))) {
        continue;
      }
      Exprs local;
      Vec<slot_t> proj{static_cast<slot_t>(*off)};
      for (const PredicateInfo& f : preds) {
        if (f.resolved && !f.contains_query && f.sources.size() == 1 &&
            f.sources.contains(dim) &&
            SafeToReduceEvaluationCountWithSchema(f.expression,
                                                  schemas[dim].schema)) {
          local.push_back(f.expression);
          for (const Col& ref : f.expression->TouchedColumns()) {
            if (auto pos = LocalColumnOffset(schemas[dim].schema, ref)) {
              proj.push_back(static_cast<slot_t>(*pos));
            }
          }
        }
      }
      if (local.empty()) {
        continue;
      }
      SortUnique(proj);
      const auto pslot = static_cast<size_t>(
          rg::find(proj, static_cast<slot_t>(*off)) - proj.begin());
      auto loaded = LoadSource(ctx, srcs[dim], nullptr, {}, &proj, &local);
      if (!loaded.HasValue() || loaded.Value().HasSpill() ||
          loaded.Value().HasColumnarOnly() ||
          loaded.Value().InMemoryRows().size() > 100000) {
        return false;
      }
      for (const Row& row : loaded.Value().InMemoryRows()) {
        const Value& v = row[pslot];
        if (v.IsNull()) {
          continue;
        }
        if (!IsSignedInt64Val(v)) {
          return false;
        }
        const int64_t raw = v.value.int_value;
        *lo = *lo ? std::min(**lo, raw) : raw;
        *hi = *hi ? std::max(**hi, raw) : raw;
      }
      bounded = true;
      break;
    }
    if (!bounded) {
      return false;
    }
  }
  return true;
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

void CollapseDistinctInequalitySelfJoin(Txn* ctx, const Stmt& consumer,
                                        const StmtPtr& grouped) {
  if (ctx == nullptr || grouped == nullptr || grouped->Sources().size() != 2 ||
      grouped->GroupBy().size() != 1 || grouped->SelectList().size() != 1 ||
      grouped->Having() || grouped->Qualify()) {
    return;
  }
  const Src& s0 = grouped->Sources()[0];
  const Src& s1 = grouped->Sources()[1];
  const auto plain = [](const Src& s) {
    return !s.table.empty() && !s.query && IsPlainSource(s) &&
           IsInnerOrCross(s.join_type);
  };
  const Str a0 = SrcQual(s0), a1 = SrcQual(s1);
  if (!plain(s0) || !plain(s1) || !IdentifierEquals(s0.table, s1.table) ||
      IdentifierEquals(a0, a1) ||
      rg::any_of(consumer.WithQueries(), [&](const auto& e) {
        return IdentifierEquals(e.first, s0.table);
      })) {
    return;
  }
  auto tbl = ctx->GetTable(s0.table);
  const Exprs conjs = CollectWhereAndOn(*grouped);
  if (!tbl.HasValue() || tbl.Value() == nullptr || conjs.size() != 2) {
    return;
  }
  const Schema& base = tbl.Value()->GetSchema();
  const Vec<Schema> sides{QualifySchema(base, a0), QualifySchema(base, a1)};
  const auto side_of = [&](const Expr& e) {
    const auto* cn = AsCol(e);
    return cn != nullptr ? ResolveUniqueOwner(sides, *cn) : nullopt;
  };
  Opt<size_t> eq_slot, neq_slot;
  for (const Expr& term : conjs) {
    const auto* bin = AsBin(term);
    if (bin == nullptr) {
      return;
    }
    const auto l = side_of(bin->Left()), r = side_of(bin->Right());
    auto* dst = bin->Op() == BO::kEquals
                    ? &eq_slot
                    : (bin->Op() == BO::kNotEquals ? &neq_slot : nullptr);
    if (!l || !r || l->first == r->first || l->second != r->second ||
        dst == nullptr || dst->has_value()) {
      return;
    }
    *dst = l->second;
  }
  if (!eq_slot || !neq_slot || *eq_slot >= base.ColumnCount() ||
      *neq_slot >= base.ColumnCount() ||
      !IsIntOrDate(base.GetColumn(*neq_slot).Type())) {
    return;
  }
  const auto sel = side_of(grouped->SelectList()[0].expression);
  const auto grp = side_of(grouped->GroupBy()[0]);
  if (!sel || !grp || sel->second != *eq_slot || grp->second != *eq_slot) {
    return;
  }
  const Str out_name = ProjectionName(grouped->SelectList()[0], 0);
  Expr k = ColumnValueExp(Col(a0, base.GetColumn(*eq_slot).Name().name));
  Expr v = ColumnValueExp(Col(a0, base.GetColumn(*neq_slot).Name().name));
  Src single = s0;
  single.join_type = JoinType::kCross;
  single.join_condition.reset();
  grouped->SetSources({std::move(single)});
  grouped->SetSelectList({NamedExpression(out_name, k)});
  grouped->SetGroupBy({k});
  grouped->SetWhereClause(BinaryExpressionExp(
      UnaryExpressionExp(k, UnaryOperation::kIsNotNull), BO::kAnd,
      UnaryExpressionExp(v, UnaryOperation::kIsNotNull)));
  grouped->SetHaving(BinaryExpressionExp(AggregateExpressionExp(AT::kMin, v),
                                         BO::kNotEquals,
                                         AggregateExpressionExp(AT::kMax, v)));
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
                             Txn* context) {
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
  CollapseDistinctInequalitySelfJoin(context, consumer, grouped);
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

ScopedCorrelatedOuter::ScopedCorrelatedOuter(Txn& context,
                                             const Relation& relation)
    : context_(&context) {
  if (RT* rt = context.execution_runtime(); rt != nullptr) {
    saved_relation_ = rt->correlated_outer_relation;
    saved_serial_ = rt->correlated_outer_serial;
    rt->correlated_outer_relation = &relation;
    rt->correlated_outer_serial = ++rt->correlated_outer_serials;
  }
}

ScopedCorrelatedOuter::~ScopedCorrelatedOuter() {
  if (RT* rt = context_->execution_runtime(); rt != nullptr) {
    rt->correlated_outer_relation = saved_relation_;
    rt->correlated_outer_serial = saved_serial_;
  }
}

Opt<ScanRuntimeFilter> CorrelationDomainFilter(const Schema& source_schema,
                                               slot_t local_column,
                                               const Col& outer_column,
                                               const Vec<slot_t>& projection,
                                               const RT& runtime) {
  if (EnvOff("TINYLAMB_DISABLE_CORRELATED_DOMAIN_FILTER") ||
      runtime.correlated_outer_relation == nullptr ||
      local_column >= source_schema.ColumnCount()) {
    return nullopt;
  }
  const VT type = source_schema.GetColumn(local_column).Type();
  const Relation& outer = *runtime.correlated_outer_relation;
  const auto ooff = LocalColumnOffset(outer.schema, outer_column);
  if (!IsIntOrDate(type) || !ooff || *ooff >= outer.schema.ColumnCount() ||
      outer.HasSpill() || outer.TotalRows() == 0 ||
      outer.TotalRows() > 2000000) {
    return nullopt;
  }
  RuntimeFilterBuilder builder;
  const auto observe = [&](const Value& v) {
    if (!v.IsNull() && v.type == type) {
      builder.Observe(v.value.int_value);
    }
  };
  Status st = Status::kSuccess;
  if (outer.HasColumnarOnly()) {
    Value scratch;
    for (const ColumnarChunk& chunk : outer.columnar->chunks) {
      const ColumnarColumn& col = chunk.columns[*ooff];
      for (size_t r = 0; r < chunk.rows; ++r) {
        col.WriteValueInto(r, &scratch);
        observe(scratch);
      }
    }
    st = outer.GetStatus();
  } else {
    st = outer.ForEachRow([&](const Row& row) { observe(row[*ooff]); });
  }
  if (st != Status::kSuccess || builder.overflowed() || builder.empty() ||
      builder.DistinctKeys() > 1000000) {
    return nullopt;
  }
  const auto pit = rg::find(projection, local_column);
  auto group = pit != projection.end() ? builder.Build(false) : nullptr;
  if (group == nullptr) {
    return nullopt;
  }
  return ScanRuntimeFilter{
      .group = std::move(group),
      .column = static_cast<slot_t>(pit - projection.begin()),
      .type = type};
}

bool CacheEntryIsCurrent(const Stmt& statement, RT& runtime) {
  const uint64_t id = statement.RuntimeId();
  auto [memo, mins] =
      runtime.fingerprint_memo.try_emplace(&statement, id, Str{});
  if (mins || memo->second.first != id) {
    memo->second = {id, statement.Fingerprint()};
  }
  const Str& fresh = memo->second.second;
  const auto [it, ins] =
      runtime.cache_fingerprints.try_emplace(&statement, fresh);
  if (!ins && it->second != fresh) {
    it->second = fresh;
    return false;
  }
  return true;
}

void DropCacheEntry(RT& runtime, const Stmt* key) {
  runtime.cache_fingerprints.erase(key);
  runtime.fingerprint_memo.erase(key);
  runtime.uncorrelated_key_memo.erase(key);
  runtime.volatile_memo.erase(key);
  runtime.noncacheable_queries.erase(key);
  runtime.unindexable_queries.erase(key);
}

namespace {

Opt<std::pair<size_t, Schema>> ResolveUniqueBaseSource(Txn& ctx,
                                                       const Stmt& stmt,
                                                       const CteMap& ctes,
                                                       const Col& name) {
  Opt<std::pair<size_t, Schema>> found;
  for (size_t i = 0; i < stmt.Sources().size(); ++i) {
    const Src& s = stmt.Sources()[i];
    if (s.query || s.unnest || s.sample || s.table.empty() ||
        ctes.contains(s.table) || stmt.WithQueries().contains(s.table)) {
      continue;
    }
    auto sc = LoadBaseSchema(ctx, s);
    if (sc && LocalColumnOffset(*sc, name).has_value()) {
      if (found) {
        return nullopt;
      }
      found = std::pair{i, std::move(*sc)};
    }
  }
  return found;
}

std::pair<const void*, uint64_t> MaybeStashBuildDomainFilter(
    Txn& ctx, const Stmt& stmt, const CteMap& ctes) {
  RT& rt = *ctx.execution_runtime();
  std::erase_if(rt.table_key_filters,
                [&](const auto& kv) { return kv.second.OwnedBy(stmt); });
  for (const Expr& pred : SplitConjuncts(stmt.WhereClause())) {
    const auto eq = MatchColEq(pred);
    if (!eq) {
      continue;
    }
    const auto [l, r] = *eq;
    auto ls = ResolveUniqueBaseSource(ctx, stmt, ctes, *l);
    auto rs = ResolveUniqueBaseSource(ctx, stmt, ctes, *r);
    if (ls.has_value() == rs.has_value()) {
      continue;
    }
    if (rt.correlated_outer_relation == nullptr) {
      return {nullptr, 0};
    }
    const std::pair<const void*, uint64_t> dom{rt.correlated_outer_relation,
                                               rt.correlated_outer_serial};
    const auto& [idx, sc] = ls ? *ls : *rs;
    const Src& src = stmt.Sources()[idx];
    const auto loff = LocalColumnOffset(sc, ls ? *l : *r);
    const bool unique_tbl = rg::count_if(stmt.Sources(), [&](const Src& o) {
                              return o.table == src.table;
                            }) == 1;
    if (!loff || !unique_tbl) {
      return dom;
    }
    Vec<slot_t> id(sc.ColumnCount());
    for (size_t i = 0; i < id.size(); ++i) {
      id[i] = static_cast<slot_t>(i);
    }
    if (auto f = CorrelationDomainFilter(sc, static_cast<slot_t>(*loff),
                                         ls ? *r : *l, id, rt)) {
      TableKeyFilter& stored = rt.table_key_filters[TableKeyFilterKey(src)];
      stored = {.filter = f->group,
                .type = f->type,
                .key_count = f->group->DistinctKeys(),
                .column = static_cast<slot_t>(*loff),
                .exact_in = false,
                .source_expr = nullptr};
      stored.SetOwner(stmt);
    }
    return dom;
  }
  return {nullptr, 0};
}

// Lean proof: lean/TinylambOpt/ResearchProofs/IntervalCountSweep.lean (sound)
std::unique_ptr<CI> TryBuildIntervalCountSweep(Txn& ctx, const Stmt& stmt,
                                               const Scope& outer,
                                               const CteMap& ctes,
                                               const RelationPtr& source_cte,
                                               const Schema& peek_schema) {
  if (stmt.Sources().size() != 1 || peek_schema.ColumnCount() == 0 ||
      !stmt.WhereClause() || !IsSimpleScan(stmt) || !stmt.OrderBy().empty() ||
      stmt.SelectList().size() != 1) {
    return nullptr;
  }
  const Src& from = stmt.Sources()[0];
  const Expr& sel = stmt.SelectList()[0].expression;
  if (from.query || from.unnest || from.sample || from.join_condition ||
      from.table.empty() || !sel || sel->Type() != TT::kAggregateExp) {
    return nullptr;
  }
  const auto& agg = sel->AsAggregateExpression();
  if (agg.GetType() != AT::kCount || agg.Distinct() || agg.HasWhereFilter() ||
      agg.NeedsGroupContext() || agg.HasInnerGroupBy() ||
      agg.Having() != AggregateHavingModifier::kNone) {
    return nullptr;
  }
  if (const Expr& ch = agg.Child(); ch != nullptr) {
    const auto* cn = AsCol(ch);
    const bool ok = (cn != nullptr && cn->name == "*") ||
                    (ch->Type() == TT::kConstantValue &&
                     !ch->AsConstantValue().GetValue().IsNull());
    if (!ok) {
      return nullptr;
    }
  }
  struct Bound {
    Col local_col, outer_col;
    bool strict{false};
  };
  Opt<Bound> lo_b, hi_b;
  Exprs local_preds;
  for (const Expr& pred : SplitConjuncts(stmt.WhereClause())) {
    if (pred == nullptr) {
      return nullptr;
    }
    const auto* bin = AsBin(pred);
    const BO op = bin != nullptr ? bin->Op() : BO::kEquals;
    const auto* lhs = bin != nullptr ? AsCol(bin->Left()) : nullptr;
    const auto* rhs = bin != nullptr ? AsCol(bin->Right()) : nullptr;
    if (lhs != nullptr && rhs != nullptr &&
        OneOf(op, BO::kLessThan, BO::kLessThanEquals, BO::kGreaterThan,
              BO::kGreaterThanEquals)) {
      const bool ll = LocalColumnOffset(peek_schema, *lhs).has_value();
      const bool rl = LocalColumnOffset(peek_schema, *rhs).has_value();
      if (ll != rl) {
        const bool is_lo = OneOf(op, BO::kLessThan, BO::kLessThanEquals) == ll;
        auto& dst = is_lo ? lo_b : hi_b;
        if (dst.has_value()) {
          return nullptr;
        }
        dst = Bound{.local_col = ll ? *lhs : *rhs,
                    .outer_col = ll ? *rhs : *lhs,
                    .strict = OneOf(op, BO::kLessThan, BO::kGreaterThan)};
        continue;
      }
    }
    if (ContainsQuery(pred) || ContainsAggregate(pred) ||
        HasOuterRef(pred, peek_schema)) {
      return nullptr;
    }
    local_preds.push_back(pred);
  }
  if (!lo_b || !hi_b || !(lo_b->outer_col == hi_b->outer_col)) {
    return nullptr;
  }
  const auto lp = LocalColumnOffset(peek_schema, lo_b->local_col);
  const auto hp = LocalColumnOffset(peek_schema, hi_b->local_col);
  if (!lp || !hp) {
    return nullptr;
  }
  const Column& lm = peek_schema.GetColumn(*lp);
  const Column& hm = peek_schema.GetColumn(*hp);
  if (lm.Type() != hm.Type() || !IsSignedIntOrDate(lm) || hm.IsUnsigned()) {
    return nullptr;
  }
  const VT ptype = lm.Type();
  Vec<slot_t> proj =
      source_cte ? Vec<slot_t>{} : RequiredColumns(stmt, peek_schema, true);
  auto loaded =
      LoadSource(ctx, from, &outer, ctes, proj.empty() ? nullptr : &proj);
  if (!loaded.HasValue()) {
    return nullptr;
  }
  Relation source = loaded.MoveValue();
  const auto ls = LocalColumnOffset(source.schema, lo_b->local_col);
  const auto hs = LocalColumnOffset(source.schema, hi_b->local_col);
  if (!ls || !hs) {
    return nullptr;
  }
  struct Event {
    int64_t coord{0}, delta{0};
  };
  QueryMemoryCharge sweep_charge;
  if (source.TotalRows() >
          std::numeric_limits<size_t>::max() / (2 * sizeof(Event)) ||
      !sweep_charge.TryAdd(source.TotalRows() * 2 * sizeof(Event))) {
    return nullptr;
  }
  Vec<Event> events;
  events.reserve(source.TotalRows() * 2);
  const CompiledScanFilter filter =
      CompileScanFilter(local_preds, source.schema);
  Status ferr = Status::kSuccess;
  constexpr int64_t kMaxI64 = std::numeric_limits<int64_t>::max();
  const Status ist = source.ForEachRow([&](const Row& row) {
    if (ferr != Status::kSuccess ||
        !MatchScanFilter(row, source.schema, filter, nullptr, ctx, ctes,
                         &ferr)) {
      return;
    }
    const Value& lv = row[static_cast<slot_t>(*ls)];
    const Value& hv = row[static_cast<slot_t>(*hs)];
    if (lv.IsNull() || hv.IsNull()) {
      return;
    }
    if (!MatchesSignedPoint(lv, ptype) || !MatchesSignedPoint(hv, ptype)) {
      ferr = StatusError(StatusCode::kInvalidArgument,
                         "Interval sweep column type mismatch");
      return;
    }
    const int64_t lo = lv.value.int_value, hi = hv.value.int_value;
    if (lo_b->strict && lo == kMaxI64) {
      return;
    }
    const int64_t eff_lo = lo_b->strict ? lo + 1 : lo;
    if (hi_b->strict ? (eff_lo >= hi) : (eff_lo > hi)) {
      return;
    }
    events.push_back({eff_lo, 1});
    if (hi_b->strict || hi < kMaxI64) {
      events.push_back({hi_b->strict ? hi : hi + 1, -1});
    }
  });
  source.ResetContents();
  if (ist != Status::kSuccess || ferr != Status::kSuccess) {
    return nullptr;
  }
  rg::sort(events, {}, &Event::coord);
  auto out = std::make_unique<CI>();
  out->source_cte = source_cte;
  out->has_interval_count_sweep = true;
  out->interval_point_type = ptype;
  out->interval_outer_col = lo_b->outer_col;
  out->interval_checkpoints.reserve(events.size());
  int64_t running = 0;
  for (size_t i = 0; i < events.size();) {
    const int64_t c = events[i].coord;
    while (i < events.size() && events[i].coord == c) {
      running += events[i++].delta;
    }
    if (out->interval_checkpoints.empty()
            ? (running != 0)
            : (out->interval_checkpoints.back().count != running)) {
      out->interval_checkpoints.push_back({c, running});
    }
  }
  return out;
}

CI* LookupCachedCorrelationIndex(RT& rt, const Stmt& stmt,
                                 const RelationPtr& source_cte,
                                 const QuantifiedProbeSpec* qprobe,
                                 const Opt<Value>* qans, const Opt<Value>* sans,
                                 const Status* serr) {
  const auto it = rt.correlated_indexes.find(&stmt);
  if (it == rt.correlated_indexes.end()) {
    return nullptr;
  }
  if (CacheEntryIsCurrent(stmt, rt)) {
    CI* c = it->second.get();
    const bool kind_ok =
        (!c->has_quantified_int_summaries ||
         (qprobe != nullptr && qans != nullptr)) &&
        (!c->has_demand_int_scalars || (sans != nullptr && serr != nullptr)) &&
        (!c->has_interval_count_sweep || sans != nullptr);
    const bool dom_ok =
        c->outer_filter_serial == 0 ||
        (c->outer_filter_relation == rt.correlated_outer_relation &&
         c->outer_filter_serial == rt.correlated_outer_serial);
    if (kind_ok && c->source_cte == source_cte && dom_ok) {
      return c;
    }
  }
  DropCacheEntry(rt, &stmt);
  rt.correlated_indexes.erase(it);
  rt.unindexable_queries.erase(&stmt);
  return nullptr;
}

bool ValidateAndPruneStringDomain(RT& rt, const CI& created, Relation& source,
                                  const void** dom_rel, uint64_t* dom_serial,
                                  bool* out_single_str) {
  *out_single_str = false;
  if (created.local_columns.size() != 1 ||
      source.schema.GetColumn(created.local_columns[0]).Type() !=
          VT::kVarChar) {
    return true;
  }
  const slot_t lcol = created.local_columns[0];
  bool plain = true;
  if (source.ForEachRow([&](const Row& r) {
        plain = plain && (r[lcol].IsNull() || BinaryStringKey(r[lcol]));
      }) != Status::kSuccess ||
      !plain) {
    return false;
  }
  *out_single_str = true;
  const Relation* dom = rt.correlated_outer_relation;
  if (EnvOff("TINYLAMB_DISABLE_CORRELATED_DOMAIN_FILTER") || dom == nullptr ||
      dom->HasSpill() || source.HasSpill() || dom->TotalRows() > 2000000) {
    return true;
  }
  const auto off = LocalColumnOffset(dom->schema, created.outer_columns[0]);
  if (!off) {
    return true;
  }
  std::unordered_set<Str, TransparentStringHash, std::equal_to<>> keys;
  QueryMemoryCharge raw_charge;
  BatchedMemoryCharge batch{.charge = raw_charge};
  bool ok = true;
  const auto add_sv = [&](SV sv) {
    if (keys.emplace(sv).second && !batch.TryAdd(sv.size() + 48)) {
      ok = false;
    }
    return ok;
  };
  const auto add_val = [&](const Value& v) {
    if (v.IsNull()) {
      return true;
    }
    return BinaryStringKey(v) ? add_sv(v.AsStringView()) : (ok = false);
  };
  if (dom->HasColumnarOnly()) {
    Value tmp;
    for (const ColumnarChunk& ch : dom->columnar->chunks) {
      if (!ok) {
        break;
      }
      if (ch.rows == 0 || *off >= ch.columns.size()) {
        continue;
      }
      const ColumnarColumn& col = ch.columns[*off];
      if (!col.is_uniform) {
        for (size_t r = 0; r < ch.rows && ok; ++r) {
          col.WriteValueInto(r, &tmp);
          add_val(tmp);
        }
      } else if (col.type != VT::kNull && col.AnyNonNull(ch.rows)) {
        if (col.type != VT::kVarChar || col.is_interval) {
          ok = false;
          break;
        }
        for (size_t r = 0; r < ch.rows && ok; ++r) {
          if (col.has_null && col.IsNull(r)) {
            continue;
          }
          const SV sv = col.StringAt(r);
          ok = BinaryStringText(sv) && add_sv(sv);
        }
      }
    }
  } else {
    for (const Row& r : dom->InMemoryRows()) {
      if (!add_val(r[*off])) {
        break;
      }
    }
  }
  if (!ok || !batch.Flush()) {
    return true;
  }
  if (!source.EnsureRowsMaterialized().ok() || source.HasSpill()) {
    return false;
  }
  std::erase_if(source.rows, [&](const Row& r) {
    return r[lcol].IsNull() || !keys.contains(r[lcol].AsStringView());
  });
  *dom_rel = dom;
  *dom_serial = rt.correlated_outer_serial;
  ++rt.correlated_domain_filter_builds;
  return true;
}

Exprs ExtractResidualLocalPredicates(const Expr& where,
                                     const Exprs& indexed_eqs,
                                     const Exprs& applied_scan) {
  const auto has = [](const Exprs& v, const Expr& t) {
    return rg::find(v, t) != v.end();
  };
  Exprs out;
  for (const Expr& pred : SplitConjuncts(where)) {
    if (has(indexed_eqs, pred) || has(applied_scan, pred)) {
      continue;
    }
    if (NecessaryDisjunctEqualities(pred).empty()) {
      out.push_back(pred);
      continue;
    }
    Exprs branches;
    for (const Expr& br : SplitDisjuncts(pred)) {
      Exprs rem;
      for (const Expr& term : SplitConjuncts(br)) {
        const auto teq = MatchColEq(term);
        const bool enforced =
            teq && rg::any_of(indexed_eqs, [&](const Expr& eq) {
              const auto& eb = eq->AsBinaryExpression();
              return EqualityPairKey(*teq->first, *teq->second) ==
                     EqualityPairKey(
                         eb.Left()->AsColumnValue().GetColumnName(),
                         eb.Right()->AsColumnValue().GetColumnName());
            });
        if (!enforced) {
          rem.push_back(term);
        }
      }
      branches.push_back(rem.empty() ? ConstantValueExp(Value(1))
                                     : CombineConjuncts(rem));
    }
    out.push_back(CombineDisjuncts(branches));
  }
  return out;
}

struct AggColCompare {
  slot_t a, b;
  BO op;
};

struct AggGroupState {
  Vec<AggregateAccumulator> accumulators;
};

void InitGroupAggs(AggGroupState* g,
                   const Vec<const AggregateExpression*>& exprs,
                   const Vec<AggregateAccumulator::Shape>& shapes) {
  g->accumulators.reserve(exprs.size());
  for (size_t i = 0; i < exprs.size(); ++i) {
    g->accumulators.emplace_back(exprs[i], shapes[i]);
  }
}

bool MatchAggColCompares(const Row& row, const Vec<AggColCompare>& cmps) {
  return rg::all_of(cmps, [&](const AggColCompare& c) {
    const Value& l = row[c.a];
    const Value& r = row[c.b];
    return !l.IsNull() && !r.IsNull() &&
           EvalIntCmp(c.op, l.value.int_value, r.value.int_value);
  });
}

bool TryPackRowTwoInt(const Row& row, const Vec<slot_t>& cols, int64_t* out) {
  return TryPackTwoInt32(IntegerJoinKey(row, cols[0]),
                         IntegerJoinKey(row, cols[1]), out);
}

Str EncodePackedTwoIntKey(const Schema& schema, const Vec<slot_t>& cols,
                          int64_t packed) {
  const auto u = static_cast<uint64_t>(packed);
  const auto k0 = static_cast<int32_t>(static_cast<uint32_t>(u >> 32));
  const auto k1 =
      static_cast<int32_t>(static_cast<uint32_t>(u & 0xFFFFFFFFULL));
  return Row({MakeIntOrDateValue(schema.GetColumn(cols[0]), k0),
              MakeIntOrDateValue(schema.GetColumn(cols[1]), k1)})
      .EncodeMemcomparableFormat();
}

void PropagateCancel(const Status& err, Status* scalar_err) {
  if (err.GetCode() == StatusCode::kQueryCanceled && scalar_err != nullptr) {
    *scalar_err = err;
  }
}

bool TryBuildParallelPreaggGroups(
    Relation& source, const CI& created, const CompiledScanFilter& filter,
    const Vec<AggColCompare>& cmps,
    const Vec<const AggregateExpression*>& agg_exprs,
    const Vec<AggregateAccumulator::Shape>& agg_shapes,
    const Vec<Opt<slot_t>>& child_cols, bool integer_key, bool use_flat,
    IntGroupMapAdapter<AggGroupState>& out_groups,
    const std::function<void(const Row&)>& serial_fn, Status* group_err,
    Status* scalar_err) {
  const size_t nrows = source.TotalRows();
  const size_t workers = ParallelWorkerCount(std::max<size_t>(1, nrows / 4096));
  const WorkerScanFilterPrograms progs =
      workers > 1 ? CompileWorkerFilter(filter, source.schema)
                  : WorkerScanFilterPrograms{};
  if (workers <= 1 || !progs.complete) {
    return false;
  }
  if ((source.HasColumnarOnly() && !source.EnsureRowsMaterialized().ok()) ||
      source.HasSpill() || source.InMemoryRows().size() < nrows) {
    *group_err = Status::kMemoryLimitExceeded;
    return true;
  }
  struct WorkerState {
    IntGroupMapAdapter<AggGroupState> groups;
    Vec<Row> deferred;
  };
  Vec<WorkerState> states(workers);
  for (WorkerState& ws : states) {
    ws.groups.set_use_flat(use_flat);
  }
  Vec<Status> errs(workers, Status::kSuccess);
  std::atomic<size_t> next_chunk{0};
  std::atomic<bool> timed_out{false};
  constexpr size_t kChunk = 8192;
  const size_t nchunks = (nrows + kChunk - 1) / kChunk;
  const std::span<const Row> rows = source.InMemoryRows();
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  const Status par_st = RunParallelTasks(workers, [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
    WorkerState& ws = states[w];
    while (!timed_out.load(std::memory_order_relaxed)) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          ts != Status::kSuccess) {
        errs[w] = ts;
        timed_out.store(true, std::memory_order_relaxed);
        break;
      }
      const size_t ci = next_chunk.fetch_add(1);
      if (ci >= nchunks) {
        break;
      }
      const size_t begin = ci * kChunk;
      const size_t end = std::min({nrows, rows.size(), begin + kChunk});
      for (size_t ri = begin; ri < end; ++ri) {
        const Row& row = rows[ri];
        if (HasNullKey(row, created.local_columns) ||
            !MatchAggColCompares(row, cmps)) {
          continue;
        }
        const int v = MatchScanFilterWorker(row, source.schema, filter, progs);
        if (v != 1) {
          if (v == 2) {
            ws.deferred.push_back(row);
          }
          continue;
        }
        int64_t key = 0;
        if (integer_key) {
          key = IntegerJoinKey(row, created.local_columns[0]);
        } else if (!TryPackRowTwoInt(row, created.local_columns, &key)) {
          ws.deferred.push_back(row);
          continue;
        }
        auto [grp, ins] = ws.groups.TryEmplace(key);
        if (ins) {
          InitGroupAggs(grp, agg_exprs, agg_shapes);
        }
        for (size_t i = 0; i < agg_exprs.size(); ++i) {
          const Status st = IsCountStar(*agg_exprs[i])
                                ? grp->accumulators[i].Add(Value(1))
                                : grp->accumulators[i].Add(row[*child_cols[i]]);
          if (st != Status::kSuccess) {
            errs[w] = st;
            return;
          }
        }
      }
    }
  });
  if (!par_st.ok()) {
    *group_err = par_st;
    return true;
  }
  for (const Status& st : errs) {
    if (st != Status::kSuccess) {
      PropagateCancel(st, scalar_err);
      *group_err = st;
      return true;
    }
  }
  for (WorkerState& ws : states) {
    ws.groups.ForEach([&](int64_t key, AggGroupState& grp) {
      auto [dst, ins] = out_groups.TryEmplace(key);
      if (ins) {
        dst->accumulators = std::move(grp.accumulators);
        return;
      }
      for (size_t i = 0; i < dst->accumulators.size(); ++i) {
        if (grp.accumulators[i].count != 0) {
          if (const Status st = dst->accumulators[i].Merge(grp.accumulators[i]);
              st != Status::kSuccess) {
            *group_err = st;
          }
        }
      }
    });
    if (*group_err != Status::kSuccess) {
      return true;
    }
  }
  for (const WorkerState& ws : states) {
    for (const Row& row : ws.deferred) {
      serial_fn(row);
      if (*group_err != Status::kSuccess) {
        return true;
      }
    }
  }
  return true;
}

bool BuildPreaggregatedCorrelatedIndex(Txn& ctx, const Stmt& stmt,
                                       const CteMap& ctes, Relation& source,
                                       const Exprs& local_preds,
                                       bool single_str_key, bool int_key,
                                       bool two_int_key, bool exists_only,
                                       const Opt<Value>* scalar_ans,
                                       Status* scalar_err, CI* created) {
  created->preaggregated = true;
  Vec<const AggregateExpression*> agg_exprs;
  std::unordered_set<const AggregateExpression*> seen_aggs;
  for (const NamedExpression& it : stmt.SelectList()) {
    CollectAggregates(it.expression, &agg_exprs, &seen_aggs);
  }
  CollectAggregates(stmt.Having(), &agg_exprs, &seen_aggs);
  Vec<AggregateAccumulator::Shape> agg_shapes;
  Vec<Opt<slot_t>> child_cols(agg_exprs.size());
  agg_shapes.reserve(agg_exprs.size());
  for (size_t i = 0; i < agg_exprs.size(); ++i) {
    const auto* a = agg_exprs[i];
    agg_shapes.push_back(AggregateAccumulator::AnalyzeShape(a, &source.schema));
    if (const auto* cn = IsCountStar(*a) ? nullptr : AsCol(a->Child())) {
      child_cols[i] = LocalColumnOffset(source.schema, *cn);
    }
  }
  const bool use_flat = !EnvOff("TINYLAMB_DISABLE_FLAT_GROUP_MAP");
  IntGroupMapAdapter<AggGroupState> int_groups{use_flat};
  std::unordered_map<Str, AggGroupState> str_groups;
  std::unordered_map<Str, AggGroupState, TransparentStringHash,
                     TransparentStringEqual>
      raw_str_groups;
  const bool scalar_shape =
      scalar_ans != nullptr && !exists_only && stmt.SelectList().size() == 1 &&
      !stmt.AsStruct() && !stmt.HasLimit() && stmt.Offset() == 0 &&
      created->cache_outer_columns.size() == created->outer_columns.size();
  const bool can_str = scalar_shape && single_str_key;

  const bool peek_off = EnvOff("TINYLAMB_DISABLE_AGG_COLUMN_PEEK");
  Vec<AggColCompare> cmps;
  Exprs residual;
  residual.reserve(local_preds.size());
  for (const Expr& pred : local_preds) {
    const auto* bin = peek_off ? nullptr : AsBin(pred);
    const auto* lc = (bin != nullptr && IsComparison(bin->Op()))
                         ? AsCol(bin->Left())
                         : nullptr;
    const auto* rc = lc != nullptr ? AsCol(bin->Right()) : nullptr;
    if (lc != nullptr && rc != nullptr) {
      const auto a = LocalColumnOffset(source.schema, *lc);
      const auto b = LocalColumnOffset(source.schema, *rc);
      if (a && b) {
        const Column& ca = source.schema.GetColumn(*a);
        const Column& cb = source.schema.GetColumn(*b);
        if (ca.Type() == cb.Type() && IsSignedIntOrDate(ca) &&
            !cb.IsUnsigned()) {
          cmps.push_back(
              {static_cast<slot_t>(*a), static_cast<slot_t>(*b), bin->Op()});
          continue;
        }
      }
    }
    residual.push_back(pred);
  }
  const CompiledScanFilter filter = CompileScanFilter(residual, source.schema);
  const Expr& sel0 = stmt.SelectList()[0].expression;
  bool direct_ext = scalar_shape && int_key && source.TotalRows() < 16384 &&
                    !stmt.Having() && agg_exprs.size() == 1 &&
                    sel0.get() == agg_exprs[0] && child_cols[0].has_value();
  bool direct_min = false;
  if (direct_ext) {
    const auto& a = *agg_exprs[0];
    direct_min = a.GetType() == AT::kMin;
    direct_ext = (direct_min || a.GetType() == AT::kMax) &&
                 !agg_shapes[0].needs_buffer && !a.Distinct() &&
                 !a.WhereFilter() && !a.SecondaryArg() &&
                 a.TrailingArgs().empty();
  }
  const bool no_par_cd = EnvOff("TINYLAMB_DISABLE_PARALLEL_COUNT_DISTINCT");
  bool try_par = (int_key || two_int_key) && !source.HasSpill() &&
                 source.TotalRows() >= 16384;
  for (size_t i = 0; try_par && i < agg_exprs.size(); ++i) {
    const auto& a = *agg_exprs[i];
    const AT t = a.GetType();
    try_par = OneOf(t, AT::kCount, AT::kSum, AT::kAvg, AT::kMin, AT::kMax) &&
              (IsCountStar(a) ||
               (child_cols[i].has_value() && !a.WhereFilter() &&
                a.Having() == AggregateHavingModifier::kNone &&
                a.InnerOrderBy().empty() && !a.SecondaryArg() &&
                (!a.Distinct() || (!no_par_cd && t == AT::kCount)) &&
                a.TrailingArgs().empty()));
  }

  Status gerr{Status::kSuccess};
  const auto accum_one = [&](const Row& row) {
    if (HasNullKey(row, created->local_columns) ||
        !MatchAggColCompares(row, cmps) ||
        !MatchScanFilter(row, source.schema, filter, nullptr, ctx, ctes,
                         &gerr)) {
      return;
    }
    if (direct_ext) {
      Value* ext = created->preagg_int_scalars.TryEmplaceCharged(
          IntegerJoinKey(row, created->local_columns[0]),
          created->build_charge);
      if (ext == nullptr) {
        gerr = Status::kMemoryLimitExceeded;
        return;
      }
      const Value& v = row[*child_cols[0]];
      if (v.IsNull()) {
        return;
      }
      if (v.type == VT::kDouble && std::isnan(v.value.double_value)) {
        *ext = Value(std::numeric_limits<double>::quiet_NaN());
      } else if ((ext->type != VT::kDouble ||
                  !std::isnan(ext->value.double_value)) &&
                 (ext->IsNull() || (direct_min ? v < *ext : *ext < v))) {
        *ext = v;
      }
      return;
    }
    AggGroupState* grp = nullptr;
    int64_t ik = 0;
    if (int_key) {
      grp =
          int_groups.TryEmplace(IntegerJoinKey(row, created->local_columns[0]))
              .first;
    } else if (two_int_key &&
               TryPackRowTwoInt(row, created->local_columns, &ik)) {
      grp = int_groups.TryEmplace(ik).first;
    } else if (can_str) {
      const SV sv = row[created->local_columns[0]].AsStringView();
      auto it = raw_str_groups.find(sv);
      if (it == raw_str_groups.end()) {
        it = raw_str_groups.emplace(Str(sv), AggGroupState{}).first;
      }
      grp = &it->second;
    } else {
      grp = &str_groups[EncodeJoinKey(row, created->local_columns)];
    }
    if (grp->accumulators.empty()) {
      InitGroupAggs(grp, agg_exprs, agg_shapes);
    }
    const Scope sc{.row = &row, .schema = &source.schema, .outer = nullptr};
    const auto eval = [&](const Expr& e, Value* dst) {
      if (gerr != Status::kSuccess) {
        return false;
      }
      StatusOr<Value> v = TryEvaluate(e, sc, nullptr, ctx, ctes);
      if (!v.HasValue()) {
        gerr = v.GetStatus();
        return false;
      }
      *dst = v.MoveValue();
      return true;
    };
    for (size_t i = 0; i < agg_exprs.size(); ++i) {
      const auto& a = *agg_exprs[i];
      if (a.WhereFilter()) {
        Value keep;
        if (!eval(a.WhereFilter(), &keep)) {
          return;
        }
        if (!Truthy(keep)) {
          continue;
        }
      }
      if (IsCountStar(a)) {
        if (const Status st = grp->accumulators[i].Add(Value(1)); !st.ok()) {
          gerr = st;
          return;
        }
        continue;
      }
      AggregateInput in;
      if (child_cols[i]) {
        in.value = row[*child_cols[i]];
      } else if (!eval(a.Child(), &in.value)) {
        return;
      }
      if (a.Having() != AggregateHavingModifier::kNone && a.HavingCondition() &&
          !eval(a.HavingCondition(), &in.condition)) {
        return;
      }
      for (const auto& term : a.InnerOrderBy()) {
        Value k;
        if (!eval(term.expression, &k)) {
          return;
        }
        in.order_keys.push_back(std::move(k));
      }
      if (a.GetType() == AT::kStringAgg && a.SecondaryArg() &&
          !eval(a.SecondaryArg(), &in.auxiliary)) {
        return;
      }
      for (const Expr& extra : a.TrailingArgs()) {
        if (extra != nullptr) {
          Value tr;
          if (!eval(extra, &tr)) {
            return;
          }
          in.trailing_values.push_back(std::move(tr));
        }
      }
      if (const Status st = grp->accumulators[i].Add(std::move(in)); !st.ok()) {
        gerr = st;
        return;
      }
    }
  };

  const bool ran_par = try_par && TryBuildParallelPreaggGroups(
                                      source, *created, filter, cmps, agg_exprs,
                                      agg_shapes, child_cols, int_key, use_flat,
                                      int_groups, accum_one, &gerr, scalar_err);
  if (!ran_par && gerr.ok()) {
    if (source.HasColumnarOnly()) {
      const auto req = RequiredColumns(stmt, source.schema, true);
      Row scratch;
      scratch.values_.resize(source.schema.ColumnCount());
      for (const auto& ch : source.columnar->chunks) {
        for (size_t r = 0; r < ch.rows; ++r) {
          for (const slot_t c : req) {
            ch.columns[c].WriteValueInto(r, &scratch.values_[c]);
          }
          accum_one(scratch);
          if (!gerr.ok()) {
            return false;
          }
        }
      }
    } else if (source.ForEachRow(accum_one) != Status::kSuccess) {
      return false;
    }
  }
  if (!gerr.ok()) {
    return false;
  }

  const Schema src_schema = source.schema;
  source.ResetContents();
  if (direct_ext) {
    created->has_preagg_int_scalars = true;
    created->preagg_empty_has_row = true;
    created->preagg_empty_scalar = Value();
    return true;
  }

  const bool can_int =
      scalar_shape && (int_key || (two_int_key && str_groups.empty()));
  const bool single_no_having = !stmt.Having() && agg_exprs.size() == 1;
  const bool fast_bare =
      single_no_having && sel0 != nullptr && sel0.get() == agg_exprs[0];
  bool fast_op = false, fast_left = false;
  BO fast_bo = BO::kMultiply;
  double fast_c = 0.0;
  if (const auto* bin =
          (!fast_bare && single_no_having) ? AsBin(sel0) : nullptr;
      bin != nullptr &&
      OneOf(bin->Op(), BO::kMultiply, BO::kAdd, BO::kSubtract) && bin->Left() &&
      bin->Right()) {
    const Value* cv = nullptr;
    if (bin->Left()->Type() == TT::kConstantValue &&
        bin->Right().get() == agg_exprs[0]) {
      cv = &bin->Left()->AsConstantValue().GetValue();
      fast_left = true;
    } else if (bin->Right()->Type() == TT::kConstantValue &&
               bin->Left().get() == agg_exprs[0]) {
      cv = &bin->Right()->AsConstantValue().GetValue();
    }
    if (cv != nullptr && !cv->IsNull() && !cv->IsUnsigned() &&
        OneOf(cv->type, VT::kDouble, VT::kInt64)) {
      fast_c = cv->type == VT::kDouble
                   ? cv->value.double_value
                   : static_cast<double>(cv->value.int_value);
      fast_op = std::isfinite(fast_c);
      fast_bo = bin->Op();
    }
  }

  const auto finish_having = [&](AggGroupState& grp, AggregateResultMap* map,
                                 const Scope& gsc) -> bool {
    map->reserve(grp.accumulators.size());
    for (AggregateAccumulator& acc : grp.accumulators) {
      auto fin = acc.TryFinish();
      if (!fin.HasValue()) {
        gerr = fin.GetStatus();
        return false;
      }
      map->emplace(acc.expression, fin.MoveValue());
    }
    if (!stmt.Having()) {
      return true;
    }
    auto pass = TryEvaluate(stmt.Having(), gsc, map, ctx, ctes);
    if (!pass.HasValue()) {
      gerr = pass.GetStatus();
      return false;
    }
    return Truthy(pass.Value());
  };

  if (can_int || can_str) {
    const auto eval_scalar = [&](AggGroupState& grp, bool* kept) -> Value {
      *kept = false;
      if (grp.accumulators.size() == 1 && (fast_bare || fast_op)) {
        auto fin = grp.accumulators[0].TryFinish();
        if (!fin.HasValue()) {
          gerr = fin.GetStatus();
          return {};
        }
        if (fast_bare) {
          *kept = true;
          return fin.MoveValue();
        }
        const Value& fv = fin.Value();
        if (fv.IsNull()) {
          *kept = true;
          return {};
        }
        if (fv.type == VT::kDouble && std::isfinite(fv.value.double_value)) {
          const double a = fast_left ? fast_c : fv.value.double_value;
          const double b = fast_left ? fv.value.double_value : fast_c;
          const double r = fast_bo == BO::kMultiply
                               ? a * b
                               : (fast_bo == BO::kAdd ? a + b : a - b);
          if (std::isfinite(r)) {
            *kept = true;
            return Value(r);
          }
        }
      }
      AggregateResultMap map;
      Row rep;
      const Scope gsc{.row = &rep, .schema = &src_schema, .outer = nullptr};
      if (!finish_having(grp, &map, gsc)) {
        return {};
      }
      auto v = TryEvaluate(sel0, gsc, &map, ctx, ctes);
      if (!v.HasValue()) {
        gerr = v.GetStatus();
        return {};
      }
      *kept = true;
      return v.MoveValue();
    };
    AggGroupState empty_grp;
    empty_grp.accumulators.reserve(agg_exprs.size());
    for (const auto* a : agg_exprs) {
      empty_grp.accumulators.emplace_back(a, &src_schema);
    }
    bool empty_kept = false;
    Value empty_val = eval_scalar(empty_grp, &empty_kept);
    if (!gerr.ok()) {
      return false;
    }
    created->preagg_empty_has_row = empty_kept;
    created->preagg_empty_scalar = empty_kept ? std::move(empty_val) : Value();
    if (can_int) {
      created->has_preagg_int_scalars = true;
      created->preagg_two_int_key = two_int_key;
      int_groups.ForEach([&](int64_t key, AggGroupState& grp) {
        if (!gerr.ok()) {
          return;
        }
        bool kept = false;
        Value stored = eval_scalar(grp, &kept);
        if (!gerr.ok()) {
          return;
        }
        Value* slot = created->preagg_int_scalars.TryEmplaceCharged(
            key, created->build_charge);
        if (slot == nullptr ||
            (stored.type == VT::kVarChar &&
             !created->build_charge.TryAdd(EstimateScalarValueBytes(stored)))) {
          gerr = Status::kMemoryLimitExceeded;
          return;
        }
        *slot = std::move(stored);
      });
    } else {
      created->has_preagg_str_scalars = true;
      created->preagg_str_scalars.reserve(raw_str_groups.size() + 16);
      BatchedMemoryCharge batch{.charge = created->build_charge};
      for (auto& [key, grp] : raw_str_groups) {
        bool kept = false;
        Value stored = eval_scalar(grp, &kept);
        if (!gerr.ok()) {
          break;
        }
        if (!batch.TryAdd(key.size() + 64 + EstimateScalarValueBytes(stored))) {
          gerr = Status::kMemoryLimitExceeded;
          break;
        }
        created->preagg_str_scalars.emplace(key, std::move(stored));
      }
      if (gerr.ok() && !batch.Flush()) {
        gerr = Status::kMemoryLimitExceeded;
      }
    }
    return gerr.ok();
  }

  Vec<Str> emit_names(stmt.SelectList().size());
  for (size_t i = 0; i < stmt.SelectList().size(); ++i) {
    emit_names[i] = ProjectionName(stmt.SelectList()[i], i);
  }
  RelationPtr rejected;
  const auto emit = [&](const Str& key, AggGroupState& grp) {
    if (!gerr.ok()) {
      return;
    }
    AggregateResultMap map;
    Row rep;
    const Scope gsc{.row = &rep, .schema = &src_schema, .outer = nullptr};
    const bool kept = finish_having(grp, &map, gsc);
    if (!gerr.ok()) {
      return;
    }
    Vec<Value> vals;
    if (kept) {
      vals.reserve(stmt.SelectList().size());
      for (const NamedExpression& it : stmt.SelectList()) {
        auto v = TryEvaluate(it.expression, gsc, &map, ctx, ctes);
        if (!v.HasValue()) {
          gerr = v.GetStatus();
          return;
        }
        vals.push_back(v.MoveValue());
      }
    }
    if (exists_only) {
      if (!created->build_charge.TryAdd(key.size() + 16)) {
        gerr = Status::kMemoryLimitExceeded;
        return;
      }
      created->cached_exists_results.emplace(key, kept);
      return;
    }
    RelationPtr rel;
    if (!kept) {
      if (!rejected) {
        Vec<Column> cols;
        cols.reserve(emit_names.size());
        for (const auto& nm : emit_names) {
          cols.emplace_back(nm, VT::kNull);
        }
        rejected = std::make_shared<Relation>();
        rejected->schema = Schema("", std::move(cols));
      }
      rel = rejected;
    } else {
      Vec<Column> cols;
      cols.reserve(vals.size());
      for (size_t i = 0; i < vals.size(); ++i) {
        cols.emplace_back(emit_names[i], ValueTypeOf(vals[i]));
        cols.back().SetUnsigned(vals[i].IsUnsigned());
      }
      rel = std::make_shared<Relation>();
      rel->schema = Schema("", std::move(cols));
      rel->AddRow(Row(std::move(vals)));
      rel->FreezeSharedRows();
    }
    if (!created->build_charge.TryAdd(key.size() + 64)) {
      gerr = Status::kMemoryLimitExceeded;
      return;
    }
    created->cached_results.emplace(key, std::move(rel));
  };
  if (int_key) {
    const Column& lc = src_schema.GetColumn(created->local_columns[0]);
    int_groups.ForEach([&](int64_t k, AggGroupState& g) {
      emit(MakeIntOrDateValue(lc, k).EncodeMemcomparableFormat(), g);
    });
  } else {
    if (two_int_key) {
      int_groups.ForEach([&](int64_t k, AggGroupState& g) {
        emit(EncodePackedTwoIntKey(src_schema, created->local_columns, k), g);
      });
    }
    for (auto& [k, g] : str_groups) {
      emit(k, g);
    }
  }
  return gerr.ok();
}

template <typename Fn>
bool ForEachFilteredCorrRow(Txn& ctx, const CteMap& ctes, Relation& source,
                            CI* created, const Exprs& preds, Status* out_err,
                            Fn&& fn) {
  const CompiledScanFilter filter = CompileScanFilter(preds, source.schema);
  BatchedMemoryCharge batch{.charge = created->build_charge};
  const Status iter = source.ForEachRow([&](const Row& row) {
    if (!out_err->ok() || HasNullKey(row, created->local_columns) ||
        (!preds.empty() && !MatchScanFilter(row, source.schema, filter, nullptr,
                                            ctx, ctes, out_err))) {
      return;
    }
    fn(row, batch, out_err);
  });
  if (out_err->ok() && !batch.Flush()) {
    *out_err = Status::kMemoryLimitExceeded;
  }
  return iter.ok() && out_err->ok();
}

bool BuildResidualExistsIndex(Txn& ctx, const Stmt& stmt, const CteMap& ctes,
                              Relation& source, const Exprs& build_preds,
                              const Exprs& local_preds,
                              const Exprs& applied_scan, const void* dom_rel,
                              uint64_t dom_serial, CI* created) {
  RT& rt = *ctx.execution_runtime();
  const Src& from = stmt.Sources()[0];
  const bool shareable = !EnvOff("TINYLAMB_DISABLE_SHARED_EXISTS_BUILD") &&
                         !source.HasSpill() && stmt.Sources().size() == 1 &&
                         !from.query && !from.table.empty() &&
                         created->local_columns.size() == 1;
  Str skey;
  if (shareable) {
    skey = from.table;
    for (size_t i = 0; i < source.schema.ColumnCount(); ++i) {
      skey.push_back('\x1f');
      skey += source.schema.GetColumn(i).Name().name;
    }
    for (const slot_t lc : created->local_columns) {
      skey.push_back('\x1e');
      skey += source.schema.GetColumn(lc).Name().name;
    }
    for (const Col& oc : created->outer_columns) {
      skey.push_back('\x1d');
      skey += oc.ToString();
    }
  }
  const auto sh = shareable ? rt.shared_exists_builds.find(skey)
                            : rt.shared_exists_builds.end();
  if (sh != rt.shared_exists_builds.end() &&
      (sh->second.outer_filter_relation == nullptr ||
       (sh->second.outer_filter_relation == rt.correlated_outer_relation &&
        sh->second.outer_filter_serial == rt.correlated_outer_serial))) {
    created->shared_int_rows = sh->second.rows;
    created->outer_filter_relation = sh->second.outer_filter_relation;
    created->outer_filter_serial = sh->second.outer_filter_serial;
    created->exists_residual_predicates = local_preds;
    created->exists_residual_predicates.insert(
        created->exists_residual_predicates.end(), applied_scan.begin(),
        applied_scan.end());
    ++rt.shared_exists_build_reuses;
    return true;
  }
  if (!created->build_charge.TryAdd(source.TotalRows() *
                                    sizeof(std::pair<int64_t, Row>))) {
    return false;
  }
  created->int_rows.reserve(source.TotalRows());
  Status err = Status::kSuccess;
  if (!ForEachFilteredCorrRow(
          ctx, ctes, source, created, build_preds, &err,
          [&](const Row& row, BatchedMemoryCharge& batch, Status* st) {
            if (!batch.TryAdd(EstimateRowBytes(row))) {
              *st = Status::kMemoryLimitExceeded;
              return;
            }
            created->int_rows.emplace_back(
                IntegerJoinKey(row, created->local_columns.front()), row);
          })) {
    return false;
  }
  rg::sort(created->int_rows, {}, &std::pair<int64_t, Row>::first);
  if (shareable && build_preds.empty() && applied_scan.empty() &&
      rt.shared_exists_builds.size() < RT::kMaxSharedExistsBuilds &&
      rt.shared_exists_retained_rows + created->int_rows.size() <=
          RT::kMaxSharedExistsRetainedRows) {
    auto rows =
        std::make_shared<const CI::IntRowVec>(std::move(created->int_rows));
    const size_t nrows = rows->size();
    created->shared_int_rows = rows;
    if (rt.shared_exists_builds
            .emplace(std::move(skey),
                     RT::SharedExistsBuild{.schema = source.schema,
                                           .rows = std::move(rows),
                                           .outer_filter_relation = dom_rel,
                                           .outer_filter_serial = dom_serial})
            .second) {
      rt.shared_exists_retained_rows += nrows;
    }
  }
  return true;
}

bool HasOnlyCorrOuterRefs(const CI& idx) {
  return rg::all_of(idx.cache_outer_columns, [&](const Col& c) {
    return rg::find(idx.outer_columns, c) != idx.outer_columns.end();
  });
}

Opt<size_t> SimpleSingleIntProjSlot(const Stmt& stmt, const Schema& schema,
                                    bool simple_single_int, bool agg_only) {
  if (!simple_single_int || agg_only || !stmt.OrderBy().empty() ||
      stmt.SelectList().size() != 1) {
    return nullopt;
  }
  const auto* cn = AsCol(stmt.SelectList()[0].expression);
  return (cn != nullptr && cn->name != "*") ? LocalColumnOffset(schema, *cn)
                                            : nullopt;
}

bool BuildGenericCorrelatedIndex(Txn& ctx, const CteMap& ctes, Relation& source,
                                 const Exprs& preds, Status* scalar_err,
                                 CI* created) {
  size_t seen = 0;
  Status err = Status::kSuccess;
  BatchedMemoryCharge batch{.charge = created->build_charge};
  const Status iter = source.ForEachRow([&](const Row& row) {
    if (!err.ok()) {
      return;
    }
    if ((seen++ & 4095U) == 0) {
      if (const Status ts = Transaction::CheckThreadStatementTimeout();
          !ts.ok()) {
        err = ts;
        return;
      }
    }
    if (HasNullKey(row, created->local_columns)) {
      return;
    }
    const Scope sc{.row = &row, .schema = &source.schema, .outer = nullptr};
    for (const Expr& pred : preds) {
      auto keep = TryEvaluate(pred, sc, nullptr, ctx, ctes);
      if (!keep.HasValue()) {
        err = keep.GetStatus();
        return;
      }
      if (!Truthy(keep.Value())) {
        return;
      }
    }
    const Str key = EncodeJoinKey(row, created->local_columns);
    if (!batch.TryAdd(key.size() + 64 + EstimateRowBytes(row))) {
      err = Status::kMemoryLimitExceeded;
      return;
    }
    created->rows.emplace(key, row);
  });
  if (err.ok() && !batch.Flush()) {
    err = Status::kMemoryLimitExceeded;
  }
  if (!iter.ok() || !err.ok()) {
    PropagateCancel(err, scalar_err);
    return false;
  }
  return true;
}

struct OuterKeys {
  std::array<StatusOr<Value>, 2> owned{Status::kSuccess, Status::kSuccess};
  std::array<const Value*, 2> ptrs{};
  bool cached{false};

  bool Load(const Scope& outer, CI& idx, size_t nkeys, bool interval = false) {
    const auto col_at = [&](size_t i) -> const Col& {
      return interval ? idx.interval_outer_col : idx.outer_columns[i];
    };
    if (outer.outer == nullptr && outer.row != nullptr &&
        outer.schema != nullptr) {
      if (idx.cached_outer_schema != outer.schema) {
        idx.cached_outer_schema = outer.schema;
        idx.cached_outer_slots_valid = true;
        for (size_t i = 0; i < nkeys; ++i) {
          const auto off = LocalColumnOffset(*outer.schema, col_at(i));
          if (!off || *off >= outer.schema->ColumnCount()) {
            idx.cached_outer_slots_valid = false;
            break;
          }
          const Column& oc = outer.schema->GetColumn(*off);
          const bool ok =
              interval
                  ? (oc.Type() == idx.interval_point_type &&
                     (idx.interval_point_type == VT::kDate || !oc.IsUnsigned()))
                  : (oc.Type() ==
                         idx.schema.GetColumn(idx.local_columns[i]).Type() &&
                     oc.IsUnsigned() ==
                         idx.schema.GetColumn(idx.local_columns[i])
                             .IsUnsigned());
          if (!ok) {
            idx.cached_outer_slots_valid = false;
            break;
          }
          idx.cached_outer_slots[i] = static_cast<slot_t>(*off);
        }
      }
      cached = idx.cached_outer_slots_valid;
    }
    for (size_t i = 0; i < nkeys; ++i) {
      if (cached && idx.cached_outer_slots[i] < outer.row->Count()) {
        ptrs[i] = &(*outer.row)[idx.cached_outer_slots[i]];
        continue;
      }
      owned[i] = TryLookup(col_at(i), outer);
      if (!owned[i].HasValue()) {
        return false;
      }
      ptrs[i] = &owned[i].Value();
    }
    return true;
  }
};

Relation ReplyExists(const Schema& schema, RT* rt, bool exists_only,
                     Opt<bool>* exists_ans, bool present) {
  if (exists_only && exists_ans != nullptr) {
    *exists_ans = present;
    return Relation{};
  }
  Relation rel = rt != nullptr ? Relation(rt) : Relation();
  rel.schema = schema;
  if (present) {
    rel.AddRow(Row(Vec<Value>(schema.ColumnCount())));
  }
  return rel;
}

template <typename SetT, typename KeyT>
void TrackParamKey(SetT& set, const KeyT& key) {
  if (set.size() < CI::kMaxTrackedParamKeys) {
    set.insert(key);
  }
}

// Lean proof: lean/TinylambOpt/ResearchProofs/IntervalCountSweep.lean (sound)
Opt<Relation> ProbeIntervalSweep(RT& rt, CI& idx, const Scope& outer,
                                 Opt<Value>* scalar_ans) {
  if (scalar_ans == nullptr) {
    return nullopt;
  }
  OuterKeys ok;
  if (!ok.Load(outer, idx, 1, true)) {
    return nullopt;
  }
  const Value& probe = *ok.ptrs[0];
  if (probe.IsNull()) {
    *scalar_ans = Value(int64_t{0});
    return Relation{};
  }
  if (!MatchesSignedPoint(probe, idx.interval_point_type)) {
    return nullopt;
  }
  const auto& cps = idx.interval_checkpoints;
  const auto it = rg::upper_bound(cps, probe.value.int_value, {},
                                  &CI::IntervalCheckpoint::coord);
  ++rt.correlated_result_cache_hits;
  *scalar_ans = Value(it == cps.begin() ? 0 : std::prev(it)->count);
  return Relation{};
}

Opt<Relation> ProbeQuantifiedOrDemand(RT& rt, CI& idx, const Scope& outer,
                                      const QuantifiedProbeSpec* qprobe,
                                      Opt<Value>* qans, Opt<Value>* sans,
                                      Status* serr) {
  OuterKeys ok;
  if (!ok.Load(outer, idx, 1)) {
    return nullopt;
  }
  const Value& v0 = *ok.ptrs[0];
  const bool cached = ok.cached;
  if (v0.IsNull()) {
    idx.null_parameter_seen = true;
    if (idx.has_quantified_int_summaries) {
      *qans = Value(qprobe->mode == QuantifierMode::kAll);
    } else {
      *sans = Value();
    }
    return Relation{};
  }
  if (!cached &&
      !IsIntOrDateValueForCol(idx.schema.GetColumn(idx.local_columns[0]), v0)) {
    return nullopt;
  }
  if (idx.has_quantified_int_summaries) {
    // Lean proof: lean/TinylambOpt/ResearchProofs/QuantifiedRangeSummary.lean
    const auto* e = idx.quantified_int_summaries.Find(v0.value.int_value);
    ++rt.correlated_result_cache_hits;
    if (e == nullptr) {
      *qans = Value(qprobe->mode == QuantifierMode::kAll);
      return Relation{};
    }
    const Value& tv = qprobe->test_value;
    if (!e->has_non_null || tv.IsNull()) {
      *qans = Value();
      return Relation{};
    }
    const BO op = qprobe->op;
    const bool is_lt = OneOf(op, BO::kLessThan, BO::kLessThanEquals);
    if (!MatchesSignedPoint(tv, idx.quantified_value_type) ||
        (!is_lt && !OneOf(op, BO::kGreaterThan, BO::kGreaterThanEquals))) {
      return nullopt;
    }
    const bool is_any = qprobe->mode == QuantifierMode::kAny;
    const int64_t bound = (is_any == is_lt) ? e->max_val : e->min_val;
    const bool decided = EvalIntCmp(op, tv.value.int_value, bound) == is_any;
    *qans = decided ? Value(is_any) : (e->has_null ? Value() : Value(!is_any));
    return Relation{};
  }
  // Lean proof: lean/TinylambOpt/ResearchProofs/DemandScalar.lean (sound)
  const auto* hit = idx.demand_int_scalars.Find(v0.value.int_value);
  ++rt.correlated_result_cache_hits;
  if (hit == nullptr) {
    *sans = Value();
  } else if (hit->many) {
    *serr = StatusError(StatusCode::kInvalidArgument,
                        "Scalar subquery produced more than one row");
  } else {
    *sans = hit->value;
  }
  return Relation{};
}

enum class PreaggProbeStatus { kHandled, kFallback, kNextPath };

PreaggProbeStatus ProbePreaggScalars(RT& rt, CI& idx, const Scope& outer,
                                     Opt<Value>* sans) {
  const size_t nkeys =
      (idx.has_preagg_int_scalars && idx.preagg_two_int_key) ? 2U : 1U;
  OuterKeys ok;
  if (!ok.Load(outer, idx, nkeys)) {
    return PreaggProbeStatus::kFallback;
  }
  const auto reply_null = [&]() {
    idx.null_parameter_seen = true;
    *sans = idx.preagg_empty_scalar;
    return PreaggProbeStatus::kHandled;
  };
  const auto reply_hit = [&](const Value* hit) {
    if (hit != nullptr) {
      ++rt.correlated_result_cache_hits;
      *sans = *hit;
    } else {
      *sans = idx.preagg_empty_scalar;
    }
    return PreaggProbeStatus::kHandled;
  };
  if (idx.has_preagg_str_scalars) {
    const Value& v0 = *ok.ptrs[0];
    if (v0.IsNull()) {
      return reply_null();
    }
    if (!BinaryStringKey(v0)) {
      return PreaggProbeStatus::kFallback;
    }
    const SV sv = v0.AsStringView();
    if (!idx.preagg_seen_str_keys.contains(sv)) {
      idx.preagg_seen_str_keys.emplace(sv);
      ++idx.preagg_distinct_keys;
    }
    const auto it = idx.preagg_str_scalars.find(sv);
    return reply_hit(it != idx.preagg_str_scalars.end() ? &it->second
                                                        : nullptr);
  }
  for (size_t i = 0; !ok.cached && i < nkeys; ++i) {
    if (!ok.ptrs[i]->IsNull() &&
        !IsIntOrDateValueForCol(idx.schema.GetColumn(idx.local_columns[i]),
                                *ok.ptrs[i])) {
      return PreaggProbeStatus::kFallback;
    }
  }
  if (ok.ptrs[0]->IsNull() || (nkeys == 2 && ok.ptrs[1]->IsNull())) {
    return reply_null();
  }
  int64_t k = ok.ptrs[0]->value.int_value;
  if (nkeys == 2 && !TryPackTwoInt32(k, ok.ptrs[1]->value.int_value, &k)) {
    return PreaggProbeStatus::kNextPath;
  }
  bool first = false;
  idx.preagg_seen_keys.TryEmplace(k, &first);
  idx.preagg_distinct_keys += first ? 1U : 0U;
  return reply_hit(idx.preagg_int_scalars.Find(k));
}

Opt<Relation> ProbeExistsResidualFastPath(Txn& ctx, const CteMap& ctes, CI& idx,
                                          const Scope& outer,
                                          const Opt<Str>& cache_key,
                                          bool exists_only,
                                          Opt<bool>* exists_ans) {
  auto ov = TryLookup(idx.outer_columns.front(), outer);
  if (!ov.HasValue()) {
    return nullopt;
  }
  const Value& probe = ov.Value();
  if (probe.IsNull()) {
    return ReplyExists(idx.schema, nullptr, false, nullptr, false);
  }
  if (!IsIntOrDate(probe.type)) {
    return nullopt;
  }
  const auto& erows = idx.ExistRows();
  const auto [begin, end] = rg::equal_range(erows, probe.value.int_value, {},
                                            &std::pair<int64_t, Row>::first);
  bool matched = false;
  Status rerr{Status::kSuccess};
  for (auto it = begin; it != end; ++it) {
    const Scope sc{.row = &it->second, .schema = &idx.schema, .outer = &outer};
    bool rejected = false;
    for (const Expr& pred : idx.exists_residual_predicates) {
      auto val = TryEvaluate(pred, sc, nullptr, ctx, ctes);
      if (!val.HasValue()) {
        if (rerr.ok()) {
          rerr = val.GetStatus();
        }
        continue;
      }
      if (val.Value().IsNull() || !val.Value().Truthy()) {
        rejected = true;
        break;
      }
    }
    if (rejected) {
      continue;
    }
    if (!rerr.ok()) {
      return nullopt;
    }
    matched = true;
    break;
  }
  if (!rerr.ok()) {
    return nullopt;
  }
  if (cache_key) {
    idx.TryCacheExistsResult(*cache_key, matched);
  }
  return ReplyExists(idx.schema, ctx.execution_runtime(), exists_only,
                     exists_ans, matched);
}

Opt<Relation> ProbeCorrelatedIndex(
    Txn& ctx, const Stmt& stmt, const Scope& outer, const CteMap& ctes, CI& idx,
    bool exists_only, Opt<bool>* exists_ans, Opt<Value>* scalar_ans,
    Status* scalar_err, const QuantifiedProbeSpec* qprobe, Opt<Value>* qans) {
  RT& rt = *ctx.execution_runtime();
  ++rt.correlated_index_probes;
  if (idx.has_interval_count_sweep) {
    return ProbeIntervalSweep(rt, idx, outer, scalar_ans);
  }
  if (idx.local_columns.size() != idx.outer_columns.size()) {
    return nullopt;
  }
  if ((idx.has_quantified_int_summaries && qprobe != nullptr &&
       qans != nullptr) ||
      (idx.has_demand_int_scalars && scalar_ans != nullptr &&
       scalar_err != nullptr)) {
    return ProbeQuantifiedOrDemand(rt, idx, outer, qprobe, qans, scalar_ans,
                                   scalar_err);
  }
  if (idx.has_quantified_int_summaries || idx.has_demand_int_scalars) {
    return nullopt;
  }
  if ((idx.has_preagg_int_scalars || idx.has_preagg_str_scalars) &&
      scalar_ans != nullptr) {
    const auto st = ProbePreaggScalars(rt, idx, outer, scalar_ans);
    if (st != PreaggProbeStatus::kNextPath) {
      return st == PreaggProbeStatus::kHandled ? Opt<Relation>(Relation{})
                                               : nullopt;
    }
  }
  for (size_t i = 0; i < idx.outer_columns.size(); ++i) {
    auto ov = TryLookup(idx.outer_columns[i], outer);
    if (!ov.HasValue()) {
      return nullopt;
    }
    const Value& v = ov.Value();
    const Column& lc = idx.schema.GetColumn(idx.local_columns[i]);
    if (!v.IsNull() && !IsIntOrDateValueForCol(lc, v) &&
        (idx.local_columns.size() != 1 || lc.Type() != VT::kVarChar ||
         !BinaryStringKey(v))) {
      return nullopt;
    }
  }
  if (idx.exists_key_set) {
    auto ov = TryLookup(idx.outer_columns[0], outer);
    if (!ov.HasValue()) {
      return nullopt;
    }
    const Value& p = ov.Value();
    if (p.IsNull()) {
      idx.null_parameter_seen = true;
      return ReplyExists(idx.schema, nullptr, exists_only, exists_ans, false);
    }
    if (!IsIntOrDate(p.type)) {
      return nullopt;
    }
    TrackParamKey(idx.parameter_int_keys_seen, p.value.int_value);
    return ReplyExists(idx.schema, nullptr, exists_only, exists_ans,
                       idx.exists_keys.contains(p.value.int_value));
  }
  Vec<Value> cvals;
  cvals.reserve(idx.cache_outer_columns.size());
  bool cacheable = true;
  for (const Col& col : idx.cache_outer_columns) {
    auto cv = TryLookup(col, outer);
    if (!cv.HasValue()) {
      return nullopt;
    }
    cacheable = cacheable && !cv.Value().IsNull();
    cvals.push_back(cv.MoveValue());
  }
  Opt<Str> cache_key;
  if (cacheable) {
    for (Value& v : cvals) {
      v = CanonicalDistinctValue(v);
    }
    cache_key = Row(std::move(cvals)).EncodeMemcomparableFormat();
    TrackParamKey(idx.parameter_keys_seen, *cache_key);
    if (const auto eit = idx.cached_exists_results.find(*cache_key);
        eit != idx.cached_exists_results.end()) {
      ++rt.correlated_result_cache_hits;
      return ReplyExists(idx.schema, &rt, exists_only, exists_ans, eit->second);
    }
    if (const auto cit = idx.cached_results.find(*cache_key);
        cit != idx.cached_results.end()) {
      ++rt.correlated_result_cache_hits;
      const Relation* cr = cit->second.get();
      if (cr != nullptr && !cr->HasSpill() && !cr->HasColumnarOnly()) {
        const auto crows = cr->InMemoryRows();
        if (exists_only && exists_ans != nullptr) {
          *exists_ans = !crows.empty();
          return Relation{};
        }
        if (scalar_ans != nullptr && !stmt.AsStruct() &&
            cr->schema.ColumnCount() == 1 && crows.size() <= 1) {
          *scalar_ans = crows.empty() ? Value() : crows[0][0];
          return Relation{};
        }
      }
      return ToOpt(MaterializeRelation(*cit->second));
    }
  } else {
    TrackParamKey(idx.parameter_keys_seen, Str("\xfftinylamb-null-parameter"));
  }
  if (idx.exists_residual_fast_path) {
    return ProbeExistsResidualFastPath(ctx, ctes, idx, outer, cache_key,
                                       exists_only, exists_ans);
  }
  const auto finish = [&](Relation in, bool cap_exists, bool apply_where) {
    StmtPtr capped;
    const Stmt* rs =
        cap_exists ? SelectStmtForExists(&rt, stmt, exists_only, &capped, false)
                   : &stmt;
    return FinishQuery(ctx, *rs, std::move(in), &outer, ctes, apply_where);
  };
  if (idx.preaggregated) {
    Relation empty;
    empty.schema = idx.schema;
    return ToOpt(finish(std::move(empty), true, false));
  }
  Vec<Value> ovals;
  ovals.reserve(idx.outer_columns.size());
  for (const Col& col : idx.outer_columns) {
    auto ov = TryLookup(col, outer);
    if (!ov.HasValue()) {
      return nullopt;
    }
    if (ov.Value().IsNull()) {
      Relation empty;
      empty.schema = idx.schema;
      return ToOpt(finish(std::move(empty), false, true));
    }
    ovals.push_back(ov.MoveValue());
  }
  Relation cands;
  cands.schema = idx.schema;
  const auto [begin, end] =
      idx.rows.equal_range(Row(std::move(ovals)).EncodeMemcomparableFormat());
  for (auto it = begin; it != end; ++it) {
    cands.AddRow(it->second);
  }
  cands.peak_intermediate_rows = cands.rows.size();
  auto fin = finish(std::move(cands), true, true);
  if (!fin.HasValue()) {
    return nullopt;
  }
  Relation res = fin.MoveValue();
  if (!cache_key) {
    return ToOpt(MaterializeRelation(res));
  }
  res.FreezeSharedRows();
  auto rptr = std::make_shared<Relation>(std::move(res));
  idx.TryCacheResult(*cache_key, rptr);
  return ToOpt(MaterializeRelation(*rptr));
}

}  // namespace

Opt<Relation> ExecuteCorrelatedSingleSource(
    Txn& context, const Stmt& statement, const Scope& outer, const CteMap& ctes,
    bool exists_only, Opt<bool>* exists_answer, Opt<Value>* scalar_answer,
    Status* scalar_error, const QuantifiedProbeSpec* quantified_probe,
    Opt<Value>* quantified_answer) {
  RT* rt_ptr = context.execution_runtime();
  if (rt_ptr == nullptr) {
    return nullopt;
  }
  if (const Status ts = Transaction::CheckThreadStatementTimeout(); !ts.ok()) {
    if (scalar_error != nullptr) {
      *scalar_error = ts;
    }
    return nullopt;
  }
  RT& rt = *rt_ptr;
  const bool single_src = statement.Sources().size() == 1;
  RelationPtr source_cte;
  if (single_src && statement.WithQueries().empty()) {
    if (const auto it = ctes.find(statement.Sources()[0].table);
        it != ctes.end()) {
      source_cte = it->second;
    }
  }
  CI* index = LookupCachedCorrelationIndex(rt, statement, source_cte,
                                           quantified_probe, quantified_answer,
                                           scalar_answer, scalar_error);
  const auto probe = [&](CI& idx) {
    return ProbeCorrelatedIndex(
        context, statement, outer, ctes, idx, exists_only, exists_answer,
        scalar_answer, scalar_error, quantified_probe, quantified_answer);
  };
  if (index != nullptr) {
    return probe(*index);
  }
  const bool gen_unnest = !EnvOff("TINYLAMB_DISABLE_GENERALIZED_UNNEST");
  const bool allow_derived =
      gen_unnest && single_src && statement.Sources()[0].query != nullptr &&
      !statement.Sources()[0].is_lateral &&
      StatementUsesOnlyScopes(context, *statement.Sources()[0].query, {}, ctes);
  if (statement.Sources().empty() ||
      rg::any_of(statement.Sources(),
                 [allow_derived](const Src& s) {
                   return (!allow_derived && s.query != nullptr) || s.unnest ||
                          s.is_lateral || s.sample ||
                          s.vector_search.has_value();
                 }) ||
      !NoSetOp(statement) || statement.Qualify() ||
      HasWindowFunctions(statement) ||
      StatementContainsVolatileFunctionCached(&rt, statement) ||
      rt.unindexable_queries.contains(&statement)) {
    return nullopt;
  }
  const Src& from = statement.Sources()[0];
  if (!from.table.empty() && ((ctes.contains(from.table) && !source_cte) ||
                              statement.WithQueries().contains(from.table))) {
    return nullopt;
  }
  Schema peek;
  if (source_cte) {
    peek = QualifySrc(from, source_cte->schema);
  } else if (single_src && !from.query && !from.table.empty()) {
    if (auto sc = LoadBaseSchema(context, from)) {
      peek = std::move(*sc);
    }
  }
  Exprs key_preds = SplitConjuncts(statement.WhereClause());
  const size_t orig_n = key_preds.size();
  for (size_t i = 0; i < orig_n; ++i) {
    const Expr cur = key_preds[i];
    for (const auto& [lhs, rhs] : NecessaryDisjunctEqualities(cur)) {
      key_preds.push_back(BinaryExpressionExp(ColumnValueExp(lhs), BO::kEquals,
                                              ColumnValueExp(rhs)));
    }
  }
  const auto install = [&](std::unique_ptr<CI> ci) {
    CI* raw = ci.get();
    CacheEntryIsCurrent(statement, rt);
    rt.correlated_indexes.emplace(&statement, std::move(ci));
    ++rt.correlated_index_builds;
    return raw;
  };
  const auto peek_eqs = (single_src && peek.ColumnCount() > 0)
                            ? ExtractCorrEqs(key_preds, peek)
                            : Vec<CorrelatedEquality>{};
  if (single_src && peek.ColumnCount() > 0 && peek_eqs.empty()) {
    if (scalar_answer != nullptr && !exists_only &&
        quantified_probe == nullptr &&
        !EnvOff("TINYLAMB_DISABLE_INTERVAL_COUNT_SWEEP")) {
      if (auto sweep = TryBuildIntervalCountSweep(context, statement, outer,
                                                  ctes, source_cte, peek)) {
        return probe(*install(std::move(sweep)));
      }
    }
    rt.unindexable_queries.insert(&statement);
    return nullopt;
  }

  Relation source;
  const void* dom_rel = nullptr;
  uint64_t dom_serial = 0;
  Exprs applied_scan;
  if (source_cte || (single_src && from.query != nullptr)) {
    auto loaded = LoadSource(context, from, &outer, ctes);
    if (!loaded.HasValue()) {
      return nullopt;
    }
    source = loaded.MoveValue();
  } else if (single_src) {
    Vec<slot_t> proj;
    if (peek.ColumnCount() > 0) {
      proj = RequiredColumns(statement, peek, true);
      if (const auto* shared = ReusableProjection(context, from.table)) {
        proj.insert(proj.end(), shared->begin(), shared->end());
        SortUnique(proj);
      }
      if (proj.empty()) {
        proj.push_back(0);
      }
    }
    ScanRuntimeFilter df;
    const ScanRuntimeFilter* df_ptr = nullptr;
    if (rt.correlated_outer_relation != nullptr) {
      for (const auto& ceq : peek_eqs) {
        auto f = CorrelationDomainFilter(peek, ceq.local_slot, ceq.outer_col,
                                         proj, rt);
        if (!f) {
          continue;
        }
        if (df_ptr == nullptr) {
          df = std::move(*f);
          df_ptr = &df;
          dom_rel = rt.correlated_outer_relation;
          dom_serial = rt.correlated_outer_serial;
        } else {
          df.extra.push_back(std::move(*f));
        }
        ++rt.correlated_domain_filter_builds;
      }
    }
    Exprs scan_preds;
    for (const Expr& p : key_preds) {
      if (IsNonThrowingScanComparison(p, peek)) {
        scan_preds.push_back(p);
      }
    }
    auto loaded =
        LoadSource(context, from, &outer, ctes, proj.empty() ? nullptr : &proj,
                   scan_preds.empty() ? nullptr : &scan_preds, df_ptr, nullptr,
                   df_ptr != nullptr);
    if (!loaded.HasValue()) {
      return nullopt;
    }
    if (peek.ColumnCount() > 0) {
      applied_scan = std::move(scan_preds);
    }
    source = loaded.MoveValue();
    if (source.HasColumnarOnly() && !source.EnsureRowsMaterialized().ok()) {
      return nullopt;
    }
  } else {
    std::tie(dom_rel, dom_serial) =
        MaybeStashBuildDomainFilter(context, statement, ctes);
    const auto* sel_cn = statement.SelectList().size() == 1
                             ? AsCol(statement.SelectList()[0].expression)
                             : nullptr;
    const bool exists_star = exists_only && IsSimpleScan(statement) &&
                             statement.OrderBy().empty() && sel_cn != nullptr &&
                             *sel_cn == Col("*");
    bool preds_applied = false;
    auto built = BuildInput(context, statement, &outer, ctes, &preds_applied,
                            exists_star);
    if (!built.HasValue()) {
      return nullopt;
    }
    source = built.MoveValue();
    if (source.HasSpill()) {
      return nullopt;
    }
  }

  auto created = std::make_unique<CI>();
  created->schema = source.schema;
  created->source_cte = source_cte;
  Exprs indexed_eqs;
  for (const auto& ceq : ExtractCorrEqs(key_preds, source.schema)) {
    created->local_columns.push_back(ceq.local_slot);
    created->outer_columns.push_back(ceq.outer_col);
    indexed_eqs.push_back(ceq.predicate);
  }
  if (created->local_columns.empty()) {
    rt.unindexable_queries.insert(&statement);
    return nullopt;
  }
  bool single_str_key = false;
  if (!ValidateAndPruneStringDomain(rt, *created, source, &dom_rel, &dom_serial,
                                    &single_str_key)) {
    return nullopt;
  }
  created->outer_filter_relation = dom_rel;
  created->outer_filter_serial = dom_serial;

  for (const Src& s : statement.Sources()) {
    if (HasOuterRef(s.join_condition, source.schema)) {
      return nullopt;
    }
  }
  const auto add_outer = [&](const Expr& e) {
    if (e == nullptr) {
      return true;
    }
    for (const Col& c : e->TouchedColumns()) {
      if (c.name != "*" && !LocalColumnOffset(source.schema, c) &&
          rg::find(created->cache_outer_columns, c) ==
              created->cache_outer_columns.end()) {
        created->cache_outer_columns.push_back(c);
      }
    }
    return true;
  };
  for (const Expr& p : SplitConjuncts(statement.WhereClause())) {
    add_outer(p);
  }
  AllStmtExprs(statement, true, false, add_outer, /*distinct_on=*/false);

  const bool agg_only = statement.GroupBy().empty() &&
                        !statement.SelectList().empty() &&
                        !statement.HasLimit() && statement.Offset() == 0 &&
                        rg::all_of(statement.SelectList(), [](const auto& it) {
                          return ContainsAggregate(it.expression);
                        });
  const Exprs local_preds = ExtractResidualLocalPredicates(
      statement.WhereClause(), indexed_eqs, applied_scan);
  Exprs build_preds, probe_preds;
  bool refs_outer = false;
  for (const Expr& p : local_preds) {
    const bool ho = HasOuterRef(p, source.schema);
    refs_outer |= ho;
    (ho ? probe_preds : build_preds).push_back(p);
  }
  if (agg_only) {
    const auto chk = [&](const auto& it) {
      return HasOuterRef(it.expression, source.schema);
    };
    refs_outer |= HasOuterRef(statement.Having(), source.schema) ||
                  rg::any_of(statement.SelectList(), chk) ||
                  rg::any_of(statement.OrderBy(), chk);
  }
  const bool int_key =
      SingleIntegerJoinKey(source.schema, created->local_columns);
  const bool two_int_key =
      !int_key && created->local_columns.size() == 2 &&
      rg::all_of(created->local_columns, [&](slot_t ci) {
        return ci < source.schema.ColumnCount() &&
               IsIntOrDate(source.schema.GetColumn(ci).Type());
      });
  const bool simple_exists =
      exists_only && IsSimpleScan(statement) && statement.OrderBy().empty() &&
      !from.sample && !from.join_condition &&
      rg::all_of(statement.SelectList(),
                 [&](const NamedExpression& it) {
                   if (!it.expression) {
                     return false;
                   }
                   if (it.expression->Type() == TT::kConstantValue) {
                     return true;
                   }
                   const auto* cn = AsCol(it.expression);
                   return cn != nullptr &&
                          (cn->name == "*" ||
                           LocalColumnOffset(source.schema, *cn).has_value());
                 }) &&
      rg::all_of(local_preds, [](const Expr& p) {
        return p && !ContainsQuery(p) && !ContainsAggregate(p);
      });
  const bool res_exists = simple_exists && !agg_only && int_key &&
                          created->local_columns.size() == 1 &&
                          !probe_preds.empty();
  const bool gen_res = refs_outer && !res_exists && gen_unnest;
  if (refs_outer && !res_exists && !gen_res) {
    rt.unindexable_queries.insert(&statement);
    return nullopt;
  }
  if (res_exists) {
    created->exists_residual_fast_path = true;
    created->exists_residual_predicates = probe_preds;
  }
  if (!source.FinishSpill().ok()) {
    return nullopt;
  }

  const bool simple_single_int = !gen_res && int_key &&
                                 IsSimpleScan(statement) &&
                                 HasOnlyCorrOuterRefs(*created);
  const auto proj_slot = SimpleSingleIntProjSlot(statement, source.schema,
                                                 simple_single_int, agg_only);
  const slot_t kcol = created->local_columns[0];
  Status err = Status::kSuccess;
  const auto scan_local = [&](auto&& fn) {
    return ForEachFilteredCorrRow(context, ctes, source, created.get(),
                                  local_preds, &err, fn);
  };
  if (agg_only && !gen_res) {
    if (!BuildPreaggregatedCorrelatedIndex(
            context, statement, ctes, source, local_preds, single_str_key,
            int_key, two_int_key, exists_only, scalar_answer, scalar_error,
            created.get())) {
      return nullopt;
    }
  } else if (res_exists) {
    if (!BuildResidualExistsIndex(context, statement, ctes, source, build_preds,
                                  local_preds, applied_scan, dom_rel,
                                  dom_serial, created.get())) {
      return nullopt;
    }
  } else if (exists_only && simple_single_int) {
    if (!scan_local([&](const Row& r, BatchedMemoryCharge& b, Status* st) {
          if (created->exists_keys.insert(IntegerJoinKey(r, kcol)).second &&
              !b.TryAdd(32)) {
            *st = Status::kMemoryLimitExceeded;
          }
        })) {
      PropagateCancel(err, scalar_error);
      return nullopt;
    }
    created->exists_key_set = true;
  } else if (quantified_probe != nullptr && quantified_answer != nullptr &&
             !exists_only && proj_slot &&
             !EnvOff("TINYLAMB_DISABLE_QUANTIFIED_RANGE_SUMMARY")) {
    // Lean proof: lean/TinylambOpt/ResearchProofs/QuantifiedRangeSummary.lean
    const Column& pc = source.schema.GetColumn(*proj_slot);
    if (pc.Type() != VT::kDate && !IsSignedInt64(pc)) {
      return nullopt;
    }
    const VT ptype = pc.Type();
    bool type_ok = true;
    if (!scan_local([&](const Row& r, BatchedMemoryCharge&, Status* st) {
          if (!type_ok) {
            return;
          }
          auto* e = created->quantified_int_summaries.TryEmplaceCharged(
              IntegerJoinKey(r, kcol), created->build_charge);
          if (e == nullptr) {
            *st = Status::kMemoryLimitExceeded;
            return;
          }
          const Value& pv = r[*proj_slot];
          if (pv.IsNull()) {
            e->has_null = true;
          } else if (!MatchesSignedPoint(pv, ptype)) {
            type_ok = false;
          } else {
            const int64_t v = pv.value.int_value;
            e->min_val = e->has_non_null ? std::min(v, e->min_val) : v;
            e->max_val = e->has_non_null ? std::max(v, e->max_val) : v;
            e->has_non_null = true;
          }
        }) ||
        !type_ok) {
      return nullopt;
    }
    created->quantified_value_type = ptype;
    created->has_quantified_int_summaries = true;
  } else if (scalar_answer != nullptr && scalar_error != nullptr &&
             !exists_only && quantified_probe == nullptr && proj_slot &&
             !EnvOff("TINYLAMB_DISABLE_DEMAND_SCALAR")) {
    // Lean proof: lean/TinylambOpt/ResearchProofs/DemandScalar.lean (sound)
    if (!scan_local([&](const Row& r, BatchedMemoryCharge& b, Status* st) {
          bool ins = false;
          auto* hit = created->demand_int_scalars.TryEmplace(
              IntegerJoinKey(r, kcol), &ins);
          if (!ins) {
            hit->many = true;
            return;
          }
          hit->value = r[*proj_slot];
          hit->many = false;
          if (!b.TryAdd(64 + EstimateValueBytes(hit->value))) {
            *st = Status::kMemoryLimitExceeded;
          }
        })) {
      return nullopt;
    }
    created->has_demand_int_scalars = true;
  } else if (!BuildGenericCorrelatedIndex(context, ctes, source,
                                          gen_res ? build_preds : local_preds,
                                          scalar_error, created.get())) {
    return nullopt;
  }
  source.ResetContents();
  return probe(*install(std::move(created)));
}

namespace {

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

BaseRelationArena* ReadyArenaForBoxing(const Str& cache_key, Relation* cached,
                                       RT* runtime) {
  if (cached == nullptr || runtime == nullptr) {
    return nullptr;
  }
  const auto it = runtime->base_relation_arenas.find(cache_key);
  if (it == runtime->base_relation_arenas.end() || !it->second ||
      it->second->rows_boxed || it->second->rows == 0 ||
      !it->second->published_rowsless) {
    return nullptr;
  }
  return it->second.get();
}

}  // namespace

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

Str UncorrelatedCacheKey(const Stmt& statement, const CteMap& ctes,
                         bool exists_only) {
  struct Memo {
    const Stmt* stmt{nullptr};
    uint64_t id{0};
    Str text;
  };
  static thread_local Memo memo;
  const uint64_t id = statement.RuntimeId();
  if (memo.stmt != &statement || memo.id != id) {
    memo = {.stmt = &statement, .id = id, .text = statement.Fingerprint()};
  }
  Str key = memo.text + (exists_only ? "|mode=exists" : "|mode=rows");
  if (ctes.empty()) {
    return key;
  }
  Vec<Str> names;
  names.reserve(ctes.size());
  for (const auto& [name, rel] : ctes) {
    Str part;
    AppendInteger(part, name.size());
    part.push_back(':');
    part += name;
    part.push_back('@');
    AppendInteger(part, reinterpret_cast<uintptr_t>(rel.get()));
    names.push_back(std::move(part));
  }
  rg::sort(names);
  key += "|ctes=";
  for (const Str& n : names) {
    key += n;
    key.push_back(';');
  }
  return key;
}

StatusOr<Str> CorrelatedApplyCacheKey(const Stmt& statement, const Scope* outer,
                                      const CteMap& ctes, bool exists_only) {
  Str key = UncorrelatedCacheKey(statement, ctes, exists_only) + "|outer=";
  std::unordered_set<Col> refs;
  const StrSet empty_quals;
  std::function<void(const Stmt&, bool)> collect_stmt;
  collect_stmt = [&](const Stmt& cur, bool in_derived) {
    StrSet quals;
    bool has_non_unnest = false;
    for (const Src& s : cur.Sources()) {
      has_non_unnest |= (s.unnest == nullptr);
      if (const Str& q = SrcQual(s); !q.empty()) {
        quals.insert(AsciiToLower(q));
      }
    }
    const bool inc_unqual = !in_derived || !has_non_unnest;
    AllStmtExprs(cur, true, false, [&](const Expr& e) {
      CollectCorrelatedRefsExpr(e, inc_unqual, quals, &refs, collect_stmt);
      return true;
    });
    for (const Src& s : cur.Sources()) {
      CollectCorrelatedRefsExpr(s.unnest, true, empty_quals, &refs,
                                collect_stmt);
      if (s.query != nullptr) {
        collect_stmt(*s.query, !s.is_lateral);
      }
    }
    for (const auto& [_, wq] : cur.WithQueries()) {
      if (wq != nullptr) {
        collect_stmt(*wq, false);
      }
    }
    ForEachSetOp(cur, [&](const Stmt& op) {
      collect_stmt(op, in_derived);
      return true;
    });
  };
  collect_stmt(statement, false);
  size_t depth = 0;
  for (const Scope* cur = outer; cur != nullptr; cur = cur->outer, ++depth) {
    AppendInteger(key, depth);
    key.push_back(':');
    if (cur->aggregates != nullptr && !cur->aggregates->empty()) {
      Vec<std::pair<const AggregateExpression*, Str>> aggs;
      aggs.reserve(cur->aggregates->size());
      for (const auto& [e, v] : *cur->aggregates) {
        aggs.emplace_back(e, v.EncodeMemcomparableFormat());
      }
      rg::sort(aggs, std::less<const AggregateExpression*>{},
               &std::pair<const AggregateExpression*, Str>::first);
      key += "|aggregates=";
      for (const auto& [e, v] : aggs) {
        AppendInteger(key, reinterpret_cast<uintptr_t>(e));
        key.push_back(':');
        key += v;
        key.push_back(';');
      }
    }
    if (cur->row == nullptr) {
      key += "<null-row>;";
      continue;
    }
    Vec<Value> params;
    Str pnames;
    if (cur->schema != nullptr) {
      for (size_t c = 0; c < cur->schema->ColumnCount(); ++c) {
        const Col& cand = cur->schema->GetColumn(c).Name();
        const bool hit = rg::any_of(refs, [&](const Col& req) {
          return IdentifierEquals(req.ToString(), cand.ToString()) ||
                 (req.schema.empty() && IdentifierEquals(req.name, cand.name));
        });
        if (hit && c < cur->row->values_.size()) {
          params.push_back((*cur->row)[c]);
          pnames += cand.ToString() + ',';
        }
      }
    }
    if (params.empty()) {
      params = cur->row->values_;
      pnames = "<full-row>,";
    }
    key += pnames;
    key.push_back('|');
    const Row prow(std::move(params));
    RETURN_IF_FAIL(prow.CheckSerializable());
    Str enc(prow.Size(), '\0');
    enc.resize(prow.Serialize(enc.data()));
    key.append(enc);
    key.push_back(';');
  }
  return key;
}

const Relation* ExecuteCachedUncorrelated(Txn& context, const Stmt& statement,
                                          const CteMap& inherited_ctes,
                                          bool exists_only) {
  RT* rt_ptr = context.execution_runtime();
  if (rt_ptr == nullptr || rt_ptr->noncacheable_queries.contains(&statement) ||
      StatementContainsVolatileFunctionCached(rt_ptr, statement)) {
    return nullptr;
  }
  RT& rt = *rt_ptr;
  CteMap ctes;
  if (!inherited_ctes.empty()) {
    if (!statement.WithQueries().empty() || !NoSetOp(statement)) {
      return nullptr;
    }
    StrSet referenced;
    CollectStatementTableRefs(statement, {}, &referenced);
    for (const auto& name : referenced) {
      if (const auto b = inherited_ctes.find(name); b != inherited_ctes.end()) {
        ctes.insert(*b);
      }
    }
  }
  Str skey;
  if (!ctes.empty()) {
    skey = UncorrelatedCacheKey(statement, ctes, exists_only);
    if (const auto it = rt.cte_subquery_results.find(skey);
        it != rt.cte_subquery_results.end()) {
      ++rt.uncorrelated_cache_hits;
      return it->second.result.get();
    }
  } else {
    if (const auto it = rt.uncorrelated_results.find(&statement);
        it != rt.uncorrelated_results.end()) {
      if (CacheEntryIsCurrent(statement, rt)) {
        ++rt.uncorrelated_cache_hits;
        return it->second.get();
      }
      DropCacheEntry(rt, &statement);
      rt.uncorrelated_results.erase(it);
    }
    const uint64_t sid = statement.RuntimeId();
    auto& memo = rt.uncorrelated_key_memo[&statement];
    if (memo.first != sid) {
      memo = {sid, UncorrelatedCacheKey(statement, ctes, exists_only)};
    }
    skey = memo.second;
    if (const auto it = rt.uncorrelated_results_by_fingerprint.find(skey);
        it != rt.uncorrelated_results_by_fingerprint.end()) {
      ++rt.uncorrelated_cache_hits;
      rt.uncorrelated_results.emplace(&statement, it->second);
      return it->second.get();
    }
    CacheEntryIsCurrent(statement, rt);
  }

  const auto fail = [&]() -> const Relation* {
    rt.noncacheable_queries.insert(&statement);
    return nullptr;
  };
  Vec<Relation> schemas;
  schemas.reserve(statement.Sources().size());
  for (const Src& src : statement.Sources()) {
    Opt<Schema> sc;
    if (src.unnest != nullptr && src.query == nullptr) {
      Vec<Column> cols{
          Column(src.alias.empty() ? "unnest" : src.alias, VT::kNull)};
      if (!src.offset_alias.empty()) {
        cols.emplace_back(src.offset_alias, VT::kInt64);
      }
      Schema s("", std::move(cols));
      if (rg::any_of(src.unnest->TouchedColumns(),
                     [&](const Col& c) { return !LocalColumnOffset(s, c); })) {
        return fail();
      }
      sc = std::move(s);
    } else {
      if (src.query != nullptr &&
          !StatementUsesOnlyScopes(context, *src.query, {}, ctes)) {
        return fail();
      }
      sc = ResolveSourceSchema(context, src, ctes, true, src.alias);
    }
    if (!sc) {
      return fail();
    }
    schemas.emplace_back().schema = std::move(*sc);
  }
  if (rg::any_of(statement.Sources(),
                 [&](const Src& s) {
                   return s.unnest != nullptr &&
                          !ExpressionUsesOnlyScopes(context, s.unnest, schemas,
                                                    ctes);
                 }) ||
      !ExpressionsAreLocal(context, statement, schemas, ctes)) {
    return fail();
  }
  StmtPtr capped;
  const Stmt* exec =
      SelectStmtForExists(&rt, statement, exists_only, &capped, true);
  auto executed =
      ExecuteQuery(context, *exec, nullptr, ctes, nullptr, !exists_only);
  if (!executed.HasValue()) {
    return nullptr;
  }
  auto res = std::make_shared<Relation>(executed.MoveValue());
  res->FreezeSharedRows();
  if (!ctes.empty()) {
    return rt.cte_subquery_results
        .try_emplace(skey, RT::CteSubqueryResult{.bindings = std::move(ctes),
                                                 .result = std::move(res)})
        .first->second.result.get();
  }
  const auto it =
      rt.uncorrelated_results.emplace(&statement, std::move(res)).first;
  rt.uncorrelated_results_by_fingerprint.emplace(skey, it->second);
  return it->second.get();
}

void MaterializeArenaRange(const BaseRelationArena& arena, const Schema& schema,
                           size_t begin, size_t end, Vec<Row>* rows) {
  const size_t stride = arena.stride;
  const bool has_types = arena.slot_types.size() == stride;
  for (size_t idx = begin; idx < end; ++idx) {
    const int64_t* cells = arena.cells.data() + (idx * stride);
    Row& row = (*rows)[idx];
    row.values_.resize(stride);
    for (size_t c = 0; c < stride; ++c) {
      if (arena.IsNull(idx, c)) {
        row.values_[c] = Value();
        continue;
      }
      const VT t = has_types ? arena.slot_types[c] : schema.GetColumn(c).Type();
      Value v;
      if (t == VT::kVarChar) {
        v = Value(Str(arena.Varchar(idx, c)));
        if (c < schema.ColumnCount() && schema.GetColumn(c).IsInterval()) {
          v.SetInterval();
        }
      } else if (t == VT::kDouble) {
        v.type = VT::kDouble;
        v.value.double_value = std::bit_cast<double>(cells[c]);
      } else {
        v.type = t;
        v.value.int_value = cells[c];
        if (t == VT::kInt64 && c < schema.ColumnCount() &&
            schema.GetColumn(c).IsUnsigned()) {
          v.SetUnsigned();
        }
      }
      row.values_[c] = std::move(v);
    }
  }
}

void MaterializeCacheRowsIfNeeded(const Str& cache_key, Relation* cached,
                                  RT* runtime) {
  BaseRelationArena* a = ReadyArenaForBoxing(cache_key, cached, runtime);
  if (a == nullptr) {
    return;
  }
  a->PrepareVarcharOrdinals();
  cached->rows.resize(a->rows);
  MaterializeArenaRange(*a, cached->schema, 0, a->rows, &cached->rows);
  a->rows_boxed = true;
}

Status MaterializeCacheRowsParallel(const Str& cache_key, Relation* cached,
                                    RT* runtime) {
  if (cached == nullptr || !cached->rows.empty()) {
    return Status::kSuccess;
  }
  BaseRelationArena* a = ReadyArenaForBoxing(cache_key, cached, runtime);
  if (a == nullptr) {
    return Status::kSuccess;
  }
  a->PrepareVarcharOrdinals();
  const size_t workers =
      ParallelWorkerCount(std::numeric_limits<size_t>::max());
  cached->rows.resize(a->rows);
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::atomic<bool> timed_out{false};
  const Status st = RunParallelTasks(workers, [&](size_t w) {
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
    const size_t end = a->rows * (w + 1) / workers;
    for (size_t pos = a->rows * w / workers; pos < end; pos += 4096) {
      if (timed_out.load(std::memory_order_relaxed)) {
        return;
      }
      if (!Transaction::CheckThreadStatementTimeout().ok()) {
        timed_out.store(true, std::memory_order_relaxed);
        return;
      }
      MaterializeArenaRange(*a, cached->schema, pos, std::min(end, pos + 4096),
                            &cached->rows);
    }
  });
  if (timed_out.load(std::memory_order_relaxed) || !st.ok()) {
    cached->rows.clear();
    return timed_out.load(std::memory_order_relaxed)
               ? Transaction::CheckThreadStatementTimeout()
               : st;
  }
  a->rows_boxed = true;
  return Status::kSuccess;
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

}  // namespace tinylamb::relational_detail
