/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <bit>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <limits>

#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/string_util.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/detail/subquery_runtime.hpp"
#include "executor/detail/work_table_index.hpp"
#include "expression/cast_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/statement.hpp"

namespace tinylamb {
namespace {

using BatchCache = QueryMemoryGrant::LocalBatchCache;
using OptCache = std::optional<BatchCache>;
using ConsumerGuard = QueryMemoryGrant::ActiveConsumerGuard;
using SorterPtr = std::unique_ptr<ExternalSorter>;
using StorePtr = std::unique_ptr<SpillableStore>;
using OpVec = std::vector<std::shared_ptr<PipelineOperator>>;

constexpr size_t kMinJoinMemBudget = size_t{36} << 10;

bool AlwaysSpill() noexcept {
  return ProcessMemoryBudget::Global().AlwaysSpillEnabled();
}

bool IsRightOuter(JoinKind k) noexcept {
  return k == JoinKind::kRightOuter || k == JoinKind::kFullOuter;
}

size_t JoinBudget(const PipelineContext* ctx) noexcept {
  return std::max<size_t>(kMinJoinMemBudget, ctx->OperatorBudgetBytes());
}

size_t HalfRefillBytes(size_t budget) noexcept {
  return std::min<size_t>(BatchCache::kDefaultRefillBytes,
                          std::max<size_t>(65536, budget / 2));
}

template <typename T>
void FreeVec(std::vector<T>& v) noexcept {
  std::vector<T>().swap(v);
}

void ReleaseCache(OptCache& c, bool reset = false) noexcept {
  if (c.has_value()) {
    c->ReleaseAll();
    if (reset) {
      c.reset();
    }
  }
}

void ReleaseCacheBytes(OptCache& c, size_t& bytes) noexcept {
  if (bytes > 0 && c.has_value()) {
    c->Release(bytes);
  }
  bytes = 0;
}

void ResetGrantCache(PipelineContext* ctx, std::optional<ConsumerGuard>& guard,
                     OptCache& cache, size_t refill, bool reuse_guard = false) {
  ReleaseCache(cache);
  if (!reuse_guard || !guard.has_value()) {
    guard.emplace(&ctx->grant);
  }
  cache.emplace(&ctx->grant, refill);
}

Status PollCancel(const PipelineContext* ctx, size_t& iter,
                  size_t mask = 4095U) noexcept {
  return (iter++ & mask) == 0 ? CheckOocCancel(ctx) : Status::kSuccess;
}

std::string Pad(int indent) {
  std::string s(static_cast<size_t>(std::max(0, indent)), ' ');
  return s;
}

Status InvalidArg(const std::string& m) {
  return StatusError(StatusCode::kInvalidArgument, m);
}

Status Corrupt(const char* m) { return StatusError(StatusCode::kCorrupt, m); }

Status OpenStream(PipelineContext* ctx, const OocSetOpInputStream& s) {
  return OpenStreamChain(ctx, s.source, s.operators);
}

Status EnsureStreamOpened(PipelineContext* ctx, const OocSetOpInputStream& s,
                          bool* opened) {
  if (*opened) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(OpenStream(ctx, s));
  *opened = true;
  return Status::kSuccess;
}

Status PackUntypedRowsToTile(std::span<const Row> rows,
                             std::span<const RowPosition> positions,
                             TileArena& arena, TileView* out) {
  if (rows.empty()) {
    out->Reset();
    return Status::kSuccess;
  }
  if (rows.size() > TileBuilder::kMaxRows) {
    return StatusError(StatusCode::kTooBigData,
                       "row span exceeds TileView row limit");
  }
  TileBuilder builder;
  ScopeExit abort_b([&]() { builder.Abort(); });
  const size_t ncols = rows.front().Count();
  const bool keep_pos = std::ranges::any_of(
      positions, [](const RowPosition& p) { return p.IsValid(); });
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        builder.ResetUntyped(arena, ncols, static_cast<uint32_t>(rows.size()),
                             keep_pos, /*exact_capacity=*/true);
      },
      "tile staging builder init failed"));
  for (size_t i = 0; i < rows.size(); ++i) {
    const RowPosition pos = positions.empty() ? RowPosition{} : positions[i];
    RETURN_IF_FAIL(builder.AppendRow(rows[i], pos));
  }
  return builder.Finish(out);
}

StatusOr<bool> EnsureTileRow(PipelineContext* ctx, PipelineSource* src,
                             const OpVec& ops, TileArena* arena, TileView* tile,
                             size_t* idx, bool* eof,
                             size_t max_rows = kDefaultVectorSize,
                             std::optional<size_t> worker_id = std::nullopt) {
  while (*idx >= tile->Size()) {
    *idx = 0;
    if (*eof) {
      ResetWireTile(ctx, *arena, *tile, /*release=*/true);
      return false;
    }
    ResetWireTile(ctx, *arena, *tile);
    ASSIGN_OR_RETURN(
        bool, got,
        PullStreamTile(ctx, src, ops, *arena, tile, max_rows, eof, worker_id));
    if (!got || tile->Empty()) {
      *eof = true;
      ResetWireTile(ctx, *arena, *tile, /*release=*/true);
      return false;
    }
  }
  return true;
}

StorePtr MakeSpillStore(PipelineContext* ctx, size_t budget, bool force_spill,
                        bool register_guard = false) {
  return std::make_unique<SpillableStore>(
      SpillableStore::Options{.spill_store = &ctx->spill_store,
                              .memory_budget_bytes = budget,
                              .grant = &ctx->grant,
                              .force_spill = force_spill,
                              .register_consumer_guard = register_guard});
}

template <typename Ptr>
std::string DumpToString(const Ptr& p) {
  if (p == nullptr) {
    return {};
  }
  std::ostringstream oss;
  p->DumpExplain(oss, 0);
  return oss.str();
}

template <typename Fn>
Status ForEachRowStatus(const relational_detail::Relation& rel, Fn&& fn) {
  Status st = Status::kSuccess;
  const Status iter_st = rel.ForEachRow([&](const Row& r) {
    if (st == Status::kSuccess) {
      st = fn(r);
    }
  });
  return st == Status::kSuccess ? iter_st : st;
}

Status AppendRelationToStore(PipelineContext* ctx,
                             const relational_detail::Relation& rel,
                             SpillableStore* store) {
  size_t iter = 0;
  return ForEachRowStatus(rel, [&](const Row& r) -> Status {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    return store->AppendRow(r);
  });
}

void UpdateSchemaColType(Schema* s, size_t col_idx, ValueType resolved) {
  std::vector<Column> cols;
  cols.reserve(s->ColumnCount());
  for (size_t i = 0; i < s->ColumnCount(); ++i) {
    Column col = s->GetColumn(i);
    if (i == col_idx) {
      col.SetType(resolved);
    }
    cols.push_back(std::move(col));
  }
  *s = Schema(s->Name(), std::move(cols));
}

struct KeyRange {
  bool has{false};
  int64_t min{0};
  int64_t max{0};

  void Add(int64_t k) noexcept {
    if (!has) {
      min = max = k;
      has = true;
    } else {
      min = std::min(min, k);
      max = std::max(max, k);
    }
  }
  void AddOpt(std::optional<int64_t> k) noexcept {
    if (k.has_value()) {
      Add(*k);
    }
  }
  void Merge(const KeyRange& o) noexcept {
    if (o.has) {
      Add(o.min);
      Add(o.max);
    }
  }
};

struct BufferedRowSegmentWriter {
  SpillSegmentWriter writer;
  std::vector<Row> blk;
  std::string scratch;

  SpillStore* store;
  SpillSegmentId existing;

  explicit BufferedRowSegmentWriter(
      SpillStore* owner, SpillSegmentId append_to = kInvalidSpillSegmentId)
      : writer(owner, SpillStore::kBlockSize),
        store(owner),
        existing(append_to) {}

  Status Flush() {
    if (blk.empty()) return Status::kSuccess;
    scratch.clear();
    RETURN_IF_FAIL(EncodeRowBlock(blk, &scratch));
    if (existing == kInvalidSpillSegmentId) {
      RETURN_IF_FAIL(writer.Write(scratch.data(), scratch.size()));
    } else {
      RETURN_IF_FAIL(store->Append(existing, scratch.data(), scratch.size()));
    }
    blk.clear();
    return Status::kSuccess;
  }

  Status Push(Row&& r) {
    blk.push_back(std::move(r));
    if (blk.size() >= 128) return Flush();
    return Status::kSuccess;
  }

  StatusOr<SpillSegmentId> Finish() {
    RETURN_IF_FAIL(Flush());
    if (existing != kInvalidSpillSegmentId) return existing;
    return writer.Finish(true);
  }
};

template <typename Src, typename Fn>
Status ForEachStreamRow(PipelineContext* ctx, Src& src, Fn&& fn) {
  size_t iter = 0;
  while (true) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    Row row;
    ASSIGN_OR_RETURN(bool, got, src.NextRow(&row));
    if (!got) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(fn(std::move(row)));
  }
}

StatusOr<SpillSegmentId> WriteSorterToSegment(PipelineContext* ctx,
                                              ExternalSorter& sorter) {
  BufferedRowSegmentWriter bw(&ctx->spill_store);
  RETURN_IF_FAIL(ForEachStreamRow(
      ctx, sorter, [&](Row&& r) { return bw.Push(std::move(r)); }));
  return bw.Finish();
}

bool StatementReferencesCte(const SelectStatement& stmt,
                            std::string_view cte_name);

bool ExpressionReferencesCte(const Expression& expr,
                             std::string_view cte_name) {
  if (!expr) {
    return false;
  }
  if (expr->Type() == TypeTag::kQueryExp) {
    const QueryExpression& qe = expr->AsQueryExpression();
    return (qe.Query() != nullptr &&
            StatementReferencesCte(*qe.Query(), cte_name)) ||
           ExpressionReferencesCte(qe.Test(), cte_name);
  }
  return std::ranges::any_of(ExpressionChildren(expr), [&](const auto& c) {
    return ExpressionReferencesCte(c, cte_name);
  });
}

bool StatementReferencesCte(const SelectStatement& stmt,
                            std::string_view cte_name) {
  auto check_with =
      [&](const std::string& name,
          const std::shared_ptr<SelectStatement>& body) -> std::optional<bool> {
    const bool shadows = IdentifierEquals(name, cte_name);
    if (shadows && stmt.IsRecursiveWith(name)) {
      return false;
    }
    if (body != nullptr && StatementReferencesCte(*body, cte_name)) {
      return true;
    }
    return shadows ? std::optional<bool>(false) : std::nullopt;
  };
  if (!stmt.WithQueryOrder().empty()) {
    for (const std::string& name : stmt.WithQueryOrder()) {
      if (const auto it = stmt.WithQueries().find(name);
          it != stmt.WithQueries().end()) {
        if (const auto d = check_with(it->first, it->second); d.has_value()) {
          return *d;
        }
      }
    }
  } else {
    for (const auto& [name, body] : stmt.WithQueries()) {
      if (const auto d = check_with(name, body); d.has_value()) {
        return *d;
      }
    }
  }
  auto has_expr = [&](const Expression& e) {
    return ExpressionReferencesCte(e, cte_name);
  };
  for (const SelectSource& src : stmt.Sources()) {
    if ((src.query != nullptr &&
         StatementReferencesCte(*src.query, cte_name)) ||
        (src.query == nullptr && !src.table.empty() &&
         IdentifierEquals(src.table, cte_name)) ||
        has_expr(src.join_condition) || has_expr(src.unnest)) {
      return true;
    }
  }
  if (has_expr(stmt.WhereClause()) || has_expr(stmt.Having()) ||
      has_expr(stmt.Qualify()) ||
      std::ranges::any_of(
          stmt.SelectList(),
          [&](const auto& x) { return has_expr(x.expression); }) ||
      std::ranges::any_of(stmt.GroupBy(), has_expr) ||
      std::ranges::any_of(stmt.DistinctOn(), has_expr) ||
      std::ranges::any_of(
          stmt.OrderBy(),
          [&](const auto& t) { return has_expr(t.expression); }) ||
      std::ranges::any_of(stmt.UnionAll(), [&](const auto& b) {
        return b != nullptr && StatementReferencesCte(*b, cte_name);
      })) {
    return true;
  }
  const SetOperationTree* node = stmt.GetSetOperationTree().get();
  if (node == nullptr) {
    return false;
  }
  return (node->first != nullptr && node->first.get() != &stmt &&
          StatementReferencesCte(*node->first, cte_name)) ||
         std::ranges::any_of(node->branches, [&](const auto& b) {
           return b != nullptr && b.get() != &stmt &&
                  StatementReferencesCte(*b, cte_name);
         });
}

void DumpExplainRefs(
    std::ostream& out, int indent,
    const OocCrossJoinContext::ExplainSourceRef& src_ref,
    const std::vector<OocCrossJoinContext::ExplainOperatorRef>& op_refs) {
  for (const auto& ref : std::views::reverse(op_refs)) {
    if (const auto locked = ref.op.lock()) {
      locked->DumpExplain(out, indent);
    } else {
      WriteIndentedLines(out, indent, ref.dump_snapshot);
    }
  }
  if (const auto locked = src_ref.source.lock()) {
    locked->DumpExplain(out, indent);
  } else {
    WriteIndentedLines(out, indent, src_ref.dump_snapshot);
  }
}

void ReleaseBitsetBudget(std::vector<uint64_t>* bits, size_t* charged_bytes,
                         OptCache* cache) noexcept {
  FreeVec(*bits);
  ReleaseCacheBytes(*cache, *charged_bytes);
}

Status ReserveAndAllocBitset(uint64_t row_count, std::vector<uint64_t>* bits,
                             size_t* charged_bytes, OptCache* cache,
                             const char* err_msg) {
  ReleaseBitsetBudget(bits, charged_bytes, cache);
  if (row_count == 0) {
    return Status::kSuccess;
  }
  const uint64_t words_u64 = ((row_count - 1) / 64) + 1;
  if (words_u64 > std::numeric_limits<size_t>::max() / sizeof(uint64_t)) {
    return StatusError(StatusCode::kMemoryLimitExceeded, err_msg);
  }
  const auto words = static_cast<size_t>(words_u64);
  const size_t bytes = words * sizeof(uint64_t);
  if (cache != nullptr && cache->has_value() && bytes > 0 &&
      !(*cache)->Reserve(bytes)) {
    return StatusError(StatusCode::kMemoryLimitExceeded, err_msg);
  }
  *charged_bytes = bytes;
  return RunAllocSafeWithRollback(
      [&]() {
        bits->assign(words, 0);
        return Status::kSuccess;
      },
      [&]() { ReleaseBitsetBudget(bits, charged_bytes, cache); }, err_msg);
}

Status AddDeltaRelationRow(relational_detail::Relation* rel, const Row& row,
                           size_t* delta_bytes, BatchCache* delta_cache,
                           size_t delta_budget) {
  const size_t row_bytes = EstimateRowMemoryBytes(row) + sizeof(Row);
  auto release = [&]() {
    if (*delta_bytes > 0) {
      delta_cache->Release(*delta_bytes);
      *delta_bytes = 0;
    }
  };
  if (!rel->HasSpill()) {
    if (AlwaysSpill() ||
        WillAddExceedRaw(*delta_bytes, row_bytes, delta_budget) ||
        !delta_cache->Reserve(row_bytes)) {
      release();
      rel->EnsureSpill();
      RETURN_IF_FAIL(rel->GetStatus());
    } else {
      *delta_bytes += row_bytes;
    }
  }
  return RunAllocSafeWithRollback(
      [&]() {
        rel->AddRow(row);
        return rel->GetStatus();
      },
      release, "recursive CTE delta allocation failed");
}

void SetBit(std::vector<uint64_t>* bits, uint64_t idx) {
  const auto word = static_cast<size_t>(idx >> 6);
  if (word >= bits->size()) {
    bits->resize(word + 1, 0);
  }
  (*bits)[word] |= (uint64_t{1} << (idx & 63U));
}

bool GetBit(const std::vector<uint64_t>& bits, uint64_t idx) noexcept {
  const auto word = static_cast<size_t>(idx >> 6);
  return word < bits.size() && (bits[word] & (uint64_t{1} << (idx & 63U))) != 0;
}

StatusOr<bool> JoinValueEqual(const Value& left, const Value& right,
                              bool null_safe = false) {
  if (left.IsNull() || right.IsNull()) {
    return null_safe && left.IsNull() && right.IsNull();
  }
  ASSIGN_OR_RETURN(
      Value, r,
      TryEvaluateBinary(null_safe ? BinaryOperation::kIsNotDistinctFrom
                                  : BinaryOperation::kEquals,
                        left, right));
  return !r.IsNull() && r.Truthy();
}

StatusOr<int> CompareJoinKeys(const Row& a, const Row& b,
                              const std::vector<slot_t>& ac,
                              const std::vector<slot_t>& bc,
                              const std::vector<bool>& ascending,
                              const std::vector<bool>& null_safe) {
  const Value kNull;
  for (size_t i = 0; i < ac.size(); ++i) {
    const Value& lhs = ac[i] < a.Count() ? a[ac[i]] : kNull;
    const Value& rhs = bc[i] < b.Count() ? b[bc[i]] : kNull;
    const bool ns = i < null_safe.size() && null_safe[i];
    ASSIGN_OR_RETURN(bool, eq, JoinValueEqual(lhs, rhs, ns));
    if (eq) {
      continue;
    }
    const int cmp =
        CompareUnderCollation(lhs, rhs, ResolveCollation(lhs, rhs)) < 0 ? -1
                                                                        : 1;
    const bool asc = i >= ascending.size() || ascending[i];
    return asc ? cmp : -cmp;
  }
  return 0;
}

bool IsJoinPredicateError(const Status& status) {
  return status == Status::kInvalidArgument || status == Status::kIsInfinity;
}

StatusOr<bool> EvalInnerJoinConjuncts(const std::vector<Expression>& conjuncts,
                                      const Schema& schema, const Row& row) {
  Status fatal = Status::kSuccess;
  const auto pass = relational_detail::EvaluateConjunctsTolerant(
      conjuncts, [&](const Expression& c) -> StatusOr<Value> {
        auto value = c->TryEvaluate(row, schema);
        if (!value.HasValue() && !IsJoinPredicateError(value.GetStatus())) {
          // Stop on cancellation, resource failures and internal errors.
          fatal = value.GetStatus();
          return Value();
        }
        return value;
      });
  if (!fatal.ok()) return fatal;
  return pass;
}

StatusOr<bool> EvalJoinPair(JoinKind kind, const Expression& pred,
                            const std::vector<Expression>& conjuncts,
                            const Schema& schema, const Row& l, const Row& r) {
  if (!pred) {
    return true;
  }
  const Row combined = l + r;
  if (kind == JoinKind::kInner) {
    return EvalInnerJoinConjuncts(conjuncts, schema, combined);
  }
  ASSIGN_OR_RETURN(Value, res, pred->TryEvaluate(combined, schema));
  return !res.IsNull() && res.Truthy();
}

enum class PairTruth : uint8_t { kFalse, kTrue, kUnknown };

// Three-valued pair verdict on the AST, the semantic reference.
StatusOr<PairTruth> EvalJoinPairTruth(const Expression& pred,
                                      const Schema& schema, const Row& l,
                                      const Row& r) {
  if (!pred) {
    return PairTruth::kTrue;
  }
  ASSIGN_OR_RETURN(Value, res, pred->TryEvaluate(l + r, schema));
  if (res.IsNull()) {
    return PairTruth::kUnknown;
  }
  return res.Truthy() ? PairTruth::kTrue : PairTruth::kFalse;
}

// `unknown`: some pair compared UNKNOWN and none TRUE. NOT IN then rejects
// the row and a three-valued mark is NULL.
Status EmitUnmatchedLeft(JoinKind kind, OutTileBuilder* out, const Row& row,
                         const RowPosition& pos, size_t right_width,
                         const RowPosition& outer_pos, bool unknown = false) {
  if (kind == JoinKind::kAnti ||
      (kind == JoinKind::kNullAwareAnti && !unknown)) {
    return out->Append(row, pos);
  }
  if (kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter ||
      kind == JoinKind::kSingle) {
    return out->AppendNullPadded(row, right_width, /*null_on_left=*/false,
                                 outer_pos);
  }
  if (kind == JoinKind::kMark) {
    return out->AppendCombined(
        row, Row({unknown ? Value() : Value(int64_t{0})}), outer_pos);
  }
  return Status::kSuccess;
}

StatusOr<bool> EmitMatchedPair(JoinKind kind, OutTileBuilder* out,
                               const Row& left, const RowPosition& pos,
                               const Row& right, bool* matched, size_t* matches,
                               const char* single_err) {
  if (kind == JoinKind::kSingle && *matches >= 1) {
    return InvalidArg(single_err);
  }
  *matched = true;
  ++(*matches);
  if (kind == JoinKind::kSemi) {
    RETURN_IF_FAIL(out->Append(left, pos));
    return true;
  }
  if (kind == JoinKind::kAnti || kind == JoinKind::kNullAwareAnti) {
    return true;
  }
  if (kind == JoinKind::kMark) {
    RETURN_IF_FAIL(out->AppendCombined(left, Row({Value(int64_t{1})}), pos));
    return true;
  }
  RETURN_IF_FAIL(out->AppendCombined(left, right, pos));
  return false;
}

template <typename Store, typename GetPos>
StatusOr<bool> DrainUnmatchedRightStore(
    PipelineContext* ctx, Store& store, TileArena* tile_arena, TileView* tile,
    size_t* idx, uint64_t* gidx, const std::vector<uint64_t>& matched_bits,
    size_t left_width, OutTileBuilder* out, bool* done, GetPos&& get_pos,
    bool reset_on_err = false) {
  size_t iter = 0;
  while (out->Size() < out->Cap()) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    if (*idx >= tile->Size()) {
      ResetWireTile(ctx, *tile_arena, *tile);
      *idx = 0;
      StatusOr<bool> got = store.NextTile(*tile_arena, tile);
      if (!got.HasValue()) {
        if (reset_on_err) {
          const Status st = store.ResetCursor();
          (void)st;
          ResetWireTile(ctx, *tile_arena, *tile, /*release=*/true);
          *idx = 0;
          *gidx = 0;
        }
        return got.GetStatus();
      }
      if (!got.Value() || tile->Empty()) {
        ResetWireTile(ctx, *tile_arena, *tile, /*release=*/true);
        *done = true;
        return false;
      }
    }
    const auto r = static_cast<uint32_t>(*idx);
    const Row rr = tile->RowAt(r);
    const RowPosition pos = get_pos(*tile, r);
    ++(*idx);
    if (!GetBit(matched_bits, (*gidx)++)) {
      RETURN_IF_FAIL(
          out->AppendNullPadded(rr, left_width, /*null_on_left=*/true, pos));
    }
  }
  return true;
}

bool IsPlainCrossJoin(const OocCrossJoinContext& c) noexcept {
  return !c.residual && c.kind == JoinKind::kInner && !c.prefer_bnl;
}

void DumpCrossHeader(std::ostream& out, int indent,
                     const OocCrossJoinContext& c) {
  if (IsPlainCrossJoin(c)) {
    out << Pad(indent) << "CrossJoin:\n";
  } else {
    out << Pad(indent) << "BatchNestedLoopJoin(block_size=" << c.block_size_hint
        << ", kind=" << static_cast<int>(c.kind) << ")\n";
  }
}

// Bit-exact equality for LRU cache keys (does not fold -0/+0, NaN, or CI).
bool IdenticalValue(const Value& a, const Value& b) {
  if (a.type != b.type || a.Collation() != b.Collation()) {
    return false;
  }
  if (a.IsNull() || b.IsNull()) {
    return a.IsNull() && b.IsNull();
  }
  switch (a.type) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      return a.value.int_value == b.value.int_value;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      return a.value.timestamp_value == b.value.timestamp_value;
    case ValueType::kInterval:
      return a.AsInterval() == b.AsInterval();
    case ValueType::kDouble:
      return std::bit_cast<uint64_t>(a.value.double_value) ==
             std::bit_cast<uint64_t>(b.value.double_value);
    case ValueType::kVarChar:
      return a.value.varchar_value == b.value.varchar_value;
    default:
      return false;
  }
}

bool EqualRowsExact(const Row& a, const Row& b) {
  return a.Count() == b.Count() &&
         std::equal(a.values_.begin(), a.values_.end(), b.values_.begin(),
                    IdenticalValue);
}

struct IEJoinBudgets {
  size_t main_budget{4096};
  size_t aux_budget{4096};
};

// Partition JoinBudget across 4 main residents (right_sorter_, left_sorter_,
// block_r_, left_replay_store_) and 5 auxiliary bypass/error stores
// (err_right_, null_right_, null_left_, err_left_, right_replay_) so all 9
// budgets sum to <= budget_bytes whenever budget_bytes >= kMinJoinMemBudget.
IEJoinBudgets ComputeIEJoinBudgets(size_t budget_bytes) noexcept {
  constexpr size_t kMainResidents = 4;
  constexpr size_t kAuxResidents = 5;
  const size_t aux_budget = std::max<size_t>(4096, budget_bytes / 64);
  const size_t aux_total = std::min(budget_bytes, kAuxResidents * aux_budget);
  const size_t main_budget =
      std::max<size_t>(4096, (budget_bytes - aux_total) / kMainResidents);
  return {.main_budget = main_budget, .aux_budget = aux_budget};
}

constexpr size_t RightBlockAuxBytes(size_t n) noexcept {
  const size_t n_words = n == 0 ? 0 : ((n - 1) / 64) + 1;
  const size_t n_sum = n_words == 0 ? 0 : ((n_words - 1) / 64) + 1;
  return n * (sizeof(uint32_t) + sizeof(int64_t)) +
         (n_words + n_sum) * sizeof(uint64_t);
}

}  // namespace

// --- 1. OocMergeJoinSource ---

OocMergeJoinSource::OocMergeJoinSource(
    OocSetOpInputStream left, OocSetOpInputStream right,
    std::vector<slot_t> left_cols, std::vector<slot_t> right_cols,
    JoinKind kind, size_t left_width, size_t right_width, Expression residual,
    Schema residual_schema, Schema output_schema,
    std::vector<bool> key_ascending, std::vector<bool> key_null_safe)
    : left_cols_(std::move(left_cols)),
      right_cols_(std::move(right_cols)),
      key_ascending_(std::move(key_ascending)),
      key_null_safe_(std::move(key_null_safe)),
      kind_(kind),
      left_width_(left_width),
      right_width_(right_width),
      residual_(std::move(residual)),
      residual_conjuncts_(SplitConjuncts(residual_)),
      residual_schema_(std::move(residual_schema)),
      output_schema_(std::move(output_schema)) {
  left_.stream = std::move(left);
  right_.stream = std::move(right);
}

OocMergeJoinSource::~OocMergeJoinSource() {
  right_run_store_.reset();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  ReleaseCache(grant_cache_, true);
  consumer_guard_.reset();
}

Status OocMergeJoinSource::AdvanceCursor(PipelineContext* ctx, RowCursor* c) {
  ASSIGN_OR_RETURN(
      bool, ok,
      EnsureTileRow(ctx, c->stream.source.get(), c->stream.operators, &c->arena,
                    &c->tile, &c->idx, &c->eof));
  c->has_cur = ok;
  if (ok) {
    const auto r = static_cast<uint32_t>(c->idx);
    c->cur = c->tile.RowAt(r);
    c->cur_pos = c->tile.PositionAt(r);
    ++c->idx;
  }
  return Status::kSuccess;
}

bool OocMergeJoinSource::KeyCannotMatch(const Row& row,
                                        const std::vector<slot_t>& cols,
                                        const std::vector<bool>& null_safe) {
  for (size_t i = 0; i < cols.size(); ++i) {
    if (i < null_safe.size() && null_safe[i]) {
      continue;
    }
    const slot_t col = cols[i];
    if (col >= row.Count() ||
        relational_detail::ValueContainsUnmatchable(row[col])) {
      return true;
    }
  }
  return false;
}

StatusOr<int> OocMergeJoinSource::CompareKeys(const Row& l,
                                              const Row& r) const {
  return CompareJoinKeys(l, r, left_cols_, right_cols_, key_ascending_,
                         key_null_safe_);
}

StatusOr<int> OocMergeJoinSource::CompareLeftKeys(const Row& a,
                                                  const Row& b) const {
  return CompareJoinKeys(a, b, left_cols_, left_cols_, key_ascending_,
                         key_null_safe_);
}

StatusOr<bool> OocMergeJoinSource::PairPasses(const Row& l,
                                              const Row& r) const {
  return EvalJoinPair(kind_, residual_, residual_conjuncts_, residual_schema_,
                      l, r);
}

Status OocMergeJoinSource::Open(PipelineContext* ctx) {
  budget_bytes_ = JoinBudget(ctx);
  for (RowCursor* c : {&left_, &right_}) {
    ResetWireTile(ctx, c->arena, c->tile, /*release=*/true);
    c->idx = 0;
    c->eof = c->has_cur = false;
    c->cur = Row();
    c->cur_pos = RowPosition();
  }
  in_run_ = active_left_matched_ = scan_right_active_ =
      draining_unmatched_right_ = false;
  right_run_store_.reset();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  ResetGrantCache(ctx, consumer_guard_, grant_cache_,
                  ComputeOocGrantRefillBytes(budget_bytes_));
  active_left_row_ = Row();
  active_left_pos_ = RowPosition();
  ResetWireTile(ctx, active_right_arena_, active_right_tile_, /*release=*/true);
  ResetWireTile(ctx, unmatched_right_arena_, unmatched_right_tile_,
                /*release=*/true);
  pending_out_.Release();
  active_right_idx_ = unmatched_right_idx_ = 0;
  active_right_global_idx_ = unmatched_right_global_idx_ = 0;
  RETURN_IF_FAIL(OpenStream(ctx, left_.stream));
  RETURN_IF_FAIL(OpenStream(ctx, right_.stream));
  RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
  return AdvanceCursor(ctx, &right_);
}

StatusOr<bool> OocMergeJoinSource::NextTile(PipelineContext* ctx,
                                            TileArena& arena, TileView* out,
                                            size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  OutTileBuilder out_b(pending_out_, arena, output_schema_, max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  const bool semi = kind_ == JoinKind::kSemi;
  const bool anti = kind_ == JoinKind::kAnti;
  const bool right_outer = IsRightOuter(kind_);
  auto emit_left = [&](const Row& r, const RowPosition& p) -> Status {
    return EmitUnmatchedLeft(kind_, &out_b, r, p, right_width_, RowPosition());
  };
  auto rewind_run = [&](TileArena* tile_arena, TileView* tile, size_t* idx,
                        uint64_t* gidx) -> Status {
    RETURN_IF_FAIL(right_run_store_->ResetCursor());
    ResetWireTile(ctx, *tile_arena, *tile);
    *idx = 0;
    *gidx = 0;
    return Status::kSuccess;
  };
  auto next_run_row = [&](TileArena* tile_arena, TileView* tile, size_t* idx,
                          uint64_t* gidx, Row* row_out,
                          uint64_t* ridx_out) -> StatusOr<bool> {
    if (*idx >= tile->Size()) {
      ResetWireTile(ctx, *tile_arena, *tile);
      *idx = 0;
      ASSIGN_OR_RETURN(bool, got,
                       right_run_store_->NextTile(*tile_arena, tile));
      if (!got) {
        ResetWireTile(ctx, *tile_arena, *tile, /*release=*/true);
        return false;
      }
    }
    *row_out = tile->RowAt(static_cast<uint32_t>((*idx)++));
    *ridx_out = (*gidx)++;
    return true;
  };
  auto end_run = [&]() {
    ResetWireTile(ctx, active_right_arena_, active_right_tile_,
                  /*release=*/true);
    ResetWireTile(ctx, unmatched_right_arena_, unmatched_right_tile_,
                  /*release=*/true);
    right_run_store_.reset();
    ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                        &grant_cache_);
    in_run_ = false;
  };
  auto step_left_unmatched = [&]() -> Status {
    RETURN_IF_FAIL(emit_left(left_.cur, left_.cur_pos));
    return AdvanceCursor(ctx, &left_);
  };
  auto step_right_unmatched = [&]() -> Status {
    if (right_outer) {
      RETURN_IF_FAIL(out_b.AppendNullPadded(right_.cur, left_width_,
                                            /*null_on_left=*/true,
                                            RowPosition()));
    }
    return AdvanceCursor(ctx, &right_);
  };
  while (out_b.Size() < out_b.Cap()) {
    if (draining_unmatched_right_) {
      bool done = false;
      ASSIGN_OR_RETURN(
          bool, yielded,
          DrainUnmatchedRightStore(
              ctx, *right_run_store_, &unmatched_right_arena_,
              &unmatched_right_tile_, &unmatched_right_idx_,
              &unmatched_right_global_idx_, right_matched_bits_, left_width_,
              &out_b, &done,
              [](const TileView&, uint32_t) { return RowPosition(); }));
      if (!yielded && done) {
        draining_unmatched_right_ = false;
        end_run();
      }
      continue;
    }
    if (scan_right_active_) {
      bool done_left = false;
      size_t iter = 0;
      Row r;
      uint64_t ridx = 0;
      while (out_b.Size() < out_b.Cap()) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
        ASSIGN_OR_RETURN(bool, got,
                         next_run_row(&active_right_arena_, &active_right_tile_,
                                      &active_right_idx_,
                                      &active_right_global_idx_, &r, &ridx));
        if (!got) {
          done_left = true;
          break;
        }
        ASSIGN_OR_RETURN(bool, ok, PairPasses(active_left_row_, r));
        if (!ok) {
          continue;
        }
        active_left_matched_ = true;
        if (right_outer) {
          SetBit(&right_matched_bits_, ridx);
        }
        if (semi || anti) {
          if (semi) {
            RETURN_IF_FAIL(out_b.Append(active_left_row_, active_left_pos_));
          }
          done_left = true;
          break;
        }
        RETURN_IF_FAIL(
            out_b.AppendCombined(active_left_row_, r, RowPosition()));
      }
      if (done_left) {
        scan_right_active_ = false;
        ResetWireTile(ctx, active_right_arena_, active_right_tile_);
        active_right_idx_ = 0;
        if (!active_left_matched_) {
          RETURN_IF_FAIL(emit_left(active_left_row_, active_left_pos_));
        }
      }
      continue;
    }
    if (in_run_) {
      bool same_left = false;
      if (left_.has_cur &&
          !KeyCannotMatch(left_.cur, left_cols_, key_null_safe_)) {
        ASSIGN_OR_RETURN(int, lcmp,
                         CompareLeftKeys(left_.cur, active_left_row_));
        same_left = (lcmp == 0);
      }
      if (same_left) {
        active_left_row_ = std::move(left_.cur);
        active_left_pos_ = left_.cur_pos;
        RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
        if ((semi || anti) && !residual_) {
          if (semi) {
            RETURN_IF_FAIL(out_b.Append(active_left_row_, active_left_pos_));
          }
          continue;
        }
        active_left_matched_ = false;
        RETURN_IF_FAIL(rewind_run(&active_right_arena_, &active_right_tile_,
                                  &active_right_idx_,
                                  &active_right_global_idx_));
        scan_right_active_ = true;
        continue;
      }
      if (right_outer && right_run_store_ != nullptr) {
        RETURN_IF_FAIL(rewind_run(&unmatched_right_arena_,
                                  &unmatched_right_tile_, &unmatched_right_idx_,
                                  &unmatched_right_global_idx_));
        draining_unmatched_right_ = true;
      } else {
        end_run();
      }
      continue;
    }
    if (!left_.has_cur && !right_.has_cur) {
      break;
    }
    if (!left_.has_cur) {
      RETURN_IF_FAIL(step_right_unmatched());
      continue;
    }
    if (!right_.has_cur ||
        KeyCannotMatch(left_.cur, left_cols_, key_null_safe_)) {
      RETURN_IF_FAIL(step_left_unmatched());
      continue;
    }
    if (KeyCannotMatch(right_.cur, right_cols_, key_null_safe_)) {
      RETURN_IF_FAIL(step_right_unmatched());
      continue;
    }
    ASSIGN_OR_RETURN(int, cmp, CompareKeys(left_.cur, right_.cur));
    if (cmp != 0) {
      RETURN_IF_FAIL(cmp < 0 ? step_left_unmatched() : step_right_unmatched());
      continue;
    }
    active_left_row_ = std::move(left_.cur);
    active_left_pos_ = left_.cur_pos;
    RETURN_IF_FAIL(AdvanceCursor(ctx, &left_));
    if ((semi || anti) && !residual_) {
      while (right_.has_cur &&
             !KeyCannotMatch(right_.cur, right_cols_, key_null_safe_)) {
        ASSIGN_OR_RETURN(int, rcmp, CompareKeys(active_left_row_, right_.cur));
        if (rcmp != 0) {
          break;
        }
        RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
      }
      in_run_ = true;
      if (semi) {
        RETURN_IF_FAIL(out_b.Append(active_left_row_, active_left_pos_));
      }
      continue;
    }
    right_run_store_ = MakeSpillStore(ctx, budget_bytes_, AlwaysSpill());
    ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                        &grant_cache_);
    size_t iter = 0;
    while (right_.has_cur &&
           !KeyCannotMatch(right_.cur, right_cols_, key_null_safe_)) {
      ASSIGN_OR_RETURN(int, rcmp, CompareKeys(active_left_row_, right_.cur));
      if (rcmp != 0) {
        break;
      }
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      RETURN_IF_FAIL(right_run_store_->AppendRow(right_.cur, right_.cur_pos));
      RETURN_IF_FAIL(AdvanceCursor(ctx, &right_));
    }
    RETURN_IF_FAIL(right_run_store_->Seal());
    if (right_outer) {
      RETURN_IF_FAIL(ReserveAndAllocBitset(
          right_run_store_->RowCount(), &right_matched_bits_,
          &right_bits_charged_bytes_, &grant_cache_,
          "merge join bitmap exceeds operator grant"));
    }
    in_run_ = true;
    active_left_matched_ = false;
    RETURN_IF_FAIL(rewind_run(&active_right_arena_, &active_right_tile_,
                              &active_right_idx_, &active_right_global_idx_));
    scan_right_active_ = true;
  }
  return out_b.Finish(out);
}

void OocMergeJoinSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "MergeJoin (sorted keys)\n";
  DumpStreamChain(out, indent + 2, true, left_.stream.source,
                  left_.stream.operators);
  DumpStreamChain(out, indent + 2, true, right_.stream.source,
                  right_.stream.operators);
}

// --- 2. OocAppendableChunkStore & OocBandJoinSource ---

struct OocAppendableChunkStore {
  struct Options {
    SpillStore* spill_store{nullptr};
    size_t memory_budget_bytes{16ULL << 20};
    QueryMemoryGrant* grant{nullptr};
    bool register_consumer_guard{true};
    size_t io_buffer_bytes{SpillStore::kBlockSize};
    bool force_spill{false};
  };
  struct SpanMeta {
    uint64_t start_row{0};
    uint64_t row_count{0};
    KeyRange range{};
    SpillSegmentId segment_id{kInvalidSpillSegmentId};
  };
  struct BandFilter {
    BinaryOperation op{BinaryOperation::kLessThan};
    int64_t left_key{0};
  };
  enum class BandDecision : uint8_t { kMatch = 0, kSkip = 1, kStopAll = 2 };

  explicit OocAppendableChunkStore(Options options)
      : options_(options),
        spill_store_alive_(options_.spill_store != nullptr
                               ? options_.spill_store->LifetimeToken()
                               : SpillStore::LifetimeTokenHandle{}) {
    if (options_.grant != nullptr) {
      if (options_.register_consumer_guard) {
        consumer_guard_.emplace(options_.grant);
      }
      grant_cache_.emplace(options_.grant, ComputeOocGrantRefillBytes(
                                               options_.memory_budget_bytes));
    }
  }
  ~OocAppendableChunkStore() { Reset(); }
  OocAppendableChunkStore(const OocAppendableChunkStore&) = delete;
  OocAppendableChunkStore& operator=(const OocAppendableChunkStore&) = delete;
  OocAppendableChunkStore(OocAppendableChunkStore&&) = delete;
  OocAppendableChunkStore& operator=(OocAppendableChunkStore&&) = delete;

  [[nodiscard]] size_t EffectiveBudgetBytes() const noexcept {
    size_t b = options_.memory_budget_bytes;
    if (options_.grant != nullptr &&
        (b == 0 || options_.grant->OperatorBudgetBytes() < b)) {
      b = options_.grant->OperatorBudgetBytes();
    }
    return b;
  }
  [[nodiscard]] size_t EffectiveIoBufferBytes() const noexcept {
    const size_t b = EffectiveBudgetBytes();
    return b > 0 ? std::min(options_.io_buffer_bytes,
                            std::max<size_t>(4096, b / 4))
                 : options_.io_buffer_bytes;
  }
  [[nodiscard]] size_t StagingFlushBytes() const noexcept {
    const size_t b = EffectiveBudgetBytes();
    return b == 0 ? (256ULL << 10)
                  : std::clamp<size_t>(b / 4, 4096, 256ULL << 10);
  }
  [[nodiscard]] bool Spilled() const noexcept { return spilled_; }
  [[nodiscard]] bool WillSpillOnAppend() const noexcept {
    return spilled_ || options_.force_spill || AlwaysSpill() ||
           (options_.grant != nullptr && options_.grant->SpillRequested() &&
            options_.spill_store != nullptr);
  }
  [[nodiscard]] bool Empty() const noexcept {
    return total_rows_ == 0 && staging_rows_.empty();
  }
  [[nodiscard]] uint64_t RowCount() const noexcept {
    return total_rows_ + staging_rows_.size();
  }

  static BandDecision EvaluateBand(const KeyRange& r, BinaryOperation op,
                                   int64_t lv) noexcept {
    if (!r.has) {
      return BandDecision::kSkip;
    }
    switch (op) {
      case BinaryOperation::kLessThan:
        return r.max <= lv ? BandDecision::kSkip : BandDecision::kMatch;
      case BinaryOperation::kLessThanEquals:
        return r.max < lv ? BandDecision::kSkip : BandDecision::kMatch;
      case BinaryOperation::kGreaterThan:
        return r.min >= lv ? BandDecision::kStopAll : BandDecision::kMatch;
      case BinaryOperation::kGreaterThanEquals:
        return r.min > lv ? BandDecision::kStopAll : BandDecision::kMatch;
      default:
        return BandDecision::kStopAll;
    }
  }

  void TrimCodecScratch() {
    if (scratch_codec_.capacity() >
        std::max<size_t>(64ULL << 10, StagingFlushBytes() * 4)) {
      std::string().swap(scratch_codec_);
    }
  }

  static void AbortWriter(std::unique_ptr<SpillSegmentWriter>& w) noexcept {
    if (w != nullptr) {
      w->Abort();
      w.reset();
    }
  }

  [[nodiscard]] StatusOr<std::unique_ptr<SpillSegmentWriter>> OpenNewWriter()
      const {
    auto w = std::make_unique<SpillSegmentWriter>(options_.spill_store,
                                                  EffectiveIoBufferBytes());
    if (const Status st = w->EnsureOpen(); st != Status::kSuccess) {
      w->Abort();
      return st;
    }
    return w;
  }

  Status WriteEncoded(SpillSegmentWriter* w, const TileView& tile) {
    const Status st = WriteTile(w, tile, &scratch_codec_, StagingFlushBytes());
    TrimCodecScratch();
    return st;
  }

  [[nodiscard]] Status TransitionToSpill() {
    if (spilled_) {
      return Status::kSuccess;
    }
    if (options_.spill_store == nullptr) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "OocAppendableChunkStore missing SpillStore");
    }
    ASSIGN_OR_RETURN(std::unique_ptr<SpillSegmentWriter>, w, OpenNewWriter());
    ScopeExit abort_w([&]() { AbortWriter(w); });
    const uint64_t w_start =
        mem_meta_.empty() ? total_rows_ : mem_meta_.front().start_row;
    uint64_t w_rows = 0;
    KeyRange w_range;
    for (size_t i = 0; i < mem_tiles_.size(); ++i) {
      RETURN_IF_FAIL(WriteEncoded(w.get(), mem_tiles_[i]));
      w_rows += mem_meta_[i].row_count;
      w_range.Merge(mem_meta_[i].range);
    }
    RETURN_IF_FAIL(w->Flush());
    abort_w.Release();
    writer_ = std::move(w);
    writer_start_row_ = w_start;
    writer_row_count_ = w_rows;
    writer_range_ = w_range;
    FreeVec(mem_tiles_);
    FreeVec(mem_meta_);
    if (grant_cache_.has_value()) {
      if (staging_reserved_bytes_ == 0) {
        grant_cache_->ReleaseAll();
      } else {
        grant_cache_->Release(mem_bytes_);
      }
    }
    mem_bytes_ = 0;
    spilled_ = true;
    return Status::kSuccess;
  }

  [[nodiscard]] Status WriteTileToWriter(const TileView& tile,
                                         const KeyRange& range) {
    if (options_.spill_store == nullptr) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "OocAppendableChunkStore missing SpillStore");
    }
    const bool created = writer_ == nullptr;
    if (created) {
      ASSIGN_OR_RETURN(std::unique_ptr<SpillSegmentWriter>, w, OpenNewWriter());
      writer_ = std::move(w);
      writer_start_row_ = total_rows_;
      writer_row_count_ = 0;
      writer_range_ = {};
    }
    if (const Status st = WriteEncoded(writer_.get(), tile);
        st != Status::kSuccess) {
      AbortWriter(writer_);
      if (created && segments_.empty()) {
        spilled_ = false;
      }
      return st;
    }
    writer_row_count_ += tile.Size();
    writer_range_.Merge(range);
    return Status::kSuccess;
  }

  void ClearStagingMeta() noexcept {
    staging_bytes_ = staging_reserved_bytes_ = 0;
    staging_range_ = {};
  }
  [[nodiscard]] Status FlushStaging() {
    if (staging_rows_.empty()) {
      ReleaseCacheBytes(grant_cache_, staging_reserved_bytes_);
      return Status::kSuccess;
    }
    const size_t init_slab = std::clamp<size_t>(staging_bytes_, kTileAlignBytes,
                                                TileArena::kMaxGrowthSlabBytes);
    TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
    TileView packed;
    RETURN_IF_FAIL(PackUntypedRowsToTile(staging_rows_, staging_positions_,
                                         owned, &packed));
    bool pinned = false;
    size_t alloc_bytes = 0;
    if (!spilled_) {
      alloc_bytes = owned.CapacityBytes();
      ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
      if (pin) {
        packed.AddPin(std::move(pin));
      }
      pinned = true;
    }
    RETURN_IF_FAIL(AppendReadyTile(packed, pinned, staging_reserved_bytes_,
                                   staging_range_, alloc_bytes));
    staging_rows_.clear();
    staging_positions_.clear();
    ClearStagingMeta();
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendReadyTile(const TileView& tile,
                                       bool already_pinned, size_t reserved,
                                       const KeyRange& range,
                                       size_t pinned_alloc_bytes = 0) {
    const size_t tile_rows = tile.Size();
    if (spilled_) {
      RETURN_IF_FAIL(WriteTileToWriter(tile, range));
      ReleaseCacheBytes(grant_cache_, reserved);
      total_rows_ += tile_rows;
      return Status::kSuccess;
    }
    size_t tile_bytes = already_pinned ? std::max(EstimateTileMemoryBytes(tile),
                                                  pinned_alloc_bytes)
                                       : EstimateTileMemoryBytes(tile);
    const size_t budget = EffectiveBudgetBytes();
    const bool arb_spill = options_.grant != nullptr &&
                           options_.grant->SpillRequested() &&
                           options_.spill_store != nullptr;
    bool need_spill = options_.force_spill || AlwaysSpill() || arb_spill ||
                      WillAddExceed(mem_bytes_, tile_bytes, budget);
    TileView pinned;
    if (!need_spill && !already_pinned) {
      size_t alloc_bytes = 0;
      const Status st = CloneTileToPinned(
          tile, &pinned, nullptr, TileArenaBilling::kExternallyAccounted,
          &alloc_bytes);
      if (!st.ok()) {
        if (st.GetCode() != StatusCode::kMemoryLimitExceeded) {
          return st;
        }
        need_spill = true;
      } else {
        tile_bytes = std::max(EstimateTileMemoryBytes(pinned), alloc_bytes);
        need_spill = WillAddExceed(mem_bytes_, tile_bytes, budget);
      }
    }
    const size_t extra = tile_bytes - std::min(reserved, tile_bytes);
    size_t extra_res = 0;
    if (!need_spill && grant_cache_.has_value()) {
      if (!grant_cache_->Reserve(extra)) {
        need_spill = true;
      } else {
        extra_res = extra;
      }
    }
    if (need_spill) {
      pinned.Reset();
      ScopeExit undo([&]() { ReleaseCacheBytes(grant_cache_, extra_res); });
      RETURN_IF_FAIL(TransitionToSpill());
      RETURN_IF_FAIL(WriteTileToWriter(tile, range));
      undo.Release();
      if (grant_cache_.has_value()) {
        grant_cache_->Release(reserved + extra_res);
        grant_cache_->FlushUnusedCache();
      }
      if (arb_spill) {
        (void)options_.grant->ReleaseUnusedGrantForReclaim();
      }
      total_rows_ += tile_rows;
      return Status::kSuccess;
    }
    if (already_pinned) {
      pinned = tile;
    }
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() {
          mem_meta_.push_back({.start_row = total_rows_,
                               .row_count = tile_rows,
                               .range = range});
          mem_tiles_.push_back(std::move(pinned));
          return Status::kSuccess;
        },
        [&]() {
          if (mem_meta_.size() > mem_tiles_.size()) {
            mem_meta_.pop_back();
          }
          ReleaseCacheBytes(grant_cache_, extra_res);
        },
        "appendable chunk store alloc failed"));
    if (grant_cache_.has_value() && reserved > tile_bytes) {
      grant_cache_->Release(reserved - tile_bytes);
    }
    mem_bytes_ += tile_bytes;
    total_rows_ += tile_rows;
    return Status::kSuccess;
  }

  [[nodiscard]] Status AppendTile(const TileView& tile, KeyRange range = {}) {
    if (tile.Empty()) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(FlushStaging());
    return AppendReadyTile(tile, /*already_pinned=*/false, 0, range);
  }

  [[nodiscard]] Status AppendRow(const Row& row, RowPosition pos,
                                 std::optional<int64_t> key = std::nullopt) {
    return RunAllocSafe(
        [&]() -> Status {
          const size_t rb = EstimateRowMemoryBytes(row) + sizeof(RowPosition);
          size_t res = 0;
          if (grant_cache_.has_value()) {
            if (!grant_cache_->Reserve(rb)) {
              if (!staging_rows_.empty()) {
                RETURN_IF_FAIL(FlushStaging());
              }
              if (!grant_cache_.has_value() || !grant_cache_->Reserve(rb)) {
                RETURN_IF_FAIL(TransitionToSpill());
                TileArena single_arena(
                    nullptr, TileArenaBilling::kExternallyAccounted,
                    std::clamp<size_t>(rb, kTileAlignBytes,
                                       TileArena::kMaxGrowthSlabBytes));
                TileView single;
                RETURN_IF_FAIL(
                    PackUntypedRowsToTile(std::span<const Row>(&row, 1),
                                          std::span<const RowPosition>(&pos, 1),
                                          single_arena, &single));
                KeyRange kr;
                kr.AddOpt(key);
                RETURN_IF_FAIL(WriteTileToWriter(single, kr));
                ++total_rows_;
                return Status::kSuccess;
              }
            }
            res = rb;
          }
          {
            ScopeExit undo([&]() {
              if (staging_rows_.size() > staging_positions_.size()) {
                staging_rows_.pop_back();
              }
              ReleaseCacheBytes(grant_cache_, res);
            });
            staging_rows_.push_back(row);
            staging_positions_.push_back(pos);
            undo.Release();
          }
          staging_reserved_bytes_ += res;
          staging_bytes_ += rb;
          staging_range_.AddOpt(key);
          const size_t budget = EffectiveBudgetBytes();
          if (staging_rows_.size() >= kDefaultVectorSize ||
              staging_bytes_ >= StagingFlushBytes() ||
              (!spilled_ && budget > 0 &&
               staging_bytes_ >= budget - std::min(mem_bytes_, budget))) {
            RETURN_IF_FAIL(FlushStaging());
          }
          return Status::kSuccess;
        },
        "appendable chunk store row alloc failed",
        StatusCode::kMemoryLimitExceeded,
        "appendable chunk store row too large");
  }

  [[nodiscard]] Status SealActiveWriter() {
    RETURN_IF_FAIL(FlushStaging());
    if (writer_ != nullptr) {
      if (writer_row_count_ == 0) {
        AbortWriter(writer_);
      } else {
        StatusOr<SpillSegmentId> id_or = writer_->Finish(true);
        if (!id_or.HasValue()) {
          AbortWriter(writer_);
          return id_or.GetStatus();
        }
        segments_.push_back({.start_row = writer_start_row_,
                             .row_count = writer_row_count_,
                             .range = writer_range_,
                             .segment_id = id_or.Value()});
        writer_.reset();
        writer_row_count_ = 0;
        writer_range_ = {};
        std::string().swap(scratch_codec_);
      }
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status ResetCursor() {
    RETURN_IF_FAIL(SealActiveWriter());
    reader_.reset();
    read_seg_idx_ = read_mem_idx_ = 0;
    read_gidx_ = 0;
    return Status::kSuccess;
  }

  [[nodiscard]] StatusOr<bool> NextTile(
      TileArena& arena, TileView* out, uint64_t* start_out = nullptr,
      std::optional<BandFilter> filter = std::nullopt, bool* stopped = nullptr,
      const TileView** view = nullptr) {
    // A resident view lives only until the next store mutation. Disk reads
    // always target the caller's arena and tile.
    if (view) *view = out;
    return RunAllocSafe(
        [&]() -> StatusOr<bool> {
          if (stopped != nullptr) {
            *stopped = false;
          }
          while (read_seg_idx_ < segments_.size()) {
            const SpanMeta& seg = segments_[read_seg_idx_];
            if (reader_ == nullptr) {
              const BandDecision dec =
                  filter ? EvaluateBand(seg.range, filter->op, filter->left_key)
                         : BandDecision::kMatch;
              if (dec == BandDecision::kStopAll) {
                read_seg_idx_ = segments_.size();
                read_mem_idx_ = mem_tiles_.size();
                if (stopped != nullptr) {
                  *stopped = true;
                }
                out->Reset();
                return false;
              }
              if (dec != BandDecision::kMatch) {
                ++read_seg_idx_;
                continue;
              }
              if (options_.spill_store == nullptr ||
                  spill_store_alive_.expired()) {
                return InvalidArg("SpillStore is no longer alive");
              }
              reader_ = std::make_unique<SpillSegmentReader>(
                  options_.spill_store, seg.segment_id,
                  EffectiveIoBufferBytes());
              if (Status st = reader_->Open(); !st.ok()) {
                reader_.reset();
                return st;
              }
              read_gidx_ = seg.start_row;
            }
            StatusOr<bool> got =
                ReadTile(reader_.get(), arena, out, &scratch_codec_);
            TrimCodecScratch();
            if (!got.HasValue()) {
              reader_.reset();
              return got.GetStatus();
            }
            if (got.Value()) {
              if (start_out != nullptr) {
                *start_out = read_gidx_;
              }
              read_gidx_ += out->Size();
              return true;
            }
            reader_.reset();
            ++read_seg_idx_;
          }
          while (read_mem_idx_ < mem_tiles_.size()) {
            const SpanMeta& m = mem_meta_[read_mem_idx_];
            const BandDecision dec =
                filter ? EvaluateBand(m.range, filter->op, filter->left_key)
                       : BandDecision::kMatch;
            if (dec == BandDecision::kStopAll) {
              read_seg_idx_ = segments_.size();
              read_mem_idx_ = mem_tiles_.size();
              if (stopped != nullptr) {
                *stopped = true;
              }
              out->Reset();
              return false;
            }
            if (dec != BandDecision::kMatch) {
              ++read_mem_idx_;
              continue;
            }
            const auto& tile = mem_tiles_[read_mem_idx_++];
            if (view)
              *view = &tile;
            else
              *out = tile;
            if (start_out != nullptr) {
              *start_out = m.start_row;
            }
            read_gidx_ = m.start_row + tile.Size();
            return true;
          }
          out->Reset();
          return false;
        },
        filter ? "appendable chunk store band read failed"
               : "appendable chunk store read failed",
        StatusCode::kTooBigData);
  }

  [[nodiscard]] Status SeekToRow(uint64_t target, TileArena& arena,
                                 TileView* tile_out, size_t* row_out,
                                 uint64_t* start_out) {
    RETURN_IF_FAIL(ResetCursor());
    auto skip = [target](const std::vector<SpanMeta>& v, size_t& i) {
      while (i < v.size() && v[i].start_row + v[i].row_count <= target) {
        ++i;
      }
    };
    skip(segments_, read_seg_idx_);
    if (read_seg_idx_ >= segments_.size()) {
      skip(mem_meta_, read_mem_idx_);
    }
    while (true) {
      tile_out->Reset();
      arena.Reset();
      uint64_t start = 0;
      ASSIGN_OR_RETURN(bool, got, NextTile(arena, tile_out, &start));
      if (!got || start + tile_out->Size() > target) {
        if (!got) {
          arena.ReleaseAll();
        }
        *row_out = got ? static_cast<size_t>(target - start) : 0;
        if (start_out != nullptr) {
          *start_out = got ? start : target;
        }
        return Status::kSuccess;
      }
    }
  }

  void Reset() noexcept {
    reader_.reset();
    AbortWriter(writer_);
    for (const SpanMeta& seg : segments_) {
      SpillStore::DropSegmentIfAlive(options_.spill_store, spill_store_alive_,
                                     seg.segment_id);
    }
    segments_.clear();
    FreeVec(mem_tiles_);
    FreeVec(mem_meta_);
    FreeVec(staging_rows_);
    FreeVec(staging_positions_);
    ClearStagingMeta();
    mem_bytes_ = read_seg_idx_ = read_mem_idx_ = 0;
    total_rows_ = writer_start_row_ = writer_row_count_ = read_gidx_ = 0;
    spilled_ = false;
    writer_range_ = {};
    std::string().swap(scratch_codec_);
    ReleaseCache(grant_cache_);
  }

  Options options_;
  SpillStore::LifetimeTokenHandle spill_store_alive_;
  std::optional<ConsumerGuard> consumer_guard_;
  OptCache grant_cache_;
  std::vector<TileView> mem_tiles_;
  std::vector<SpanMeta> mem_meta_;
  std::vector<Row> staging_rows_;
  std::vector<RowPosition> staging_positions_;
  size_t staging_bytes_{0};
  size_t staging_reserved_bytes_{0};
  KeyRange staging_range_;
  size_t mem_bytes_{0};
  uint64_t total_rows_{0};
  bool spilled_{false};
  std::unique_ptr<SpillSegmentWriter> writer_;
  uint64_t writer_start_row_{0};
  uint64_t writer_row_count_{0};
  KeyRange writer_range_;
  std::vector<SpanMeta> segments_;
  std::string scratch_codec_;
  std::unique_ptr<SpillSegmentReader> reader_;
  size_t read_seg_idx_{0};
  size_t read_mem_idx_{0};
  uint64_t read_gidx_{0};
};

namespace {

std::unique_ptr<OocAppendableChunkStore> MakeAppendStore(PipelineContext* ctx,
                                                         size_t budget,
                                                         bool register_guard) {
  return std::make_unique<OocAppendableChunkStore>(
      OocAppendableChunkStore::Options{
          .spill_store = &ctx->spill_store,
          .memory_budget_bytes = budget,
          .grant = &ctx->grant,
          .register_consumer_guard = register_guard,
          .force_spill = AlwaysSpill()});
}

enum class CacheStep : uint8_t { kReady, kYield, kEof };

StatusOr<bool> ReseekCacheIfNeeded(OocAppendableChunkStore& cache,
                                   bool out_nonempty, uint64_t target,
                                   TileArena& arena, TileView* tile,
                                   size_t* idx, uint64_t* start_out,
                                   bool* needs_reseek) {
  if (!*needs_reseek) {
    return false;
  }
  if (out_nonempty) {
    return true;
  }
  RETURN_IF_FAIL(cache.SeekToRow(target, arena, tile, idx, start_out));
  *needs_reseek = false;
  return false;
}

StatusOr<CacheStep> RefillCacheTile(
    const PipelineContext* ctx, OocAppendableChunkStore& cache,
    bool out_nonempty, TileArena& arena, TileView* tile, size_t* idx,
    uint64_t* start_out, bool* needs_reseek,
    std::optional<OocAppendableChunkStore::BandFilter> filter = std::nullopt,
    bool* stopped = nullptr, const TileView** view = nullptr) {
  if (out_nonempty && cache.Spilled()) {
    return CacheStep::kYield;
  }
  ResetWireTile(ctx, arena, *tile);
  *idx = 0;
  StatusOr<bool> got =
      cache.NextTile(arena, tile, start_out, filter, stopped, view);
  if (!got.HasValue()) {
    *needs_reseek = true;
    return got.GetStatus();
  }
  if (!got.Value()) {
    ResetWireTile(ctx, arena, *tile, /*release=*/true);
    return CacheStep::kEof;
  }
  return CacheStep::kReady;
}

Status CheckOrderedBandKey(ValueType cell_type, int64_t k,
                           std::optional<ValueType>* key_type, bool* have_prev,
                           int64_t* prev, const char* err_msg) {
  if (!key_type->has_value()) {
    *key_type = cell_type;
  }
  if (*have_prev && k < *prev) {
    return InvalidArg(err_msg);
  }
  *prev = k;
  *have_prev = true;
  return Status::kSuccess;
}

StatusOr<bool> RewindAppendCacheIfReady(const PipelineContext* ctx,
                                        OocAppendableChunkStore& cache,
                                        bool out_nonempty, TileArena& arena,
                                        TileView* tile, size_t* idx,
                                        uint64_t* start_gidx, uint64_t* gidx,
                                        bool* needs_reseek) {
  if (out_nonempty && cache.WillSpillOnAppend()) {
    return true;
  }
  RETURN_IF_FAIL(cache.ResetCursor());
  ResetWireTile(ctx, arena, *tile);
  *idx = 0;
  if (start_gidx != nullptr) {
    *start_gidx = 0;
  }
  *gidx = 0;
  *needs_reseek = false;
  return false;
}

}  // namespace

OocBandJoinSource::OocBandJoinSource(
    OocSetOpInputStream left, OocSetOpInputStream right, slot_t left_col,
    slot_t right_col, BinaryOperation comparison, Expression predicate,
    Schema residual_schema, JoinKind kind, size_t left_width,
    size_t right_width, Schema output_schema)
    : left_(std::move(left)),
      right_(std::move(right)),
      left_col_(left_col),
      right_col_(right_col),
      comparison_(comparison),
      predicate_(std::move(predicate)),
      predicate_conjuncts_(SplitConjuncts(predicate_)),
      residual_schema_(std::move(residual_schema)),
      kind_(kind),
      left_width_(left_width),
      right_width_(right_width),
      output_schema_(std::move(output_schema)),
      lazy_right_((comparison_ == BinaryOperation::kGreaterThan ||
                   comparison_ == BinaryOperation::kGreaterThanEquals) &&
                  !IsRightOuter(kind_)) {}

OocBandJoinSource::~OocBandJoinSource() {
  right_cache_.reset();
  right_matched_bits_.clear();
  ReleaseCache(grant_cache_, true);
  consumer_guard_.reset();
}

StatusOr<std::optional<int64_t>> OocBandJoinSource::ReadKey(const Row& r,
                                                            slot_t col) const {
  if (col >= r.Count()) {
    return Corrupt("BandJoin key column is outside the row");
  }
  const Value& v = r[col];
  if (v.IsNull()) {
    return std::optional<int64_t>{};
  }
  if ((v.type != ValueType::kInt64 && v.type != ValueType::kDate) ||
      v.IsUnsigned()) {
    return InvalidArg("BandJoin supports only signed INT64 and DATE keys");
  }
  if (key_type_.has_value() && *key_type_ != v.type) {
    return InvalidArg("BandJoin key columns must have the same type");
  }
  return v.value.int_value;
}

StatusOr<bool> OocBandJoinSource::PairPasses(const Row& l, const Row& r) const {
  return EvalJoinPair(kind_, predicate_, predicate_conjuncts_, residual_schema_,
                      l, r);
}

Status OocBandJoinSource::EnsureRightOpened(PipelineContext* ctx) {
  return EnsureStreamOpened(ctx, right_, &right_opened_);
}

Status OocBandJoinSource::Open(PipelineContext* ctx) {
  if (kind_ != JoinKind::kInner && predicate_conjuncts_.size() > 1) {
    return InvalidArg(
        "Non-INNER OocBandJoinSource supports at most one conjunct");
  }
  budget_bytes_ = JoinBudget(ctx);
  right_bits_charged_bytes_ = 0;
  ResetGrantCache(ctx, consumer_guard_, grant_cache_,
                  ComputeOocGrantRefillBytes(budget_bytes_));
  right_cache_ = MakeAppendStore(ctx, budget_bytes_ / 2, false);
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  have_prev_left_key_ = have_prev_right_key_ = left_eof_ = has_cur_left_ =
      cur_left_matched_ = right_opened_ = right_stream_eof_ =
          right_cursor_needs_reseek_ = flushing_right_outer_ =
              right_outer_done_ = false;
  prev_left_key_ = prev_right_key_ = 0;
  in_left_idx_ = cur_left_matches_ = right_lookahead_idx_ =
      right_lookahead_validated_idx_ = cur_right_idx_ = 0;
  cur_right_chunk_start_gidx_ = cur_right_global_idx_ =
      right_outer_global_idx_ = 0;
  ResetWireTile(ctx, in_left_arena_, in_left_tile_, /*release=*/true);
  ResetWireTile(ctx, right_lookahead_arena_, right_lookahead_tile_,
                /*release=*/true);
  ResetWireTile(ctx, cur_right_arena_, cur_right_tile_, /*release=*/true);
  pending_out_.Release();
  cur_left_row_ = Row();
  cur_left_pos_ = RowPosition();
  cur_left_key_.reset();
  right_phase_ = RightScanPhase::kIdle;
  key_type_.reset();
  if (!lazy_right_) {
    RETURN_IF_FAIL(EnsureRightOpened(ctx));
    TileArena pull_arena = MakePipelineWireArena();
    TileView tile;
    while (!right_stream_eof_) {
      ResetWireTile(ctx, pull_arena, tile);
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamTile(ctx, right_.source.get(), right_.operators, pull_arena,
                         &tile, kDefaultVectorSize, &right_stream_eof_));
      if (!got || tile.Empty()) {
        break;
      }
      KeyRange range;
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        const Row r = tile.RowAt(i);
        ASSIGN_OR_RETURN(std::optional<int64_t>, k, ReadKey(r, right_col_));
        if (k.has_value()) {
          RETURN_IF_FAIL(CheckOrderedBandKey(
              r[right_col_].type, *k, &key_type_, &have_prev_right_key_,
              &prev_right_key_, "BandJoin right input is not ordered"));
          range.Add(*k);
        }
      }
      RETURN_IF_FAIL(right_cache_->AppendTile(tile, range));
    }
    ResetWireTile(ctx, pull_arena, tile, /*release=*/true);
    RETURN_IF_FAIL(right_cache_->SealActiveWriter());
    if (IsRightOuter(kind_)) {
      RETURN_IF_FAIL(
          ReserveAndAllocBitset(right_cache_->RowCount(), &right_matched_bits_,
                                &right_bits_charged_bytes_, &grant_cache_,
                                "BandJoin bitmap allocation exceeds grant"));
    }
  }
  return OpenStream(ctx, left_);
}

Status OocBandJoinSource::PullNextLeftRow(PipelineContext* ctx) {
  ASSIGN_OR_RETURN(
      bool, ok,
      EnsureTileRow(ctx, left_.source.get(), left_.operators, &in_left_arena_,
                    &in_left_tile_, &in_left_idx_, &left_eof_));
  if (!ok) {
    has_cur_left_ = false;
    return Status::kSuccess;
  }
  const auto li = static_cast<uint32_t>(in_left_idx_);
  Row r = in_left_tile_.RowAt(li);
  const RowPosition pos = in_left_tile_.PositionAt(li);
  ASSIGN_OR_RETURN(std::optional<int64_t>, k, ReadKey(r, left_col_));
  if (k.has_value()) {
    RETURN_IF_FAIL(CheckOrderedBandKey(r[left_col_].type, *k, &key_type_,
                                       &have_prev_left_key_, &prev_left_key_,
                                       "BandJoin left input is not ordered"));
  }
  ++in_left_idx_;
  cur_left_row_ = std::move(r);
  cur_left_pos_ = pos;
  cur_left_key_ = k;
  cur_left_matched_ = false;
  cur_left_matches_ = 0;
  has_cur_left_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocBandJoinSource::NextTile(PipelineContext* ctx,
                                           TileArena& arena, TileView* out,
                                           size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  OutTileBuilder out_b(pending_out_, arena, output_schema_, max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  const bool right_outer = IsRightOuter(kind_);
  auto rewind_cache = [&](uint64_t* gidx) -> StatusOr<bool> {
    return RewindAppendCacheIfReady(
        ctx, *right_cache_, !out_b.Empty(), cur_right_arena_, &cur_right_tile_,
        &cur_right_idx_, &cur_right_chunk_start_gidx_, gidx,
        &right_cursor_needs_reseek_);
  };
  auto finish_left = [&](bool emit_unmatched) -> Status {
    if (emit_unmatched && !cur_left_matched_) {
      RETURN_IF_FAIL(EmitUnmatchedLeft(kind_, &out_b, cur_left_row_,
                                       cur_left_pos_, right_width_,
                                       cur_left_pos_));
    }
    has_cur_left_ = false;
    right_phase_ = RightScanPhase::kIdle;
    return Status::kSuccess;
  };
  auto eval_and_emit = [&](const Row& rr,
                           std::optional<uint64_t> ridx) -> StatusOr<bool> {
    ASSIGN_OR_RETURN(bool, passes, PairPasses(cur_left_row_, rr));
    if (!passes) {
      return false;
    }
    if (right_outer && ridx.has_value()) {
      SetBit(&right_matched_bits_, *ridx);
    }
    return EmitMatchedPair(kind_, &out_b, cur_left_row_, cur_left_pos_, rr,
                           &cur_left_matched_, &cur_left_matches_,
                           "BandJoin single join matched more than one row");
  };
  while (out_b.Size() < out_b.Cap()) {
    if (flushing_right_outer_) {
      ASSIGN_OR_RETURN(
          bool, yield,
          ReseekCacheIfNeeded(
              *right_cache_, !out_b.Empty(), right_outer_global_idx_,
              cur_right_arena_, &cur_right_tile_, &cur_right_idx_,
              &cur_right_chunk_start_gidx_, &right_cursor_needs_reseek_));
      if (yield) {
        return out_b.Finish(out);
      }
      while (out_b.Size() < out_b.Cap()) {
        if (cur_right_idx_ >= cur_right_tile_.Size()) {
          ASSIGN_OR_RETURN(
              CacheStep, cs,
              RefillCacheTile(ctx, *right_cache_, !out_b.Empty(),
                              cur_right_arena_, &cur_right_tile_,
                              &cur_right_idx_, &cur_right_chunk_start_gidx_,
                              &right_cursor_needs_reseek_));
          if (cs == CacheStep::kYield) {
            return out_b.Finish(out);
          }
          if (cs == CacheStep::kEof) {
            flushing_right_outer_ = false;
            right_outer_done_ = true;
            break;
          }
        }
        const auto ri = static_cast<uint32_t>(cur_right_idx_++);
        const Row rr = cur_right_tile_.RowAt(ri);
        const RowPosition rpos = cur_right_tile_.PositionAt(ri);
        if (!GetBit(right_matched_bits_, right_outer_global_idx_++)) {
          RETURN_IF_FAIL(out_b.AppendNullPadded(rr, left_width_,
                                                /*null_on_left=*/true, rpos));
        }
      }
      if (!flushing_right_outer_) {
        break;
      }
      continue;
    }
    if (!has_cur_left_) {
      RETURN_IF_FAIL(PullNextLeftRow(ctx));
      if (!has_cur_left_) {
        if (right_outer && !right_outer_done_ && !right_cache_->Empty()) {
          if (!out_b.Empty() && right_cache_->Spilled()) {
            return out_b.Finish(out);
          }
          ASSIGN_OR_RETURN(bool, yield, rewind_cache(&right_outer_global_idx_));
          if (yield) {
            return out_b.Finish(out);
          }
          flushing_right_outer_ = true;
          continue;
        }
        break;
      }
      if (!cur_left_key_.has_value()) {
        RETURN_IF_FAIL(finish_left(true));
        continue;
      }
    }
    if (right_phase_ == RightScanPhase::kIdle) {
      if (!right_cache_->Empty()) {
        ASSIGN_OR_RETURN(bool, yield, rewind_cache(&cur_right_global_idx_));
        if (yield) {
          return out_b.Finish(out);
        }
        right_phase_ = RightScanPhase::kReplayCache;
      } else if (lazy_right_ && !right_stream_eof_) {
        right_phase_ = RightScanPhase::kPullLazyRight;
      } else {
        RETURN_IF_FAIL(finish_left(true));
        continue;
      }
    }
    const int64_t lv = *cur_left_key_;
    if (right_phase_ == RightScanPhase::kReplayCache) {
      ASSIGN_OR_RETURN(
          bool, yield,
          ReseekCacheIfNeeded(
              *right_cache_, !out_b.Empty(), cur_right_global_idx_,
              cur_right_arena_, &cur_right_tile_, &cur_right_idx_,
              &cur_right_chunk_start_gidx_, &right_cursor_needs_reseek_));
      if (yield) {
        return out_b.Finish(out);
      }
      using BD = OocAppendableChunkStore::BandDecision;
      bool stop = false;
      bool short_circuited = false;
      bool exhausted = false;
      size_t evals = 1;
      while (out_b.Size() < out_b.Cap()) {
        RETURN_IF_FAIL(PollCancel(ctx, evals, 1023U));
        if (cur_right_idx_ >= cur_right_tile_.Size()) {
          bool stopped_by_bound = false;
          ASSIGN_OR_RETURN(
              CacheStep, cs,
              RefillCacheTile(ctx, *right_cache_, !out_b.Empty(),
                              cur_right_arena_, &cur_right_tile_,
                              &cur_right_idx_, &cur_right_chunk_start_gidx_,
                              &right_cursor_needs_reseek_,
                              OocAppendableChunkStore::BandFilter{
                                  .op = comparison_, .left_key = lv},
                              &stopped_by_bound));
          if (cs == CacheStep::kYield) {
            return out_b.Finish(out);
          }
          if (cs == CacheStep::kEof) {
            (stopped_by_bound ? stop : exhausted) = true;
            break;
          }
          cur_right_global_idx_ = cur_right_chunk_start_gidx_;
        }
        const Row rr =
            cur_right_tile_.RowAt(static_cast<uint32_t>(cur_right_idx_));
        const uint64_t ridx = cur_right_chunk_start_gidx_ + cur_right_idx_++;
        cur_right_global_idx_ = ridx + 1;
        ASSIGN_OR_RETURN(std::optional<int64_t>, rk, ReadKey(rr, right_col_));
        if (!rk.has_value()) {
          continue;
        }
        const BD dec = OocAppendableChunkStore::EvaluateBand(
            {.has = true, .min = *rk, .max = *rk}, comparison_, lv);
        if (dec == BD::kStopAll) {
          stop = true;
          break;
        }
        if (dec == BD::kSkip) {
          continue;
        }
        ASSIGN_OR_RETURN(bool, sc, eval_and_emit(rr, ridx));
        if (sc) {
          short_circuited = true;
          break;
        }
      }
      if (short_circuited) {
        RETURN_IF_FAIL(finish_left(false));
      } else if (stop || (exhausted && (!lazy_right_ || right_stream_eof_))) {
        RETURN_IF_FAIL(finish_left(true));
      } else if (exhausted) {
        right_phase_ = RightScanPhase::kPullLazyRight;
      }
      continue;
    }
    if (right_phase_ == RightScanPhase::kPullLazyRight) {
      RETURN_IF_FAIL(EnsureRightOpened(ctx));
      bool done = false;
      while (out_b.Size() < out_b.Cap()) {
        if (right_lookahead_idx_ >= right_lookahead_tile_.Size()) {
          right_lookahead_validated_idx_ = 0;
          const size_t cap = std::max<size_t>(
              1, std::min<size_t>(kDefaultVectorSize, out_b.Cap()));
          ASSIGN_OR_RETURN(
              bool, ok,
              EnsureTileRow(ctx, right_.source.get(), right_.operators,
                            &right_lookahead_arena_, &right_lookahead_tile_,
                            &right_lookahead_idx_, &right_stream_eof_, cap));
          if (!ok) {
            done = true;
            break;
          }
        }
        const auto ri = static_cast<uint32_t>(right_lookahead_idx_);
        const Row rr = right_lookahead_tile_.RowAt(ri);
        const RowPosition rpos = right_lookahead_tile_.PositionAt(ri);
        ASSIGN_OR_RETURN(std::optional<int64_t>, rk, ReadKey(rr, right_col_));
        if (right_lookahead_idx_ >= right_lookahead_validated_idx_) {
          if (rk.has_value()) {
            RETURN_IF_FAIL(CheckOrderedBandKey(
                rr[right_col_].type, *rk, &key_type_, &have_prev_right_key_,
                &prev_right_key_, "BandJoin right input is not ordered"));
          }
          right_lookahead_validated_idx_ = right_lookahead_idx_ + 1;
        }
        if (!rk.has_value()) {
          ++right_lookahead_idx_;
          continue;
        }
        const bool in_band = comparison_ == BinaryOperation::kGreaterThan
                                 ? (lv > *rk)
                                 : (lv >= *rk);
        if (!in_band) {
          done = true;
          break;
        }
        if (!out_b.Empty() && right_cache_->WillSpillOnAppend()) {
          return out_b.Finish(out);
        }
        RETURN_IF_FAIL(right_cache_->AppendRow(rr, rpos, rk));
        ++right_lookahead_idx_;
        ASSIGN_OR_RETURN(bool, sc, eval_and_emit(rr, std::nullopt));
        if (sc) {
          done = true;
          break;
        }
      }
      if (done) {
        RETURN_IF_FAIL(finish_left(true));
      }
    }
  }
  return out_b.Finish(out);
}

void OocBandJoinSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "BandJoin (comparison=" << ToString(comparison_)
      << ", kind=" << static_cast<int>(kind_) << ")\n";
  DumpStreamChain(out, indent + 2, true, left_.source, left_.operators);
  DumpStreamChain(out, indent + 2, true, right_.source, right_.operators);
}

// --- 2b. OocIEJoinSource (VLDB 2015 block-tiled hierarchical-bitset IEJoin)
// ---

namespace {

bool EvalOrdI64(BinaryOperation op, int64_t l, int64_t r) noexcept {
  switch (op) {
    case BinaryOperation::kLessThan:
      return l < r;
    case BinaryOperation::kLessThanEquals:
      return l <= r;
    case BinaryOperation::kGreaterThan:
      return l > r;
    case BinaryOperation::kGreaterThanEquals:
      return l >= r;
    default:
      return false;
  }
}

bool NeedsUnmatchedLeftForKind(JoinKind kind) noexcept {
  return kind == JoinKind::kLeftOuter || kind == JoinKind::kFullOuter ||
         kind == JoinKind::kAnti || kind == JoinKind::kSingle;
}

bool ReserveCacheBytes(OptCache* cache, size_t bytes) noexcept {
  if (cache == nullptr || !cache->has_value() || bytes == 0) {
    return true;
  }
  return (*cache)->Reserve(bytes);
}

}  // namespace

OocIEJoinSource::OocIEJoinSource(OocSetOpInputStream left,
                                 OocSetOpInputStream right, slot_t left_col1,
                                 slot_t right_col1, BinaryOperation op1,
                                 Expression left_expr2, Expression right_expr2,
                                 BinaryOperation op2, Expression predicate,
                                 Schema left_schema, Schema right_schema,
                                 Schema residual_schema, JoinKind kind,
                                 size_t left_width, size_t right_width,
                                 Schema output_schema, bool has_extra_residual)
    : left_(std::move(left)),
      right_(std::move(right)),
      left_col1_(left_col1),
      right_col1_(right_col1),
      op1_(op1),
      left_expr2_(std::move(left_expr2)),
      right_expr2_(std::move(right_expr2)),
      op2_(op2),
      predicate_(std::move(predicate)),
      predicate_conjuncts_(SplitConjuncts(predicate_)),
      left_schema_(std::move(left_schema)),
      right_schema_(std::move(right_schema)),
      residual_schema_(std::move(residual_schema)),
      kind_(kind),
      left_width_(left_width),
      right_width_(right_width),
      output_schema_(std::move(output_schema)),
      has_extra_residual_(has_extra_residual),
      k1_asc_(op1_ == BinaryOperation::kGreaterThan ||
              op1_ == BinaryOperation::kGreaterThanEquals),
      k2_asc_(op2_ == BinaryOperation::kLessThan ||
              op2_ == BinaryOperation::kLessThanEquals),
      needs_unmatched_left_(NeedsUnmatchedLeftForKind(kind_)),
      right_outer_(IsRightOuter(kind_)) {}

OocIEJoinSource::~OocIEJoinSource() {
  ReleaseRightBlock();
  ReleaseBitsetBudget(&left_matched_bits_, &left_bits_charged_bytes_,
                      &grant_cache_);
  left_sorter_.reset();
  right_sorter_.reset();
  left_replay_store_.reset();
  null_left_store_.reset();
  null_right_store_.reset();
  err_left_store_.reset();
  err_right_store_.reset();
  right_replay_store_.reset();
  ReleaseCache(grant_cache_, true);
  consumer_guard_.reset();
}

StatusOr<std::optional<int64_t>> OocIEJoinSource::ReadKey1(const Row& r,
                                                           slot_t col) {
  if (col >= r.Count()) {
    return Corrupt("IEJoin primary key column is outside the row");
  }
  const Value& v = r[col];
  if (v.IsNull()) {
    return std::optional<int64_t>{};
  }
  if ((v.type != ValueType::kInt64 && v.type != ValueType::kDate) ||
      v.IsUnsigned()) {
    return InvalidArg("IEJoin supports only signed INT64 and DATE keys");
  }
  if (key1_type_.has_value() && *key1_type_ != v.type) {
    return InvalidArg("IEJoin primary key columns must have the same type");
  }
  key1_type_ = v.type;
  return v.value.int_value;
}

StatusOr<std::optional<int64_t>> OocIEJoinSource::EvalKey2(
    const Expression& expr, const Schema& sc, const Row& r) {
  ASSIGN_OR_RETURN(Value, v, expr->TryEvaluate(r, sc));
  if (v.IsNull()) {
    return std::optional<int64_t>{};
  }
  if ((v.type != ValueType::kInt64 && v.type != ValueType::kDate) ||
      v.IsUnsigned()) {
    return InvalidArg("IEJoin secondary key supports only signed INT64/DATE");
  }
  if (key2_type_.has_value() && *key2_type_ != v.type) {
    return InvalidArg("IEJoin secondary key operands must have the same type");
  }
  key2_type_ = v.type;
  return v.value.int_value;
}

StatusOr<bool> OocIEJoinSource::PairPasses(const Row& l, const Row& r) const {
  return EvalJoinPair(kind_, predicate_, predicate_conjuncts_, residual_schema_,
                      l, r);
}

Status OocIEJoinSource::EnsureLeftMatchedBit(uint64_t l_idx) {
  const uint64_t need_words = (l_idx / 64) + 1;
  if (need_words <= left_matched_bits_.size()) {
    return Status::kSuccess;
  }
  const size_t new_words =
      std::max<size_t>(static_cast<size_t>(need_words),
                       std::max<size_t>(8, left_matched_bits_.size() * 2));
  const size_t new_bytes = new_words * sizeof(uint64_t);
  const size_t delta = new_bytes > left_bits_charged_bytes_
                           ? new_bytes - left_bits_charged_bytes_
                           : 0;
  if (!ReserveCacheBytes(&grant_cache_, delta)) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "IEJoin left-matched bitmap exceeds grant");
  }
  left_bits_charged_bytes_ += delta;
  return RunAllocSafeWithRollback(
      [&]() {
        left_matched_bits_.resize(new_words, 0);
        return Status::kSuccess;
      },
      [&]() {
        ReleaseBitsetBudget(&left_matched_bits_, &left_bits_charged_bytes_,
                            &grant_cache_);
      },
      "IEJoin left-matched bitmap allocation failed");
}

Status OocIEJoinSource::EnsureRightBlockBitset(size_t n) {
  const size_t n_words = n == 0 ? 0 : ((n - 1) / 64) + 1;
  const size_t n_sum = n_words == 0 ? 0 : ((n_words - 1) / 64) + 1;
  // MB-7: RightBlockAuxBytes(n) was already reserved incrementally per row by
  // LoadNextRightBlock::push_entry and tracked in block_charged_bytes_.
  return RunAllocSafeWithRollback(
      [&]() {
        r2_order_.resize(n);
        r2_keys_.resize(n);
        words_.assign(n_words, 0);
        summary_.assign(n_sum, 0);
        return Status::kSuccess;
      },
      [&]() {
        FreeVec(r2_order_);
        FreeVec(r2_keys_);
        FreeVec(words_);
        FreeVec(summary_);
      },
      "IEJoin right-block index allocation failed");
}

void OocIEJoinSource::ActivateBit(uint32_t p) noexcept {
  const size_t w = static_cast<size_t>(p) >> 6;
  words_[w] |= (uint64_t{1} << (p & 63U));
  summary_[w >> 6] |= (uint64_t{1} << (w & 63U));
}

size_t OocIEJoinSource::FindNextSetBit(size_t from) const noexcept {
  if (from >= block_r_.size()) {
    return block_r_.size();
  }
  size_t w = from >> 6;
  const uint64_t first_mask = ~uint64_t{0} << (from & 63U);
  size_t sw = w >> 6;
  while (sw < summary_.size()) {
    uint64_t s = summary_[sw] & (~uint64_t{0} << (w & 63U));
    while (s != 0) {
      const auto wb = static_cast<size_t>(std::countr_zero(s));
      const size_t cw = (sw << 6) + wb;
      const uint64_t word =
          words_[cw] & (cw == (from >> 6) ? first_mask : ~uint64_t{0});
      if (word != 0) {
        return (cw << 6) + static_cast<size_t>(std::countr_zero(word));
      }
      s &= (s - 1);
    }
    ++sw;
    w = sw << 6;
  }
  return block_r_.size();
}

size_t OocIEJoinSource::LowerBoundR2(int64_t l2) const noexcept {
  if (k2_asc_) {
    const auto it =
        op2_ == BinaryOperation::kLessThan
            ? std::upper_bound(r2_keys_.begin(), r2_keys_.end(), l2)
            : std::lower_bound(r2_keys_.begin(), r2_keys_.end(), l2);
    return static_cast<size_t>(it - r2_keys_.begin());
  }
  const auto it = op2_ == BinaryOperation::kGreaterThan
                      ? std::upper_bound(r2_keys_.begin(), r2_keys_.end(), l2,
                                         std::greater<int64_t>{})
                      : std::lower_bound(r2_keys_.begin(), r2_keys_.end(), l2,
                                         std::greater<int64_t>{});
  return static_cast<size_t>(it - r2_keys_.begin());
}

void OocIEJoinSource::ReleaseRightBlock() noexcept {
  FreeVec(block_r_);
  FreeVec(r2_order_);
  FreeVec(r2_keys_);
  FreeVec(words_);
  FreeVec(summary_);
  ReleaseCacheBytes(grant_cache_, block_charged_bytes_);
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  off1_ = 0;
  flush_right_idx_ = 0;
}

Status OocIEJoinSource::Open(PipelineContext* ctx) {
  if (kind_ != JoinKind::kInner && has_extra_residual_) {
    return StatusError(StatusCode::kNotImplemented,
                       "IEJoin non-INNER join does not support extra residual");
  }
  ReleaseRightBlock();
  ReleaseBitsetBudget(&left_matched_bits_, &left_bits_charged_bytes_,
                      &grant_cache_);
  left_sorter_.reset();
  right_sorter_.reset();
  left_replay_store_.reset();
  null_left_store_.reset();
  null_right_store_.reset();
  err_left_store_.reset();
  err_right_store_.reset();
  right_replay_store_.reset();
  pending_out_.Release();
  ResetWireTile(ctx, store_arena_, store_tile_, /*release=*/true);
  ResetWireTile(ctx, err_right_arena_, err_right_tile_, /*release=*/true);
  cur_left_row_ = Row();
  cur_null_left_row_ = Row();
  cur_null_left_pos_ = RowPosition{};
  cur_err_left_row_ = Row();
  pending_right_row_ = Row();
  key1_type_.reset();
  key2_type_.reset();
  right_sorter_eof_ = left_sorter_eof_ = multi_block_ = has_pending_right_ =
      has_cur_left_ = cur_left_matched_ = cur_checking_err_right_ =
          cur_short_circuited_ = store_cursor_open_ = store_eof_ =
              err_right_cursor_open_ = err_right_eof_ = has_cur_null_left_ =
                  has_cur_err_left_ = cur_err_left_matched_ = false;
  block_index_ = cur_left_idx_ = next_left_idx_ = store_global_idx_ = 0;
  off1_ = cur_left_matches_ = cur_r2_pos_ = flush_right_idx_ = store_tile_idx_ =
      err_right_idx_ = cur_err_left_matches_ = 0;
  cur_err_left_src_ = 0;
  phase_ = Phase::kDone;

  budget_bytes_ = JoinBudget(ctx);
  const IEJoinBudgets budgets = ComputeIEJoinBudgets(budget_bytes_);
  const size_t aux_budget = budgets.aux_budget;
  const size_t sort_budget = budgets.main_budget;
  block_budget_bytes_ = AlwaysSpill() ? size_t{256} : sort_budget;
  ResetGrantCache(ctx, consumer_guard_, grant_cache_,
                  ComputeOocGrantRefillBytes(budget_bytes_));
  const bool force_spill = AlwaysSpill();
  auto make_sorter = [&](slot_t col) {
    return std::make_unique<ExternalSorter>(ExternalSorter::Options{
        .spill_store = &ctx->spill_store,
        .memory_budget_bytes = sort_budget,
        .grant = &ctx->grant,
        .keys = {OocSortKey{
            .column_index = col, .ascending = k1_asc_, .nulls_first = true}},
        .limit = std::nullopt,
        .force_spill = force_spill,
        .register_consumer_guard = false,
        .shared_op_bytes = nullptr});
  };
  right_sorter_ = make_sorter(right_col1_);
  left_sorter_ = make_sorter(left_col1_);

  // 1. Drain right input, routing NULLs to null_right_store_ and secondary
  //    expression errors to err_right_store_ (for lazy short-circuit eval).
  RETURN_IF_FAIL(OpenStream(ctx, right_));
  TileArena pull_arena = MakePipelineWireArena();
  TileView tile;
  bool r_eof = false;
  size_t iter = 0;
  while (!r_eof) {
    RETURN_IF_FAIL(PollCancel(ctx, iter, 1023U));
    ResetWireTile(ctx, pull_arena, tile);
    ASSIGN_OR_RETURN(
        bool, got,
        PullStreamTile(ctx, right_.source.get(), right_.operators, pull_arena,
                       &tile, kDefaultVectorSize, &r_eof));
    if (!got || tile.Empty()) {
      break;
    }
    for (uint32_t i = 0; i < tile.Size(); ++i) {
      Row r = tile.RowAt(i);
      const RowPosition pos = tile.PositionAt(i);
      ASSIGN_OR_RETURN(std::optional<int64_t>, k1, ReadKey1(r, right_col1_));
      // Evaluate secondary expression before NULL-k1 routing: in 3VL AND,
      // UNKNOWN does not short-circuit errors on the other conjunct.
      StatusOr<std::optional<int64_t>> k2 =
          EvalKey2(right_expr2_, right_schema_, r);
      if (!k2.HasValue()) {
        if (!IsJoinPredicateError(k2.GetStatus())) {
          return k2.GetStatus();
        }
        if (!err_right_store_) {
          err_right_store_ = MakeAppendStore(ctx, aux_budget, false);
        }
        RETURN_IF_FAIL(err_right_store_->AppendRow(r, pos, std::nullopt));
        continue;
      }
      if (!k1.has_value() || !k2.Value().has_value()) {
        // Keep bypass rows during Open so any later err_left_store_ row can
        // pair against them; dropped right after left drain if unused.
        if (!null_right_store_) {
          null_right_store_ = MakeAppendStore(ctx, aux_budget, false);
        }
        RETURN_IF_FAIL(null_right_store_->AppendRow(r, pos, std::nullopt));
        continue;
      }
      RETURN_IF_FAIL(right_sorter_->AddRow(std::move(r)));
    }
  }
  if (null_right_store_) {
    RETURN_IF_FAIL(null_right_store_->SealActiveWriter());
  }
  if (err_right_store_) {
    RETURN_IF_FAIL(err_right_store_->SealActiveWriter());
  }
  RETURN_IF_FAIL(right_sorter_->Finish());
  const bool right_has_err = err_right_store_ && !err_right_store_->Empty();
  const bool right_empty = right_sorter_->TotalRows() == 0 && !right_has_err;
  const bool right_has_any_row =
      !right_empty || (null_right_store_ && !null_right_store_->Empty());

  // 2. Drain left input. When right has no rows at all and we only need
  //    unmatched left rows (LEFT/FULL/ANTI/SINGLE), skip sorting left.
  if (right_has_any_row || needs_unmatched_left_) {
    RETURN_IF_FAIL(OpenStream(ctx, left_));
    bool l_eof = false;
    while (!l_eof) {
      RETURN_IF_FAIL(PollCancel(ctx, iter, 1023U));
      ResetWireTile(ctx, pull_arena, tile);
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamTile(ctx, left_.source.get(), left_.operators, pull_arena,
                         &tile, kDefaultVectorSize, &l_eof));
      if (!got || tile.Empty()) {
        break;
      }
      for (uint32_t i = 0; i < tile.Size(); ++i) {
        Row l = tile.RowAt(i);
        const RowPosition pos = tile.PositionAt(i);
        ASSIGN_OR_RETURN(std::optional<int64_t>, k1, ReadKey1(l, left_col1_));
        if (!right_has_any_row) {
          if (needs_unmatched_left_) {
            if (!null_left_store_) {
              null_left_store_ = MakeAppendStore(ctx, aux_budget, false);
            }
            RETURN_IF_FAIL(null_left_store_->AppendRow(l, pos, std::nullopt));
          }
          continue;
        }
        // Evaluate secondary expression before NULL-k1 routing: UNKNOWN op1
        // does not short-circuit errors on op2 for non-INNER joins.
        StatusOr<std::optional<int64_t>> k2 =
            EvalKey2(left_expr2_, left_schema_, l);
        if (!k2.HasValue()) {
          if (!IsJoinPredicateError(k2.GetStatus())) {
            return k2.GetStatus();
          }
          if (!err_left_store_) {
            err_left_store_ = MakeAppendStore(ctx, aux_budget, false);
          }
          RETURN_IF_FAIL(err_left_store_->AppendRow(l, pos, std::nullopt));
          continue;
        }
        if (right_empty || !k1.has_value() || !k2.Value().has_value()) {
          if (needs_unmatched_left_ || right_has_err) {
            if (!null_left_store_) {
              null_left_store_ = MakeAppendStore(ctx, aux_budget, false);
            }
            RETURN_IF_FAIL(null_left_store_->AppendRow(l, pos, std::nullopt));
          }
          continue;
        }
        RETURN_IF_FAIL(left_sorter_->AddRow(std::move(l)));
      }
    }
    if (null_left_store_) {
      RETURN_IF_FAIL(null_left_store_->SealActiveWriter());
    }
    if (err_left_store_) {
      RETURN_IF_FAIL(err_left_store_->SealActiveWriter());
      right_replay_store_ = MakeAppendStore(ctx, aux_budget, false);
    }
    if (!right_empty) {
      RETURN_IF_FAIL(left_sorter_->Finish());
    }
  }
  const bool left_has_err = err_left_store_ && !err_left_store_->Empty();
  if (!left_has_err && !right_outer_) {
    null_right_store_.reset();
  }
  ResetWireTile(ctx, pull_arena, tile, /*release=*/true);

  if (null_left_store_ && !null_left_store_->Empty()) {
    phase_ = Phase::kDrainNullLeft;
  } else if (right_outer_ && null_right_store_ && !null_right_store_->Empty()) {
    phase_ = Phase::kDrainNullRight;
  } else if (!right_empty) {
    phase_ = Phase::kLoadRightBlock;
  } else if (left_has_err) {
    phase_ = Phase::kDrainErrLeft;
  } else if (right_outer_ && right_has_err) {
    phase_ = Phase::kDrainErrRightUnmatched;
  } else {
    phase_ = Phase::kDone;
  }
  return Status::kSuccess;
}

Status OocIEJoinSource::LoadNextRightBlock(PipelineContext* ctx) {
  // Do not release an in-progress block on re-entry: a serial kFailedPull
  // retry after a 53200 error must keep rows already popped from
  // right_sorter_ and appended to right_replay_store_. Fresh blocks are
  // cleared by finish_block() / Open().
  if (right_sorter_eof_ && !has_pending_right_ && block_r_.empty()) {
    return Status::kSuccess;
  }
  size_t iter = 0;
  size_t used_bytes = block_charged_bytes_;
  auto stash_pending = [&](Row r, int64_t k1, int64_t k2) {
    pending_right_row_ = std::move(r);
    pending_right_k1_ = k1;
    pending_right_k2_ = k2;
    has_pending_right_ = true;
  };
  auto defer_or_too_big = [&](Row r, int64_t k1, int64_t k2,
                              bool* deferred) -> Status {
    stash_pending(std::move(r), k1, k2);
    if (!block_r_.empty()) {
      *deferred = true;
      return Status::kSuccess;
    }
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "IEJoin single right row exceeds grant");
  };
  auto push_entry = [&](Row r, int64_t k1, int64_t k2,
                        bool* deferred) -> Status {
    *deferred = false;
    const size_t row_bytes = EstimateRowMemoryBytes(r);
    const size_t aux_delta = RightBlockAuxBytes(block_r_.size() + 1) -
                             RightBlockAuxBytes(block_r_.size());
    if (aux_delta > SIZE_MAX - row_bytes) {
      return StatusError(StatusCode::kMemoryLimitExceeded,
                         "IEJoin right block row accounting overflow");
    }
    const size_t entry_charge = row_bytes + aux_delta;
    if (block_r_.size() == block_r_.capacity()) {
      const size_t old_cap = block_r_.capacity();
      const size_t new_cap = std::max<size_t>(
          16, old_cap > SIZE_MAX / 2 ? old_cap + 1 : old_cap * 2);
      if (new_cap < old_cap ||
          new_cap - old_cap > SIZE_MAX / sizeof(RightEntry)) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "IEJoin right block capacity overflow");
      }
      const size_t cap_delta = (new_cap - old_cap) * sizeof(RightEntry);
      if (!ReserveCacheBytes(&grant_cache_, cap_delta)) {
        return defer_or_too_big(std::move(r), k1, k2, deferred);
      }
      block_charged_bytes_ += cap_delta;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() {
            block_r_.reserve(new_cap);
            return Status::kSuccess;
          },
          [&]() {
            size_t release_delta = cap_delta;
            ReleaseCacheBytes(grant_cache_, release_delta);
            block_charged_bytes_ -= cap_delta;
            stash_pending(std::move(r), k1, k2);
          },
          "IEJoin right block allocation failed"));
    }
    if (!ReserveCacheBytes(&grant_cache_, entry_charge)) {
      return defer_or_too_big(std::move(r), k1, k2, deferred);
    }
    block_charged_bytes_ += entry_charge;
    if (right_replay_store_) {
      const Status rep_st =
          right_replay_store_->AppendRow(r, RowPosition{}, k1);
      if (!rep_st.ok()) {
        size_t release_delta = entry_charge;
        ReleaseCacheBytes(grant_cache_, release_delta);
        block_charged_bytes_ -= entry_charge;
        stash_pending(std::move(r), k1, k2);
        return rep_st;
      }
    }
    used_bytes += entry_charge + sizeof(RightEntry);
    block_r_.push_back(RightEntry{.k1 = k1,
                                  .k2 = k2,
                                  .r2_pos = 0,
                                  .row = std::move(r),
                                  .charged_bytes = row_bytes});
    return Status::kSuccess;
  };
  bool deferred = false;
  if (has_pending_right_) {
    has_pending_right_ = false;
    RETURN_IF_FAIL(push_entry(std::move(pending_right_row_), pending_right_k1_,
                              pending_right_k2_, &deferred));
  }
  while (!deferred && !right_sorter_eof_) {
    RETURN_IF_FAIL(PollCancel(ctx, iter, 1023U));
    Row r;
    ASSIGN_OR_RETURN(bool, got, right_sorter_->NextRow(&r));
    if (!got) {
      right_sorter_eof_ = true;
      break;
    }
    ASSIGN_OR_RETURN(std::optional<int64_t>, k1, ReadKey1(r, right_col1_));
    ASSIGN_OR_RETURN(std::optional<int64_t>, k2,
                     EvalKey2(right_expr2_, right_schema_, r));
    if (!k1.has_value() || !k2.has_value()) {
      continue;
    }
    const size_t aux_delta = RightBlockAuxBytes(block_r_.size() + 1) -
                             RightBlockAuxBytes(block_r_.size());
    const size_t est =
        EstimateRowMemoryBytes(r) + (sizeof(RightEntry) * 2) + aux_delta;
    if (!block_r_.empty() && used_bytes + est > block_budget_bytes_) {
      pending_right_row_ = std::move(r);
      pending_right_k1_ = *k1;
      pending_right_k2_ = *k2;
      has_pending_right_ = true;
      break;
    }
    RETURN_IF_FAIL(push_entry(std::move(r), *k1, *k2, &deferred));
    if (deferred) {
      break;
    }
  }
  if (block_index_ == 0) {
    multi_block_ = !right_sorter_eof_ || has_pending_right_;
    if (multi_block_ && left_sorter_->TotalRows() > 0 && !left_replay_store_) {
      const size_t main_budget =
          ComputeIEJoinBudgets(budget_bytes_).main_budget;
      left_replay_store_ = MakeAppendStore(ctx, main_budget, false);
    }
  }
  if (right_replay_store_ && right_sorter_eof_ && !has_pending_right_) {
    RETURN_IF_FAIL(right_replay_store_->SealActiveWriter());
  }
  if (!block_r_.empty()) {
    const size_t n = block_r_.size();
    RETURN_IF_FAIL(EnsureRightBlockBitset(n));
    for (size_t i = 0; i < n; ++i) {
      r2_order_[i] = static_cast<uint32_t>(i);
    }
    std::sort(r2_order_.begin(), r2_order_.end(), [&](uint32_t a, uint32_t b) {
      if (block_r_[a].k2 != block_r_[b].k2) {
        return k2_asc_ ? (block_r_[a].k2 < block_r_[b].k2)
                       : (block_r_[a].k2 > block_r_[b].k2);
      }
      return a < b;
    });
    for (size_t p = 0; p < n; ++p) {
      const uint32_t ri = r2_order_[p];
      block_r_[ri].r2_pos = static_cast<uint32_t>(p);
      r2_keys_[p] = block_r_[ri].k2;
    }
    if (right_outer_) {
      RETURN_IF_FAIL(ReserveAndAllocBitset(
          n, &right_matched_bits_, &right_bits_charged_bytes_, &grant_cache_,
          "IEJoin right-matched bitmap exceeds grant"));
    }
  }
  return Status::kSuccess;
}

Status OocIEJoinSource::PullNextLeftRow(PipelineContext* ctx) {
  while (true) {
    Row l;
    if (block_index_ == 0) {
      if (left_sorter_eof_) {
        has_cur_left_ = false;
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(bool, got, left_sorter_->NextRow(&l));
      if (!got) {
        left_sorter_eof_ = true;
        if (left_replay_store_) {
          RETURN_IF_FAIL(left_replay_store_->SealActiveWriter());
        }
        has_cur_left_ = false;
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(std::optional<int64_t>, k1, ReadKey1(l, left_col1_));
      if (left_replay_store_) {
        RETURN_IF_FAIL(left_replay_store_->AppendRow(l, RowPosition{}, k1));
      }
      ASSIGN_OR_RETURN(std::optional<int64_t>, k2,
                       EvalKey2(left_expr2_, left_schema_, l));
      if (!k1.has_value() || !k2.has_value()) {
        ++next_left_idx_;
        continue;
      }
      cur_left_row_ = std::move(l);
      cur_left_k1_ = *k1;
      cur_left_k2_ = *k2;
    } else {
      if (!left_replay_store_ || store_eof_) {
        has_cur_left_ = false;
        return Status::kSuccess;
      }
      if (store_tile_idx_ >= store_tile_.Size()) {
        ResetWireTile(ctx, store_arena_, store_tile_);
        store_tile_idx_ = 0;
        uint64_t start_gidx = 0;
        ASSIGN_OR_RETURN(bool, got,
                         left_replay_store_->NextTile(
                             store_arena_, &store_tile_, &start_gidx));
        if (!got || store_tile_.Empty()) {
          store_eof_ = true;
          has_cur_left_ = false;
          return Status::kSuccess;
        }
      }
      l = store_tile_.RowAt(static_cast<uint32_t>(store_tile_idx_++));
      ASSIGN_OR_RETURN(std::optional<int64_t>, k1, ReadKey1(l, left_col1_));
      ASSIGN_OR_RETURN(std::optional<int64_t>, k2,
                       EvalKey2(left_expr2_, left_schema_, l));
      if (!k1.has_value() || !k2.has_value()) {
        ++next_left_idx_;
        continue;
      }
      cur_left_row_ = std::move(l);
      cur_left_k1_ = *k1;
      cur_left_k2_ = *k2;
    }
    cur_left_idx_ = next_left_idx_++;
    cur_left_matched_ = false;
    cur_left_matches_ = 0;
    cur_short_circuited_ = false;
    cur_checking_err_right_ = false;
    err_right_cursor_open_ = false;
    err_right_eof_ = false;
    while (off1_ < block_r_.size() &&
           EvalOrdI64(op1_, cur_left_k1_, block_r_[off1_].k1)) {
      ActivateBit(block_r_[off1_].r2_pos);
      ++off1_;
    }
    cur_r2_pos_ = block_r_.empty() ? 0 : LowerBoundR2(cur_left_k2_);
    has_cur_left_ = true;
    return Status::kSuccess;
  }
}

StatusOr<bool> OocIEJoinSource::NextTile(PipelineContext* ctx, TileArena& arena,
                                         TileView* out, size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  OutTileBuilder out_b(pending_out_, arena, output_schema_, max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  const bool has_err_left = err_left_store_ && !err_left_store_->Empty();
  const bool has_err_right = err_right_store_ && !err_right_store_->Empty();
  auto next_after_err_left = [&]() {
    ResetWireTile(ctx, store_arena_, store_tile_, /*release=*/true);
    ResetWireTile(ctx, err_right_arena_, err_right_tile_, /*release=*/true);
    store_cursor_open_ = store_eof_ = false;
    err_right_cursor_open_ = err_right_eof_ = false;
    phase_ = (right_outer_ && has_err_right) ? Phase::kDrainErrRightUnmatched
                                             : Phase::kDone;
  };
  auto finish_after_null_left = [&]() {
    ResetWireTile(ctx, store_arena_, store_tile_, /*release=*/true);
    ResetWireTile(ctx, err_right_arena_, err_right_tile_, /*release=*/true);
    store_cursor_open_ = store_eof_ = false;
    err_right_cursor_open_ = err_right_eof_ = false;
    if (right_outer_ && null_right_store_ && !null_right_store_->Empty()) {
      phase_ = Phase::kDrainNullRight;
    } else if (right_sorter_->TotalRows() > 0 || has_err_right) {
      phase_ = Phase::kLoadRightBlock;
    } else if (has_err_left) {
      has_cur_err_left_ = false;
      phase_ = Phase::kDrainErrLeft;
    } else if (right_outer_ && has_err_right) {
      phase_ = Phase::kDrainErrRightUnmatched;
    } else {
      phase_ = Phase::kDone;
    }
  };
  auto finish_after_null_right = [&]() {
    ResetWireTile(ctx, store_arena_, store_tile_, /*release=*/true);
    store_cursor_open_ = store_eof_ = false;
    if (right_sorter_->TotalRows() > 0 || has_err_right) {
      phase_ = Phase::kLoadRightBlock;
    } else if (has_err_left) {
      has_cur_err_left_ = false;
      phase_ = Phase::kDrainErrLeft;
    } else if (right_outer_ && has_err_right) {
      phase_ = Phase::kDrainErrRightUnmatched;
    } else {
      phase_ = Phase::kDone;
    }
  };
  auto finish_block = [&]() {
    ReleaseRightBlock();
    ++block_index_;
    if (!right_sorter_eof_ || has_pending_right_) {
      phase_ = Phase::kLoadRightBlock;
    } else if (multi_block_ && needs_unmatched_left_ && left_replay_store_ &&
               !left_replay_store_->Empty()) {
      store_cursor_open_ = store_eof_ = false;
      store_global_idx_ = 0;
      phase_ = Phase::kDrainUnmatchedLeft;
    } else if (has_err_left) {
      store_cursor_open_ = store_eof_ = false;
      has_cur_err_left_ = false;
      phase_ = Phase::kDrainErrLeft;
    } else if (right_outer_ && has_err_right) {
      store_cursor_open_ = store_eof_ = false;
      phase_ = Phase::kDrainErrRightUnmatched;
    } else {
      phase_ = Phase::kDone;
    }
  };
  auto drain_store_row = [&](OocAppendableChunkStore& store, Row* row_out,
                             RowPosition* pos_out) -> StatusOr<bool> {
    if (!store_cursor_open_) {
      RETURN_IF_FAIL(store.ResetCursor());
      ResetWireTile(ctx, store_arena_, store_tile_);
      store_tile_idx_ = 0;
      store_eof_ = false;
      store_cursor_open_ = true;
    }
    if (store_eof_) {
      return false;
    }
    if (store_tile_idx_ >= store_tile_.Size()) {
      ResetWireTile(ctx, store_arena_, store_tile_);
      store_tile_idx_ = 0;
      uint64_t gidx = 0;
      ASSIGN_OR_RETURN(bool, got,
                       store.NextTile(store_arena_, &store_tile_, &gidx));
      if (!got || store_tile_.Empty()) {
        store_eof_ = true;
        return false;
      }
    }
    const auto idx = static_cast<uint32_t>(store_tile_idx_++);
    *row_out = store_tile_.RowAt(idx);
    *pos_out = store_tile_.PositionAt(idx);
    return true;
  };
  auto drain_err_right_row = [&](Row* row_out) -> StatusOr<bool> {
    if (!err_right_store_ || err_right_store_->Empty()) {
      return false;
    }
    if (!err_right_cursor_open_) {
      RETURN_IF_FAIL(err_right_store_->ResetCursor());
      ResetWireTile(ctx, err_right_arena_, err_right_tile_);
      err_right_idx_ = 0;
      err_right_eof_ = false;
      err_right_cursor_open_ = true;
    }
    if (err_right_eof_) {
      return false;
    }
    if (err_right_idx_ >= err_right_tile_.Size()) {
      ResetWireTile(ctx, err_right_arena_, err_right_tile_);
      err_right_idx_ = 0;
      uint64_t gidx = 0;
      ASSIGN_OR_RETURN(bool, got,
                       err_right_store_->NextTile(err_right_arena_,
                                                  &err_right_tile_, &gidx));
      if (!got || err_right_tile_.Empty()) {
        err_right_eof_ = true;
        return false;
      }
    }
    *row_out = err_right_tile_.RowAt(static_cast<uint32_t>(err_right_idx_++));
    return true;
  };

  size_t iter = 0;
  while (out_b.Size() < out_b.Cap() && phase_ != Phase::kDone) {
    RETURN_IF_FAIL(PollCancel(ctx, iter, 1023U));
    if (phase_ == Phase::kDrainNullLeft) {
      if (!has_cur_null_left_) {
        ASSIGN_OR_RETURN(bool, got,
                         drain_store_row(*null_left_store_, &cur_null_left_row_,
                                         &cur_null_left_pos_));
        if (!got) {
          finish_after_null_left();
          continue;
        }
        has_cur_null_left_ = true;
        err_right_cursor_open_ = false;
        err_right_eof_ = false;
      }
      if (has_err_right) {
        Row er;
        ASSIGN_OR_RETURN(bool, got, drain_err_right_row(&er));
        if (got) {
          // Matches EvalJoinPair (INNER tolerates NULL; non-INNER uses AST).
          ASSIGN_OR_RETURN(bool, pass, PairPasses(cur_null_left_row_, er));
          (void)pass;
          continue;
        }
      }
      if (needs_unmatched_left_) {
        RETURN_IF_FAIL(EmitUnmatchedLeft(kind_, &out_b, cur_null_left_row_,
                                         cur_null_left_pos_, right_width_,
                                         cur_null_left_pos_));
      }
      has_cur_null_left_ = false;
      continue;
    }
    if (phase_ == Phase::kDrainNullRight) {
      Row r;
      RowPosition pos;
      ASSIGN_OR_RETURN(bool, got,
                       drain_store_row(*null_right_store_, &r, &pos));
      if (!got) {
        finish_after_null_right();
        continue;
      }
      RETURN_IF_FAIL(
          out_b.AppendNullPadded(r, left_width_, /*null_on_left=*/true, pos));
      continue;
    }
    if (phase_ == Phase::kLoadRightBlock) {
      RETURN_IF_FAIL(LoadNextRightBlock(ctx));
      if (block_r_.empty() && (block_index_ > 0 || !err_right_store_ ||
                               err_right_store_->Empty())) {
        finish_block();
        continue;
      }
      next_left_idx_ = 0;
      has_cur_left_ = false;
      if (block_index_ > 0 && left_replay_store_) {
        RETURN_IF_FAIL(left_replay_store_->ResetCursor());
        ResetWireTile(ctx, store_arena_, store_tile_);
        store_tile_idx_ = 0;
        store_eof_ = false;
      }
      phase_ = Phase::kSweepLeft;
      continue;
    }
    if (phase_ == Phase::kSweepLeft) {
      if (!has_cur_left_) {
        RETURN_IF_FAIL(PullNextLeftRow(ctx));
        if (!has_cur_left_) {
          if (right_outer_ && !block_r_.empty()) {
            flush_right_idx_ = 0;
            phase_ = Phase::kFlushBlockRightOuter;
          } else {
            finish_block();
          }
          continue;
        }
        if (multi_block_ &&
            (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti) &&
            cur_left_idx_ / 64 < left_matched_bits_.size() &&
            GetBit(left_matched_bits_, cur_left_idx_)) {
          has_cur_left_ = false;
          continue;
        }
      }
      if (!cur_short_circuited_ && !cur_checking_err_right_) {
        const size_t p = FindNextSetBit(cur_r2_pos_);
        if (p < block_r_.size()) {
          cur_r2_pos_ = p + 1;
          const uint32_t ri = r2_order_[p];
          const Row& rr = block_r_[ri].row;
          if (has_extra_residual_) {
            ASSIGN_OR_RETURN(bool, pass, PairPasses(cur_left_row_, rr));
            if (!pass) {
              continue;
            }
          }
          if (right_outer_) {
            SetBit(&right_matched_bits_, ri);
          }
          if (multi_block_ && needs_unmatched_left_) {
            if (kind_ == JoinKind::kSingle &&
                cur_left_idx_ / 64 < left_matched_bits_.size() &&
                GetBit(left_matched_bits_, cur_left_idx_)) {
              return InvalidArg("IEJoin single join matched more than one row");
            }
            RETURN_IF_FAIL(EnsureLeftMatchedBit(cur_left_idx_));
            SetBit(&left_matched_bits_, cur_left_idx_);
          } else if (multi_block_ &&
                     (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti)) {
            RETURN_IF_FAIL(EnsureLeftMatchedBit(cur_left_idx_));
            SetBit(&left_matched_bits_, cur_left_idx_);
          }
          ASSIGN_OR_RETURN(
              bool, sc,
              EmitMatchedPair(kind_, &out_b, cur_left_row_, RowPosition{}, rr,
                              &cur_left_matched_, &cur_left_matches_,
                              "IEJoin single join matched more than one row"));
          if (sc) {
            cur_short_circuited_ = true;
          }
          continue;
        }
        cur_checking_err_right_ = true;
      }
      if (!cur_short_circuited_ && cur_checking_err_right_ &&
          block_index_ == 0 && has_err_right) {
        Row er;
        ASSIGN_OR_RETURN(bool, got, drain_err_right_row(&er));
        if (got) {
          ASSIGN_OR_RETURN(bool, pass, PairPasses(cur_left_row_, er));
          if (!pass) {
            continue;
          }
          if (multi_block_ && needs_unmatched_left_) {
            if (kind_ == JoinKind::kSingle &&
                cur_left_idx_ / 64 < left_matched_bits_.size() &&
                GetBit(left_matched_bits_, cur_left_idx_)) {
              return InvalidArg("IEJoin single join matched more than one row");
            }
            RETURN_IF_FAIL(EnsureLeftMatchedBit(cur_left_idx_));
            SetBit(&left_matched_bits_, cur_left_idx_);
          } else if (multi_block_ &&
                     (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti)) {
            RETURN_IF_FAIL(EnsureLeftMatchedBit(cur_left_idx_));
            SetBit(&left_matched_bits_, cur_left_idx_);
          }
          ASSIGN_OR_RETURN(
              bool, sc,
              EmitMatchedPair(kind_, &out_b, cur_left_row_, RowPosition{}, er,
                              &cur_left_matched_, &cur_left_matches_,
                              "IEJoin single join matched more than one row"));
          if (sc) {
            cur_short_circuited_ = true;
          }
          continue;
        }
      }
      if (!multi_block_ && !cur_left_matched_ && needs_unmatched_left_) {
        RETURN_IF_FAIL(EmitUnmatchedLeft(kind_, &out_b, cur_left_row_,
                                         RowPosition{}, right_width_,
                                         RowPosition{}));
      }
      has_cur_left_ = false;
      continue;
    }
    if (phase_ == Phase::kFlushBlockRightOuter) {
      while (flush_right_idx_ < block_r_.size() && out_b.Size() < out_b.Cap()) {
        const size_t ri = flush_right_idx_++;
        if (!GetBit(right_matched_bits_, ri)) {
          RETURN_IF_FAIL(out_b.AppendNullPadded(block_r_[ri].row, left_width_,
                                                /*null_on_left=*/true,
                                                RowPosition{}));
        }
      }
      if (flush_right_idx_ >= block_r_.size()) {
        finish_block();
      }
      continue;
    }
    if (phase_ == Phase::kDrainUnmatchedLeft) {
      Row r;
      RowPosition pos;
      ASSIGN_OR_RETURN(bool, got,
                       drain_store_row(*left_replay_store_, &r, &pos));
      if (!got) {
        ResetWireTile(ctx, store_arena_, store_tile_, /*release=*/true);
        store_cursor_open_ = store_eof_ = false;
        if (has_err_left) {
          has_cur_err_left_ = false;
          phase_ = Phase::kDrainErrLeft;
        } else if (right_outer_ && has_err_right) {
          phase_ = Phase::kDrainErrRightUnmatched;
        } else {
          phase_ = Phase::kDone;
        }
        continue;
      }
      const uint64_t lidx = store_global_idx_++;
      const bool matched = lidx / 64 < left_matched_bits_.size() &&
                           GetBit(left_matched_bits_, lidx);
      if (!matched) {
        RETURN_IF_FAIL(
            EmitUnmatchedLeft(kind_, &out_b, r, pos, right_width_, pos));
      }
      continue;
    }
    if (phase_ == Phase::kDrainErrLeft) {
      if (!has_cur_err_left_) {
        RowPosition pos;
        ASSIGN_OR_RETURN(
            bool, got,
            drain_store_row(*err_left_store_, &cur_err_left_row_, &pos));
        if (!got) {
          next_after_err_left();
          continue;
        }
        has_cur_err_left_ = true;
        cur_err_left_matched_ = false;
        cur_err_left_matches_ = 0;
        cur_err_left_src_ = 0;
        err_right_cursor_open_ = false;
        err_right_eof_ = false;
      }
      // Pair every err-left row against all three right partitions (sorter
      // replay, NULL bypass, and err-right) using kind-aware EvalJoinPair.
      OocAppendableChunkStore* rstore =
          cur_err_left_src_ == 0
              ? right_replay_store_.get()
              : (cur_err_left_src_ == 1 ? null_right_store_.get()
                                        : err_right_store_.get());
      if (cur_err_left_src_ < 3) {
        if (rstore == nullptr || rstore->Empty()) {
          ++cur_err_left_src_;
          err_right_cursor_open_ = false;
          err_right_eof_ = false;
          continue;
        }
        if (!err_right_cursor_open_) {
          RETURN_IF_FAIL(rstore->ResetCursor());
          ResetWireTile(ctx, err_right_arena_, err_right_tile_);
          err_right_idx_ = 0;
          err_right_eof_ = false;
          err_right_cursor_open_ = true;
        }
        if (err_right_eof_) {
          ++cur_err_left_src_;
          err_right_cursor_open_ = false;
          err_right_eof_ = false;
          continue;
        }
        if (err_right_idx_ >= err_right_tile_.Size()) {
          ResetWireTile(ctx, err_right_arena_, err_right_tile_);
          err_right_idx_ = 0;
          uint64_t gidx = 0;
          ASSIGN_OR_RETURN(
              bool, got,
              rstore->NextTile(err_right_arena_, &err_right_tile_, &gidx));
          if (!got || err_right_tile_.Empty()) {
            err_right_eof_ = true;
            continue;
          }
        }
        const Row rr =
            err_right_tile_.RowAt(static_cast<uint32_t>(err_right_idx_++));
        ASSIGN_OR_RETURN(bool, pass, PairPasses(cur_err_left_row_, rr));
        if (!pass) {
          continue;
        }
        ASSIGN_OR_RETURN(
            bool, sc,
            EmitMatchedPair(kind_, &out_b, cur_err_left_row_, RowPosition{}, rr,
                            &cur_err_left_matched_, &cur_err_left_matches_,
                            "IEJoin single join matched more than one row"));
        if (sc) {
          has_cur_err_left_ = false;
        }
        continue;
      }
      if (!cur_err_left_matched_ && needs_unmatched_left_) {
        RETURN_IF_FAIL(EmitUnmatchedLeft(kind_, &out_b, cur_err_left_row_,
                                         RowPosition{}, right_width_,
                                         RowPosition{}));
      }
      has_cur_err_left_ = false;
      continue;
    }
    if (phase_ == Phase::kDrainErrRightUnmatched) {
      Row r;
      RowPosition pos;
      ASSIGN_OR_RETURN(bool, got, drain_store_row(*err_right_store_, &r, &pos));
      if (!got) {
        ResetWireTile(ctx, store_arena_, store_tile_, /*release=*/true);
        store_cursor_open_ = store_eof_ = false;
        phase_ = Phase::kDone;
        continue;
      }
      RETURN_IF_FAIL(
          out_b.AppendNullPadded(r, left_width_, /*null_on_left=*/true, pos));
      continue;
    }
  }
  return out_b.Finish(out);
}

void OocIEJoinSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "IEJoin (op1=" << ToString(op1_)
      << ", op2=" << ToString(op2_) << ", kind=" << static_cast<int>(kind_)
      << ")\n";
  DumpStreamChain(out, indent + 2, true, left_.source, left_.operators);
  DumpStreamChain(out, indent + 2, true, right_.source, right_.operators);
}

// --- 3. OocCrossJoinBuildSink & OocCrossJoinProbeSource ---

// The materialized-right probe source serves right/full outer joins; the
// lazy source owns the left-preserving mark and NOT IN semantics.
namespace {
Status CheckProbeSourceKind(const OocCrossJoinContext& ctx) {
  if (ctx.kind == JoinKind::kMark || ctx.kind == JoinKind::kNullAwareAnti) {
    return InvalidArg(
        "cross join probe source does not support mark or "
        "NOT IN joins");
  }
  return Status::kSuccess;
}

Status BuildSingleBroadcastTile(const OocCrossJoinContext& cross_ctx,
                                TileView&& other_tile, bool has_single_row,
                                const Row& single_row, TileArena& arena,
                                TileView* out, bool broadcast_left = false,
                                RowPosition scalar_pos = {}) {
  const size_t left_w = cross_ctx.left_width;
  const size_t right_w = cross_ctx.right_width;
  const size_t scalar_w = broadcast_left ? left_w : right_w;
  const size_t other_w = broadcast_left ? right_w : left_w;
  const size_t scalar_col_base = broadcast_left ? 0 : left_w;
  uint32_t phys_rows = other_tile.PhysicalSize();
  bool has_sel = other_tile.HasSelection();
  const uint32_t* sel_ptr = other_tile.SelectionData();
  uint32_t sel_count = other_tile.Size();
  const RowPosition* pos_ptr =
      broadcast_left ? nullptr : other_tile.Positions();
  if (has_sel) {
    bool has_null_sel = false;
    for (uint32_t i = 0; i < sel_count; ++i) {
      if (sel_ptr[i] == kNullRowIndex) {
        has_null_sel = true;
        break;
      }
    }
    if (has_null_sel) {
      TileView compacted;
      RETURN_IF_FAIL(other_tile.CompactInto(arena, &compacted,
                                            /*copy_strings=*/true,
                                            /*preserve_dict=*/true));
      other_tile = std::move(compacted);
      phys_rows = other_tile.PhysicalSize();
      has_sel = other_tile.HasSelection();
      sel_ptr = other_tile.SelectionData();
      sel_count = other_tile.Size();
      pos_ptr = broadcast_left ? nullptr : other_tile.Positions();
    }
  }
  std::vector<TileColumnView> out_cols;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        out_cols.reserve(left_w + right_w);
        return Status::kSuccess;
      },
      "cross join single broadcast column allocation failed"));
  auto append_scalar_cols = [&]() -> Status {
    for (size_t c = 0; c < scalar_w; ++c) {
      const Column& sc = cross_ctx.output_schema.GetColumn(
          static_cast<slot_t>(scalar_col_base + c));
      if (has_single_row && c < single_row.Count() && !single_row[c].IsNull()) {
        ASSIGN_OR_RETURN(
            TileColumnView, cv,
            TileColumnView::MakeConstValue(single_row[c], phys_rows, arena));
        if (cv.collation == Collation::kBinary && sc.GetCollation() != 0) {
          cv.collation = static_cast<Collation>(sc.GetCollation());
        }
        cv.precision = sc.NumericPrecision();
        cv.is_bool = sc.IsBool();
        cv.is_heterogeneous = sc.IsVector();
        out_cols.push_back(cv);
      } else {
        const bool is_bool = sc.IsBool();
        const bool is_vec = sc.IsVector();
        uint8_t scale = 0;
        const DecimalLayout dl = DeclaredDecimalLayout(sc, &scale);
        const PhysType pt = is_vec ? PhysType{.kind = PhysTypeKind::kBoxedValue}
                                   : PhysType::FromLogical(
                                         sc.Type(), sc.IsUnsigned(), dl, scale);
        ASSIGN_OR_RETURN(
            TileColumnView, cv,
            TileColumnView::MakeConstNull(sc.Type(), pt, phys_rows, arena));
        cv.collation = static_cast<Collation>(sc.GetCollation());
        cv.precision = sc.NumericPrecision();
        cv.is_bool = is_bool;
        cv.is_heterogeneous = is_vec;
        out_cols.push_back(cv);
      }
    }
    return Status::kSuccess;
  };
  if (broadcast_left) {
    RETURN_IF_FAIL(append_scalar_cols());
    for (size_t c = 0; c < other_w; ++c) {
      out_cols.push_back(other_tile.Col(c));
    }
    if (scalar_pos.IsValid() && phys_rows > 0) {
      ASSIGN_OR_RETURN(RowPosition*, pbuf,
                       arena.AllocTypedPadded<RowPosition>(phys_rows, false));
      std::fill_n(pbuf, phys_rows, scalar_pos);
      pos_ptr = pbuf;
    }
  } else {
    for (size_t c = 0; c < other_w; ++c) {
      out_cols.push_back(other_tile.Col(c));
    }
    RETURN_IF_FAIL(append_scalar_cols());
  }
  *out = std::move(other_tile);
  if (broadcast_left) {
    out->SetZoneMaps({});
  }
  out->SetColumns(phys_rows, std::move(out_cols));
  if (has_sel) {
    out->SetSelection(sel_ptr, sel_count);
  }
  out->SetPositions(pos_ptr);
  return Status::kSuccess;
}

Status BuildSingleMarkTile(const OocCrossJoinContext& cross_ctx,
                           TileView&& left_tile, const Value& mark_val,
                           TileArena& arena, TileView* out) {
  const size_t left_w = cross_ctx.left_width;
  uint32_t phys_rows = left_tile.PhysicalSize();
  bool has_sel = left_tile.HasSelection();
  const uint32_t* sel_ptr = left_tile.SelectionData();
  uint32_t sel_count = left_tile.Size();
  const RowPosition* pos_ptr = left_tile.Positions();
  if (has_sel) {
    for (uint32_t i = 0; i < sel_count; ++i) {
      if (sel_ptr[i] == kNullRowIndex) {
        TileView compacted;
        RETURN_IF_FAIL(left_tile.CompactInto(arena, &compacted,
                                             /*copy_strings=*/true,
                                             /*preserve_dict=*/true));
        left_tile = std::move(compacted);
        phys_rows = left_tile.PhysicalSize();
        has_sel = left_tile.HasSelection();
        sel_ptr = left_tile.SelectionData();
        sel_count = left_tile.Size();
        pos_ptr = left_tile.Positions();
        break;
      }
    }
  }
  std::vector<TileColumnView> out_cols;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        out_cols.reserve(left_w + 1);
        return Status::kSuccess;
      },
      "cross join mark broadcast column allocation failed"));
  for (size_t c = 0; c < left_w; ++c) {
    out_cols.push_back(left_tile.Col(c));
  }
  const Column& sc =
      cross_ctx.output_schema.GetColumn(static_cast<slot_t>(left_w));
  TileColumnView cv;
  if (mark_val.IsNull()) {
    const PhysType pt = PhysType::FromLogical(ValueType::kInt64, false,
                                              DecimalLayout::kNone, 0);
    ASSIGN_OR_RETURN(
        TileColumnView, null_cv,
        TileColumnView::MakeConstNull(ValueType::kInt64, pt, phys_rows, arena));
    cv = null_cv;
  } else {
    ASSIGN_OR_RETURN(
        TileColumnView, val_cv,
        TileColumnView::MakeConstValue(mark_val, phys_rows, arena));
    cv = val_cv;
  }
  cv.collation = static_cast<Collation>(sc.GetCollation());
  cv.precision = sc.NumericPrecision();
  cv.is_bool = sc.IsBool();
  out_cols.push_back(cv);
  *out = std::move(left_tile);
  out->SetColumns(phys_rows, std::move(out_cols));
  if (has_sel) {
    out->SetSelection(sel_ptr, sel_count);
  }
  out->SetPositions(pos_ptr);
  return Status::kSuccess;
}

Status ComposeTileSelection(TileView* tile,
                            std::span<const uint32_t> logical_rows,
                            TileArena& arena) {
  const uint32_t n = tile->Size();
  if (logical_rows.size() == n) {
    return Status::kSuccess;
  }
  if (logical_rows.empty()) {
    tile->SetEmptySelection();
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(
      uint32_t*, sel,
      arena.AllocTypedPadded<uint32_t>(logical_rows.size(), false));
  if (tile->HasSelection()) {
    const uint32_t* prev = tile->SelectionData();
    for (size_t i = 0; i < logical_rows.size(); ++i) {
      sel[i] = prev[logical_rows[i]];
    }
  } else {
    std::memcpy(sel, logical_rows.data(),
                logical_rows.size() * sizeof(uint32_t));
  }
  tile->SetSelection(sel, static_cast<uint32_t>(logical_rows.size()));
  return Status::kSuccess;
}

Status EmitSingleUnmatchedRightTile(const OocCrossJoinContext& cross_ctx,
                                    const Row& right_row, RowPosition right_pos,
                                    TileArena& arena, TileView* out) {
  StagedRowTileBuffer staged;
  OutTileBuilder out_b(staged, arena, cross_ctx.output_schema, 1);
  RETURN_IF_FAIL(out_b.Reserve());
  RETURN_IF_FAIL(out_b.AppendNullPadded(right_row, cross_ctx.left_width,
                                        /*null_on_left=*/true, right_pos));
  ASSIGN_OR_RETURN(bool, emitted, out_b.Finish(out));
  return emitted ? Status::kSuccess
                 : StatusError(StatusCode::kRuntimeError,
                               "failed to emit unmatched right row");
}

enum class ScalarPredKind : uint8_t {
  kAlwaysTrue = 0,
  kAlwaysFalse = 1,
  kAlwaysUnknown = 2,
  kStageFilter = 3,
  kStageThreeValued = 4,
  kAstFallback = 5,
};

bool IsConstantPredicate(const Expression& pred) noexcept {
  return pred == nullptr || pred->Type() == TypeTag::kConstantValue;
}

bool IsConstantTruthyPredicate(const Expression& pred) noexcept {
  if (pred == nullptr) {
    return true;
  }
  if (pred->Type() != TypeTag::kConstantValue) {
    return false;
  }
  const Value& v = pred->AsConstantValue().GetValue();
  return !v.IsNull() && v.Truthy();
}

ScalarPredKind ClassifyConstantValue(const Value& v) noexcept {
  if (v.IsNull()) {
    return ScalarPredKind::kAlwaysUnknown;
  }
  return v.Truthy() ? ScalarPredKind::kAlwaysTrue
                    : ScalarPredKind::kAlwaysFalse;
}

// `error()` is volatile only so the planner never folds it. It has no side
// effect, and under INNER WHERE semantics (EvalInnerJoinConjuncts) a rejecting
// conjunct suppresses it, so the scalar path may evaluate it on the rows that
// survive the vectorized conjuncts. Every other volatile call keeps the
// per-pair AST order.
bool ContainsOrderSensitiveVolatileCall(  // NOLINT(misc-no-recursion)
    const Expression& expr) {
  if (expr == nullptr) {
    return false;
  }
  if (expr->Type() == TypeTag::kFunctionCallExp) {
    const auto& call = static_cast<const FunctionCallExpression&>(*expr);
    if (call.FuncId() != ScalarFunctionId::kError &&
        GetFunctionVolatility(call.FuncName()) == Volatility::kVolatile) {
      return true;
    }
  }
  if (expr->Type() == TypeTag::kLambdaExp) {
    return ContainsOrderSensitiveVolatileCall(
        expr->AsLambdaExpression().Body());
  }
  return std::ranges::any_of(ExpressionChildren(expr),
                             ContainsOrderSensitiveVolatileCall);
}

bool CanUseScalarFastPath(const OocCrossJoinContext& ctx,
                          bool scalar_is_left) noexcept {
  if (ctx.left_width + ctx.right_width != ctx.combined_schema.ColumnCount() ||
      ctx.left_width != ctx.left_schema.ColumnCount() ||
      ctx.right_width != ctx.right_schema.ColumnCount()) {
    return false;
  }
  if (ctx.residual != nullptr &&
      (relational_detail::ContainsQuery(ctx.residual) ||
       (ctx.kind == JoinKind::kInner
            ? ContainsOrderSensitiveVolatileCall(ctx.residual)
            : ContainsVolatileCall(ctx.residual)))) {
    return false;
  }
  const size_t ow = ctx.output_schema.ColumnCount();
  if (scalar_is_left) {
    return ctx.kind == JoinKind::kInner &&
           ow == ctx.left_width + ctx.right_width;
  }
  switch (ctx.kind) {
    case JoinKind::kInner:
    case JoinKind::kLeftOuter:
    case JoinKind::kRightOuter:
    case JoinKind::kFullOuter:
    case JoinKind::kSingle:
      return ow == ctx.left_width + ctx.right_width;
    case JoinKind::kSemi:
    case JoinKind::kAnti:
    case JoinKind::kNullAwareAnti:
      return ow == ctx.left_width;
    case JoinKind::kMark:
      return ow == ctx.left_width + 1 &&
             ctx.output_schema.GetColumn(static_cast<slot_t>(ctx.left_width))
                     .Type() == ValueType::kInt64;
  }
  return false;
}

// Substitutes columns from the 1-row scalar side with implicit-collation
// `BoundColumnExp` literals so `ExpressionRewriter` can fold away side-only
// branches (e.g. R11 bitmasks and constant arithmetic) without changing
// collation precedence or column resolution on the remaining side.
std::optional<Expression> TrySubstituteScalarSide(  // NOLINT(misc-no-recursion)
    const Expression& expr, const Schema& combined_schema,
    const Schema& other_schema, size_t left_width, bool scalar_is_left,
    const Row& scalar_row, size_t depth = 0) {
  if (expr == nullptr || depth > 128) {
    return std::nullopt;
  }
  switch (expr->Type()) {
    case TypeTag::kConstantValue:
      return expr;
    case TypeTag::kColumnValue: {
      const ColumnName& cn = expr->AsColumnValue().GetColumnName();
      const int idx = combined_schema.Offset(cn);
      if (idx < 0 ||
          static_cast<size_t>(idx) >= combined_schema.ColumnCount()) {
        return std::nullopt;
      }
      const auto uidx = static_cast<size_t>(idx);
      const bool in_left = uidx < left_width;
      const size_t local = in_left ? uidx : (uidx - left_width);
      const Column& cc = combined_schema.GetColumn(static_cast<slot_t>(uidx));
      if (in_left == scalar_is_left) {
        if (local >= scalar_row.Count() || cc.HasNestedType() ||
            cc.IsVector()) {
          return std::nullopt;
        }
        Value v = scalar_row[local];
        const auto schema_coll = static_cast<Collation>(cc.GetCollation());
        if (v.IsNull()) {
          if (schema_coll != Collation::kNone) {
            // Untyped NULL drops implicit column collation (e.g. und:ci).
            return std::nullopt;
          }
          return BoundColumnExp(Value());
        }
        if (v.type != cc.Type() || v.IsJson() || v.type == ValueType::kArray ||
            v.type == ValueType::kStruct) {
          return std::nullopt;
        }
        if (v.type == ValueType::kInt64 &&
            (v.IsUnsigned() != cc.IsUnsigned() || cc.IsBool())) {
          return std::nullopt;
        }
        if (v.type == ValueType::kVarChar && v.Collation() == 0 &&
            schema_coll != Collation::kNone) {
          v = v.WithCollation(cc.GetCollation());
        }
        return BoundColumnExp(std::move(v));
      }
      if (local >= other_schema.ColumnCount() ||
          other_schema.Offset(cn) != static_cast<int>(local)) {
        return std::nullopt;
      }
      const Column& oc = other_schema.GetColumn(static_cast<slot_t>(local));
      if (cc.Type() != oc.Type() || cc.IsUnsigned() != oc.IsUnsigned() ||
          cc.GetCollation() != oc.GetCollation() ||
          cc.IsBool() != oc.IsBool()) {
        return std::nullopt;
      }
      return expr;
    }
    case TypeTag::kQueryExp:
    case TypeTag::kAggregateExp:
    case TypeTag::kWindowFunctionExp:
    case TypeTag::kLambdaExp:
      return std::nullopt;
    default: {
      std::vector<Expression> kids = ExpressionChildren(expr);
      bool changed = false;
      for (Expression& child : kids) {
        if (child == nullptr) {
          continue;
        }
        auto mapped = TrySubstituteScalarSide(
            child, combined_schema, other_schema, left_width, scalar_is_left,
            scalar_row, depth + 1);
        if (!mapped.has_value()) {
          return std::nullopt;
        }
        changed |= mapped->get() != child.get();
        child = std::move(*mapped);
      }
      return changed ? WithExpressionChildren(expr, std::move(kids)) : expr;
    }
  }
}

struct ScalarPredicatePlan {
  ScalarPredKind kind{ScalarPredKind::kAstFallback};
  bool scalar_is_left{false};
  Schema other_schema;
  std::optional<LambProjectionStage::Bound> stage;
  LambSelectionKernel sel_kernel;
  std::unique_ptr<const BatchExpression> three_val_expr;
  // INNER only: folded conjuncts `stage` could not compile, evaluated over
  // `other_schema` on the rows the stage keeps.
  std::vector<Expression> rest_conjuncts;
};

struct ScalarWorkerScratch {
  std::vector<uint32_t> sel;
  std::vector<uint32_t> comp;
  std::vector<uint32_t> gather_left;
  std::vector<uint32_t> gather_right;
  std::vector<uint8_t> truth;
  std::optional<BatchExpression> three_val_expr;
  TileArena staged_arena{MakePipelineWireArena()};
  BufferPin staged_pin;
  TileView staged_tile;
  size_t staged_offset{0};
  bool local_matched_right{false};
  bool eof_accounted{false};

  void ResetStaged(const PipelineContext* ctx, bool release = false) noexcept {
    staged_offset = 0;
    staged_tile.Reset();
    staged_pin.Reset();
    if (release || (ctx != nullptr && ctx->grant.SpillRequested())) {
      staged_arena.ReleaseAll();
    } else {
      staged_arena.Reset();
    }
  }

  void ReleaseScratch() noexcept {
    staged_offset = 0;
    staged_tile.Reset();
    staged_pin.Reset();
    staged_arena.ReleaseAll();
    std::vector<uint32_t>().swap(sel);
    std::vector<uint32_t>().swap(comp);
    std::vector<uint32_t>().swap(gather_left);
    std::vector<uint32_t>().swap(gather_right);
    std::vector<uint8_t>().swap(truth);
    three_val_expr.reset();
  }
};

struct MultiRowWorkerCursor {
  TileArena left_arena{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView left_tile;
  size_t left_idx{0};
  bool left_eof{false};
  bool has_cur_left{false};
  Row cur_left_row;
  RowPosition cur_left_pos;
  bool cur_left_matched{false};
  bool cur_left_unknown{false};
  size_t cur_left_matches{0};
  uint64_t cur_right_gidx{0};
  uint8_t right_phase{0};
  StagedRowTileBuffer pending_out;
};

void BuildScalarPredicatePlan(const OocCrossJoinContext& ctx,
                              bool scalar_is_left, const Row& scalar_row,
                              ScalarPredicatePlan* out) noexcept {
  try {
    out->kind = ScalarPredKind::kAstFallback;
    out->scalar_is_left = scalar_is_left;
    out->other_schema = scalar_is_left ? ctx.right_schema : ctx.left_schema;
    out->stage.reset();
    out->three_val_expr.reset();
    out->rest_conjuncts.clear();
    if (ctx.residual == nullptr) {
      out->kind = ScalarPredKind::kAlwaysTrue;
      return;
    }
    if (ctx.residual->Type() == TypeTag::kConstantValue) {
      out->kind =
          ClassifyConstantValue(ctx.residual->AsConstantValue().GetValue());
      return;
    }
    if (!StageEvalEnabled()) {
      return;
    }
    const std::optional<Expression> sub = TrySubstituteScalarSide(
        ctx.residual, ctx.combined_schema, out->other_schema, ctx.left_width,
        scalar_is_left, scalar_row);
    if (!sub.has_value() || *sub == nullptr) {
      return;
    }
    Expression folded = *sub;
    const bool three_valued = ctx.ThreeValued();
    ExpressionRewriter rewriter(ExpressionRuleSet::Default());
    rewriter.set_schema(&out->other_schema, /*trust_not_null=*/false);
    // Never surface a rewrite-time error as a query failure; fall back to
    // evaluating the unrewritten AST (and original EvalJoinPair on error).
    const StatusOr<Expression> rw =
        rewriter.TryRewrite(*sub, three_valued ? RewriteContext::kValue
                                               : RewriteContext::kPredicate);
    if (rw.HasValue() && rw.Value() != nullptr) {
      folded = rw.Value();
    }
    if (folded->Type() == TypeTag::kConstantValue) {
      out->kind = ClassifyConstantValue(folded->AsConstantValue().GetValue());
      return;
    }
    if (three_valued) {
      auto bound =
          std::make_unique<const BatchExpression>(folded, out->other_schema);
      if (!bound->Empty()) {
        out->three_val_expr = std::move(bound);
        out->kind = ScalarPredKind::kStageThreeValued;
      }
      return;
    }
    LambLiteralFrame literals;
    if (auto item = LambProjectionStage::Match(std::nullopt, folded,
                                               out->other_schema, &literals)) {
      out->stage.emplace(LambProjectionStage::Bound{
          std::move(*item), std::move(literals), std::nullopt});
      out->kind = ScalarPredKind::kStageFilter;
      return;
    }
    if (ctx.kind != JoinKind::kInner) {
      return;
    }
    // INNER pairs pass iff every conjunct is TRUE, and a rejecting conjunct
    // suppresses its siblings' errors, so the compilable conjuncts may run
    // first as a vectorized filter and the rest only on the rows it keeps.
    Expression compiled;
    std::vector<Expression> rest;
    for (Expression& conjunct : SplitConjuncts(folded)) {
      LambLiteralFrame probe;
      if (LambProjectionStage::Match(std::nullopt, conjunct, out->other_schema,
                                     &probe)) {
        compiled = compiled == nullptr
                       ? std::move(conjunct)
                       : BinaryExpressionExp(std::move(compiled),
                                             BinaryOperation::kAnd,
                                             std::move(conjunct));
      } else {
        rest.push_back(std::move(conjunct));
      }
    }
    if (compiled == nullptr) {
      return;
    }
    LambLiteralFrame split_literals;
    if (auto item = LambProjectionStage::Match(
            std::nullopt, compiled, out->other_schema, &split_literals)) {
      out->stage.emplace(LambProjectionStage::Bound{
          std::move(*item), std::move(split_literals), std::nullopt});
      out->rest_conjuncts = std::move(rest);
      out->kind = ScalarPredKind::kStageFilter;
    }
  } catch (...) {
    out->kind = ScalarPredKind::kAstFallback;
    out->stage.reset();
    out->three_val_expr.reset();
    out->rest_conjuncts.clear();
  }
}

// Keeps the stage survivors in `sel` whose remaining INNER conjuncts pass
// (EvalInnerJoinConjuncts: FALSE/NULL rejects, else the first error surfaces).
Status FilterScalarRestConjuncts(const PipelineContext* pctx,
                                 const ScalarPredicatePlan& plan,
                                 const TileView& tile,
                                 std::vector<uint32_t>* sel) {
  size_t kept = 0;
  size_t evals = 1;
  for (const uint32_t i : *sel) {
    RETURN_IF_FAIL(PollCancel(pctx, evals, 1023U));
    ASSIGN_OR_RETURN(bool, ok,
                     EvalInnerJoinConjuncts(plan.rest_conjuncts,
                                            plan.other_schema, tile.RowAt(i)));
    if (ok) {
      (*sel)[kept++] = i;
    }
  }
  sel->resize(kept);
  return Status::kSuccess;
}

Status ReplayScalarRows2Val(const PipelineContext* pctx,
                            const OocCrossJoinContext& ctx,
                            const TileView& other_tile, bool scalar_is_left,
                            const Row& scalar_row,
                            std::vector<uint32_t>* matched) {
  matched->clear();
  const uint32_t n = other_tile.Size();
  matched->reserve(n);
  size_t evals = 1;
  for (uint32_t i = 0; i < n; ++i) {
    RETURN_IF_FAIL(PollCancel(pctx, evals, 1023U));
    const Row other_row = other_tile.RowAt(i);
    ASSIGN_OR_RETURN(
        bool, ok,
        scalar_is_left
            ? EvalJoinPair(ctx.kind, ctx.residual, ctx.residual_conjuncts,
                           ctx.combined_schema, scalar_row, other_row)
            : EvalJoinPair(ctx.kind, ctx.residual, ctx.residual_conjuncts,
                           ctx.combined_schema, other_row, scalar_row));
    if (ok) {
      matched->push_back(i);
    }
  }
  return Status::kSuccess;
}

Status ReplayScalarRows3Val(const PipelineContext* pctx,
                            const OocCrossJoinContext& ctx,
                            const TileView& left_tile, const Row& right_row,
                            std::vector<uint8_t>* truth_out) {
  const uint32_t n = left_tile.Size();
  truth_out->resize(n);
  size_t evals = 1;
  for (uint32_t i = 0; i < n; ++i) {
    RETURN_IF_FAIL(PollCancel(pctx, evals, 1023U));
    ASSIGN_OR_RETURN(PairTruth, t,
                     EvalJoinPairTruth(ctx.residual, ctx.combined_schema,
                                       left_tile.RowAt(i), right_row));
    (*truth_out)[i] = static_cast<uint8_t>(t);
  }
  return Status::kSuccess;
}

StatusOr<bool> ApplyScalarJoinToTileImpl(
    PipelineContext* pctx, const OocCrossJoinContext& ctx,
    TileView&& other_tile, bool scalar_is_left, bool has_scalar_row,
    const Row& scalar_row, RowPosition scalar_pos, ScalarPredicatePlan* plan,
    ScalarWorkerScratch* scratch, size_t jit_threshold,
    size_t jit_early_threshold, TileArena& arena, TileView* out,
    bool* any_match_out, std::atomic<size_t>* jit_batches_out) {
  if (any_match_out != nullptr) {
    *any_match_out = false;
  }
  const uint32_t n = other_tile.Size();
  if (n == 0) {
    out->Reset();
    return false;
  }
  if (!has_scalar_row) {
    switch (ctx.kind) {
      case JoinKind::kInner:
      case JoinKind::kSemi:
      case JoinKind::kRightOuter:
        out->Reset();
        return false;
      case JoinKind::kLeftOuter:
      case JoinKind::kFullOuter:
      case JoinKind::kSingle:
        RETURN_IF_FAIL(BuildSingleBroadcastTile(ctx, std::move(other_tile),
                                                /*has_single_row=*/false, Row(),
                                                arena, out));
        return true;
      case JoinKind::kAnti:
      case JoinKind::kNullAwareAnti:
        *out = std::move(other_tile);
        return true;
      case JoinKind::kMark:
        RETURN_IF_FAIL(BuildSingleMarkTile(ctx, std::move(other_tile),
                                           Value(int64_t{0}), arena, out));
        return true;
    }
  }
  const bool three_valued = ctx.ThreeValued();
  bool all_true = false;
  bool all_false = false;
  bool all_unknown = false;
  const ScalarPredKind pk =
      plan != nullptr ? plan->kind : ScalarPredKind::kAstFallback;
  if (pk == ScalarPredKind::kAlwaysTrue) {
    all_true = true;
  } else if (pk == ScalarPredKind::kAlwaysFalse) {
    all_false = true;
  } else if (pk == ScalarPredKind::kAlwaysUnknown) {
    all_unknown = true;
  } else if (!three_valued) {
    if (pk == ScalarPredKind::kStageFilter && plan->stage.has_value()) {
      const TileView* eval_tile = &other_tile;
      TileView compacted;
      if (other_tile.HasSelection()) {
        const uint32_t* sp = other_tile.SelectionData();
        for (uint32_t i = 0; i < n; ++i) {
          if (sp[i] == kNullRowIndex) {
            RETURN_IF_FAIL(other_tile.CompactInto(arena, &compacted,
                                                  /*copy_strings=*/true,
                                                  /*preserve_dict=*/true));
            other_tile = std::move(compacted);
            eval_tile = &other_tile;
            break;
          }
        }
      }
      bool ran_native = false;
      const StatusOr<bool> ran = SelectStageRows(
          pctx, *eval_tile, plan->other_schema, *plan->stage, plan->sel_kernel,
          jit_threshold, scratch->sel, nullptr, nullptr, &ran_native);
      if (ran.HasValue()) {
        if (jit_batches_out != nullptr && ran.Value()) {
          jit_batches_out->fetch_add(1, std::memory_order_relaxed);
        }
        if (!plan->rest_conjuncts.empty()) {
          RETURN_IF_FAIL(FilterScalarRestConjuncts(pctx, *plan, *eval_tile,
                                                   &scratch->sel));
        }
      } else if (IsJoinPredicateError(ran.GetStatus())) {
        RETURN_IF_FAIL(ReplayScalarRows2Val(
            pctx, ctx, other_tile, scalar_is_left, scalar_row, &scratch->sel));
      } else {
        return ran.GetStatus();
      }
    } else {
      RETURN_IF_FAIL(ReplayScalarRows2Val(pctx, ctx, other_tile, scalar_is_left,
                                          scalar_row, &scratch->sel));
    }
    if (scratch->sel.size() == n) {
      all_true = true;
    } else if (scratch->sel.empty()) {
      all_false = true;
    }
  } else {
    // 3VL (kNullAwareAnti or null-aware kMark): scalar side is always right.
    bool evaluated = false;
    if (pk == ScalarPredKind::kStageThreeValued &&
        plan->three_val_expr != nullptr) {
      if (!scratch->three_val_expr.has_value()) {
        scratch->three_val_expr.emplace(plan->three_val_expr->CloneForWorker());
      }
      size_t jit_batches = 0;
      const StatusOr<ColumnVector> res = scratch->three_val_expr->Evaluate(
          other_tile, plan->other_schema, jit_threshold, jit_early_threshold,
          jit_batches, pctx ? pctx->JitSink() : JitCompileSink{});
      if (res.HasValue()) {
        if (jit_batches_out != nullptr && jit_batches > 0) {
          jit_batches_out->fetch_add(jit_batches, std::memory_order_relaxed);
        }
        const ColumnVector& col = res.Value();
        scratch->truth.resize(n);
        uint32_t cnt_t = 0;
        uint32_t cnt_f = 0;
        uint32_t cnt_u = 0;
        for (uint32_t i = 0; i < n; ++i) {
          if (col.IsNull(i)) {
            scratch->truth[i] = static_cast<uint8_t>(PairTruth::kUnknown);
            ++cnt_u;
          } else if (col.ValueAt(i).Truthy()) {
            scratch->truth[i] = static_cast<uint8_t>(PairTruth::kTrue);
            ++cnt_t;
          } else {
            scratch->truth[i] = static_cast<uint8_t>(PairTruth::kFalse);
            ++cnt_f;
          }
        }
        all_true = cnt_t == n;
        all_false = cnt_f == n;
        all_unknown = cnt_u == n;
        evaluated = true;
      } else if (!IsJoinPredicateError(res.GetStatus())) {
        return res.GetStatus();
      }
    }
    if (!evaluated) {
      RETURN_IF_FAIL(ReplayScalarRows3Val(pctx, ctx, other_tile, scalar_row,
                                          &scratch->truth));
      uint32_t cnt_t = 0;
      uint32_t cnt_f = 0;
      uint32_t cnt_u = 0;
      for (uint32_t i = 0; i < n; ++i) {
        const auto t = static_cast<PairTruth>(scratch->truth[i]);
        cnt_t += t == PairTruth::kTrue;
        cnt_f += t == PairTruth::kFalse;
        cnt_u += t == PairTruth::kUnknown;
      }
      all_true = cnt_t == n;
      all_false = cnt_f == n;
      all_unknown = cnt_u == n;
    }
  }
  const bool matched_any =
      all_true || (!all_false && !all_unknown &&
                   (!three_valued ? !scratch->sel.empty() : true));
  if (any_match_out != nullptr) {
    *any_match_out = matched_any;
  }
  switch (ctx.kind) {
    case JoinKind::kInner:
    case JoinKind::kRightOuter:
      if (all_false || all_unknown) {
        out->Reset();
        return false;
      }
      if (!all_true) {
        RETURN_IF_FAIL(ComposeTileSelection(&other_tile, scratch->sel, arena));
      }
      RETURN_IF_FAIL(BuildSingleBroadcastTile(
          ctx, std::move(other_tile), /*has_single_row=*/true, scalar_row,
          arena, out, scalar_is_left, scalar_pos));
      return true;
    case JoinKind::kSemi:
      if (all_false || all_unknown) {
        out->Reset();
        return false;
      }
      if (!all_true) {
        RETURN_IF_FAIL(ComposeTileSelection(&other_tile, scratch->sel, arena));
      }
      *out = std::move(other_tile);
      return true;
    case JoinKind::kAnti:
      if (all_true) {
        out->Reset();
        return false;
      }
      if (!all_false && !all_unknown) {
        scratch->comp.clear();
        scratch->comp.reserve(n - scratch->sel.size());
        size_t si = 0;
        for (uint32_t i = 0; i < n; ++i) {
          if (si < scratch->sel.size() && scratch->sel[si] == i) {
            ++si;
          } else {
            scratch->comp.push_back(i);
          }
        }
        RETURN_IF_FAIL(ComposeTileSelection(&other_tile, scratch->comp, arena));
      }
      *out = std::move(other_tile);
      return true;
    case JoinKind::kNullAwareAnti:
      if (all_true || all_unknown) {
        out->Reset();
        return false;
      }
      if (!all_false) {
        scratch->comp.clear();
        scratch->comp.reserve(n);
        for (uint32_t i = 0; i < n; ++i) {
          if (scratch->truth[i] == static_cast<uint8_t>(PairTruth::kFalse)) {
            scratch->comp.push_back(i);
          }
        }
        if (scratch->comp.empty()) {
          out->Reset();
          return false;
        }
        RETURN_IF_FAIL(ComposeTileSelection(&other_tile, scratch->comp, arena));
      }
      *out = std::move(other_tile);
      return true;
    case JoinKind::kLeftOuter:
    case JoinKind::kSingle:
    case JoinKind::kFullOuter: {
      if (all_true) {
        RETURN_IF_FAIL(BuildSingleBroadcastTile(ctx, std::move(other_tile),
                                                /*has_single_row=*/true,
                                                scalar_row, arena, out));
        return true;
      }
      if (all_false || all_unknown) {
        RETURN_IF_FAIL(BuildSingleBroadcastTile(ctx, std::move(other_tile),
                                                /*has_single_row=*/false, Row(),
                                                arena, out));
        return true;
      }
      TileView single_tile;
      RETURN_IF_FAIL(PackRowSpanToTile(ctx.right_schema,
                                       std::span<const Row>(&scalar_row, 1),
                                       arena, &single_tile));
      scratch->gather_left.resize(n);
      scratch->gather_right.assign(n, kNullRowIndex);
      for (uint32_t i = 0; i < n; ++i) {
        scratch->gather_left[i] = i;
      }
      for (const uint32_t r : scratch->sel) {
        scratch->gather_right[r] = 0;
      }
      TileBuilder builder;
      ScopeExit abort_b([&]() { builder.Abort(); });
      builder.Reset(arena, ctx.output_schema, n, other_tile.HasPositions(),
                    /*exact_capacity=*/true);
      RETURN_IF_FAIL(builder.AppendJoinedGather(
          other_tile, scratch->gather_left, single_tile, scratch->gather_right,
          std::nullopt, std::nullopt, /*copy_strings=*/true,
          TileJoinPositionSide::kLeft));
      RETURN_IF_FAIL(builder.Finish(out));
      return true;
    }
    case JoinKind::kMark: {
      if (all_true) {
        RETURN_IF_FAIL(BuildSingleMarkTile(ctx, std::move(other_tile),
                                           Value(int64_t{1}), arena, out));
        return true;
      }
      if (all_false || (!three_valued && all_unknown)) {
        RETURN_IF_FAIL(BuildSingleMarkTile(ctx, std::move(other_tile),
                                           Value(int64_t{0}), arena, out));
        return true;
      }
      if (three_valued && all_unknown) {
        RETURN_IF_FAIL(BuildSingleMarkTile(ctx, std::move(other_tile), Value(),
                                           arena, out));
        return true;
      }
      if (other_tile.HasSelection()) {
        TileView compacted;
        RETURN_IF_FAIL(other_tile.CompactInto(arena, &compacted,
                                              /*copy_strings=*/true,
                                              /*preserve_dict=*/true));
        other_tile = std::move(compacted);
      }
      ASSIGN_OR_RETURN(int64_t*, marks,
                       arena.AllocTypedPadded<int64_t>(n, /*zero_init=*/true));
      uint64_t* null_bm = nullptr;
      uint32_t null_count = 0;
      if (!three_valued) {
        for (const uint32_t r : scratch->sel) {
          marks[r] = 1;
        }
      } else {
        for (uint32_t i = 0; i < n; ++i) {
          const auto t = static_cast<PairTruth>(scratch->truth[i]);
          if (t == PairTruth::kTrue) {
            marks[i] = 1;
          } else if (t == PairTruth::kUnknown) {
            if (null_bm == nullptr) {
              ASSIGN_OR_RETURN(uint64_t*, bm, arena.AllocNullBitmap(n, true));
              null_bm = bm;
            }
            null_bm[i >> 6U] |= (uint64_t{1} << (i & 63U));
            ++null_count;
          }
        }
      }
      const size_t left_w = ctx.left_width;
      const Column& sc =
          ctx.output_schema.GetColumn(static_cast<slot_t>(left_w));
      TileColumnView mark_col;
      mark_col.data = marks;
      mark_col.null_bm = null_count > 0 ? null_bm : nullptr;
      mark_col.phys_rows = n;
      mark_col.null_count = null_count;
      mark_col.logical_type = ValueType::kInt64;
      mark_col.phys_type =
          PhysType{.kind = PhysTypeKind::kI64, .byte_width = 8};
      mark_col.encoding = TileEncoding::kFlat;
      mark_col.repr = {.alignment = 64, .tail_padding_bytes = 64};
      mark_col.collation = static_cast<Collation>(sc.GetCollation());
      mark_col.precision = sc.NumericPrecision();
      mark_col.is_bool = sc.IsBool();
      std::vector<TileColumnView> out_cols;
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() -> Status {
            out_cols.reserve(left_w + 1);
            return Status::kSuccess;
          },
          "cross join mark column allocation failed"));
      for (size_t c = 0; c < left_w; ++c) {
        out_cols.push_back(other_tile.Col(c));
      }
      out_cols.push_back(mark_col);
      const RowPosition* pos_ptr = other_tile.Positions();
      *out = std::move(other_tile);
      out->SetColumns(n, std::move(out_cols));
      out->SetPositions(pos_ptr);
      return true;
    }
  }
  return false;
}

StatusOr<bool> ApplyScalarJoinToTile(
    PipelineContext* pctx, const OocCrossJoinContext& ctx,
    TileView&& other_tile, bool scalar_is_left, bool has_scalar_row,
    const Row& scalar_row, RowPosition scalar_pos, ScalarPredicatePlan* plan,
    ScalarWorkerScratch* scratch, size_t jit_threshold,
    size_t jit_early_threshold, TileArena& arena, TileView* out,
    bool* any_match_out = nullptr,
    std::atomic<size_t>* jit_batches_out = nullptr) noexcept {
  try {
    return ApplyScalarJoinToTileImpl(
        pctx, ctx, std::move(other_tile), scalar_is_left, has_scalar_row,
        scalar_row, scalar_pos, plan, scratch, jit_threshold,
        jit_early_threshold, arena, out, any_match_out, jit_batches_out);
  } catch (const std::bad_alloc&) {
    out->Reset();
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "cross join scalar buffer allocation failed");
  }
}

void EnsureScalarPlan(std::unique_ptr<ScalarPredicatePlan>* slot,
                      const OocCrossJoinContext& ctx, bool scalar_is_left,
                      const Row& scalar_row) noexcept {
  try {
    auto plan = std::make_unique<ScalarPredicatePlan>();
    BuildScalarPredicatePlan(ctx, scalar_is_left, scalar_row, plan.get());
    *slot = std::move(plan);
  } catch (const std::bad_alloc&) {
    slot->reset();
  }
}

// Applies `ApplyScalarJoinToTile` to `[ws->staged_offset, ws->staged_offset +
// take)` of `ws->staged_tile`, preserving `ws->staged_tile` and its backing
// wire arena/pin on any error so `HandleFailedPullOom` retries never drop rows.
StatusOr<bool> EmitStagedScalarTile(
    PipelineContext* ctx, const OocCrossJoinContext& cross_ctx,
    bool scalar_is_left, bool has_scalar_row, const Row& scalar_row,
    RowPosition scalar_pos, ScalarPredicatePlan* plan, ScalarWorkerScratch* ws,
    size_t jit_threshold, size_t jit_early_threshold, size_t cap,
    TileArena& arena, TileArena::Watermark mark, TileView* out,
    std::atomic<size_t>* jit_batches_out) {
  const size_t total = ws->staged_tile.Size();
  const size_t remaining =
      ws->staged_offset < total ? (total - ws->staged_offset) : 0;
  if (remaining == 0) {
    ws->ResetStaged(ctx);
    return false;
  }
  const size_t take = std::min(cap, remaining);
  const bool partial = ws->staged_offset > 0 || take < total;
  TileView tile_copy;
  const Status copy_st = RunAllocSafe(
      [&]() -> Status {
        tile_copy = ws->staged_tile;
        return Status::kSuccess;
      },
      "lazy cross join staged tile copy failed");
  if (!copy_st.ok()) {
    out->Reset();
    arena.Rewind(mark);
    return copy_st;
  }
  if (partial) {
    const Status slice_st =
        tile_copy.SliceInPlace(static_cast<uint32_t>(ws->staged_offset),
                               static_cast<uint32_t>(take), arena);
    if (!slice_st.ok()) {
      out->Reset();
      arena.Rewind(mark);
      return slice_st;
    }
  }
  const StatusOr<bool> produced_or = ApplyScalarJoinToTile(
      ctx, cross_ctx, std::move(tile_copy), scalar_is_left, has_scalar_row,
      scalar_row, scalar_pos, plan, ws, jit_threshold, jit_early_threshold,
      arena, out, nullptr, jit_batches_out);
  if (!produced_or.HasValue()) {
    out->Reset();
    arena.Rewind(mark);
    return produced_or.GetStatus();
  }
  if (!produced_or.Value()) {
    ws->staged_offset += take;
    if (ws->staged_offset >= total) {
      ws->ResetStaged(ctx);
    }
    return false;
  }
  if (!ws->staged_pin) {
    StatusOr<BufferPin> pin_or = ws->staged_arena.FreezeToPin();
    if (!pin_or.HasValue()) {
      out->Reset();
      arena.Rewind(mark);
      return pin_or.GetStatus();
    }
    ws->staged_pin = std::move(pin_or.Value());
  }
  if (ws->staged_pin) {
    const Status pin_st = RunAllocSafe(
        [&]() -> Status {
          out->AddPin(ws->staged_pin);
          return Status::kSuccess;
        },
        "lazy cross join output pin allocation failed");
    if (!pin_st.ok()) {
      out->Reset();
      arena.Rewind(mark);
      return pin_st;
    }
  }
  ws->staged_offset += take;
  if (ws->staged_offset >= total) {
    ws->ResetStaged(ctx);
  }
  return true;
}
// Returns true if `src` can reach an unbound `OnDemand` DeferredPipelineSource
// (whose Open triggers `ctx->publish_stage` -> `ExecuteBlockingStages`), so an
// enclosing `OocLazyCrossJoinSource` must stay serial rather than invoke
// `publish_stage` from a `RunParallelTasks` worker. Fails closed at depth 16
// and for non-parallel `OocCrossJoinProbeSource` (whose `left_` is private and
// whose `SupportsParallelPull()` already requires
// `left_->SupportsParallelPull`).
template <typename LazyFn>
bool SourceReachesUnboundOnDemand(const PipelineSource* src,
                                  const LazyFn& on_lazy,
                                  size_t depth = 0) noexcept {
  if (src == nullptr) return false;
  if (depth >= 16) return true;
  if (const auto* def = dynamic_cast<const DeferredPipelineSource*>(src);
      def != nullptr) {
    return def->OnDemand() && def->Bound() == nullptr;
  }
  if (const auto* lazy = dynamic_cast<const OocLazyCrossJoinSource*>(src);
      lazy != nullptr) {
    return on_lazy(lazy, depth + 1);
  }
  if (const auto* probe = dynamic_cast<const OocAdaptiveHashProbeSource*>(src);
      probe != nullptr) {
    return SourceReachesUnboundOnDemand(probe->ProbeInput(), on_lazy,
                                        depth + 1);
  }
  if (const auto* concat = dynamic_cast<const OocConcatSource*>(src);
      concat != nullptr) {
    for (const auto& in : concat->Inputs()) {
      if (SourceReachesUnboundOnDemand(in.source.get(), on_lazy, depth + 1)) {
        return true;
      }
    }
    return false;
  }
  if (const auto* cprobe = dynamic_cast<const OocCrossJoinProbeSource*>(src);
      cprobe != nullptr) {
    return !cprobe->SupportsParallelPull();
  }
  return false;
}
}  // namespace

struct OocScalarCrossState {
  static constexpr uint8_t kStateUnchecked = 0;
  static constexpr uint8_t kStateReady = 1;
  static constexpr uint8_t kStateError = 2;
  static constexpr uint8_t kStateMultiRow = 3;

  std::atomic<uint8_t> right_state{kStateUnchecked};
  std::once_flag right_plan_once;
  std::unique_ptr<ScalarPredicatePlan> right_plan;
  std::unique_ptr<ScalarPredicatePlan> left_row_plan;
  bool probe_scalar_active{false};
  uint8_t probe_right_rows{0};
  Row probe_right_row;
  RowPosition probe_right_pos;
  size_t probe_right_row_bytes{0};
  bool parallel_right_outer{false};
  std::atomic<bool> right_matched_any{false};
  std::atomic<size_t> remaining_workers{0};
  bool serial_right_outer_done{false};
  size_t jit_threshold{SIZE_MAX};
  size_t jit_early_threshold{SIZE_MAX};
  size_t prefetch_offset{0};
  ScalarWorkerScratch serial_scratch;
  std::vector<std::unique_ptr<ScalarWorkerScratch>> worker_scratch;
  std::vector<std::unique_ptr<MultiRowWorkerCursor>> multi_workers;
  std::optional<size_t> last_multi_worker;
  bool use_multi_worker_pull{false};
  size_t multi_worker_id_for_pull{0};
  bool force_serial_right{false};

  struct ParallelSingleProbe {
    std::condition_variable cv;
    std::vector<OpVec> worker_ops;
    std::atomic<size_t> next_slot{0};
    std::atomic<bool> stop{false};
    size_t slot_count{0};
    size_t active_helpers{0};
    uint8_t seen{0};
    Row captured;
    size_t captured_bytes{0};
    Status error{Status::kSuccess};
    Status final_status{Status::kSuccess};
    bool initialized{false};
    bool finished{false};
  };
  std::shared_ptr<ParallelSingleProbe> parallel_probe;
};

void OocCrossJoinContext::BindResidual(Expression predicate) {
  residual = std::move(predicate);
  residual_conjuncts = SplitConjuncts(residual);
  pair_predicate.reset();
  // Both single-pair and batch evaluation can require ordered SQL replay.
  // The batch verdict folds NULL into false, so three-valued joins stay on
  // the AST.
  if (!residual || left_width + right_width != combined_schema.ColumnCount() ||
      ThreeValued() || relational_detail::ContainsQuery(residual) ||
      ContainsVolatileCall(residual))
    return;
  auto bound =
      std::make_unique<const BatchExpression>(residual, combined_schema);
  if (!bound->Empty()) pair_predicate = std::move(bound);
}

StatusOr<bool> OocCrossJoinContext::PairPasses(
    const Row& left, const Row& right,
    BatchExpression::RowEvaluator& evaluator) const {
  if (pair_predicate && left.Count() == left_width &&
      right.Count() == right_width) {
    auto match = evaluator.Match(left, right);
    if (match.HasValue()) {
      if (match.Value()) return *match.Value();
    } else if (!IsJoinPredicateError(match.GetStatus())) {
      return match.GetStatus();
    }
  }
  return EvalJoinPair(kind, residual, residual_conjuncts, combined_schema, left,
                      right);
}

void OocCrossJoinContext::SetRightExplain(
    const std::shared_ptr<const PipelineSource>& source, const OpVec& ops) {
  right_source_explain_ref.source = source;
  right_source_explain_ref.dump_snapshot = DumpToString(source);
  right_ops_explain_refs.clear();
  right_ops_explain_refs.reserve(ops.size());
  for (const auto& op : ops) {
    right_ops_explain_refs.push_back(
        {.op = op, .dump_snapshot = DumpToString(op)});
  }
}

OocCrossJoinBuildSink::OocCrossJoinBuildSink(
    std::shared_ptr<OocCrossJoinContext> ctx)
    : cross_ctx_(std::move(ctx)) {}

Status OocCrossJoinBuildSink::Init(PipelineContext* pctx, size_t worker_count) {
  cross_ctx_->build_guard.emplace(&pctx->grant);
  cross_ctx_->budget_bytes = JoinBudget(pctx);
  worker_count_ = std::max<size_t>(1, worker_count);
  per_worker_budget_ = std::max<size_t>(
      kMinJoinMemBudget / 2, (cross_ctx_->budget_bytes / 2) / worker_count_);
  combined_ = false;
  cross_ctx_->right_store.reset();
  worker_stores_.clear();
  worker_stores_.reserve(worker_count_);
  const bool force_spill = AlwaysSpill();
  for (size_t w = 0; w < worker_count_; ++w) {
    worker_stores_.push_back(
        MakeSpillStore(pctx, per_worker_budget_, force_spill));
  }
  return Status::kSuccess;
}

Status OocCrossJoinBuildSink::ConsumeTile(PipelineContext* /*pctx*/,
                                          size_t worker_id,
                                          const TileView& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= worker_stores_.size()) {
    return InvalidArg("cross join build worker_id out of range");
  }
  return worker_stores_[worker_id]->AppendTile(input);
}

Status OocCrossJoinBuildSink::OnSpillRequested(PipelineContext* /*pctx*/,
                                               size_t worker_id) {
  if (worker_id < worker_stores_.size() &&
      worker_stores_[worker_id] != nullptr) {
    return worker_stores_[worker_id]->ForceSpill();
  }
  return Status::kSuccess;
}

Status OocCrossJoinBuildSink::OnSpillRequested(PipelineContext* pctx) {
  for (size_t i = 0; i < worker_stores_.size(); ++i) {
    RETURN_IF_FAIL(OnSpillRequested(pctx, i));
  }
  return (cross_ctx_ != nullptr && cross_ctx_->right_store != nullptr)
             ? cross_ctx_->right_store->ForceSpill()
             : Status::kSuccess;
}

Status OocCrossJoinBuildSink::Combine(PipelineContext* pctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  StorePtr single_store;
  size_t non_empty = 0;
  for (auto& store : worker_stores_) {
    if (store != nullptr && !store->Empty() && ++non_empty == 1) {
      single_store = std::move(store);
    }
  }
  if (non_empty <= 1) {
    cross_ctx_->right_store =
        non_empty == 1
            ? std::move(single_store)
            : MakeSpillStore(pctx, cross_ctx_->budget_bytes / 2, AlwaysSpill());
    worker_stores_.clear();
    combined_ = true;
    return Status::kSuccess;
  }
  StorePtr merged =
      MakeSpillStore(pctx, cross_ctx_->budget_bytes / 2, AlwaysSpill());
  auto append_store = [&](StorePtr& src) -> Status {
    if (src == nullptr || src->Empty()) {
      src.reset();
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(src->Seal());
    RETURN_IF_FAIL(src->ResetCursor());
    TileArena wire = MakePipelineWireArena();
    TileView tile;
    while (true) {
      RETURN_IF_FAIL(CheckOocCancel(pctx));
      ResetWireTile(pctx, wire, tile);
      ASSIGN_OR_RETURN(bool, got, src->NextTile(wire, &tile));
      if (!got) {
        break;
      }
      if (!tile.Empty()) {
        RETURN_IF_FAIL(merged->AppendTile(tile));
      }
    }
    ResetWireTile(pctx, wire, tile, /*release=*/true);
    src.reset();
    return Status::kSuccess;
  };
  RETURN_IF_FAIL(append_store(single_store));
  for (auto& store : worker_stores_) {
    RETURN_IF_FAIL(append_store(store));
  }
  worker_stores_.clear();
  cross_ctx_->right_store = std::move(merged);
  combined_ = true;
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocCrossJoinBuildSink::Finalize(
    PipelineContext* pctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(pctx));
  }
  RETURN_IF_FAIL(cross_ctx_->right_store->Seal());
  cross_ctx_->build_guard.reset();
  return std::make_shared<RowVectorSource>(std::vector<Row>{},
                                           "CrossJoinBuildDone");
}

std::string OocCrossJoinBuildSink::Describe() const {
  return cross_ctx_->prefer_bnl ? "BatchNestedLoopBuild" : "CrossJoinBuild";
}

void OocCrossJoinBuildSink::DumpExplain(std::ostream& out, int indent) const {
  DumpExplainRefs(out, indent, cross_ctx_->right_source_explain_ref,
                  cross_ctx_->right_ops_explain_refs);
}

void OocCrossJoinProbeSource::ResetProbeState(PipelineContext* ctx) {
  parallel_workers_.clear();
  if (scalar_state_ != nullptr) {
    ReleaseCacheBytes(grant_cache_, scalar_state_->probe_right_row_bytes);
    scalar_state_.reset();
  }
  parallel_serial_fallback_ = left_eof_ = right_cached_ = scanning_right_ =
      right_pass_at_start_ = flushing_left_unmatched_ =
          flushing_right_unmatched_ = right_outer_done_ = false;
  ResetWireTile(ctx, in_left_arena_, in_left_tile_, /*release=*/true);
  ResetWireTile(ctx, cur_right_arena_, cur_right_tile_, /*release=*/true);
  pending_out_.Release();
  in_left_idx_ = right_cache_chunk_idx_ = left_block_charged_bytes_ =
      cur_right_row_idx_ = left_scan_idx_ = left_flush_idx_ =
          spilled_right_resets_ = 0;
  cur_right_global_idx_ = right_flush_global_idx_ = 0;
  left_block_.clear();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  ReleaseCacheBytes(grant_cache_, right_cache_bytes_);
  right_cache_.clear();
  ResetGrantCache(ctx, consumer_guard_, grant_cache_,
                  ComputeOocGrantRefillBytes(
                      std::max<size_t>(1, ctx->OperatorBudgetBytes())));
}

OocCrossJoinProbeSource::OocCrossJoinProbeSource(
    std::shared_ptr<OocCrossJoinContext> cross_ctx,
    OocSetOpInputStream left_stream)
    : cross_ctx_(std::move(cross_ctx)), left_(std::move(left_stream)) {}

OocCrossJoinProbeSource::~OocCrossJoinProbeSource() {
  parallel_workers_.clear();
  if (scalar_state_ != nullptr) {
    ReleaseCacheBytes(grant_cache_, scalar_state_->probe_right_row_bytes);
    scalar_state_.reset();
  }
  left_block_.clear();
  ReleaseBitsetBudget(&right_matched_bits_, &right_bits_charged_bytes_,
                      &grant_cache_);
  ReleaseCacheBytes(grant_cache_, right_cache_bytes_);
  right_cache_.clear();
  ReleaseCache(grant_cache_, true);
  consumer_guard_.reset();
}

Status OocCrossJoinProbeSource::InitRightState(PipelineContext* ctx) {
  if (IsRightOuter(cross_ctx_->kind)) {
    RETURN_IF_FAIL(ReserveAndAllocBitset(
        cross_ctx_->right_store->RowCount(), &right_matched_bits_,
        &right_bits_charged_bytes_, &grant_cache_,
        "cross join bitmap exceeds operator grant"));
  }
  if (!cross_ctx_->right_store->Empty() && !AlwaysSpill()) {
    RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
    const size_t cap =
        std::max<size_t>(kMinJoinMemBudget, cross_ctx_->budget_bytes / 4);
    auto drop_cache = [&]() {
      right_cache_.clear();
      ReleaseCacheBytes(grant_cache_, right_cache_bytes_);
    };
    bool fit = true;
    TileArena pull_arena = MakePipelineWireArena();
    TileView tile;
    while (true) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      ResetWireTile(ctx, pull_arena, tile);
      ASSIGN_OR_RETURN(bool, got,
                       cross_ctx_->right_store->NextTile(pull_arena, &tile));
      if (!got || tile.Empty()) {
        break;
      }
      TileView pinned;
      size_t alloc_bytes = 0;
      const Status clone_st = CloneTileToPinned(
          tile, &pinned, nullptr, TileArenaBilling::kExternallyAccounted,
          &alloc_bytes);
      if (!clone_st.ok()) {
        drop_cache();
        if (clone_st.GetCode() == StatusCode::kMemoryLimitExceeded) {
          fit = false;
          break;
        }
        return clone_st;
      }
      const size_t cb = std::max(EstimateTileMemoryBytes(pinned), alloc_bytes);
      if (WillAddExceedRaw(right_cache_bytes_, cb, cap) ||
          (grant_cache_.has_value() && !grant_cache_->Reserve(cb))) {
        fit = false;
        break;
      }
      right_cache_bytes_ += cb;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() {
            right_cache_.push_back(std::move(pinned));
            return Status::kSuccess;
          },
          drop_cache, "cross join right cache allocation failed"));
    }
    ResetWireTile(ctx, pull_arena, tile, /*release=*/true);
    if (fit) {
      right_cached_ = true;
    } else {
      drop_cache();
    }
    RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
  }
  right_outer_done_ = false;
  if (!AlwaysSpill() &&
      CanUseScalarFastPath(*cross_ctx_, /*scalar_is_left=*/false)) {
    const uint64_t rcount = cross_ctx_->right_store->RowCount();
    if (rcount == 0 || (rcount == 1 && right_cached_)) {
      auto state = std::make_unique<OocScalarCrossState>();
      const bool disabled = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
      state->jit_threshold = disabled ? SIZE_MAX : JitDefaultThresholdRows();
      state->jit_early_threshold =
          disabled ? SIZE_MAX : JitEarlyPromotionRows();
      state->probe_right_rows = static_cast<uint8_t>(rcount);
      bool ok_to_enable = true;
      if (rcount == 1) {
        size_t single_chunk = right_cache_.size();
        for (size_t ci = 0; ci < right_cache_.size(); ++ci) {
          if (right_cache_[ci].Size() > 0) {
            single_chunk = ci;
            break;
          }
        }
        if (single_chunk < right_cache_.size()) {
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() -> Status {
                state->probe_right_row = right_cache_[single_chunk].RowAt(0);
                state->probe_right_pos =
                    right_cache_[single_chunk].PositionAt(0);
                return Status::kSuccess;
              },
              "cross join single row allocation failed"));
          const size_t rb = EstimateRowMemoryBytes(state->probe_right_row);
          if (grant_cache_.has_value() && !grant_cache_->Reserve(rb)) {
            ok_to_enable = false;
          } else {
            state->probe_right_row_bytes = rb;
          }
        } else {
          ok_to_enable = false;
        }
      }
      if (ok_to_enable) {
        state->probe_scalar_active = true;
        scalar_state_ = std::move(state);
      }
    }
  }
  return Status::kSuccess;
}

Status OocCrossJoinProbeSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(CheckProbeSourceKind(*cross_ctx_));
  return RunExceptionSafe(
      [&]() -> Status {
        ResetProbeState(ctx);
        RETURN_IF_FAIL(OpenStream(ctx, left_));
        return InitRightState(ctx);
      },
      "cross join probe source open failed unexpectedly");
}

bool OocCrossJoinProbeSource::SupportsParallelPull() const noexcept {
  if (cross_ctx_ == nullptr || cross_ctx_->right_store == nullptr ||
      cross_ctx_->right_store->Spilled() || AlwaysSpill() ||
      left_.source == nullptr || !left_.source->SupportsParallelPull() ||
      (IsRightOuter(cross_ctx_->kind) &&
       cross_ctx_->right_store->RowCount() > 1) ||
      (cross_ctx_->residual &&
       (relational_detail::ContainsQuery(cross_ctx_->residual) ||
        ContainsVolatileCall(cross_ctx_->residual)))) {
    return false;
  }
  return std::ranges::all_of(left_.operators, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe();
  });
}

Status OocCrossJoinProbeSource::OpenParallel(PipelineContext* ctx,
                                             size_t worker_count) {
  RETURN_IF_FAIL(CheckProbeSourceKind(*cross_ctx_));
  if (!SupportsParallelPull()) {
    parallel_serial_fallback_ = true;
    return Open(ctx);
  }
  return RunExceptionSafe(
      [&]() -> Status {
        ResetProbeState(ctx);
        RETURN_IF_FAIL(InitRightState(ctx));
        if ((!right_cached_ && !cross_ctx_->right_store->Empty()) ||
            (IsRightOuter(cross_ctx_->kind) &&
             (scalar_state_ == nullptr ||
              !scalar_state_->probe_scalar_active))) {
          parallel_serial_fallback_ = true;
          return OpenStream(ctx, left_);
        }
        const size_t nworkers = std::max<size_t>(1, worker_count);
        if (scalar_state_ != nullptr && scalar_state_->probe_scalar_active) {
          scalar_state_->worker_scratch.reserve(nworkers);
          for (size_t w = 0; w < nworkers; ++w) {
            scalar_state_->worker_scratch.push_back(
                std::make_unique<ScalarWorkerScratch>());
          }
          if (IsRightOuter(cross_ctx_->kind)) {
            scalar_state_->parallel_right_outer = true;
            scalar_state_->remaining_workers.store(nworkers,
                                                   std::memory_order_relaxed);
            scalar_state_->right_matched_any.store(false,
                                                   std::memory_order_relaxed);
          }
        }
        parallel_workers_.reserve(nworkers);
        for (size_t w = 0; w < nworkers; ++w) {
          parallel_workers_.push_back(std::make_unique<ParallelWorkerState>());
        }
        RETURN_IF_FAIL(left_.source->OpenParallel(ctx, nworkers));
        for (const auto& op : left_.operators) {
          bool opened_shared = false;
          for (size_t w = 0; w < nworkers; ++w) {
            if (auto cloned = op->CloneForWorker(); cloned != nullptr) {
              std::shared_ptr<PipelineOperator> sc(std::move(cloned));
              RETURN_IF_FAIL(sc->Open(ctx));
              parallel_workers_[w]->ops.push_back(std::move(sc));
            } else {
              if (!opened_shared) {
                RETURN_IF_FAIL(op->Open(ctx));
                opened_shared = true;
              }
              parallel_workers_[w]->ops.push_back(op);
            }
          }
        }
        return Status::kSuccess;
      },
      "cross join probe source open parallel failed unexpectedly");
}

StatusOr<bool> OocCrossJoinProbeSource::NextTileParallel(PipelineContext* ctx,
                                                         size_t worker_id,
                                                         TileArena& arena,
                                                         TileView* out,
                                                         size_t max_rows) {
  if (parallel_serial_fallback_) {
    std::scoped_lock lk(parallel_fallback_mu_);
    return NextTile(ctx, arena, out, max_rows);
  }
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= parallel_workers_.size()) {
    return InvalidArg("cross join probe worker_id out of range");
  }
  ParallelWorkerState& pw = *parallel_workers_[worker_id];
  const JoinKind kind = cross_ctx_->kind;
  const bool semi = kind == JoinKind::kSemi;
  const bool anti = kind == JoinKind::kAnti;
  if (scalar_state_ != nullptr && scalar_state_->probe_scalar_active &&
      pw.pending_out.Empty() && !pw.has_cur_left &&
      pw.left_idx >= pw.left_tile.Size()) {
    ScalarWorkerScratch& ws = *scalar_state_->worker_scratch[worker_id];
    const bool has_right = scalar_state_->probe_right_rows == 1;
    if (!has_right && (kind == JoinKind::kInner || kind == JoinKind::kSemi ||
                       kind == JoinKind::kRightOuter)) {
      pw.eof = true;
      ResetWireTile(ctx, pw.left_arena, pw.left_tile, /*release=*/true);
      return false;
    }
    const size_t cap = std::min(max_rows, kDefaultVectorSize);
    const TileArena::Watermark mark = arena.Mark();
    while (true) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      out->Reset();
      arena.Rewind(mark);
      if (pw.eof) {
        return false;
      }
      TileView left_tile;
      ASSIGN_OR_RETURN(bool, got,
                       PullStreamTile(ctx, left_.source.get(), pw.ops, arena,
                                      &left_tile, cap, &pw.eof, worker_id));
      if (!got || left_tile.Empty()) {
        pw.eof = true;
        if (scalar_state_->parallel_right_outer && !ws.eof_accounted) {
          ws.eof_accounted = true;
          if (ws.local_matched_right) {
            scalar_state_->right_matched_any.store(true,
                                                   std::memory_order_release);
          }
          if (scalar_state_->remaining_workers.fetch_sub(
                  1, std::memory_order_acq_rel) == 1 &&
              has_right &&
              !scalar_state_->right_matched_any.load(
                  std::memory_order_acquire)) {
            RETURN_IF_FAIL(EmitSingleUnmatchedRightTile(
                *cross_ctx_, scalar_state_->probe_right_row,
                scalar_state_->probe_right_pos, arena, out));
            return true;
          }
        }
        return false;
      }
      if (left_tile.ColumnCount() != cross_ctx_->left_width) {
        return InvalidArg("cross join probe left tile width mismatch");
      }
      if (has_right) {
        std::call_once(scalar_state_->right_plan_once, [&]() {
          EnsureScalarPlan(&scalar_state_->right_plan, *cross_ctx_,
                           /*scalar_is_left=*/false,
                           scalar_state_->probe_right_row);
        });
      }
      bool any_match = false;
      ASSIGN_OR_RETURN(
          bool, produced,
          ApplyScalarJoinToTile(
              ctx, *cross_ctx_, std::move(left_tile), /*scalar_is_left=*/false,
              has_right, scalar_state_->probe_right_row,
              scalar_state_->probe_right_pos, scalar_state_->right_plan.get(),
              &ws, scalar_state_->jit_threshold,
              scalar_state_->jit_early_threshold, arena, out, &any_match));
      if (any_match && scalar_state_->parallel_right_outer) {
        ws.local_matched_right = true;
      }
      if (produced) {
        return true;
      }
    }
  }
  if (cross_ctx_->right_store->Empty() && kind != JoinKind::kLeftOuter &&
      kind != JoinKind::kSingle && !anti) {
    pw.eof = true;
    ResetWireTile(ctx, pw.left_arena, pw.left_tile, /*release=*/true);
    return false;
  }
  // Zero-copy parallel broadcast for residual-free kSingle when right has
  // 0 or 1 rows (avoids wide Row round-trips on scalar-subquery joins).
  if (kind == JoinKind::kSingle && cross_ctx_->residual == nullptr &&
      cross_ctx_->pair_predicate == nullptr && pw.pending_out.Empty() &&
      !pw.has_cur_left && pw.left_idx >= pw.left_tile.Size()) {
    size_t right_rows = 0;
    size_t single_chunk = 0;
    for (size_t ci = 0; ci < right_cache_.size(); ++ci) {
      const size_t sz = right_cache_[ci].Size();
      if (sz > 0) {
        single_chunk = ci;
        right_rows += sz;
      }
      if (right_rows > 1) break;
    }
    const size_t left_w = cross_ctx_->left_width;
    const size_t right_w = cross_ctx_->right_width;
    if (right_rows <= 1 &&
        left_w + right_w == cross_ctx_->output_schema.ColumnCount()) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      TileView left_tile;
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamTile(ctx, left_.source.get(), pw.ops, arena, &left_tile,
                         max_rows, &pw.eof, worker_id));
      if (!got || left_tile.Empty()) {
        pw.eof = true;
        return false;
      }
      if (left_tile.ColumnCount() != left_w) {
        return InvalidArg("cross join kSingle left tile width mismatch");
      }
      Row single_row;
      if (right_rows == 1) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() -> Status {
              single_row = right_cache_[single_chunk].RowAt(0);
              return Status::kSuccess;
            },
            "cross join single row allocation failed"));
      }
      RETURN_IF_FAIL(BuildSingleBroadcastTile(*cross_ctx_, std::move(left_tile),
                                              right_rows == 1, single_row,
                                              arena, out));
      return true;
    }
  }
  OutTileBuilder out_b(pw.pending_out, arena, cross_ctx_->output_schema,
                       max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  BatchExpression::RowEvaluator evaluator(cross_ctx_->pair_predicate.get());
  size_t evals = 1;
  while (out_b.Size() < out_b.Cap()) {
    if (!pw.has_cur_left) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      ASSIGN_OR_RETURN(
          bool, ok,
          EnsureTileRow(ctx, left_.source.get(), pw.ops, &pw.left_arena,
                        &pw.left_tile, &pw.left_idx, &pw.eof,
                        kDefaultVectorSize, worker_id));
      if (!ok) {
        break;
      }
      const auto li = static_cast<uint32_t>(pw.left_idx++);
      pw.cur_left_row = pw.left_tile.RowAt(li);
      pw.cur_left_pos = pw.left_tile.PositionAt(li);
      pw.has_cur_left = true;
      pw.cur_left_matched = false;
      pw.right_chunk_idx = pw.right_row_idx = 0;
    }
    while (pw.right_chunk_idx < right_cache_.size() &&
           pw.right_row_idx >= right_cache_[pw.right_chunk_idx].Size()) {
      ++pw.right_chunk_idx;
      pw.right_row_idx = 0;
    }
    if (pw.right_chunk_idx >= right_cache_.size()) {
      if (!pw.cur_left_matched) {
        RETURN_IF_FAIL(
            EmitUnmatchedLeft(kind, &out_b, pw.cur_left_row, pw.cur_left_pos,
                              cross_ctx_->right_width, pw.cur_left_pos));
      }
      pw.has_cur_left = false;
      continue;
    }
    RETURN_IF_FAIL(PollCancel(ctx, evals, 1023U));
    const Row rr = right_cache_[pw.right_chunk_idx].RowAt(
        static_cast<uint32_t>(pw.right_row_idx++));
    ASSIGN_OR_RETURN(bool, ok,
                     cross_ctx_->PairPasses(pw.cur_left_row, rr, evaluator));
    if (!ok) {
      continue;
    }
    if (kind == JoinKind::kSingle && pw.cur_left_matched) {
      return InvalidArg("single join matched more than one row");
    }
    pw.cur_left_matched = true;
    if (semi || anti) {
      if (semi) {
        RETURN_IF_FAIL(out_b.Append(pw.cur_left_row, pw.cur_left_pos));
      }
      pw.has_cur_left = false;
      continue;
    }
    RETURN_IF_FAIL(out_b.AppendCombined(pw.cur_left_row, rr, pw.cur_left_pos));
  }
  return out_b.Finish(out);
}

Status OocCrossJoinProbeSource::FillNextLeftBlock(PipelineContext* ctx) {
  auto clear_block = [&]() {
    left_block_.clear();
    ReleaseCacheBytes(grant_cache_, left_block_charged_bytes_);
  };
  return RunAllocSafeWithRollback(
      [&]() -> Status {
        clear_block();
        const size_t max_bytes =
            std::max<size_t>(kMinJoinMemBudget, cross_ctx_->budget_bytes / 2);
        size_t cur_bytes = 0;
        while (cur_bytes < max_bytes) {
          ASSIGN_OR_RETURN(
              bool, ok,
              EnsureTileRow(ctx, left_.source.get(), left_.operators,
                            &in_left_arena_, &in_left_tile_, &in_left_idx_,
                            &left_eof_));
          if (!ok) {
            break;
          }
          if (left_block_.capacity() == 0) {
            left_block_.reserve(std::min(in_left_tile_.Size() - in_left_idx_,
                                         max_bytes / sizeof(LeftEntry)));
          }
          const auto li = static_cast<uint32_t>(in_left_idx_);
          Row r = in_left_tile_.RowAt(li);
          const RowPosition pos = in_left_tile_.PositionAt(li);
          const size_t add = EstimateRowMemoryBytes(r) + sizeof(LeftEntry);
          if (grant_cache_.has_value() && !grant_cache_->Reserve(add)) {
            if (!left_block_.empty()) {
              break;
            }
            return StatusError(StatusCode::kMemoryLimitExceeded,
                               "cross join left block allocation failed");
          }
          ++in_left_idx_;
          cur_bytes += add;
          left_block_charged_bytes_ += add;
          left_block_.push_back({.row = std::move(r), .pos = pos});
        }
        return Status::kSuccess;
      },
      clear_block, "cross join left block allocation failed",
      StatusCode::kMemoryLimitExceeded, "cross join left block is too large");
}

StatusOr<bool> OocCrossJoinProbeSource::NextTile(PipelineContext* ctx,
                                                 TileArena& arena,
                                                 TileView* out,
                                                 size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (scalar_state_ != nullptr && scalar_state_->probe_scalar_active &&
      pending_out_.Empty() && left_block_.empty() &&
      !flushing_left_unmatched_ && !flushing_right_unmatched_ &&
      !scanning_right_ && in_left_idx_ >= in_left_tile_.Size()) {
    if (scalar_state_->serial_right_outer_done) {
      return false;
    }
    const JoinKind skind = cross_ctx_->kind;
    const bool has_right = scalar_state_->probe_right_rows == 1;
    if (!has_right && (skind == JoinKind::kInner || skind == JoinKind::kSemi ||
                       skind == JoinKind::kRightOuter)) {
      scalar_state_->serial_right_outer_done = true;
      return false;
    }
    const size_t cap = std::min(max_rows, kDefaultVectorSize);
    const TileArena::Watermark mark = arena.Mark();
    while (true) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      out->Reset();
      arena.Rewind(mark);
      TileView left_tile;
      ASSIGN_OR_RETURN(bool, got,
                       PullStreamTile(ctx, left_.source.get(), left_.operators,
                                      arena, &left_tile, cap, &left_eof_));
      if (!got || left_tile.Empty()) {
        left_eof_ = true;
        scalar_state_->serial_right_outer_done = true;
        if (IsRightOuter(skind) && has_right &&
            !GetBit(right_matched_bits_, 0)) {
          RETURN_IF_FAIL(EmitSingleUnmatchedRightTile(
              *cross_ctx_, scalar_state_->probe_right_row,
              scalar_state_->probe_right_pos, arena, out));
          return true;
        }
        return false;
      }
      if (left_tile.ColumnCount() != cross_ctx_->left_width) {
        return InvalidArg("cross join probe left tile width mismatch");
      }
      if (has_right && scalar_state_->right_plan == nullptr) {
        EnsureScalarPlan(&scalar_state_->right_plan, *cross_ctx_,
                         /*scalar_is_left=*/false,
                         scalar_state_->probe_right_row);
      }
      bool any_match = false;
      ASSIGN_OR_RETURN(
          bool, produced,
          ApplyScalarJoinToTile(
              ctx, *cross_ctx_, std::move(left_tile), /*scalar_is_left=*/false,
              has_right, scalar_state_->probe_right_row,
              scalar_state_->probe_right_pos, scalar_state_->right_plan.get(),
              &scalar_state_->serial_scratch, scalar_state_->jit_threshold,
              scalar_state_->jit_early_threshold, arena, out, &any_match));
      if (any_match && IsRightOuter(skind)) {
        SetBit(&right_matched_bits_, 0);
      }
      if (produced) {
        return true;
      }
    }
  }
  OutTileBuilder out_b(pending_out_, arena, cross_ctx_->output_schema,
                       max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  const JoinKind kind = cross_ctx_->kind;
  const bool left_outer = kind == JoinKind::kLeftOuter ||
                          kind == JoinKind::kFullOuter ||
                          kind == JoinKind::kSingle;
  const bool right_outer = IsRightOuter(kind);
  const bool semi = kind == JoinKind::kSemi;
  const bool anti = kind == JoinKind::kAnti;
  auto release_left = [&]() {
    left_block_.clear();
    ReleaseCacheBytes(grant_cache_, left_block_charged_bytes_);
  };
  auto finish_block = [&]() {
    scanning_right_ = right_pass_at_start_ = false;
    ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
    if (left_outer || semi || anti) {
      flushing_left_unmatched_ = true;
      left_flush_idx_ = 0;
    } else {
      release_left();
    }
  };
  BatchExpression::RowEvaluator evaluator(cross_ctx_->pair_predicate.get());
  auto handle_pair = [&](LeftEntry& le, const Row& rr,
                         uint64_t gidx) -> Status {
    ASSIGN_OR_RETURN(bool, ok, cross_ctx_->PairPasses(le.row, rr, evaluator));
    if (!ok) {
      return Status::kSuccess;
    }
    if (kind == JoinKind::kSingle && ++le.matches > 1) {
      return InvalidArg("single join matched more than one row");
    }
    le.matched = true;
    if (right_outer) {
      SetBit(&right_matched_bits_, gidx);
    }
    if (!semi && !anti) {
      RETURN_IF_FAIL(out_b.AppendCombined(le.row, rr, le.pos));
    }
    return Status::kSuccess;
  };
  while (out_b.Size() < out_b.Cap()) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (flushing_right_unmatched_) {
      bool done = false;
      ASSIGN_OR_RETURN(
          bool, yielded,
          DrainUnmatchedRightStore(
              ctx, *cross_ctx_->right_store, &cur_right_arena_,
              &cur_right_tile_, &cur_right_row_idx_, &right_flush_global_idx_,
              right_matched_bits_, cross_ctx_->left_width, &out_b, &done,
              [](const TileView& t, uint32_t r) { return t.PositionAt(r); },
              true));
      if (!yielded && done) {
        flushing_right_unmatched_ = false;
        right_outer_done_ = true;
        break;
      }
      continue;
    }
    if (flushing_left_unmatched_) {
      while (out_b.Size() < out_b.Cap() &&
             left_flush_idx_ < left_block_.size()) {
        const LeftEntry& le = left_block_[left_flush_idx_++];
        if (!le.matched) {
          RETURN_IF_FAIL(EmitUnmatchedLeft(kind, &out_b, le.row, le.pos,
                                           cross_ctx_->right_width, le.pos));
        } else if (semi) {
          RETURN_IF_FAIL(out_b.Append(le.row, le.pos));
        }
      }
      if (left_flush_idx_ >= left_block_.size()) {
        flushing_left_unmatched_ = false;
        release_left();
      }
      continue;
    }
    if (scanning_right_) {
      size_t evals = 1;
      while (out_b.Size() < out_b.Cap()) {
        RETURN_IF_FAIL(PollCancel(ctx, evals, 1023U));
        if (right_cached_) {
          if (left_scan_idx_ >= left_block_.size()) {
            finish_block();
            break;
          }
          if (!right_pass_at_start_) {
            right_cache_chunk_idx_ = cur_right_row_idx_ = 0;
            cur_right_global_idx_ = 0;
            right_pass_at_start_ = true;
          }
          while (right_cache_chunk_idx_ < right_cache_.size() &&
                 cur_right_row_idx_ >=
                     right_cache_[right_cache_chunk_idx_].Size()) {
            ++right_cache_chunk_idx_;
            cur_right_row_idx_ = 0;
          }
          if (right_cache_chunk_idx_ >= right_cache_.size() ||
              ((semi || anti) && left_block_[left_scan_idx_].matched)) {
            ++left_scan_idx_;
            right_pass_at_start_ = false;
            continue;
          }
          const Row rr = right_cache_[right_cache_chunk_idx_].RowAt(
              static_cast<uint32_t>(cur_right_row_idx_++));
          RETURN_IF_FAIL(handle_pair(left_block_[left_scan_idx_], rr,
                                     cur_right_global_idx_++));
        } else {
          // Block Nested Loop (`OOC-14`): scan spilled right once per block.
          if (!right_pass_at_start_ || left_scan_idx_ >= left_block_.size()) {
            if (right_pass_at_start_) {
              cur_right_global_idx_ += cur_right_tile_.Size();
            }
            ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
            cur_right_row_idx_ = left_scan_idx_ = 0;
            ASSIGN_OR_RETURN(bool, got,
                             cross_ctx_->right_store->NextTile(
                                 cur_right_arena_, &cur_right_tile_));
            if (!got || cur_right_tile_.Empty()) {
              finish_block();
              break;
            }
            right_pass_at_start_ = true;
          }
          LeftEntry& le = left_block_[left_scan_idx_];
          if (((semi || anti) && le.matched) ||
              cur_right_row_idx_ >= cur_right_tile_.Size()) {
            ++left_scan_idx_;
            cur_right_row_idx_ = 0;
            continue;
          }
          const uint64_t gidx = cur_right_global_idx_ + cur_right_row_idx_;
          RETURN_IF_FAIL(
              handle_pair(le,
                          cur_right_tile_.RowAt(
                              static_cast<uint32_t>(cur_right_row_idx_++)),
                          gidx));
        }
      }
      continue;
    }
    RETURN_IF_FAIL(FillNextLeftBlock(ctx));
    if (left_block_.empty()) {
      if (right_outer && !right_outer_done_ &&
          !cross_ctx_->right_store->Empty()) {
        RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
        ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
        cur_right_row_idx_ = 0;
        right_flush_global_idx_ = 0;
        flushing_right_unmatched_ = true;
        continue;
      }
      ResetWireTile(ctx, cur_right_arena_, cur_right_tile_, /*release=*/true);
      break;
    }
    if (cross_ctx_->right_store->Empty()) {
      if (left_outer || anti) {
        flushing_left_unmatched_ = true;
        left_flush_idx_ = 0;
        continue;
      }
      release_left();
      ResetWireTile(ctx, cur_right_arena_, cur_right_tile_, /*release=*/true);
      break;
    }
    if (!right_cached_) {
      RETURN_IF_FAIL(cross_ctx_->right_store->ResetCursor());
      ++spilled_right_resets_;
    }
    ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
    cur_right_row_idx_ = left_scan_idx_ = 0;
    cur_right_global_idx_ = 0;
    right_pass_at_start_ = false;
    scanning_right_ = true;
  }
  return out_b.Finish(out);
}

std::string OocCrossJoinProbeSource::Describe() const {
  return IsPlainCrossJoin(*cross_ctx_) ? "CrossJoin" : "BatchNestedLoopJoin";
}

void OocCrossJoinProbeSource::DumpExplain(std::ostream& out, int indent) const {
  DumpCrossHeader(out, indent, *cross_ctx_);
  DumpStreamChain(out, indent + 2, true, left_.source, left_.operators);
  DumpExplainRefs(out, indent + 2, cross_ctx_->right_source_explain_ref,
                  cross_ctx_->right_ops_explain_refs);
}

// --- 3b. OocLazyCrossJoinSource ---

OocLazyCrossJoinSource::OocLazyCrossJoinSource(
    std::shared_ptr<OocCrossJoinContext> cross_ctx,
    OocSetOpInputStream left_stream, OocSetOpInputStream right_stream)
    : cross_ctx_(std::move(cross_ctx)),
      left_(std::move(left_stream)),
      right_(std::move(right_stream)) {}

OocLazyCrossJoinSource::~OocLazyCrossJoinSource() {
  for (size_t w = 0; w < parallel_workers_.size(); ++w) {
    ReleaseParallelWorker(w);
  }
  parallel_workers_.clear();
  scalar_state_.reset();
  right_cache_.reset();
  single_right_row_ = Row();
  ReleaseCacheBytes(single_grant_cache_, single_right_bytes_);
  ReleaseCache(single_grant_cache_, true);
  single_grant_guard_.reset();
}

void OocLazyCrossJoinSource::ResetState(PipelineContext* ctx) {
  for (size_t w = 0; w < parallel_workers_.size(); ++w) {
    ReleaseParallelWorker(w);
  }
  parallel_workers_.clear();
  parallel_serial_fallback_ = false;
  parallel_left_single_ = false;
  budget_bytes_ = JoinBudget(ctx);
  const bool use_single_broadcast =
      cross_ctx_ != nullptr && !AlwaysSpill() &&
      !IsRightOuter(cross_ctx_->kind) &&
      CanUseScalarFastPath(*cross_ctx_, /*scalar_is_left=*/false);
  serial_single_broadcast_ = use_single_broadcast;
  if (use_single_broadcast) {
    try {
      scalar_state_ = std::make_unique<OocScalarCrossState>();
      const bool disabled = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
      scalar_state_->jit_threshold =
          disabled ? SIZE_MAX : JitDefaultThresholdRows();
      scalar_state_->jit_early_threshold =
          disabled ? SIZE_MAX : JitEarlyPromotionRows();
    } catch (const std::bad_alloc&) {
      serial_single_broadcast_ = false;
      scalar_state_.reset();
    }
  } else {
    scalar_state_.reset();
  }
  single_right_row_ = Row();
  ReleaseCacheBytes(single_grant_cache_, single_right_bytes_);
  if (serial_single_broadcast_) {
    ResetGrantCache(ctx, single_grant_guard_, single_grant_cache_,
                    ComputeOocGrantRefillBytes(budget_bytes_));
  } else {
    ReleaseCache(single_grant_cache_, true);
    single_grant_guard_.reset();
  }
  right_cache_ =
      MakeAppendStore(ctx, budget_bytes_ / 2, !serial_single_broadcast_);
  left_eof_ = has_cur_left_ = cur_left_matched_ = cur_left_unknown_ =
      right_opened_ = right_stream_eof_ = right_cursor_needs_reseek_ = false;
  in_left_idx_ = cur_left_matches_ = cur_right_idx_ = 0;
  cur_right_gidx_ = 0;
  ResetWireTile(ctx, in_left_arena_, in_left_tile_, /*release=*/true);
  ResetWireTile(ctx, cur_right_arena_, cur_right_tile_, /*release=*/true);
  pending_out_.Release();
  cur_left_row_ = Row();
  cur_left_pos_ = RowPosition();
  right_phase_ = RightScanPhase::kIdle;
  parallel_left_single_ = false;
  single_broadcast_state_.store(SingleBroadcastState::kUnchecked,
                                std::memory_order_relaxed);
  single_broadcast_error_ = Status::kSuccess;
  single_right_rows_ = 0;
  left_prefetch_.clear();
  left_prefetch_idx_ = 0;
  parallel_left_tile_.Reset();
  residual_jit_batches_.store(0, std::memory_order_relaxed);
  parallel_workers_.clear();
  parallel_serial_fallback_ = false;
}

bool OocLazyCrossJoinSource::CanParallelLeftSingle() const noexcept {
  struct LazyVisitor {
    bool operator()(const OocLazyCrossJoinSource* l, size_t d) const noexcept {
      return SourceReachesUnboundOnDemand(l->left_.source.get(), *this, d) ||
             SourceReachesUnboundOnDemand(l->right_.source.get(), *this, d);
    }
  };
  if (cross_ctx_ == nullptr || AlwaysSpill() ||
      IsRightOuter(cross_ctx_->kind) ||
      !CanUseScalarFastPath(*cross_ctx_, /*scalar_is_left=*/false) ||
      left_.source == nullptr || right_.source == nullptr ||
      !left_.source->SupportsParallelPull() ||
      SourceReachesUnboundOnDemand(left_.source.get(), LazyVisitor{}) ||
      SourceReachesUnboundOnDemand(right_.source.get(), LazyVisitor{})) {
    return false;
  }
  if (!IsConstantPredicate(cross_ctx_->residual) && !StageEvalEnabled()) {
    return false;
  }
  return std::ranges::all_of(left_.operators, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe();
  });
}

Status OocLazyCrossJoinSource::EnsureSingleBroadcastRight(
    PipelineContext* ctx) {
  auto state = single_broadcast_state_.load(std::memory_order_acquire);
  if (state == SingleBroadcastState::kReady) {
    return Status::kSuccess;
  }
  if (state == SingleBroadcastState::kError) {
    return single_broadcast_error_;
  }
  std::unique_lock lk(single_broadcast_mu_);
  state = single_broadcast_state_.load(std::memory_order_relaxed);
  if (state == SingleBroadcastState::kReady) {
    return Status::kSuccess;
  }
  if (state == SingleBroadcastState::kError) {
    return single_broadcast_error_;
  }
  const bool strict_single = cross_ctx_->kind == JoinKind::kSingle &&
                             IsConstantTruthyPredicate(cross_ctx_->residual);
  auto fail = [&](Status st) -> Status {
    single_broadcast_error_ = st;
    if (scalar_state_ != nullptr) {
      scalar_state_->right_state.store(OocScalarCrossState::kStateError,
                                       std::memory_order_release);
    }
    single_broadcast_state_.store(SingleBroadcastState::kError,
                                  std::memory_order_release);
    return st;
  };
  auto run_serial_single = [&]() -> Status {
    TileArena pull_arena = MakePipelineWireArena();
    TileView tile;
    uint8_t seen = 0;
    Row captured;
    size_t captured_bytes = 0;
    std::vector<TileView> pulled_tiles;
    auto release_locals = [&]() {
      pulled_tiles.clear();
      captured = Row();
      ResetWireTile(ctx, pull_arena, tile, /*release=*/true);
      ReleaseCacheBytes(single_grant_cache_, captured_bytes);
    };
    ScopeExit cleanup([&]() { release_locals(); });
    auto fail_serial = [&](Status st) -> Status {
      release_locals();
      if (st.GetCode() == StatusCode::kMemoryLimitExceeded &&
          right_.source != nullptr && right_.source->CanReset() &&
          (right_cache_ == nullptr || right_cache_->Empty())) {
        if (scalar_state_ != nullptr) {
          scalar_state_->force_serial_right = true;
        }
        if (single_grant_cache_.has_value()) {
          single_grant_cache_->FlushUnusedCache();
        }
        const Status rst = right_.source->Reset(ctx);
        right_opened_ = false;
        right_stream_eof_ = false;
        if (!rst.ok()) {
          return fail(rst);
        }
        return st;
      }
      return fail(st);
    };
    if (const Status open_st = EnsureRightOpened(ctx); !open_st.ok()) {
      return fail_serial(open_st);
    }
    auto handoff_multi_row = [&](const TileView& cur_tile) -> Status {
      for (const TileView& pt : pulled_tiles) {
        if (const Status ast = right_cache_->AppendTile(pt); !ast.ok()) {
          return fail_serial(ast);
        }
      }
      if (!cur_tile.Empty()) {
        if (const Status ast = right_cache_->AppendTile(cur_tile); !ast.ok()) {
          return fail_serial(ast);
        }
      }
      single_right_rows_ = 2;
      if (scalar_state_ != nullptr) {
        scalar_state_->right_state.store(OocScalarCrossState::kStateMultiRow,
                                         std::memory_order_release);
      }
      single_broadcast_state_.store(SingleBroadcastState::kReady,
                                    std::memory_order_release);
      return Status::kSuccess;
    };
    while (!right_stream_eof_) {
      if (const Status cancel_st = CheckOocCancel(ctx); !cancel_st.ok()) {
        return fail_serial(cancel_st);
      }
      ResetWireTile(ctx, pull_arena, tile);
      const StatusOr<bool> got_or = PullStreamTile(
          ctx, right_.source.get(), right_.operators, pull_arena, &tile,
          /*max_rows=*/2, &right_stream_eof_);
      if (!got_or.HasValue()) {
        return fail_serial(got_or.GetStatus());
      }
      if (!got_or.Value() || tile.Empty()) {
        continue;
      }
      const size_t sz = tile.Size();
      if (sz > static_cast<size_t>(1 - seen)) {
        if (strict_single) {
          return fail(InvalidArg("single join matched more than one row"));
        }
        return handoff_multi_row(tile);
      }
      if (const Status row_st = RunAllocSafe(
              [&]() -> Status {
                captured = tile.RowAt(0);
                return Status::kSuccess;
              },
              "cross join single row allocation failed");
          !row_st.ok()) {
        return fail_serial(row_st);
      }
      const size_t row_bytes = EstimateRowMemoryBytes(captured);
      if (single_grant_cache_.has_value() &&
          !single_grant_cache_->Reserve(row_bytes)) {
        if (strict_single) {
          return fail_serial(
              StatusError(StatusCode::kMemoryLimitExceeded,
                          "cross join single row exceeds operator grant"));
        }
        return handoff_multi_row(tile);
      }
      if (!strict_single && !right_stream_eof_) {
        TileView pinned_first;
        const Status cst = CloneTileToPinned(tile, &pinned_first);
        if (!cst.ok()) {
          return fail_serial(cst);
        }
        const Status push_st = RunAllocSafe(
            [&]() -> Status {
              pulled_tiles.push_back(std::move(pinned_first));
              return Status::kSuccess;
            },
            "cross join right tile buffer allocation failed");
        if (!push_st.ok()) {
          return fail_serial(push_st);
        }
      }
      captured_bytes = row_bytes;
      seen = 1;
    }
    single_right_rows_ = seen;
    single_right_row_ = std::move(captured);
    single_right_bytes_ = captured_bytes;
    captured_bytes = 0;
    if (scalar_state_ != nullptr) {
      scalar_state_->right_state.store(OocScalarCrossState::kStateReady,
                                       std::memory_order_release);
    }
    single_broadcast_state_.store(SingleBroadcastState::kReady,
                                  std::memory_order_release);
    return Status::kSuccess;
  };
  if (scalar_state_ != nullptr && strict_single) {
    if (scalar_state_->parallel_probe == nullptr &&
        !scalar_state_->force_serial_right && !right_opened_ &&
        ctx != nullptr && ctx->permitted_dop > 1 && right_.source != nullptr &&
        right_.source->SupportsParallelPull() &&
        std::ranges::all_of(right_.operators, [](const auto& op) {
          return op != nullptr && op->IsParallelSafe() &&
                 !op->MaxInputDemand().has_value();
        })) {
      constexpr size_t kMinRowsPerRightWorker = 1024;
      const auto est = right_.source->EstimatedRowCount();
      if (!est.has_value() || *est > kMinRowsPerRightWorker) {
        size_t limit = std::min(ctx->permitted_dop,
                                ParallelWorkerCount(ctx->permitted_dop));
        if (parallel_left_single_) {
          limit =
              std::min(limit, std::max<size_t>(1, parallel_workers_.size()));
        }
        if (est.has_value() && *est > 0) {
          const uint64_t row_workers = *est / kMinRowsPerRightWorker +
                                       (*est % kMinRowsPerRightWorker != 0);
          limit = static_cast<size_t>(std::min<uint64_t>(limit, row_workers));
        }
        if (const auto max_w = right_.source->MaxParallelWorkers(ctx);
            max_w.has_value()) {
          limit = std::min(limit, std::max<size_t>(1, *max_w));
        }
        size_t right_dop = 1;
        if (limit > 1) {
          constexpr size_t kMinRightWorkerBytes = size_t{64} << 10;
          size_t budget = ctx->OperatorBudgetBytes();
          if (const size_t granted = ctx->grant.GrantedBytes(); granted > 0) {
            const size_t used = ctx->grant.UsedBytes();
            const size_t headroom = granted > used ? (granted - used) : 0;
            budget = std::min(budget, headroom);
          }
          if (ctx->grant.Unlimited()) {
            right_dop = limit;
          } else if (budget > 0) {
            const size_t eff = QueryMemoryGrant::ComputeEffectiveDop(
                limit, budget, kMinRightWorkerBytes);
            right_dop = std::min(limit, std::max<size_t>(1, eff));
          }
        }
        if (right_dop > 1) {
          std::shared_ptr<OocScalarCrossState::ParallelSingleProbe> probe;
          bool called_open_parallel = false;
          bool opened_parallel = false;
          bool init_committed = false;
          ScopeExit release_on_fail([&]() {
            if (init_committed) return;
            probe.reset();
            if (opened_parallel) {
              for (size_t s = 0; s < right_dop; ++s) {
                right_.source->ReleaseParallelWorker(s);
              }
            }
          });
          const Status init_st = RunExceptionSafe(
              [&]() -> Status {
                probe = std::make_shared<
                    OocScalarCrossState::ParallelSingleProbe>();
                probe->slot_count = right_dop;
                probe->worker_ops.resize(right_dop);
                for (size_t w = 0; w < right_dop; ++w) {
                  probe->worker_ops[w].reserve(right_.operators.size());
                }
                called_open_parallel = true;
                right_opened_ = true;
                RETURN_IF_FAIL(right_.source->OpenParallel(ctx, right_dop));
                opened_parallel = true;
                for (const auto& op : right_.operators) {
                  bool opened_shared = false;
                  for (size_t w = 0; w < right_dop; ++w) {
                    if (auto cloned = op->CloneForWorker(); cloned != nullptr) {
                      std::shared_ptr<PipelineOperator> sc(std::move(cloned));
                      RETURN_IF_FAIL(sc->Open(ctx));
                      probe->worker_ops[w].push_back(std::move(sc));
                    } else {
                      if (!opened_shared) {
                        RETURN_IF_FAIL(op->Open(ctx));
                        opened_shared = true;
                      }
                      probe->worker_ops[w].push_back(op);
                    }
                  }
                }
                probe->initialized = true;
                return Status::kSuccess;
              },
              "cross join parallel scalar right open failed unexpectedly");
          if (!init_st.ok()) {
            probe.reset();
            if (opened_parallel) {
              for (size_t s = 0; s < right_dop; ++s) {
                right_.source->ReleaseParallelWorker(s);
              }
              opened_parallel = false;
            }
            if (init_st.GetCode() == StatusCode::kMemoryLimitExceeded &&
                (!called_open_parallel || right_.source->CanReset())) {
              scalar_state_->force_serial_right = true;
              if (single_grant_cache_.has_value()) {
                single_grant_cache_->FlushUnusedCache();
              }
              if (called_open_parallel) {
                const Status rst = right_.source->Reset(ctx);
                right_opened_ = false;
                right_stream_eof_ = false;
                if (!rst.ok()) {
                  return fail(rst);
                }
              }
            } else {
              return fail(init_st);
            }
          } else {
            init_committed = true;
            scalar_state_->parallel_probe = std::move(probe);
          }
        }
      }
    }
    if (scalar_state_->parallel_probe != nullptr &&
        scalar_state_->parallel_probe->initialized) {
      std::shared_ptr<OocScalarCrossState::ParallelSingleProbe> local_probe =
          scalar_state_->parallel_probe;
      OocScalarCrossState::ParallelSingleProbe* probe = local_probe.get();
      auto drain_helper = [&]() {
        TileArena pull_arena = MakePipelineWireArena();
        TileView tile;
        ScopeExit cleanup(
            [&]() { ResetWireTile(ctx, pull_arena, tile, /*release=*/true); });
        while (true) {
          if (probe->stop.load(std::memory_order_acquire)) {
            break;
          }
          const size_t slot =
              probe->next_slot.fetch_add(1, std::memory_order_relaxed);
          if (slot >= probe->slot_count) {
            break;
          }
          bool slot_eof = false;
          ScopeExit rel_slot(
              [&]() { right_.source->ReleaseParallelWorker(slot); });
          while (!slot_eof && !probe->stop.load(std::memory_order_acquire)) {
            if (const Status cancel_st = CheckOocCancel(ctx); !cancel_st.ok()) {
              probe->stop.store(true, std::memory_order_release);
              std::scoped_lock err_lk(single_broadcast_mu_);
              if (probe->error.ok()) probe->error = cancel_st;
              break;
            }
            ResetWireTile(ctx, pull_arena, tile);
            const StatusOr<bool> got_or = PullStreamTile(
                ctx, right_.source.get(), probe->worker_ops[slot], pull_arena,
                &tile, kDefaultVectorSize, &slot_eof, slot);
            if (!got_or.HasValue()) {
              probe->stop.store(true, std::memory_order_release);
              std::scoped_lock err_lk(single_broadcast_mu_);
              if (probe->error.ok()) probe->error = got_or.GetStatus();
              break;
            }
            if (!got_or.Value() || tile.Empty()) {
              continue;
            }
            if (tile.Size() > 1) {
              probe->stop.store(true, std::memory_order_release);
              std::scoped_lock err_lk(single_broadcast_mu_);
              if (probe->error.ok()) {
                probe->error =
                    InvalidArg("single join matched more than one row");
              }
              break;
            }
            Row row_copy;
            const Status row_st = RunAllocSafe(
                [&]() -> Status {
                  row_copy = tile.RowAt(0);
                  return Status::kSuccess;
                },
                "cross join single row allocation failed");
            if (!row_st.ok()) {
              probe->stop.store(true, std::memory_order_release);
              std::scoped_lock err_lk(single_broadcast_mu_);
              if (probe->error.ok()) probe->error = row_st;
              break;
            }
            const size_t row_bytes = EstimateRowMemoryBytes(row_copy);
            std::scoped_lock row_lk(single_broadcast_mu_);
            if (probe->stop.load(std::memory_order_relaxed)) {
              break;
            }
            if (probe->seen >= 1) {
              probe->stop.store(true, std::memory_order_release);
              if (probe->error.ok()) {
                probe->error =
                    InvalidArg("single join matched more than one row");
              }
              break;
            }
            if (single_grant_cache_.has_value() &&
                !single_grant_cache_->Reserve(row_bytes)) {
              probe->stop.store(true, std::memory_order_release);
              if (probe->error.ok()) {
                probe->error =
                    StatusError(StatusCode::kMemoryLimitExceeded,
                                "cross join single row exceeds operator grant");
              }
              break;
            }
            probe->captured = std::move(row_copy);
            probe->captured_bytes = row_bytes;
            probe->seen = 1;
          }
        }
      };
      const bool join_drain =
          !probe->stop.load(std::memory_order_acquire) &&
          probe->next_slot.load(std::memory_order_relaxed) < probe->slot_count;
      if (join_drain) {
        ++probe->active_helpers;
        lk.unlock();
        if (parallel_left_single_) {
          const Status hst = RunExceptionSafe(
              [&]() {
                drain_helper();
                return Status::kSuccess;
              },
              "cross join parallel scalar right failed unexpectedly");
          lk.lock();
          if (!hst.ok()) {
            probe->stop.store(true, std::memory_order_release);
            if (probe->error.ok()) probe->error = hst;
          }
        } else {
          const auto deadline = Transaction::ThreadStatementDeadlineNs();
          const Status run_st =
              RunParallelTasks(probe->slot_count, [&](size_t) {
                Transaction::ScopedThreadStatementDeadline deadline_guard(
                    deadline);
                ScopedStatementAsyncTierSubmits submits_guard(
                    &ctx->async_tier_submits);
                jit_detail::ScopedThreadJitCompileSink jit_guard(
                    &ctx->jit_compile_ns, &ctx->jit_compiles);
                OocQueryScope scope(&ctx->ooc_metrics, &ctx->grant);
                const Status hst = RunExceptionSafe(
                    [&]() {
                      drain_helper();
                      return Status::kSuccess;
                    },
                    "cross join parallel scalar right failed unexpectedly");
                if (!hst.ok()) {
                  probe->stop.store(true, std::memory_order_release);
                  std::scoped_lock err_lk(single_broadcast_mu_);
                  if (probe->error.ok()) probe->error = hst;
                }
              });
          lk.lock();
          if (!run_st.ok() && probe->error.ok()) {
            probe->error = run_st;
          }
        }
        --probe->active_helpers;
      }
      if (probe->active_helpers == 0 && !probe->finished) {
        const size_t claimed = probe->next_slot.load(std::memory_order_relaxed);
        for (size_t s = claimed; s < probe->slot_count; ++s) {
          right_.source->ReleaseParallelWorker(s);
        }
        probe->worker_ops.clear();
        scalar_state_->parallel_probe.reset();
        if (!probe->error.ok()) {
          probe->captured = Row();
          ReleaseCacheBytes(single_grant_cache_, probe->captured_bytes);
          if (single_grant_cache_.has_value()) {
            single_grant_cache_->FlushUnusedCache();
          }
          const Status err = probe->error;
          if (err.GetCode() == StatusCode::kMemoryLimitExceeded &&
              right_.source->CanReset()) {
            scalar_state_->force_serial_right = true;
            const Status rst = right_.source->Reset(ctx);
            right_opened_ = false;
            right_stream_eof_ = false;
            if (!rst.ok()) {
              probe->final_status = fail(rst);
            } else {
              probe->final_status = run_serial_single();
            }
          } else {
            probe->final_status = fail(err);
          }
        } else {
          right_stream_eof_ = true;
          right_.source->MarkObservedComplete();
          for (const auto& op : right_.operators) {
            if (op != nullptr) op->MarkObservedComplete();
          }
          single_right_rows_ = probe->seen;
          single_right_row_ = std::move(probe->captured);
          single_right_bytes_ = probe->captured_bytes;
          probe->captured_bytes = 0;
          scalar_state_->right_state.store(OocScalarCrossState::kStateReady,
                                           std::memory_order_release);
          single_broadcast_state_.store(SingleBroadcastState::kReady,
                                        std::memory_order_release);
          probe->final_status = Status::kSuccess;
        }
        probe->finished = true;
        probe->cv.notify_all();
      } else {
        probe->cv.wait(lk, [&]() { return probe->finished; });
      }
      const auto cur_st =
          single_broadcast_state_.load(std::memory_order_relaxed);
      if (cur_st == SingleBroadcastState::kReady) {
        return Status::kSuccess;
      }
      if (cur_st == SingleBroadcastState::kError) {
        return single_broadcast_error_;
      }
      return probe->final_status;
    }
  }
  return run_serial_single();
}

Status OocLazyCrossJoinSource::Open(PipelineContext* ctx) {
  ResetState(ctx);
  return OpenStream(ctx, left_);
}

bool OocLazyCrossJoinSource::SupportsParallelPull() const noexcept {
  struct LazyVisitor {
    bool operator()(const OocLazyCrossJoinSource* l, size_t d) const noexcept {
      return SourceReachesUnboundOnDemand(l->left_.source.get(), *this, d) ||
             SourceReachesUnboundOnDemand(l->right_.source.get(), *this, d);
    }
  };
  if (SourceReachesUnboundOnDemand(left_.source.get(), LazyVisitor{}) ||
      SourceReachesUnboundOnDemand(right_.source.get(), LazyVisitor{})) {
    return false;
  }
  if (CanParallelLeftSingle()) {
    return true;
  }
  if (cross_ctx_ == nullptr || cross_ctx_->kind != JoinKind::kInner ||
      (cross_ctx_->residual != nullptr &&
       (!StageEvalEnabled() ||
        relational_detail::ContainsQuery(cross_ctx_->residual))) ||
      AlwaysSpill() || left_.source == nullptr || right_.source == nullptr ||
      !right_.source->SupportsParallelPull()) {
    return false;
  }
  return std::ranges::all_of(right_.operators, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe();
  });
}

std::optional<size_t> OocLazyCrossJoinSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  struct LazyVisitor {
    bool operator()(const OocLazyCrossJoinSource* l, size_t d) const noexcept {
      return SourceReachesUnboundOnDemand(l->left_.source.get(), *this, d) ||
             SourceReachesUnboundOnDemand(l->right_.source.get(), *this, d);
    }
  };
  if (SourceReachesUnboundOnDemand(left_.source.get(), LazyVisitor{}) ||
      SourceReachesUnboundOnDemand(right_.source.get(), LazyVisitor{})) {
    return size_t{1};
  }
  if (CanParallelLeftSingle() && left_.source != nullptr) {
    if (cross_ctx_->kind != JoinKind::kInner) {
      return left_.source->MaxParallelWorkers(ctx);
    }
    const bool right_par =
        right_.source != nullptr && right_.source->SupportsParallelPull() &&
        std::ranges::all_of(right_.operators, [](const auto& op) {
          return op != nullptr && op->IsParallelSafe();
        });
    const auto le = left_.source->EstimatedRowCount();
    const auto re = right_.source != nullptr
                        ? right_.source->EstimatedRowCount()
                        : std::nullopt;
    if (!right_par ||
        (le.has_value() && *le > 16 && (!re.has_value() || *re <= 1))) {
      return left_.source->MaxParallelWorkers(ctx);
    }
  }
  return std::nullopt;
}

Status OocLazyCrossJoinSource::OpenParallel(PipelineContext* ctx,
                                            size_t worker_count) {
  const bool left_par = CanParallelLeftSingle();
  bool prefer_parallel_left = false;
  if (left_par) {
    if (cross_ctx_->kind != JoinKind::kInner) {
      prefer_parallel_left = true;
    } else {
      const bool right_par =
          right_.source != nullptr && right_.source->SupportsParallelPull() &&
          std::ranges::all_of(right_.operators, [](const auto& op) {
            return op != nullptr && op->IsParallelSafe();
          });
      const auto le = left_.source->EstimatedRowCount();
      const auto re = right_.source->EstimatedRowCount();
      prefer_parallel_left = !right_par || (le.has_value() && *le > 16 &&
                                            (!re.has_value() || *re <= 1));
    }
  }
  if (prefer_parallel_left) {
    return RunExceptionSafe(
        [&]() -> Status {
          ResetState(ctx);
          if (!serial_single_broadcast_ || scalar_state_ == nullptr) {
            parallel_serial_fallback_ = true;
            return OpenStream(ctx, left_);
          }
          parallel_left_single_ = true;
          const size_t nworkers = std::max<size_t>(1, worker_count);
          bool left_opened_parallel = false;
          bool committed = false;
          ScopeExit rollback([&]() {
            if (committed) return;
            parallel_workers_.clear();
            if (scalar_state_ != nullptr) {
              scalar_state_->worker_scratch.clear();
            }
            if (left_opened_parallel && left_.source != nullptr) {
              for (size_t w = 0; w < nworkers; ++w) {
                left_.source->ReleaseParallelWorker(w);
              }
            }
          });
          parallel_workers_.reserve(nworkers);
          scalar_state_->worker_scratch.reserve(nworkers);
          for (size_t w = 0; w < nworkers; ++w) {
            parallel_workers_.push_back(
                std::make_unique<ParallelRightWorker>());
            scalar_state_->worker_scratch.push_back(
                std::make_unique<ScalarWorkerScratch>());
          }
          RETURN_IF_FAIL(left_.source->OpenParallel(ctx, nworkers));
          left_opened_parallel = true;
          for (const auto& op : left_.operators) {
            bool opened_shared = false;
            for (size_t w = 0; w < nworkers; ++w) {
              if (auto cloned = op->CloneForWorker(); cloned != nullptr) {
                std::shared_ptr<PipelineOperator> sc(std::move(cloned));
                RETURN_IF_FAIL(sc->Open(ctx));
                parallel_workers_[w]->ops.push_back(std::move(sc));
              } else {
                if (!opened_shared) {
                  RETURN_IF_FAIL(op->Open(ctx));
                  opened_shared = true;
                }
                parallel_workers_[w]->ops.push_back(op);
              }
            }
          }
          committed = true;
          return Status::kSuccess;
        },
        "lazy cross join scalar-right open parallel failed unexpectedly");
  }
  if (!SupportsParallelPull()) {
    RETURN_IF_FAIL(Open(ctx));
    parallel_serial_fallback_ = true;
    return Status::kSuccess;
  }
  return RunExceptionSafe(
      [&]() -> Status {
        RETURN_IF_FAIL(Open(ctx));
        constexpr size_t kMaxBroadcastLeftRows = 16;
        size_t total_left_rows = 0;
        bool left_done = false;
        TileArena pull_arena = MakePipelineWireArena();
        TileView tile;
        while (!left_done && total_left_rows <= kMaxBroadcastLeftRows) {
          ResetWireTile(ctx, pull_arena, tile);
          ASSIGN_OR_RETURN(bool, got,
                           PullStreamTile(ctx, left_.source.get(),
                                          left_.operators, pull_arena, &tile,
                                          kDefaultVectorSize, &left_done));
          if (!got || tile.Empty()) {
            break;
          }
          TileView pinned;
          RETURN_IF_FAIL(CloneTileToPinned(tile, &pinned));
          total_left_rows += pinned.Size();
          left_prefetch_.push_back(std::move(pinned));
        }
        ResetWireTile(ctx, pull_arena, tile, /*release=*/true);
        if (!left_done || total_left_rows > kMaxBroadcastLeftRows) {
          // Left side is larger than broadcast threshold: fall back to serial
          // lazy cross-join replaying the already-prefetched left tiles.
          left_eof_ = left_done;
          parallel_serial_fallback_ = true;
          return Status::kSuccess;
        }
        parallel_left_tile_.Reset();
        const auto& residual = cross_ctx_->pair_predicate;
        bool use_left_scalar_plan = false;
        if (total_left_rows == 1 && scalar_state_ != nullptr &&
            CanUseScalarFastPath(*cross_ctx_, /*scalar_is_left=*/true)) {
          Row left0;
          RowPosition left0_pos;
          for (const TileView& lt : left_prefetch_) {
            if (lt.Size() > 0) {
              left0 = lt.RowAt(0);
              left0_pos = lt.PositionAt(0);
              break;
            }
          }
          EnsureScalarPlan(&scalar_state_->left_row_plan, *cross_ctx_,
                           /*scalar_is_left=*/true, left0);
          if (scalar_state_->left_row_plan != nullptr &&
              scalar_state_->left_row_plan->kind !=
                  ScalarPredKind::kAstFallback) {
            scalar_state_->probe_right_row = std::move(left0);
            scalar_state_->probe_right_pos = left0_pos;
            use_left_scalar_plan = true;
          } else {
            scalar_state_->left_row_plan.reset();
          }
        }
        if (cross_ctx_->residual && !residual && !use_left_scalar_plan) {
          left_eof_ = left_done;
          parallel_serial_fallback_ = true;
          return Status::kSuccess;
        }
        if (left_prefetch_.size() == 1) {
          parallel_left_tile_ = std::move(left_prefetch_[0]);
        } else if (total_left_rows > 0) {
          TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted);
          TileBuilder builder;
          ScopeExit abort_b([&]() { builder.Abort(); });
          const bool keep_pos = std::ranges::any_of(
              left_prefetch_,
              [](const TileView& t) { return t.HasPositions(); });
          builder.ResetFromColumns(owned, left_prefetch_.front().Columns(),
                                   static_cast<uint32_t>(total_left_rows),
                                   keep_pos, /*exact_capacity=*/true);
          for (const TileView& lt : left_prefetch_) {
            for (uint32_t r = 0; r < lt.Size(); ++r) {
              RETURN_IF_FAIL(builder.AppendRow(lt.RowAt(r), lt.PositionAt(r)));
            }
          }
          RETURN_IF_FAIL(builder.Finish(&parallel_left_tile_));
          ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
          if (pin) {
            parallel_left_tile_.AddPin(std::move(pin));
          }
        }
        left_prefetch_.clear();
        left_prefetch_idx_ = 0;
        if (parallel_left_tile_.Empty()) {
          return Status::kSuccess;
        }
        const size_t nworkers = std::max<size_t>(1, worker_count);
        bool right_opened_parallel = false;
        bool committed = false;
        ScopeExit rollback([&]() {
          if (committed) return;
          parallel_workers_.clear();
          if (use_left_scalar_plan && scalar_state_ != nullptr) {
            scalar_state_->worker_scratch.clear();
          }
          if (right_opened_parallel && right_.source != nullptr) {
            for (size_t w = 0; w < nworkers; ++w) {
              right_.source->ReleaseParallelWorker(w);
            }
          }
        });
        parallel_workers_.reserve(nworkers);
        if (use_left_scalar_plan && scalar_state_ != nullptr) {
          scalar_state_->worker_scratch.reserve(nworkers);
        }
        for (size_t w = 0; w < nworkers; ++w) {
          auto worker = std::make_unique<ParallelRightWorker>();
          if (residual && !use_left_scalar_plan) {
            worker->residual = residual->CloneForWorker();
          }
          parallel_workers_.push_back(std::move(worker));
          if (use_left_scalar_plan && scalar_state_ != nullptr) {
            scalar_state_->worker_scratch.push_back(
                std::make_unique<ScalarWorkerScratch>());
          }
        }
        const bool disabled = platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
        residual_threshold_ = disabled ? SIZE_MAX : JitDefaultThresholdRows();
        residual_early_threshold_ =
            disabled ? SIZE_MAX : JitEarlyPromotionRows();
        RETURN_IF_FAIL(right_.source->OpenParallel(ctx, nworkers));
        right_opened_parallel = true;
        for (const auto& op : right_.operators) {
          bool opened_shared = false;
          for (size_t w = 0; w < nworkers; ++w) {
            if (auto cloned = op->CloneForWorker(); cloned != nullptr) {
              std::shared_ptr<PipelineOperator> sc(std::move(cloned));
              RETURN_IF_FAIL(sc->Open(ctx));
              parallel_workers_[w]->ops.push_back(std::move(sc));
            } else {
              if (!opened_shared) {
                RETURN_IF_FAIL(op->Open(ctx));
                opened_shared = true;
              }
              parallel_workers_[w]->ops.push_back(op);
            }
          }
        }
        committed = true;
        return Status::kSuccess;
      },
      "lazy cross join source open parallel failed unexpectedly");
}

void OocLazyCrossJoinSource::ReleaseParallelWorker(size_t worker_id) noexcept {
  if (parallel_serial_fallback_) {
    return;
  }
  std::unique_ptr<ParallelRightWorker> pw;
  std::unique_ptr<ScalarWorkerScratch> ws;
  std::unique_ptr<MultiRowWorkerCursor> mw;
  try {
    std::scoped_lock lk(parallel_fallback_mu_);
    if (worker_id >= parallel_workers_.size() ||
        !parallel_workers_[worker_id]) {
      return;
    }
    pw = std::move(parallel_workers_[worker_id]);
    if (scalar_state_ != nullptr) {
      if (worker_id < scalar_state_->worker_scratch.size()) {
        ws = std::move(scalar_state_->worker_scratch[worker_id]);
      }
      if (worker_id < scalar_state_->multi_workers.size()) {
        mw = std::move(scalar_state_->multi_workers[worker_id]);
      }
    }
  } catch (...) {
    return;
  }
  if (ws != nullptr) {
    ws->ReleaseScratch();
    ws.reset();
  }
  if (mw != nullptr) {
    mw->left_tile.Reset();
    mw->left_arena.ReleaseAll();
    mw->cur_left_row = Row();
    mw->pending_out.Release();
    mw.reset();
  }
  pw->right_tile.Reset();
  pw->right_arena.ReleaseAll();
  std::vector<uint32_t>().swap(pw->left_sel);
  std::vector<uint32_t>().swap(pw->right_sel);
  pw->residual.reset();
  const OpVec& orig_ops =
      parallel_left_single_ ? left_.operators : right_.operators;
  for (size_t i = 0; i < pw->ops.size(); ++i) {
    if (pw->ops[i] != nullptr &&
        (i >= orig_ops.size() || pw->ops[i].get() != orig_ops[i].get())) {
      pw->ops[i]->ReleaseScratch();
    }
  }
  pw->ops.clear();
  pw.reset();
  if (parallel_left_single_) {
    // Only forward to `left_.source`: `right_.source` lifecycle is owned by
    // `EnsureSingleBroadcastRight` and may still be active on sibling lanes.
    if (left_.source != nullptr) {
      left_.source->ReleaseParallelWorker(worker_id);
    }
  } else if (right_.source != nullptr) {
    right_.source->ReleaseParallelWorker(worker_id);
  }
}

StatusOr<bool> OocLazyCrossJoinSource::NextTileParallel(PipelineContext* ctx,
                                                        size_t worker_id,
                                                        TileArena& arena,
                                                        TileView* out,
                                                        size_t max_rows) {
  if (parallel_left_single_) {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (worker_id >= parallel_workers_.size()) {
      return InvalidArg("lazy cross join worker_id out of range");
    }
    if (!parallel_workers_[worker_id] ||
        worker_id >= scalar_state_->worker_scratch.size() ||
        !scalar_state_->worker_scratch[worker_id]) {
      return false;
    }
    ParallelRightWorker& pw = *parallel_workers_[worker_id];
    ScalarWorkerScratch& ws = *scalar_state_->worker_scratch[worker_id];
    auto run_multi = [&]() -> StatusOr<bool> {
      std::scoped_lock lk(parallel_fallback_mu_);
      if (scalar_state_->multi_workers.empty()) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() -> Status {
              scalar_state_->multi_workers.reserve(parallel_workers_.size());
              for (size_t i = 0; i < parallel_workers_.size(); ++i) {
                scalar_state_->multi_workers.push_back(
                    std::make_unique<MultiRowWorkerCursor>());
              }
              return Status::kSuccess;
            },
            "lazy cross join multi-row worker allocation failed"));
      }
      MultiRowWorkerCursor& mw = *scalar_state_->multi_workers[worker_id];
      if (!ws.staged_tile.Empty()) {
        const TileArena::Watermark handoff_mark = arena.Mark();
        TileView staged_slice;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() -> Status {
              staged_slice = ws.staged_tile;
              return Status::kSuccess;
            },
            "lazy cross join multi-row handoff copy failed"));
        if (ws.staged_offset > 0) {
          const Status slice_st = staged_slice.SliceInPlace(
              static_cast<uint32_t>(ws.staged_offset),
              static_cast<uint32_t>(ws.staged_tile.Size() - ws.staged_offset),
              arena);
          if (!slice_st.ok()) {
            arena.Rewind(handoff_mark);
            return slice_st;
          }
        }
        const Status clone_st = CloneTileToPinned(staged_slice, &mw.left_tile);
        arena.Rewind(handoff_mark);
        if (!clone_st.ok()) {
          return clone_st;
        }
        mw.left_idx = 0;
        mw.left_eof = pw.eof;
        ws.ResetStaged(ctx, /*release=*/true);
      }
      auto swap_cursor = [&]() {
        std::swap(in_left_arena_, mw.left_arena);
        std::swap(in_left_tile_, mw.left_tile);
        std::swap(in_left_idx_, mw.left_idx);
        std::swap(left_eof_, mw.left_eof);
        std::swap(has_cur_left_, mw.has_cur_left);
        std::swap(cur_left_row_, mw.cur_left_row);
        std::swap(cur_left_pos_, mw.cur_left_pos);
        std::swap(cur_left_matched_, mw.cur_left_matched);
        std::swap(cur_left_unknown_, mw.cur_left_unknown);
        std::swap(cur_left_matches_, mw.cur_left_matches);
        std::swap(cur_right_gidx_, mw.cur_right_gidx);
        const uint8_t cur_p = static_cast<uint8_t>(right_phase_);
        right_phase_ = static_cast<RightScanPhase>(mw.right_phase);
        mw.right_phase = cur_p;
        std::swap(pending_out_, mw.pending_out);
      };
      const bool saved_serial = serial_single_broadcast_;
      serial_single_broadcast_ = false;
      scalar_state_->use_multi_worker_pull = true;
      scalar_state_->multi_worker_id_for_pull = worker_id;
      swap_cursor();
      if (scalar_state_->last_multi_worker != worker_id) {
        if (right_phase_ == RightScanPhase::kReplayCache) {
          right_cursor_needs_reseek_ = true;
        }
        ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
        cur_right_idx_ = 0;
      }
      scalar_state_->last_multi_worker = worker_id;
      ScopeExit restore([&]() {
        if (right_phase_ == RightScanPhase::kStreamRight) {
          const size_t rem = cur_right_idx_ < cur_right_tile_.Size()
                                 ? (cur_right_tile_.Size() - cur_right_idx_)
                                 : 0;
          const uint64_t rc = right_cache_->RowCount();
          cur_right_gidx_ = rc >= rem ? (rc - rem) : 0;
          right_phase_ = RightScanPhase::kReplayCache;
          right_cursor_needs_reseek_ = true;
          ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
          cur_right_idx_ = 0;
        } else if (right_phase_ == RightScanPhase::kReplayCache) {
          right_cursor_needs_reseek_ = true;
          ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
          cur_right_idx_ = 0;
        }
        swap_cursor();
        pw.eof = mw.left_eof;
        scalar_state_->use_multi_worker_pull = false;
        serial_single_broadcast_ = saved_serial;
      });
      return NextTile(ctx, arena, out, max_rows);
    };
    uint8_t st = scalar_state_->right_state.load(std::memory_order_acquire);
    if (st == OocScalarCrossState::kStateMultiRow) {
      return run_multi();
    }
    if (st == OocScalarCrossState::kStateError) {
      ws.ResetStaged(ctx, /*release=*/true);
      return single_broadcast_error_;
    }
    const size_t cap = std::min(max_rows, kDefaultVectorSize);
    const TileArena::Watermark mark = arena.Mark();
    const JoinKind kind = cross_ctx_->kind;
    while (true) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      out->Reset();
      arena.Rewind(mark);
      if (st == OocScalarCrossState::kStateReady && single_right_rows_ == 0 &&
          (kind == JoinKind::kInner || kind == JoinKind::kSemi)) {
        ws.ResetStaged(ctx, /*release=*/true);
        pw.eof = true;
        return false;
      }
      if (ws.staged_tile.Empty()) {
        if (pw.eof) {
          ws.ResetStaged(ctx, /*release=*/true);
          return false;
        }
        ws.ResetStaged(ctx);
        const StatusOr<bool> got_or =
            PullStreamTile(ctx, left_.source.get(), pw.ops, ws.staged_arena,
                           &ws.staged_tile, cap, &pw.eof, worker_id);
        if (!got_or.HasValue()) {
          ws.ResetStaged(ctx, /*release=*/true);
          return got_or.GetStatus();
        }
        if (!got_or.Value() || ws.staged_tile.Empty()) {
          ws.ResetStaged(ctx, /*release=*/true);
          pw.eof = true;
          return false;
        }
        if (ws.staged_tile.ColumnCount() != cross_ctx_->left_width) {
          ws.ResetStaged(ctx, /*release=*/true);
          return InvalidArg("lazy cross join scalar left tile width mismatch");
        }
      }
      if (st == OocScalarCrossState::kStateUnchecked) {
        const Status r_st = EnsureSingleBroadcastRight(ctx);
        st = scalar_state_->right_state.load(std::memory_order_acquire);
        if (!r_st.ok()) {
          if (st == OocScalarCrossState::kStateError) {
            ws.ResetStaged(ctx, /*release=*/true);
          }
          return r_st;
        }
        if (st == OocScalarCrossState::kStateMultiRow) {
          return run_multi();
        }
        if (st == OocScalarCrossState::kStateError) {
          ws.ResetStaged(ctx, /*release=*/true);
          return single_broadcast_error_;
        }
      }
      if (st == OocScalarCrossState::kStateReady && single_right_rows_ == 0 &&
          (kind == JoinKind::kInner || kind == JoinKind::kSemi)) {
        ws.ResetStaged(ctx, /*release=*/true);
        pw.eof = true;
        return false;
      }
      if (single_right_rows_ == 1) {
        std::call_once(scalar_state_->right_plan_once, [&]() {
          EnsureScalarPlan(&scalar_state_->right_plan, *cross_ctx_,
                           /*scalar_is_left=*/false, single_right_row_);
        });
      }
      ASSIGN_OR_RETURN(
          bool, produced,
          EmitStagedScalarTile(ctx, *cross_ctx_, /*scalar_is_left=*/false,
                               single_right_rows_ == 1, single_right_row_,
                               RowPosition{}, scalar_state_->right_plan.get(),
                               &ws, scalar_state_->jit_threshold,
                               scalar_state_->jit_early_threshold, cap, arena,
                               mark, out, &residual_jit_batches_));
      if (produced) {
        return true;
      }
    }
  }
  if (parallel_serial_fallback_) {
    std::scoped_lock lk(parallel_fallback_mu_);
    return NextTile(ctx, arena, out, max_rows);
  }
  out->Reset();
  if (max_rows == 0 || parallel_left_tile_.Empty()) {
    return false;
  }
  if (worker_id >= parallel_workers_.size()) {
    return InvalidArg("lazy cross join worker_id out of range");
  }
  if (!parallel_workers_[worker_id]) {
    return false;
  }
  ParallelRightWorker& pw = *parallel_workers_[worker_id];
  const size_t lcount = parallel_left_tile_.Size();
  const size_t cap = std::min(max_rows, kDefaultVectorSize);
  const TileArena::Watermark mark = arena.Mark();
  if (lcount == 1 && scalar_state_ != nullptr &&
      scalar_state_->left_row_plan != nullptr &&
      worker_id < scalar_state_->worker_scratch.size() &&
      scalar_state_->worker_scratch[worker_id] != nullptr) {
    ScalarWorkerScratch& ws = *scalar_state_->worker_scratch[worker_id];
    const size_t eff_threshold =
        std::min(residual_threshold_, residual_early_threshold_);
    while (true) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      out->Reset();
      arena.Rewind(mark);
      if (ws.staged_tile.Empty()) {
        if (pw.eof) {
          ws.ResetStaged(ctx, /*release=*/true);
          return false;
        }
        ws.ResetStaged(ctx);
        const StatusOr<bool> got_or =
            PullStreamTile(ctx, right_.source.get(), pw.ops, ws.staged_arena,
                           &ws.staged_tile, cap, &pw.eof, worker_id);
        if (!got_or.HasValue()) {
          ws.ResetStaged(ctx, /*release=*/true);
          return got_or.GetStatus();
        }
        if (!got_or.Value() || ws.staged_tile.Empty()) {
          ws.ResetStaged(ctx, /*release=*/true);
          pw.eof = true;
          return false;
        }
        if (ws.staged_tile.ColumnCount() != cross_ctx_->right_width) {
          ws.ResetStaged(ctx, /*release=*/true);
          return InvalidArg("lazy cross join scalar right tile width mismatch");
        }
      }
      ASSIGN_OR_RETURN(
          bool, produced,
          EmitStagedScalarTile(
              ctx, *cross_ctx_, /*scalar_is_left=*/true,
              /*has_scalar_row=*/true, scalar_state_->probe_right_row,
              scalar_state_->probe_right_pos,
              scalar_state_->left_row_plan.get(), &ws, eff_threshold,
              eff_threshold, cap, arena, mark, out, &residual_jit_batches_));
      if (produced) {
        return true;
      }
    }
  }
  const size_t right_cap = std::max<size_t>(1, cap / lcount);
  while (true) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (pw.next_pair == 0) {
      if (pw.eof) {
        ResetWireTile(ctx, pw.right_arena, pw.right_tile, /*release=*/true);
        return false;
      }
      ResetWireTile(ctx, pw.right_arena, pw.right_tile);
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamTile(ctx, right_.source.get(), pw.ops, pw.right_arena,
                         &pw.right_tile, right_cap, &pw.eof, worker_id));
      if (!got || pw.right_tile.Empty()) {
        pw.eof = true;
        ResetWireTile(ctx, pw.right_arena, pw.right_tile, /*release=*/true);
        return false;
      }
    }
    // Keep the rest of a broadcast fan-out for the next pull. In particular
    // a one-row LIMIT must not evaluate a later, failing pair.
    const size_t rcount = pw.right_tile.Size();
    const size_t total = std::min(cap, lcount * rcount - pw.next_pair);
    pw.left_sel.resize(total);
    pw.right_sel.resize(total);
    size_t li = pw.next_pair / rcount;
    size_t ri = pw.next_pair % rcount;
    for (size_t pos = 0; pos < total; ++pos) {
      pw.left_sel[pos] = static_cast<uint32_t>(li);
      pw.right_sel[pos] = static_cast<uint32_t>(ri);
      if (++ri == rcount) {
        ++li;
        ri = 0;
      }
    }
    pw.next_pair += total;
    if (pw.next_pair == lcount * rcount) pw.next_pair = 0;
    {
      TileBuilder builder;
      ScopeExit abort_b([&]() { builder.Abort(); });
      const size_t width =
          parallel_left_tile_.ColumnCount() + pw.right_tile.ColumnCount();
      if (cross_ctx_->output_schema.ColumnCount() == width) {
        builder.Reset(arena, cross_ctx_->output_schema,
                      static_cast<uint32_t>(total),
                      parallel_left_tile_.HasPositions(),
                      /*exact_capacity=*/true);
      } else {
        builder.ResetUntyped(arena, width, static_cast<uint32_t>(total),
                             parallel_left_tile_.HasPositions(),
                             /*exact_capacity=*/true);
      }
      // Copy strings into caller's `arena` because `pw.right_tile` borrows
      // unpinned `pw.right_arena`, which may be reset or destroyed on return.
      RETURN_IF_FAIL(builder.AppendJoinedGather(
          parallel_left_tile_, pw.left_sel, pw.right_tile, pw.right_sel,
          std::nullopt, std::nullopt, /*copy_strings=*/true,
          TileJoinPositionSide::kLeft));
      RETURN_IF_FAIL(builder.Finish(out));
    }
    if (!pw.residual) return !out->Empty();
    auto fail = [&](Status status) -> StatusOr<bool> {
      out->Reset();
      arena.Rewind(mark);
      return status;
    };
    size_t jit_batches = 0;
    auto result = pw.residual->Evaluate(
        *out, cross_ctx_->combined_schema, residual_threshold_,
        residual_early_threshold_, jit_batches,
        ctx ? ctx->JitSink() : JitCompileSink{});
    if (jit_batches)
      residual_jit_batches_.fetch_add(jit_batches, std::memory_order_relaxed);
    const size_t n = out->Size();
    pw.left_sel.clear();
    if (!result.HasValue()) {
      const auto& conjuncts = cross_ctx_->residual_conjuncts;
      if (conjuncts.size() < 2 || !IsJoinPredicateError(result.GetStatus()))
        return fail(result.GetStatus());
      // Only the already gathered, logical candidate pairs participate.
      // Another false/NULL conjunct can suppress a scalar error for that pair.
      for (size_t i = 0; i < n; ++i) {
        if (auto status = CheckOocCancel(ctx); !status.ok())
          return fail(status);
        auto keep =
            EvalInnerJoinConjuncts(conjuncts, cross_ctx_->combined_schema,
                                   out->RowAt(static_cast<uint32_t>(i)));
        if (!keep.HasValue()) return fail(keep.GetStatus());
        if (keep.Value()) pw.left_sel.push_back(static_cast<uint32_t>(i));
      }
    } else {
      const auto& pred_col = result.Value();
      if (pred_col.Type() == ValueType::kInt64 && !pred_col.IsHeterogeneous() &&
          pred_col.IntegerData().size() == n) {
        const int64_t* bits = pred_col.IntegerData().data();
        const bool has_nulls = !pred_col.NullBitmap().empty();
        for (size_t i = 0; i < n; ++i)
          if ((!has_nulls || !pred_col.IsNull(i)) && bits[i] != 0)
            pw.left_sel.push_back(static_cast<uint32_t>(i));
      } else {
        for (size_t i = 0; i < n; ++i)
          if (pred_col.ValueAt(i).Truthy())
            pw.left_sel.push_back(static_cast<uint32_t>(i));
      }
    }
    if (pw.left_sel.empty()) {
      out->Reset();
      arena.Rewind(mark);
      continue;
    }
    if (pw.left_sel.size() < n) {
      auto sel_or = arena.AllocTypedPadded<uint32_t>(pw.left_sel.size(), false);
      if (!sel_or.HasValue()) return fail(sel_or.GetStatus());
      std::memcpy(sel_or.Value(), pw.left_sel.data(),
                  pw.left_sel.size() * sizeof(uint32_t));
      out->SetSelection(sel_or.Value(),
                        static_cast<uint32_t>(pw.left_sel.size()));
    }
    return true;
  }
}

Status OocLazyCrossJoinSource::EnsureRightOpened(PipelineContext* ctx) {
  return EnsureStreamOpened(ctx, right_, &right_opened_);
}

Status OocLazyCrossJoinSource::PullNextLeftRow(PipelineContext* ctx) {
  while (in_left_idx_ >= in_left_tile_.Size() &&
         left_prefetch_idx_ < left_prefetch_.size()) {
    ResetWireTile(ctx, in_left_arena_, in_left_tile_, /*release=*/true);
    in_left_tile_ = std::move(left_prefetch_[left_prefetch_idx_++]);
    in_left_idx_ = 0;
    if (scalar_state_ != nullptr && scalar_state_->prefetch_offset > 0) {
      in_left_idx_ = scalar_state_->prefetch_offset;
      scalar_state_->prefetch_offset = 0;
    }
    if (left_prefetch_idx_ >= left_prefetch_.size()) {
      left_prefetch_.clear();
      left_prefetch_idx_ = 0;
    }
  }
  if (in_left_idx_ >= in_left_tile_.Size()) {
    const bool use_worker =
        scalar_state_ != nullptr && scalar_state_->use_multi_worker_pull;
    const size_t wid = use_worker ? scalar_state_->multi_worker_id_for_pull : 0;
    const OpVec& lops =
        use_worker ? parallel_workers_[wid]->ops : left_.operators;
    ASSIGN_OR_RETURN(
        bool, ok,
        EnsureTileRow(ctx, left_.source.get(), lops, &in_left_arena_,
                      &in_left_tile_, &in_left_idx_, &left_eof_,
                      kDefaultVectorSize,
                      use_worker ? std::optional<size_t>(wid) : std::nullopt));
    if (!ok) {
      has_cur_left_ = false;
      return Status::kSuccess;
    }
  }
  // Inner and semi joins never emit an unmatched left row. Keep its
  // cursor until the first match or the first row-evaluator fallback.
  const bool defer =
      cross_ctx_->pair_predicate && (cross_ctx_->kind == JoinKind::kInner ||
                                     cross_ctx_->kind == JoinKind::kSemi);
  const auto li = static_cast<uint32_t>(in_left_idx_++);
  cur_left_row_ = defer ? Row() : in_left_tile_.RowAt(li);
  cur_left_pos_ = in_left_tile_.PositionAt(li);
  cur_left_matched_ = false;
  cur_left_unknown_ = false;
  cur_left_matches_ = 0;
  has_cur_left_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocLazyCrossJoinSource::NextTile(PipelineContext* ctx,
                                                TileArena& arena, TileView* out,
                                                size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  // Zero-copy broadcast and specialized predicate evaluation for 0/1-row right
  // side (latched in Open so mid-query AlwaysSpill flips cannot strand EOF).
  if (serial_single_broadcast_ && scalar_state_ != nullptr &&
      pending_out_.Empty() && !has_cur_left_ &&
      in_left_idx_ >= in_left_tile_.Size() &&
      right_phase_ == RightScanPhase::kIdle) {
    const bool strict_single = cross_ctx_->kind == JoinKind::kSingle &&
                               IsConstantTruthyPredicate(cross_ctx_->residual);
    ScalarWorkerScratch& ws = scalar_state_->serial_scratch;
    uint8_t st = scalar_state_->right_state.load(std::memory_order_acquire);
    if (st == OocScalarCrossState::kStateError) {
      ws.ResetStaged(ctx, /*release=*/true);
      return single_broadcast_error_;
    }
    const TileArena::Watermark mark = arena.Mark();
    auto handoff_staged_multi = [&]() -> Status {
      if (!ws.staged_tile.Empty()) {
        TileView staged_slice;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() -> Status {
              staged_slice = ws.staged_tile;
              return Status::kSuccess;
            },
            "lazy cross join multi-row handoff copy failed"));
        if (ws.staged_offset > 0) {
          const Status slice_st = staged_slice.SliceInPlace(
              static_cast<uint32_t>(ws.staged_offset),
              static_cast<uint32_t>(ws.staged_tile.Size() - ws.staged_offset),
              arena);
          if (!slice_st.ok()) {
            out->Reset();
            arena.Rewind(mark);
            return slice_st;
          }
        }
        const Status clone_st = CloneTileToPinned(staged_slice, &in_left_tile_);
        out->Reset();
        arena.Rewind(mark);
        if (!clone_st.ok()) {
          return clone_st;
        }
        in_left_idx_ = 0;
        ws.ResetStaged(ctx, /*release=*/true);
      }
      serial_single_broadcast_ = false;
      out->Reset();
      arena.Rewind(mark);
      return Status::kSuccess;
    };
    if (max_rows == 1 && !strict_single &&
        st == OocScalarCrossState::kStateUnchecked && ws.staged_tile.Empty()) {
      serial_single_broadcast_ = false;
    } else if (st == OocScalarCrossState::kStateMultiRow) {
      RETURN_IF_FAIL(handoff_staged_multi());
    } else {
      const size_t cap = std::min(max_rows, kDefaultVectorSize);
      const JoinKind kind = cross_ctx_->kind;
      auto pull_next_left_tile = [&]() -> StatusOr<bool> {
        ws.ResetStaged(ctx);
        while (left_prefetch_idx_ < left_prefetch_.size()) {
          const TileView& pref = left_prefetch_[left_prefetch_idx_];
          const size_t off = scalar_state_->prefetch_offset;
          if (off >= pref.Size()) {
            scalar_state_->prefetch_offset = 0;
            ++left_prefetch_idx_;
            continue;
          }
          const size_t take = std::min(cap, pref.Size() - off);
          TileView slice;
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() -> Status {
                slice = pref;
                return Status::kSuccess;
              },
              "lazy cross join prefetch copy failed"));
          if (off != 0 || take != pref.Size()) {
            RETURN_IF_FAIL(slice.SliceInPlace(static_cast<uint32_t>(off),
                                              static_cast<uint32_t>(take),
                                              ws.staged_arena));
          }
          ws.staged_tile = std::move(slice);
          ws.staged_offset = 0;
          scalar_state_->prefetch_offset = off + take;
          if (scalar_state_->prefetch_offset >= pref.Size()) {
            scalar_state_->prefetch_offset = 0;
            ++left_prefetch_idx_;
          }
          if (left_prefetch_idx_ >= left_prefetch_.size()) {
            left_prefetch_.clear();
            left_prefetch_idx_ = 0;
          }
          return true;
        }
        return PullStreamTile(ctx, left_.source.get(), left_.operators,
                              ws.staged_arena, &ws.staged_tile, cap,
                              &left_eof_);
      };
      while (true) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
        out->Reset();
        arena.Rewind(mark);
        if (st == OocScalarCrossState::kStateReady && single_right_rows_ == 0 &&
            (kind == JoinKind::kInner || kind == JoinKind::kSemi)) {
          ws.ResetStaged(ctx, /*release=*/true);
          return false;
        }
        if (ws.staged_tile.Empty()) {
          if (left_eof_ && left_prefetch_idx_ >= left_prefetch_.size()) {
            ws.ResetStaged(ctx, /*release=*/true);
            return false;
          }
          const StatusOr<bool> got_or = pull_next_left_tile();
          if (!got_or.HasValue()) {
            ws.ResetStaged(ctx, /*release=*/true);
            return got_or.GetStatus();
          }
          if (!got_or.Value() || ws.staged_tile.Empty()) {
            ws.ResetStaged(ctx, /*release=*/true);
            return false;
          }
          if (ws.staged_tile.ColumnCount() != cross_ctx_->left_width) {
            ws.ResetStaged(ctx, /*release=*/true);
            return InvalidArg(
                "lazy cross join scalar left tile width mismatch");
          }
        }
        if (st == OocScalarCrossState::kStateUnchecked) {
          const Status r_st = EnsureSingleBroadcastRight(ctx);
          st = scalar_state_->right_state.load(std::memory_order_acquire);
          if (!r_st.ok()) {
            if (st == OocScalarCrossState::kStateError) {
              ws.ResetStaged(ctx, /*release=*/true);
            }
            return r_st;
          }
          if (st == OocScalarCrossState::kStateError) {
            ws.ResetStaged(ctx, /*release=*/true);
            return single_broadcast_error_;
          }
          if (st == OocScalarCrossState::kStateMultiRow) {
            RETURN_IF_FAIL(handoff_staged_multi());
            break;
          }
        }
        if (st == OocScalarCrossState::kStateReady && single_right_rows_ == 0 &&
            (kind == JoinKind::kInner || kind == JoinKind::kSemi)) {
          ws.ResetStaged(ctx, /*release=*/true);
          return false;
        }
        if (single_right_rows_ == 1 && scalar_state_->right_plan == nullptr) {
          EnsureScalarPlan(&scalar_state_->right_plan, *cross_ctx_,
                           /*scalar_is_left=*/false, single_right_row_);
        }
        ASSIGN_OR_RETURN(
            bool, produced,
            EmitStagedScalarTile(ctx, *cross_ctx_, /*scalar_is_left=*/false,
                                 single_right_rows_ == 1, single_right_row_,
                                 RowPosition{}, scalar_state_->right_plan.get(),
                                 &ws, scalar_state_->jit_threshold,
                                 scalar_state_->jit_early_threshold, cap, arena,
                                 mark, out, &residual_jit_batches_));
        if (produced) {
          return true;
        }
      }
    }
  }
  OutTileBuilder out_b(pending_out_, arena, cross_ctx_->output_schema,
                       max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  // A single decoded frame may cover the entire sealed right input. It
  // already occupies the grant-backed read slot. Reuse it within this pull
  // only, without retaining borrowed views or adding a second buffer.
  bool complete_frame = false;
  auto emit_unmatched_left = [&]() -> Status {
    if (!cur_left_matched_) {
      return EmitUnmatchedLeft(cross_ctx_->kind, &out_b, cur_left_row_,
                               cur_left_pos_, cross_ctx_->right_width,
                               cur_left_pos_, cur_left_unknown_);
    }
    return Status::kSuccess;
  };
  auto finish_left = [&](bool emit_unmatched) -> Status {
    if (emit_unmatched) {
      RETURN_IF_FAIL(emit_unmatched_left());
    }
    if (scalar_state_ != nullptr) {
      scalar_state_->left_row_plan.reset();
    }
    has_cur_left_ = false;
    right_phase_ = RightScanPhase::kIdle;
    return Status::kSuccess;
  };
  BatchExpression::RowEvaluator evaluator(cross_ctx_->pair_predicate.get());
  auto eval_and_emit = [&](const TileView& right,
                           size_t row) -> StatusOr<bool> {
    const auto ri = static_cast<uint32_t>(row);
    if (cross_ctx_->ThreeValued()) {
      // An UNKNOWN pair keeps scanning: a later TRUE still decides the row,
      // and a later pair's error still surfaces.
      const auto rr = right.RowAt(ri);
      ASSIGN_OR_RETURN(
          PairTruth, truth,
          EvalJoinPairTruth(cross_ctx_->residual, cross_ctx_->combined_schema,
                            cur_left_row_, rr));
      if (truth == PairTruth::kUnknown) cur_left_unknown_ = true;
      if (truth != PairTruth::kTrue) return false;
      return EmitMatchedPair(cross_ctx_->kind, &out_b, cur_left_row_,
                             cur_left_pos_, rr, &cur_left_matched_,
                             &cur_left_matches_,
                             "single join matched more than one row");
    }
    std::optional<bool> match;
    bool replay = false;
    if (cross_ctx_->pair_predicate &&
        in_left_tile_.ColumnCount() == cross_ctx_->left_width &&
        right.ColumnCount() == cross_ctx_->right_width) {
      auto verdict = evaluator.Match(
          in_left_tile_, static_cast<uint32_t>(in_left_idx_ - 1), right, ri);
      if (!verdict.HasValue()) {
        if (!IsJoinPredicateError(verdict.GetStatus()))
          return verdict.GetStatus();
        replay = true;
      } else {
        match = verdict.Value();
      }
      if (match && !*match) return false;
    }
    if (cur_left_row_.Count() != in_left_tile_.ColumnCount())
      cur_left_row_ =
          in_left_tile_.RowAt(static_cast<uint32_t>(in_left_idx_ - 1));
    const auto rr = right.RowAt(ri);
    if (!match) {
      ASSIGN_OR_RETURN(
          bool, ok,
          replay ? EvalJoinPair(cross_ctx_->kind, cross_ctx_->residual,
                                cross_ctx_->residual_conjuncts,
                                cross_ctx_->combined_schema, cur_left_row_, rr)
                 : cross_ctx_->PairPasses(cur_left_row_, rr, evaluator));
      if (!ok) return false;
    }
    return EmitMatchedPair(cross_ctx_->kind, &out_b, cur_left_row_,
                           cur_left_pos_, rr, &cur_left_matched_,
                           &cur_left_matches_,
                           "single join matched more than one row");
  };
  while (out_b.Size() < out_b.Cap()) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (!has_cur_left_) {
      RETURN_IF_FAIL(PullNextLeftRow(ctx));
      if (!has_cur_left_) {
        ResetWireTile(ctx, cur_right_arena_, cur_right_tile_, /*release=*/true);
        break;
      }
    }
    if (right_phase_ == RightScanPhase::kIdle) {
      if (complete_frame) {
        cur_right_idx_ = cur_right_gidx_ = 0;
        right_phase_ = RightScanPhase::kReplayCache;
      } else if (!right_cache_->Empty()) {
        ASSIGN_OR_RETURN(
            bool, yield,
            RewindAppendCacheIfReady(ctx, *right_cache_, !out_b.Empty(),
                                     cur_right_arena_, &cur_right_tile_,
                                     &cur_right_idx_, nullptr, &cur_right_gidx_,
                                     &right_cursor_needs_reseek_));
        if (yield) {
          return out_b.Finish(out);
        }
        right_phase_ = RightScanPhase::kReplayCache;
      } else if (!right_stream_eof_) {
        ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
        cur_right_idx_ = 0;
        right_phase_ = RightScanPhase::kStreamRight;
      } else {
        RETURN_IF_FAIL(emit_unmatched_left());
        has_cur_left_ = false;
        continue;
      }
    }
    if (right_phase_ == RightScanPhase::kReplayCache) {
      ASSIGN_OR_RETURN(bool, yield,
                       ReseekCacheIfNeeded(
                           *right_cache_, !out_b.Empty(), cur_right_gidx_,
                           cur_right_arena_, &cur_right_tile_, &cur_right_idx_,
                           nullptr, &right_cursor_needs_reseek_));
      if (yield) {
        return out_b.Finish(out);
      }
      bool sc = false;
      bool exhausted = false;
      const TileView* view = &cur_right_tile_;
      size_t evals = 1;
      while (out_b.Size() < out_b.Cap()) {
        RETURN_IF_FAIL(PollCancel(ctx, evals, 1023U));
        if (cur_right_idx_ >= view->Size()) {
          if (complete_frame) {
            exhausted = true;
            break;
          }
          ASSIGN_OR_RETURN(CacheStep, cs,
                           RefillCacheTile(ctx, *right_cache_, !out_b.Empty(),
                                           cur_right_arena_, &cur_right_tile_,
                                           &cur_right_idx_, nullptr,
                                           &right_cursor_needs_reseek_,
                                           std::nullopt, nullptr, &view));
          if (cs == CacheStep::kYield) {
            return out_b.Finish(out);
          }
          if (cs == CacheStep::kEof) {
            exhausted = true;
            break;
          }
          complete_frame = view == &cur_right_tile_ && right_stream_eof_ &&
                           cur_right_gidx_ == 0 &&
                           view->Size() == right_cache_->RowCount();
        }
        ++cur_right_gidx_;
        ASSIGN_OR_RETURN(bool, hit_sc, eval_and_emit(*view, cur_right_idx_++));
        if (hit_sc) {
          sc = true;
          break;
        }
      }
      // Only a cursor crosses a yield. A partial resident batch is sought
      // by logical row on resume, even if the store has spilled meanwhile.
      if (!sc && !exhausted && view != &cur_right_tile_) {
        right_cursor_needs_reseek_ = cur_right_idx_ < view->Size();
        cur_right_idx_ = 0;
      }
      if (sc || (exhausted && right_stream_eof_)) {
        RETURN_IF_FAIL(finish_left(!sc));
      } else if (exhausted) {
        ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
        cur_right_idx_ = 0;
        right_phase_ = RightScanPhase::kStreamRight;
      }
      continue;
    }
    if (right_phase_ == RightScanPhase::kStreamRight) {
      RETURN_IF_FAIL(EnsureRightOpened(ctx));
      if (cross_ctx_->kind == JoinKind::kInner && scalar_state_ != nullptr &&
          !scalar_state_->use_multi_worker_pull &&
          cur_right_idx_ >= cur_right_tile_.Size() &&
          CanUseScalarFastPath(*cross_ctx_, /*scalar_is_left=*/true) &&
          !right_cache_->WillSpillOnAppend()) {
        if (!out_b.Empty()) {
          return out_b.Finish(out);
        }
        const size_t cap = std::min(max_rows, kDefaultVectorSize);
        const TileArena::Watermark mark = arena.Mark();
        if (cur_left_row_.Count() != in_left_tile_.ColumnCount()) {
          cur_left_row_ =
              in_left_tile_.RowAt(static_cast<uint32_t>(in_left_idx_ - 1));
        }
        while (true) {
          if ((!left_eof_ || in_left_idx_ < in_left_tile_.Size() ||
               left_prefetch_idx_ < left_prefetch_.size()) &&
              right_cache_->WillSpillOnAppend()) {
            break;
          }
          RETURN_IF_FAIL(CheckOocCancel(ctx));
          out->Reset();
          arena.Rewind(mark);
          TileView right_tile;
          ASSIGN_OR_RETURN(
              bool, got,
              PullStreamTile(ctx, right_.source.get(), right_.operators, arena,
                             &right_tile, cap, &right_stream_eof_));
          if (!got || right_tile.Empty()) {
            right_stream_eof_ = true;
            RETURN_IF_FAIL(finish_left(false));
            break;
          }
          if (right_tile.ColumnCount() != cross_ctx_->right_width) {
            return InvalidArg(
                "lazy cross join scalar right tile width mismatch");
          }
          if (!left_eof_ || in_left_idx_ < in_left_tile_.Size() ||
              left_prefetch_idx_ < left_prefetch_.size()) {
            RETURN_IF_FAIL(right_cache_->AppendTile(right_tile));
          }
          if (scalar_state_->left_row_plan == nullptr) {
            EnsureScalarPlan(&scalar_state_->left_row_plan, *cross_ctx_,
                             /*scalar_is_left=*/true, cur_left_row_);
          }
          ASSIGN_OR_RETURN(
              bool, produced,
              ApplyScalarJoinToTile(
                  ctx, *cross_ctx_, std::move(right_tile),
                  /*scalar_is_left=*/true, /*has_scalar_row=*/true,
                  cur_left_row_, cur_left_pos_,
                  scalar_state_->left_row_plan.get(),
                  &scalar_state_->serial_scratch, scalar_state_->jit_threshold,
                  scalar_state_->jit_early_threshold, arena, out, nullptr,
                  &residual_jit_batches_));
          if (produced) {
            return true;
          }
        }
        continue;
      }
      bool done = false;
      size_t evals = 1;
      while (out_b.Size() < out_b.Cap()) {
        RETURN_IF_FAIL(PollCancel(ctx, evals, 1023U));
        if (cur_right_idx_ >= cur_right_tile_.Size()) {
          if (!out_b.Empty() && right_cache_->WillSpillOnAppend()) {
            return out_b.Finish(out);
          }
          ResetWireTile(ctx, cur_right_arena_, cur_right_tile_);
          cur_right_idx_ = 0;
          const size_t cap =
              !cross_ctx_->residual
                  ? std::max<size_t>(
                        1, std::min<size_t>(kDefaultVectorSize,
                                            out_b.Cap() - out_b.Size()))
                  : kDefaultVectorSize;
          ASSIGN_OR_RETURN(
              bool, got,
              PullStreamTile(ctx, right_.source.get(), right_.operators,
                             cur_right_arena_, &cur_right_tile_, cap,
                             &right_stream_eof_));
          if (!got || cur_right_tile_.Empty()) {
            right_stream_eof_ = true;
            ResetWireTile(ctx, cur_right_arena_, cur_right_tile_,
                          /*release=*/true);
            done = true;
            break;
          }
          if ((scalar_state_ != nullptr &&
               scalar_state_->use_multi_worker_pull) ||
              !left_eof_ || in_left_idx_ < in_left_tile_.Size() ||
              left_prefetch_idx_ < left_prefetch_.size()) {
            RETURN_IF_FAIL(right_cache_->AppendTile(cur_right_tile_));
          }
        }
        ASSIGN_OR_RETURN(bool, sc,
                         eval_and_emit(cur_right_tile_, cur_right_idx_++));
        if (sc) {
          done = true;
          break;
        }
      }
      if (done) {
        RETURN_IF_FAIL(finish_left(true));
      }
    }
  }
  return out_b.Finish(out);
}

std::string OocLazyCrossJoinSource::Describe() const {
  return IsPlainCrossJoin(*cross_ctx_) ? "CrossJoin" : "BatchNestedLoopJoin";
}

void OocLazyCrossJoinSource::DumpExplain(std::ostream& out, int indent) const {
  DumpCrossHeader(out, indent, *cross_ctx_);
  if (const auto batches =
          residual_jit_batches_.load(std::memory_order_relaxed))
    out << Pad(indent + 2) << "jit_residual_batches=" << batches << "\n";
  DumpStreamChain(out, indent + 2, true, left_.source, left_.operators);
  DumpStreamChain(out, indent + 2, true, right_.source, right_.operators);
}

// --- 4. OocRecursiveCteSource ---

OocRecursiveCteSource::OocRecursiveCteSource(
    std::string cte_name, std::shared_ptr<const PipelineLoop> terms,
    std::optional<RecursiveDepthSpec> depth_spec, Schema output_schema)
    : cte_name_(std::move(cte_name)),
      terms_(std::move(terms)),
      depth_spec_(std::move(depth_spec)),
      output_schema_(std::move(output_schema)) {}

OocRecursiveCteSource::~OocRecursiveCteSource() {
  pending_tile_.Reset();
  result_store_.reset();
}

namespace {

void ClearCteExecRuntimeCaches(relational_detail::ExecutionRuntime* rt) {
  if (rt == nullptr) {
    return;
  }
  rt->uncorrelated_results.clear();
  rt->uncorrelated_results_by_fingerprint.clear();
  rt->cte_subquery_results.clear();
  rt->uncorrelated_key_memo.clear();
  rt->uncorrelated_membership_by_node.clear();
  rt->uncorrelated_scalar_by_node.clear();
  rt->shared_exists_builds.clear();
  rt->shared_exists_retained_rows = 0;
}

template <typename AdoptFn>
StatusOr<Row> CoerceCteTermRow(const Row& row, size_t wcols,
                               const std::string& cte, bool track_depth,
                               const Schema& work_schema,
                               const std::vector<ValueType>& col_types,
                               Schema* target_schema, AdoptFn&& adopt) {
  if (row.Count() != wcols) {
    return InvalidArg("recursive CTE " + cte + " term produces " +
                      std::to_string(row.Count()) +
                      " columns but the working table reads " +
                      std::to_string(wcols));
  }
  Row out;
  out.values_.reserve(wcols + (track_depth ? 1U : 0U));
  for (size_t c = 0; c < wcols; ++c) {
    Value v = row.values_[c];
    const ValueType t = col_types[c];
    if (!v.IsNull() && t == ValueType::kNull) {
      adopt(c, v.type);
      *target_schema = work_schema;
    } else if (!v.IsNull() && v.type != t) {
      if (t == ValueType::kDouble && v.type == ValueType::kInt64) {
        v = Value(v.IsUnsigned() ? static_cast<double>(
                                       static_cast<uint64_t>(v.value.int_value))
                                 : static_cast<double>(v.value.int_value));
      } else if (t == ValueType::kDate && v.type == ValueType::kVarChar) {
        ASSIGN_OR_RETURN(Value, dv, Value::TryDate(v.value.varchar_value));
        v = std::move(dv);
      } else if ((t == ValueType::kTimestamp || t == ValueType::kDatetime ||
                  t == ValueType::kTime || t == ValueType::kInterval) &&
                 v.type == ValueType::kVarChar && !v.IsJson()) {
        // Same STRING -> temporal coercion as set operations (sql_engine.cpp
        // CommonSetValueType); invalid text fails closed.
        ASSIGN_OR_RETURN(Value, tv,
                         TryCastScalarText(v.value.varchar_value, t));
        v = std::move(tv);
      } else if (t == ValueType::kVarChar &&
                 (v.type == ValueType::kInt64 || v.type == ValueType::kDouble ||
                  v.type == ValueType::kDate)) {
        v = Value(v.AsString());
      } else {
        return InvalidArg("recursive CTE " + cte + " column " +
                          work_schema.GetColumn(c).Name().name +
                          " type mismatch");
      }
    }
    out.values_.push_back(std::move(v));
  }
  return out;
}

// Only retain a fixed-width leading sort key. A missing bound forces the
// ordinary merge, including after a change of comparison semantics.
struct ReachedRun {
  SpillSegmentId id = kInvalidSpillSegmentId;
  std::optional<int64_t> last_key;

  static std::optional<int64_t> LeadingKey(const Row& row) {
    if (row.Count() == 0 || row[0].type != ValueType::kInt64 ||
        row[0].IsUnsigned())
      return {};
    return row[0].value.int_value;
  }
};

template <typename EmitFn>
Status MergeCteSpilledCandidates(PipelineContext* ctx, ExternalSorter* cand_s,
                                 size_t ncols, ReachedRun* reached,
                                 int64_t depth, relational_detail::Relation* nd,
                                 size_t* tbytes, uint64_t* ncnt,
                                 EmitFn&& emit) {
  RETURN_IF_FAIL(cand_s->Finish());

  std::unique_ptr<SpillSegmentReader> rdr;
  std::optional<RowBlockStreamReader> rs;
  bool r_valid = false;
  Row r_cur;
  auto adv_r = [&]() -> Status {
    ASSIGN_OR_RETURN(bool, got, rs->NextRow(&r_cur));
    r_valid = got;
    return Status::kSuccess;
  };
  // Matches ExternalSorter's `{ignore_collation_tags=true,
  // fold_ci_values=true}` ascending nulls-first key order: each (possibly
  // nested) VARCHAR folds iff its own tag is `und:ci`, preserving original
  // display case on emitted rows.
  const SortKeyOrder base_order(true, true, Collation::kNone);
  auto cmp = [&](const Row& a, const Row& b) {
    for (size_t c = 0; c < ncols; ++c) {
      const Value& lv = a[c];
      const Value& rv = b[c];
      if (lv.IsNull() || rv.IsNull()) {
        if (lv.IsNull() != rv.IsNull()) {
          return lv.IsNull() ? -1 : 1;
        }
        continue;
      }
      if (lv.type == ValueType::kVarChar && rv.type == ValueType::kVarChar) {
        if (const int cm = CompareFoldedVarChar(
                lv.value.varchar_value,
                CollationOf(lv) == Collation::kCaseInsensitive,
                rv.value.varchar_value,
                CollationOf(rv) == Collation::kCaseInsensitive);
            cm != 0) {
          return cm;
        }
        continue;
      }
      if (const int cm = base_order.Compare(lv, rv); cm != 0) {
        return cm;
      }
    }
    return 0;
  };
  Row cand, prev;
  bool c_valid = false, have_prev = false;
  auto adv_c = [&]() -> Status {
    while (true) {
      ASSIGN_OR_RETURN(bool, got, cand_s->NextRow(&cand));
      if (!got) {
        c_valid = false;
        return Status::kSuccess;
      }
      if (have_prev && cmp(prev, cand) == 0) {
        continue;
      }
      prev = cand;
      have_prev = c_valid = true;
      return Status::kSuccess;
    }
  };
  RETURN_IF_FAIL(adv_c());
  if (!c_valid) return Status::kSuccess;
  // Both streams are sorted by the same keys. Strict separation proves
  // there are no prior peers, even for multi-column rows. The segment is
  // private to Open(), whose scope guard drops it on any partial failure.
  const auto first = ReachedRun::LeadingKey(cand);
  const bool append = reached->id != kInvalidSpillSegmentId && first &&
                      reached->last_key && *first > *reached->last_key;
  BufferedRowSegmentWriter mw(&ctx->spill_store,
                              append ? reached->id : kInvalidSpillSegmentId);
  if (!append && reached->id != kInvalidSpillSegmentId) {
    rdr = std::make_unique<SpillSegmentReader>(&ctx->spill_store, reached->id,
                                               SpillStore::kBlockSize);
    RETURN_IF_FAIL(rdr->Open());
    rs.emplace(rdr.get());
    RETURN_IF_FAIL(adv_r());
  }
  auto push = [&](Row&& r) {
    reached->last_key = ReachedRun::LeadingKey(r);
    return mw.Push(std::move(r));
  };
  size_t iter = 0;
  while (c_valid || r_valid) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    const int cm = !r_valid ? -1 : (!c_valid ? 1 : cmp(cand, r_cur));
    if (cm < 0) {
      RETURN_IF_FAIL(emit(cand, depth, nd, tbytes, ncnt));
      RETURN_IF_FAIL(push(std::move(cand)));
      cand = Row();
      RETURN_IF_FAIL(adv_c());
    } else {
      RETURN_IF_FAIL(push(std::move(r_cur)));
      r_cur = Row();
      RETURN_IF_FAIL(adv_r());
      if (cm == 0) {
        RETURN_IF_FAIL(adv_c());
      }
    }
  }
  ASSIGN_OR_RETURN(SpillSegmentId, new_id, mw.Finish());
  if (!append && reached->id != kInvalidSpillSegmentId) {
    ctx->spill_store.DropSegment(reached->id);
  }
  reached->id = new_id;
  return Status::kSuccess;
}

}  // namespace

StatusOr<std::shared_ptr<const RecursiveTerms>> RecursiveTerms::Bind(
    const std::string& cte_name, std::shared_ptr<const SelectStatement> body,
    bool track_depth) {
  if (!body) return Status::kInvalidArgument;
  auto result = std::make_shared<RecursiveTerms>();
  if (body->UnionAll().empty() ||
      (!track_depth && !StatementReferencesCte(*body, cte_name))) {
    result->single = true;
    result->anchor = std::move(body);
    return std::shared_ptr<const RecursiveTerms>(std::move(result));
  }
  const auto* tree = body->GetSetOperationTree().get();
  const bool grouped = tree != nullptr && tree->grouped &&
                       tree->first != nullptr &&
                       !StatementReferencesCte(*tree->first, cte_name);
  const auto& union_branches = grouped ? tree->branches : body->UnionAll();
  const auto& raw_kinds = grouped ? tree->kinds : body->SetOperationKinds();
  const SetOperationKind default_kind = body->UnionDistinct()
                                            ? SetOperationKind::kUnion
                                            : SetOperationKind::kUnionAll;
  bool distinct = body->UnionDistinct();
  std::vector<SetOperationMatch> term_matches;
  term_matches.reserve(union_branches.size());
  for (size_t i = 0; i < union_branches.size(); ++i) {
    const SetOperationKind kind =
        i < raw_kinds.size() ? raw_kinds[i] : default_kind;
    if (kind != SetOperationKind::kUnionAll &&
        kind != SetOperationKind::kUnion) {
      return InvalidArg("recursive CTE " + cte_name +
                        " only supports UNION ALL and UNION");
    }
    distinct = distinct || kind == SetOperationKind::kUnion;
    SetOperationMatch m;
    if (!grouped) {
      m = body->MatchFor(i);
    } else if (i < tree->matches.size() &&
               (body->HasExplicitMatches() || tree->matches[i].by_name ||
                tree->matches[i].corresponding ||
                !tree->matches[i].columns.empty())) {
      m = tree->matches[i];
    } else {
      m.by_name = body->UnionByName();
    }
    term_matches.push_back(std::move(m));
  }
  SelectStatement anchor = grouped ? *tree->first : *body;
  if (!grouped) {
    anchor.ClearUnionAll();
    anchor.SetOrderBy({});
    anchor.SetLimit(std::nullopt);
    anchor.SetOffset(0);
  }
  result->anchor = std::make_shared<SelectStatement>(std::move(anchor));
  result->distinct = distinct;
  result->by_name = std::any_of(
      term_matches.begin(), term_matches.end(),
      [](const SetOperationMatch& m) { return m.by_name || m.corresponding; });
  for (size_t bi = 0; bi < union_branches.size(); ++bi) {
    const auto& b = union_branches[bi];
    if (b != nullptr) {
      (StatementReferencesCte(*b, cte_name) ? result->steps : result->anchors)
          .push_back(Branch{.stmt = b, .match = term_matches[bi]});
    }
  }
  return std::shared_ptr<const RecursiveTerms>(std::move(result));
}

Status OocRecursiveCteSource::Open(PipelineContext* ctx) {
  pending_tile_.Reset();
  pending_offset_ = 0;
  if (initialized_ && result_store_ != nullptr) {
    return result_store_->ResetCursor();
  }
  initialized_ = false;
  const size_t budget = JoinBudget(ctx);
  result_store_ = MakeSpillStore(ctx, budget / 2, AlwaysSpill(), true);
  if (!terms_ || !terms_->anchor.binding)
    return InvalidArg("unbound recursive CTE");
  auto finish_store = [&]() -> Status {
    RETURN_IF_FAIL(result_store_->Seal());
    RETURN_IF_FAIL(result_store_->ResetCursor());
    initialized_ = true;
    return Status::kSuccess;
  };
  constexpr size_t kMaxIterations = 1024;
  constexpr size_t kMaxRows = 10'000'000;
  const auto& parent = ctx->subquery_executor.frame;
  ASSIGN_OR_RETURN(relational_detail::Relation, anchor_res,
                   terms_->anchor.Invoke(*ctx->txn, parent));
  if (terms_->single) {
    RETURN_IF_FAIL(AppendRelationToStore(ctx, anchor_res, result_store_.get()));
    return finish_store();
  }
  const bool distinct = terms_->distinct;
  RETURN_IF_FAIL(anchor_res.FinishSpill());

  const bool track_depth = depth_spec_.has_value();
  Schema work_schema = anchor_res.schema;
  if (track_depth) {
    work_schema = work_schema +
                  Schema("", {Column(depth_spec_->column, ValueType::kInt64)});
  }
  const size_t wcols = anchor_res.schema.ColumnCount();
  std::vector<ValueType> col_types(wcols);
  for (size_t i = 0; i < wcols; ++i) {
    col_types[i] = work_schema.GetColumn(i).Type();
  }
  auto adopt_col = [&](size_t ci, ValueType resolved) {
    col_types[ci] = resolved;
    UpdateSchemaColType(&work_schema, ci, resolved);
    if (ci < output_schema_.ColumnCount() &&
        output_schema_.GetColumn(ci).Type() == ValueType::kNull) {
      UpdateSchemaColType(&output_schema_, ci, resolved);
    }
  };
  bool converged = false;
  {
    const size_t seen_budget = std::max<size_t>(kMinJoinMemBudget, budget / 2);
    const size_t seen_refill = HalfRefillBytes(seen_budget);
    BatchCache seen_cache(&ctx->grant, seen_refill);
    BatchCache delta_cache(&ctx->grant, seen_refill);
    size_t cur_db = 0, next_db = 0, mem_seen_b = 0, total_emitted = 0;
    bool spilled = false;
    relational_detail::WorkTableIndex work_index(true);
    ReachedRun reached;
    ScopeExit cleanup_guard([&]() {
      if (reached.id != kInvalidSpillSegmentId) {
        ctx->spill_store.DropSegment(reached.id);
        reached = {};
      }
      delta_cache.ReleaseAll();
      seen_cache.ReleaseAll();
    });
    auto make_sorter = [&](bool force_spill) -> StatusOr<SorterPtr> {
      if (wcols > 0 && wcols - 1 > std::numeric_limits<slot_t>::max()) {
        return InvalidArg("sort key column index out of range");
      }
      std::vector<OocSortKey> keys;
      keys.reserve(wcols);
      for (size_t c = 0; c < wcols; ++c) {
        keys.push_back({.column_index = static_cast<slot_t>(c),
                        .ignore_collation_tags = true,
                        .fold_ci_values = true});
      }
      auto opts = MakeOocSorterOptions(&ctx->spill_store, seen_budget,
                                       &ctx->grant, std::move(keys));
      opts.force_spill = opts.force_spill || force_spill;
      return std::make_unique<ExternalSorter>(std::move(opts));
    };
    auto spill_reached = [&]() -> Status {
      if (spilled) {
        return Status::kSuccess;
      }
      spilled = true;
      seen_cache.ReleaseAll();
      if (work_index.size() == 0) {
        work_index = relational_detail::WorkTableIndex(true);
        mem_seen_b = 0;
        return Status::kSuccess;
      }
      ASSIGN_OR_RETURN(SorterPtr, sorter, make_sorter(true));
      Status add_err = Status::kSuccess;
      work_index.ForEachRow([&](const Row& r) {
        if (add_err.ok()) {
          add_err = sorter->AddRow(r);
        }
      });
      RETURN_IF_FAIL(add_err);
      work_index = relational_detail::WorkTableIndex(true);
      mem_seen_b = 0;
      RETURN_IF_FAIL(sorter->Finish());
      ASSIGN_OR_RETURN(SpillSegmentId, id, WriteSorterToSegment(ctx, *sorter));
      reached.id = id;
      return Status::kSuccess;
    };
    auto accept_seen = [&](const Row& payload) -> StatusOr<bool> {
      if (!distinct) {
        return true;
      }
      if (!spilled && AlwaysSpill()) {
        RETURN_IF_FAIL(spill_reached());
      }
      if (spilled) {
        return true;
      }
      if (work_index.Contains(payload)) {
        // Record the duplicate probe in WorkTableIndexStats without reserving
        // memory or triggering a spill (unordered_set::insert does not allocate
        // when the key is already present).
        (void)work_index.Insert(payload);
        return false;
      }
      const size_t add = EstimateRowMemoryBytes(payload) + 32;
      if (WillAddExceedRaw(mem_seen_b, add, seen_budget) ||
          !seen_cache.Reserve(add)) {
        RETURN_IF_FAIL(spill_reached());
        return true;
      }
      bool inserted = false;
      RETURN_IF_FAIL(RunAllocSafeWithRollback(
          [&]() {
            inserted = work_index.Insert(payload);
            return Status::kSuccess;
          },
          [&]() { seen_cache.Release(add); },
          "recursive CTE work index alloc failed"));
      if (!inserted) {
        seen_cache.Release(add);
        return false;
      }
      mem_seen_b += add;
      return true;
    };
    auto emit_row = [&](Row stored, int64_t depth,
                        relational_detail::Relation* target, size_t* tb,
                        uint64_t* cnt) -> Status {
      if (total_emitted++ == kMaxRows) {
        return InvalidArg("recursive CTE " + cte_name_ +
                          " exceeded row budget");
      }
      if (track_depth) {
        stored.values_.emplace_back(depth);
      }
      RETURN_IF_FAIL(
          AddDeltaRelationRow(target, stored, tb, &delta_cache, seen_budget));
      if (!track_depth ||
          (depth >= depth_spec_->lower && depth <= depth_spec_->upper)) {
        RETURN_IF_FAIL(result_store_->AppendRow(stored));
      }
      if (cnt != nullptr) {
        ++(*cnt);
      }
      return Status::kSuccess;
    };
    auto ingest_row = [&](auto&& payload, int64_t depth, SorterPtr& sorter,
                          relational_detail::Relation* target, size_t* tb,
                          uint64_t* cnt) -> Status {
      if (distinct) {
        if (!spilled) {
          ASSIGN_OR_RETURN(bool, accepted, accept_seen(payload));
          if (!accepted) {
            return Status::kSuccess;
          }
        }
        if (spilled) {
          if (sorter == nullptr) {
            ASSIGN_OR_RETURN(SorterPtr, s, make_sorter(false));
            sorter = std::move(s);
          }
          return sorter->AddRow(payload);
        }
      }
      return emit_row(std::forward<decltype(payload)>(payload), depth, target,
                      tb, cnt);
    };
    auto delta = std::make_shared<relational_detail::Relation>(
        ctx->txn->execution_runtime());
    delta->schema = work_schema;
    SorterPtr anchor_sorter;
    size_t anchor_iter = 0;
    RETURN_IF_FAIL(ForEachRowStatus(anchor_res, [&](const Row& r) -> Status {
      RETURN_IF_FAIL(PollCancel(ctx, anchor_iter));
      for (size_t i = 0; i < col_types.size() && i < r.values_.size(); ++i) {
        if (col_types[i] == ValueType::kNull && !r.values_[i].IsNull()) {
          adopt_col(i, r.values_[i].type);
          delta->schema = work_schema;
        }
      }
      return ingest_row(r, 0, anchor_sorter, delta.get(), &cur_db, nullptr);
    }));
    const auto& anchor_branches = terms_->anchors;
    const auto& rec_branches = terms_->steps;
    auto eq_ci_str = [](std::string_view a, std::string_view b) {
      return a.size() == b.size() &&
             std::equal(a.begin(), a.end(), b.begin(), [](char x, char y) {
               return std::tolower(static_cast<unsigned char>(x)) ==
                      std::tolower(static_cast<unsigned char>(y));
             });
    };
    const bool any_name_match = terms_->by_name;
    if (any_name_match) {
      for (size_t c = 0; c < wcols; ++c) {
        const std::string& wname = work_schema.GetColumn(c).Name().name;
        for (size_t c2 = c + 1; c2 < wcols; ++c2) {
          if (eq_ci_str(work_schema.GetColumn(c2).Name().name, wname)) {
            return InvalidArg("recursive CTE " + cte_name_ +
                              " cannot match duplicate column " + wname);
          }
        }
      }
    }
    auto ingest_rel = [&](const relational_detail::Relation& branch,
                          const SetOperationMatch& match, bool poll_cancel,
                          int64_t depth, SorterPtr& sorter,
                          relational_detail::Relation* target, size_t* tb,
                          uint64_t* cnt) -> Status {
      std::vector<size_t> remap;
      if (match.by_name || match.corresponding) {
        if (!match.columns.empty()) {
          for (const std::string& col : match.columns) {
            bool in_work = false;
            for (size_t c = 0; c < wcols; ++c) {
              if (eq_ci_str(work_schema.GetColumn(c).Name().name, col)) {
                in_work = true;
                break;
              }
            }
            if (!in_work) {
              return InvalidArg("recursive CTE " + cte_name_ +
                                " working table has no column " + col);
            }
          }
          for (size_t c = 0; c < wcols; ++c) {
            const std::string& wanted = work_schema.GetColumn(c).Name().name;
            const bool in_on = std::any_of(
                match.columns.begin(), match.columns.end(),
                [&](const std::string& col) { return eq_ci_str(col, wanted); });
            if (!in_on) {
              return InvalidArg("recursive CTE " + cte_name_ +
                                " cannot drop column " + wanted);
            }
          }
        }
        for (size_t c = 0; c < wcols; ++c) {
          const std::string& wname = work_schema.GetColumn(c).Name().name;
          for (size_t c2 = c + 1; c2 < wcols; ++c2) {
            if (eq_ci_str(work_schema.GetColumn(c2).Name().name, wname)) {
              return InvalidArg("recursive CTE " + cte_name_ +
                                " cannot match duplicate column " + wname);
            }
          }
        }
        remap.resize(wcols);
        std::vector<bool> matched_branch(branch.schema.ColumnCount(), false);
        for (size_t c = 0; c < wcols; ++c) {
          const std::string& wanted = work_schema.GetColumn(c).Name().name;
          if (wanted.empty()) {
            return InvalidArg("recursive CTE " + cte_name_ +
                              " needs named columns for BY NAME");
          }
          size_t found = branch.schema.ColumnCount();
          for (size_t bc = 0; bc < branch.schema.ColumnCount(); ++bc) {
            if (eq_ci_str(branch.schema.GetColumn(bc).Name().name, wanted)) {
              if (found != branch.schema.ColumnCount()) {
                return InvalidArg("recursive CTE " + cte_name_ +
                                  " duplicate column " + wanted);
              }
              found = bc;
            }
          }
          if (found == branch.schema.ColumnCount()) {
            return InvalidArg("recursive CTE " + cte_name_ +
                              " term has no column " + wanted);
          }
          matched_branch[found] = true;
          remap[c] = found;
        }
        if (match.by_name && !match.corresponding) {
          for (size_t bc = 0; bc < branch.schema.ColumnCount(); ++bc) {
            if (!matched_branch[bc]) {
              return InvalidArg(
                  "recursive CTE " + cte_name_ +
                  " produces a column the anchor does not name: " +
                  branch.schema.GetColumn(bc).Name().name);
            }
          }
        }
      }
      size_t iter = 0;
      return ForEachRowStatus(branch, [&](const Row& raw_row) -> Status {
        if (poll_cancel) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
        }
        Row aligned;
        const Row* src_row = &raw_row;
        if (!remap.empty()) {
          std::vector<Value> vals;
          vals.reserve(wcols);
          for (size_t c = 0; c < wcols; ++c) {
            vals.push_back(remap[c] < raw_row.values_.size()
                               ? raw_row.values_[remap[c]]
                               : Value());
          }
          aligned = Row(std::move(vals));
          src_row = &aligned;
        }
        ASSIGN_OR_RETURN(Row, coerced,
                         CoerceCteTermRow(*src_row, wcols, cte_name_,
                                          track_depth, work_schema, col_types,
                                          &target->schema, adopt_col));
        return ingest_row(std::move(coerced), depth, sorter, target, tb, cnt);
      });
    };
    for (const auto& entry : anchor_branches) {
      ASSIGN_OR_RETURN(relational_detail::Relation, branch,
                       entry.call.Invoke(*ctx->txn, parent));
      RETURN_IF_FAIL(ingest_rel(branch, entry.match, false, 0, anchor_sorter,
                                delta.get(), &cur_db, nullptr));
    }
    if (spilled && anchor_sorter != nullptr) {
      RETURN_IF_FAIL(MergeCteSpilledCandidates(ctx, anchor_sorter.get(), wcols,
                                               &reached, 0, delta.get(),
                                               &cur_db, nullptr, emit_row));
    }
    RETURN_IF_FAIL(delta->FinishSpill());

    converged = rec_branches.empty();
    for (size_t it = 0; !converged && it < kMaxIterations; ++it) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      const int64_t depth = static_cast<int64_t>(it) + 1;
      if (delta->TotalRows() == 0 ||
          (track_depth && depth > depth_spec_->upper)) {
        converged = true;
        break;
      }

      ClearCteExecRuntimeCaches(ctx->txn->execution_runtime());
      auto next_delta = std::make_shared<relational_detail::Relation>(
          ctx->txn->execution_runtime());
      next_delta->schema = work_schema;
      SorterPtr cand_sorter;
      uint64_t added = 0;
      for (const auto& entry : rec_branches) {
        ASSIGN_OR_RETURN(relational_detail::Relation, branch,
                         entry.call.Invoke(*ctx->txn, parent, nullptr, delta));
        RETURN_IF_FAIL(ingest_rel(branch, entry.match, true, depth, cand_sorter,
                                  next_delta.get(), &next_db, &added));
      }
      if (spilled && cand_sorter != nullptr) {
        RETURN_IF_FAIL(MergeCteSpilledCandidates(
            ctx, cand_sorter.get(), wcols, &reached, depth, next_delta.get(),
            &next_db, &added, emit_row));
      }
      RETURN_IF_FAIL(next_delta->FinishSpill());
      if (added == 0 && next_delta->TotalRows() == 0) {
        converged = true;
        break;
      }
      if (cur_db > 0) {
        delta_cache.Release(cur_db);
      }
      cur_db = next_db;
      next_db = 0;
      delta = std::move(next_delta);
      converged = track_depth && depth >= depth_spec_->upper;
    }
  }
  if (!converged) {
    return InvalidArg(
        "recursive CTE " + cte_name_ + " exceeded iteration limit (" +
        std::to_string(kMaxIterations) + ")" +
        (track_depth
             ? "; WITH DEPTH upper bound=" + std::to_string(depth_spec_->upper)
             : ""));
  }
  return finish_store();
}

StatusOr<bool> OocRecursiveCteSource::NextTile(PipelineContext* ctx,
                                               TileArena& arena, TileView* out,
                                               size_t max_rows) {
  out->Reset();
  if (!result_store_ || max_rows == 0) {
    return false;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (pending_offset_ >= pending_tile_.Size()) {
    pending_tile_.Reset();
    pending_offset_ = 0;
    const TileArena::Watermark mark = arena.Mark();
    TileView frame;
    StatusOr<bool> got_or = result_store_->NextTile(arena, &frame);
    if (!got_or.HasValue()) {
      frame.Reset();
      arena.Rewind(mark);
      return got_or.GetStatus();
    }
    if (!got_or.Value() || frame.Empty()) {
      frame.Reset();
      arena.Rewind(mark);
      result_store_.reset();
      return false;
    }
    if (frame.Size() <= max_rows) {
      *out = std::move(frame);
      return true;
    }
    const Status clone_st = CloneTileToPinned(frame, &pending_tile_);
    frame.Reset();
    arena.Rewind(mark);
    RETURN_IF_FAIL(clone_st);
  }
  const auto take = static_cast<uint32_t>(
      std::min<size_t>(pending_tile_.Size() - pending_offset_, max_rows));
  TileView slice = pending_tile_;
  RETURN_IF_FAIL(
      slice.SliceInPlace(static_cast<uint32_t>(pending_offset_), take, arena));
  pending_offset_ += take;
  if (pending_offset_ >= pending_tile_.Size()) {
    pending_tile_.Reset();
    pending_offset_ = 0;
  }
  *out = std::move(slice);
  return true;
}

void OocRecursiveCteSource::DumpExplain(std::ostream& out, int indent) const {
  const std::string pad = Pad(indent);
  out << pad << "RecursiveCteExecutor [" << cte_name_ << "]\n"
      << pad << "RecursiveUnion\n"
      << pad << "WorkTableScan [" << cte_name_ << "]\n";
}

// --- 5. OocApplySource ---

OocApplySource::OocApplySource(
    OocSetOpInputStream outer,
    std::optional<OocSetOpInputStream> inner_plan_stream, Schema outer_schema,
    std::shared_ptr<const SelectStatement> inner_query, std::string inner_alias,
    Expression predicate, JoinKind kind, Schema output_schema)
    : outer_(std::move(outer)),
      inner_plan_stream_(std::move(inner_plan_stream)),
      outer_schema_(std::move(outer_schema)),
      inner_query_(std::move(inner_query)),
      inner_alias_(std::move(inner_alias)),
      predicate_(std::move(predicate)),
      kind_(kind),
      output_schema_(std::move(output_schema)) {}

OocApplySource::~OocApplySource() {
  static_inner_store_.reset();
  active_inner_spill_.reset();
  active_inner_rows_.clear();
  active_inner_view_.reset();
  lru_index_.clear();
  lru_cache_.clear();
  ReleaseCache(grant_cache_, true);
  grant_guard_.reset();
}

Status OocApplySource::Open(PipelineContext* ctx) {
  txn_ = ctx->txn;
  budget_bytes_ = JoinBudget(ctx);
  cache_budget_bytes_ = std::max<size_t>(kMinJoinMemBudget, budget_bytes_ / 2);
  ResetGrantCache(ctx, grant_guard_, grant_cache_,
                  HalfRefillBytes(cache_budget_bytes_), true);
  lru_cache_.clear();
  lru_index_.clear();
  lru_bytes_ = active_inner_res_bytes_ = outer_idx_ = active_inner_chunk_idx_ =
      active_inner_idx_ = 0;
  outer_eof_ = has_outer_row_ = matched_any_ = reading_inner_spill_ = false;
  ResetWireTile(ctx, outer_arena_, outer_tile_, /*release=*/true);
  ResetWireTile(ctx, active_inner_arena_, active_inner_tile_, /*release=*/true);
  pending_out_.Release();
  cur_outer_row_ = Row{};
  cur_outer_pos_ = RowPosition{};
  active_inner_rows_.clear();
  active_inner_view_.reset();
  active_inner_spill_.reset();
  RETURN_IF_FAIL(OpenStream(ctx, outer_));
  allow_lru_cache_ =
      inner_query_ != nullptr && txn_ != nullptr &&
      !relational_detail::StatementContainsVolatileFunctionCached(
          txn_->execution_runtime(), *inner_query_);
  if (inner_query_ == nullptr && inner_plan_stream_.has_value() &&
      !static_inner_ready_) {
    static_inner_store_ =
        MakeSpillStore(ctx, cache_budget_bytes_, AlwaysSpill());
    RETURN_IF_FAIL(OpenStream(ctx, *inner_plan_stream_));
    bool ieof = false;
    TileArena pull_arena = MakePipelineWireArena();
    TileView itile;
    while (!ieof) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      ResetWireTile(ctx, pull_arena, itile);
      ASSIGN_OR_RETURN(bool, got,
                       PullStreamTile(ctx, inner_plan_stream_->source.get(),
                                      inner_plan_stream_->operators, pull_arena,
                                      &itile, kDefaultVectorSize, &ieof));
      if (!got || itile.Empty()) {
        break;
      }
      RETURN_IF_FAIL(static_inner_store_->AppendTile(itile));
    }
    ResetWireTile(ctx, pull_arena, itile, /*release=*/true);
    RETURN_IF_FAIL(static_inner_store_->Seal());
    inner_schema_ = inner_alias_.empty()
                        ? inner_plan_stream_->schema
                        : relational_detail::QualifySchema(
                              inner_plan_stream_->schema, inner_alias_);
    combined_schema_ = outer_schema_ + inner_schema_;
    static_inner_ready_ = true;
  }
  return Status::kSuccess;
}

StatusOr<bool> OocApplySource::NextTile(PipelineContext* ctx, TileArena& arena,
                                        TileView* out, size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  OutTileBuilder out_b(pending_out_, arena, output_schema_, max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  auto spill_active = [&](const std::vector<Row>& rows, bool force) -> Status {
    active_inner_spill_ = MakeSpillStore(ctx, cache_budget_bytes_, force);
    for (const Row& prev : rows) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      RETURN_IF_FAIL(active_inner_spill_->AppendRow(prev));
    }
    return Status::kSuccess;
  };
  auto start_spill_read = [&]() -> Status {
    RETURN_IF_FAIL(active_inner_spill_->Seal());
    RETURN_IF_FAIL(active_inner_spill_->ResetCursor());
    reading_inner_spill_ = true;
    return Status::kSuccess;
  };
  while (out_b.Size() < out_b.Cap()) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (!has_outer_row_) {
      ASSIGN_OR_RETURN(
          bool, ok,
          EnsureTileRow(ctx, outer_.source.get(), outer_.operators,
                        &outer_arena_, &outer_tile_, &outer_idx_, &outer_eof_));
      if (!ok) {
        ResetWireTile(ctx, active_inner_arena_, active_inner_tile_,
                      /*release=*/true);
        break;
      }
      const auto oi = static_cast<uint32_t>(outer_idx_);
      cur_outer_row_ = outer_tile_.RowAt(oi);
      cur_outer_pos_ = outer_tile_.PositionAt(oi);
      matched_any_ = reading_inner_spill_ = false;
      ReleaseCacheBytes(grant_cache_, active_inner_res_bytes_);
      active_inner_rows_.clear();
      active_inner_view_.reset();
      active_inner_spill_.reset();
      ResetWireTile(ctx, active_inner_arena_, active_inner_tile_);
      active_inner_idx_ = active_inner_chunk_idx_ = 0;
      if (inner_query_ != nullptr) {
        bool hit = false;
        const size_t h =
            allow_lru_cache_
                ? relational_detail::GroupKeyTransparentHash{}(cur_outer_row_)
                : 0;
        if (allow_lru_cache_) {
          for (auto [f, l] = lru_index_.equal_range(h); f != l; ++f) {
            if (EqualRowsExact(f->second->key, cur_outer_row_)) {
              active_inner_view_ = f->second->rows;
              if (std::next(f->second) != lru_cache_.end()) {
                lru_cache_.splice(lru_cache_.end(), lru_cache_, f->second);
              }
              hit = true;
              break;
            }
          }
        }
        if (!hit) {
          relational_detail::Scope scope{.row = &cur_outer_row_,
                                         .schema = &outer_schema_};
          ASSIGN_OR_RETURN(
              relational_detail::Relation, rel,
              ctx->subquery_executor(*txn_, *inner_query_, &scope));
          if (inner_schema_.ColumnCount() == 0) {
            inner_schema_ = inner_alias_.empty()
                                ? rel.schema
                                : relational_detail::QualifySchema(
                                      rel.schema, inner_alias_);
            combined_schema_ = outer_schema_ + inner_schema_;
          }
          size_t rb_sum = 0;
          if (AlwaysSpill()) {
            active_inner_spill_ =
                MakeSpillStore(ctx, cache_budget_bytes_, true);
          }
          ScopeExit undo([&]() {
            ReleaseCacheBytes(grant_cache_, rb_sum);
            active_inner_rows_.clear();
            active_inner_spill_.reset();
          });
          size_t iter = 0;
          RETURN_IF_FAIL(ForEachRowStatus(rel, [&](const Row& r) -> Status {
            RETURN_IF_FAIL(PollCancel(ctx, iter));
            if (active_inner_spill_ != nullptr) {
              return active_inner_spill_->AppendRow(r);
            }
            const size_t rb = EstimateRowMemoryBytes(r);
            if (WillAddExceedRaw(rb_sum, rb, cache_budget_bytes_) ||
                (grant_cache_.has_value() && !grant_cache_->Reserve(rb))) {
              ReleaseCacheBytes(grant_cache_, rb_sum);
              RETURN_IF_FAIL(spill_active(active_inner_rows_, false));
              FreeVec(active_inner_rows_);
              return active_inner_spill_->AppendRow(r);
            }
            RETURN_IF_FAIL(RunAllocSafeWithRollback(
                [&]() {
                  active_inner_rows_.push_back(r);
                  return Status::kSuccess;
                },
                [&]() {
                  if (grant_cache_.has_value()) {
                    grant_cache_->Release(rb);
                  }
                },
                "apply inner row alloc failed"));
            rb_sum += rb;
            return Status::kSuccess;
          }));
          undo.Release();
          if (active_inner_spill_ != nullptr) {
            RETURN_IF_FAIL(start_spill_read());
          } else if (!allow_lru_cache_) {
            active_inner_view_ = std::make_shared<const std::vector<Row>>(
                std::move(active_inner_rows_));
            active_inner_res_bytes_ = rb_sum;
          } else if (rb_sum <= cache_budget_bytes_) {
            const size_t extra = EstimateRowMemoryBytes(cur_outer_row_) + 64;
            const bool over =
                WillAddExceedRaw(rb_sum, extra, cache_budget_bytes_);
            const size_t eb = over ? cache_budget_bytes_ + 1 : rb_sum + extra;
            while (!lru_cache_.empty() &&
                   WillAddExceedRaw(lru_bytes_, eb, cache_budget_bytes_)) {
              auto v = lru_cache_.begin();
              lru_bytes_ -= v->bytes;
              ReleaseCacheBytes(grant_cache_, v->bytes);
              for (auto [vf, vl] = lru_index_.equal_range(v->key_hash);
                   vf != vl; ++vf) {
                if (vf->second == v) {
                  lru_index_.erase(vf);
                  break;
                }
              }
              lru_cache_.pop_front();
            }
            auto rows = std::make_shared<const std::vector<Row>>(
                std::move(active_inner_rows_));
            active_inner_view_ = rows;
            const size_t ovh = over ? 0 : extra;
            if (!over &&
                (!grant_cache_.has_value() || grant_cache_->Reserve(ovh))) {
              const Status st = RunAllocSafeWithRollback(
                  [&]() {
                    lru_cache_.push_back({.key = cur_outer_row_,
                                          .rows = rows,
                                          .bytes = eb,
                                          .key_hash = h});
                    lru_index_.emplace(h, std::prev(lru_cache_.end()));
                    return Status::kSuccess;
                  },
                  [&]() {
                    if (lru_cache_.size() > lru_index_.size()) {
                      lru_cache_.pop_back();
                    }
                    if (grant_cache_.has_value() && ovh > 0) {
                      grant_cache_->Release(ovh);
                    }
                  },
                  "apply lru cache alloc failed");
              if (st != Status::kSuccess) {
                ReleaseCacheBytes(grant_cache_, rb_sum);
                active_inner_view_.reset();
                return st;
              }
              lru_bytes_ += eb;
            } else {
              ReleaseCacheBytes(grant_cache_, rb_sum);
              if (!rows->empty()) {
                RETURN_IF_FAIL(spill_active(*rows, true));
                active_inner_view_.reset();
                rows.reset();
                RETURN_IF_FAIL(start_spill_read());
              }
            }
          }
        }
      } else if (static_inner_ready_) {
        RETURN_IF_FAIL(static_inner_store_->ResetCursor());
        reading_inner_spill_ = true;
      }
      // Publish outer row only after inner side finishes loading (#39488).
      ++outer_idx_;
      has_outer_row_ = true;
    }
    SpillableStore* store = active_inner_spill_ != nullptr
                                ? active_inner_spill_.get()
                                : static_inner_store_.get();
    size_t iter = 0;
    while (out_b.Size() < out_b.Cap()) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      Row ir_copy;
      const Row* ir = nullptr;
      if (reading_inner_spill_) {
        if (active_inner_chunk_idx_ >= active_inner_tile_.Size()) {
          ResetWireTile(ctx, active_inner_arena_, active_inner_tile_);
          active_inner_chunk_idx_ = 0;
          ASSIGN_OR_RETURN(
              bool, got,
              store->NextTile(active_inner_arena_, &active_inner_tile_));
          if (!got) {
            ResetWireTile(ctx, active_inner_arena_, active_inner_tile_,
                          /*release=*/true);
            reading_inner_spill_ = false;
            break;
          }
        }
        ir_copy = active_inner_tile_.RowAt(
            static_cast<uint32_t>(active_inner_chunk_idx_++));
        ir = &ir_copy;
      } else {
        if (active_inner_view_ == nullptr ||
            active_inner_idx_ >= active_inner_view_->size()) {
          break;
        }
        ir = &(*active_inner_view_)[active_inner_idx_++];
      }
      Row combined = cur_outer_row_ + *ir;
      if (predicate_) {
        ASSIGN_OR_RETURN(Value, v,
                         predicate_->TryEvaluate(combined, combined_schema_));
        if (v.IsNull() || !v.Truthy()) {
          if (kind_ == JoinKind::kRightOuter || kind_ == JoinKind::kFullOuter) {
            RETURN_IF_FAIL(out_b.AppendNullPadded(*ir, cur_outer_row_.Count(),
                                                  /*null_on_left=*/true,
                                                  cur_outer_pos_));
          }
          continue;
        }
      }
      matched_any_ = true;
      if (kind_ == JoinKind::kSemi || kind_ == JoinKind::kAnti) {
        if (kind_ == JoinKind::kSemi) {
          RETURN_IF_FAIL(out_b.Append(cur_outer_row_, cur_outer_pos_));
        }
        has_outer_row_ = false;
        break;
      }
      RETURN_IF_FAIL(out_b.Append(combined, cur_outer_pos_));
    }
    if (has_outer_row_ && !reading_inner_spill_ &&
        (active_inner_view_ == nullptr ||
         active_inner_idx_ >= active_inner_view_->size())) {
      const bool emit_unmatched =
          !matched_any_ &&
          (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter ||
           kind_ == JoinKind::kAnti);
      if (!emit_unmatched) {
        has_outer_row_ = false;
      } else if (out_b.Size() < out_b.Cap()) {
        has_outer_row_ = false;
        if (kind_ == JoinKind::kLeftOuter || kind_ == JoinKind::kFullOuter) {
          size_t ic = inner_schema_.ColumnCount();
          if (ic == 0 &&
              output_schema_.ColumnCount() > cur_outer_row_.Count()) {
            ic = output_schema_.ColumnCount() - cur_outer_row_.Count();
          }
          RETURN_IF_FAIL(out_b.AppendNullPadded(cur_outer_row_, ic,
                                                /*null_on_left=*/false,
                                                cur_outer_pos_));
        } else {
          RETURN_IF_FAIL(out_b.Append(cur_outer_row_, cur_outer_pos_));
        }
      }
    }
  }
  return out_b.Finish(out);
}

void OocApplySource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "ApplyExecutor [kind: " << static_cast<int>(kind_)
      << ", alias: " << inner_alias_ << "]\n";
  DumpStreamChain(out, indent + 2, true, outer_.source, outer_.operators);
}

// --- 6. OocSharedCteState / OocSharedCteSink / OocSharedCteSource ---

namespace {
[[nodiscard]] bool IsUncollatedVarcharTileColumn(
    const TileColumnView& col) noexcept {
  if (col.IsAllNull() ||
      (col.logical_type == ValueType::kNull && !col.is_heterogeneous)) {
    return true;
  }
  return col.logical_type == ValueType::kVarChar && !col.is_json &&
         !col.is_heterogeneous && !col.has_mixed_collation &&
         col.collation == Collation::kNone &&
         col.encoding != TileEncoding::kRowRef &&
         col.phys_type.kind == PhysTypeKind::kSlice16;
}
}  // namespace

void OocSharedCteState::ReleasePayload() noexcept {
  if (released.exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  published.store(false, std::memory_order_release);
  DropSpillSegments(spill_store, &spill_segments);
  std::vector<TileView>().swap(tiles);
  charges.clear();
  guard.reset();
}

size_t OocSharedCteState::HeldMemoryBytes() const noexcept {
  size_t total = 0;
  auto add_sat = [](size_t a, size_t b) noexcept {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    return b > kMax - a ? kMax : a + b;
  };
  for (const auto& c : charges) {
    total = add_sat(total, add_sat(c.HeldBytes(), c.CachedBytes()));
  }
  return total;
}

Status OocSharedCteState::SpillInMemoryToDisk(TransactionContext* txn) {
  if (released.load(std::memory_order_acquire)) {
    return Status::kSuccess;
  }
  if (!tiles.empty() && spill_segments.empty()) {
    if (spill_store == nullptr) {
      return InvalidArg("OocSharedCteState missing spill store");
    }
    SpillSegmentWriter writer(spill_store);
    RETURN_IF_FAIL(writer.EnsureOpen());
    std::string codec_buf;
    for (const TileView& tile : tiles) {
      if (txn != nullptr) {
        const Status tst = txn->txn_.CheckStatementTimeout();
        if (!tst.ok()) {
          writer.Abort();
          return tst;
        }
      }
      if (!tile.Empty()) {
        const Status wst = WriteTile(&writer, tile, &codec_buf);
        if (!wst.ok()) {
          writer.Abort();
          return wst;
        }
      }
    }
    ASSIGN_OR_RETURN(SpillSegmentId, seg_id, writer.Finish());
    spill_segments.push_back(seg_id);
    std::vector<TileView>().swap(tiles);
  }
  for (auto& c : charges) {
    c.ReleaseAll();
  }
  charges.clear();
  guard.reset();
  return Status::kSuccess;
}

OocSharedCteState::~OocSharedCteState() { ReleasePayload(); }

OocSharedCteSink::OocSharedCteSink(std::shared_ptr<OocSharedCteState> state,
                                   std::string label)
    : state_(std::move(state)), label_(std::move(label)) {}

OocSharedCteSink::~OocSharedCteSink() {
  for (WorkerBuf& w : workers_) {
    if (w.active_writer != nullptr) {
      w.active_writer->Abort();
      w.active_writer.reset();
    }
    if (w.grant_cache.has_value()) {
      w.grant_cache->ReleaseAll();
      w.grant_cache.reset();
    }
  }
  workers_.clear();
  guard_.reset();
}

Status OocSharedCteSink::Init(PipelineContext* ctx, size_t worker_count) {
  if (ctx == nullptr || state_ == nullptr) {
    return InvalidArg("OocSharedCteSink requires valid context and state");
  }
  state_->published.store(false, std::memory_order_relaxed);
  state_->released.store(false, std::memory_order_relaxed);
  state_->uncollated_varchar_cols.clear();
  const size_t wcount = std::max<size_t>(1, worker_count);
  auto* owner = state_->owner ? state_->owner : ctx;
  guard_.emplace(&owner->grant);
  workers_.clear();
  workers_.resize(wcount);
  const size_t ncols = state_->schema.ColumnCount();
  for (WorkerBuf& w : workers_) {
    w.grant_cache.emplace(&owner->grant);
    w.uncollated_varchar.assign(ncols, uint8_t{1});
  }
  return Status::kSuccess;
}

Status OocSharedCteSink::SpillWorker(PipelineContext* ctx, WorkerBuf* w) {
  if (w == nullptr) {
    return Status::kSuccess;
  }
  if (w->active_writer == nullptr) {
    auto* owner = state_->owner ? state_->owner : ctx;
    w->active_writer =
        std::make_unique<SpillSegmentWriter>(&owner->spill_store);
    RETURN_IF_FAIL(w->active_writer->EnsureOpen());
  }
  std::string codec_buf;
  for (TileView& tile : w->tiles) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (!tile.Empty()) {
      RETURN_IF_FAIL(WriteTile(w->active_writer.get(), tile, &codec_buf));
    }
  }
  w->tiles.clear();
  if (w->grant_cache.has_value()) {
    w->grant_cache->ReleaseAll();
  }
  w->spilled = true;
  return Status::kSuccess;
}

Status OocSharedCteSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                     const TileView& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= workers_.size()) {
    return InvalidArg("OocSharedCteSink worker_id out of range");
  }
  WorkerBuf& w = workers_[worker_id];
  w.rows += input.Size();
  const size_t ncols = input.ColumnCount();
  if (ncols != w.uncollated_varchar.size()) {
    std::ranges::fill(w.uncollated_varchar, uint8_t{0});
  } else {
    for (size_t c = 0; c < ncols; ++c) {
      if (w.uncollated_varchar[c] != 0 &&
          !IsUncollatedVarcharTileColumn(input.Col(static_cast<slot_t>(c)))) {
        w.uncollated_varchar[c] = 0;
      }
    }
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (!w.spilled && !AlwaysSpill()) {
    // Compact any selection and flatten encodings into an immutable,
    // BufferPin-owned tile so concurrent readers can slice with zero copy.
    // Billing stays solely on `w.grant_cache` (no double-charging).
    TileView copy;
    size_t alloc_bytes = 0;
    const Status clone_st =
        CloneTileToPinned(input, &copy, nullptr,
                          TileArenaBilling::kExternallyAccounted, &alloc_bytes);
    if (clone_st.ok()) {
      const size_t bytes = std::max(EstimateTileMemoryBytes(copy), alloc_bytes);
      if (w.grant_cache->Reserve(bytes)) {
        w.tiles.push_back(std::move(copy));
        return Status::kSuccess;
      }
    } else if (clone_st.GetCode() != StatusCode::kMemoryLimitExceeded) {
      return clone_st;
    }
  }
  if (!w.spilled) RETURN_IF_FAIL(SpillWorker(ctx, &w));
  std::string codec_buf;
  RETURN_IF_FAIL(WriteTile(w.active_writer.get(), input, &codec_buf));
  return Status::kSuccess;
}

Status OocSharedCteSink::OnSpillRequested(PipelineContext* ctx) {
  for (WorkerBuf& w : workers_) {
    if (!w.spilled) {
      RETURN_IF_FAIL(SpillWorker(ctx, &w));
    }
  }
  return Status::kSuccess;
}

Status OocSharedCteSink::OnSpillRequested(PipelineContext* ctx,
                                          size_t worker_id) {
  if (worker_id < workers_.size() && !workers_[worker_id].spilled) {
    return SpillWorker(ctx, &workers_[worker_id]);
  }
  return Status::kSuccess;
}

Status OocSharedCteSink::Combine(PipelineContext* ctx) {
  if (ctx == nullptr || state_ == nullptr) {
    return InvalidArg("OocSharedCteSink Combine requires valid context/state");
  }
  uint64_t total_rows = 0;
  bool any_spilled = false;
  for (const WorkerBuf& w : workers_) {
    total_rows += w.rows;
    any_spilled = any_spilled || w.spilled;
  }
  state_->total_rows = total_rows;
  const size_t ncols = state_->schema.ColumnCount();
  state_->uncollated_varchar_cols.assign(ncols, uint8_t{0});
  for (size_t c = 0; c < ncols; ++c) {
    const Column& col = state_->schema.GetColumn(static_cast<slot_t>(c));
    if (col.Type() != ValueType::kVarChar || col.GetCollation() != 0) {
      continue;
    }
    bool all_ok = true;
    for (const WorkerBuf& w : workers_) {
      if (w.rows == 0) continue;
      if (c >= w.uncollated_varchar.size() || w.uncollated_varchar[c] == 0) {
        all_ok = false;
        break;
      }
    }
    state_->uncollated_varchar_cols[c] = all_ok ? uint8_t{1} : uint8_t{0};
  }
  auto* owner = state_->owner ? state_->owner : ctx;
  state_->spill_store = &owner->spill_store;
  if (any_spilled) {
    for (WorkerBuf& w : workers_) {
      if (!w.spilled && !w.tiles.empty()) {
        RETURN_IF_FAIL(SpillWorker(ctx, &w));
      }
      if (w.active_writer != nullptr) {
        ASSIGN_OR_RETURN(SpillSegmentId, seg_id, w.active_writer->Finish());
        w.active_writer.reset();
        state_->spill_segments.push_back(seg_id);
      }
      if (w.grant_cache.has_value()) {
        w.grant_cache->ReleaseAll();
        w.grant_cache.reset();
      }
    }
    workers_.clear();
    guard_.reset();
    return Status::kSuccess;
  }
  // Transfer the reservations with the data. Releasing and reacquiring a
  // combined charge races with other consumers of the same grant.
  state_->guard = std::move(guard_);
  state_->charges.reserve(workers_.size());
  size_t count = 0;
  for (const auto& w : workers_) count += w.tiles.size();
  state_->tiles.reserve(count);
  for (auto& w : workers_) {
    w.grant_cache->FlushUnusedCache();
    state_->charges.push_back(std::move(*w.grant_cache));
    for (auto& tile : w.tiles) state_->tiles.push_back(std::move(tile));
  }
  workers_.clear();
  guard_.reset();
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSharedCteSink::Finalize(
    PipelineContext* /*ctx*/) {
  auto empty = std::make_shared<EmptyPipelineSource>();
  state_->published.store(true, std::memory_order_release);
  return empty;
}

OocSharedCteSource::OocSharedCteSource(
    std::shared_ptr<const OocSharedCteState> state, std::string label)
    : state_(std::move(state)), label_(std::move(label)) {
  if (state_ != nullptr) {
    state_->remaining_readers.fetch_add(1, std::memory_order_acq_rel);
  }
}

void OocSharedCteSource::MarkDone() noexcept {
  if (reader_released_ || state_ == nullptr) {
    return;
  }
  reader_released_ = true;
  if (state_->remaining_readers.fetch_sub(1, std::memory_order_acq_rel) == 1 &&
      state_->eager_release.load(std::memory_order_acquire) &&
      !state_->pinned_for_calls.load(std::memory_order_acquire) &&
      state_->published.load(std::memory_order_acquire)) {
    // No OocSharedCteSource remains and eager release was enabled only for
    // internal non-pinned states, so exclusive payload release is safe.
    const_cast<OocSharedCteState*>(state_.get())->ReleasePayload();
  }
}

OocSharedCteSource::~OocSharedCteSource() { MarkDone(); }

Status OocSharedCteSource::Open(PipelineContext* /*ctx*/) {
  chunk_cursors_.clear();
  serial_ = ChunkWorkerCursor{};
  if (state_)
    serial_.chunk_end = state_->tiles.empty() ? state_->spill_segments.size()
                                              : state_->tiles.size();
  return Status::kSuccess;
}

bool OocSharedCteSource::EmitsUncollatedVarchar(slot_t slot) const noexcept {
  if (!state_ || !state_->published.load(std::memory_order_acquire) ||
      state_->released.load(std::memory_order_acquire)) {
    return false;
  }
  return slot < state_->uncollated_varchar_cols.size() &&
         state_->uncollated_varchar_cols[slot] != 0;
}

bool OocSharedCteSource::SupportsParallelPull() const noexcept {
  return state_ &&
         (!state_->tiles.empty() || state_->spill_segments.size() > 1);
}

Status OocSharedCteSource::OpenParallel(PipelineContext* ctx,
                                        size_t worker_count) {
  RETURN_IF_FAIL(Open(ctx));
  const size_t wcount = std::max<size_t>(1, worker_count);
  // Each writer publishes a complete stream of frames. Split only at
  // segment boundaries so readers never share file offsets or partial rows.
  RETURN_IF_FAIL(RunAllocSafe([&] { chunk_cursors_.resize(wcount); }));
  const size_t total = serial_.chunk_end;
  for (size_t wi = 0; wi < wcount; ++wi) {
    chunk_cursors_[wi].chunk_idx = (wi * total) / wcount;
    chunk_cursors_[wi].chunk_end = ((wi + 1) * total) / wcount;
    chunk_cursors_[wi].row_in_chunk = 0;
  }
  return Status::kSuccess;
}

std::optional<size_t> OocSharedCteSource::MaxParallelWorkers(
    PipelineContext* /*ctx*/) {
  if (state_ == nullptr) {
    return size_t{1};
  }
  if (!state_->tiles.empty()) {
    return std::max<size_t>(1, state_->tiles.size());
  }
  return std::max<size_t>(1, state_->spill_segments.size());
}

StatusOr<bool> OocSharedCteSource::NextTile(PipelineContext* ctx,
                                            TileArena& arena, TileView* out,
                                            size_t max_rows) {
  return Read(ctx, serial_, arena, out, max_rows);
}

StatusOr<bool> OocSharedCteSource::Read(PipelineContext* ctx,
                                        ChunkWorkerCursor& wc, TileArena& arena,
                                        TileView* out, size_t max_rows) const {
  out->Reset();
  if (max_rows == 0 || state_ == nullptr) {
    return false;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (!state_->tiles.empty()) return ReadResident(wc, arena, out, max_rows);
  std::string codec_buf;
  while (wc.row_in_chunk == wc.leftover.Size()) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (!wc.reader) {
      if (wc.chunk_idx >= wc.chunk_end) return false;
      if (!state_->spill_store) return InvalidArg("missing CTE spill store");
      wc.reader = std::make_unique<SpillSegmentReader>(
          state_->spill_store, state_->spill_segments[wc.chunk_idx++]);
      RETURN_IF_FAIL(wc.reader->Open());
    }
    wc.leftover.Reset();
    wc.charge.ReleaseAll();
    wc.row_in_chunk = 0;
    const TileArena::Watermark mark = arena.Mark();
    TileView frame;
    StatusOr<bool> got_or =
        ReadTile(wc.reader.get(), arena, &frame, &codec_buf);
    if (!got_or.HasValue()) {
      frame.Reset();
      arena.Rewind(mark);
      return got_or.GetStatus();
    }
    if (!got_or.Value()) {
      frame.Reset();
      arena.Rewind(mark);
      wc.reader.reset();
      continue;
    }
    if (frame.Empty()) {
      frame.Reset();
      arena.Rewind(mark);
      continue;
    }
    if (frame.Size() <= max_rows) {
      *out = std::move(frame);
      return true;
    }
    TileView pinned_leftover;
    size_t alloc_bytes = 0;
    const Status clone_st =
        CloneTileToPinned(frame, &pinned_leftover, nullptr,
                          TileArenaBilling::kExternallyAccounted, &alloc_bytes);
    frame.Reset();
    arena.Rewind(mark);
    if (!clone_st.ok()) {
      return clone_st;
    }
    const size_t leftover_bytes =
        std::max(EstimateTileMemoryBytes(pinned_leftover), alloc_bytes);
    if (!wc.charge.TryAddWithReclaim(leftover_bytes)) {
      return Status::kMemoryLimitExceeded;
    }
    wc.leftover = std::move(pinned_leftover);
  }
  const auto n = static_cast<uint32_t>(
      std::min<size_t>(max_rows, wc.leftover.Size() - wc.row_in_chunk));
  TileView slice = wc.leftover;
  RETURN_IF_FAIL(
      slice.SliceInPlace(static_cast<uint32_t>(wc.row_in_chunk), n, arena));
  wc.row_in_chunk += n;
  if (wc.row_in_chunk == wc.leftover.Size()) {
    wc.leftover.Reset();
    wc.row_in_chunk = 0;
    wc.charge.ReleaseAll();
  }
  *out = std::move(slice);
  return true;
}

StatusOr<bool> OocSharedCteSource::NextTileParallel(PipelineContext* ctx,
                                                    size_t worker_id,
                                                    TileArena& arena,
                                                    TileView* out,
                                                    size_t max_rows) {
  if (worker_id >= chunk_cursors_.size()) {
    return InvalidArg("OocSharedCteSource worker_id out of range");
  }
  return Read(ctx, chunk_cursors_[worker_id], arena, out, max_rows);
}

StatusOr<bool> OocSharedCteSource::ReadResident(ChunkWorkerCursor& wc,
                                                TileArena& arena, TileView* out,
                                                size_t max_rows) const {
  while (wc.chunk_idx < wc.chunk_end && wc.chunk_idx < state_->tiles.size()) {
    const TileView& cur = state_->tiles[wc.chunk_idx];
    if (wc.row_in_chunk < cur.Size()) {
      const auto take = static_cast<uint32_t>(
          std::min<size_t>(cur.Size() - wc.row_in_chunk, max_rows));
      TileView slice = cur;
      RETURN_IF_FAIL(slice.SliceInPlace(static_cast<uint32_t>(wc.row_in_chunk),
                                        take, arena));
      wc.row_in_chunk += take;
      if (wc.row_in_chunk >= cur.Size()) {
        ++wc.chunk_idx;
        wc.row_in_chunk = 0;
      }
      *out = std::move(slice);
      return true;
    }
    ++wc.chunk_idx;
    wc.row_in_chunk = 0;
  }
  return false;
}

}  // namespace tinylamb
