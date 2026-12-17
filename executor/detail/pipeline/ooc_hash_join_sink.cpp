/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <ostream>
#include <ranges>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/join_hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/bytecode.hpp"
#include "expression/column_value.hpp"
#include "expression/unary_expression.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"

namespace tinylamb {
namespace {

using BatchCache = QueryMemoryGrant::LocalBatchCache;
using ConsumerGuard = QueryMemoryGrant::ActiveConsumerGuard;
using KeyMode = PipelineJoinHashIndex::KeyMode;
using ProbeState = OocAdaptiveHashProbeSource::ActiveProbeRowState;
using WriterPtr = std::unique_ptr<SpillSegmentWriter>;
using RfGroupPtr = std::shared_ptr<const RuntimeFilterGroup>;
using OpVec = std::vector<std::shared_ptr<PipelineOperator>>;
using Slots = std::vector<slot_t>;
using Spec = OocHashJoinSpec;
using JoinCtx = OocHashJoinContext;
using Ctx = PipelineContext;
using Vt = ValueType;
using Sc = StatusCode;
using BucketVec = std::vector<OocBuildSpillBucket>;

constexpr size_t kNil = PipelineJoinHashIndex::kNil;
constexpr SpillSegmentId kInvalidSeg = kInvalidSpillSegmentId;
constexpr size_t kGraceWriteBatchRows = 256;
constexpr size_t kGraceWriteBatchBytes = 16ULL << 10;
constexpr uint32_t kMaxGraceDepth = 8;
constexpr char kJoinNegativeIntTag = '\x7f';
constexpr size_t kSmallBuildThreshold = 64;
constexpr size_t kNestedLoopProbeLimit = 4;
constexpr size_t kAdaptiveParallelProbeLimit = size_t{1} << 15;
constexpr const char* kErrNoCtx =
    "spilled hash join requires a pipeline context";
constexpr const char* kErrNoFusedCtx =
    "spilled fused hash probe agg requires a context";

template <typename C>
void FreeContainer(C& c) noexcept {
  C().swap(c);
}
void ReleaseRows(std::vector<Row>& r, std::vector<RowPosition>& p) noexcept {
  FreeContainer(r);
  FreeContainer(p);
}
template <typename T>
BatchCache* CachePtr(T& c) noexcept {
  return c ? &*c : nullptr;
}
void ReleaseCache(BatchCache* c) noexcept {
  if (c != nullptr) {
    c->ReleaseAll();
  }
}
void FlushUnusedCache(BatchCache* c) noexcept {
  if (c != nullptr) {
    c->FlushUnusedCache();
  }
}
template <typename T>
void ResetCache(T& c) noexcept {
  if (c) {
    c->ReleaseAll();
    c.reset();
  }
}
void EnsureCache(Ctx* ctx, std::optional<BatchCache>& c, size_t min_b = 16384) {
  c.emplace(&ctx->grant,
            ComputeOocGrantRefillBytes(ctx->OperatorBudgetBytes(), min_b));
}
void InitJoinStore(Ctx* ctx, JoinCtx& jc, std::optional<ConsumerGuard>& g) {
  jc.spill_store = &ctx->spill_store;
  jc.spill_store_alive = ctx->spill_store.LifetimeToken();
  jc.any_null_safe = std::ranges::any_of(jc.spec.key_null_safe,
                                         [](bool safe) { return safe; });
  g.emplace(&ctx->grant);
}
std::shared_ptr<PipelineSource> EmptySource(const char* name) {
  return std::make_shared<ChunkVectorSource>(std::vector<DataChunk>{}, name);
}
void AdoptConsumerGuard(Ctx* ctx, std::optional<ConsumerGuard>& resident,
                        std::optional<ConsumerGuard>& dst) {
  if (dst.has_value()) {
    return;
  }
  if (resident.has_value()) {
    dst = std::exchange(resident, std::nullopt);
  } else if (ctx != nullptr) {
    dst.emplace(&ctx->grant);
  }
}
inline Status PollCancel(const Ctx* ctx, uint64_t iter,
                         uint64_t mask = 4095U) noexcept {
  return (iter & mask) == 0 ? CheckOocCancel(ctx) : Status::kSuccess;
}
const Slots& BuildCols(const Spec& s) noexcept {
  return s.build_left ? s.left_cols : s.right_cols;
}
const Slots& ProbeCols(const Spec& s) noexcept {
  return s.build_left ? s.right_cols : s.left_cols;
}
const Schema& BuildSchema(const Spec& s) noexcept {
  return s.build_left ? s.left_schema : s.right_schema;
}
const Schema& ProbeSchema(const Spec& s) noexcept {
  return s.build_left ? s.right_schema : s.left_schema;
}
const std::vector<bool>* NullSafePtr(const Spec& s, bool any) noexcept {
  return any ? &s.key_null_safe : nullptr;
}
bool IsExistenceJoin(JoinKind k) noexcept {
  return k == JoinKind::kSemi || k == JoinKind::kAnti ||
         k == JoinKind::kNullAwareAnti;
}
bool IsIntOrDate(Vt t) noexcept { return t == Vt::kInt64 || t == Vt::kDate; }
bool IsDirectIntCol(const ColumnVector& cv, Vt t, size_t n) noexcept {
  return cv.Type() == t && !cv.IsUnsigned() && !cv.IsHeterogeneous() &&
         cv.IntegerData().size() >= n;
}
bool IsDirectStrCol(const ColumnVector& cv, size_t n) noexcept {
  return cv.Type() == Vt::kVarChar && !cv.IsHeterogeneous() &&
         cv.StringSlices().size() >= n;
}
size_t RowMemBytes(const Row& r) noexcept {
  return EstimateRowMemoryBytes(r) + sizeof(RowPosition);
}
size_t ActiveBudget(const JoinCtx& jc, const Ctx* ctx,
                    size_t fallback = 0) noexcept {
  if (jc.planned_budget_bytes > 0) {
    return jc.planned_budget_bytes;
  }
  return ctx != nullptr ? ctx->OperatorBudgetBytes() : fallback;
}
size_t PerWorkerBudget(size_t budget, size_t workers) noexcept {
  return workers > 1 ? std::max<size_t>(size_t{16} << 10, budget / workers)
                     : budget;
}
bool CanCheckRf(const JoinCtx& jc, const Slots& pcols) noexcept {
  return jc.runtime_filter != nullptr && !jc.dynamic_filter_published &&
         pcols.size() == 1;
}
bool IsEmptyInnerBuild(const JoinCtx& jc) noexcept {
  return jc.spec.kind == JoinKind::kInner && jc.finalized &&
         jc.build_total_rows == 0;
}
bool IsNullAntiEmpty(const JoinCtx& jc) noexcept {
  return jc.spec.kind == JoinKind::kNullAwareAnti && jc.build_has_null_key;
}
std::string IndentPad(int n) {
  std::string s(static_cast<size_t>(std::max(0, n)), ' ');
  return s;
}
template <typename Node>
void EmitExplainNode(const Node& node, std::ostream& out, int indent,
                     bool is_dump) {
  if (is_dump) {
    node.DumpExplain(out, indent);
  } else {
    node.Explain(out, indent);
  }
}
void AbortWriters(std::vector<WriterPtr>& writers,
                  std::vector<DataChunk>& chunks) noexcept {
  for (WriterPtr& w : writers) {
    if (w != nullptr) {
      w->Abort();
    }
  }
  writers.clear();
  chunks.clear();
}
void ClearSemiDomain(JoinCtx& jc) noexcept {
  jc.semi_probe_domain.reset();
  jc.semi_probe_runtime_filter.reset();
  FreeContainer(jc.semi_kept_ordinals);
  jc.semi_domain_grant_cache.reset();
  jc.semi_domain_guard.reset();
}
void DropBuckets(SpillStore* store, BucketVec& buckets) noexcept {
  for (OocBuildSpillBucket& b : buckets) {
    DropSpillSegments(store, &b.segment_ids);
  }
}
void DropSegmentsIfAlive(SpillStore* store,
                         const SpillStore::LifetimeTokenHandle& alive,
                         std::span<const SpillSegmentId> segs) noexcept {
  for (const SpillSegmentId seg : segs) {
    SpillStore::DropSegmentIfAlive(store, alive, seg);
  }
}
template <typename Vec>
Status ReservePairs(Vec& pairs, size_t n) {
  return RunAllocSafe([&]() { ReserveGeometric(pairs, n); },
                      "Grace hash join pending_pairs_ out of memory",
                      Sc::kMemoryLimitExceeded,
                      "Grace hash join pending_pairs_ buffer is too large");
}
uint64_t HashInt64Key(int64_t k) noexcept {
  return MixJoinHash(static_cast<uint64_t>(k));
}
uint64_t HashBytesKey(std::string_view k) noexcept {
  return MixJoinHash(Fnv1a64(k));
}
bool ContainsUnmatchableNaN(const Value& v) {
  if (v.type == Vt::kDouble) {
    return std::isnan(v.value.double_value);
  }
  return v.type == Vt::kArray &&
         std::ranges::any_of(v.ArrayElements(), ContainsUnmatchableNaN);
}

uint64_t BSwap64(uint64_t v) { return __builtin_bswap64(v); }

void AppendMemcomparableBytes(char tag, std::string_view s, std::string* out) {
  out->push_back(tag);
  if (s.empty()) {
    out->append(9, '\0');
    return;
  }
  for (size_t i = 0;; i += 8) {
    const size_t rem = s.size() - i;
    if (rem >= 9) {
      out->append(s.substr(i, 8));
      out->push_back('\x09');
    } else {
      out->append(s.substr(i, rem));
      out->append(8 - rem, '\0');
      out->push_back(static_cast<char>(((s.size() - 1) % 8) + 1));
      return;
    }
  }
}

void AppendJoinComparableVarCharBytes(std::string_view s, std::string* out,
                                      bool force_ci) {
  std::string folded;
  if (force_ci) {
    folded = FoldCaseForCollation(s);
    s = folded;
  }
  AppendMemcomparableBytes(static_cast<char>(ValueType::kVarChar), s, out);
}

void AppendBe64(uint64_t be, std::string* out, uint8_t xor_byte0 = 0) {
  std::array<char, 8> buf{};
  std::memcpy(buf.data(), &be, buf.size());
  buf[0] = static_cast<char>(static_cast<uint8_t>(buf[0]) ^ xor_byte0);
  out->append(buf.data(), buf.size());
}

template <typename Fn, typename R>
R DispatchIntCmp(BinaryOperation op, Fn&& fn, R fallback) {
  switch (op) {
    case BinaryOperation::kEquals:
      return fn(std::equal_to<>{});
    case BinaryOperation::kNotEquals:
      return fn(std::not_equal_to<>{});
    case BinaryOperation::kLessThan:
      return fn(std::less<>{});
    case BinaryOperation::kLessThanEquals:
      return fn(std::less_equal<>{});
    case BinaryOperation::kGreaterThan:
      return fn(std::greater<>{});
    case BinaryOperation::kGreaterThanEquals:
      return fn(std::greater_equal<>{});
    default:
      return fallback;
  }
}

[[nodiscard]] bool EvalSimpleIntCompare(int64_t lhs, BinaryOperation op,
                                        int64_t rhs) noexcept {
  return DispatchIntCmp(op, [&](auto cmp) { return cmp(lhs, rhs); }, false);
}

void AppendJoinComparableValue(const Value& v, std::string* out,
                               bool force_ci = false) {
  switch (v.type) {
    case ValueType::kInt64:
      out->push_back((!v.IsUnsigned() && v.value.int_value < 0)
                         ? kJoinNegativeIntTag
                         : static_cast<char>(ValueType::kInt64));
      AppendBe64(BSwap64(static_cast<uint64_t>(v.value.int_value)), out);
      break;
    case ValueType::kDate:
      out->push_back(static_cast<char>(v.type));
      AppendBe64(BSwap64(static_cast<uint64_t>(v.value.int_value)), out, 0x80);
      break;
    case ValueType::kVarChar:
      AppendJoinComparableVarCharBytes(
          v.value.varchar_value, out,
          (force_ci || v.IsCaseInsensitive()) && !v.IsInterval());
      break;
    case ValueType::kBytes:
      AppendMemcomparableBytes(static_cast<char>(8), v.value.varchar_value,
                               out);
      break;
    case ValueType::kDouble: {
      out->push_back(static_cast<char>(ValueType::kDouble));
      double d = v.value.double_value;
      d = std::isnan(d) ? std::numeric_limits<double>::quiet_NaN()
                        : (d == 0.0 ? 0.0 : d);
      uint64_t bits = 0;
      std::memcpy(&bits, &d, sizeof(bits));
      const uint64_t be = BSwap64(bits);
      AppendBe64((0 <= d) ? (be | 0x80) : ~be, out);
      break;
    }
    case ValueType::kArray:
    case ValueType::kStruct:
    case ValueType::kNumeric:
      out->append(v.EncodeMemcomparableFormat());
      break;
    case ValueType::kNull:
      break;
  }
}

struct ExtractedJoinKey {
  bool valid{false};
  bool has_non_safe_null{false};
  uint64_t hash{0};
  int64_t int_key{0};
};

ExtractedJoinKey ExtractJoinKey(
    const Row& row, const Slots& cols, KeyMode mode, Vt int_type,
    std::string* byte_out, const std::vector<bool>* null_safe,
    bool any_null_safe, const std::vector<uint8_t>* force_ci_cols = nullptr,
    bool force_all_varchar_ci = false) {
  ExtractedJoinKey res;
  if (mode == KeyMode::kInt64 && !any_null_safe && cols.size() == 1) {
    const slot_t col = cols[0];
    if (col >= row.Count() || row[col].IsNull()) {
      res.has_non_safe_null = true;
      return res;
    }
    const Value& v = row[col];
    // Reject cross-type keys and UINT64 >= 2^63 (shares bits with neg INT64).
    if (v.type == int_type && (!v.IsUnsigned() || v.value.int_value >= 0)) {
      res.valid = true;
      res.int_key = v.value.int_value;
      res.hash = HashInt64Key(v.value.int_value);
    }
    return res;
  }

  byte_out->clear();
  bool saw_null = false, saw_nan = false;
  for (size_t i = 0; i < cols.size(); ++i) {
    const slot_t c = cols[i];
    const Value& v = (c < row.Count()) ? row[c] : Value();
    const bool safe =
        null_safe != nullptr && i < null_safe->size() && (*null_safe)[i];
    if (v.IsNull()) {
      if (safe) {
        byte_out->push_back('\0');
      } else {
        saw_null = true;
      }
      continue;
    }
    // Keep scanning after NaN so a later non-safe NULL is still recorded.
    if (!safe && ContainsUnmatchableNaN(v)) {
      saw_nan = true;
      continue;
    }
    if (saw_null) {
      continue;
    }
    if (any_null_safe) {
      byte_out->push_back('\1');
    }
    if (safe && v.type == Vt::kDouble && std::isnan(v.value.double_value)) {
      byte_out->append(Value(std::numeric_limits<double>::quiet_NaN())
                           .EncodeMemcomparableFormat());
    } else {
      const bool force_ci =
          force_all_varchar_ci ||
          (force_ci_cols != nullptr && i < force_ci_cols->size() &&
           (*force_ci_cols)[i] != 0U);
      AppendJoinComparableValue(v, byte_out, force_ci);
    }
  }
  res.has_non_safe_null = saw_null;
  if (!saw_null && !saw_nan) {
    res.valid = true;
    res.hash = HashBytesKey(*byte_out);
  }
  return res;
}

uint64_t PartitionHashForRow(const Row& row, const Slots& cols,
                             const std::vector<bool>* null_safe,
                             bool any_null_safe, std::string* scratch) {
  const ExtractedJoinKey k =
      ExtractJoinKey(row, cols, KeyMode::kBytes, Vt::kNull, scratch, null_safe,
                     any_null_safe, nullptr, /*force_all_varchar_ci=*/true);
  return k.valid ? k.hash : 0ULL;
}

StatusOr<bool> EvalResidual(const OocHashJoinSpec& spec, const Row& left,
                            const Row& right, Row* combined_out = nullptr) {
  if (!spec.residual_predicate) {
    return true;
  }
  Row combined = left + right;
  const Schema& schema = spec.residual_schema.ColumnCount() == combined.Count()
                             ? spec.residual_schema
                             : Schema();
  ASSIGN_OR_RETURN(Value, v,
                   spec.residual_predicate->TryEvaluate(combined, schema));
  const bool pass = relational_detail::Truthy(v);
  if (pass && combined_out != nullptr) {
    *combined_out = std::move(combined);
  }
  return pass;
}

void EmitUnmatchedProbeTuple(const Spec& spec, const Row& probe_row,
                             const RowPosition& probe_pos, DataChunk* out) {
  if (IsExistenceJoin(spec.kind)) {
    out->Append(probe_row, probe_pos);
    return;
  }
  AppendNullPaddedRowToChunk(out, probe_row, BuildSchema(spec).ColumnCount(),
                             spec.build_left,
                             spec.build_left ? RowPosition() : probe_pos);
}

bool KeepProbeUnmatched(const Spec& s) noexcept {
  if (s.build_left) {
    return s.kind == JoinKind::kRightOuter || s.kind == JoinKind::kFullOuter;
  }
  return s.kind == JoinKind::kLeftOuter || s.kind == JoinKind::kFullOuter ||
         s.kind == JoinKind::kAnti || s.kind == JoinKind::kNullAwareAnti;
}

bool KeepBuildUnmatched(const Spec& s) noexcept {
  return s.kind == JoinKind::kFullOuter ||
         s.kind ==
             (s.build_left ? JoinKind::kLeftOuter : JoinKind::kRightOuter);
}

Status MarkBit(std::vector<uint8_t>* bits, uint64_t idx) {
  if (bits == nullptr || bits->empty()) {
    return Status::kSuccess;
  }
  const uint64_t byte = idx >> 3;
  if (byte >= bits->size()) {
    return StatusError(StatusCode::kCorrupt,
                       "spill join probe row exceeds match bitmap");
  }
  (*bits)[static_cast<size_t>(byte)] |= static_cast<uint8_t>(1U << (idx & 7U));
  return Status::kSuccess;
}

[[nodiscard]] bool TestBit(const std::vector<uint8_t>* bits, uint64_t idx) {
  const uint64_t byte = idx >> 3;
  if (bits == nullptr || byte >= bits->size()) {
    return false;
  }
  return ((*bits)[static_cast<size_t>(byte)] &
          static_cast<uint8_t>(1U << (idx & 7U))) != 0;
}

Status StepActiveProbeRow(const OocHashJoinSpec& spec,
                          const PipelineJoinHashIndex& index,
                          const std::vector<Row>& build_rows,
                          const std::vector<RowPosition>& build_positions,
                          std::vector<uint8_t>* build_matched,
                          bool chunked_skew_mode, uint64_t build_total_rows,
                          std::vector<uint8_t>* probe_matched_bits,
                          ProbeState* state, DataChunk* out, size_t max_rows) {
  const bool exist = IsExistenceJoin(spec.kind);
  const bool reuse_combined = spec.residual_predicate && !exist;
  size_t chain_iter = 0;
  while (state->next_entry != kNil && out->Size() < max_rows) {
    RETURN_IF_FAIL(PollCancel(nullptr, chain_iter++));
    const size_t bi = index.RowIndex(state->next_entry);
    state->next_entry = index.ChainNext(state->next_entry);
    const Row& brow = build_rows[bi];
    const Row& left_r = spec.build_left ? brow : state->row;
    const Row& right_r = spec.build_left ? state->row : brow;
    Row residual_combined;
    ASSIGN_OR_RETURN(
        bool, pass,
        EvalResidual(spec, left_r, right_r,
                     reuse_combined ? &residual_combined : nullptr));
    if (!pass) {
      continue;
    }
    state->matched_any = true;
    if (build_matched != nullptr && !build_matched->empty()) {
      std::atomic_ref<uint8_t> slot((*build_matched)[bi]);
      if (slot.load(std::memory_order_relaxed) == 0) {
        slot.store(1, std::memory_order_relaxed);
      }
    }
    if (chunked_skew_mode && spec.kind != JoinKind::kSemi) {
      RETURN_IF_FAIL(MarkBit(probe_matched_bits, state->gidx));
    }
    if (exist) {
      if (spec.kind == JoinKind::kSemi &&
          (!chunked_skew_mode || !TestBit(probe_matched_bits, state->gidx))) {
        if (chunked_skew_mode) {
          RETURN_IF_FAIL(MarkBit(probe_matched_bits, state->gidx));
        }
        out->Append(state->row, state->pos);
      }
      state->next_entry = kNil;
      break;
    }
    const RowPosition emit_pos =
        spec.build_left ? build_positions[bi] : state->pos;
    if (reuse_combined) {
      out->Append(std::move(residual_combined), emit_pos);
    } else {
      AppendCombinedRowToChunk(out, left_r, right_r, emit_pos);
    }
  }
  if (state->next_entry != kNil) {
    return Status::kSuccess;
  }
  if (!chunked_skew_mode && !state->matched_any && KeepProbeUnmatched(spec) &&
      (spec.kind != JoinKind::kNullAwareAnti || !state->has_non_safe_null ||
       build_total_rows == 0)) {
    if (out->Size() >= max_rows) {
      return Status::kSuccess;
    }
    EmitUnmatchedProbeTuple(spec, state->row, state->pos, out);
  }
  state->Reset();
  return Status::kSuccess;
}

constexpr uint32_t kTupleNil = std::numeric_limits<uint32_t>::max();

void BuildTupleJoinIndexFromCollection(OocHashJoinContext& jc,
                                       ooc::TupleDataCollection collection) {
  const Spec& spec = jc.spec;
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  const size_t bn = collection.RowCount();
  if (bn == 0 || bn > std::numeric_limits<uint32_t>::max() - 1) {
    return;
  }
  std::vector<const uint8_t*> ptrs;
  collection.BuildRowIndex(&ptrs);

  // Build 16-bit salted open-chaining hash table over TupleDataCollection.
  size_t nbuckets = 16;
  while (nbuckets < bn * 2) {
    nbuckets <<= 1;
  }
  const size_t mask = nbuckets - 1;
  std::vector<uint32_t> heads(nbuckets, kTupleNil);
  std::vector<uint32_t> next(bn, kTupleNil);
  std::vector<uint16_t> salt(bn, 0);
  std::vector<size_t> bkey_cols(bcols.begin(), bcols.end());
  std::vector<size_t> pkey_cols(pcols.begin(), pcols.end());

  std::vector<uint64_t> hashes;
  std::vector<uint8_t> has_null;
  size_t row_base = 0;
  DataChunk blk;
  for (size_t b = 0; b < collection.BlockCount(); ++b) {
    collection.ScatterBlockToChunk(b, &blk);
    const size_t cnt = blk.Size();
    hashes.resize(cnt);
    has_null.resize(cnt);
    ooc::HashTupleKeys(blk, bkey_cols, hashes.data(), has_null.data());
    for (size_t i = 0; i < cnt; ++i) {
      if (has_null[i] != 0) {
        jc.build_has_null_key = true;
        continue;
      }
      const uint32_t rid = static_cast<uint32_t>(row_base + i);
      const uint64_t h = hashes[i];
      salt[rid] = static_cast<uint16_t>(h >> 48);
      const size_t bucket = static_cast<size_t>(h) & mask;
      next[rid] = heads[bucket];
      heads[bucket] = rid;
    }
    row_base += cnt;
  }

  jc.build_tuples.emplace(std::move(collection));
  jc.build_tuple_ptrs = std::move(ptrs);
  jc.tuple_ht_heads = std::move(heads);
  jc.tuple_ht_next = std::move(next);
  jc.tuple_ht_salt = std::move(salt);
  jc.tuple_build_keys = std::move(bkey_cols);
  jc.tuple_probe_keys = std::move(pkey_cols);
  jc.tuple_index_ready = true;
}

void TryBuildTupleJoinIndex(OocHashJoinContext& jc) {
  const Spec& spec = jc.spec;
  if (jc.build_chunk.has_value() || jc.build_rows.empty() || jc.any_null_safe ||
      spec.residual_predicate != nullptr) {
    return;
  }
  const bool is_semi = (spec.kind == JoinKind::kSemi && !spec.build_left);
  const bool is_anti =
      !spec.build_left &&
      (spec.kind == JoinKind::kAnti ||
       (spec.kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_outer =
      (spec.kind == JoinKind::kLeftOuter ||
       spec.kind == JoinKind::kRightOuter || spec.kind == JoinKind::kFullOuter);
  if (spec.kind != JoinKind::kInner && !is_semi && !is_anti && !is_outer) {
    return;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  if (bcols.empty() || bcols.size() != pcols.size()) {
    return;
  }
  for (uint8_t ci : jc.build_key_ci) {
    if (ci != 0) {
      return;
    }
  }
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  if (bschema.ColumnCount() == 0 ||
      !ooc::TupleRowLayout::CanRepresent(bschema)) {
    return;
  }
  for (size_t k = 0; k < bcols.size(); ++k) {
    if (bcols[k] >= bschema.ColumnCount() ||
        pcols[k] >= pschema.ColumnCount()) {
      return;
    }
    const Column& bc = bschema.GetColumn(bcols[k]);
    const Column& pc = pschema.GetColumn(pcols[k]);
    if (bc.Type() != pc.Type() || bc.IsUnsigned() != pc.IsUnsigned() ||
        bc.GetCollation() != 0 || pc.GetCollation() != 0) {
      return;
    }
  }
  ooc::TupleRowLayout layout;
  if (!layout.Initialize(bschema)) {
    return;
  }
  ooc::TupleDataCollection collection(layout);
  DataChunk tmp(bschema, std::min<size_t>(jc.build_rows.size(), 1024));
  for (const Row& r : jc.build_rows) {
    if (r.Count() != bschema.ColumnCount()) {
      return;
    }
    tmp.Append(r);
    if (tmp.Size() >= 1024) {
      if (!collection.AppendChunk(tmp)) {
        return;
      }
      tmp.Reset();
    }
  }
  if (!tmp.Empty() && !collection.AppendChunk(tmp)) {
    return;
  }
  BuildTupleJoinIndexFromCollection(jc, std::move(collection));
}

bool CanProbeTupleBatch(const JoinCtx& jc, const DataChunk& probe_chunk,
                        const DataChunk& /*out_chunk*/) noexcept {
  if (!jc.tuple_index_ready || !jc.build_tuples.has_value() ||
      jc.build_tuple_ptrs.empty() ||
      !ooc::TupleRowLayout::CanRepresent(probe_chunk)) {
    return false;
  }
  const auto& bl = jc.build_tuples->Layout();
  for (size_t k = 0; k < jc.tuple_probe_keys.size(); ++k) {
    const size_t pc = jc.tuple_probe_keys[k];
    const size_t bc = jc.tuple_build_keys[k];
    if (pc >= probe_chunk.ColumnCount()) {
      return false;
    }
    const ColumnVector& pcol = probe_chunk.ColumnAt(pc);
    if (pcol.Type() != ValueType::kNull &&
        (pcol.Type() != bl.TypeAt(bc) ||
         pcol.IsUnsigned() != bl.IsUnsignedAt(bc))) {
      return false;
    }
  }
  return true;
}

template <typename Stats = JoinCtx>
void ProbeTupleBatch(const JoinCtx& jc, const DataChunk& probe_chunk,
                     size_t max_rows, size_t* rcur, size_t* ccur,
                     std::vector<uint32_t>* psel,
                     std::vector<const uint8_t*>* bptrs_out, DataChunk* out,
                     Stats* stats = nullptr, bool count_matches = false,
                     std::vector<uint8_t>* build_matched = nullptr) {
  if (!jc.tuple_index_ready || *rcur >= probe_chunk.Size() ||
      out->Size() >= max_rows) {
    return;
  }
  const size_t n = probe_chunk.Size();
  const size_t cap = max_rows - out->Size();
  const auto& bl = jc.build_tuples->Layout();
  const size_t mask = jc.tuple_ht_heads.size() - 1;
  const JoinKind kind = jc.spec.kind;
  const bool is_semi = (kind == JoinKind::kSemi && !jc.spec.build_left);
  const bool is_anti =
      !jc.spec.build_left &&
      (kind == JoinKind::kAnti ||
       (kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_probe_outer = KeepProbeUnmatched(jc.spec);

  std::vector<uint64_t> hashes(n);
  std::vector<uint8_t> has_null(n);
  ooc::HashTupleKeys(probe_chunk, jc.tuple_probe_keys, hashes.data(),
                     has_null.data());

  psel->clear();
  bptrs_out->clear();
  psel->reserve(std::min(cap, n - *rcur));
  if (!is_semi && !is_anti) {
    bptrs_out->reserve(std::min(cap, n - *rcur));
  }

  const size_t start_r = *rcur;
  size_t r = start_r;
  uint32_t cur_entry =
      (*ccur == kNil) ? kTupleNil : static_cast<uint32_t>(*ccur);
  uint64_t matched_count = 0;

  while (r < n && psel->size() < cap) {
    if (has_null[r] != 0) {
      if (is_anti) {
        if (kind == JoinKind::kAnti) {
          psel->push_back(static_cast<uint32_t>(r));
          ++matched_count;
        }
      } else if (is_probe_outer) {
        psel->push_back(static_cast<uint32_t>(r));
        bptrs_out->push_back(nullptr);
      }
      ++r;
      cur_entry = kTupleNil;
      continue;
    }
    const uint64_t h = hashes[r];
    const uint16_t salt = static_cast<uint16_t>(h >> 48);
    const bool resumed = (cur_entry != kTupleNil);
    if (!resumed) {
      cur_entry = jc.tuple_ht_heads[static_cast<size_t>(h) & mask];
    }
    if (is_semi || is_anti) {
      bool found = false;
      while (cur_entry != kTupleNil) {
        if (jc.tuple_ht_salt[cur_entry] == salt &&
            ooc::TupleRowKeysEqual(bl, jc.build_tuple_ptrs[cur_entry],
                                   probe_chunk, r, jc.tuple_build_keys,
                                   jc.tuple_probe_keys)) {
          found = true;
          break;
        }
        cur_entry = jc.tuple_ht_next[cur_entry];
      }
      if ((is_semi && found) || (is_anti && !found)) {
        psel->push_back(static_cast<uint32_t>(r));
        ++matched_count;
      }
      ++r;
      cur_entry = kTupleNil;
      continue;
    }
    // Inner / probe-outer join: emit all matching build tuples up to `cap`.
    bool matched = resumed;
    while (cur_entry != kTupleNil && psel->size() < cap) {
      if (jc.tuple_ht_salt[cur_entry] == salt &&
          ooc::TupleRowKeysEqual(bl, jc.build_tuple_ptrs[cur_entry],
                                 probe_chunk, r, jc.tuple_build_keys,
                                 jc.tuple_probe_keys)) {
        psel->push_back(static_cast<uint32_t>(r));
        bptrs_out->push_back(jc.build_tuple_ptrs[cur_entry]);
        if (build_matched != nullptr && !build_matched->empty()) {
          std::atomic_ref<uint8_t> slot((*build_matched)[cur_entry]);
          if (slot.load(std::memory_order_relaxed) == 0) {
            slot.store(1, std::memory_order_relaxed);
          }
        }
        ++matched_count;
        matched = true;
      }
      cur_entry = jc.tuple_ht_next[cur_entry];
    }
    if (cur_entry == kTupleNil) {
      if (is_probe_outer && !matched) {
        psel->push_back(static_cast<uint32_t>(r));
        bptrs_out->push_back(nullptr);
      }
      ++r;
    }
  }
  *rcur = r;
  *ccur = (cur_entry == kTupleNil) ? kNil : static_cast<size_t>(cur_entry);

  if (stats != nullptr) {
    stats->actual_probe_rows += static_cast<uint64_t>(r - start_r);
    if (count_matches) {
      stats->join_matches += matched_count;
    }
  }
  if (psel->empty()) {
    return;
  }
  if (is_semi || is_anti) {
    out->AppendGather(probe_chunk, psel->data(), psel->size());
    return;
  }
  DataChunk b_out;
  jc.build_tuples->GatherRowsToChunk(*bptrs_out, &b_out);
  DataChunk p_out;
  p_out.AppendGather(probe_chunk, psel->data(), psel->size());
  const DataChunk& left = jc.spec.build_left ? b_out : p_out;
  const DataChunk& right = jc.spec.build_left ? p_out : b_out;
  std::vector<ColumnVector> cols;
  cols.reserve(left.ColumnCount() + right.ColumnCount());
  for (size_t c = 0; c < left.ColumnCount(); ++c) {
    cols.push_back(std::move(const_cast<DataChunk&>(left).ColumnAt(c)));
  }
  for (size_t c = 0; c < right.ColumnCount(); ++c) {
    cols.push_back(std::move(const_cast<DataChunk&>(right).ColumnAt(c)));
  }
  if (out->Empty()) {
    out->AdoptColumns(std::move(cols), psel->size(), /*pos_source=*/nullptr,
                      /*populate_zone_maps=*/false);
  } else {
    DataChunk tmp;
    tmp.AdoptColumns(std::move(cols), psel->size(), /*pos_source=*/nullptr,
                     /*populate_zone_maps=*/false);
    out->AppendChunk(tmp);
  }
}

bool ShouldCountSmallBuildRf(const JoinCtx& jc) noexcept {
  return jc.small_build_runtime_filter && !jc.dynamic_filter_published &&
         jc.runtime_filter == nullptr && jc.spec.kind == JoinKind::kInner;
}

bool CanProbeInt64Batch(const JoinCtx& jc, const DataChunk& probe_chunk,
                        const DataChunk& out_chunk, const Slots& probe_cols,
                        bool allow_build_outer = false) {
  const JoinKind kind = jc.spec.kind;
  const bool build_only_outer = allow_build_outer &&
                                KeepBuildUnmatched(jc.spec) &&
                                !KeepProbeUnmatched(jc.spec);
  const bool is_anti =
      !jc.spec.build_left &&
      (kind == JoinKind::kAnti ||
       (kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  if (!jc.build_chunk.has_value() || jc.build_chunk->Empty() ||
      jc.build_chunk->HasSelection() || jc.key_mode != KeyMode::kInt64 ||
      jc.any_null_safe || jc.spec.residual_predicate != nullptr ||
      (!build_only_outer &&
       ((kind != JoinKind::kInner && kind != JoinKind::kSemi && !is_anti) ||
        KeepBuildUnmatched(jc.spec) || KeepProbeUnmatched(jc.spec))) ||
      probe_cols.size() != 1 || probe_cols[0] >= probe_chunk.ColumnCount() ||
      probe_chunk.HasSelection() ||
      !IsDirectIntCol(probe_chunk.ColumnAt(probe_cols[0]), jc.int_key_type,
                      probe_chunk.Size())) {
    return false;
  }
  for (size_t c = 0; c < probe_chunk.ColumnCount(); ++c) {
    if (probe_chunk.ColumnAt(c).IsHeterogeneous()) {
      return false;
    }
  }
  if (out_chunk.ColumnCount() == 0 || out_chunk.RebindsOnFirstRow()) {
    return true;
  }
  auto cols_match = [&](size_t off, const DataChunk& src) {
    for (size_t c = 0; c < src.ColumnCount(); ++c) {
      if (out_chunk.ColumnAt(off + c).Type() != src.ColumnAt(c).Type() ||
          out_chunk.ColumnAt(off + c).IsUnsigned() !=
              src.ColumnAt(c).IsUnsigned()) {
        return false;
      }
    }
    return true;
  };
  if (kind == JoinKind::kSemi || is_anti) {
    return out_chunk.ColumnCount() == probe_chunk.ColumnCount() &&
           cols_match(0, probe_chunk);
  }
  const DataChunk& left = jc.spec.build_left ? *jc.build_chunk : probe_chunk;
  const DataChunk& right = jc.spec.build_left ? probe_chunk : *jc.build_chunk;
  return out_chunk.ColumnCount() == left.ColumnCount() + right.ColumnCount() &&
         cols_match(0, left) && cols_match(left.ColumnCount(), right);
}

template <typename Stats = JoinCtx>
void ProbeInt64Batch(const JoinCtx& jc, const DataChunk& probe_chunk,
                     slot_t kcol, size_t max_rows, bool check_rf, size_t* rcur,
                     size_t* ccur, std::vector<uint32_t>* psel,
                     std::vector<uint32_t>* bsel, DataChunk* out,
                     Stats* stats = nullptr, bool count_matches = false,
                     std::vector<uint8_t>* build_matched = nullptr,
                     bool update_zone_maps = true) {
  if (!jc.build_chunk.has_value() || *rcur >= probe_chunk.Size() ||
      out->Size() >= max_rows) {
    return;
  }
  const DataChunk& build_chunk = *jc.build_chunk;
  const PipelineJoinHashIndex& index = jc.hash_index;
  const RuntimeFilterGroup* rf = jc.runtime_filter.get();
  const bool count_small = stats != nullptr && ShouldCountSmallBuildRf(jc);
  const size_t cap = max_rows - out->Size();
  const size_t n = probe_chunk.Size();
  const size_t reserve_est = std::min(cap, n - *rcur);
  psel->clear();
  bsel->clear();
  psel->reserve(reserve_est);
  bsel->reserve(reserve_est);

  const PipelineJoinHashIndex::Int64Slots slots = index.ViewInt64Slots();
  const ColumnVector& key_col = probe_chunk.ColumnAt(kcol);
  const int64_t* keys = key_col.IntegerData().data();
  const auto& nulls = key_col.NullBitmap();
  const bool has_nulls = !nulls.empty();
  const bool is_semi = (jc.spec.kind == JoinKind::kSemi);
  const bool is_anti = (jc.spec.kind == JoinKind::kAnti ||
                        jc.spec.kind == JoinKind::kNullAwareAnti);
  const bool is_null_aware_anti = (jc.spec.kind == JoinKind::kNullAwareAnti);
  const bool prefetch = (slots.mask >= 4095U);
  uint64_t actual_probe = 0, df_probe = 0, df_null_rej = 0, df_rej = 0;

  while (*rcur < n && psel->size() < cap) {
    const size_t r = *rcur;
    size_t entry = *ccur;
    if (entry == kNil) {
#if defined(__GNUC__) || defined(__clang__)
      if (prefetch && r + 8 < n) {
        const size_t pb =
            static_cast<size_t>(HashInt64Key(keys[r + 8])) & slots.mask;
        __builtin_prefetch(&slots.heads[pb], 0, 1);
        __builtin_prefetch(&slots.keys[pb], 0, 1);
      }
#endif
      ++actual_probe;
      const size_t nw = r >> 6;
      const bool is_null = has_nulls && nw < nulls.size() &&
                           ((nulls[nw] >> (r & 63U)) & 1U) != 0U;
      if (is_anti) {
        if (is_null) {
          if (!is_null_aware_anti) {
            psel->push_back(static_cast<uint32_t>(r));
          }
          ++(*rcur);
          continue;
        }
        const int64_t k = keys[r];
        size_t bucket = static_cast<size_t>(HashInt64Key(k)) & slots.mask;
        while (slots.heads[bucket] != kNil && slots.keys[bucket] != k) {
          bucket = (bucket + 1) & slots.mask;
        }
        if (slots.heads[bucket] == kNil) {
          psel->push_back(static_cast<uint32_t>(r));
        }
        ++(*rcur);
        continue;
      }
      if (check_rf) {
        ++df_probe;
        if (is_null || rf->Reject(keys[r])) {
          ++(is_null ? df_null_rej : df_rej);
          ++(*rcur);
          continue;
        }
      } else if (is_null) {
        df_null_rej += static_cast<uint64_t>(count_small);
        ++(*rcur);
        continue;
      }
      const int64_t k = keys[r];
      size_t bucket = static_cast<size_t>(HashInt64Key(k)) & slots.mask;
      while (slots.heads[bucket] != kNil && slots.keys[bucket] != k) {
        bucket = (bucket + 1) & slots.mask;
      }
      entry = slots.heads[bucket];
      if (entry == kNil) {
        df_rej += static_cast<uint64_t>(count_small);
        ++(*rcur);
        continue;
      }
    }
    if (is_semi) {
      psel->push_back(static_cast<uint32_t>(r));
      bsel->push_back(static_cast<uint32_t>(index.RowIndex(entry)));
      *ccur = kNil;
      ++(*rcur);
      continue;
    }
    while (entry != kNil && psel->size() < cap) {
      psel->push_back(static_cast<uint32_t>(r));
      bsel->push_back(static_cast<uint32_t>(index.RowIndex(entry)));
      entry = index.ChainNext(entry);
    }
    *ccur = entry;
    if (entry != kNil) {
      break;
    }
    ++(*rcur);
  }

  const size_t emitted = psel->size();
  if (emitted > 0) {
    if (build_matched != nullptr && !build_matched->empty()) {
      for (const uint32_t bi : *bsel) {
        std::atomic_ref<uint8_t> slot((*build_matched)[bi]);
        if (slot.load(std::memory_order_relaxed) == 0) {
          slot.store(1, std::memory_order_relaxed);
        }
      }
    }
    if (is_semi || is_anti) {
      out->AppendGather(probe_chunk, psel->data(), emitted);
    } else {
      const bool bl = jc.spec.build_left;
      out->AppendJoinedGather(bl ? build_chunk : probe_chunk,
                              bl ? bsel->data() : psel->data(),
                              bl ? probe_chunk : build_chunk,
                              bl ? psel->data() : bsel->data(), emitted,
                              /*position_from_left=*/true, update_zone_maps);
    }
  }
  if (stats != nullptr) {
    stats->actual_probe_rows += actual_probe;
    stats->dynamic_filter_probe_rows += df_probe;
    stats->dynamic_filter_null_rejected += df_null_rej;
    stats->dynamic_filter_rejected += df_rej;
    if (count_matches) {
      stats->join_matches += emitted;
    }
  }
}

size_t EstimateJoinHashIndexBytes(uint64_t row_count) noexcept {
  if (row_count == 0) {
    return 0;
  }
  size_t slots = 16;
  const uint64_t min_slots = row_count + (row_count / 2) + 8;
  while (slots < min_slots && slots < (size_t{1} << 60)) {
    slots <<= 1;
  }
  return (slots * sizeof(size_t)) + (static_cast<size_t>(row_count) * 32);
}

size_t GraceWriterBufferBytesFor(size_t budget, size_t fanout,
                                 size_t fallback) noexcept {
  // Clamp floor to `fallback` so std::clamp keeps lo <= hi for tiny buffers.
  return budget == 0
             ? fallback
             : std::clamp<size_t>(budget / std::max<size_t>(2, fanout * 2),
                                  std::min<size_t>(4096, fallback), fallback);
}

size_t GraceSerialIoBufferBytesFor(size_t budget, size_t fallback) noexcept {
  if (budget == 0) {
    return fallback;
  }
  size_t io_buf = 0;
  (void)RecursivePartitioner::ComputeFanoutBits(budget, &io_buf);
  return std::min(fallback, io_buf);
}

size_t GraceWriteBatchBytesFor(size_t budget, size_t fanout) noexcept {
  return budget == 0
             ? kGraceWriteBatchBytes
             : std::clamp<size_t>(budget / std::max<size_t>(4, fanout * 4),
                                  1024, kGraceWriteBatchBytes);
}

size_t GraceTotalStagingCapFor(size_t budget) noexcept {
  return budget == 0 ? (kGraceWriteBatchBytes * 64)
                     : std::max<size_t>(4096, budget / 4);
}

size_t SerialWriterBuf(const OocHashJoinContext& jc, size_t budget,
                       size_t fanout) noexcept {
  return GraceWriterBufferBytesFor(
      budget, fanout,
      GraceSerialIoBufferBytesFor(budget, jc.serial_io_buf_bytes));
}

struct GraceBucketRef {
  GraceBucketRef(std::vector<WriterPtr>* w, std::vector<DataChunk>* c,
                 std::vector<size_t>* bb, std::vector<uint64_t>* rc,
                 std::vector<uint64_t>* eb, size_t* tb, std::string* s) noexcept
      : writers(w),
        chunks(c),
        batch_bytes(bb),
        row_counts(rc),
        est_bytes(eb),
        total_bytes(tb),
        scratch(s) {}
  std::vector<WriterPtr>* writers;
  std::vector<DataChunk>* chunks;
  std::vector<size_t>* batch_bytes;
  std::vector<uint64_t>* row_counts;
  std::vector<uint64_t>* est_bytes;
  size_t* total_bytes;
  std::string* scratch;

  Status Flush(size_t b, BatchCache* cache) const {
    if ((*chunks)[b].Empty()) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(WriteDataChunk((*writers)[b].get(), (*chunks)[b], scratch,
                                  kGraceWriteBatchBytes));
    (*chunks)[b].Reset();
    const size_t flushed = (*batch_bytes)[b];
    (*batch_bytes)[b] = 0;
    *total_bytes = *total_bytes > flushed ? (*total_bytes - flushed) : 0;
    if (cache != nullptr && flushed > 0) {
      cache->Release(flushed);
    }
    return Status::kSuccess;
  }

  Status FlushAll(BatchCache* cache, size_t start = 0) const {
    for (size_t b = start; b < writers->size(); ++b) {
      if ((*writers)[b] != nullptr) {
        RETURN_IF_FAIL(Flush(b, cache));
      }
    }
    return Status::kSuccess;
  }

  Status Append(BatchCache* cache, size_t b, Row&& row, RowPosition pos,
                size_t rb, size_t batch_cap, size_t total_cap) const {
    if (total_cap > 0 && *total_bytes + rb > total_cap) {
      RETURN_IF_FAIL(FlushAll(cache));
    }
    if (cache != nullptr && !cache->Reserve(rb)) {
      RETURN_IF_FAIL(FlushAll(cache));
      cache->ReleaseAll();
      if (!cache->Reserve(rb)) {
        // Direct write without staging when row exceeds remaining grant.
        DataChunk single;
        single.Append(std::move(row), pos);
        RETURN_IF_FAIL(WriteDataChunk((*writers)[b].get(), single, scratch,
                                      kGraceWriteBatchBytes));
        ++(*row_counts)[b];
        (*est_bytes)[b] += rb;
        return Status::kSuccess;
      }
    }
    (*chunks)[b].Append(std::move(row), pos);
    (*batch_bytes)[b] += rb;
    *total_bytes += rb;
    ++(*row_counts)[b];
    (*est_bytes)[b] += rb;
    if ((*chunks)[b].Size() >= kGraceWriteBatchRows ||
        (*batch_bytes)[b] >= batch_cap) {
      RETURN_IF_FAIL(Flush(b, cache));
    }
    return Status::kSuccess;
  }

  Status FinishBuckets(const PipelineContext* ctx, BatchCache* cache,
                       std::vector<OocBuildSpillBucket>* out,
                       bool check_cancel = false) const {
    const size_t fanout = writers->size();
    out->resize(fanout);
    for (size_t b = 0; b < fanout; ++b) {
      if (check_cancel) {
        RETURN_IF_FAIL(PollCancel(ctx, b));
      }
      RETURN_IF_FAIL(Flush(b, cache));
      if ((*row_counts)[b] > 0) {
        ASSIGN_OR_RETURN(SpillSegmentId, seg, (*writers)[b]->Finish(false));
        (*out)[b] = OocBuildSpillBucket{
            .segment_ids = {seg},
            .row_count = (*row_counts)[b],
            .estimated_bytes = (*est_bytes)[b],
        };
      } else {
        (*writers)[b]->Abort();
      }
    }
    writers->clear();
    chunks->clear();
    return Status::kSuccess;
  }
};

struct GraceBucketSet {
  GraceBucketSet() = default;
  GraceBucketSet(const GraceBucketSet&) = delete;
  GraceBucketSet& operator=(const GraceBucketSet&) = delete;
  GraceBucketSet(GraceBucketSet&&) = delete;
  GraceBucketSet& operator=(GraceBucketSet&&) = delete;
  ~GraceBucketSet() { AbortWriters(writers, chunks); }

  std::vector<WriterPtr> writers;
  std::vector<DataChunk> chunks;
  std::vector<size_t> batch_bytes;
  std::vector<uint64_t> row_counts;
  std::vector<uint64_t> est_bytes;
  size_t total_bytes{0};
  size_t batch_cap{kGraceWriteBatchBytes};
  size_t total_cap{kGraceWriteBatchBytes * 64};
  std::string scratch;

  void Init(SpillStore* store, size_t fanout, size_t wbuf, size_t budget,
            size_t start = 0) {
    batch_cap = GraceWriteBatchBytesFor(budget, fanout);
    total_cap = GraceTotalStagingCapFor(budget);
    writers.resize(fanout);
    chunks.resize(fanout);
    batch_bytes.assign(fanout, 0);
    row_counts.assign(fanout, 0);
    est_bytes.assign(fanout, 0);
    total_bytes = 0;
    for (size_t b = start; b < fanout; ++b) {
      writers[b] = std::make_unique<SpillSegmentWriter>(store, wbuf);
    }
  }

  GraceBucketRef Ref() noexcept {
    return {&writers,   &chunks,      &batch_bytes, &row_counts,
            &est_bytes, &total_bytes, &scratch};
  }

  Status Append(BatchCache* cache, size_t b, Row&& row, RowPosition pos,
                size_t rb) {
    return Ref().Append(cache, b, std::move(row), pos, rb, batch_cap,
                        total_cap);
  }
};

void MoveBucketSetTo(GraceBucketSet& src, std::vector<WriterPtr>& writers,
                     std::vector<DataChunk>& chunks,
                     std::vector<size_t>& batch_bytes,
                     std::vector<uint64_t>& row_counts,
                     std::vector<uint64_t>& est_bytes,
                     size_t& total_bytes) noexcept {
  writers = std::move(src.writers);
  chunks = std::move(src.chunks);
  batch_bytes = std::move(src.batch_bytes);
  row_counts = std::move(src.row_counts);
  est_bytes = std::move(src.est_bytes);
  total_bytes = src.total_bytes;
}

uint32_t RootBucket(const JoinCtx& jc, const Row& row, bool probe,
                    std::string* scratch) {
  const uint64_t h = PartitionHashForRow(
      row, probe ? ProbeCols(jc.spec) : BuildCols(jc.spec),
      NullSafePtr(jc.spec, jc.any_null_safe), jc.any_null_safe, scratch);
  return RecursivePartitioner::RadixBucket(h, 0, jc.root_fanout_bits);
}

template <typename W>
GraceBucketRef WorkerBucketRef(W& w) noexcept {
  return {&w.bucket_writers,     &w.bucket_chunks,
          &w.bucket_batch_bytes, &w.bucket_row_counts,
          &w.bucket_est_bytes,   &w.bucket_total_batch_bytes,
          &w.codec_scratch};
}

template <typename W>
void InitWorkers(std::vector<W>& workers, size_t n, size_t pwb, size_t refill) {
  workers.clear();
  workers.resize(n);
  for (W& w : workers) {
    w.budget_bytes = pwb;
    w.refill_bytes = refill;
    w.initialized = false;
  }
}

template <typename TransitionFn, typename SpillFn>
Status IngestBuildRow(std::vector<Row>& rows, std::vector<RowPosition>& pos,
                      size_t& mem, size_t budget, BatchCache* cache,
                      size_t& peak, bool spilled, Row&& row, RowPosition p,
                      size_t rb, TransitionFn&& transition, SpillFn&& spill) {
  if (spilled) {
    return spill(std::move(row));
  }
  const size_t next_idx = EstimateJoinHashIndexBytes(rows.size() + 1);
  if ((budget > 0 && WillAdd2Exceed(mem, rb, next_idx, budget)) ||
      (cache != nullptr && !cache->Reserve(rb))) {
    RETURN_IF_FAIL(transition());
    return spill(std::move(row));
  }
  rows.push_back(std::move(row));
  pos.push_back(p);
  mem += rb;
  ObserveOocPeakMemory(mem + next_idx, &peak);
  return Status::kSuccess;
}

template <typename PairT>
Status FinishProbeBuckets(Ctx* ctx, JoinCtx& jc, const GraceBucketRef& gb,
                          BatchCache* cache, size_t start, bool keep_build_only,
                          std::vector<PairT>* pairs) {
  const Spec& spec = jc.spec;
  const size_t fanout = jc.build_buckets.size();
  std::vector<SpillSegmentId> probe_segs(fanout, kInvalidSeg);
  ScopedSpillSegmentsGuard guard(&ctx->spill_store, &probe_segs);
  for (size_t b = start; b < fanout; ++b) {
    if ((*gb.writers)[b] == nullptr) {
      continue;
    }
    RETURN_IF_FAIL(gb.Flush(b, cache));
    if ((*gb.row_counts)[b] == 0 ||
        (jc.build_buckets[b].row_count == 0 && !KeepProbeUnmatched(spec))) {
      (*gb.writers)[b]->Abort();
      continue;
    }
    ASSIGN_OR_RETURN(SpillSegmentId, pseg, (*gb.writers)[b]->Finish(false));
    probe_segs[b] = pseg;
  }
  RETURN_IF_FAIL(ReservePairs(*pairs, fanout));
  for (size_t b = start; b < fanout; ++b) {
    OocBuildSpillBucket& bb = jc.build_buckets[b];
    const uint64_t pc = (*gb.row_counts)[b];
    const bool keep_b =
        bb.row_count > 0 &&
        (pc > 0 || (keep_build_only && KeepBuildUnmatched(spec)));
    const bool keep_p =
        pc > 0 && (bb.row_count > 0 || KeepProbeUnmatched(spec));
    if (!keep_b) {
      DropSpillSegments(&ctx->spill_store, &bb.segment_ids);
    }
    if (!keep_b && !keep_p) {
      continue;
    }
    pairs->push_back(PairT{
        .build_segs = keep_b ? std::exchange(bb.segment_ids, {})
                             : std::vector<SpillSegmentId>{},
        .build_rows = keep_b ? bb.row_count : 0,
        .build_bytes = keep_b ? bb.estimated_bytes : 0,
        .build_parent_bytes = jc.total_build_bytes,
        .probe_seg =
            keep_p ? std::exchange(probe_segs[b], kInvalidSeg) : kInvalidSeg,
        .probe_rows = keep_p ? pc : 0,
        .probe_bytes = keep_p ? (*gb.est_bytes)[b] : 0,
        .depth = 0,
        .bit_offset = jc.root_fanout_bits,
    });
  }
  guard.committed = true;
  return Status::kSuccess;
}

void ObserveRowBuildKeyMeta(const Row& row, const Slots& build_cols,
                            std::vector<uint8_t>& key_ci, bool any_null_safe,
                            bool& has_null_key) noexcept {
  for (size_t i = 0; i < build_cols.size(); ++i) {
    const slot_t c = build_cols[i];
    if (c >= row.Count() || row[c].IsNull()) {
      has_null_key = has_null_key || !any_null_safe;
    } else if (row[c].IsCaseInsensitive()) {
      key_ci[i] = 1;
    }
  }
}

StatusOr<bool> DetectInt64KeyMode(const PipelineContext* ctx,
                                  const std::vector<Row>& rows,
                                  const std::vector<slot_t>& build_cols,
                                  bool any_null_safe, KeyMode* mode_out,
                                  ValueType* int_type_out,
                                  ValueType* first_t_out = nullptr) {
  ValueType first_t = ValueType::kNull;
  bool all_same = (build_cols.size() == 1 && !any_null_safe);
  if (all_same) {
    const slot_t c = build_cols[0];
    for (size_t i = 0; i < rows.size(); ++i) {
      if (ctx != nullptr) {
        RETURN_IF_FAIL(PollCancel(ctx, i));
      }
      const Row& row = rows[i];
      if (c >= row.Count() || row[c].IsNull()) {
        continue;
      }
      const Value& v = row[c];
      // Reject unsigned >= 2^63 (shares raw bits with negative INT64).
      if (!IsIntOrDate(v.type) || (v.IsUnsigned() && v.value.int_value < 0) ||
          (first_t != ValueType::kNull && v.type != first_t)) {
        all_same = false;
        break;
      }
      first_t = v.type;
    }
  }
  if (first_t_out != nullptr) {
    *first_t_out = first_t;
  }
  if (!rows.empty() && all_same && first_t != ValueType::kNull) {
    *mode_out = KeyMode::kInt64;
    *int_type_out = first_t;
  } else {
    *mode_out = KeyMode::kBytes;
  }
  return all_same;
}

struct JoinSide {
  const Spec& spec;
  const std::vector<Row>& rows;
  std::vector<uint8_t>* ci;
  PipelineJoinHashIndex* idx;
  KeyMode mode;
  Vt int_t;
  bool any_ns;
};

JoinSide SideOf(JoinCtx& jc) noexcept {
  return {.spec = jc.spec,
          .rows = jc.build_rows,
          .ci = &jc.build_key_ci,
          .idx = &jc.hash_index,
          .mode = jc.key_mode,
          .int_t = jc.int_key_type,
          .any_ns = jc.any_null_safe};
}

template <typename OnKey>
Status BuildHashIndexWithCallback(const Ctx* ctx, const JoinSide& s,
                                  std::string* scratch, OnKey&& on_key,
                                  uint64_t mask = 4095U) {
  const auto& bcols = BuildCols(s.spec);
  const auto* ns = NullSafePtr(s.spec, s.any_ns);
  const size_t n = s.rows.size();
  s.idx->Init(s.mode, n);
  for (size_t i = n; i > 0; --i) {
    RETURN_IF_FAIL(PollCancel(ctx, n - i, mask));
    const size_t idx = i - 1;
    const ExtractedJoinKey k = ExtractJoinKey(
        s.rows[idx], bcols, s.mode, s.int_t, scratch, ns, s.any_ns, s.ci);
    on_key(idx, s.rows[idx], k, std::string_view(*scratch));
  }
  return Status::kSuccess;
}

Status BuildHashIndexFromRows(const Ctx* ctx, const JoinSide& s,
                              std::string* scratch, uint64_t mask = 4095U) {
  return BuildHashIndexWithCallback(
      ctx, s, scratch,
      [&](size_t idx, const Row& /*r*/, const ExtractedJoinKey& k,
          std::string_view bk) {
        if (k.valid) {
          s.idx->Insert(k.hash, k.int_key, bk, idx);
        }
      },
      mask);
}

Status MaybePromoteRowCiAndRebuild(const Ctx* ctx, const JoinSide& s,
                                   const Row& probe_row, std::string* scratch) {
  const auto& pcols = ProbeCols(s.spec);
  bool promoted = false;
  for (size_t i = 0; i < pcols.size() && i < s.ci->size(); ++i) {
    const slot_t c = pcols[i];
    if ((*s.ci)[i] == 0U && c < probe_row.Count() && !probe_row[c].IsNull() &&
        probe_row[c].IsCaseInsensitive()) {
      (*s.ci)[i] = 1;
      promoted = true;
    }
  }
  if (!promoted || s.mode != KeyMode::kBytes || s.rows.empty()) {
    return Status::kSuccess;
  }
  return BuildHashIndexFromRows(ctx, s, scratch);
}

ExtractedJoinKey LookupProbeRow(const JoinSide& s, ProbeState& state,
                                std::string* scratch) {
  const ExtractedJoinKey pk =
      ExtractJoinKey(state.row, ProbeCols(s.spec), s.mode, s.int_t, scratch,
                     NullSafePtr(s.spec, s.any_ns), s.any_ns, s.ci);
  state.active = true;
  state.matched_any = false;
  state.has_non_safe_null = pk.has_non_safe_null;
  state.next_entry = (pk.valid && !s.rows.empty())
                         ? s.idx->Find(pk.hash, pk.int_key, *scratch)
                         : kNil;
  return pk;
}

Status StepContextProbe(JoinCtx& jc, bool track_matched, ProbeState& state,
                        DataChunk* out, size_t max_rows) {
  return StepActiveProbeRow(
      jc.spec, jc.hash_index, jc.build_rows, jc.build_positions,
      track_matched ? &jc.build_matched : nullptr, false, jc.build_total_rows,
      nullptr, &state, out, max_rows);
}

template <typename W, typename FlushFn>
Status FlushActiveProbe(JoinCtx& jc, W* w, bool track_matched,
                        size_t* matches_out, FlushFn&& flush_fn) {
  while (w->probe_state.active) {
    const size_t before = w->joined_scratch.Size();
    RETURN_IF_FAIL(StepContextProbe(jc, track_matched, w->probe_state,
                                    &w->joined_scratch, kDefaultVectorSize));
    if (matches_out != nullptr) {
      *matches_out += (w->joined_scratch.Size() - before);
    }
    if (w->joined_scratch.Size() >= kDefaultVectorSize) {
      RETURN_IF_FAIL(flush_fn());
    }
  }
  return Status::kSuccess;
}

DataChunk CopyChunkSuffix(const DataChunk& src, size_t from) {
  DataChunk dst;
  for (size_t i = from; i < src.Size(); ++i) {
    dst.AppendFrom(src, i);
  }
  return dst;
}

bool HasUnpromotedVarcharProbeKey(const OocHashJoinSpec& spec,
                                  const std::vector<uint8_t>& key_ci,
                                  bool* has_any_varchar = nullptr) noexcept {
  const Schema& ps = ProbeSchema(spec);
  const auto& pc = ProbeCols(spec);
  bool any_vc = false;
  bool unpromoted = false;
  for (size_t i = 0; i < pc.size(); ++i) {
    if (pc[i] >= ps.ColumnCount() ||
        ps.GetColumn(pc[i]).Type() == ValueType::kVarChar) {
      any_vc = true;
      if (i >= key_ci.size() || key_ci[i] == 0U) {
        unpromoted = true;
      }
    }
  }
  if (has_any_varchar != nullptr) {
    *has_any_varchar = any_vc;
  }
  return unpromoted;
}

bool ColHasCiValue(const ColumnVector& col, size_t n_rows) {
  if (col.Type() != ValueType::kVarChar && !col.IsHeterogeneous()) {
    return false;
  }
  if (col.ColumnCollation() == Collation::kCaseInsensitive &&
      !col.IsHeterogeneous() && !col.HasMixedCollation()) {
    for (size_t r = 0; r < n_rows; ++r) {
      if (!col.IsNull(r)) {
        return true;
      }
    }
    return false;
  }
  if (col.HasMixedCollation() || col.IsHeterogeneous()) {
    for (size_t r = 0; r < n_rows; ++r) {
      const Value v = col.ValueAt(r);
      if (!v.IsNull() && v.IsCaseInsensitive()) {
        return true;
      }
    }
  }
  return false;
}

template <typename Stats>
bool CheckProbeRuntimeFilter(const JoinCtx& jc, bool enabled,
                             const DataChunk& chunk, const Slots& pcols,
                             size_t r, Stats& st) {
  ++st.actual_probe_rows;
  if (!enabled) {
    return true;
  }
  ++st.dynamic_filter_probe_rows;
  if (pcols[0] >= chunk.ColumnCount()) {
    ++st.dynamic_filter_null_rejected;
    return false;
  }
  const Value key = chunk.ColumnAt(pcols[0]).ValueAt(r);
  if (key.IsNull()) {
    ++st.dynamic_filter_null_rejected;
    return false;
  }
  if (!IsIntOrDate(key.type) ||
      jc.runtime_filter->Reject(key.value.int_value)) {
    ++st.dynamic_filter_rejected;
    return false;
  }
  return true;
}

template <typename Stats>
void NoteSmallBuildMiss(const JoinCtx& jc, size_t head, bool valid,
                        bool has_null, Stats& st) noexcept {
  if (head == kNil && ShouldCountSmallBuildRf(jc)) {
    ++((!valid && has_null) ? st.dynamic_filter_null_rejected
                            : st.dynamic_filter_rejected);
  }
}

template <typename Stats>
Status PrepareProbeChunkRow(PipelineContext* ctx, OocHashJoinContext& jc,
                            const Slots& pcols, const DataChunk& ch, size_t* r,
                            bool rf, bool prom, bool miss, ProbeState* ps,
                            std::string* ks, Stats& st, bool* skipped) {
  *skipped = false;
  if (!CheckProbeRuntimeFilter(jc, rf, ch, pcols, *r, st)) {
    ++(*r);
    *skipped = true;
    return Status::kSuccess;
  }
  if (jc.build_rows.empty() && jc.build_chunk.has_value() &&
      !jc.build_chunk->Empty()) {
    std::scoped_lock lock(jc.materialize_mu);
    if (jc.build_rows.empty() && jc.build_chunk.has_value() &&
        !jc.build_chunk->Empty()) {
      const size_t bn = jc.build_chunk->Size();
      jc.build_rows.reserve(bn);
      jc.build_positions.reserve(bn);
      for (size_t i = 0; i < bn; ++i) {
        jc.build_rows.push_back(jc.build_chunk->RowAt(i));
        jc.build_positions.push_back(jc.build_chunk->PositionAt(i));
      }
    }
  }
  ps->row = ch.RowAt(*r);
  ps->pos = ch.PositionAt((*r)++);
  const JoinSide side = SideOf(jc);
  if (prom) {
    RETURN_IF_FAIL(MaybePromoteRowCiAndRebuild(ctx, side, ps->row, ks));
  }
  const ExtractedJoinKey pk = LookupProbeRow(side, *ps, ks);
  if (miss) {
    NoteSmallBuildMiss(jc, ps->next_entry, pk.valid, pk.has_non_safe_null, st);
  }
  return Status::kSuccess;
}

template <typename BucketSet>
Status RouteHybridProbeRow(PipelineContext* ctx, OocHashJoinContext& jc,
                           bool p0, BucketSet& bkts, BatchCache* cache,
                           Row&& row, RowPosition ppos, ProbeState& ps,
                           std::string* ks, bool* went_p0) {
  const uint32_t b = RootBucket(jc, row, true, ks);
  if (b == 0 && p0) {
    const JoinSide side = SideOf(jc);
    RETURN_IF_FAIL(MaybePromoteRowCiAndRebuild(ctx, side, row, ks));
    ps.row = std::move(row);
    ps.pos = ppos;
    LookupProbeRow(side, ps, ks);
    *went_p0 = true;
    return Status::kSuccess;
  }
  *went_p0 = false;
  const size_t rb = RowMemBytes(row);
  return bkts.Append(cache, b, std::move(row), ppos, rb);
}

Status DrainUnmatchedBuildRows(const PipelineContext* ctx,
                               const OocHashJoinSpec& spec,
                               const std::vector<Row>& rows,
                               const std::vector<RowPosition>& positions,
                               const std::vector<uint8_t>& matched,
                               size_t* cursor, DataChunk* out,
                               size_t max_rows) {
  const size_t null_w = ProbeSchema(spec).ColumnCount();
  size_t iter = 0;
  while (out->Size() < max_rows && *cursor < rows.size()) {
    RETURN_IF_FAIL(PollCancel(ctx, iter++));
    const size_t bi = (*cursor)++;
    if (matched[bi] == 0) {
      AppendNullPaddedRowToChunk(
          out, rows[bi], null_w, !spec.build_left,
          spec.build_left ? positions[bi] : RowPosition());
    }
  }
  return Status::kSuccess;
}

Status DrainUnmatchedBuildChunk(const PipelineContext* ctx,
                                const OocHashJoinSpec& spec,
                                const DataChunk& build_chunk,
                                const std::vector<uint8_t>& matched,
                                size_t* cursor, DataChunk* out,
                                size_t max_rows) {
  const size_t null_w = ProbeSchema(spec).ColumnCount();
  const size_t n = build_chunk.Size();
  size_t iter = 0;
  while (out->Size() < max_rows && *cursor < n) {
    RETURN_IF_FAIL(PollCancel(ctx, iter++));
    const size_t bi = (*cursor)++;
    if (matched[bi] == 0) {
      AppendNullPaddedRowToChunk(
          out, build_chunk.RowAt(bi), null_w, !spec.build_left,
          spec.build_left ? build_chunk.PositionAt(bi) : RowPosition());
    }
  }
  return Status::kSuccess;
}

Status DrainUnmatchedBuildTuples(const PipelineContext* ctx,
                                 const OocHashJoinSpec& spec,
                                 const ooc::TupleDataCollection& tuples,
                                 const std::vector<const uint8_t*>& ptrs,
                                 const std::vector<uint8_t>& matched,
                                 size_t* cursor, DataChunk* out,
                                 size_t max_rows) {
  const size_t n = ptrs.size();
  const size_t cap = max_rows > out->Size() ? (max_rows - out->Size()) : 0;
  if (cap == 0 || *cursor >= n) {
    return Status::kSuccess;
  }
  std::vector<const uint8_t*> batch_ptrs;
  batch_ptrs.reserve(std::min(cap, n - *cursor));
  size_t iter = 0;
  while (batch_ptrs.size() < cap && *cursor < n) {
    RETURN_IF_FAIL(PollCancel(ctx, iter++));
    const size_t bi = (*cursor)++;
    if (matched[bi] == 0) {
      batch_ptrs.push_back(ptrs[bi]);
    }
  }
  if (batch_ptrs.empty()) {
    return Status::kSuccess;
  }
  const size_t take = batch_ptrs.size();
  DataChunk build_out;
  tuples.GatherRowsToChunk(batch_ptrs, &build_out);
  const Schema& pschema = ProbeSchema(spec);
  std::vector<ColumnVector> cols;
  cols.reserve(pschema.ColumnCount() + build_out.ColumnCount());
  auto append_null_probe_cols = [&]() {
    for (size_t c = 0; c < pschema.ColumnCount(); ++c) {
      const Column& col = pschema.GetColumn(c);
      ColumnVector nv(col.Type(), col.IsUnsigned());
      nv.Reserve(take);
      for (size_t i = 0; i < take; ++i) {
        nv.Append(Value());
      }
      cols.push_back(std::move(nv));
    }
  };
  if (spec.build_left) {
    for (size_t c = 0; c < build_out.ColumnCount(); ++c) {
      cols.push_back(std::move(build_out.ColumnAt(c)));
    }
    append_null_probe_cols();
  } else {
    append_null_probe_cols();
    for (size_t c = 0; c < build_out.ColumnCount(); ++c) {
      cols.push_back(std::move(build_out.ColumnAt(c)));
    }
  }
  if (out->Empty()) {
    out->AdoptColumns(std::move(cols), take, /*pos_source=*/nullptr,
                      /*populate_zone_maps=*/false);
  } else {
    DataChunk tmp;
    tmp.AdoptColumns(std::move(cols), take, /*pos_source=*/nullptr,
                     /*populate_zone_maps=*/false);
    out->AppendChunk(tmp);
  }
  return Status::kSuccess;
}

void DemoteTupleCollectionToRows(const ooc::TupleDataCollection& tuples,
                                 std::vector<Row>* out_rows,
                                 std::vector<RowPosition>* out_positions) {
  const size_t bn = tuples.RowCount();
  ReserveGeometric(*out_rows, bn);
  ReserveGeometric(*out_positions, bn);
  DataChunk blk;
  for (size_t b = 0; b < tuples.BlockCount(); ++b) {
    tuples.ScatterBlockToChunk(b, &blk);
    for (size_t r = 0; r < blk.Size(); ++r) {
      out_rows->push_back(blk.RowAt(r));
      out_positions->push_back(RowPosition());
    }
  }
}

void EnsureBuildRowsMaterialized(JoinCtx& jc) {
  if (!jc.build_rows.empty()) {
    return;
  }
  if (jc.build_chunk.has_value() && !jc.build_chunk->Empty()) {
    std::scoped_lock lock(jc.materialize_mu);
    if (!jc.build_rows.empty() || !jc.build_chunk.has_value() ||
        jc.build_chunk->Empty()) {
      return;
    }
    const size_t bn = jc.build_chunk->Size();
    jc.build_rows.reserve(bn);
    jc.build_positions.reserve(bn);
    for (size_t i = 0; i < bn; ++i) {
      jc.build_rows.push_back(jc.build_chunk->RowAt(i));
      jc.build_positions.push_back(jc.build_chunk->PositionAt(i));
    }
    return;
  }
  if (jc.build_tuples.has_value() && !jc.build_tuples->Empty()) {
    std::scoped_lock lock(jc.materialize_mu);
    if (!jc.build_rows.empty() || !jc.build_tuples.has_value() ||
        jc.build_tuples->Empty()) {
      return;
    }
    DemoteTupleCollectionToRows(*jc.build_tuples, &jc.build_rows,
                                &jc.build_positions);
  }
}

bool CanUseColumnarBuild(const OocHashJoinContext& jc) noexcept;

bool CanUseDirectTupleBuild(const OocHashJoinContext& jc) noexcept {
  const Spec& spec = jc.spec;
  if (jc.any_null_safe || jc.semi_intake_completed ||
      spec.residual_predicate != nullptr || spec.dynamic_filter ||
      CanUseColumnarBuild(jc)) {
    return false;
  }
  const bool is_semi = (spec.kind == JoinKind::kSemi && !spec.build_left);
  const bool is_anti = !spec.build_left && spec.kind == JoinKind::kAnti;
  const bool is_outer =
      (spec.kind == JoinKind::kLeftOuter ||
       spec.kind == JoinKind::kRightOuter || spec.kind == JoinKind::kFullOuter);
  if (spec.kind != JoinKind::kInner && !is_semi && !is_anti && !is_outer) {
    return false;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  if (bcols.empty() || bcols.size() != pcols.size() ||
      bschema.ColumnCount() == 0 || pschema.ColumnCount() == 0 ||
      !ooc::TupleRowLayout::CanRepresent(bschema) ||
      !ooc::TupleRowLayout::CanRepresent(pschema)) {
    return false;
  }
  for (size_t k = 0; k < bcols.size(); ++k) {
    if (bcols[k] >= bschema.ColumnCount() ||
        pcols[k] >= pschema.ColumnCount()) {
      return false;
    }
    const Column& bc = bschema.GetColumn(bcols[k]);
    const Column& pc = pschema.GetColumn(pcols[k]);
    if (bc.Type() != pc.Type() || bc.IsUnsigned() != pc.IsUnsigned() ||
        bc.GetCollation() != 0 || pc.GetCollation() != 0) {
      return false;
    }
  }
  return true;
}

bool CanUseColumnarBuild(const OocHashJoinContext& jc) noexcept {
  const Spec& spec = jc.spec;
  const auto& bcols = BuildCols(spec);
  const Schema& bschema = BuildSchema(spec);
  if (jc.any_null_safe || jc.semi_intake_completed || bcols.size() != 1 ||
      spec.residual_predicate != nullptr || bschema.ColumnCount() == 0 ||
      bcols[0] >= bschema.ColumnCount()) {
    return false;
  }
  const Column& kc = bschema.GetColumn(bcols[0]);
  if ((kc.Type() != ValueType::kInt64 && kc.Type() != ValueType::kDate) ||
      kc.IsUnsigned()) {
    return false;
  }
  const bool build_only_outer =
      KeepBuildUnmatched(spec) && !KeepProbeUnmatched(spec);
  return spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi ||
         build_only_outer;
}

bool CanAppendChunkColumnar(const DataChunk& input, const Schema& bschema,
                            slot_t key_col) noexcept {
  if (input.ColumnCount() != bschema.ColumnCount()) {
    return false;
  }
  for (size_t c = 0; c < bschema.ColumnCount(); ++c) {
    const ColumnVector& col = input.ColumnAt(c);
    if (col.IsHeterogeneous() || col.Type() != bschema.GetColumn(c).Type()) {
      return false;
    }
    if (c == key_col && col.IsUnsigned()) {
      return false;
    }
  }
  return true;
}

size_t EstimateChunkMemBytes(const DataChunk& chunk) noexcept {
  const size_t n = chunk.Size();
  size_t bytes = n * sizeof(RowPosition);
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.Type() == ValueType::kVarChar || col.Type() == ValueType::kBytes) {
      bytes += n * 32;
      if (col.HasDictCodes()) {
        bytes += n;
      } else {
        for (const StringSlice& s : col.StringSlices()) {
          bytes += s.length;
        }
      }
    } else {
      bytes += n * sizeof(int64_t);
    }
  }
  return std::max<size_t>(bytes, n * 16);
}

template <typename StopFn>
Status RunPassThroughOps(Ctx* ctx, const OpVec& ops, DataChunk& cur,
                         DataChunk& scratch, bool* exhausted,
                         bool reset_scratch, StopFn&& stop_before) {
  for (size_t i = 0; i < ops.size() && !cur.Empty(); ++i) {
    if (stop_before(i, cur)) {
      break;
    }
    if (ops[i]->IsPassThrough()) {
      continue;
    }
    scratch.Reset();
    bool op_ex = false, passed = false;
    RETURN_IF_FAIL(
        ops[i]->ProcessPassThrough(ctx, cur, &scratch, &op_ex, &passed));
    if (!passed) {
      std::swap(cur, scratch);
      if (reset_scratch) {
        scratch.Reset();
      }
    }
    if (op_ex && exhausted != nullptr) {
      *exhausted = true;
    }
  }
  return Status::kSuccess;
}

Status RunPassThroughOps(Ctx* ctx, const OpVec& ops, DataChunk& cur,
                         DataChunk& scratch, bool* exhausted = nullptr,
                         bool reset_scratch = false) {
  return RunPassThroughOps(ctx, ops, cur, scratch, exhausted, reset_scratch,
                           [](size_t, const DataChunk&) { return false; });
}

template <typename GetDst>
Status OpenClonedOps(PipelineContext* ctx, const OpVec& ops, size_t nworkers,
                     GetDst&& get_dst) {
  for (const auto& op : ops) {
    if (op == nullptr) {
      continue;
    }
    if (nworkers == 1) {
      RETURN_IF_FAIL(op->Open(ctx));
      get_dst(0).push_back(op);
      continue;
    }
    bool opened_shared = false;
    for (size_t w = 0; w < nworkers; ++w) {
      if (auto cloned = op->CloneForWorker(); cloned != nullptr) {
        std::shared_ptr<PipelineOperator> sc(std::move(cloned));
        RETURN_IF_FAIL(sc->Open(ctx));
        get_dst(w).push_back(std::move(sc));
      } else {
        if (!opened_shared) {
          RETURN_IF_FAIL(op->Open(ctx));
          opened_shared = true;
        }
        get_dst(w).push_back(op);
      }
    }
  }
  return Status::kSuccess;
}

void UpdateMinMax(bool& has, int64_t& lo, int64_t& hi, int64_t v) noexcept {
  if (!has) {
    has = true;
    lo = hi = v;
  } else {
    lo = std::min(lo, v);
    hi = std::max(hi, v);
  }
}

void AppendFilterDesc(std::string& dst, std::string_view part) {
  if (!dst.empty()) {
    dst += "+";
  }
  dst += part;
}

bool AppendTupleKeyValue(const Value& v, ValueType expected, std::string* buf,
                         bool* any_null) {
  if (v.IsNull()) {
    *any_null = true;
    return true;
  }
  if (v.IsUnsigned()) {
    return false;
  }
  if (IsIntOrDate(expected) && v.type == expected) {
    AppendTupleKeyInt64(buf, v.value.int_value);
    return true;
  }
  if (expected == ValueType::kVarChar && v.type == ValueType::kVarChar &&
      !v.IsInterval()) {
    AppendTupleKeyString(buf, v.value.varchar_value, /*case_insensitive=*/true);
    return true;
  }
  return false;
}

StatusOr<std::optional<RfGroupPtr>> BuildStringRuntimeFilter(
    const PipelineContext* ctx, const std::vector<Row>& rows, slot_t bcol) {
  // Always fold ASCII case so probe-only CI collation never drops valid
  // matches.
  StringRuntimeFilterBuilder sb(/*case_insensitive=*/true);
  for (size_t i = 0; i < rows.size(); ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    if (bcol >= rows[i].Count()) {
      return std::optional<RfGroupPtr>{std::nullopt};
    }
    const Value& v = rows[i][bcol];
    if (v.IsNull()) {
      sb.ObserveNull();
    } else if (v.type != ValueType::kVarChar || v.IsInterval()) {
      return std::optional<RfGroupPtr>{std::nullopt};
    } else {
      sb.Observe(v.value.varchar_value);
    }
  }
  return std::optional<RfGroupPtr>{sb.Build(/*allow_reject_all=*/true)};
}

bool AttachPrimaryAndBindings(const OocHashJoinSpec& spec, const RfGroupPtr& rf,
                              ValueType type, bool allow_reject_all_mismatch) {
  bool pushed = false;
  if (spec.runtime_filter_probe_target &&
      spec.runtime_filter_probe_col.has_value()) {
    pushed = spec.runtime_filter_probe_target->AttachRuntimeFilter(
        rf, *spec.runtime_filter_probe_col, type);
  }
  for (const auto& b : spec.runtime_filter_bindings) {
    if (b.key_index != 0 || !b.probe_target ||
        (b.probe_target == spec.runtime_filter_probe_target &&
         spec.runtime_filter_probe_col.has_value() &&
         b.probe_leaf_col == *spec.runtime_filter_probe_col)) {
      continue;
    }
    if (((allow_reject_all_mismatch && rf->RejectsAll()) ||
         b.probe_type == type) &&
        b.probe_target->AttachRuntimeFilter(rf, b.probe_leaf_col, type)) {
      pushed = true;
    }
  }
  return pushed;
}

Status PublishDynamicFilters(const PipelineContext* ctx, OocHashJoinContext& jc,
                             bool collect_rf, ValueType first_t,
                             RuntimeFilterBuilder& rf_builder) {
  const OocHashJoinSpec& spec = jc.spec;
  const auto& build_cols = BuildCols(spec);
  const bool rf_kind_ok = spec.kind == JoinKind::kInner ||
                          (spec.kind == JoinKind::kSemi && !spec.build_left);
  const bool outer_rf_kind_ok =
      spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi ||
      (spec.kind == JoinKind::kRightOuter && !spec.build_left) ||
      (spec.kind == JoinKind::kLeftOuter && spec.build_left);
  auto publish_single = [&](RfGroupPtr rf, Vt type, bool ok_type,
                            bool allow_mismatch, bool keep_local) {
    if (rf == nullptr || rf->empty() || !ok_type) {
      jc.dynamic_filter_description = "skipped=unusable_domain";
      return;
    }
    const bool pushed =
        AttachPrimaryAndBindings(spec, rf, type, allow_mismatch);
    jc.dynamic_filter_published = pushed;
    jc.dynamic_filter_keys = rf->DistinctKeys();
    jc.dynamic_filter_description = rf->Describe();
    if (keep_local && !pushed) {
      jc.runtime_filter = std::move(rf);
    }
  };
  if (collect_rf) {
    const Vt eff =
        first_t != Vt::kNull ? first_t : spec.runtime_filter_probe_type;
    RfGroupPtr rf = rf_builder.Build(/*allow_reject_all=*/true);
    const bool ok_type =
        (rf != nullptr && rf->RejectsAll()) || IsIntOrDate(eff);
    publish_single(std::move(rf), eff, ok_type, true, true);
    return Status::kSuccess;
  }
  if (!spec.dynamic_filter) {
    return Status::kSuccess;
  }
  if (!jc.any_null_safe && outer_rf_kind_ok && build_cols.size() == 1 &&
      spec.runtime_filter_probe_target &&
      spec.runtime_filter_probe_col.has_value() &&
      spec.runtime_filter_probe_type == Vt::kVarChar) {
    ASSIGN_OR_RETURN(
        std::optional<RfGroupPtr>, rf_opt,
        BuildStringRuntimeFilter(ctx, jc.build_rows, build_cols[0]));
    if (!rf_opt.has_value()) {
      jc.dynamic_filter_description = "skipped=incompatible_key_type";
    } else {
      publish_single(std::move(*rf_opt), Vt::kVarChar, true, false, false);
    }
    return Status::kSuccess;
  }
  if (!jc.any_null_safe && rf_kind_ok && build_cols.size() > 1 &&
      !spec.runtime_filter_bindings.empty()) {
    bool any_pushed = false;
    size_t total_keys = 0;
    std::string desc;
    auto record = [&](const RfGroupPtr& rf, std::string_view label) {
      any_pushed = true;
      total_keys += rf->DistinctKeys();
      AppendFilterDesc(desc, label);
    };
    auto target_of = [&](const auto& b) -> const auto& {
      return b.probe_target ? b.probe_target : spec.runtime_filter_probe_target;
    };
    for (const auto& b : spec.runtime_filter_bindings) {
      const auto& target = target_of(b);
      if (b.key_index >= build_cols.size() || !target) {
        continue;
      }
      const slot_t bcol = build_cols[b.key_index];
      if (b.probe_type == ValueType::kVarChar) {
        ASSIGN_OR_RETURN(std::optional<RfGroupPtr>, rf_opt,
                         BuildStringRuntimeFilter(ctx, jc.build_rows, bcol));
        if (rf_opt && *rf_opt && !(*rf_opt)->empty() &&
            target->AttachRuntimeFilter(*rf_opt, b.probe_leaf_col,
                                        ValueType::kVarChar)) {
          record(*rf_opt, (*rf_opt)->Describe());
        }
        continue;
      }
      RuntimeFilterBuilder cb(RuntimeFilterBuilder::kMaxJoinTrackedKeys);
      cb.Reserve(jc.build_rows.size());
      ValueType ct = ValueType::kNull;
      bool ok = true;
      for (size_t i = 0; i < jc.build_rows.size() && ok; ++i) {
        RETURN_IF_FAIL(PollCancel(ctx, i));
        const Row& row = jc.build_rows[i];
        if (bcol >= row.Count() ||
            (!row[bcol].IsNull() &&
             (row[bcol].IsUnsigned() || !IsIntOrDate(row[bcol].type) ||
              (ct != ValueType::kNull && row[bcol].type != ct)))) {
          ok = false;
        } else if (row[bcol].IsNull()) {
          cb.ObserveNull();
        } else {
          ct = row[bcol].type;
          cb.Observe(row[bcol].value.int_value);
        }
      }
      const ValueType eff = ct != ValueType::kNull ? ct : b.probe_type;
      RfGroupPtr rf = (ok && (ct == ValueType::kNull || eff == b.probe_type))
                          ? cb.Build(/*allow_reject_all=*/true)
                          : nullptr;
      if (rf && !rf->empty() && (rf->RejectsAll() || IsIntOrDate(eff)) &&
          target->AttachRuntimeFilter(rf, b.probe_leaf_col, eff)) {
        record(rf, rf->Describe());
      }
    }
    // Tuple-level composite filter when all bindings share one leaf scan.
    const auto& primary = target_of(spec.runtime_filter_bindings[0]);
    const bool same =
        spec.runtime_filter_bindings.size() >= 2 &&
        jc.build_rows.size() <=
            StringRuntimeFilterBuilder::kMaxTrackedStringKeys &&
        primary != nullptr &&
        std::ranges::all_of(spec.runtime_filter_bindings, [&](const auto& b) {
          return target_of(b) == primary;
        });
    if (same) {
      std::vector<slot_t> t_cols;
      std::vector<ValueType> t_types;
      std::vector<bool> t_ci;
      for (const auto& b : spec.runtime_filter_bindings) {
        if (b.key_index < build_cols.size()) {
          t_cols.push_back(b.probe_leaf_col);
          t_types.push_back(b.probe_type);
          t_ci.push_back(b.probe_type == ValueType::kVarChar);
        }
      }
      if (t_cols.size() >= 2) {
        StringRuntimeFilterBuilder tb(/*case_insensitive=*/false);
        std::string buf;
        bool ok = true;
        for (size_t i = 0; i < jc.build_rows.size() && ok; ++i) {
          RETURN_IF_FAIL(PollCancel(ctx, i));
          buf.clear();
          bool any_null = false;
          for (const auto& b : spec.runtime_filter_bindings) {
            if (b.key_index < build_cols.size() && !any_null) {
              const slot_t bcol = build_cols[b.key_index];
              ok = bcol < jc.build_rows[i].Count() &&
                   AppendTupleKeyValue(jc.build_rows[i][bcol], b.probe_type,
                                       &buf, &any_null);
            }
          }
          if (ok) {
            any_null ? tb.ObserveNull() : tb.Observe(buf);
          }
        }
        RfGroupPtr trf = ok ? tb.Build(/*allow_reject_all=*/true) : nullptr;
        if (trf && !trf->empty() &&
            primary->AttachCompositeRuntimeFilter(trf, t_cols, t_types, t_ci)) {
          record(trf, "tuple(" + trf->Describe() + ")");
        }
      }
    }
    jc.dynamic_filter_published = any_pushed;
    jc.dynamic_filter_keys = total_keys;
    jc.dynamic_filter_description =
        any_pushed ? std::move(desc) : "skipped=attach_refused";
    return Status::kSuccess;
  }
  jc.dynamic_filter_description = jc.any_null_safe ? "skipped=null_safe_key"
                                  : (!spec.runtime_filter_probe_target &&
                                     spec.runtime_filter_bindings.empty())
                                      ? "skipped=no_probe_target"
                                  : !outer_rf_kind_ok
                                      ? "skipped=unsupported_join_kind"
                                      : "skipped=unsupported_key_type";
  return Status::kSuccess;
}

Status TryBuildColumnarBuildChunk(const Ctx* ctx, JoinCtx& jc,
                                  size_t mem_bytes) {
  const Spec& spec = jc.spec;
  const Schema& bschema = BuildSchema(spec);
  const size_t ncols = bschema.ColumnCount();
  const bool build_only_outer =
      KeepBuildUnmatched(spec) && !KeepProbeUnmatched(spec);
  bool all_fixed_width = true;
  for (size_t i = 0; i < ncols; ++i) {
    const ValueType vt = bschema.GetColumn(i).Type();
    if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
        vt != ValueType::kDouble) {
      all_fixed_width = false;
      break;
    }
  }
  const size_t max_rows = all_fixed_width ? size_t{4000000} : size_t{2000000};
  const size_t max_bytes =
      all_fixed_width ? (size_t{64} << 20) : (size_t{256} << 20);
  const size_t est_bytes =
      all_fixed_width ? jc.build_rows.size() * ((ncols * sizeof(int64_t)) +
                                                sizeof(RowPosition) + 1)
                      : mem_bytes;
  if (ncols == 0 || jc.build_rows.empty() || jc.build_rows.size() > max_rows ||
      jc.key_mode != KeyMode::kInt64 || spec.residual_predicate ||
      (!build_only_outer && spec.kind != JoinKind::kInner &&
       spec.kind != JoinKind::kSemi) ||
      (ctx != nullptr && ctx->OperatorBudgetBytes() < (size_t{2} << 20)) ||
      est_bytes > max_bytes ||
      (ctx != nullptr && est_bytes > ctx->OperatorBudgetBytes() / 4)) {
    return Status::kSuccess;
  }
  const bool need_res = jc.resident_grant_cache != nullptr && est_bytes > 0;
  if (need_res && !jc.resident_grant_cache->Reserve(est_bytes)) {
    return Status::kSuccess;
  }
  ScopeExit release_res([&]() {
    if (need_res) {
      jc.resident_grant_cache->Release(est_bytes);
    }
  });
  for (size_t i = 0; i < jc.build_rows.size(); ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    if (jc.build_rows[i].Count() != ncols) {
      return Status::kSuccess;
    }
  }
  DataChunk bchunk(bschema, jc.build_rows.size());
  for (size_t i = 0; i < ncols; ++i) {
    bchunk.ColumnAt(i).SetAllowHeterogeneous(true);
  }
  for (size_t i = 0; i < jc.build_rows.size(); ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    bchunk.Append(jc.build_rows[i], i < jc.build_positions.size()
                                        ? jc.build_positions[i]
                                        : RowPosition());
  }
  for (size_t i = 0; i < ncols; ++i) {
    if (bchunk.ColumnAt(i).IsHeterogeneous()) {
      return Status::kSuccess;
    }
  }
  jc.build_chunk = std::move(bchunk);
  release_res.Release();
  return Status::kSuccess;
}

template <typename Workers, typename GetSet>
RfGroupPtr DrainStringSetsToFilter(Workers& workers, GetSet&& get_set,
                                   bool saw_null) {
  StringRuntimeFilterBuilder sb(/*case_insensitive=*/false);
  if (saw_null) {
    sb.ObserveNull();
  }
  for (auto& w : workers) {
    if (!w.initialized) {
      continue;
    }
    auto& sset = get_set(w);
    for (const std::string& s : sset) {
      sb.Observe(s);
      if (sb.overflowed()) {
        break;
      }
    }
    FreeContainer(sset);
    if (sb.overflowed()) {
      break;
    }
  }
  return sb.Build(/*allow_reject_all=*/true);
}

std::string_view HashJoinKindName(JoinKind kind, bool full_names) noexcept {
  switch (kind) {
    case JoinKind::kSemi:
      return "SemiHashJoin";
    case JoinKind::kAnti:
      return "AntiHashJoin";
    case JoinKind::kLeftOuter:
      return "LeftHashJoin";
    case JoinKind::kNullAwareAnti:
      return full_names ? "NullAwareAntiHashJoin" : "PartitionedHashJoin";
    case JoinKind::kRightOuter:
      return full_names ? "RightHashJoin" : "PartitionedHashJoin";
    case JoinKind::kFullOuter:
      return full_names ? "FullHashJoin" : "PartitionedHashJoin";
    default:
      return "PartitionedHashJoin";
  }
}

void RenderHashJoinNode(std::ostream& out, int indent, bool is_dump,
                        const OocHashJoinContext& jc, bool full_details,
                        size_t direct_batches = 0, size_t compact_batches = 0) {
  const OocHashJoinSpec& spec = jc.spec;
  const std::string pad = IndentPad(indent);
  const std::string cpad = IndentPad(indent + 2);
  out << pad << HashJoinKindName(spec.kind, full_details);
  if (jc.any_null_safe) {
    out << " null_safe=true";
  }
  if (spec.left_cols.size() != 1) {
    out << " keys=" << spec.left_cols.size();
  }
  if (spec.residual_predicate) {
    std::string text = spec.residual_predicate->ToString();
    if (text.size() >= 2 && text.front() == '(' && text.back() == ')') {
      text = text.substr(1, text.size() - 2);
    }
    out << " residual: " << text;
  }
  out << "\n";
  if (!is_dump) {
    return;
  }
  if (full_details && jc.semi_reduction_active) {
    const size_t pruned = jc.semi_build_rows >= jc.semi_build_rows_kept
                              ? (jc.semi_build_rows - jc.semi_build_rows_kept)
                              : 0;
    out << cpad << "SemiReduction " << jc.semi_reduction_description
        << " probe_keys=" << jc.semi_reduction_probe_keys
        << " build_rows=" << jc.semi_build_rows
        << " build_rows_kept=" << jc.semi_build_rows_kept
        << " build_rows_pruned=" << pruned
        << " duplicate_keys_pruned=" << jc.semi_duplicate_keys_pruned << "\n";
  }
  if (!jc.dynamic_filter_description.empty()) {
    out << cpad
        << "DynamicFilter build_side=" << (spec.build_left ? "left" : "right")
        << " published=";
    if (jc.dynamic_filter_description.starts_with("skipped=")) {
      out << "none " << jc.dynamic_filter_description << "\n";
    } else {
      out << (jc.dynamic_filter_published ? "scan" : "join");
      if (!jc.dynamic_filter_published) {
        out << " attach_reason="
            << (spec.runtime_filter_probe_target ? "target_refused"
                                                 : "no_probe_target");
      }
      out << " " << jc.dynamic_filter_description << "\n"
          << cpad << "probe_rows_scanned=" << jc.dynamic_filter_probe_rows
          << " probe_rows_pruned=" << jc.dynamic_filter_rejected << "\n"
          << cpad
          << "probe_rows_null_rejected=" << jc.dynamic_filter_null_rejected
          << "\n";
    }
  }
  if (jc.finalized && spec.kind == JoinKind::kInner) {
    if (full_details && (direct_batches != 0 || compact_batches != 0)) {
      out << cpad << "FilteredHashProbe direct_batches=" << direct_batches
          << " compact_batches=" << compact_batches << '\n';
    }
    out << cpad << "HashJoin actual_build_rows=" << jc.build_total_rows
        << " actual_probe_rows=" << jc.actual_probe_rows
        << " join_matches=" << jc.join_matches << "\n";
    if (jc.build_total_rows == 0 && !jc.probe_opened) {
      out << cpad << "EmptyBuildShortCircuit probe_opened=false\n";
    }
    if (jc.small_build_runtime_filter) {
      out << cpad << "RuntimeFilter type=exact_set keys="
          << jc.small_build_distinct_keys << "\n"
          << cpad << "probe_rows_rejected="
          << (jc.dynamic_filter_rejected + jc.dynamic_filter_null_rejected)
          << "\n"
          << cpad
          << "probe_rows_null_rejected=" << jc.dynamic_filter_null_rejected
          << "\n";
    }
    if (full_details && !spec.dynamic_filter && !jc.spilled &&
        jc.small_build_runtime_filter &&
        jc.actual_probe_rows > kNestedLoopProbeLimit &&
        jc.actual_probe_rows < kAdaptiveParallelProbeLimit) {
      out << cpad << "AdaptiveJoin initial=NestedLoop final=HashJoin\n"
          << cpad << "switch_reason=outer_rows_exceeded_threshold\n";
    }
  }
}

}  // namespace

size_t PipelineJoinHashIndex::AllocatedBytes() const {
  return (slots_.capacity() * sizeof(size_t)) +
         (slot_int_keys_.capacity() * sizeof(int64_t)) +
         (slot_byte_keys_.capacity() * sizeof(std::pair<size_t, size_t>)) +
         (entries_.capacity() * sizeof(Entry)) + arena_.capacity();
}

void PipelineJoinHashIndex::Init(KeyMode mode, size_t expected_entries) {
  mode_ = mode;
  entries_.clear();
  arena_.clear();
  size_t slots = 16;
  while (slots * 7 < expected_entries * 10) {
    slots <<= 1;
  }
  slots_.assign(slots, kNil);
  if (mode_ == KeyMode::kInt64) {
    slot_int_keys_.assign(slots, 0);
    FreeContainer(slot_byte_keys_);
  } else {
    FreeContainer(slot_int_keys_);
    slot_byte_keys_.assign(slots, {0, 0});
  }
  mask_ = slots - 1;
  occupied_slots_ = 0;
  entries_.reserve(expected_entries);
}

uint64_t PipelineJoinHashIndex::HashInt64(int64_t key) {
  return HashInt64Key(key);
}

uint64_t PipelineJoinHashIndex::HashBytes(std::string_view key) {
  return HashBytesKey(key);
}

void PipelineJoinHashIndex::StoreSlotKey(size_t slot, int64_t int_key,
                                         std::string_view byte_key) {
  if (mode_ == KeyMode::kInt64) {
    slot_int_keys_[slot] = int_key;
    return;
  }
  const size_t off = arena_.size();
  arena_.append(byte_key);
  slot_byte_keys_[slot] = {off, byte_key.size()};
}

bool PipelineJoinHashIndex::SlotKeyEquals(size_t slot, int64_t int_key,
                                          std::string_view byte_key) const {
  if (mode_ == KeyMode::kInt64) {
    return slot_int_keys_[slot] == int_key;
  }
  const auto& span = slot_byte_keys_[slot];
  return std::string_view(arena_.data() + span.first, span.second) == byte_key;
}

void PipelineJoinHashIndex::Insert(uint64_t hash, int64_t int_key,
                                   std::string_view byte_key,
                                   size_t row_index) {
  if (occupied_slots_ * 10 >= slots_.size() * 7) {
    Grow();
  }
  size_t idx = hash & mask_;
  for (;;) {
    const size_t head = slots_[idx];
    if (head == kNil) {
      StoreSlotKey(idx, int_key, byte_key);
      ++occupied_slots_;
      slots_[idx] = entries_.size();
      entries_.push_back(Entry{.row = row_index, .next = kNil});
      return;
    }
    if (SlotKeyEquals(idx, int_key, byte_key)) {
      entries_.push_back(Entry{.row = row_index, .next = slots_[idx]});
      slots_[idx] = entries_.size() - 1;
      return;
    }
    idx = (idx + 1) & mask_;
  }
}

Status PipelineJoinHashIndex::BuildInt64Parallel(
    const std::vector<Row>& rows, slot_t key_col, size_t dop,
    RuntimeFilterBuilder* rf_builder) {
  const size_t n = rows.size();
  Init(KeyMode::kInt64, n);
  if (n == 0) {
    return Status::kSuccess;
  }
  entries_.assign(n, Entry{.row = 0, .next = kNil});
  const size_t cap = slots_.size();
  constexpr size_t kParts = 64;
  if (cap < kParts * 16 || dop <= 1) {
    for (size_t r = 0; r < n; ++r) {
      const Row& row = rows[r];
      if (key_col >= row.Count() || !IsIntOrDate(row[key_col].type)) {
        if (rf_builder != nullptr) {
          rf_builder->ObserveNull();
        }
        continue;
      }
      const int64_t k = row[key_col].value.int_value;
      Insert(HashInt64(k), k, {}, r);
      if (rf_builder != nullptr) {
        rf_builder->Observe(k);
      }
    }
    return Status::kSuccess;
  }
  const size_t part_size = cap / kParts;
  const auto shift = static_cast<unsigned>(std::countr_zero(part_size));
  struct KeyItem {
    size_t row_idx;
    int64_t key;
    uint64_t hash;
  };
  const size_t workers = std::min<size_t>(dop, 16);
  std::vector<std::array<std::vector<KeyItem>, kParts>> worker_parts(workers);
  std::vector<uint8_t> worker_saw_null(workers, 0);
  const size_t rows_per_worker = (n + workers - 1) / workers;
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
    const size_t begin = w * rows_per_worker;
    const size_t end = std::min(n, begin + rows_per_worker);
    if (begin >= end) {
      return;
    }
    auto& parts = worker_parts[w];
    const size_t est = ((end - begin) / kParts) + 16;
    for (size_t p = 0; p < kParts; ++p) {
      parts[p].reserve(est);
    }
    bool saw_null = false;
    for (size_t r = begin; r < end; ++r) {
      const Row& row = rows[r];
      if (key_col >= row.Count() || !IsIntOrDate(row[key_col].type)) {
        saw_null = true;
        continue;
      }
      const int64_t k = row[key_col].value.int_value;
      const uint64_t h = HashInt64(k);
      const size_t p = (h & mask_) >> shift;
      parts[p].push_back(KeyItem{.row_idx = r, .key = k, .hash = h});
    }
    if (saw_null) {
      worker_saw_null[w] = 1;
    }
  }));

  std::array<std::vector<KeyItem>, kParts> overflows;
  std::array<size_t, kParts> part_occ{};
  std::atomic<size_t> next_p{0};
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t /*w*/) {
    for (;;) {
      const size_t p = next_p.fetch_add(1, std::memory_order_relaxed);
      if (p >= kParts) {
        break;
      }
      const size_t slot_begin = p * part_size;
      const size_t slot_end = slot_begin + part_size;
      size_t local_occ = 0;
      auto& ovf = overflows[p];
      for (size_t w = 0; w < workers; ++w) {
        for (const KeyItem& item : worker_parts[w][p]) {
          size_t idx = item.hash & mask_;
          bool placed = false;
          while (idx < slot_end) {
            const size_t head = slots_[idx];
            if (head == kNil) {
              slot_int_keys_[idx] = item.key;
              slots_[idx] = item.row_idx;
              entries_[item.row_idx] = Entry{.row = item.row_idx, .next = kNil};
              ++local_occ;
              placed = true;
              break;
            }
            if (slot_int_keys_[idx] == item.key) {
              entries_[item.row_idx] = Entry{.row = item.row_idx, .next = head};
              slots_[idx] = item.row_idx;
              placed = true;
              break;
            }
            ++idx;
          }
          if (!placed) {
            ovf.push_back(item);
          }
        }
        std::vector<KeyItem>().swap(worker_parts[w][p]);
      }
      part_occ[p] = local_occ;
    }
  }));

  for (size_t p = 0; p < kParts; ++p) {
    occupied_slots_ += part_occ[p];
    for (const KeyItem& item : overflows[p]) {
      size_t idx = item.hash & mask_;
      for (;;) {
        const size_t head = slots_[idx];
        if (head == kNil) {
          slot_int_keys_[idx] = item.key;
          slots_[idx] = item.row_idx;
          entries_[item.row_idx] = Entry{.row = item.row_idx, .next = kNil};
          ++occupied_slots_;
          break;
        }
        if (slot_int_keys_[idx] == item.key) {
          entries_[item.row_idx] = Entry{.row = item.row_idx, .next = head};
          slots_[idx] = item.row_idx;
          break;
        }
        idx = (idx + 1) & mask_;
      }
    }
  }

  if (rf_builder != nullptr) {
    for (uint8_t sn : worker_saw_null) {
      if (sn != 0U) {
        rf_builder->ObserveNull();
        break;
      }
    }
    rf_builder->Reserve(occupied_slots_);
    for (size_t s = 0; s < cap; ++s) {
      if (slots_[s] != kNil) {
        rf_builder->Observe(slot_int_keys_[s]);
      }
    }
  }
  return Status::kSuccess;
}

Status PipelineJoinHashIndex::BuildInt64Parallel(
    const DataChunk& chunk, slot_t key_col, size_t dop,
    RuntimeFilterBuilder* rf_builder) {
  const size_t n = chunk.Size();
  Init(KeyMode::kInt64, n);
  if (n == 0) {
    return Status::kSuccess;
  }
  const ColumnVector& kc = chunk.ColumnAt(key_col);
  const int64_t* keys = kc.IntegerData().data();
  const auto& nulls = kc.NullBitmap();
  const bool has_nulls = !nulls.empty();
  auto is_null_at = [&](size_t r) noexcept -> bool {
    if (!has_nulls) {
      return false;
    }
    const size_t nw = r >> 6;
    return nw < nulls.size() && ((nulls[nw] >> (r & 63U)) & 1U) != 0U;
  };
  entries_.assign(n, Entry{.row = 0, .next = kNil});
  const size_t cap = slots_.size();
  constexpr size_t kParts = 64;
  if (cap < kParts * 16 || dop <= 1) {
    for (size_t r = 0; r < n; ++r) {
      if (is_null_at(r)) {
        if (rf_builder != nullptr) {
          rf_builder->ObserveNull();
        }
        continue;
      }
      const int64_t k = keys[r];
      Insert(HashInt64(k), k, {}, r);
      if (rf_builder != nullptr) {
        rf_builder->Observe(k);
      }
    }
    return Status::kSuccess;
  }
  const size_t part_size = cap / kParts;
  const auto shift = static_cast<unsigned>(std::countr_zero(part_size));
  struct KeyItem {
    size_t row_idx;
    int64_t key;
    uint64_t hash;
  };
  const size_t workers = std::min<size_t>(dop, 16);
  std::vector<std::array<std::vector<KeyItem>, kParts>> worker_parts(workers);
  std::vector<uint8_t> worker_saw_null(workers, 0);
  const size_t rows_per_worker = (n + workers - 1) / workers;
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t w) {
    const size_t begin = w * rows_per_worker;
    const size_t end = std::min(n, begin + rows_per_worker);
    if (begin >= end) {
      return;
    }
    auto& parts = worker_parts[w];
    const size_t est = ((end - begin) / kParts) + 16;
    for (size_t p = 0; p < kParts; ++p) {
      parts[p].reserve(est);
    }
    bool saw_null = false;
    for (size_t r = begin; r < end; ++r) {
      if (is_null_at(r)) {
        saw_null = true;
        continue;
      }
      const int64_t k = keys[r];
      const uint64_t h = HashInt64(k);
      const size_t p = (h & mask_) >> shift;
      parts[p].push_back(KeyItem{.row_idx = r, .key = k, .hash = h});
    }
    if (saw_null) {
      worker_saw_null[w] = 1;
    }
  }));

  std::array<std::vector<KeyItem>, kParts> overflows;
  std::array<size_t, kParts> part_occ{};
  std::atomic<size_t> next_p{0};
  RETURN_IF_FAIL(RunParallelTasks(workers, [&](size_t /*w*/) {
    for (;;) {
      const size_t p = next_p.fetch_add(1, std::memory_order_relaxed);
      if (p >= kParts) {
        break;
      }
      const size_t slot_begin = p * part_size;
      const size_t slot_end = slot_begin + part_size;
      size_t local_occ = 0;
      auto& ovf = overflows[p];
      for (size_t w = 0; w < workers; ++w) {
        for (const KeyItem& item : worker_parts[w][p]) {
          size_t idx = item.hash & mask_;
          bool placed = false;
          while (idx < slot_end) {
            const size_t head = slots_[idx];
            if (head == kNil) {
              slot_int_keys_[idx] = item.key;
              slots_[idx] = item.row_idx;
              entries_[item.row_idx] = Entry{.row = item.row_idx, .next = kNil};
              ++local_occ;
              placed = true;
              break;
            }
            if (slot_int_keys_[idx] == item.key) {
              entries_[item.row_idx] = Entry{.row = item.row_idx, .next = head};
              slots_[idx] = item.row_idx;
              placed = true;
              break;
            }
            ++idx;
          }
          if (!placed) {
            ovf.push_back(item);
          }
        }
        std::vector<KeyItem>().swap(worker_parts[w][p]);
      }
      part_occ[p] = local_occ;
    }
  }));

  for (size_t p = 0; p < kParts; ++p) {
    occupied_slots_ += part_occ[p];
    for (const KeyItem& item : overflows[p]) {
      size_t idx = item.hash & mask_;
      for (;;) {
        const size_t head = slots_[idx];
        if (head == kNil) {
          slot_int_keys_[idx] = item.key;
          slots_[idx] = item.row_idx;
          entries_[item.row_idx] = Entry{.row = item.row_idx, .next = kNil};
          ++occupied_slots_;
          break;
        }
        if (slot_int_keys_[idx] == item.key) {
          entries_[item.row_idx] = Entry{.row = item.row_idx, .next = head};
          slots_[idx] = item.row_idx;
          break;
        }
        idx = (idx + 1) & mask_;
      }
    }
  }

  if (rf_builder != nullptr) {
    for (uint8_t sn : worker_saw_null) {
      if (sn != 0U) {
        rf_builder->ObserveNull();
        break;
      }
    }
    rf_builder->Reserve(occupied_slots_);
    for (size_t s = 0; s < cap; ++s) {
      if (slots_[s] != kNil) {
        rf_builder->Observe(slot_int_keys_[s]);
      }
    }
  }
  return Status::kSuccess;
}

size_t PipelineJoinHashIndex::Find(uint64_t hash, int64_t int_key,
                                   std::string_view byte_key) const {
  size_t idx = hash & mask_;
#if defined(__GNUC__) || defined(__clang__)
  __builtin_prefetch(&slots_[(idx + 2) & mask_], 0, 1);
#endif
  for (;;) {
    const size_t head = slots_[idx];
    if (head == kNil) [[likely]] {
      return kNil;
    }
    if (SlotKeyEquals(idx, int_key, byte_key)) [[likely]] {
      return head;
    }
    idx = (idx + 1) & mask_;
  }
}

size_t PipelineJoinHashIndex::ChainNext(size_t entry) const {
  return entries_[entry].next;
}

size_t PipelineJoinHashIndex::RowIndex(size_t entry) const {
  return entries_[entry].row;
}

PipelineJoinHashIndex::Int64Slots PipelineJoinHashIndex::ViewInt64Slots()
    const {
  return {.heads = slots_.data(), .keys = slot_int_keys_.data(), .mask = mask_};
}

void PipelineJoinHashIndex::PrefetchInt64(uint64_t hash) const {
#if defined(__GNUC__) || defined(__clang__)
  const size_t slot = hash & mask_;
  __builtin_prefetch(&slots_[slot], 0, 1);
  __builtin_prefetch(&slot_int_keys_[slot], 0, 1);
#else
  (void)hash;
#endif
}

void PipelineJoinHashIndex::Grow() {
  const size_t new_count = slots_.size() * 2;
  const size_t new_mask = new_count - 1;
  std::vector<size_t> new_slots(new_count, kNil);
  std::vector<int64_t> new_int_keys;
  decltype(slot_byte_keys_) new_byte_keys;
  if (mode_ == KeyMode::kInt64) {
    new_int_keys.resize(new_count);
  } else {
    new_byte_keys.resize(new_count);
  }
  for (size_t old = 0; old <= mask_; ++old) {
    if (slots_[old] == kNil) {
      continue;
    }
    const uint64_t hash = mode_ == KeyMode::kInt64
                              ? HashInt64Key(slot_int_keys_[old])
                              : HashBytesKey(std::string_view(
                                    arena_.data() + slot_byte_keys_[old].first,
                                    slot_byte_keys_[old].second));
    size_t idx = hash & new_mask;
    while (new_slots[idx] != kNil) {
      idx = (idx + 1) & new_mask;
    }
    if (mode_ == KeyMode::kInt64) {
      new_int_keys[idx] = slot_int_keys_[old];
    } else {
      new_byte_keys[idx] = slot_byte_keys_[old];
    }
    new_slots[idx] = slots_[old];
  }
  slots_ = std::move(new_slots);
  slot_int_keys_ = std::move(new_int_keys);
  slot_byte_keys_ = std::move(new_byte_keys);
  mask_ = new_mask;
}

void OocHashJoinContext::SetBuildOpsExplain(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  CaptureOpRefExplain(ops, &build_ops_explain);
}

void OocHashJoinContext::SetProbeOpsExplain(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) {
  CaptureOpRefExplain(ops, &probe_ops_explain);
}

void OocHashJoinContext::ReleaseResidentMemory() noexcept {
  // swap releases capacity without allocating (shrink_to_fit may throw).
  build_chunk.reset();
  ReleaseRows(build_rows, build_positions);
  FreeContainer(build_matched);
  hash_index = PipelineJoinHashIndex();
  hybrid_p0_resident = false;
  resident_grant_cache.reset();
  resident_guard.reset();
  ClearSemiDomain(*this);
}

OocHashJoinContext::~OocHashJoinContext() {
  reduced_probe_store.reset();
  BucketVec buckets;
  buckets.swap(build_buckets);
  for (const OocBuildSpillBucket& b : buckets) {
    DropSegmentsIfAlive(spill_store, spill_store_alive, b.segment_ids);
  }
  ReleaseResidentMemory();
}

// --- OocSemiProbeIntakeSink ---

OocSemiProbeIntakeSink::OocSemiProbeIntakeSink(
    std::shared_ptr<OocHashJoinContext> join_ctx, std::string label)
    : join_ctx_(std::move(join_ctx)), label_(std::move(label)) {}

OocSemiProbeIntakeSink::~OocSemiProbeIntakeSink() {
  grant_cache_.reset();
  consumer_guard_.reset();
}

Status OocSemiProbeIntakeSink::Init(PipelineContext* ctx,
                                    size_t /*worker_count*/) {
  auto& jc = *join_ctx_;
  InitJoinStore(ctx, jc, consumer_guard_);
  budget_bytes_ = ctx->OperatorBudgetBytes();
  max_domain_keys_ =
      jc.spec.semi_reduction_max_domain_keys.value_or(size_t{1} << 20);
  EnsureCache(ctx, grant_cache_);
  if (jc.semi_probe_rescan) {
    jc.reduced_probe_store.reset();
  } else {
    SpillableStore::Options opts;
    opts.spill_store = &ctx->spill_store;
    opts.memory_budget_bytes =
        budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_ / 2, 16384) : 0;
    opts.grant = &ctx->grant;
    opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    jc.reduced_probe_store = std::make_unique<SpillableStore>(opts);
  }
  jc.semi_domain_grant_cache.reset();
  jc.semi_domain_guard.reset();
  domain_ = std::make_unique<PipelineJoinHashIndex>();
  domain_->Init(KeyMode::kBytes, 0);
  domain_bytes_ = domain_keys_ = 0;
  domain_capped_ = false;
  semi_rf_ok_ = !jc.any_null_safe && ProbeCols(jc.spec).size() == 1;
  semi_rf_type_ = Vt::kNull;
  semi_rf_builder_ = RuntimeFilterBuilder{};
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::Consume(PipelineContext* ctx,
                                       size_t /*worker_id*/,
                                       const DataChunk& input) {
  auto& jc = *join_ctx_;
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (jc.reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(jc.reduced_probe_store->AppendChunk(input));
  }
  if (domain_capped_ || domain_ == nullptr) {
    return Status::kSuccess;
  }
  const auto& pcols = ProbeCols(jc.spec);
  const auto* ns = NullSafePtr(jc.spec, jc.any_null_safe);
  if (semi_rf_ok_ && pcols.size() == 1 && pcols[0] < input.ColumnCount()) {
    const ColumnVector& pcol = input.ColumnAt(pcols[0]);
    const Vt pt = pcol.Type();
    if (pt == Vt::kNull && !pcol.IsHeterogeneous()) {
      // All-NULL batch contributes no keys to runtime filter.
    } else if (!pcol.IsHeterogeneous() && !pcol.IsUnsigned() &&
               (pt == Vt::kInt64 || pt == Vt::kDate) &&
               pcol.IntegerData().size() >= pcol.Size() &&
               (semi_rf_type_ == Vt::kNull || semi_rf_type_ == pt)) {
      semi_rf_type_ = pt;
      const int64_t* keys = pcol.IntegerData().data();
      const auto& nulls = pcol.NullBitmap();
      const bool has_nulls = !nulls.empty();
      for (size_t r = 0; r < input.Size(); ++r) {
        const size_t pr = input.MapRowIndex(r);
        const size_t nw = pr >> 6;
        if (!has_nulls || nw >= nulls.size() ||
            ((nulls[nw] >> (pr & 63U)) & 1U) == 0U) {
          semi_rf_builder_.Observe(keys[pr]);
        }
      }
    } else {
      semi_rf_ok_ = false;
    }
  }
  const size_t cap = budget_bytes_ > 0
                         ? std::max<size_t>(budget_bytes_ / 2, 32768)
                         : std::numeric_limits<size_t>::max();
  for (size_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, r));
    const ExtractedJoinKey k =
        ExtractJoinKey(input.RowAt(r), pcols, KeyMode::kBytes, Vt::kInt64,
                       &key_scratch_, ns, jc.any_null_safe, nullptr, true);
    if (!k.valid || domain_->Find(k.hash, 0, key_scratch_) != kNil) {
      continue;
    }
    const size_t est = key_scratch_.size() + 48;
    if (domain_keys_ >= max_domain_keys_ ||
        WillAddExceedRaw(domain_bytes_, est, cap) ||
        (grant_cache_.has_value() && !grant_cache_->Reserve(est))) {
      domain_capped_ = true;
      domain_.reset();
      domain_bytes_ = 0;
      ReleaseCache(CachePtr(grant_cache_));
      break;
    }
    domain_->Insert(k.hash, 0, key_scratch_, domain_keys_++);
    domain_bytes_ += est;
    ObserveOocPeakMemory(domain_bytes_, &last_reported_peak_bytes_);
  }
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::OnSpillRequested(PipelineContext* /*ctx*/) {
  if (join_ctx_ != nullptr && join_ctx_->reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(join_ctx_->reduced_probe_store->ForceSpill());
  }
  if (!domain_capped_ && domain_ != nullptr) {
    domain_capped_ = true;
    domain_.reset();
    domain_bytes_ = 0;
  }
  ReleaseCache(CachePtr(grant_cache_));
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSemiProbeIntakeSink::Finalize(
    PipelineContext* /*ctx*/) {
  auto& jc = *join_ctx_;
  FlushOocPeakMemory(domain_bytes_, &last_reported_peak_bytes_);
  CaptureSourceDumpSnapshot(jc.probe_source_weak, &jc.probe_explain_snapshot);
  SnapshotOpRefsDumpExplain(&jc.probe_ops_explain);
  if (jc.reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(jc.reduced_probe_store->Seal());
    RETURN_IF_FAIL(jc.reduced_probe_store->ResetCursor());
  }
  ClearSemiDomain(jc);
  if (domain_capped_) {
    jc.semi_reduction_probe_keys = 0;
    jc.semi_reduction_description = "fallback=domain_cap";
  } else {
    jc.semi_probe_domain = std::move(domain_);
    jc.semi_kept_ordinals.assign(domain_keys_, 0);
    jc.semi_reduction_probe_keys = domain_keys_;
    jc.semi_reduction_description =
        domain_keys_ == 0 ? "empty_probe_domain" : "probe_key_domain";
    if (semi_rf_ok_ && domain_keys_ > 0 && semi_rf_type_ != Vt::kNull) {
      auto rf = semi_rf_builder_.Build();
      if (rf && !rf->empty()) {
        jc.semi_probe_runtime_filter = rf;
        if (jc.spec.kind != JoinKind::kNullAwareAnti &&
            jc.spec.semi_build_rf_target != nullptr &&
            jc.spec.semi_build_rf_type == semi_rf_type_) {
          jc.spec.semi_build_rf_target->AttachRuntimeFilter(
              rf, jc.spec.semi_build_rf_col, semi_rf_type_);
        }
      }
    }
    if (domain_bytes_ > 0) {
      jc.semi_domain_grant_cache = std::move(grant_cache_);
      jc.semi_domain_guard = std::move(consumer_guard_);
    }
  }
  jc.semi_intake_completed = true;
  grant_cache_.reset();
  consumer_guard_.reset();
  return EmptySource("SemiProbeIntakeDone");
}

// --- OocHashBuildSink ---

OocHashBuildSink::OocHashBuildSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                                   std::string label)
    : join_ctx_(std::move(join_ctx)), label_(std::move(label)) {}

OocHashBuildSink::~OocHashBuildSink() {
  for (WorkerState& ws : workers_) {
    AbortWriters(ws.bucket_writers, ws.bucket_chunks);
    ReleaseCache(ws.grant_cache.get());
  }
  workers_.clear();
  AbortWriters(bucket_writers_, bucket_chunks_);
  ResetCache(spill_grant_cache_);
  if (join_ctx_ != nullptr && !join_ctx_->finalized) {
    join_ctx_->ReleaseResidentMemory();
  }
  consumer_guard_.reset();
}

Status OocHashBuildSink::Init(PipelineContext* ctx, size_t worker_count) {
  auto& jc = *join_ctx_;
  InitJoinStore(ctx, jc, consumer_guard_);
  budget_bytes_ = ActiveBudget(jc, ctx);
  jc.resident_grant_cache = std::make_unique<BatchCache>(
      &ctx->grant, ComputeOocGrantRefillBytes(budget_bytes_, 16384));
  worker_count_ = std::max<size_t>(1, worker_count);
  const bool parallel = worker_count_ > 1 && (!jc.semi_intake_completed ||
                                              jc.semi_probe_domain != nullptr);
  const size_t pwb =
      PerWorkerBudget(budget_bytes_, parallel ? worker_count_ : 1);
  size_t base_io = 0;
  jc.root_fanout_bits =
      RecursivePartitioner::ComputeFanoutBits(budget_bytes_, &base_io);
  const size_t fanout = size_t{1} << jc.root_fanout_bits;
  jc.serial_io_buf_bytes = base_io;
  jc.io_buf_bytes =
      (parallel && budget_bytes_ > 0)
          ? std::max<size_t>(
                2048, std::min(base_io,
                               (budget_bytes_ / 2) / (worker_count_ * fanout)))
          : base_io;
  combined_ = hybrid_p0_active_ = false;
  hybrid_p0_budget_bytes_ = 0;
  shared_worker_mem_bytes_.store(0, std::memory_order_relaxed);
  spill_grant_cache_.reset();
  if (parallel) {
    InitWorkers(workers_, worker_count_, pwb,
                ComputeOocGrantRefillBytes(pwb, 4096));
    FlushUnusedCache(jc.resident_grant_cache.get());
    return Status::kSuccess;
  }
  workers_.clear();
  worker_count_ = 1;
  semi_seen_capped_ = false;
  return Status::kSuccess;
}

void OocHashBuildSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                               WorkerState* w) {
  if (w->initialized) {
    return;
  }
  w->initialized = true;
  w->build_key_ci.assign(BuildCols(join_ctx_->spec).size(), 0);
  if (ctx != nullptr) {
    w->grant_cache = std::make_unique<BatchCache>(&ctx->grant, w->refill_bytes);
  }
}

Status OocHashBuildSink::SpillHybridPartitionZero(PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  if (!hybrid_p0_active_) {
    return Status::kSuccess;
  }
  hybrid_p0_active_ = false;
  ReleaseCache(jc.resident_grant_cache.get());
  if (jc.build_rows.empty()) {
    mem_bytes_ = 0;
    return Status::kSuccess;
  }
  const size_t budget = ActiveBudget(jc, ctx, budget_bytes_);
  const size_t bcap = GraceWriteBatchBytesFor(budget, bucket_writers_.size());
  const size_t tcap = GraceTotalStagingCapFor(budget);
  const GraceBucketRef gb{&bucket_writers_,     &bucket_chunks_,
                          &bucket_batch_bytes_, &bucket_row_counts_,
                          &bucket_est_bytes_,   &bucket_total_batch_bytes_,
                          &codec_scratch_};
  for (size_t i = 0; i < jc.build_rows.size(); ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    const size_t rb = RowMemBytes(jc.build_rows[i]);
    jc.total_build_bytes += rb;
    RETURN_IF_FAIL(gb.Append(spill_grant_cache_.get(), 0,
                             std::move(jc.build_rows[i]), jc.build_positions[i],
                             rb, bcap, tcap));
  }
  ReleaseRows(jc.build_rows, jc.build_positions);
  mem_bytes_ = 0;
  return Status::kSuccess;
}

Status OocHashBuildSink::TransitionToSpill(PipelineContext* ctx,
                                           bool allow_hybrid_p0) {
  auto& jc = *join_ctx_;
  if (spilled_) {
    return (!allow_hybrid_p0 && hybrid_p0_active_)
               ? SpillHybridPartitionZero(ctx)
               : Status::kSuccess;
  }
  const size_t fanout = size_t{1} << jc.root_fanout_bits;
  const size_t budget = ActiveBudget(jc, ctx, budget_bytes_);
  const size_t wbuf = SerialWriterBuf(jc, budget, fanout);
  GraceBucketSet gb;
  gb.Init(&ctx->spill_store, fanout, wbuf, budget);
  gb.scratch = std::move(codec_scratch_);
  auto staging = std::make_unique<BatchCache>(&ctx->grant, wbuf);
  bool keep_p0 =
      allow_hybrid_p0 && !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
      !jc.semi_intake_completed && jc.spec.kind != JoinKind::kNullAwareAnti &&
      budget >= (size_t{256} << 10) && !ctx->grant.SpillRequested();
  const size_t p0_budget = keep_p0 ? (budget / 2) : 0;
  std::vector<size_t> p0_idx;
  size_t p0_mem = 0, spilled_bytes = 0;
  std::unique_ptr<BatchCache> p0_grant;
  if (keep_p0) {
    p0_grant = std::make_unique<BatchCache>(&ctx->grant,
                                            ComputeOocGrantRefillBytes(budget));
  }
  for (size_t i = 0; i < jc.build_rows.size(); ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    const Row& row = jc.build_rows[i];
    const uint32_t bucket = RootBucket(jc, row, false, &key_scratch_);
    const size_t rb = RowMemBytes(row);
    if (bucket == 0 && keep_p0) {
      if (!WillAdd2Exceed(p0_mem, rb,
                          EstimateJoinHashIndexBytes(p0_idx.size() + 1),
                          p0_budget) &&
          (p0_grant == nullptr || p0_grant->Reserve(rb))) {
        p0_idx.push_back(i);
        p0_mem += rb;
        continue;
      }
      keep_p0 = false;
      ResetCache(p0_grant);
      for (size_t fi = 0; fi < p0_idx.size(); ++fi) {
        RETURN_IF_FAIL(PollCancel(ctx, fi));
        const size_t pi = p0_idx[fi];
        const size_t prb = RowMemBytes(jc.build_rows[pi]);
        RETURN_IF_FAIL(gb.Append(staging.get(), 0, Row(jc.build_rows[pi]),
                                 jc.build_positions[pi], prb));
        spilled_bytes += prb;
      }
      p0_idx.clear();
      p0_mem = 0;
    }
    RETURN_IF_FAIL(
        gb.Append(staging.get(), bucket, Row(row), jc.build_positions[i], rb));
    spilled_bytes += rb;
  }
  MoveBucketSetTo(gb, bucket_writers_, bucket_chunks_, bucket_batch_bytes_,
                  bucket_row_counts_, bucket_est_bytes_,
                  bucket_total_batch_bytes_);
  codec_scratch_ = std::move(gb.scratch);
  spill_grant_cache_ = std::move(staging);
  jc.total_build_bytes += spilled_bytes;
  if (keep_p0) {
    std::vector<Row> p0_rows;
    std::vector<RowPosition> p0_pos;
    p0_rows.reserve(p0_idx.size());
    p0_pos.reserve(p0_idx.size());
    for (size_t ci = 0; ci < p0_idx.size(); ++ci) {
      RETURN_IF_FAIL(PollCancel(ctx, ci));
      p0_rows.push_back(std::move(jc.build_rows[p0_idx[ci]]));
      p0_pos.push_back(jc.build_positions[p0_idx[ci]]);
    }
    jc.build_rows = std::move(p0_rows);
    jc.build_positions = std::move(p0_pos);
    if (jc.resident_grant_cache != nullptr) {
      jc.resident_grant_cache->ReleaseAll();
      if (p0_grant != nullptr) {
        *jc.resident_grant_cache = std::move(*p0_grant);
      }
    }
  } else {
    ReleaseRows(jc.build_rows, jc.build_positions);
    ReleaseCache(jc.resident_grant_cache.get());
  }
  mem_bytes_ = keep_p0 ? p0_mem : 0;
  hybrid_p0_active_ = keep_p0;
  hybrid_p0_budget_bytes_ = keep_p0 ? p0_budget : 0;
  spilled_ = true;
  return Status::kSuccess;
}

Status OocHashBuildSink::TransitionWorkerToSpill(PipelineContext* ctx,
                                                 WorkerState* w) {
  auto& jc = *join_ctx_;
  if (w->spilled) {
    return Status::kSuccess;
  }
  if (w->tuple_mode && w->build_tuples.has_value()) {
    DemoteTupleCollectionToRows(*w->build_tuples, &w->build_rows,
                                &w->build_positions);
    w->build_tuples.reset();
    w->tuple_mode = false;
    w->columnar_disabled = true;
  }
  if (w->columnar_mode && w->build_chunk.has_value()) {
    const DataChunk& bc = *w->build_chunk;
    ReserveGeometric(w->build_rows, bc.Size());
    ReserveGeometric(w->build_positions, bc.Size());
    for (size_t i = 0; i < bc.Size(); ++i) {
      w->build_rows.push_back(bc.RowAt(i));
      w->build_positions.push_back(bc.PositionAt(i));
    }
    w->build_chunk.reset();
    w->columnar_mode = false;
    w->columnar_disabled = true;
  }
  if (w->reported_shared_bytes > 0) {
    shared_worker_mem_bytes_.fetch_sub(w->reported_shared_bytes,
                                       std::memory_order_relaxed);
    w->reported_shared_bytes = 0;
  }
  const size_t fanout = size_t{1} << jc.root_fanout_bits;
  const size_t wbuf =
      GraceWriterBufferBytesFor(w->budget_bytes, fanout, jc.io_buf_bytes);
  GraceBucketSet gb;
  gb.Init(&ctx->spill_store, fanout, wbuf, w->budget_bytes);
  gb.scratch = std::move(w->codec_scratch);
  BatchCache staging(&ctx->grant, wbuf);
  for (size_t i = 0; i < w->build_rows.size(); ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    const Row& row = w->build_rows[i];
    RETURN_IF_FAIL(
        gb.Append(&staging, RootBucket(jc, row, false, &w->key_scratch),
                  Row(row), w->build_positions[i], RowMemBytes(row)));
  }
  MoveBucketSetTo(gb, w->bucket_writers, w->bucket_chunks,
                  w->bucket_batch_bytes, w->bucket_row_counts,
                  w->bucket_est_bytes, w->bucket_total_batch_bytes);
  w->codec_scratch = std::move(gb.scratch);
  ReleaseRows(w->build_rows, w->build_positions);
  if (w->grant_cache != nullptr) {
    w->grant_cache->ReleaseAll();
    *w->grant_cache = std::move(staging);
  }
  w->total_build_bytes += std::exchange(w->mem_bytes, 0);
  w->spilled = true;
  return Status::kSuccess;
}

Status OocHashBuildSink::ConsumeWorker(PipelineContext* ctx, WorkerState* w,
                                       const DataChunk& input) {
  auto& jc = *join_ctx_;
  if (input.Empty()) {
    return Status::kSuccess;
  }
  EnsureWorkerInitialized(ctx, w);
  const auto& bcols = BuildCols(jc.spec);
  if (!w->spilled && ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
  }
  const GraceBucketRef gb = WorkerBucketRef(*w);
  const size_t total_shared =
      shared_worker_mem_bytes_.load(std::memory_order_relaxed);
  const size_t other_bytes = total_shared > w->reported_shared_bytes
                                 ? (total_shared - w->reported_shared_bytes)
                                 : 0;
  const size_t effective_budget =
      budget_bytes_ == 0
          ? 0
          : (budget_bytes_ > other_bytes ? (budget_bytes_ - other_bytes)
                                         : w->budget_bytes);
  const bool semi_filter =
      jc.semi_intake_completed && jc.semi_probe_domain != nullptr;
  if (!w->spilled && !semi_filter && !w->columnar_disabled &&
      CanUseColumnarBuild(jc)) {
    const Schema& bschema = BuildSchema(jc.spec);
    if (!w->columnar_mode && w->build_rows.empty() &&
        CanAppendChunkColumnar(input, bschema, bcols[0])) {
      w->columnar_mode = true;
      w->build_chunk.emplace(bschema);
    }
    if (w->tuple_mode && w->build_tuples.has_value()) {
      DemoteTupleCollectionToRows(*w->build_tuples, &w->build_rows,
                                  &w->build_positions);
      w->build_tuples.reset();
      w->tuple_mode = false;
      w->columnar_disabled = true;
    }
    if (w->columnar_mode && w->build_chunk.has_value()) {
      const size_t chunk_n = input.Size();
      const size_t est_bytes = EstimateChunkMemBytes(input);
      const size_t next_rows = w->build_chunk->Size() + chunk_n;
      const size_t idx_est = EstimateJoinHashIndexBytes(next_rows);
      const bool fits_budget =
          !WillAddExceed(w->mem_bytes, est_bytes + idx_est, effective_budget);
      if (CanAppendChunkColumnar(input, bschema, bcols[0]) && fits_budget &&
          (w->grant_cache == nullptr || w->grant_cache->Reserve(est_bytes))) {
        RETURN_IF_FAIL(PollCancel(ctx, w->build_total_rows));
        w->build_chunk->AppendChunk(input);
        w->mem_bytes += est_bytes;
        w->build_total_rows += chunk_n;
        FlushOocPeakMemory(w->mem_bytes, &w->last_reported_peak_bytes);
        if (w->mem_bytes > w->reported_shared_bytes) {
          shared_worker_mem_bytes_.fetch_add(
              w->mem_bytes - w->reported_shared_bytes,
              std::memory_order_relaxed);
          w->reported_shared_bytes = w->mem_bytes;
        }
        return Status::kSuccess;
      }
      // Fall back to row/spill path cleanly.
      const DataChunk& bc = *w->build_chunk;
      w->build_rows.reserve(bc.Size());
      w->build_positions.reserve(bc.Size());
      for (size_t i = 0; i < bc.Size(); ++i) {
        w->build_rows.push_back(bc.RowAt(i));
        w->build_positions.push_back(bc.PositionAt(i));
      }
      w->build_chunk.reset();
      w->columnar_mode = false;
      w->columnar_disabled = true;
    }
  }
  if (!w->spilled && !semi_filter && !w->columnar_disabled &&
      !w->columnar_mode && CanUseDirectTupleBuild(jc)) {
    const Schema& bschema = BuildSchema(jc.spec);
    if (!w->tuple_mode && w->build_rows.empty()) {
      ooc::TupleRowLayout layout;
      if (layout.Initialize(bschema)) {
        w->tuple_mode = true;
        w->build_tuples.emplace(std::move(layout));
      }
    }
    if (w->tuple_mode && w->build_tuples.has_value()) {
      const size_t chunk_n = input.Size();
      const size_t est_bytes = chunk_n * w->build_tuples->Layout().RowWidth();
      const size_t next_rows = w->build_tuples->RowCount() + chunk_n;
      const size_t idx_est = EstimateJoinHashIndexBytes(next_rows);
      const bool fits_budget =
          !WillAddExceed(w->mem_bytes, est_bytes + idx_est, effective_budget);
      const size_t before_bytes = w->build_tuples->MemoryBytes();
      if (fits_budget &&
          (w->grant_cache == nullptr || w->grant_cache->Reserve(est_bytes)) &&
          w->build_tuples->AppendChunk(input)) {
        RETURN_IF_FAIL(PollCancel(ctx, w->build_total_rows));
        const size_t actual_delta =
            w->build_tuples->MemoryBytes() >= before_bytes
                ? (w->build_tuples->MemoryBytes() - before_bytes)
                : 0;
        if (w->grant_cache != nullptr) {
          if (actual_delta > est_bytes) {
            (void)w->grant_cache->Reserve(actual_delta - est_bytes);
          } else if (est_bytes > actual_delta) {
            w->grant_cache->Release(est_bytes - actual_delta);
          }
        }
        w->mem_bytes += actual_delta;
        w->build_total_rows += chunk_n;
        FlushOocPeakMemory(w->mem_bytes, &w->last_reported_peak_bytes);
        if (w->mem_bytes > w->reported_shared_bytes) {
          shared_worker_mem_bytes_.fetch_add(
              w->mem_bytes - w->reported_shared_bytes,
              std::memory_order_relaxed);
          w->reported_shared_bytes = w->mem_bytes;
        }
        return Status::kSuccess;
      }
      if (w->grant_cache != nullptr && fits_budget) {
        w->grant_cache->Release(est_bytes);
      }
      DemoteTupleCollectionToRows(*w->build_tuples, &w->build_rows,
                                  &w->build_positions);
      w->build_tuples.reset();
      w->tuple_mode = false;
      w->columnar_disabled = true;
    }
  }
  const bool null_aware_anti = jc.spec.kind == JoinKind::kNullAwareAnti;
  const auto& ns = jc.spec.key_null_safe;
  const RuntimeFilterGroup* semi_rf =
      (semi_filter && bcols.size() == 1 && bcols[0] < input.ColumnCount())
          ? jc.semi_probe_runtime_filter.get()
          : nullptr;
  const int64_t* semi_rf_keys = nullptr;
  const std::vector<uint64_t>* semi_rf_nulls = nullptr;
  if (semi_rf != nullptr) {
    const ColumnVector& bc = input.ColumnAt(bcols[0]);
    if (!bc.IsHeterogeneous() && !bc.IsUnsigned() &&
        (bc.Type() == Vt::kInt64 || bc.Type() == Vt::kDate) &&
        bc.IntegerData().size() >= bc.Size()) {
      semi_rf_keys = bc.IntegerData().data();
      semi_rf_nulls = &bc.NullBitmap();
    }
  }
  for (size_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, w->build_total_rows));
    ++w->build_total_rows;
    if (semi_rf_keys != nullptr) {
      const size_t pr = input.MapRowIndex(r);
      const size_t nw = pr >> 6;
      const bool is_null = !semi_rf_nulls->empty() &&
                           nw < semi_rf_nulls->size() &&
                           (((*semi_rf_nulls)[nw] >> (pr & 63U)) & 1U) != 0U;
      if (is_null) {
        if (null_aware_anti) {
          w->build_has_null_key = true;
        }
        ++w->semi_build_rows;
        continue;
      }
      if (semi_rf->Reject(semi_rf_keys[pr])) {
        ++w->semi_build_rows;
        continue;
      }
    }
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    ObserveRowBuildKeyMeta(row, bcols, w->build_key_ci, jc.any_null_safe,
                           w->build_has_null_key);
    if (semi_filter) {
      ++w->semi_build_rows;
      if (null_aware_anti && w->build_has_null_key) {
        continue;
      }
      if (jc.semi_reduction_probe_keys == 0) {
        continue;
      }
      const ExtractedJoinKey dsk =
          ExtractJoinKey(row, bcols, KeyMode::kBytes, ValueType::kInt64,
                         &w->key_scratch, &ns, jc.any_null_safe, nullptr, true);
      if (!dsk.valid) {
        continue;
      }
      const size_t entry =
          jc.semi_probe_domain->Find(dsk.hash, 0, w->key_scratch);
      if (entry == kNil) {
        continue;
      }
      const bool has_varchar = std::ranges::any_of(bcols, [&](slot_t c) {
        return c < row.Count() && row[c].type == ValueType::kVarChar;
      });
      if (!has_varchar && !jc.spec.residual_predicate) {
        const size_t ord = jc.semi_probe_domain->RowIndex(entry);
        std::atomic_ref<uint8_t> kept_flag(jc.semi_kept_ordinals[ord]);
        if (kept_flag.load(std::memory_order_relaxed) != 0U ||
            kept_flag.exchange(1, std::memory_order_relaxed) != 0U) {
          ++w->semi_duplicate_keys_pruned;
          continue;
        }
      }
      ++w->semi_build_rows_kept;
    }
    const size_t rb = RowMemBytes(row);
    RETURN_IF_FAIL(IngestBuildRow(
        w->build_rows, w->build_positions, w->mem_bytes, effective_budget,
        w->grant_cache.get(), w->last_reported_peak_bytes, w->spilled,
        std::move(row), pos, rb,
        [&]() { return TransitionWorkerToSpill(ctx, w); },
        [&](Row&& srow) {
          const uint32_t b = RootBucket(jc, srow, false, &w->key_scratch);
          w->total_build_bytes += rb;
          return gb.Append(w->grant_cache.get(), b, std::move(srow), pos, rb,
                           GraceWriteBatchBytesFor(w->budget_bytes,
                                                   w->bucket_writers.size()),
                           GraceTotalStagingCapFor(w->budget_bytes));
        }));
  }
  if (!w->spilled && w->mem_bytes > w->reported_shared_bytes) {
    shared_worker_mem_bytes_.fetch_add(w->mem_bytes - w->reported_shared_bytes,
                                       std::memory_order_relaxed);
    w->reported_shared_bytes = w->mem_bytes;
  }
  return Status::kSuccess;
}

Status OocHashBuildSink::OnSpillRequested(PipelineContext* ctx) {
  if (!workers_.empty()) {
    for (size_t wi = 0; wi < workers_.size(); ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    FlushUnusedCache(join_ctx_->resident_grant_cache.get());
    return Status::kSuccess;
  }
  if (!spilled_) {
    if (!join_ctx_->build_rows.empty()) {
      RETURN_IF_FAIL(TransitionToSpill(ctx, /*allow_hybrid_p0=*/false));
    }
  } else if (hybrid_p0_active_) {
    RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
  }
  if (spilled_ && !bucket_writers_.empty()) {
    const GraceBucketRef gb{&bucket_writers_,     &bucket_chunks_,
                            &bucket_batch_bytes_, &bucket_row_counts_,
                            &bucket_est_bytes_,   &bucket_total_batch_bytes_,
                            &codec_scratch_};
    RETURN_IF_FAIL(gb.FlushAll(spill_grant_cache_.get()));
    FlushUnusedCache(spill_grant_cache_.get());
  }
  FlushUnusedCache(join_ctx_->resident_grant_cache.get());
  return Status::kSuccess;
}

Status OocHashBuildSink::OnSpillRequested(PipelineContext* ctx,
                                          size_t worker_id) {
  if (workers_.empty()) {
    return OnSpillRequested(ctx);
  }
  if (worker_id >= workers_.size() || !workers_[worker_id].initialized) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  if (!w.spilled &&
      (!w.build_rows.empty() || (w.columnar_mode && w.build_chunk.has_value() &&
                                 !w.build_chunk->Empty()))) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  if (w.spilled && !w.bucket_writers.empty()) {
    RETURN_IF_FAIL(WorkerBucketRef(w).FlushAll(w.grant_cache.get()));
  }
  FlushUnusedCache(w.grant_cache.get());
  return Status::kSuccess;
}

Status OocHashBuildSink::Combine(PipelineContext* ctx) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  return !workers_.empty() ? MergeWorkersIntoContext(ctx) : Status::kSuccess;
}

Status OocHashBuildSink::MergeWorkersIntoContext(PipelineContext* ctx) {
  const auto& build_cols = BuildCols(join_ctx_->spec);
  if (join_ctx_->build_key_ci.size() != build_cols.size()) {
    join_ctx_->build_key_ci.assign(build_cols.size(), 0);
  }
  bool any_spilled = false;
  bool all_columnar = true;
  bool all_tuple = true;
  size_t total_rows = 0;
  size_t total_bytes = 0;
  std::vector<size_t> active_workers;
  active_workers.reserve(workers_.size());
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    WorkerState& w = workers_[wi];
    const size_t w_rows = (w.columnar_mode && w.build_chunk.has_value())
                              ? w.build_chunk->Size()
                              : ((w.tuple_mode && w.build_tuples.has_value())
                                     ? w.build_tuples->RowCount()
                                     : w.build_rows.size());
    FlushOocPeakMemory(w.mem_bytes + EstimateJoinHashIndexBytes(w_rows),
                       &w.last_reported_peak_bytes);
    join_ctx_->build_total_rows += w.build_total_rows;
    join_ctx_->semi_build_rows += w.semi_build_rows;
    join_ctx_->semi_build_rows_kept += w.semi_build_rows_kept;
    join_ctx_->semi_duplicate_keys_pruned += w.semi_duplicate_keys_pruned;
    join_ctx_->build_has_null_key |= w.build_has_null_key;
    for (size_t i = 0; i < build_cols.size() && i < w.build_key_ci.size();
         ++i) {
      join_ctx_->build_key_ci[i] |= w.build_key_ci[i];
    }
    any_spilled |= w.spilled;
    total_rows += w_rows;
    total_bytes += w.mem_bytes;
    if (w.spilled || w_rows > 0) {
      active_workers.push_back(wi);
      if (!w.columnar_mode || !w.build_chunk.has_value()) {
        all_columnar = false;
      }
      if (!w.tuple_mode || !w.build_tuples.has_value()) {
        all_tuple = false;
      }
    }
  }
  auto release_worker_caches = [&]() {
    for (WorkerState& w : workers_) {
      ResetCache(w.grant_cache);
      w.mem_bytes = 0;
    }
  };
  if (active_workers.empty()) {
    release_worker_caches();
    mem_bytes_ = 0;
    workers_.clear();
    return Status::kSuccess;
  }

  const bool need_spill =
      any_spilled ||
      WillAddExceed(total_bytes, EstimateJoinHashIndexBytes(total_rows),
                    budget_bytes_);
  if (!need_spill) {
    if (all_columnar) {
      if (active_workers.size() == 1) {
        WorkerState& only = workers_[active_workers[0]];
        if (only.grant_cache != nullptr) {
          join_ctx_->resident_grant_cache = std::move(only.grant_cache);
        }
        mem_bytes_ = std::exchange(only.mem_bytes, 0);
        join_ctx_->build_chunk = std::move(only.build_chunk);
        workers_.clear();
        return Status::kSuccess;
      }
      mem_bytes_ = total_bytes;
      WorkerState& w0 = workers_[active_workers[0]];
      size_t remaining = mem_bytes_;
      auto& res_cache = join_ctx_->resident_grant_cache;
      if (res_cache != nullptr && w0.grant_cache != nullptr) {
        res_cache->ReleaseAll();
        res_cache = std::move(w0.grant_cache);
        remaining =
            mem_bytes_ >= w0.mem_bytes ? (mem_bytes_ - w0.mem_bytes) : 0;
      }
      bool reserved_ok = res_cache == nullptr || remaining == 0 ||
                         res_cache->Reserve(remaining);
      release_worker_caches();
      if (!reserved_ok && res_cache != nullptr && remaining > 0) {
        reserved_ok = res_cache->Reserve(remaining);
      }
      if (reserved_ok) {
        DataChunk merged(BuildSchema(join_ctx_->spec), total_rows);
        for (const size_t wi : active_workers) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
          WorkerState& w = workers_[wi];
          merged.AppendChunk(*w.build_chunk);
          w.build_chunk.reset();
        }
        join_ctx_->build_chunk = std::move(merged);
        workers_.clear();
        return Status::kSuccess;
      }
      // Fall through to spill path by materializing worker chunks.
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        const DataChunk& bc = *w.build_chunk;
        w.build_rows.reserve(bc.Size());
        w.build_positions.reserve(bc.Size());
        for (size_t i = 0; i < bc.Size(); ++i) {
          w.build_rows.push_back(bc.RowAt(i));
          w.build_positions.push_back(bc.PositionAt(i));
        }
        w.build_chunk.reset();
        w.columnar_mode = false;
      }
      all_columnar = false;
    }
    if (all_tuple) {
      if (active_workers.size() == 1) {
        WorkerState& only = workers_[active_workers[0]];
        if (only.grant_cache != nullptr) {
          join_ctx_->resident_grant_cache = std::move(only.grant_cache);
        }
        mem_bytes_ = std::exchange(only.mem_bytes, 0);
        join_ctx_->build_tuples = std::move(only.build_tuples);
        workers_.clear();
        return Status::kSuccess;
      }
      mem_bytes_ = total_bytes;
      WorkerState& w0 = workers_[active_workers[0]];
      size_t remaining = mem_bytes_;
      auto& res_cache = join_ctx_->resident_grant_cache;
      if (res_cache != nullptr && w0.grant_cache != nullptr) {
        res_cache->ReleaseAll();
        res_cache = std::move(w0.grant_cache);
        remaining =
            mem_bytes_ >= w0.mem_bytes ? (mem_bytes_ - w0.mem_bytes) : 0;
      }
      bool reserved_ok = res_cache == nullptr || remaining == 0 ||
                         res_cache->Reserve(remaining);
      release_worker_caches();
      if (!reserved_ok && res_cache != nullptr && remaining > 0) {
        reserved_ok = res_cache->Reserve(remaining);
      }
      if (reserved_ok) {
        ooc::TupleDataCollection merged = std::move(*w0.build_tuples);
        w0.build_tuples.reset();
        for (size_t idx = 1; idx < active_workers.size(); ++idx) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
          WorkerState& w = workers_[active_workers[idx]];
          merged.AdoptFrom(std::move(*w.build_tuples));
          w.build_tuples.reset();
        }
        join_ctx_->build_tuples = std::move(merged);
        workers_.clear();
        return Status::kSuccess;
      }
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        DemoteTupleCollectionToRows(*w.build_tuples, &w.build_rows,
                                    &w.build_positions);
        w.build_tuples.reset();
        w.tuple_mode = false;
      }
      all_tuple = false;
    }
    for (const size_t wi : active_workers) {
      WorkerState& w = workers_[wi];
      if (w.tuple_mode && w.build_tuples.has_value()) {
        DemoteTupleCollectionToRows(*w.build_tuples, &w.build_rows,
                                    &w.build_positions);
        w.build_tuples.reset();
        w.tuple_mode = false;
      }
      if (w.columnar_mode && w.build_chunk.has_value()) {
        const DataChunk& bc = *w.build_chunk;
        ReserveGeometric(w.build_rows, bc.Size());
        ReserveGeometric(w.build_positions, bc.Size());
        for (size_t i = 0; i < bc.Size(); ++i) {
          w.build_rows.push_back(bc.RowAt(i));
          w.build_positions.push_back(bc.PositionAt(i));
        }
        w.build_chunk.reset();
        w.columnar_mode = false;
      }
    }
    if (active_workers.size() == 1) {
      WorkerState& only = workers_[active_workers[0]];
      if (only.grant_cache != nullptr) {
        join_ctx_->resident_grant_cache = std::move(only.grant_cache);
      }
      mem_bytes_ = std::exchange(only.mem_bytes, 0);
      join_ctx_->build_rows = std::move(only.build_rows);
      join_ctx_->build_positions = std::move(only.build_positions);
      workers_.clear();
      return Status::kSuccess;
    }

    mem_bytes_ = total_bytes;
    WorkerState& w0 = workers_[active_workers[0]];
    size_t remaining = mem_bytes_;
    auto& res_cache = join_ctx_->resident_grant_cache;
    if (res_cache != nullptr && w0.grant_cache != nullptr) {
      // Adopt worker 0's cache and reserve remaining workers before releasing
      // their caches so bytes stay continuously accounted (OOC-04).
      res_cache->ReleaseAll();
      res_cache = std::move(w0.grant_cache);
      remaining = mem_bytes_ >= w0.mem_bytes ? (mem_bytes_ - w0.mem_bytes) : 0;
    }
    bool reserved_ok =
        res_cache == nullptr || remaining == 0 || res_cache->Reserve(remaining);
    release_worker_caches();
    if (!reserved_ok && res_cache != nullptr && remaining > 0) {
      reserved_ok = res_cache->Reserve(remaining);
    }
    auto append_serial = [&](const char* oom_msg, bool check_cancel) -> Status {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            ReserveGeometric(join_ctx_->build_rows, total_rows);
            ReserveGeometric(join_ctx_->build_positions, total_rows);
          },
          oom_msg, StatusCode::kMemoryLimitExceeded,
          "hash build merge buffer is too large"));
      size_t iter = 0;
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        for (size_t i = 0; i < w.build_rows.size(); ++i) {
          if (check_cancel) {
            RETURN_IF_FAIL(PollCancel(ctx, iter++));
          }
          join_ctx_->build_rows.push_back(std::move(w.build_rows[i]));
          join_ctx_->build_positions.push_back(w.build_positions[i]);
        }
        ReleaseRows(w.build_rows, w.build_positions);
      }
      return Status::kSuccess;
    };
    if (!reserved_ok) {
      RETURN_IF_FAIL(
          append_serial("hash build merge spill allocation failed", false));
      workers_.clear();
      return TransitionToSpill(ctx);
    }
    if (total_rows >= 4096 && active_workers.size() >= 2) {
      std::vector<size_t> offsets(active_workers.size(), 0);
      for (size_t ai = 0, cursor = 0; ai < active_workers.size(); ++ai) {
        offsets[ai] = cursor;
        cursor += workers_[active_workers[ai]].build_rows.size();
      }
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            join_ctx_->build_rows.resize(total_rows);
            join_ctx_->build_positions.resize(total_rows);
          },
          "hash build merge allocation failed",
          StatusCode::kMemoryLimitExceeded,
          "hash build merge buffer is too large"));
      const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
      Status transfer_err = Status::kSuccess;
      std::mutex transfer_mu;
      RETURN_IF_FAIL(RunParallelTasks(active_workers.size(), [&](size_t ai) {
        Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
        WorkerState& w = workers_[active_workers[ai]];
        const size_t base = offsets[ai];
        for (size_t i = 0; i < w.build_rows.size(); ++i) {
          if (const Status ts = PollCancel(ctx, i); !ts.ok()) {
            std::scoped_lock lock(transfer_mu);
            if (transfer_err.ok()) {
              transfer_err = ts;
            }
            return;
          }
          join_ctx_->build_rows[base + i] = std::move(w.build_rows[i]);
          join_ctx_->build_positions[base + i] = w.build_positions[i];
        }
        ReleaseRows(w.build_rows, w.build_positions);
      }));
      RETURN_IF_FAIL(transfer_err);
    } else {
      RETURN_IF_FAIL(
          append_serial("hash build merge reservation failed", true));
    }
    workers_.clear();
    return Status::kSuccess;
  }

  // Spill resident workers and finish all writers in parallel (PIPE-03).
  const size_t fanout = size_t{1} << join_ctx_->root_fanout_bits;
  std::vector<std::vector<OocBuildSpillBucket>> worker_buckets(workers_.size());
  ScopeExit drop_worker_segs([&]() {
    for (auto& wb : worker_buckets) {
      DropBuckets(&ctx->spill_store, wb);
    }
  });
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  std::vector<Status> flush_statuses(active_workers.size(), Status::kSuccess);
  auto flush_one = [&](size_t ai) {
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
    OocQueryScope ooc_scope(&ctx->ooc_metrics);
    const size_t wi = active_workers[ai];
    WorkerState& w = workers_[wi];
    Status st = (!w.spilled && (!w.build_rows.empty() ||
                                (w.columnar_mode && w.build_chunk.has_value() &&
                                 !w.build_chunk->Empty()) ||
                                (w.tuple_mode && w.build_tuples.has_value() &&
                                 !w.build_tuples->Empty())))
                    ? TransitionWorkerToSpill(ctx, &w)
                    : Status::kSuccess;
    worker_buckets[wi].resize(fanout);
    if (st.ok() && w.spilled) {
      st = WorkerBucketRef(w).FinishBuckets(ctx, w.grant_cache.get(),
                                            &worker_buckets[wi], true);
      AbortWriters(w.bucket_writers, w.bucket_chunks);
    }
    ResetCache(w.grant_cache);
    flush_statuses[ai] = st;
  };
  if (active_workers.size() >= 2) {
    RETURN_IF_FAIL(RunParallelTasks(active_workers.size(), flush_one));
  } else {
    flush_one(0);
  }
  for (const Status& st : flush_statuses) {
    RETURN_IF_FAIL(st);
  }
  for (const size_t wi : active_workers) {
    join_ctx_->total_build_bytes += workers_[wi].total_build_bytes;
  }
  workers_.clear();
  join_ctx_->build_buckets.assign(fanout, OocBuildSpillBucket{});
  for (size_t b = 0; b < fanout; ++b) {
    OocBuildSpillBucket& dst = join_ctx_->build_buckets[b];
    for (const size_t wi : active_workers) {
      OocBuildSpillBucket& wb = worker_buckets[wi][b];
      if (wb.row_count == 0 || wb.segment_ids.empty()) {
        continue;
      }
      for (const SpillSegmentId seg : wb.segment_ids) {
        if (seg != kInvalidSeg) {
          dst.segment_ids.push_back(seg);
        }
      }
      dst.row_count += wb.row_count;
      dst.estimated_bytes += wb.estimated_bytes;
      wb.segment_ids.clear();
    }
  }
  spilled_ = true;
  return Status::kSuccess;
}

Status OocHashBuildSink::Consume(PipelineContext* ctx, size_t worker_id,
                                 const DataChunk& input) {
  if (!workers_.empty()) {
    if (worker_id >= workers_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "hash build worker_id out of range");
    }
    return ConsumeWorker(ctx, &workers_[worker_id], input);
  }
  if (input.Empty()) {
    return Status::kSuccess;
  }
  const auto& build_cols = BuildCols(join_ctx_->spec);
  const auto* ns = NullSafePtr(join_ctx_->spec, join_ctx_->any_null_safe);
  if (join_ctx_->build_key_ci.size() != build_cols.size()) {
    join_ctx_->build_key_ci.assign(build_cols.size(), 0);
  }
  if (!spilled_ && ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    RETURN_IF_FAIL(TransitionToSpill(ctx));
  }
  const GraceBucketRef gb{&bucket_writers_,     &bucket_chunks_,
                          &bucket_batch_bytes_, &bucket_row_counts_,
                          &bucket_est_bytes_,   &bucket_total_batch_bytes_,
                          &codec_scratch_};
  for (size_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, join_ctx_->build_total_rows));
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    ++join_ctx_->build_total_rows;
    ObserveRowBuildKeyMeta(row, build_cols, join_ctx_->build_key_ci,
                           join_ctx_->any_null_safe,
                           join_ctx_->build_has_null_key);
    if (join_ctx_->semi_intake_completed) {
      ++join_ctx_->semi_build_rows;
      bool dedup_exact = !join_ctx_->semi_probe_domain;
      if (join_ctx_->semi_probe_domain != nullptr) {
        const ExtractedJoinKey dsk = ExtractJoinKey(
            row, build_cols, KeyMode::kBytes, ValueType::kInt64, &key_scratch_,
            ns, join_ctx_->any_null_safe, nullptr, true);
        if (!dsk.valid) {
          continue;
        }
        const size_t entry =
            join_ctx_->semi_probe_domain->Find(dsk.hash, 0, key_scratch_);
        if (entry == kNil) {
          continue;
        }
        dedup_exact = std::ranges::any_of(build_cols, [&](slot_t c) {
          return c < row.Count() && row[c].type == ValueType::kVarChar;
        });
        if (!dedup_exact) {
          const size_t ord = join_ctx_->semi_probe_domain->RowIndex(entry);
          if (join_ctx_->semi_kept_ordinals[ord] != 0U) {
            ++join_ctx_->semi_duplicate_keys_pruned;
            continue;
          }
          join_ctx_->semi_kept_ordinals[ord] = 1;
        }
      }
      if (dedup_exact && !semi_seen_capped_) {
        if (!semi_seen_keys_) {
          semi_seen_keys_ = std::make_unique<PipelineJoinHashIndex>();
          semi_seen_keys_->Init(KeyMode::kBytes, 0);
        }
        const ExtractedJoinKey sk =
            ExtractJoinKey(row, build_cols, KeyMode::kBytes, ValueType::kInt64,
                           &key_scratch_, ns, join_ctx_->any_null_safe);
        if (!sk.valid) {
          continue;
        }
        if (semi_seen_keys_->Find(sk.hash, 0, key_scratch_) != kNil) {
          ++join_ctx_->semi_duplicate_keys_pruned;
          continue;
        }
        const size_t est = key_scratch_.size() + 48;
        const size_t cap = std::max<size_t>(budget_bytes_ / 2, 32768);
        if ((budget_bytes_ > 0 &&
             WillAddExceedRaw(semi_seen_bytes_, est, cap)) ||
            (join_ctx_->resident_grant_cache != nullptr &&
             !join_ctx_->resident_grant_cache->Reserve(est))) {
          if (join_ctx_->resident_grant_cache != nullptr &&
              semi_seen_bytes_ > 0) {
            join_ctx_->resident_grant_cache->Release(semi_seen_bytes_);
          }
          semi_seen_capped_ = true;
          semi_seen_keys_.reset();
          semi_seen_bytes_ = 0;
        } else {
          semi_seen_keys_->Insert(sk.hash, 0, key_scratch_, 0);
          semi_seen_bytes_ += est;
        }
      }
      ++join_ctx_->semi_build_rows_kept;
    }

    const size_t rb = RowMemBytes(row);
    RETURN_IF_FAIL(IngestBuildRow(
        join_ctx_->build_rows, join_ctx_->build_positions, mem_bytes_,
        budget_bytes_, join_ctx_->resident_grant_cache.get(),
        last_reported_peak_bytes_, spilled_, std::move(row), pos, rb,
        [&]() { return TransitionToSpill(ctx); },
        [&](Row&& srow) -> Status {
          auto& jc = *join_ctx_;
          const uint32_t bucket = RootBucket(jc, srow, false, &key_scratch_);
          auto spill_bucket = [&](Row&& br) {
            const size_t budget = ActiveBudget(jc, ctx, budget_bytes_);
            jc.total_build_bytes += rb;
            return gb.Append(
                spill_grant_cache_.get(), bucket, std::move(br), pos, rb,
                GraceWriteBatchBytesFor(budget, bucket_writers_.size()),
                GraceTotalStagingCapFor(budget));
          };
          if (bucket == 0 && hybrid_p0_active_) {
            return IngestBuildRow(
                jc.build_rows, jc.build_positions, mem_bytes_,
                hybrid_p0_budget_bytes_, jc.resident_grant_cache.get(),
                last_reported_peak_bytes_, false, std::move(srow), pos, rb,
                [&]() { return SpillHybridPartitionZero(ctx); }, spill_bucket);
          }
          return spill_bucket(std::move(srow));
        }));
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocHashBuildSink::Finalize(
    PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  FlushOocPeakMemory(
      mem_bytes_ + EstimateJoinHashIndexBytes(jc.build_rows.size()),
      &last_reported_peak_bytes_);
  if (!workers_.empty()) {
    RETURN_IF_FAIL(MergeWorkersIntoContext(ctx));
  }
  const Spec& spec = jc.spec;
  const auto& bcols = BuildCols(spec);
  CaptureSourceDumpSnapshot(jc.build_source_weak, &jc.build_explain_snapshot);
  SnapshotOpRefsDumpExplain(&jc.build_ops_explain);
  if (jc.semi_intake_completed) {
    ClearSemiDomain(jc);
    if (jc.resident_grant_cache != nullptr && semi_seen_bytes_ > 0) {
      jc.resident_grant_cache->Release(std::exchange(semi_seen_bytes_, 0));
    }
    semi_seen_keys_.reset();
    jc.semi_reduction_active = true;
  }
  if (!spilled_ && jc.resident_grant_cache != nullptr &&
      !jc.resident_grant_cache->Reserve(
          EstimateJoinHashIndexBytes(jc.BuildRowCount()))) {
    EnsureBuildRowsMaterialized(jc);
    RETURN_IF_FAIL(TransitionToSpill(ctx));
  }
  if (spilled_) {
    bool keep_p0 = false;
    if (hybrid_p0_active_) {
      const size_t p0_idx = EstimateJoinHashIndexBytes(jc.build_rows.size());
      if (jc.build_rows.empty()) {
        hybrid_p0_active_ = false;
        ReleaseCache(jc.resident_grant_cache.get());
      } else if (!WillAddExceedRaw(mem_bytes_, p0_idx,
                                   hybrid_p0_budget_bytes_) &&
                 (jc.resident_grant_cache == nullptr ||
                  jc.resident_grant_cache->Reserve(p0_idx))) {
        keep_p0 = true;
      } else {
        RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
      }
    }
    if (!bucket_writers_.empty()) {
      const GraceBucketRef gb{&bucket_writers_,     &bucket_chunks_,
                              &bucket_batch_bytes_, &bucket_row_counts_,
                              &bucket_est_bytes_,   &bucket_total_batch_bytes_,
                              &codec_scratch_};
      RETURN_IF_FAIL(
          gb.FinishBuckets(ctx, spill_grant_cache_.get(), &jc.build_buckets));
    }
    ResetCache(spill_grant_cache_);
    if (keep_p0) {
      ASSIGN_OR_RETURN(
          bool, unused_same,
          DetectInt64KeyMode(ctx, jc.build_rows, bcols, jc.any_null_safe,
                             &jc.key_mode, &jc.int_key_type));
      (void)unused_same;
      RETURN_IF_FAIL(
          BuildHashIndexFromRows(ctx, SideOf(jc), &key_scratch_, 1023U));
      if (KeepBuildUnmatched(spec)) {
        jc.build_matched.assign(jc.build_rows.size(), 0);
      }
      jc.used_hybrid_p0 = true;
      jc.resident_guard = std::move(consumer_guard_);
    } else {
      ReleaseCache(jc.resident_grant_cache.get());
    }
    jc.hybrid_p0_resident = keep_p0;
    consumer_guard_.reset();
    jc.spilled = jc.finalized = true;
    if (spec.dynamic_filter) {
      jc.dynamic_filter_description = "skipped=build_spilled";
    }
    return EmptySource("BuildSpilled");
  }

  jc.spilled = false;
  if (jc.build_rows.empty() && jc.build_tuples.has_value() &&
      !jc.build_tuples->Empty()) {
    ooc::TupleDataCollection merged = std::move(*jc.build_tuples);
    jc.build_tuples.reset();
    BuildTupleJoinIndexFromCollection(jc, std::move(merged));
    if (jc.tuple_index_ready) {
      jc.finalized = true;
      if (KeepBuildUnmatched(spec)) {
        const size_t bn = jc.build_tuple_ptrs.size();
        if (bn > 0 && jc.resident_grant_cache != nullptr) {
          (void)jc.resident_grant_cache->Reserve(bn);
        }
        jc.build_matched.assign(bn, 0);
      }
      jc.resident_guard = std::move(consumer_guard_);
      return EmptySource("BuildComplete");
    }
    EnsureBuildRowsMaterialized(jc);
  }
  if (jc.build_rows.empty() && jc.build_chunk.has_value() &&
      !jc.build_chunk->Empty()) {
    const DataChunk& bchunk = *jc.build_chunk;
    const size_t bn = bchunk.Size();
    const ValueType kt = BuildSchema(spec).GetColumn(bcols[0]).Type();
    jc.key_mode = KeyMode::kInt64;
    jc.int_key_type = kt;
    RuntimeFilterBuilder rf_builder(RuntimeFilterBuilder::kMaxJoinTrackedKeys);
    const bool rf_kind_ok = spec.kind == JoinKind::kInner ||
                            (spec.kind == JoinKind::kSemi && !spec.build_left);
    const bool collect_rf = spec.dynamic_filter && !jc.any_null_safe &&
                            rf_kind_ok && bcols.size() == 1 &&
                            ProbeCols(spec).size() == 1;
    const bool small_rf = spec.kind == JoinKind::kInner && !jc.any_null_safe &&
                          bn <= kSmallBuildThreshold && bcols.size() == 1;
    size_t small_distinct = 0;
    const size_t parallel_dop = (ctx != nullptr && ctx->permitted_dop > 1)
                                    ? ParallelWorkerCount(ctx->permitted_dop)
                                    : 1;
    if (!small_rf && bn >= 65536 && parallel_dop > 1) {
      RETURN_IF_FAIL(jc.hash_index.BuildInt64Parallel(
          bchunk, bcols[0], parallel_dop, collect_rf ? &rf_builder : nullptr));
    } else {
      jc.hash_index.Init(KeyMode::kInt64, bn);
      if (collect_rf) {
        rf_builder.Reserve(bn);
      }
      const ColumnVector& kc = bchunk.ColumnAt(bcols[0]);
      const int64_t* keys = kc.IntegerData().data();
      const auto& nulls = kc.NullBitmap();
      const bool has_nulls = !nulls.empty();
      for (size_t i = bn; i > 0; --i) {
        RETURN_IF_FAIL(PollCancel(ctx, bn - i, 1023U));
        const size_t idx = i - 1;
        const size_t nw = idx >> 6;
        const bool is_null = has_nulls && nw < nulls.size() &&
                             ((nulls[nw] >> (idx & 63U)) & 1U) != 0U;
        if (is_null) {
          jc.build_has_null_key = true;
          if (collect_rf) {
            rf_builder.ObserveNull();
          }
          continue;
        }
        const int64_t kv = keys[idx];
        const uint64_t h = PipelineJoinHashIndex::HashInt64(kv);
        if (small_rf && jc.hash_index.Find(h, kv, {}) == kNil) {
          ++small_distinct;
        }
        jc.hash_index.Insert(h, kv, {}, idx);
        if (collect_rf) {
          rf_builder.Observe(kv);
        }
      }
    }
    jc.finalized = true;
    jc.small_build_runtime_filter = small_rf;
    jc.small_build_distinct_keys = small_distinct;
    RETURN_IF_FAIL(PublishDynamicFilters(ctx, jc, collect_rf, kt, rf_builder));
    if (KeepBuildUnmatched(spec)) {
      if (bn > 0 && jc.resident_grant_cache != nullptr) {
        (void)jc.resident_grant_cache->Reserve(bn);
      }
      jc.build_matched.assign(bn, 0);
    }
    jc.resident_guard = std::move(consumer_guard_);
    return EmptySource("BuildComplete");
  }
  Vt first_t = Vt::kNull;
  ASSIGN_OR_RETURN(
      bool, all_same_int,
      DetectInt64KeyMode(ctx, jc.build_rows, bcols, jc.any_null_safe,
                         &jc.key_mode, &jc.int_key_type, &first_t));
  RuntimeFilterBuilder rf_builder(RuntimeFilterBuilder::kMaxJoinTrackedKeys);
  const bool rf_kind_ok = spec.kind == JoinKind::kInner ||
                          (spec.kind == JoinKind::kSemi && !spec.build_left);
  const bool collect_rf = spec.dynamic_filter && !jc.any_null_safe &&
                          rf_kind_ok && bcols.size() == 1 &&
                          ProbeCols(spec).size() == 1 && all_same_int;
  const bool small_rf = spec.kind == JoinKind::kInner && !jc.any_null_safe &&
                        !jc.build_rows.empty() &&
                        jc.build_rows.size() <= kSmallBuildThreshold &&
                        bcols.size() == 1;
  size_t small_distinct = 0;
  const size_t parallel_dop = (ctx != nullptr && ctx->permitted_dop > 1)
                                  ? ParallelWorkerCount(ctx->permitted_dop)
                                  : 1;
  if (jc.key_mode == KeyMode::kInt64 && !small_rf && !jc.any_null_safe &&
      bcols.size() == 1 && jc.build_rows.size() >= 65536 && parallel_dop > 1) {
    RETURN_IF_FAIL(
        jc.hash_index.BuildInt64Parallel(jc.build_rows, bcols[0], parallel_dop,
                                         collect_rf ? &rf_builder : nullptr));
  } else {
    if (collect_rf) {
      rf_builder.Reserve(jc.build_rows.size());
    }
    RETURN_IF_FAIL(BuildHashIndexWithCallback(
        ctx, SideOf(jc), &key_scratch_,
        [&](size_t idx, const Row& row, const ExtractedJoinKey& k,
            std::string_view bk) {
          if (k.valid) {
            if (small_rf && jc.hash_index.Find(k.hash, k.int_key, bk) == kNil) {
              ++small_distinct;
            }
            jc.hash_index.Insert(k.hash, k.int_key, bk, idx);
            if (collect_rf && bcols[0] < row.Count() &&
                IsIntOrDate(row[bcols[0]].type)) {
              rf_builder.Observe(row[bcols[0]].value.int_value);
            }
          } else if (collect_rf) {
            rf_builder.ObserveNull();
          }
        },
        1023U));
  }
  jc.finalized = true;
  jc.small_build_runtime_filter = small_rf;
  jc.small_build_distinct_keys = small_distinct;
  RETURN_IF_FAIL(
      PublishDynamicFilters(ctx, jc, collect_rf, first_t, rf_builder));
  if (KeepBuildUnmatched(spec)) {
    const size_t n = jc.build_rows.size();
    if (n > 0 && jc.resident_grant_cache != nullptr) {
      (void)jc.resident_grant_cache->Reserve(n);
    }
    jc.build_matched.assign(n, 0);
  }
  RETURN_IF_FAIL(TryBuildColumnarBuildChunk(ctx, jc, mem_bytes_));
  TryBuildTupleJoinIndex(jc);
  jc.resident_guard = std::move(consumer_guard_);
  return EmptySource("BuildComplete");
}

// --- OocTransferFilterBuildSink ---

OocTransferFilterBuildSink::OocTransferFilterBuildSink(
    std::vector<slot_t> src_key_slots, std::vector<slot_t> dst_key_slots,
    std::vector<ValueType> key_types, std::string label)
    : src_key_slots_(std::move(src_key_slots)),
      dst_key_slots_(std::move(dst_key_slots)),
      key_types_(std::move(key_types)),
      label_(std::move(label)) {}

OocTransferFilterBuildSink::~OocTransferFilterBuildSink() {
  for (WorkerState& w : workers_) {
    SpillWorkerExactSets(&w);
    w.grant_cache.reset();
  }
  workers_.clear();
  consumer_guard_.reset();
}

void OocTransferFilterBuildSink::AddTarget(
    std::shared_ptr<PipelineSource> target) {
  if (target && std::ranges::find(targets_, target) == targets_.end()) {
    targets_.push_back(std::move(target));
  }
}

void OocTransferFilterBuildSink::EnsureWorkerInitialized(PipelineContext* ctx,
                                                         WorkerState* w) {
  if (w->initialized) {
    return;
  }
  w->initialized = true;
  w->columns.resize(column_metas_.size());
  for (size_t i = 0; i < column_metas_.size(); ++i) {
    w->columns[i].compatible = column_metas_[i].initial_compatible;
    w->columns[i].int_key_cap = std::max<size_t>(
        size_t{4096}, RuntimeFilterBuilder::kMaxTrackedKeys / worker_count_);
  }
  w->tuple_compatible = track_tuple_;
  if (ctx != nullptr) {
    w->grant_cache.emplace(&ctx->grant, w->refill_bytes);
  }
}

void OocTransferFilterBuildSink::SpillWorkerExactSets(WorkerState* w) noexcept {
  auto drop = [](auto& c, bool& ovf) noexcept {
    if (!c.empty()) {
      ovf = true;
      FreeContainer(c);
    }
  };
  for (auto& col : w->columns) {
    drop(col.int_keys, col.int_overflowed);
    drop(col.str_keys, col.str_overflowed);
  }
  drop(w->tuple_keys, w->tuple_overflowed);
  w->mem_bytes = 0;
  ReleaseCache(CachePtr(w->grant_cache));
}

bool OocTransferFilterBuildSink::ReserveWorkerBytes(WorkerState* w,
                                                    size_t add_bytes) {
  if (add_bytes == 0) {
    return true;
  }
  if (WillAddExceed(w->mem_bytes, add_bytes, w->budget_bytes) ||
      (w->grant_cache.has_value() && !w->grant_cache->Reserve(add_bytes))) {
    return false;
  }
  w->mem_bytes += add_bytes;
  return true;
}

Status OocTransferFilterBuildSink::Init(PipelineContext* ctx,
                                        size_t worker_count) {
  const size_t n = std::min(
      {src_key_slots_.size(), dst_key_slots_.size(), key_types_.size()});
  column_metas_.clear();
  column_metas_.reserve(n);
  bool all_init_ok = n >= 2;
  for (size_t i = 0; i < n; ++i) {
    const ValueType vt = key_types_[i];
    const bool compat = IsIntOrDate(vt) || vt == ValueType::kVarChar;
    all_init_ok &= compat;
    column_metas_.push_back({src_key_slots_[i], dst_key_slots_[i], vt, compat});
  }
  track_tuple_ = all_init_ok;
  combined_ = false;
  worker_count_ = std::max<size_t>(1, worker_count);
  budget_bytes_ = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
  if (ctx != nullptr) {
    consumer_guard_.emplace(&ctx->grant);
  } else {
    consumer_guard_.reset();
  }
  const size_t pwb = PerWorkerBudget(budget_bytes_, worker_count_);
  InitWorkers(workers_, worker_count_, pwb,
              ComputeOocGrantRefillBytes(pwb, 16384));
  rows_consumed_ = keys_published_ = targets_attached_ = 0;
  filter_description_.clear();
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::OnSpillRequested(PipelineContext* /*ctx*/) {
  for (WorkerState& w : workers_) {
    if (w.initialized) {
      SpillWorkerExactSets(&w);
    }
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::OnSpillRequested(PipelineContext* /*ctx*/,
                                                    size_t worker_id) {
  if (worker_id < workers_.size() && workers_[worker_id].initialized) {
    SpillWorkerExactSets(&workers_[worker_id]);
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::Consume(PipelineContext* ctx,
                                           size_t worker_id,
                                           const DataChunk& input) {
  if (input.Empty() || column_metas_.empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "transfer filter build worker_id out of range");
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  WorkerState& w = workers_[worker_id];
  EnsureWorkerInitialized(ctx, &w);
  const size_t n_rows = input.Size();
  const size_t n_cols = input.ColumnCount();
  w.rows_consumed += n_rows;

  const size_t num_key_cols = column_metas_.size();
  std::vector<const ColumnVector*> col_vecs(num_key_cols, nullptr);
  std::vector<const int64_t*> int_ptrs(num_key_cols, nullptr);
  std::vector<const StringSlice*> str_ptrs(num_key_cols, nullptr);
  auto obs_int = [&](WorkerColumnState& col, int64_t kv) {
    UpdateMinMax(col.has_minmax, col.lo, col.hi, kv);
    if (col.int_overflowed) {
      return;
    }
    if (col.int_keys.size() >= col.int_key_cap) {
      col.int_overflowed = true;
      FreeContainer(col.int_keys);
    } else if (!ReserveWorkerBytes(&w, VecGrowthBytes(col.int_keys))) {
      SpillWorkerExactSets(&w);
    } else {
      col.int_keys.push_back(kv);
    }
  };
  auto obs_str = [&](WorkerColumnState& col, std::string_view sv) -> bool {
    if (col.str_overflowed) {
      return false;
    }
    if (col.str_keys.size() >=
        StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
      col.str_overflowed = true;
      FreeContainer(col.str_keys);
      return false;
    }
    std::string folded = FoldCaseForCollation(sv);
    if (!col.str_keys.contains(folded)) {
      if (!ReserveWorkerBytes(&w, folded.capacity() + 48)) {
        SpillWorkerExactSets(&w);
        return false;
      }
      col.str_keys.insert(std::move(folded));
    }
    return true;
  };
  for (size_t ci = 0; ci < num_key_cols; ++ci) {
    const ColumnMeta& meta = column_metas_[ci];
    WorkerColumnState& col = w.columns[ci];
    if (!col.compatible) {
      continue;
    }
    if (meta.src_slot >= n_cols) {
      col.compatible = false;
      continue;
    }
    const ColumnVector& cv = input.ColumnAt(meta.src_slot);
    col_vecs[ci] = &cv;
    const bool is_int = IsIntOrDate(meta.type);
    if (is_int && IsDirectIntCol(cv, meta.type, n_rows)) {
      const int64_t* data = cv.IntegerData().data();
      int_ptrs[ci] = data;
      for (size_t r = 0; r < n_rows; ++r) {
        if (cv.IsNull(r)) {
          col.saw_null = true;
        } else {
          obs_int(col, data[r]);
        }
      }
      continue;
    }
    if (meta.type == Vt::kVarChar && IsDirectStrCol(cv, n_rows)) {
      const StringSlice* sdata = cv.StringSlices().data();
      str_ptrs[ci] = sdata;
      if (col.str_overflowed) {
        continue;
      }
      for (size_t r = 0; r < n_rows; ++r) {
        if (cv.IsNull(r)) {
          col.saw_null = true;
        } else if (!obs_str(col, sdata[r].View())) {
          break;
        }
      }
      continue;
    }
    for (size_t r = 0; r < n_rows; ++r) {
      const Value v = cv.ValueAt(r);
      if (v.IsNull()) {
        col.saw_null = true;
      } else if (is_int && !v.IsUnsigned() && v.type == meta.type) {
        obs_int(col, v.value.int_value);
      } else if (meta.type == ValueType::kVarChar &&
                 v.type == ValueType::kVarChar && !v.IsInterval()) {
        (void)obs_str(col, v.value.varchar_value);
      } else {
        col.compatible = false;
        break;
      }
    }
  }

  if (track_tuple_ && w.tuple_compatible && !w.tuple_overflowed) {
    for (size_t ci = 0; ci < num_key_cols; ++ci) {
      if (!w.columns[ci].compatible || col_vecs[ci] == nullptr) {
        w.tuple_compatible = false;
        FreeContainer(w.tuple_keys);
        break;
      }
    }
    for (size_t r = 0; w.tuple_compatible && r < n_rows; ++r) {
      RETURN_IF_FAIL(PollCancel(ctx, r));
      if (w.rows_consumed > StringRuntimeFilterBuilder::kMaxTrackedStringKeys ||
          w.tuple_keys.size() >=
              StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
        w.tuple_overflowed = true;
        FreeContainer(w.tuple_keys);
        break;
      }
      w.tuple_scratch.clear();
      bool any_null = false;
      for (size_t ci = 0; ci < num_key_cols; ++ci) {
        const ColumnVector* cv = col_vecs[ci];
        if (int_ptrs[ci] != nullptr || str_ptrs[ci] != nullptr) {
          if (cv->IsNull(r)) {
            any_null = true;
            break;
          }
          if (int_ptrs[ci] != nullptr) {
            AppendTupleKeyInt64(&w.tuple_scratch, int_ptrs[ci][r]);
          } else {
            AppendTupleKeyString(&w.tuple_scratch, str_ptrs[ci][r].View(),
                                 true);
          }
        } else if (!AppendTupleKeyValue(cv->ValueAt(r), column_metas_[ci].type,
                                        &w.tuple_scratch, &any_null)) {
          w.tuple_compatible = false;
          break;
        } else if (any_null) {
          break;
        }
      }
      if (!w.tuple_compatible) {
        FreeContainer(w.tuple_keys);
        break;
      }
      if (any_null) {
        w.tuple_saw_null = true;
      } else if (!w.tuple_keys.contains(w.tuple_scratch)) {
        if (!ReserveWorkerBytes(&w, w.tuple_scratch.size() + 48)) {
          w.tuple_overflowed = true;
          FreeContainer(w.tuple_keys);
          break;
        }
        w.tuple_keys.insert(w.tuple_scratch);
      }
    }
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::Combine(PipelineContext* /*ctx*/) {
  if (combined_) {
    return Status::kSuccess;
  }
  combined_ = true;
  rows_consumed_ = 0;
  for (const WorkerState& w : workers_) {
    rows_consumed_ += w.rows_consumed;
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocTransferFilterBuildSink::Finalize(
    PipelineContext* ctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  ScopeExit release_workers([&]() {
    for (WorkerState& w : workers_) {
      SpillWorkerExactSets(&w);
      w.grant_cache.reset();
    }
    workers_.clear();
    consumer_guard_.reset();
  });
  if (targets_.empty()) {
    filter_description_ = "skipped=no_target";
    return EmptySource("RptTransferComplete");
  }
  std::string combined_desc;
  auto attach_all = [&](const RfGroupPtr& rf, auto&& attach_fn,
                        std::string_view label) {
    bool any = false;
    for (const auto& t : targets_) {
      if (attach_fn(*t)) {
        any = true;
        ++targets_attached_;
      }
    }
    if (any) {
      keys_published_ += rf->DistinctKeys();
      AppendFilterDesc(combined_desc, label);
    }
  };
  const bool enable_dynamic_bypass =
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_RPT_DYNAMIC");

  for (size_t ci = 0; ci < column_metas_.size(); ++ci) {
    const ColumnMeta& meta = column_metas_[ci];
    bool compat = meta.initial_compatible, saw_null = false, int_ovf = false,
         str_ovf = false, has_mm = false;
    int64_t lo = 0, hi = 0;
    for (const WorkerState& w : workers_) {
      if (!w.initialized) {
        continue;
      }
      const WorkerColumnState& wc = w.columns[ci];
      compat &= wc.compatible;
      saw_null |= wc.saw_null;
      int_ovf |= wc.int_overflowed;
      str_ovf |= wc.str_overflowed;
      if (wc.has_minmax) {
        UpdateMinMax(has_mm, lo, hi, wc.lo);
        UpdateMinMax(has_mm, lo, hi, wc.hi);
      }
    }
    if (!compat) {
      continue;
    }
    RfGroupPtr rf;
    if (IsIntOrDate(meta.type)) {
      // max_tracked_keys=1 with two observations forces MinMax-only enclosure.
      RuntimeFilterBuilder ib(int_ovf ? 1
                                      : RuntimeFilterBuilder::kMaxTrackedKeys);
      if (saw_null) {
        ib.ObserveNull();
      }
      if (int_ovf) {
        if (has_mm) {
          ib.Observe(lo);
          ib.Observe(hi);
        }
      } else {
        for (WorkerState& w : workers_) {
          if (w.initialized && !w.columns[ci].int_keys.empty()) {
            ib.Observe(std::span<const int64_t>(w.columns[ci].int_keys));
            FreeContainer(w.columns[ci].int_keys);
          }
        }
      }
      rf = ib.Build(/*allow_reject_all=*/true);
    } else if (meta.type == ValueType::kVarChar && !str_ovf) {
      rf = DrainStringSetsToFilter(
          workers_,
          [&](WorkerState& w) -> auto& { return w.columns[ci].str_keys; },
          saw_null);
    }
    if (!rf || rf->empty()) {
      continue;
    }
    if (IsIntOrDate(meta.type) && !rf->RejectsAll() && enable_dynamic_bypass) {
      rf->EnableDynamicBypass();
    }
    attach_all(
        rf,
        [&](PipelineSource& t) {
          return t.AttachRuntimeFilter(rf, meta.dst_slot, meta.type);
        },
        rf->Describe());
  }

  if (track_tuple_ && column_metas_.size() >= 2) {
    bool ok = true, saw_null = false, ovf = false;
    for (const WorkerState& w : workers_) {
      if (w.initialized) {
        ok &= w.tuple_compatible;
        saw_null |= w.tuple_saw_null;
        ovf |= w.tuple_overflowed;
      }
    }
    if (ok && !ovf) {
      RfGroupPtr trf = DrainStringSetsToFilter(
          workers_, [&](WorkerState& w) -> auto& { return w.tuple_keys; },
          saw_null);
      if (trf && !trf->empty()) {
        std::vector<bool> ci_flags;
        ci_flags.reserve(key_types_.size());
        for (const ValueType vt : key_types_) {
          ci_flags.push_back(vt == ValueType::kVarChar);
        }
        attach_all(
            trf,
            [&](PipelineSource& t) {
              return t.AttachCompositeRuntimeFilter(trf, dst_key_slots_,
                                                    key_types_, ci_flags);
            },
            "tuple(" + trf->Describe() + ")");
      }
    }
  }
  filter_description_ =
      combined_desc.empty() ? "skipped=unusable_domain" : combined_desc;
  return EmptySource("RptTransferComplete");
}

void OocTransferFilterBuildSink::DumpExplain(std::ostream& out,
                                             int indent) const {
  out << IndentPad(indent) << label_ << " rows=" << rows_consumed_
      << " keys=" << keys_published_ << " targets=" << targets_attached_;
  if (!filter_description_.empty()) {
    out << " " << filter_description_;
  }
  out << "\n";
}

FilteredHashProbe::Mode FilteredHashProbe::ChooseMode(
    const PipelineJoinHashIndex& index, const int64_t* filter, size_t count,
    BinaryOperation op, int64_t constant) {
  const auto estimate = [&](auto compare) {
    // Read a few consecutive values from each quarter so we also see
    // whether the predicate changes between adjacent sampled rows.
    constexpr size_t kWindow = 16;
    constexpr size_t kWindows = 4;
    if (count < kWindow * kWindows) {
      return Mode::kDirect;
    }
    size_t passed = 0;
    size_t transitions = 0;
    for (size_t w = 0; w < kWindows; ++w) {
      const size_t base = (count * w) / kWindows;
      bool previous = compare(filter[base], constant);
      passed += previous;
      for (size_t i = 1; i < kWindow; ++i) {
        const bool current = compare(filter[base + i], constant);
        passed += current;
        transitions += previous != current;
        previous = current;
      }
    }
    // Two 8-byte arrays are touched by the probe. Small indexes have little
    // to gain from prefetch, even around 50% when sparse lanes are mixed.
    constexpr size_t kSmallSlotCount = 65536;
    const bool small = index.ViewInt64Slots().mask < kSmallSlotCount;
    if (passed <= (small ? 3U : 2U) ||
        (small && passed >= 24 && passed <= 40 && transitions >= 24)) {
      return Mode::kDirect;
    }
    return Mode::kCompact;
  };
  return DispatchIntCmp(op, estimate, Mode::kDirect);
}

void FilteredHashProbe::Start(Mode mode, const JitInt64Kernels& kernel,
                              const PipelineJoinHashIndex& index,
                              const int64_t* filter, const int64_t* keys,
                              size_t count, int64_t constant) {
  mode_ = mode;
  kernel_ = &kernel;
  index_ = &index;
  slots_ = index.ViewInt64Slots();
  filter_ = filter;
  keys_ = keys;
  count_ = count;
  constant_ = constant;
  next_ = 0;
  if (mode == Mode::kDirect) {
    direct_cursor_ = 0;
    return;
  }
  mask_.resize(count);
  kernel.Filter(filter, mask_.data(), count, constant);
  candidates_.clear();
  for (size_t row = 0; row < count; ++row) {
    if (mask_[row] != 0) {
      candidates_.push_back({row, PipelineJoinHashIndex::HashInt64(keys[row])});
    }
  }
}

size_t FilteredHashProbe::Next(size_t* row, size_t* accepted) {
  if (mode_ == Mode::kDirect) {
    return kernel_->FilterHashProbe(filter_, keys_, count_, constant_,
                                    slots_.heads, slots_.keys, slots_.mask,
                                    &direct_cursor_, row, accepted);
  }
  *accepted = 0;
  while (next_ < candidates_.size()) {
    constexpr size_t kLookahead = 16;
    if (next_ + kLookahead < candidates_.size()) {
      index_->PrefetchInt64(candidates_[next_ + kLookahead].hash);
    }
    const Candidate& candidate = candidates_[next_++];
    ++*accepted;
    const size_t head = index_->Find(candidate.hash, keys_[candidate.row], {});
    if (head != PipelineJoinHashIndex::kNil) {
      *row = candidate.row;
      return head;
    }
  }
  *row = count_;
  return PipelineJoinHashIndex::kNil;
}

// --- OocAdaptiveHashProbeSource & Grace Partition Cursor ---

struct OocAdaptiveHashProbeSource::GracePartitionCursor {
  enum class ProbeRead : uint8_t { kReady, kYield, kEof };

  GracePartitionCursor() = default;
  GracePartitionCursor(const GracePartitionCursor&) = delete;
  GracePartitionCursor& operator=(const GracePartitionCursor&) = delete;
  GracePartitionCursor(GracePartitionCursor&&) = delete;
  GracePartitionCursor& operator=(GracePartitionCursor&&) = delete;

  SpillStore* spill_store{nullptr};
  SpillStore::LifetimeTokenHandle spill_store_alive;
  const Spec* spec{nullptr};
  BatchCache* grant_cache{nullptr};
  std::vector<SpillSegmentId> build_segs;
  SpillSegmentId probe_seg{kInvalidSeg};
  std::unique_ptr<SpillSegmentReader> build_slice_reader, probe_reader;
  uint64_t build_total_rows{0}, probe_row_count{0}, probe_global_idx{0},
      pending_chunk_disk_offset{0}, next_build_offset{0};
  size_t budget_bytes{0}, io_buf_bytes{16384}, next_build_seg_idx{0},
      reader_seg_idx{std::numeric_limits<size_t>::max()},
      pending_chunk_disk_seg_idx{0}, probe_row_in_chunk{0},
      unmatched_build_cursor{0}, pending_build_row{0},
      pending_chunk_disk_row{0}, pending_build_skip_rows{0};
  std::vector<Row> slice_build_rows;
  std::vector<RowPosition> slice_build_positions;
  std::vector<uint8_t> slice_build_matched, probe_matched_bits, slice_key_ci;
  std::string key_scratch, codec_scratch;
  ProbeState probe_state;
  DataChunk active_probe_chunk, pending_build_chunk;
  PipelineJoinHashIndex slice_index;
  KeyMode key_mode{KeyMode::kBytes};
  Vt int_key_type{Vt::kInt64};
  bool any_null_safe{false}, chunked_skew_mode{false}, build_eof{false},
      loading_build_slice{false}, probe_pass_eof{false},
      draining_unmatched_build{false}, emitting_unmatched_probe_pass{false},
      finished{false};

  JoinSide Side() noexcept {
    return {.spec = *spec,
            .rows = slice_build_rows,
            .ci = &slice_key_ci,
            .idx = &slice_index,
            .mode = key_mode,
            .int_t = int_key_type,
            .any_ns = any_null_safe};
  }

  void ClearSlice() noexcept {
    ReleaseRows(slice_build_rows, slice_build_positions);
    FreeContainer(slice_build_matched);
    slice_index = PipelineJoinHashIndex();
    ReleaseCache(grant_cache);
  }

  ~GracePartitionCursor() {
    probe_reader.reset();
    build_slice_reader.reset();
    ClearSlice();
    DropSegmentsIfAlive(spill_store, spill_store_alive, build_segs);
    build_segs.clear();
    SpillStore::DropSegmentIfAlive(spill_store, spill_store_alive, probe_seg);
  }

  Status RewindProbeReader() {
    probe_reader.reset();
    if (probe_seg != kInvalidSeg) {
      probe_reader = std::make_unique<SpillSegmentReader>(
          spill_store, probe_seg, io_buf_bytes);
      RETURN_IF_FAIL(probe_reader->Open());
    }
    active_probe_chunk.Reset();
    probe_row_in_chunk = 0;
    probe_global_idx = 0;
    probe_pass_eof = (probe_seg == kInvalidSeg);
    return Status::kSuccess;
  }

  Status LoadNextBuildSlice() {
    ClearSlice();
    if (build_eof || build_segs.empty()) {
      build_eof = true;
      return Status::kSuccess;
    }
    loading_build_slice = true;
    size_t seg_idx = next_build_seg_idx;
    uint64_t seg_off = next_build_offset;
    auto open_at = [&](size_t si, uint64_t off) -> Status {
      if (!build_slice_reader || reader_seg_idx != si) {
        build_slice_reader = std::make_unique<SpillSegmentReader>(
            spill_store, build_segs[si], io_buf_bytes);
        reader_seg_idx = si;
      }
      return build_slice_reader->Seek(off);
    };
    while (seg_idx < build_segs.size() && build_segs[seg_idx] == kInvalidSeg) {
      ++seg_idx;
      seg_off = 0;
    }
    if (seg_idx < build_segs.size()) {
      RETURN_IF_FAIL(open_at(seg_idx, seg_off));
    }
    bool reached_eof = (seg_idx >= build_segs.size());
    const size_t bm_bytes = probe_matched_bits.capacity();
    const size_t avail =
        budget_bytes > bm_bytes ? (budget_bytes - bm_bytes) : 0;
    const size_t cap =
        chunked_skew_mode
            ? (avail > 0 ? std::max<size_t>(1024, avail / 2) : size_t{1024})
            : std::numeric_limits<size_t>::max();
    size_t slice_b = 0, res_b = 0;
    // Stage cursor in locals so a failed read/reserve/open stays retryable.
    DataChunk wchunk;
    size_t wrow = pending_build_row, disk_seg = pending_chunk_disk_seg_idx,
           disk_base = pending_chunk_disk_row,
           skip_rows = pending_build_skip_rows;
    uint64_t disk_off = pending_chunk_disk_offset;
    if (wrow < pending_build_chunk.Size()) {
      wchunk = CopyChunkSuffix(pending_build_chunk, wrow);
      disk_base += wrow;
      wrow = 0;
    }
    while (true) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      if (wrow >= wchunk.Size()) {
        bool got = false;
        while (seg_idx < build_segs.size()) {
          if (build_segs[seg_idx] == kInvalidSeg) {
            ++seg_idx;
            continue;
          }
          if (!build_slice_reader || reader_seg_idx != seg_idx) {
            RETURN_IF_FAIL(open_at(seg_idx, 0));
          }
          disk_seg = seg_idx;
          disk_off = build_slice_reader->Offset();
          disk_base = 0;
          ASSIGN_OR_RETURN(
              bool, has,
              ReadDataChunk(build_slice_reader.get(), &wchunk, &codec_scratch));
          if (has) {
            wrow = std::min(skip_rows, wchunk.Size());
            skip_rows = 0;
            got = true;
            break;
          }
          ++seg_idx;
          skip_rows = 0;
        }
        if (!got) {
          wchunk.Reset();
          reached_eof = true;
          break;
        }
      }
      bool full = false;
      while (wrow < wchunk.Size()) {
        Row row = wchunk.RowAt(wrow);
        const size_t rb = RowMemBytes(row);
        const size_t ni =
            EstimateJoinHashIndexBytes(slice_build_rows.size() + 1);
        const size_t vd = VecGrowthBytes(slice_build_rows) +
                          VecGrowthBytes(slice_build_positions);
        const size_t need = slice_b + rb + ni + vd;
        if (chunked_skew_mode && !slice_build_rows.empty() &&
            (WillAdd2Exceed(slice_b, rb, ni, cap) || need > cap)) {
          full = true;
          break;
        }
        if (grant_cache != nullptr && need + bm_bytes > res_b) {
          const size_t d = (need + bm_bytes) - res_b;
          if (!grant_cache->Reserve(d)) {
            if (!slice_build_rows.empty()) {
              if (chunked_skew_mode) {
                full = true;
                break;
              }
              if (!KeepProbeUnmatched(*spec) && spec->kind != JoinKind::kSemi &&
                  spec->kind != JoinKind::kAnti &&
                  spec->kind != JoinKind::kNullAwareAnti) {
                chunked_skew_mode = true;
                full = true;
                break;
              }
            }
            return StatusError(Sc::kMemoryLimitExceeded,
                               "slice index grant exhausted");
          }
          res_b += d;
        }
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              ReserveGeometric(slice_build_rows, 1);
              ReserveGeometric(slice_build_positions, 1);
              slice_build_rows.push_back(std::move(row));
              slice_build_positions.push_back(wchunk.PositionAt(wrow));
            },
            "Grace slice row alloc failed", Sc::kMemoryLimitExceeded,
            "Grace slice buffer too large"));
        slice_b += rb;
        ++wrow;
      }
      const size_t ib = EstimateJoinHashIndexBytes(slice_build_rows.size());
      if (full || (chunked_skew_mode && (WillAddExceedRaw(slice_b, ib, cap) ||
                                         slice_b + ib >= cap))) {
        break;
      }
    }
    size_t pending_b = 0, c_seg = seg_idx, c_skip = 0,
           c_disk_row = disk_base + wrow;
    uint64_t c_off =
        (build_slice_reader != nullptr && reader_seg_idx == seg_idx)
            ? build_slice_reader->Offset()
            : 0;
    if (wrow >= wchunk.Size()) {
      wchunk.Reset();
      wrow = 0;
      c_disk_row = 0;
    } else {
      if (wrow > 0) {
        wchunk = CopyChunkSuffix(wchunk, wrow);
        wrow = 0;
      }
      pending_b = EstimateChunkMemoryBytes(wchunk);
    }
    if (grant_cache != nullptr && pending_b > 0 &&
        !grant_cache->Reserve(pending_b)) {
      wchunk.Reset();
      wrow = 0;
      c_seg = disk_seg;
      c_off = disk_off;
      c_skip = c_disk_row;
      c_disk_row = 0;
    }
    if (slice_build_rows.empty()) {
      build_eof = reached_eof;
      loading_build_slice = false;
      return Status::kSuccess;
    }
    const auto& bcols = BuildCols(*spec);
    ASSIGN_OR_RETURN(
        bool, unused_same,
        DetectInt64KeyMode(nullptr, slice_build_rows, bcols, any_null_safe,
                           &key_mode, &int_key_type));
    (void)unused_same;
    slice_key_ci.assign(bcols.size(), 0);
    bool unused_null = false;
    for (size_t i = 0; i < slice_build_rows.size(); ++i) {
      RETURN_IF_FAIL(PollCancel(nullptr, i));
      ObserveRowBuildKeyMeta(slice_build_rows[i], bcols, slice_key_ci, true,
                             unused_null);
    }
    RETURN_IF_FAIL(BuildHashIndexFromRows(nullptr, Side(), &key_scratch));
    if (KeepBuildUnmatched(*spec)) {
      slice_build_matched.assign(slice_build_rows.size(), 0);
    }
    RETURN_IF_FAIL(RewindProbeReader());
    probe_state.Reset();
    unmatched_build_cursor = 0;
    draining_unmatched_build = false;
    pending_build_chunk = std::move(wchunk);
    pending_build_row = wrow;
    pending_chunk_disk_seg_idx = disk_seg;
    pending_chunk_disk_offset = disk_off;
    pending_chunk_disk_row = c_disk_row;
    next_build_seg_idx = c_seg;
    next_build_offset = c_off;
    pending_build_skip_rows = c_skip;
    build_eof = reached_eof &&
                (pending_build_row >= pending_build_chunk.Size()) &&
                pending_build_skip_rows == 0;
    loading_build_slice = false;
    return Status::kSuccess;
  }

  StatusOr<ProbeRead> EnsureProbeChunk(const DataChunk* out,
                                       bool check_eof_flag) {
    while (probe_row_in_chunk >= active_probe_chunk.Size()) {
      if ((check_eof_flag && probe_pass_eof) || !probe_reader) {
        probe_pass_eof = true;
        return ProbeRead::kEof;
      }
      if (!out->Empty()) {
        return ProbeRead::kYield;
      }
      const auto offset = probe_reader->Offset();
      auto next = ReadDataChunk(probe_reader.get(), &active_probe_chunk,
                                &codec_scratch);
      if (!next.HasValue()) {
        active_probe_chunk.Reset();
        probe_row_in_chunk = 0;
        RETURN_IF_FAIL(probe_reader->Seek(offset));
        return next.GetStatus();
      }
      if (!next.Value()) {
        probe_pass_eof = true;
        return ProbeRead::kEof;
      }
      probe_row_in_chunk = 0;
    }
    if (probe_global_idx >= probe_row_count) {
      return StatusError(Sc::kCorrupt, "spill join probe row count mismatch");
    }
    return ProbeRead::kReady;
  }

  StatusOr<bool> FinishBuildSlice(const DataChunk* out) {
    if (!build_eof) {
      if (!out->Empty()) {
        return true;
      }
      RETURN_IF_FAIL(LoadNextBuildSlice());
      if (!slice_build_rows.empty()) {
        return false;
      }
    }
    if (chunked_skew_mode && KeepProbeUnmatched(*spec) &&
        probe_seg != kInvalidSeg) {
      RETURN_IF_FAIL(RewindProbeReader());
      emitting_unmatched_probe_pass = true;
      return false;
    }
    finished = true;
    return true;
  }

  Status NextBatch(DataChunk* out, size_t max_rows) {
    if (loading_build_slice) {
      RETURN_IF_FAIL(LoadNextBuildSlice());
    }
    if (finished) {
      return Status::kSuccess;
    }
    const auto& probe_cols = ProbeCols(*spec);
    const auto* ns = NullSafePtr(*spec, any_null_safe);
    size_t step_iter = 0;
    while (out->Size() < max_rows) {
      RETURN_IF_FAIL(PollCancel(nullptr, step_iter++));
      if (emitting_unmatched_probe_pass) {
        size_t emit_iter = 0;
        while (out->Size() < max_rows) {
          RETURN_IF_FAIL(PollCancel(nullptr, emit_iter++));
          ASSIGN_OR_RETURN(ProbeRead, pr, EnsureProbeChunk(out, false));
          if (pr != ProbeRead::kReady) {
            finished = (pr == ProbeRead::kEof);
            return Status::kSuccess;
          }
          const Row prow = active_probe_chunk.RowAt(probe_row_in_chunk);
          const RowPosition ppos =
              active_probe_chunk.PositionAt(probe_row_in_chunk++);
          const uint64_t gidx = probe_global_idx++;
          if (!TestBit(&probe_matched_bits, gidx)) {
            if (spec->kind == JoinKind::kNullAwareAnti && !any_null_safe &&
                build_total_rows > 0) {
              const ExtractedJoinKey pk = ExtractJoinKey(
                  prow, probe_cols, KeyMode::kBytes, ValueType::kNull,
                  &key_scratch, ns, any_null_safe);
              if (pk.has_non_safe_null) {
                continue;
              }
            }
            EmitUnmatchedProbeTuple(*spec, prow, ppos, out);
          }
        }
        continue;
      }
      if (draining_unmatched_build) {
        RETURN_IF_FAIL(DrainUnmatchedBuildRows(
            nullptr, *spec, slice_build_rows, slice_build_positions,
            slice_build_matched, &unmatched_build_cursor, out, max_rows));
        if (unmatched_build_cursor < slice_build_rows.size()) {
          return Status::kSuccess;
        }
        ASSIGN_OR_RETURN(bool, stop, FinishBuildSlice(out));
        if (stop) {
          return Status::kSuccess;
        }
        continue;
      }
      size_t probe_iter = 0;
      while (out->Size() < max_rows) {
        RETURN_IF_FAIL(PollCancel(nullptr, probe_iter++));
        if (!probe_state.active) {
          ASSIGN_OR_RETURN(ProbeRead, pr, EnsureProbeChunk(out, true));
          if (pr == ProbeRead::kYield) {
            return Status::kSuccess;
          }
          if (pr == ProbeRead::kEof) {
            if (KeepBuildUnmatched(*spec)) {
              draining_unmatched_build = true;
              break;
            }
            ASSIGN_OR_RETURN(bool, stop, FinishBuildSlice(out));
            if (stop) {
              return Status::kSuccess;
            }
            break;
          }
          probe_state.row = active_probe_chunk.RowAt(probe_row_in_chunk);
          probe_state.pos = active_probe_chunk.PositionAt(probe_row_in_chunk++);
          probe_state.gidx = probe_global_idx++;
          const JoinSide side = Side();
          RETURN_IF_FAIL(MaybePromoteRowCiAndRebuild(
              nullptr, side, probe_state.row, &key_scratch));
          LookupProbeRow(side, probe_state, &key_scratch);
        }
        RETURN_IF_FAIL(StepActiveProbeRow(
            *spec, slice_index, slice_build_rows, slice_build_positions,
            &slice_build_matched, chunked_skew_mode, build_total_rows,
            &probe_matched_bits, &probe_state, out, max_rows));
      }
    }
    return Status::kSuccess;
  }
};

struct OocAdaptiveHashProbeSource::HybridGraceProbeState {
  GraceBucketSet buckets;
  bool draining_p0_unmatched{false};
  size_t p0_unmatched_idx{0};
};

struct alignas(64) OocAdaptiveHashProbeSource::ParallelProbeWorkerState {
  std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
  DataChunk active_probe_chunk;
  DataChunk scratch_chunk;
  size_t active_probe_row{0};
  size_t batch_chain_cursor{PipelineJoinHashIndex::kNil};
  std::vector<uint32_t> probe_match_indices;
  std::vector<uint32_t> build_match_indices;
  bool probe_eof{false};
  bool probe_finished_signaled{false};
  bool draining_unmatched{false};
  ActiveProbeRowState probe_state;
  std::string key_scratch;
};

OocAdaptiveHashProbeSource::OocAdaptiveHashProbeSource(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::shared_ptr<PipelineSource> probe_source,
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops, std::string label)
    : join_ctx_(std::move(join_ctx)),
      probe_source_(std::move(probe_source)),
      probe_ops_(std::move(probe_ops)),
      label_(std::move(label)) {}

OocAdaptiveHashProbeSource::~OocAdaptiveHashProbeSource() {
  hybrid_state_.reset();
  parallel_workers_.clear();
  active_pair_cursor_.reset();
  CleanupGracePairs();
  ReleaseCache(CachePtr(grant_cache_));
  consumer_guard_.reset();
  if (join_ctx_ != nullptr) {
    join_ctx_->ReleaseResidentMemory();
  }
}

void OocAdaptiveHashProbeSource::CleanupGracePairs() noexcept {
  if (join_ctx_) {
    for (const PendingJoinPair& p : pending_pairs_) {
      DropSegmentsIfAlive(join_ctx_->spill_store, join_ctx_->spill_store_alive,
                          p.build_segs);
      SpillStore::DropSegmentIfAlive(join_ctx_->spill_store,
                                     join_ctx_->spill_store_alive, p.probe_seg);
    }
  }
  pending_pairs_.clear();
}

Status OocAdaptiveHashProbeSource::PullNextProbeChunk(PipelineContext* ctx,
                                                      DataChunk* out) {
  out->Reset();
  filtered_probe_active_ = false;
  const bool use_reduced = join_ctx_->semi_intake_completed &&
                           join_ctx_->reduced_probe_store != nullptr;
  for (size_t iter = 0; !probe_eof_; ++iter) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    DataChunk cur;
    ASSIGN_OR_RETURN(bool, has,
                     use_reduced
                         ? join_ctx_->reduced_probe_store->NextChunk(&cur)
                         : probe_source_->NextBatch(ctx, &cur));
    if (!has) {
      probe_eof_ = true;
      break;
    }
    if (!use_reduced && !cur.Empty()) {
      DataChunk next;
      RETURN_IF_FAIL(RunPassThroughOps(
          ctx, probe_ops_, cur, next, &probe_eof_, false,
          [&](size_t i, const DataChunk& c) {
            return i == filtered_probe_filter_idx_ && StartFilteredProbe(c);
          }));
    }
    if (!cur.Empty()) {
      *out = std::move(cur);
      return Status::kSuccess;
    }
  }
  return Status::kSuccess;
}

void OocAdaptiveHashProbeSource::EnableFilteredProbe() {
  const auto& state = *join_ctx_;
  const auto& spec = state.spec;
  const auto& schema = ProbeSchema(spec);
  const auto& keys = ProbeCols(spec);
  const bool exact_filter =
      state.runtime_filter && state.runtime_filter->PartCount() == 1 &&
      state.runtime_filter->Has(RuntimeFilterKind::kExactSet);
  if (state.spilled || !state.finalized || spec.kind != JoinKind::kInner ||
      state.any_null_safe || spec.residual_predicate ||
      (state.runtime_filter && !exact_filter) ||
      state.small_build_runtime_filter || keys.size() != 1 ||
      keys.front() >= schema.ColumnCount() || probe_ops_.empty() ||
      !BytecodeEnabled()) {
    return;
  }
  const auto& key_col = schema.GetColumn(keys[0]);
  const bool int_or_date_key =
      state.key_mode == KeyMode::kInt64 && IsIntOrDate(state.int_key_type) &&
      !key_col.IsUnsigned() && key_col.Type() == state.int_key_type;
  const bool varchar_key = state.key_mode == KeyMode::kBytes &&
                           key_col.Type() == Vt::kVarChar &&
                           state.build_key_ci.size() == 1;
  if (!int_or_date_key && !varchar_key) {
    return;
  }
  const char* option =
      ::tinylamb::platform::GetEnv("TINYLAMB_FILTER_HASH_PROBE");
  const std::string_view mode = option != nullptr ? option : "auto";
  if (mode == "off" || mode == "0" || mode == "false") {
    return;
  }
  size_t filter_idx = probe_ops_.size();
  const FilterOp* filter = nullptr;
  std::vector<slot_t> raw_slots(schema.ColumnCount());
  std::iota(raw_slots.begin(), raw_slots.end(), slot_t{0});
  while (filter_idx > 0) {
    const auto* op = probe_ops_[--filter_idx].get();
    filter = dynamic_cast<const FilterOp*>(op);
    if (filter != nullptr) {
      break;
    }
    if (dynamic_cast<const RenameOp*>(op) != nullptr) {
      continue;
    }
    const auto* project = dynamic_cast<const ProjectOp*>(op);
    if (project == nullptr) {
      return;
    }
    std::vector<slot_t> project_slots;
    project_slots.reserve(project->Expressions().size());
    for (const auto& item : project->Expressions()) {
      if (!item.expression ||
          item.expression->Type() != TypeTag::kColumnValue) {
        return;
      }
      const auto offset = project->InputSchema().Offset(
          item.expression->AsColumnValue().GetColumnName());
      if (offset < 0) {
        return;
      }
      project_slots.push_back(static_cast<slot_t>(offset));
    }
    for (slot_t& slot : raw_slots) {
      if (slot >= project_slots.size()) {
        return;
      }
      slot = project_slots[slot];
    }
  }
  if (filter == nullptr) {
    return;
  }
  const auto& input = filter->InputSchema();
  for (size_t i = 0; i < raw_slots.size(); ++i) {
    if (raw_slots[i] >= input.ColumnCount() ||
        input.GetColumn(raw_slots[i]).Type() != schema.GetColumn(i).Type()) {
      return;
    }
  }
  const slot_t key = raw_slots[keys[0]];
  const auto& raw_key = input.GetColumn(key);
  if (int_or_date_key
          ? (raw_key.IsUnsigned() || raw_key.Type() != state.int_key_type)
          : (raw_key.Type() != Vt::kVarChar)) {
    return;
  }
  Expression predicate = filter->Predicate();
  if (predicate && predicate->Type() == TypeTag::kBinaryExp &&
      predicate->AsBinaryExpression().Op() == BinaryOperation::kAnd) {
    const auto& parts = predicate->AsBinaryExpression();
    const auto key_not_null = [&](const Expression& expr) {
      if (!expr || expr->Type() != TypeTag::kUnaryExp) {
        return false;
      }
      const auto& u = expr->AsUnaryExpression();
      return u.Op() == UnaryOperation::kIsNotNull && u.Child() &&
             u.Child()->Type() == TypeTag::kColumnValue &&
             input.Offset(u.Child()->AsColumnValue().GetColumnName()) == key;
    };
    if (key_not_null(parts.Left())) {
      predicate = parts.Right();
    } else if (key_not_null(parts.Right())) {
      predicate = parts.Left();
    }
  }
  const auto pred =
      relational_detail::TryCompileSimpleCompare(predicate, input);
  if (!pred || !pred->int_payload || pred->column_payload ||
      !IsIntOrDate(pred->constant.type) || pred->constant.IsUnsigned() ||
      !IsComparison(pred->op) || input.GetColumn(pred->column).IsUnsigned() ||
      input.GetColumn(pred->column).Type() != pred->constant.type) {
    return;
  }
  filtered_probe_predicate_ = {.column = pred->column,
                               .key = key,
                               .operation = pred->op,
                               .constant = pred->int_constant};
  filtered_probe_input_ = &input;
  filtered_probe_filter_idx_ = filter_idx;
  filtered_probe_output_slots_ = std::move(raw_slots);
  filtered_probe_exact_runtime_filter_ = exact_filter;
  if (mode == "direct") {
    forced_probe_mode_ = FilteredHashProbe::Mode::kDirect;
  } else if (mode == "compact") {
    forced_probe_mode_ = FilteredHashProbe::Mode::kCompact;
  }
}

bool OocAdaptiveHashProbeSource::StartFilteredProbe(const DataChunk& batch) {
  if (!filtered_probe_predicate_ || batch.Size() > kDefaultVectorSize) {
    return false;
  }
  const auto& pred = *filtered_probe_predicate_;
  const ValueType filter_type =
      filtered_probe_input_->GetColumn(pred.column).Type();
  const auto valid_int_col = [&](slot_t slot, ValueType expected_type) {
    const auto& column = batch.ColumnAt(slot);
    const auto& zone = batch.ZoneMapAt(slot);
    return column.Type() == expected_type && !column.IsUnsigned() &&
           !column.IsHeterogeneous() && zone.Initialized() &&
           zone.NullCount() == 0;
  };
  const Value filter_const = filter_type == ValueType::kDate
                                 ? Value::DateFromDays(pred.constant)
                                 : Value(pred.constant);
  if (!batch.HasLayout(*filtered_probe_input_) ||
      !valid_int_col(pred.column, filter_type) ||
      !batch.ZoneMapAt(pred.column).MayMatch(pred.operation, filter_const)) {
    return false;
  }
  const bool is_bytes = join_ctx_->key_mode == KeyMode::kBytes;
  if (is_bytes) {
    const ColumnVector& kc = batch.ColumnAt(pred.key);
    if (!IsDirectStrCol(kc, batch.Size()) || kc.HasMixedCollation() ||
        (kc.ColumnCollation() == Collation::kCaseInsensitive &&
         (join_ctx_->build_key_ci.empty() ||
          join_ctx_->build_key_ci[0] == 0U))) {
      return false;
    }
  } else if (!valid_int_col(pred.key, join_ctx_->int_key_type)) {
    return false;
  }
  constexpr size_t kCompileAfterRows = 65536;
  if (!forced_probe_mode_ && filtered_probe_rows_seen_ < kCompileAfterRows) {
    filtered_probe_rows_seen_ += batch.Size();
    return false;
  }
  if (is_bytes) {
    filtered_probe_active_ = true;
    ++direct_probe_batches_;
    return true;
  }
  const auto* filter = batch.ColumnAt(pred.column).IntegerData().data();
  const auto* join_keys = batch.ColumnAt(pred.key).IntegerData().data();
  const auto& index = join_ctx_->hash_index;
  using Mode = FilteredHashProbe::Mode;
  const Mode mode = forced_probe_mode_ ? *forced_probe_mode_
                                       : FilteredHashProbe::ChooseMode(
                                             index, filter, batch.Size(),
                                             pred.operation, pred.constant);
  auto& kernel =
      mode == Mode::kDirect ? direct_probe_kernel_ : compact_probe_kernel_;
  if (!kernel) {
    kernel = mode == Mode::kDirect
                 ? JitInt64Kernels::CompileFilterHashProbe(pred.operation)
                 : JitInt64Kernels::CompileFilter(pred.operation);
    if (!kernel) {
      filtered_probe_predicate_.reset();
      return false;
    }
  }
  filtered_probe_.Start(mode, *kernel, index, filter, join_keys, batch.Size(),
                        pred.constant);
  filtered_probe_active_ = true;
  ++(mode == Mode::kDirect ? direct_probe_batches_ : compact_probe_batches_);
  return true;
}

Status OocAdaptiveHashProbeSource::OpenHybridGraceProbe(PipelineContext* ctx) {
  const size_t fanout = join_ctx_->build_buckets.size();
  const size_t budget = ActiveBudget(*join_ctx_, ctx);
  auto hs = std::make_unique<HybridGraceProbeState>();
  hs->buckets.Init(&ctx->spill_store, fanout,
                   SerialWriterBuf(*join_ctx_, budget, fanout), budget, 1);
  hybrid_state_ = std::move(hs);
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::FinishHybridGracePartitioning(
    PipelineContext* ctx) {
  if (hybrid_state_ == nullptr) {
    return Status::kSuccess;
  }
  BatchCache* cache = CachePtr(grant_cache_);
  RETURN_IF_FAIL(FinishProbeBuckets(ctx, *join_ctx_,
                                    hybrid_state_->buckets.Ref(), cache, 1,
                                    /*keep_build_only=*/true, &pending_pairs_));
  hybrid_state_.reset();
  ReleaseCache(cache);
  // Free partition 0's resident memory BEFORE Grace partitions 1..F-1 load.
  join_ctx_->ReleaseResidentMemory();
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::PrepareGracePartitions(
    PipelineContext* ctx) {
  if (ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoCtx);
  }
  auto& jc = *join_ctx_;
  if (IsNullAntiEmpty(jc)) {
    DropBuckets(&ctx->spill_store, jc.build_buckets);
    probe_eof_ = true;
    return Status::kSuccess;
  }
  const size_t fanout = jc.build_buckets.size();
  const size_t budget = ActiveBudget(jc, ctx);
  BatchCache* cache = CachePtr(grant_cache_);
  ScopeExit release_cache([&]() { ReleaseCache(cache); });
  GraceBucketSet gb;
  gb.Init(&ctx->spill_store, fanout, SerialWriterBuf(jc, budget, fanout),
          budget);
  DataChunk batch;
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    RETURN_IF_FAIL(PullNextProbeChunk(ctx, &batch));
    if (batch.Empty()) {
      break;
    }
    for (size_t r = 0; r < batch.Size(); ++r) {
      if (r > 0) {
        RETURN_IF_FAIL(PollCancel(ctx, r));
      }
      Row row = batch.RowAt(r);
      const uint32_t bucket = RootBucket(jc, row, true, &key_scratch_);
      const size_t rb = RowMemBytes(row);
      RETURN_IF_FAIL(
          gb.Append(cache, bucket, std::move(row), batch.PositionAt(r), rb));
    }
  }
  return FinishProbeBuckets(ctx, jc, gb.Ref(), cache, 0,
                            /*keep_build_only=*/true, &pending_pairs_);
}

Status OocAdaptiveHashProbeSource::OpenNextPartitionPair(PipelineContext* ctx,
                                                         PendingJoinPair pair) {
  BatchCache* cache = CachePtr(grant_cache_);
  ReleaseCache(cache);
  const size_t op_budget = ActiveBudget(*join_ctx_, ctx);
  size_t budget = op_budget;
  const bool grant_limited = ctx->grant.GrantedBytes() > 0;
  if (grant_limited) {
    const size_t avail =
        ctx->grant.GrantedBytes() > ctx->grant.UsedBytes()
            ? (ctx->grant.GrantedBytes() - ctx->grant.UsedBytes())
            : 0;
    if (budget == 0 || avail < budget) {
      budget = avail;
    }
  }
  const size_t reader_io =
      GraceSerialIoBufferBytesFor(op_budget, join_ctx_->serial_io_buf_bytes);
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const bool fits =
      (budget == 0 && !grant_limited) || pair.build_rows == 0 ||
      pair.build_bytes + EstimateJoinHashIndexBytes(pair.build_rows) <= budget;
  auto make_cursor = [&](bool skew) {
    auto cur = std::make_unique<GracePartitionCursor>();
    cur->spill_store = &ctx->spill_store;
    cur->spec = &spec;
    cur->any_null_safe = join_ctx_->any_null_safe;
    cur->build_total_rows = join_ctx_->build_total_rows;
    cur->budget_bytes = budget;
    cur->io_buf_bytes = reader_io;
    cur->build_segs = pair.build_segs;
    cur->probe_seg = pair.probe_seg;
    cur->probe_row_count = pair.probe_rows;
    cur->chunked_skew_mode = skew;
    cur->grant_cache = cache;
    return cur;
  };
  auto detach = [](GracePartitionCursor& cur) {
    cur.build_segs.clear();
    cur.probe_seg = kInvalidSeg;
  };
  auto commit = [&](std::unique_ptr<GracePartitionCursor> cur) {
    // Pending pair owns its segments until the cursor is ready.
    cur->spill_store_alive = ctx->spill_store.LifetimeToken();
    pending_pairs_.pop_back();
    active_pair_cursor_ = std::move(cur);
    return Status::kSuccess;
  };

  if (fits) {
    auto cur = make_cursor(false);
    Status open_st = Status::kSuccess;
    if (pair.build_rows == 0) {
      cur->build_eof = true;
      cur->emitting_unmatched_probe_pass = true;
      open_st = cur->RewindProbeReader();
    } else {
      open_st = cur->LoadNextBuildSlice();
    }
    if (open_st.ok()) {
      return commit(std::move(cur));
    }
    detach(*cur);
    if (open_st.GetCode() != StatusCode::kMemoryLimitExceeded ||
        pair.build_rows == 0) {
      return open_st;
    }
    cur.reset();
    ReleaseCache(cache);
  }

  // Recursive split vs skew fallback (< 20% shrink or max_depth).
  const bool low_shrink =
      pair.build_parent_bytes > 0 &&
      pair.build_bytes >
          static_cast<uint64_t>(static_cast<double>(pair.build_parent_bytes) *
                                0.80);
  if (pair.depth >= kMaxGraceDepth || low_shrink) {
    ProcessMemoryBudget::Global().RecordSkewFallback();
    auto cur = make_cursor(true);
    if (KeepProbeUnmatched(spec) || spec.kind == JoinKind::kSemi) {
      const uint64_t mbytes = (pair.probe_rows / 8) +
                              static_cast<uint64_t>(pair.probe_rows % 8 != 0);
      if (mbytes > cur->probe_matched_bits.max_size()) {
        detach(*cur);
        return StatusError(StatusCode::kTooBigData,
                           "spill join match bitmap is too large");
      }
      if (cache != nullptr && mbytes > 0 &&
          !cache->Reserve(static_cast<size_t>(mbytes))) {
        detach(*cur);
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "OOC hash join: probe match bitmap grant exhausted");
      }
      cur->probe_matched_bits.assign(static_cast<size_t>(mbytes), 0);
    }
    if (Status st = cur->LoadNextBuildSlice(); !st.ok()) {
      detach(*cur);
      return st;
    }
    return commit(std::move(cur));
  }

  const uint32_t next_depth = pair.depth + 1;
  ProcessMemoryBudget::Global().RecordPartitionDepth(next_depth);
  size_t wbuf = 16384;
  const uint32_t fbits = RecursivePartitioner::ComputeFanoutBits(budget, &wbuf);
  const size_t fanout = size_t{1} << fbits;
  auto partition_side = [&](std::span<const SpillSegmentId> src_segs,
                            const Slots& cols, BucketVec* out) -> Status {
    return RunAllocSafeWithRollback(
        [&]() -> Status {
          out->assign(fanout, OocBuildSpillBucket{});
          if (std::ranges::all_of(src_segs, [](SpillSegmentId s) {
                return s == kInvalidSeg;
              })) {
            return Status::kSuccess;
          }
          GraceBucketSet gb;
          gb.Init(&ctx->spill_store, fanout, wbuf, budget);
          const auto* ns = NullSafePtr(spec, join_ctx_->any_null_safe);
          DataChunk c;
          for (const SpillSegmentId src_seg : src_segs) {
            if (src_seg == kInvalidSeg) {
              continue;
            }
            SpillSegmentReader reader(&ctx->spill_store, src_seg, wbuf);
            while (true) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              ASSIGN_OR_RETURN(bool, has,
                               ReadDataChunk(&reader, &c, &gb.scratch));
              if (!has) {
                break;
              }
              for (size_t r = 0; r < c.Size(); ++r) {
                if (r > 0) {
                  RETURN_IF_FAIL(PollCancel(ctx, r));
                }
                Row row = c.RowAt(r);
                const uint64_t h = PartitionHashForRow(
                    row, cols, ns, join_ctx_->any_null_safe, &key_scratch_);
                const uint32_t bk = RecursivePartitioner::RadixBucketAtOffset(
                    h, pair.bit_offset, fbits);
                const size_t rb = RowMemBytes(row);
                RETURN_IF_FAIL(
                    gb.Append(cache, bk, std::move(row), c.PositionAt(r), rb));
              }
            }
          }
          RETURN_IF_FAIL(gb.Ref().FinishBuckets(ctx, cache, out));
          ReleaseCache(cache);
          return Status::kSuccess;
        },
        [&]() { ReleaseCache(cache); },
        "Grace hash join repartition out of memory", Sc::kTooBigData,
        "Grace hash join repartition buffer is too large");
  };

  BucketVec b_out, p_out;
  RETURN_IF_FAIL(ReservePairs(pending_pairs_, fanout));
  Status st = partition_side(pair.build_segs, BuildCols(spec), &b_out);
  if (st.ok()) {
    const std::array<SpillSegmentId, 1> probe_span{pair.probe_seg};
    st = partition_side(probe_span, ProbeCols(spec), &p_out);
  }
  if (!st.ok()) {
    DropBuckets(&ctx->spill_store, b_out);
    DropBuckets(&ctx->spill_store, p_out);
    ReleaseCache(cache);
    return st;
  }
  pending_pairs_.pop_back();
  DropSpillSegments(&ctx->spill_store, &pair.build_segs);
  ctx->spill_store.DropSegment(pair.probe_seg);

  for (size_t i = fanout; i > 0; --i) {
    OocBuildSpillBucket& bb = b_out[i - 1];
    OocBuildSpillBucket& pb = p_out[i - 1];
    if (bb.row_count == 0 && pb.row_count == 0) {
      continue;
    }
    if (bb.row_count == 0 && !KeepProbeUnmatched(spec)) {
      DropSpillSegments(&ctx->spill_store, &pb.segment_ids);
      continue;
    }
    if (pb.row_count == 0 && !KeepBuildUnmatched(spec)) {
      DropSpillSegments(&ctx->spill_store, &bb.segment_ids);
      continue;
    }
    pending_pairs_.push_back(PendingJoinPair{
        .build_segs = std::move(bb.segment_ids),
        .build_rows = bb.row_count,
        .build_bytes = bb.estimated_bytes,
        .build_parent_bytes = pair.build_bytes,
        .probe_seg = pb.segment_ids.empty() ? kInvalidSeg : pb.segment_ids[0],
        .probe_rows = pb.row_count,
        .probe_bytes = pb.estimated_bytes,
        .depth = next_depth,
        .bit_offset = pair.bit_offset + fbits,
    });
  }
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::Open(PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  if (jc.spilled && ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoCtx);
  }
  if (opened_) {
    return Status::kSuccess;
  }
  probe_eof_ = false;
  AdoptConsumerGuard(ctx, jc.resident_guard, consumer_guard_);
  if (IsEmptyInnerBuild(jc)) {
    jc.probe_opened = false;
    probe_eof_ = true;
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    return Status::kSuccess;
  }
  jc.probe_opened = true;
  if (jc.spilled) {
    EnsureCache(ctx, grant_cache_);
  }
  if (jc.semi_intake_completed && jc.reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(jc.reduced_probe_store->ResetCursor());
  } else {
    if (probe_stream_opened_ ||
        (jc.semi_intake_completed && jc.semi_probe_rescan)) {
      if (probe_source_ == nullptr || !probe_source_->CanReset()) {
        return StatusError(
            Sc::kRuntimeError,
            probe_stream_opened_
                ? "cannot retry hash probe open: probe source is not resettable"
                : "semi-reduction rescan probe source is not resettable");
      }
      RETURN_IF_FAIL(probe_source_->Reset(ctx));
    }
    if (probe_source_) {
      probe_stream_opened_ = true;
      RETURN_IF_FAIL(probe_source_->Open(ctx));
    }
    for (const auto& op : probe_ops_) {
      RETURN_IF_FAIL(op->Open(ctx));
    }
  }
  if (jc.spilled) {
    RETURN_IF_FAIL(jc.hybrid_p0_resident ? OpenHybridGraceProbe(ctx)
                                         : PrepareGracePartitions(ctx));
  } else if (IsNullAntiEmpty(jc)) {
    probe_eof_ = true;
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
  } else {
    EnableFilteredProbe();
  }
  opened_ = true;
  return Status::kSuccess;
}

bool OocAdaptiveHashProbeSource::SupportsParallelPull() const noexcept {
  if (join_ctx_ == nullptr || !join_ctx_->finalized || join_ctx_->spilled ||
      join_ctx_->semi_intake_completed || probe_source_ == nullptr ||
      !probe_source_->SupportsParallelPull()) {
    return false;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  if ((spec.residual_predicate &&
       relational_detail::ContainsQuery(spec.residual_predicate)) ||
      !std::ranges::all_of(probe_ops_, [](const auto& op) {
        return op != nullptr && op->IsParallelSafe();
      })) {
    return false;
  }
  // Keep serial when a VARCHAR probe key could still trigger CI rebuild.
  return join_ctx_->key_mode != KeyMode::kBytes ||
         join_ctx_->build_rows.empty() ||
         !HasUnpromotedVarcharProbeKey(spec, join_ctx_->build_key_ci);
}

std::optional<size_t> OocAdaptiveHashProbeSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  if (!SupportsParallelPull()) {
    // Spilled Grace/Hybrid probes are serial and dynamically reserve grant
    // memory per partition slice; keep downstream blocking sinks serial when
    // a bounded grant is active so sibling worker caches cannot starve slice
    // allocation.
    if (join_ctx_ != nullptr && join_ctx_->spilled && ctx != nullptr &&
        ctx->grant.GrantedBytes() > 0 &&
        ctx->grant.GrantedBytes() < (size_t{4} << 20)) {
      return size_t{1};
    }
    return std::nullopt;
  }
  return probe_source_ != nullptr ? probe_source_->MaxParallelWorkers(ctx)
                                  : std::nullopt;
}

Status OocAdaptiveHashProbeSource::OpenParallel(PipelineContext* ctx,
                                                size_t worker_count) {
  if (!SupportsParallelPull()) {
    return Open(ctx);
  }
  auto& jc = *join_ctx_;
  AdoptConsumerGuard(ctx, jc.resident_guard, consumer_guard_);
  const size_t nworkers = std::max<size_t>(1, worker_count);
  parallel_workers_.clear();
  parallel_workers_.reserve(nworkers);
  for (size_t w = 0; w < nworkers; ++w) {
    parallel_workers_.push_back(std::make_unique<ParallelProbeWorkerState>());
  }
  parallel_drain_unmatched_ =
      KeepBuildUnmatched(jc.spec) && jc.BuildRowCount() > 0;
  parallel_remaining_probe_workers_.store(nworkers, std::memory_order_relaxed);
  unmatched_build_idx_ = 0;
  if (parallel_drain_unmatched_) {
    jc.build_matched.assign(jc.BuildRowCount(), 0);
  }
  const bool empty_inner = IsEmptyInnerBuild(jc);
  if (empty_inner || IsNullAntiEmpty(jc)) {
    if (empty_inner) {
      jc.probe_opened = false;
    }
    for (auto& pw : parallel_workers_) {
      pw->probe_eof = true;
    }
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    return Status::kSuccess;
  }
  jc.probe_opened = true;
  RETURN_IF_FAIL(probe_source_->OpenParallel(ctx, nworkers));
  RETURN_IF_FAIL(OpenClonedOps(
      ctx, probe_ops_, nworkers,
      [&](size_t w) -> auto& { return parallel_workers_[w]->probe_ops; }));
  opened_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocAdaptiveHashProbeSource::NextBatchParallel(
    PipelineContext* ctx, size_t worker_id, DataChunk* out, size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= parallel_workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "hash probe worker_id out of range");
  }
  ParallelProbeWorkerState& pw = *parallel_workers_[worker_id];
  auto& jc = *join_ctx_;
  const Spec& spec = jc.spec;
  const auto& probe_cols = ProbeCols(spec);
  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (pw.draining_unmatched) {
      if (jc.build_rows.empty() && jc.build_chunk.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildChunk(
            ctx, spec, *jc.build_chunk, jc.build_matched, &unmatched_build_idx_,
            out, max_rows));
        if (unmatched_build_idx_ >= jc.build_chunk->Size()) {
          break;
        }
      } else if (jc.build_rows.empty() && jc.build_tuples.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildTuples(
            ctx, spec, *jc.build_tuples, jc.build_tuple_ptrs, jc.build_matched,
            &unmatched_build_idx_, out, max_rows));
        if (unmatched_build_idx_ >= jc.build_tuple_ptrs.size()) {
          break;
        }
      } else {
        RETURN_IF_FAIL(DrainUnmatchedBuildRows(
            ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
            &unmatched_build_idx_, out, max_rows));
        if (unmatched_build_idx_ >= jc.build_rows.size()) {
          break;
        }
      }
      continue;
    }
    for (size_t iter = 0; !pw.probe_state.active; ++iter) {
      if (iter > 0) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
      }
      while (pw.active_probe_row >= pw.active_probe_chunk.Size() &&
             !pw.probe_eof) {
        pw.active_probe_chunk.Reset();
        ASSIGN_OR_RETURN(bool, has,
                         probe_source_->NextBatchParallel(
                             ctx, worker_id, &pw.active_probe_chunk));
        if (!has) {
          pw.probe_eof = true;
          break;
        }
        RETURN_IF_FAIL(RunPassThroughOps(ctx, pw.probe_ops,
                                         pw.active_probe_chunk,
                                         pw.scratch_chunk, &pw.probe_eof));
        pw.active_probe_row = 0;
        pw.batch_chain_cursor = kNil;
      }
      if (pw.probe_eof && pw.active_probe_row >= pw.active_probe_chunk.Size()) {
        break;
      }
      if (CanProbeInt64Batch(jc, pw.active_probe_chunk, *out, probe_cols,
                             /*allow_build_outer=*/true)) {
        ProbeInt64Batch(
            jc, pw.active_probe_chunk, probe_cols[0], max_rows, false,
            &pw.active_probe_row, &pw.batch_chain_cursor,
            &pw.probe_match_indices, &pw.build_match_indices, out,
            static_cast<JoinCtx*>(nullptr), false,
            parallel_drain_unmatched_ ? &jc.build_matched : nullptr);
        if (out->Size() >= max_rows) {
          break;
        }
        continue;
      }
      if (CanProbeTupleBatch(jc, pw.active_probe_chunk, *out)) {
        std::vector<const uint8_t*> bptrs;
        ProbeTupleBatch(
            jc, pw.active_probe_chunk, max_rows, &pw.active_probe_row,
            &pw.batch_chain_cursor, &pw.probe_match_indices, &bptrs, out,
            static_cast<JoinCtx*>(nullptr), false,
            parallel_drain_unmatched_ ? &jc.build_matched : nullptr);
        if (out->Size() >= max_rows) {
          break;
        }
        continue;
      }
      bool skipped = false;
      RETURN_IF_FAIL(PrepareProbeChunkRow(
          ctx, jc, probe_cols, pw.active_probe_chunk, &pw.active_probe_row,
          false, false, false, &pw.probe_state, &pw.key_scratch, jc, &skipped));
    }
    if (out->Size() >= max_rows) {
      break;
    }
    if (!pw.probe_state.active) {
      if (pw.probe_eof && pw.active_probe_row >= pw.active_probe_chunk.Size() &&
          !pw.probe_finished_signaled) {
        pw.probe_finished_signaled = true;
        if (parallel_drain_unmatched_ &&
            parallel_remaining_probe_workers_.fetch_sub(
                1, std::memory_order_acq_rel) == 1) {
          pw.draining_unmatched = true;
          continue;
        }
      }
      break;
    }
    RETURN_IF_FAIL(StepContextProbe(jc, parallel_drain_unmatched_,
                                    pw.probe_state, out, max_rows));
  }
  return !out->Empty();
}

StatusOr<bool> OocAdaptiveHashProbeSource::NextBatch(PipelineContext* ctx,
                                                     DataChunk* out,
                                                     size_t max_rows) {
  out->Reset();
  auto& jc = *join_ctx_;
  // Keep invalid-call guard ahead of empty-request fast path, like Open().
  if (jc.spilled && ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoCtx);
  }
  if (max_rows == 0) {
    return false;
  }
  if (!opened_) {
    RETURN_IF_FAIL(Open(ctx));
  }
  const Spec& spec = jc.spec;
  const auto& probe_cols = ProbeCols(spec);
  auto refill_probe_chunk = [&](bool reset_chain) -> Status {
    while (active_probe_row_ >= active_probe_chunk_.Size() && !probe_eof_) {
      RETURN_IF_FAIL(PullNextProbeChunk(ctx, &active_probe_chunk_));
      if (active_probe_chunk_.Empty()) {
        probe_eof_ = true;
        break;
      }
      active_probe_row_ = 0;
      if (reset_chain) {
        batch_chain_cursor_ = kNil;
      }
    }
    return Status::kSuccess;
  };

  if (jc.spilled) {
    while (out->Size() < max_rows) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      if (hybrid_state_ != nullptr) {
        if (hybrid_state_->draining_p0_unmatched) {
          RETURN_IF_FAIL(DrainUnmatchedBuildRows(
              ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
              &hybrid_state_->p0_unmatched_idx, out, max_rows));
          if (hybrid_state_->p0_unmatched_idx < jc.build_rows.size()) {
            break;
          }
          RETURN_IF_FAIL(FinishHybridGracePartitioning(ctx));
          if (!out->Empty()) {
            break;
          }
          continue;
        }
        for (size_t iter = 0; out->Size() < max_rows; ++iter) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          while (!active_probe_state_.active) {
            if (active_probe_row_ > 0) {
              RETURN_IF_FAIL(PollCancel(ctx, active_probe_row_));
            }
            RETURN_IF_FAIL(refill_probe_chunk(false));
            if (probe_eof_ && active_probe_row_ >= active_probe_chunk_.Size()) {
              break;
            }
            Row prow = active_probe_chunk_.RowAt(active_probe_row_);
            const RowPosition ppos =
                active_probe_chunk_.PositionAt(active_probe_row_++);
            bool went_p0 = false;
            RETURN_IF_FAIL(RouteHybridProbeRow(
                ctx, jc, true, hybrid_state_->buckets, CachePtr(grant_cache_),
                std::move(prow), ppos, active_probe_state_, &key_scratch_,
                &went_p0));
            if (went_p0) {
              break;
            }
          }
          if (!active_probe_state_.active) {
            if (KeepBuildUnmatched(spec)) {
              hybrid_state_->draining_p0_unmatched = true;
              hybrid_state_->p0_unmatched_idx = 0;
            } else {
              RETURN_IF_FAIL(FinishHybridGracePartitioning(ctx));
            }
            break;
          }
          RETURN_IF_FAIL(
              StepContextProbe(jc, true, active_probe_state_, out, max_rows));
        }
        if (!out->Empty()) {
          break;
        }
        continue;
      }
      if (active_pair_cursor_ != nullptr) {
        RETURN_IF_FAIL(active_pair_cursor_->NextBatch(out, max_rows));
        if (active_pair_cursor_->finished) {
          active_pair_cursor_.reset();
        }
        if (!out->Empty()) {
          break;
        }
        continue;
      }
      if (pending_pairs_.empty()) {
        break;
      }
      RETURN_IF_FAIL(OpenNextPartitionPair(ctx, pending_pairs_.back()));
    }
    if (out->Empty()) {
      CleanupGracePairs();
      grant_cache_.reset();
      consumer_guard_.reset();
      join_ctx_->ReleaseResidentMemory();
      return false;
    }
    return true;
  }

  // In-memory build streaming probe path.
  const bool check_rf = CanCheckRf(jc, probe_cols);
  while (out->Size() < max_rows) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (drain_unmatched_build_) {
      if (jc.build_rows.empty() && jc.build_chunk.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildChunk(
            ctx, spec, *jc.build_chunk, jc.build_matched, &unmatched_build_idx_,
            out, max_rows));
        if (unmatched_build_idx_ >= jc.build_chunk->Size()) {
          break;
        }
      } else if (jc.build_rows.empty() && jc.build_tuples.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildTuples(
            ctx, spec, *jc.build_tuples, jc.build_tuple_ptrs, jc.build_matched,
            &unmatched_build_idx_, out, max_rows));
        if (unmatched_build_idx_ >= jc.build_tuple_ptrs.size()) {
          break;
        }
      } else {
        RETURN_IF_FAIL(DrainUnmatchedBuildRows(
            ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
            &unmatched_build_idx_, out, max_rows));
        if (unmatched_build_idx_ >= jc.build_rows.size()) {
          break;
        }
      }
      continue;
    }
    for (size_t iter = 0; !active_probe_state_.active; ++iter) {
      if (iter > 0) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
      }
      RETURN_IF_FAIL(refill_probe_chunk(true));
      if (probe_eof_ && active_probe_row_ >= active_probe_chunk_.Size()) {
        if (KeepBuildUnmatched(spec)) {
          drain_unmatched_build_ = true;
          unmatched_build_idx_ = 0;
        }
        break;
      }
      if (filtered_probe_active_) {
        size_t row = 0;
        size_t accepted = 0;
        size_t head = kNil;
        if (join_ctx_->key_mode == KeyMode::kBytes) {
          const auto& pred = *filtered_probe_predicate_;
          const int64_t* filter_vals =
              active_probe_chunk_.ColumnAt(pred.column).IntegerData().data();
          const ColumnVector& key_col = active_probe_chunk_.ColumnAt(pred.key);
          const auto& key_strs = key_col.StringSlices();
          const bool force_ci = !join_ctx_->build_key_ci.empty() &&
                                join_ctx_->build_key_ci[0] != 0U;
          const bool key_has_nulls = !key_col.NullBitmap().empty();
          for (size_t r = active_probe_row_; r < active_probe_chunk_.Size();
               ++r) {
            RETURN_IF_FAIL(PollCancel(ctx, r - active_probe_row_));
            if (!EvalSimpleIntCompare(filter_vals[r], pred.operation,
                                      pred.constant)) {
              continue;
            }
            ++accepted;
            if (key_has_nulls && key_col.IsNull(r)) {
              continue;
            }
            key_scratch_.clear();
            AppendJoinComparableVarCharBytes(key_strs[r].View(), &key_scratch_,
                                             force_ci);
            const size_t found = join_ctx_->hash_index.Find(
                HashBytesKey(key_scratch_), 0, key_scratch_);
            if (found != kNil) {
              row = r;
              head = found;
              break;
            }
          }
        } else {
          head = filtered_probe_.Next(&row, &accepted);
        }
        join_ctx_->actual_probe_rows += accepted;
        if (filtered_probe_exact_runtime_filter_) {
          join_ctx_->dynamic_filter_probe_rows += accepted;
          join_ctx_->dynamic_filter_rejected +=
              accepted - static_cast<size_t>(head != kNil);
        }
        if (head == kNil) {
          active_probe_row_ = active_probe_chunk_.Size();
          continue;
        }
        active_probe_row_ = row + 1;
        std::vector<Value> values;
        values.reserve(filtered_probe_output_slots_.size());
        for (slot_t slot : filtered_probe_output_slots_) {
          values.push_back(active_probe_chunk_.ColumnAt(slot).ValueAt(row));
        }
        active_probe_state_.row = Row(std::move(values));
        active_probe_state_.pos = active_probe_chunk_.PositionAt(row);
        active_probe_state_.active = true;
        active_probe_state_.matched_any = false;
        active_probe_state_.has_non_safe_null = false;
        active_probe_state_.next_entry = head;
        continue;
      }
      if (CanProbeInt64Batch(jc, active_probe_chunk_, *out, probe_cols,
                             /*allow_build_outer=*/true)) {
        ProbeInt64Batch(jc, active_probe_chunk_, probe_cols[0], max_rows,
                        check_rf, &active_probe_row_, &batch_chain_cursor_,
                        &probe_match_indices_, &build_match_indices_, out, &jc,
                        false,
                        KeepBuildUnmatched(spec) ? &jc.build_matched : nullptr);
        if (out->Size() >= max_rows) {
          break;
        }
        continue;
      }
      if (CanProbeTupleBatch(jc, active_probe_chunk_, *out)) {
        std::vector<const uint8_t*> bptrs;
        ProbeTupleBatch(jc, active_probe_chunk_, max_rows, &active_probe_row_,
                        &batch_chain_cursor_, &probe_match_indices_, &bptrs,
                        out, &jc, false,
                        KeepBuildUnmatched(spec) ? &jc.build_matched : nullptr);
        if (out->Size() >= max_rows) {
          break;
        }
        continue;
      }
      bool skipped = false;
      RETURN_IF_FAIL(PrepareProbeChunkRow(
          ctx, jc, probe_cols, active_probe_chunk_, &active_probe_row_,
          check_rf, true, true, &active_probe_state_, &key_scratch_, jc,
          &skipped));
      if (skipped) {
        continue;
      }
    }
    if (drain_unmatched_build_) {
      continue;
    }
    if (!active_probe_state_.active) {
      break;
    }
    const size_t before_out = out->Size();
    RETURN_IF_FAIL(
        StepContextProbe(jc, true, active_probe_state_, out, max_rows));
    jc.join_matches += (out->Size() - before_out);
  }
  if (out->Empty()) {
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
    return false;
  }
  return true;
}

void OocAdaptiveHashProbeSource::RenderTree(std::ostream& out, int indent,
                                            bool is_dump) const {
  const OocHashJoinSpec& spec = join_ctx_->spec;
  RenderHashJoinNode(out, indent, is_dump, *join_ctx_, /*full_details=*/true,
                     direct_probe_batches_, compact_probe_batches_);
  auto render_build = [&]() {
    RenderStreamTree(out, indent + 2, is_dump, join_ctx_->build_ops_explain,
                     join_ctx_->build_source_weak,
                     join_ctx_->build_explain_snapshot, nullptr);
  };
  auto render_probe = [&]() {
    if (join_ctx_->semi_intake_completed ||
        (spec.semi_reduction && IsExistenceJoin(spec.kind))) {
      RenderStreamTree(out, indent + 2, is_dump, join_ctx_->probe_ops_explain,
                       join_ctx_->probe_source_weak,
                       join_ctx_->probe_explain_snapshot, nullptr);
    } else {
      RenderStreamTreeDirect(out, indent + 2, is_dump, probe_ops_, {}, {},
                             probe_source_);
    }
  };
  if (spec.build_left) {
    render_build();
    render_probe();
  } else {
    render_probe();
    render_build();
  }
}

void OocAdaptiveHashProbeSource::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocAdaptiveHashProbeSource::DumpExplain(std::ostream& out,
                                             int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

// --- OocFusedHashProbeAggSink ---

struct OocFusedHashProbeAggSink::SpilledGraceState {
  GraceBucketSet buckets;
};

OocFusedHashProbeAggSink::OocFusedHashProbeAggSink(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::vector<std::shared_ptr<PipelineOperator>> post_join_ops,
    std::shared_ptr<OocGroupAggSink> agg_sink, std::string label)
    : join_ctx_(std::move(join_ctx)),
      post_join_ops_(std::move(post_join_ops)),
      agg_sink_(std::move(agg_sink)),
      label_(std::move(label)) {}

OocFusedHashProbeAggSink::~OocFusedHashProbeAggSink() {
  spilled_state_.reset();
  workers_.clear();
  ReleaseChainCounts();
  ResetCache(grant_cache_);
  consumer_guard_.reset();
  if (join_ctx_ != nullptr) {
    join_ctx_->ReleaseResidentMemory();
  }
}

bool OocFusedHashProbeAggSink::SupportsParallelConsume() const noexcept {
  if (join_ctx_ == nullptr || agg_sink_ == nullptr || join_ctx_->spilled ||
      !agg_sink_->SupportsParallelConsume() ||
      (join_ctx_->spec.residual_predicate &&
       relational_detail::ContainsQuery(join_ctx_->spec.residual_predicate))) {
    return false;
  }
  return std::ranges::all_of(post_join_ops_, [](const auto& op) {
    return op != nullptr && op->IsParallelSafe();
  });
}

Status OocFusedHashProbeAggSink::Init(PipelineContext* ctx,
                                      size_t worker_count) {
  if (join_ctx_ == nullptr || agg_sink_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "fused hash probe agg sink missing join or agg state");
  }
  auto& jc = *join_ctx_;
  if (jc.spilled && ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoFusedCtx);
  }
  const Spec& spec = jc.spec;
  spilled_build_ = jc.spilled;
  hybrid_p0_active_ = spilled_build_ && jc.hybrid_p0_resident;
  worker_count_ = spilled_build_ ? 1 : std::max<size_t>(1, worker_count);
  // OOC-09: skip `ci_index_mu_` when no VARCHAR probe key can promote CI.
  const bool unpromoted = HasUnpromotedVarcharProbeKey(
      spec, jc.build_key_ci, &has_possible_varchar_probe_key_);
  all_varchar_keys_ci_.store(!unpromoted, std::memory_order_release);
  AdoptConsumerGuard(ctx, jc.resident_guard, consumer_guard_);

  skip_empty_build_ =
      !spilled_build_ && jc.finalized && jc.build_total_rows == 0 &&
      (spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi);
  if (skip_empty_build_) {
    RETURN_IF_FAIL(agg_sink_->Init(ctx, worker_count_));
    jc.probe_opened = false;
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
    return Status::kSuccess;
  }

  probe_only_scalar_fast_path_ = false;
  fast_agg_specs_.clear();
  ReleaseChainCounts();
  if (ctx != nullptr && !grant_cache_.has_value()) {
    EnsureCache(ctx, grant_cache_);
  }
  if (!spilled_build_ && jc.finalized && post_join_ops_.empty() &&
      !spec.residual_predicate && !spec.build_left &&
      (spec.kind == JoinKind::kInner || spec.kind == JoinKind::kLeftOuter) &&
      agg_sink_->GroupKeys().empty() && !agg_sink_->HavingPredicate() &&
      !agg_sink_->InputFilter() && !agg_sink_->OutputLimit().has_value() &&
      !agg_sink_->Aggregates().empty()) {
    const Schema& agg_in = agg_sink_->InputSchema();
    const size_t left_cols_count = spec.left_schema.ColumnCount();
    bool all_fast = true;
    std::vector<FastScalarAggSpec> specs;
    specs.reserve(agg_sink_->Aggregates().size());
    for (const AggregateExpression* ae : agg_sink_->Aggregates()) {
      if (ae == nullptr || ae->Distinct() || ae->HasWhereFilter() ||
          ae->NeedsGroupContext() || ae->HasInnerGroupBy() ||
          !ae->InnerOrderBy().empty()) {
        all_fast = false;
        break;
      }
      if (ae->GetType() == AggregationType::kCount &&
          (ae->Child() == nullptr ||
           (ae->Child()->Type() == TypeTag::kColumnValue &&
            ae->Child()->AsColumnValue().GetColumnName().name == "*"))) {
        specs.push_back({FastScalarAggSpec::Kind::kCountStar, 0});
        continue;
      }
      const int off =
          (ae->Child() != nullptr &&
           ae->Child()->Type() == TypeTag::kColumnValue)
              ? agg_in.Offset(ae->Child()->AsColumnValue().GetColumnName())
              : -1;
      if (off < 0 || std::cmp_greater_equal(off, left_cols_count) ||
          std::cmp_greater(off, std::numeric_limits<slot_t>::max())) {
        all_fast = false;
        break;
      }
      const auto slot = static_cast<slot_t>(off);
      if (ae->GetType() == AggregationType::kCount) {
        specs.push_back({FastScalarAggSpec::Kind::kCountCol, slot});
      } else if (ae->GetType() == AggregationType::kSum &&
                 spec.left_schema.GetColumn(slot).Type() == ValueType::kInt64 &&
                 !spec.left_schema.GetColumn(slot).IsUnsigned()) {
        specs.push_back({FastScalarAggSpec::Kind::kSumInt64, slot});
      } else {
        all_fast = false;
        break;
      }
    }
    if (all_fast) {
      std::string init_scratch;
      if (RebuildChainCounts(ctx, &init_scratch)) {
        probe_only_scalar_fast_path_ = true;
        fast_agg_specs_ = std::move(specs);
      }
    }
  }

  if (!probe_only_scalar_fast_path_) {
    RETURN_IF_FAIL(agg_sink_->Init(ctx, worker_count_));
  }
  workers_.clear();
  workers_.resize(worker_count_);
  if (probe_only_scalar_fast_path_) {
    for (WorkerState& ws : workers_) {
      ws.fast_aggs.assign(fast_agg_specs_.size(), FastScalarAggState{});
    }
  }
  RETURN_IF_FAIL(
      OpenClonedOps(ctx, post_join_ops_, worker_count_,
                    [&](size_t w) -> auto& { return workers_[w].post_ops; }));
  jc.probe_opened = true;
  if (spilled_build_) {
    const size_t op_budget = ctx->OperatorBudgetBytes();
    EnsureCache(ctx, grant_cache_);
    const size_t fanout = jc.build_buckets.size();
    spilled_state_ = std::make_unique<SpilledGraceState>();
    if (fanout > 0) {
      spilled_state_->buckets.Init(&ctx->spill_store, fanout,
                                   SerialWriterBuf(jc, op_budget, fanout),
                                   op_budget, hybrid_p0_active_ ? 1 : 0);
    }
  }
  return Status::kSuccess;
}

void OocFusedHashProbeAggSink::ReleaseChainCounts() noexcept {
  FreeContainer(chain_len_by_head_row_);
  if (chain_len_bytes_ > 0 && grant_cache_.has_value()) {
    grant_cache_->Release(chain_len_bytes_);
  }
  chain_len_bytes_ = 0;
}

bool OocFusedHashProbeAggSink::RebuildChainCounts(PipelineContext* ctx,
                                                  std::string* key_scratch) {
  ReleaseChainCounts();
  EnsureBuildRowsMaterialized(*join_ctx_);
  const size_t n = join_ctx_->build_rows.size();
  if (n == 0) {
    return true;
  }
  const size_t bytes = n * sizeof(uint32_t);
  const size_t budget = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
  if ((budget > 0 && bytes > budget) ||
      (grant_cache_.has_value() && !grant_cache_->Reserve(bytes))) {
    return false;
  }
  chain_len_bytes_ = bytes;
  if (!RunAllocSafeWithRollback(
           [&]() { chain_len_by_head_row_.assign(n, 0); },
           [&]() { ReleaseChainCounts(); },
           "fused hash probe chain counts allocation failed",
           StatusCode::kMemoryLimitExceeded,
           "fused hash probe chain counts buffer is too large")
           .ok()) {
    return false;
  }
  const auto& build_cols = BuildCols(join_ctx_->spec);
  const auto* ns = NullSafePtr(join_ctx_->spec, join_ctx_->any_null_safe);
  for (size_t idx = 0; idx < n; ++idx) {
    const ExtractedJoinKey bk = ExtractJoinKey(
        join_ctx_->build_rows[idx], build_cols, join_ctx_->key_mode,
        join_ctx_->int_key_type, key_scratch, ns, join_ctx_->any_null_safe,
        &join_ctx_->build_key_ci);
    if (!bk.valid) {
      continue;
    }
    const size_t head =
        join_ctx_->hash_index.Find(bk.hash, bk.int_key, *key_scratch);
    if (head != kNil) {
      uint32_t& cnt =
          chain_len_by_head_row_[join_ctx_->hash_index.RowIndex(head)];
      if (cnt == std::numeric_limits<uint32_t>::max()) {
        ReleaseChainCounts();
        return false;
      }
      ++cnt;
    }
  }
  return true;
}

Status OocFusedHashProbeAggSink::ConsumeFastScalar(PipelineContext* ctx,
                                                   WorkerState* w,
                                                   const DataChunk& input) {
  auto& jc = *join_ctx_;
  const Spec& spec = jc.spec;
  const Slots& probe_cols = spec.left_cols;
  const auto* ns = NullSafePtr(spec, jc.any_null_safe);
  const bool is_left_outer = (spec.kind == JoinKind::kLeftOuter);
  const bool check_rf = CanCheckRf(jc, probe_cols);
  const bool single_col_direct = probe_cols.size() == 1 &&
                                 !join_ctx_->any_null_safe &&
                                 probe_cols[0] < input.ColumnCount();
  const ColumnVector* key_col =
      single_col_direct ? &input.ColumnAt(probe_cols[0]) : nullptr;
  const bool direct_varchar =
      single_col_direct && jc.key_mode == KeyMode::kBytes &&
      IsDirectStrCol(*key_col, input.Size()) && !key_col->HasMixedCollation();
  const bool direct_varchar_ci =
      direct_varchar &&
      ((!jc.build_key_ci.empty() && jc.build_key_ci[0] != 0U) ||
       key_col->ColumnCollation() == Collation::kCaseInsensitive);
  const bool direct_int =
      single_col_direct && jc.key_mode == KeyMode::kInt64 &&
      IsDirectIntCol(*key_col, jc.int_key_type, input.Size());
  for (size_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, w->actual_probe_rows));
    if (!CheckProbeRuntimeFilter(jc, check_rf, input, probe_cols, r, *w)) {
      continue;
    }
    size_t head = kNil;
    bool pk_valid = false, pk_null = false;
    if (jc.BuildRowCount() > 0) {
      if (direct_varchar || direct_int) {
        if (key_col->IsNull(r)) {
          pk_null = true;
        } else if (direct_varchar) {
          w->key_scratch.clear();
          AppendJoinComparableVarCharBytes(key_col->StringData()[r],
                                           &w->key_scratch, direct_varchar_ci);
          pk_valid = true;
          head = jc.hash_index.Find(HashBytesKey(w->key_scratch), 0,
                                    w->key_scratch);
        } else {
          const int64_t kv = key_col->IntegerData()[r];
          pk_valid = true;
          head = jc.hash_index.Find(HashInt64Key(kv), kv, w->key_scratch);
        }
      } else {
        const ExtractedJoinKey pk = ExtractJoinKey(
            input.RowAt(r), probe_cols, jc.key_mode, jc.int_key_type,
            &w->key_scratch, ns, jc.any_null_safe, &jc.build_key_ci);
        pk_valid = pk.valid;
        pk_null = pk.has_non_safe_null;
        if (pk.valid) {
          head = jc.hash_index.Find(pk.hash, pk.int_key, w->key_scratch);
        }
      }
    }
    NoteSmallBuildMiss(jc, head, pk_valid, pk_null, *w);
    const uint64_t mult =
        head != kNil
            ? chain_len_by_head_row_[join_ctx_->hash_index.RowIndex(head)]
            : (is_left_outer ? 1ULL : 0ULL);
    if (mult == 0) {
      continue;
    }
    w->join_matches += static_cast<size_t>(mult);
    for (size_t a = 0; a < fast_agg_specs_.size(); ++a) {
      const FastScalarAggSpec& aspec = fast_agg_specs_[a];
      FastScalarAggState& st = w->fast_aggs[a];
      if (aspec.kind == FastScalarAggSpec::Kind::kCountStar) {
        st.count += mult;
        continue;
      }
      if (aspec.probe_col >= input.ColumnCount()) {
        continue;
      }
      const ColumnVector& col = input.ColumnAt(aspec.probe_col);
      if ((col.Type() == ValueType::kNull && !col.IsHeterogeneous()) ||
          col.IsNull(r)) {
        continue;
      }
      if (aspec.kind == FastScalarAggSpec::Kind::kCountCol) {
        st.count += mult;
        continue;
      }
      int64_t val = 0;
      if (IsDirectIntCol(col, Vt::kInt64, r + 1)) {
        val = col.IntegerData()[r];
      } else {
        const Value v = col.ValueAt(r);
        if (v.IsNull()) {
          continue;
        }
        if (v.type != ValueType::kInt64 || v.IsUnsigned()) {
          return StatusError(StatusCode::kRuntimeError,
                             "unexpected non-INT64 value in fast scalar SUM");
        }
        val = v.value.int_value;
      }
      int64_t prod = 0;
      if (mult > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
              ? (val != 0)
              : (__builtin_mul_overflow(static_cast<int64_t>(mult), val,
                                        &prod) ||
                 __builtin_add_overflow(st.int_sum, prod, &st.int_sum))) {
        return StatusError(StatusCode::kIsInfinity, "integer overflow in SUM");
      }
      st.count += mult;
    }
  }
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::FlushJoinedChunk(PipelineContext* ctx,
                                                  size_t worker_id,
                                                  WorkerState* w) {
  if (w->joined_scratch.Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(RunPassThroughOps(ctx, w->post_ops, w->joined_scratch,
                                   w->post_scratch, nullptr, true));
  if (!w->joined_scratch.Empty()) {
    RETURN_IF_FAIL(agg_sink_->Consume(ctx, worker_id, w->joined_scratch));
  }
  w->joined_scratch.Reset();
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::ConsumeInMemory(PipelineContext* ctx,
                                                 size_t worker_id,
                                                 const DataChunk& input) {
  if (skip_empty_build_ || input.Empty()) {
    return Status::kSuccess;
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "fused hash probe agg worker_id out of range");
  }
  WorkerState* w = &workers_[worker_id];
  auto& jc = *join_ctx_;
  const Spec& spec = jc.spec;
  const auto& probe_cols = ProbeCols(spec);
  const bool may_promote =
      jc.key_mode == KeyMode::kBytes && !jc.build_rows.empty() &&
      has_possible_varchar_probe_key_ &&
      !all_varchar_keys_ci_.load(std::memory_order_acquire);
  const bool need_lock = worker_count_ > 1 && may_promote;
  std::shared_lock<std::shared_mutex> rlock(ci_index_mu_, std::defer_lock);
  if (need_lock) {
    rlock.lock();
  }
  if (may_promote) {
    auto has_unpromoted_ci = [&](bool mutate) {
      bool found = false;
      for (size_t i = 0; i < probe_cols.size() && (mutate || !found); ++i) {
        const slot_t c = probe_cols[i];
        if (i < join_ctx_->build_key_ci.size() &&
            join_ctx_->build_key_ci[i] == 0U && c < input.ColumnCount() &&
            ColHasCiValue(input.ColumnAt(c), input.Size())) {
          if (mutate) {
            join_ctx_->build_key_ci[i] = 1;
          }
          found = true;
        }
      }
      return found;
    };
    if (has_unpromoted_ci(false)) {
      if (need_lock) {
        rlock.unlock();
      }
      std::unique_lock<std::shared_mutex> wlock(ci_index_mu_, std::defer_lock);
      if (need_lock) {
        wlock.lock();
      }
      if (has_unpromoted_ci(true)) {
        RETURN_IF_FAIL(
            BuildHashIndexFromRows(ctx, SideOf(jc), &w->key_scratch));
        if (probe_only_scalar_fast_path_) {
          if (!RebuildChainCounts(ctx, &w->key_scratch)) {
            return StatusError(Sc::kMemoryLimitExceeded,
                               "fused hash probe chain counts grant exhausted");
          }
          RETURN_IF_FAIL(CheckOocCancel(ctx));
        }
        if (!HasUnpromotedVarcharProbeKey(spec, jc.build_key_ci)) {
          all_varchar_keys_ci_.store(true, std::memory_order_release);
        }
      }
      if (need_lock) {
        wlock.unlock();
        rlock.lock();
      }
    }
  }
  if (probe_only_scalar_fast_path_) {
    return ConsumeFastScalar(ctx, w, input);
  }
  const bool check_rf = CanCheckRf(jc, probe_cols);
  if (CanProbeInt64Batch(jc, input, w->joined_scratch, probe_cols)) {
    size_t row_cursor = 0, chain_cursor = kNil;
    while (row_cursor < input.Size()) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      ProbeInt64Batch(jc, input, probe_cols[0], kDefaultVectorSize, check_rf,
                      &row_cursor, &chain_cursor, &w->probe_match_indices,
                      &w->build_match_indices, &w->joined_scratch, w,
                      /*count_matches=*/true, /*build_matched=*/nullptr,
                      /*update_zone_maps=*/false);
      if (w->joined_scratch.Size() >= kDefaultVectorSize) {
        RETURN_IF_FAIL(FlushJoinedChunk(ctx, worker_id, w));
      }
    }
    return FlushJoinedChunk(ctx, worker_id, w);
  }
  if (CanProbeTupleBatch(jc, input, w->joined_scratch)) {
    size_t row_cursor = 0, chain_cursor = kNil;
    std::vector<const uint8_t*> bptrs;
    while (row_cursor < input.Size()) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      ProbeTupleBatch(
          jc, input, kDefaultVectorSize, &row_cursor, &chain_cursor,
          &w->probe_match_indices, &bptrs, &w->joined_scratch, w,
          /*count_matches=*/true,
          KeepBuildUnmatched(jc.spec) ? &jc.build_matched : nullptr);
      if (w->joined_scratch.Size() >= kDefaultVectorSize) {
        RETURN_IF_FAIL(FlushJoinedChunk(ctx, worker_id, w));
      }
    }
    return FlushJoinedChunk(ctx, worker_id, w);
  }
  for (size_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, w->actual_probe_rows));
    size_t row_idx = r;
    bool skipped = false;
    RETURN_IF_FAIL(PrepareProbeChunkRow(ctx, jc, probe_cols, input, &row_idx,
                                        check_rf, false, true, &w->probe_state,
                                        &w->key_scratch, *w, &skipped));
    if (skipped) {
      continue;
    }
    RETURN_IF_FAIL(FlushActiveProbe(jc, w, false, &w->join_matches, [&]() {
      return FlushJoinedChunk(ctx, worker_id, w);
    }));
  }
  return FlushJoinedChunk(ctx, worker_id, w);
}

Status OocFusedHashProbeAggSink::ConsumeSpilled(PipelineContext* ctx,
                                                const DataChunk& input) {
  if (input.Empty() || spilled_state_ == nullptr ||
      spilled_state_->buckets.writers.empty()) {
    return Status::kSuccess;
  }
  auto& jc = *join_ctx_;
  BatchCache* cache = CachePtr(grant_cache_);
  WorkerState* w = workers_.data();
  for (size_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, r));
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    bool went_p0 = false;
    RETURN_IF_FAIL(RouteHybridProbeRow(
        ctx, jc, hybrid_p0_active_, spilled_state_->buckets, cache,
        std::move(row), pos, w->probe_state, &w->key_scratch, &went_p0));
    if (went_p0) {
      RETURN_IF_FAIL(FlushActiveProbe(
          jc, w, true, nullptr, [&]() { return FlushJoinedChunk(ctx, 0, w); }));
    }
  }
  return hybrid_p0_active_ ? FlushJoinedChunk(ctx, 0, w) : Status::kSuccess;
}

Status OocFusedHashProbeAggSink::Consume(PipelineContext* ctx, size_t worker_id,
                                         const DataChunk& input) {
  return spilled_build_ ? ConsumeSpilled(ctx, input)
                        : ConsumeInMemory(ctx, worker_id, input);
}

Status OocFusedHashProbeAggSink::Combine(PipelineContext* ctx) {
  if (!spilled_build_ && !probe_only_scalar_fast_path_ &&
      agg_sink_ != nullptr) {
    return agg_sink_->Combine(ctx);
  }
  return Status::kSuccess;
}

Status OocFusedHashProbeAggSink::OnSpillRequested(PipelineContext* ctx) {
  if (spilled_build_ && spilled_state_ != nullptr) {
    BatchCache* cache = CachePtr(grant_cache_);
    RETURN_IF_FAIL(spilled_state_->buckets.Ref().FlushAll(
        cache, hybrid_p0_active_ ? 1 : 0));
    FlushUnusedCache(cache);
  }
  return agg_sink_ != nullptr ? agg_sink_->OnSpillRequested(ctx)
                              : Status::kSuccess;
}

Status OocFusedHashProbeAggSink::OnSpillRequested(PipelineContext* ctx,
                                                  size_t worker_id) {
  if (spilled_build_) {
    return OnSpillRequested(ctx);
  }
  return agg_sink_ != nullptr ? agg_sink_->OnSpillRequested(ctx, worker_id)
                              : Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocFusedHashProbeAggSink::Finalize(
    PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  if (spilled_build_) {
    if (ctx == nullptr) {
      return StatusError(Sc::kInvalidArgument, kErrNoFusedCtx);
    }
    const Spec& spec = jc.spec;
    WorkerState* w = workers_.data();
    if (hybrid_p0_active_) {
      if (KeepBuildUnmatched(spec)) {
        size_t bi = 0;
        while (bi < jc.build_rows.size()) {
          RETURN_IF_FAIL(DrainUnmatchedBuildRows(
              ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
              &bi, &w->joined_scratch, kDefaultVectorSize));
          if (w->joined_scratch.Size() >= kDefaultVectorSize) {
            RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
          }
        }
      }
      RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
      join_ctx_->ReleaseResidentMemory();
      hybrid_p0_active_ = false;
    }
    std::vector<OocAdaptiveHashProbeSource::PendingJoinPair> pairs;
    if (spilled_state_ != nullptr && !join_ctx_->build_buckets.empty()) {
      RETURN_IF_FAIL(FinishProbeBuckets(
          ctx, *join_ctx_, spilled_state_->buckets.Ref(),
          CachePtr(grant_cache_), 0, /*keep_build_only=*/false, &pairs));
    }
    spilled_state_.reset();
    ReleaseCache(CachePtr(grant_cache_));
    OocAdaptiveHashProbeSource grace_probe(join_ctx_, nullptr, {},
                                           label_ + "GraceProbe");
    grace_probe.opened_ = true;
    grace_probe.pending_pairs_ = std::move(pairs);
    grace_probe.consumer_guard_ = std::exchange(consumer_guard_, std::nullopt);
    grace_probe.grant_cache_ = std::exchange(grant_cache_, std::nullopt);
    while (true) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      w->joined_scratch.Reset();
      ASSIGN_OR_RETURN(
          bool, has,
          grace_probe.NextBatch(ctx, &w->joined_scratch, kDefaultVectorSize));
      if (!has) {
        break;
      }
      RETURN_IF_FAIL(FlushJoinedChunk(ctx, 0, w));
      if (ctx->grant.SpillRequested()) {
        RETURN_IF_FAIL(agg_sink_->OnSpillRequested(ctx));
        (void)ctx->grant.ReleaseUnusedGrantForReclaim();
      }
    }
    workers_.clear();
    join_ctx_->ReleaseResidentMemory();
    return agg_sink_->Finalize(ctx);
  }

  for (const WorkerState& w : workers_) {
    join_ctx_->actual_probe_rows += w.actual_probe_rows;
    join_ctx_->join_matches += w.join_matches;
    join_ctx_->dynamic_filter_probe_rows += w.dynamic_filter_probe_rows;
    join_ctx_->dynamic_filter_rejected += w.dynamic_filter_rejected;
    join_ctx_->dynamic_filter_null_rejected += w.dynamic_filter_null_rejected;
  }
  auto cleanup = [&]() {
    workers_.clear();
    ReleaseChainCounts();
    ResetCache(grant_cache_);
    consumer_guard_.reset();
    join_ctx_->ReleaseResidentMemory();
  };
  if (probe_only_scalar_fast_path_) {
    std::vector<FastScalarAggState> merged(fast_agg_specs_.size());
    for (const WorkerState& w : workers_) {
      for (size_t a = 0; a < fast_agg_specs_.size(); ++a) {
        merged[a].count += w.fast_aggs[a].count;
        if (fast_agg_specs_[a].kind == FastScalarAggSpec::Kind::kSumInt64 &&
            __builtin_add_overflow(merged[a].int_sum, w.fast_aggs[a].int_sum,
                                   &merged[a].int_sum)) {
          return StatusError(Sc::kIsInfinity, "integer overflow in SUM");
        }
      }
    }
    std::vector<Value> row_vals;
    row_vals.reserve(fast_agg_specs_.size());
    for (size_t a = 0; a < fast_agg_specs_.size(); ++a) {
      const bool is_sum =
          fast_agg_specs_[a].kind == FastScalarAggSpec::Kind::kSumInt64;
      row_vals.emplace_back(
          is_sum ? (merged[a].count == 0 ? Value() : Value(merged[a].int_sum))
                 : Value(static_cast<int64_t>(merged[a].count)));
    }
    DataChunk out_chunk;
    out_chunk.Append(Row(std::move(row_vals)));
    cleanup();
    std::vector<DataChunk> chunks;
    chunks.push_back(std::move(out_chunk));
    return std::make_shared<ChunkVectorSource>(std::move(chunks), label_);
  }
  cleanup();
  return agg_sink_->Finalize(ctx);
}

void OocFusedHashProbeAggSink::RenderTree(std::ostream& out, int indent,
                                          bool is_dump) const {
  out << IndentPad(indent) << label_;
  if (is_dump) {
    out << " (dop=" << worker_count_
        << ", spilled_build=" << (spilled_build_ ? "true" : "false") << ")";
  }
  out << "\n";
  if (agg_sink_ != nullptr) {
    EmitExplainNode(*agg_sink_, out, indent + 2, is_dump);
  }
  for (size_t i = post_join_ops_.size(); i > 0; --i) {
    if (post_join_ops_[i - 1] != nullptr) {
      EmitExplainNode(*post_join_ops_[i - 1], out, indent + 2, is_dump);
    }
  }
  if (join_ctx_ != nullptr) {
    RenderHashJoinNode(out, indent + 2, is_dump, *join_ctx_,
                       /*full_details=*/false);
    RenderStreamTree(out, indent + 4, is_dump, join_ctx_->build_ops_explain,
                     join_ctx_->build_source_weak,
                     join_ctx_->build_explain_snapshot, nullptr);
  }
}

void OocFusedHashProbeAggSink::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocFusedHashProbeAggSink::DumpExplain(std::ostream& out,
                                           int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

}  // namespace tinylamb
