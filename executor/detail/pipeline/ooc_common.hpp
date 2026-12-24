/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_COMMON_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_OOC_COMMON_HPP

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <ostream>
#include <ranges>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/int128_conversion.hpp"
#include "common/query_grant.hpp"
#include "common/spill/spill_store.hpp"
#include "common/status_or.hpp"
#include "executor/detail/ooc/external_sorter.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "page/row_position.hpp"
#include "transaction/transaction.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"

namespace tinylamb {

// With at most INT64_MAX inputs, even a run of INT64_MIN fits in Int128.
inline Status CheckAggregateCount(int64_t count, uint32_t weight) {
  if (count > INT64_MAX - weight)
    return StatusError(StatusCode::kIsInfinity, "aggregate count overflow");
  return Status::kSuccess;
}

// Fixed 25-byte prefix written by AggregateAccumulator::SerializePartialState
// for SUM/AVG (`count`, `int_total`, `flags`), followed by an optional
// ExactF64Sum / NUMERIC tail.
struct PartialSumAvgHeader {
  static constexpr size_t kByteSize =
      sizeof(int64_t) + sizeof(platform::Int128) + sizeof(uint8_t);
  static constexpr uint8_t kFlagUint64 = 1U;
  static constexpr uint8_t kFlagDouble = 2U;
  static constexpr uint8_t kFlagInfiniteInput = 4U;
  static constexpr uint8_t kFlagNumeric = 8U;
  static constexpr uint8_t kFlagHasExact = 16U;
  static constexpr uint8_t kFlagWideNumeric = 32U;

  int64_t count{0};
  platform::Int128 int_total{0};
  uint8_t flags{0};
  std::string_view tail;
};

[[nodiscard]] inline bool TryDecodePartialSumAvgHeader(
    std::string_view sv, PartialSumAvgHeader* out) noexcept {
  if (sv.size() < PartialSumAvgHeader::kByteSize) {
    return false;
  }
  std::memcpy(&out->count, sv.data(), sizeof(out->count));
  std::memcpy(&out->int_total, sv.data() + sizeof(out->count),
              sizeof(out->int_total));
  out->flags =
      static_cast<uint8_t>(sv[sizeof(out->count) + sizeof(out->int_total)]);
  out->tail = sv.substr(PartialSumAvgHeader::kByteSize);
  return out->count >= 0 && out->flags < 64U;
}

[[nodiscard]] inline bool IsValidSignedInt64Partial(
    const PartialSumAvgHeader& hdr) noexcept {
  return hdr.flags == 0U && hdr.tail.empty() &&
         hdr.int_total >= platform::Int128{INT64_MIN} * hdr.count &&
         hdr.int_total <= platform::Int128{INT64_MAX} * hdr.count;
}

inline constexpr size_t kOocPeakReportStepBytes = size_t{64} << 10;

[[nodiscard]] inline Status CheckOocCancel(
    const PipelineContext* ctx) noexcept {
  if (ctx != nullptr) {
    return ctx->CheckCancelled();
  }
  return Transaction::CheckThreadStatementTimeout();
}

inline void ObserveOocPeakMemory(size_t current_bytes,
                                 size_t* last_reported) noexcept {
  if (current_bytes >= *last_reported + kOocPeakReportStepBytes) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

inline void FlushOocPeakMemory(size_t current_bytes,
                               size_t* last_reported) noexcept {
  if (current_bytes > *last_reported) {
    *last_reported = current_bytes;
    ProcessMemoryBudget::Global().RecordOperatorPeakBytes(current_bytes);
  }
}

[[nodiscard]] constexpr bool WillAddExceed(size_t cur, size_t add,
                                           size_t cap) noexcept {
  return cap > 0 && (cur > cap || add > cap - cur);
}

[[nodiscard]] constexpr bool WillAddExceedRaw(size_t cur, size_t add,
                                              size_t cap) noexcept {
  return add > cap || cur > cap - add;
}

[[nodiscard]] constexpr bool WillAdd2Exceed(size_t cur, size_t a, size_t b,
                                            size_t cap) noexcept {
  return a > cap || b > cap - a || cur > cap - a - b;
}

template <typename Vec>
[[nodiscard]] inline size_t VecGrowthBytes(const Vec& v) noexcept {
  if (v.size() < v.capacity()) {
    return 0;
  }
  const size_t cur = v.capacity();
  return (cur == 0 ? 1 : cur) * sizeof(typename Vec::value_type);
}

[[nodiscard]] inline size_t ComputeOocGrantRefillBytes(
    size_t budget_bytes, size_t min_bytes = 65536) noexcept {
  if (budget_bytes == 0) {
    return QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes;
  }
  return std::min<size_t>(
      QueryMemoryGrant::LocalBatchCache::kDefaultRefillBytes,
      std::max<size_t>(min_bytes, budget_bytes / 4));
}

[[nodiscard]] inline ExternalSorter::Options MakeOocSorterOptions(
    SpillStore* spill_store, size_t memory_budget_bytes,
    QueryMemoryGrant* grant, std::vector<OocSortKey> keys,
    std::optional<size_t> limit = std::nullopt,
    bool register_consumer_guard = false) {
  ExternalSorter::Options opts;
  opts.spill_store = spill_store;
  opts.memory_budget_bytes = memory_budget_bytes;
  opts.grant = grant;
  opts.keys = std::move(keys);
  opts.limit = limit;
  opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  opts.register_consumer_guard = register_consumer_guard;
  return opts;
}

void DropSpillSegments(SpillStore* store,
                       std::vector<SpillSegmentId>* segs) noexcept;

struct ScopedSpillSegmentsGuard {
  SpillStore* store{nullptr};
  std::vector<SpillSegmentId>* segs{nullptr};
  bool committed{false};
  ScopedSpillSegmentsGuard() = default;
  ScopedSpillSegmentsGuard(SpillStore* s,
                           std::vector<SpillSegmentId>* g) noexcept
      : store(s), segs(g) {}
  ScopedSpillSegmentsGuard(const ScopedSpillSegmentsGuard&) = delete;
  ScopedSpillSegmentsGuard& operator=(const ScopedSpillSegmentsGuard&) = delete;
  ScopedSpillSegmentsGuard(ScopedSpillSegmentsGuard&&) = delete;
  ScopedSpillSegmentsGuard& operator=(ScopedSpillSegmentsGuard&&) = delete;
  ~ScopedSpillSegmentsGuard() {
    if (!committed) {
      DropSpillSegments(store, segs);
    }
  }
};

void WriteIndentedLines(std::ostream& out, int indent, std::string_view text);

Status OpenStreamChain(
    PipelineContext* ctx, const std::shared_ptr<PipelineSource>& src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops);

// Single transient in-flight 1-batch pipeline wire arena (ADR-0004 §3 & §5):
// G_q is partitioned across blocking sinks that accumulate input, and sinkless
// queries run with zero grant even when the kQuery pool is full. Callers MUST
// reset this arena per batch (retaining at most one slab <= 256 KiB; oversized
// wide-row slabs are billed to kQuery hard limit via TileArenaBilling::kWire)
// and call ReleaseAll() on SpillRequested() and stage/stream end. NEVER use
// this for retained/accumulated tiles (bill those via QueryMemoryGrant or the
// owning sink's LocalBatchCache). OS allocation failure still yields
// kMemoryLimitExceeded.
[[nodiscard]] inline TileArena MakePipelineWireArena() noexcept {
  return TileArena(nullptr, TileArenaBilling::kWire);
}

inline void ResetWireTile(const PipelineContext* ctx, TileArena& arena,
                          TileView& tile, bool release = false) noexcept {
  tile.Reset();
  if (release || (ctx != nullptr && ctx->grant.SpillRequested())) {
    arena.ReleaseAll();
  } else {
    arena.Reset();
  }
}

// Call-scoped adapter binding a member `StagedRowTileBuffer` to a `NextTile`
// output arena and cap. Rows staged via `Append*` survive a failed `Finish`
// so a subsequent `kFailedPull` retry emits them without re-reading upstream.
struct OutTileBuilder {
  StagedRowTileBuffer& staged;
  TileArena& arena;
  const Schema* schema;
  size_t cap;
  bool keep_positions;

  OutTileBuilder(StagedRowTileBuffer& s, TileArena& a, const Schema& sc,
                 size_t max_rows, bool keep_pos = false) noexcept
      : staged(s),
        arena(a),
        schema(&sc),
        cap(std::min<size_t>(max_rows, TileBuilder::kMaxRows)),
        keep_positions(keep_pos) {}
  OutTileBuilder(const OutTileBuilder&) = delete;
  OutTileBuilder& operator=(const OutTileBuilder&) = delete;

  [[nodiscard]] bool Empty() const noexcept { return staged.Empty(); }
  [[nodiscard]] size_t Size() const noexcept { return staged.Size(); }
  [[nodiscard]] size_t Cap() const noexcept { return cap; }
  [[nodiscard]] Status Reserve() { return staged.Reserve(cap, keep_positions); }

  [[nodiscard]] Status Append(Row row, RowPosition pos = {}) {
    return staged.Push(std::move(row), pos);
  }
  [[nodiscard]] Status AppendCombined(const Row& left, const Row& right,
                                      RowPosition pos = {}) {
    return staged.PushCombined(left, right, pos);
  }
  [[nodiscard]] Status AppendNullPadded(const Row& present, size_t null_width,
                                        bool null_on_left,
                                        RowPosition pos = {}) {
    return staged.PushNullPadded(present, null_width, null_on_left, pos);
  }
  [[nodiscard]] StatusOr<bool> Finish(TileView* out) {
    ASSIGN_OR_RETURN(size_t, n,
                     staged.Flush(arena, out, cap, schema, keep_positions));
    return n > 0;
  }
};

// Pulls the next non-empty tile from `src` through `ops` into `out` backed by
// `arena`. Rewinds `arena` to its entry watermark whenever a filtered-out
// empty batch is skipped (and on EOF/error) so high-selectivity scans stay
// O(1) memory.
[[nodiscard]] StatusOr<bool> PullStreamTile(
    PipelineContext* ctx, PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops, TileArena& arena,
    TileView* out, size_t max_rows, bool* stream_eof,
    std::optional<size_t> parallel_worker_id = std::nullopt);

// Copies `src` (compacting any selection and copying >12B string payloads) into
// a self-contained, `BufferPin`-owned `TileView` that outlives any worker
// scratch `TileArena`. Pass `kExternallyAccounted` when the owning container
// already reserves memory via its own `LocalBatchCache` / `GrantGuard`.
[[nodiscard]] Status CloneTileToPinned(
    const TileView& src, TileView* out, QueryMemoryGrant* grant = nullptr,
    TileArenaBilling billing = TileArenaBilling::kExternallyAccounted,
    size_t* allocated_bytes = nullptr);

void DumpStreamChain(std::ostream& out, int indent, bool is_dump,
                     const std::shared_ptr<const PipelineSource>& src,
                     const std::vector<std::shared_ptr<PipelineOperator>>& ops);

void CaptureSourceDumpSnapshot(const std::weak_ptr<PipelineSource>& weak_src,
                               std::string* snapshot_out);

void RenderSourceOrSnapshot(std::ostream& out, int indent, bool is_dump,
                            const std::weak_ptr<PipelineSource>& weak_src,
                            std::string_view snapshot,
                            const std::shared_ptr<PipelineSource>& direct_src);

template <typename OpRef>
void CaptureOpRefExplain(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops,
    std::vector<OpRef>* refs_out) {
  refs_out->clear();
  refs_out->reserve(ops.size());
  for (const auto& op : ops) {
    OpRef ref;
    ref.op = op;
    if (op != nullptr) {
      std::ostringstream oss;
      op->Explain(oss, 0);
      ref.explain_fallback = oss.str();
    }
    refs_out->push_back(std::move(ref));
  }
}

template <typename OpRef>
void SnapshotOpRefsDumpExplain(std::vector<OpRef>* refs) {
  if (refs == nullptr) {
    return;
  }
  for (auto& ref : *refs) {
    if (const auto locked = ref.op.lock()) {
      std::ostringstream oss;
      locked->DumpExplain(oss, 0);
      ref.dump_fallback = oss.str();
    }
  }
}

template <typename OpRef>
void RenderOpRefList(std::ostream& out, int indent, bool is_dump,
                     const std::vector<OpRef>& ops, int* cur_out = nullptr) {
  int cur = indent;
  for (size_t i = ops.size(); i > 0; --i) {
    const auto& ref = ops[i - 1];
    if (const auto locked = ref.op.lock()) {
      if (is_dump) {
        locked->DumpExplain(out, cur);
      } else {
        locked->Explain(out, cur);
      }
    } else {
      const std::string& fb = (is_dump && !ref.dump_fallback.empty())
                                  ? ref.dump_fallback
                                  : ref.explain_fallback;
      WriteIndentedLines(out, cur, fb);
    }
    cur += 2;
  }
  if (cur_out != nullptr) {
    *cur_out = cur;
  }
}

template <typename OpRef>
void RenderStreamTree(std::ostream& out, int indent, bool is_dump,
                      const std::vector<OpRef>& ops,
                      const std::weak_ptr<PipelineSource>& weak_src,
                      std::string_view snapshot,
                      const std::shared_ptr<PipelineSource>& direct_src) {
  int cur = indent;
  RenderOpRefList(out, indent, is_dump, ops, &cur);
  RenderSourceOrSnapshot(out, cur, is_dump, weak_src, snapshot, direct_src);
}

void RenderStreamTreeDirect(
    std::ostream& out, int indent, bool is_dump,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops,
    const std::weak_ptr<PipelineSource>& weak_src, std::string_view snapshot,
    const std::shared_ptr<PipelineSource>& direct_src);

}  // namespace tinylamb

#endif
