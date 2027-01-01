/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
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
#include <variant>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "common/string_util.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/chunk_codec.hpp"
#include "executor/detail/ooc/recursive_partitioner.hpp"
#include "executor/detail/ooc/swc_buffer.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/rpt_transfer_graph.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/collation.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/jit.hpp"
#include "expression/rewrite.hpp"
#include "expression/scalar_utils.hpp"
#include "expression/stage_opt.hpp"
#include "expression/tier_c0.hpp"
#include "expression/unary_expression.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "transaction/transaction.hpp"
#include "type/collation.hpp"

namespace tinylamb {

// Rebound by MakeHashState for each activation. The probe workers only
// borrow the binding; gathered inputs, result and grant belong to a call.
struct OocHashJoinContext::TupleResidual {
  JoinOutputLayout layout;
  Schema schema;
  BatchExpression::Binding program;
  mutable LambSelectionKernel selection;
  size_t threshold{JitDefaultThresholdRows()};
};

struct OocHashJoinContext::DictCodeJoinIndex {
  static constexpr uint32_t kMaxDictEntries = 4096;
  static constexpr size_t kMaxCapturedEntryBytes = size_t{64} << 10;

  CodecDesc build_codec{};
  bool case_insensitive{false};
  // Some build key is not und:ci.
  bool plain_build{false};
  // Some build key is explicitly binary, which und:ci probes conflict with.
  bool binary_build{false};
  bool single_source_dict{false};
  std::vector<std::string> entry_storage;
  std::vector<std::string_view> entry_views;
  std::vector<uint32_t> code_heads;
  std::vector<uint32_t> code_next;
  std::vector<uint32_t> code_counts;
};

struct OocHashJoinContext::DictJoinRemapCache {
  uint64_t probe_dict_id{0};
  uint64_t probe_dict_gen{0};
  uint32_t probe_dict_size{0};
  uint8_t probe_collation{0};
  DictJoinStrategy strategy{DictJoinStrategy::kDecode};
  bool valid{false};
  bool tile_active{false};
  bool many_to_one{false};
  bool check_partial_frozen{false};
  std::vector<uint32_t> remap;
  std::vector<std::string_view> probe_views_scratch;
};

struct OocHashJoinContext::CompositeDictIndex {
  struct Col {
    bool is_dict{false};
    ValueType type{ValueType::kNull};
    std::vector<std::string> entry_storage;
    std::vector<std::string_view> entry_views;
    std::vector<uint64_t> entry_hashes;
    std::vector<uint32_t> build_codes;
  };
  std::vector<Col> cols;
};

struct OocHashBuildSink::SwcJitCache {
  std::array<std::optional<JitSwcScatterStage>,
             JitSwcScatterStage::kKernelCount>
      kernels{};
  bool enabled{JitInt64Kernels::Available() &&
               !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
               StageEvalEnabled()};

  [[nodiscard]] const JitSwcScatterStage* Get(
      JitSwcScatterStage::Kernel k) noexcept {
    if (!enabled) return nullptr;
    const auto idx = static_cast<size_t>(k);
    if (!kernels[idx].has_value()) {
      kernels[idx] = JitSwcScatterStage::Acquire(k);
    }
    return kernels[idx].has_value() ? &*kernels[idx] : nullptr;
  }
};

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
using GraceRowBatch = std::vector<std::pair<Row, RowPosition>>;

constexpr size_t kNil = PipelineJoinHashIndex::kNil;
constexpr SpillSegmentId kInvalidSeg = kInvalidSpillSegmentId;
constexpr size_t kGraceWriteBatchRows = 256;
constexpr size_t kGraceWriteBatchBytes = 128ULL << 10;
constexpr uint32_t kGraceTileStageMaxRows = 4096;
constexpr size_t kGraceTileStageMaxChunks = 128;
constexpr uint32_t kMaxGraceDepth = 8;
// R19-3: root row ids must never alias the `kNullRowIndex` pad sentinel.
constexpr uint64_t kMaxGraceSideRows = uint64_t{kNullRowIndex} - 1U;
constexpr char kJoinNegativeIntTag = '\x7f';
constexpr size_t kSmallBuildThreshold = 64;
constexpr const char* kErrNoCtx =
    "spilled hash join requires a pipeline context";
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
  return std::make_shared<TileVectorSource>(std::vector<TileView>{}, name);
}
Status AppendWholeTile(TileBuilder& builder, const TileView& src,
                       bool copy_strings) {
  const uint32_t n = src.Size();
  if (n == 0) {
    return Status::kSuccess;
  }
  std::array<uint32_t, kDefaultVectorSize> idx{};
  for (uint32_t base = 0; base < n;
       base += static_cast<uint32_t>(kDefaultVectorSize)) {
    const uint32_t take =
        std::min<uint32_t>(static_cast<uint32_t>(kDefaultVectorSize), n - base);
    for (uint32_t i = 0; i < take; ++i) {
      idx[i] = base + i;
    }
    RETURN_IF_FAIL(
        builder.AppendGather(src, std::span<const uint32_t>(idx.data(), take),
                             std::nullopt, copy_strings));
  }
  return Status::kSuccess;
}
Status PackRowPairsToTile(std::span<const std::pair<Row, RowPosition>> rows,
                          TileArena& arena, TileView* out) {
  if (rows.empty()) {
    out->Reset();
    return Status::kSuccess;
  }
  if (rows.size() > TileBuilder::kMaxRows) {
    return StatusError(Sc::kTooBigData, "row batch exceeds TileView row limit");
  }
  TileBuilder builder;
  ScopeExit abort_b([&]() { builder.Abort(); });
  const size_t ncols = rows.front().first.Count();
  const bool keep_pos = std::ranges::any_of(
      rows, [](const auto& p) { return p.second.IsValid(); });
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        builder.ResetUntyped(arena, ncols, static_cast<uint32_t>(rows.size()),
                             keep_pos, /*exact_capacity=*/true);
      },
      "Grace bucket tile init failed"));
  for (const auto& [row, pos] : rows) {
    RETURN_IF_FAIL(builder.AppendRow(row, pos));
  }
  return builder.Finish(out);
}
StatusOr<TileColumnView> MakeSchemaConstNull(const Column& sc, uint32_t rows,
                                             TileArena& arena) {
  const bool is_u = sc.Type() == Vt::kInt64 && sc.IsUnsigned();
  PhysType pt{};
  if (sc.IsVector()) {
    pt = PhysType{.kind = PhysTypeKind::kBoxedValue};
  } else {
    uint8_t scale = kUnspecifiedDecimalScale;
    const DecimalLayout dl = DeclaredDecimalLayout(sc, &scale);
    pt = PhysType::FromLogical(sc.Type(), is_u, dl, scale);
  }
  ASSIGN_OR_RETURN(TileColumnView, cv,
                   TileColumnView::MakeConstNull(sc.Type(), pt, rows, arena));
  cv.phys_type.is_unsigned = is_u;
  cv.is_bool = sc.IsBool();
  cv.precision = sc.NumericPrecision();
  cv.collation = sc.Type() == Vt::kVarChar
                     ? static_cast<Collation>(sc.GetCollation())
                     : Collation::kNone;
  if (sc.IsVector()) {
    cv.is_heterogeneous = true;
  }
  return cv;
}
Status GatherPositionsInto(const TileView& src,
                           std::span<const uint32_t> logical_rows,
                           TileArena& arena, const RowPosition** out_pos) {
  *out_pos = nullptr;
  if (!src.HasPositions() || logical_rows.empty()) {
    return Status::kSuccess;
  }
  const size_t count = logical_rows.size();
  ASSIGN_OR_RETURN(RowPosition*, dst,
                   arena.AllocTypedPadded<RowPosition>(count, false));
  const uint32_t* sel = src.SelectionData();
  const RowPosition* sbuf = src.Positions();
  for (size_t i = 0; i < count; ++i) {
    const uint32_t lr = logical_rows[i];
    const uint32_t pr =
        lr == kNullRowIndex ? kNullRowIndex : (sel != nullptr ? sel[lr] : lr);
    dst[i] = pr == kNullRowIndex ? RowPosition{} : sbuf[pr];
  }
  *out_pos = dst;
  return Status::kSuccess;
}
bool CanGatherFlat8(const TileColumnView& sc, const TileView& side) noexcept {
  return sc.encoding == TileEncoding::kFlat && sc.data != nullptr &&
         !side.HasSelection() && sc.phys_rows >= side.Size() &&
         (!sc.HasNulls() || sc.null_bm != nullptr) &&
         (sc.phys_type.kind == PhysTypeKind::kI64 ||
          sc.phys_type.kind == PhysTypeKind::kF64);
}

StatusOr<TileColumnView> GatherFlat8(const TileColumnView& sc,
                                     const uint32_t* psel, uint32_t count,
                                     TileArena& arena) {
  const bool has_nulls = sc.HasNulls();
  const TileColumnWriter::Options wopts{
      .collation = sc.collation,
      .precision = sc.precision,
      .is_bool = sc.is_bool,
      .is_json = sc.is_json,
      .is_heterogeneous = sc.is_heterogeneous,
      .has_mixed_collation = sc.has_mixed_collation,
      .zero_null_bitmap = has_nulls,
      .alias_set = sc.repr.alias_set,
  };
  ASSIGN_OR_RETURN(
      TileColumnWriter, writer,
      TileColumnWriter::BeginFlat(arena, sc.logical_type, sc.phys_type, count,
                                  /*may_have_nulls=*/has_nulls, wopts));
  const auto* __restrict src = static_cast<const uint64_t*>(sc.data);
  auto* __restrict dst = writer.DataAs<uint64_t>();
  if (!has_nulls) {
    for (uint32_t i = 0; i < count; ++i) {
      dst[i] = src[psel[i]];
    }
    return writer.Commit(count, /*null_count=*/0);
  }
  const uint64_t* __restrict src_bm = sc.null_bm;
  uint64_t* __restrict dst_bm = writer.NullBitmap();
  uint32_t null_count = 0;
  for (uint32_t i = 0; i < count; ++i) {
    const uint32_t pr = psel[i];
    if (((src_bm[pr >> 6] >> (pr & 63U)) & 1ULL) != 0ULL) {
      dst_bm[i >> 6] |= (uint64_t{1} << (i & 63U));
      dst[i] = 0;
      ++null_count;
    } else {
      dst[i] = src[pr];
    }
  }
  return writer.Commit(count, null_count);
}

Status SaveTileSuffixToArena(const TileView& src, size_t from_row,
                             TileArena& dst_arena, TileView* dst_tile) {
  dst_tile->Reset();
  dst_arena.Reset();
  if (from_row >= src.Size()) {
    return Status::kSuccess;
  }
  const uint32_t count = src.Size() - static_cast<uint32_t>(from_row);
  bool can_gather = true;
  for (size_t c = 0; c < src.ColumnCount(); ++c) {
    const TileColumnView& col = src.Col(c);
    if (col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kRowRef) {
      can_gather = false;
      break;
    }
  }
  if (can_gather) {
    if (count <= kDefaultVectorSize) {
      std::array<uint32_t, kDefaultVectorSize> stack_idx;
      for (uint32_t i = 0; i < count; ++i) {
        stack_idx[i] = static_cast<uint32_t>(from_row) + i;
      }
      return TileView::GatherInto(
          src, std::span<const uint32_t>(stack_idx.data(), count), dst_arena,
          dst_tile, {}, /*copy_strings=*/true, /*preserve_dict=*/true);
    }
    return RunAllocSafe(
        [&]() -> Status {
          std::vector<uint32_t> idx(count);
          std::iota(idx.begin(), idx.end(), static_cast<uint32_t>(from_row));
          return TileView::GatherInto(src, idx, dst_arena, dst_tile, {},
                                      /*copy_strings=*/true,
                                      /*preserve_dict=*/true);
        },
        "direct probe fallback gather failed");
  }
  TileBuilder builder;
  ScopeExit abort_b([&]() { builder.Abort(); });
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        builder.ResetUntyped(dst_arena, src.ColumnCount(), count,
                             src.HasPositions(), /*exact_capacity=*/true);
      },
      "direct probe fallback builder init failed"));
  for (uint32_t i = 0; i < count; ++i) {
    const uint32_t lr = static_cast<uint32_t>(from_row) + i;
    RETURN_IF_FAIL(builder.AppendRow(src.RowAt(lr), src.PositionAt(lr)));
  }
  return builder.Finish(dst_tile);
}

Status GatherJoinedToTile(
    const TileView& left, std::span<const uint32_t> left_rows,
    bool copy_left_strings, const TileView& right,
    std::span<const uint32_t> right_rows, bool copy_right_strings,
    TileJoinPositionSide pos_side, std::span<const size_t> output_columns,
    TileArena& arena, TileView* out, bool borrow_left_identity = false,
    bool borrow_right_identity = false, bool indices_validated = false) {
  if (left_rows.size() != right_rows.size()) {
    return StatusError(Sc::kInvalidArgument, "unpaired join matches");
  }
  if (left_rows.size() > TileBuilder::kMaxRows) {
    return StatusError(Sc::kTooBigData,
                       "joined gather exceeds TileView row limit");
  }
  const auto count = static_cast<uint32_t>(left_rows.size());
  const bool borrow_left =
      borrow_left_identity && !left.HasSelection() && count == left.Size();
  const bool borrow_right =
      borrow_right_identity && !right.HasSelection() && count == right.Size();
  const size_t ln = left.ColumnCount();
  const size_t rn = right.ColumnCount();
  const size_t total_cols =
      output_columns.empty() ? ln + rn : output_columns.size();
  const TileArena::Watermark mark = arena.Mark();
  ScopeExit rollback([&]() { arena.Rewind(mark); });
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<uint32_t> lcomp, rcomp;
        const uint32_t* lphys = left_rows.data();
        if (left.HasSelection() && count > 0) {
          ComposeRowMapping(left.Rows(), left_rows, &lcomp);
          lphys = lcomp.data();
        }
        const uint32_t* rphys = right_rows.data();
        if (right.HasSelection() && count > 0) {
          ComposeRowMapping(right.Rows(), right_rows, &rcomp);
          rphys = rcomp.data();
        }
        std::vector<TileColumnView> cols;
        cols.reserve(total_cols);
        bool used_left = false;
        bool used_right = false;
        for (size_t i = 0; i < total_cols; ++i) {
          const size_t src = output_columns.empty() ? i : output_columns[i];
          if (src >= ln + rn) {
            return StatusError(Sc::kInvalidArgument,
                               "joined gather slot out of range");
          }
          const bool from_left = src < ln;
          const TileView& side = from_left ? left : right;
          const TileColumnView& sc =
              from_left ? left.Col(src) : right.Col(src - ln);
          const uint32_t* psel = from_left ? lphys : rphys;
          const bool copy_s =
              from_left ? copy_left_strings : copy_right_strings;
          const bool borrow = from_left ? borrow_left : borrow_right;
          if (borrow && sc.phys_rows == count) {
            cols.push_back(sc);
          } else if (indices_validated && count > 0 && psel != nullptr &&
                     CanGatherFlat8(sc, side)) {
            ASSIGN_OR_RETURN(TileColumnView, flat,
                             GatherFlat8(sc, psel, count, arena));
            cols.push_back(flat);
          } else {
            ASSIGN_OR_RETURN(
                TileColumnView, flat,
                TileView::FlattenColumn(sc, count > 0 ? psel : nullptr, count,
                                        arena, copy_s, sc.repr.alias_set));
            cols.push_back(flat);
          }
          used_left |= from_left;
          used_right |= !from_left;
        }
        const RowPosition* dst_pos = nullptr;
        if (pos_side == TileJoinPositionSide::kLeft) {
          if (borrow_left) {
            dst_pos = left.Positions();
          } else {
            RETURN_IF_FAIL(
                GatherPositionsInto(left, left_rows, arena, &dst_pos));
          }
        } else if (pos_side == TileJoinPositionSide::kRight) {
          if (borrow_right) {
            dst_pos = right.Positions();
          } else {
            RETURN_IF_FAIL(
                GatherPositionsInto(right, right_rows, arena, &dst_pos));
          }
        }
        TileView res;
        res.SetColumns(count, std::move(cols));
        res.SetPositions(dst_pos);
        if ((used_left && (borrow_left || !copy_left_strings)) ||
            (borrow_left && pos_side == TileJoinPositionSide::kLeft &&
             dst_pos != nullptr)) {
          for (const BufferPin& pin : left.Pins()) res.AddPin(pin);
        }
        if ((used_right && (borrow_right || !copy_right_strings)) ||
            (borrow_right && pos_side == TileJoinPositionSide::kRight &&
             dst_pos != nullptr)) {
          for (const BufferPin& pin : right.Pins()) res.AddPin(pin);
        }
        rollback.Release();
        *out = std::move(res);
        return Status::kSuccess;
      },
      "joined tile gather out of memory", Sc::kTooBigData);
}

// Per-pull output accumulator backed solely by caller's `arena` (plus any
// `BufferPin`s attached to appended tiles). Keeps a single direct `TileView`
// with zero extra copy in the common 1-batch/projected/run-encoded case and
// promotes lazily to `TileBuilder` when multiple batches or scalar rows are
// combined into the same output tile. Rewinds `arena` on unfinished exit.
struct JoinOutTile {
  TileArena& arena;
  TileArena::Watermark start_mark;
  uint32_t cap;
  TileView direct;
  bool has_direct{false};
  bool finished{false};
  TileBuilder builder;

  JoinOutTile(TileArena& a, size_t max_rows) noexcept
      : arena(a),
        start_mark(a.Mark()),
        cap(static_cast<uint32_t>(
            std::min<size_t>(max_rows, TileBuilder::kMaxRows))) {}
  ~JoinOutTile() {
    if (!finished) {
      builder.Abort();
      direct.Reset();
      arena.Rewind(start_mark);
    }
  }
  JoinOutTile(const JoinOutTile&) = delete;
  JoinOutTile& operator=(const JoinOutTile&) = delete;

  [[nodiscard]] size_t Size() const noexcept {
    return has_direct ? direct.Size() : builder.Size();
  }
  [[nodiscard]] bool Empty() const noexcept { return Size() == 0; }
  [[nodiscard]] size_t Cap() const noexcept { return cap; }
  [[nodiscard]] size_t ColumnCount() const noexcept {
    if (has_direct) return direct.ColumnCount();
    return builder.Active() ? builder.ColumnCount() : 0;
  }

  [[nodiscard]] Status PromoteDirectToBuilder() {
    if (!has_direct) return Status::kSuccess;
    builder.ResetFromColumns(arena, direct.Columns(), cap,
                             direct.HasPositions());
    // `direct` already lives in `arena` (plus its own BufferPins).
    RETURN_IF_FAIL(AppendWholeTile(builder, direct, /*copy_strings=*/false));
    direct.Reset();
    has_direct = false;
    return Status::kSuccess;
  }

  [[nodiscard]] Status EnsureBuilderUntyped(size_t width) {
    if (has_direct) return PromoteDirectToBuilder();
    if (!builder.Active()) {
      builder.ResetUntyped(arena, width, cap);
    }
    return Status::kSuccess;
  }

  [[nodiscard]] Status EnsureBuilderFromCols(
      std::span<const TileColumnView> proto, bool keep_pos) {
    if (has_direct) return PromoteDirectToBuilder();
    if (!builder.Active()) {
      builder.ResetFromColumns(arena, proto, cap, keep_pos);
    }
    return Status::kSuccess;
  }

  // `tile` MUST already be backed by `arena` and/or its own `BufferPin`s.
  [[nodiscard]] Status AppendTile(TileView&& tile) {
    if (tile.Empty()) return Status::kSuccess;
    if (Empty() && !builder.Active()) {
      direct = std::move(tile);
      has_direct = true;
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EnsureBuilderFromCols(tile.Columns(), tile.HasPositions()));
    return AppendWholeTile(builder, tile, /*copy_strings=*/false);
  }

  [[nodiscard]] Status AppendGather(
      const TileView& src, std::span<const uint32_t> logical_rows,
      std::optional<std::span<const size_t>> slots, bool copy_strings) {
    if (logical_rows.empty()) return Status::kSuccess;
    if (Empty() && !builder.Active() &&
        (!slots.has_value() || !slots->empty())) {
      TileView gathered;
      RETURN_IF_FAIL(TileView::GatherInto(
          src, logical_rows, arena, &gathered,
          slots.has_value() ? *slots : std::span<const size_t>{}, copy_strings,
          /*preserve_dict=*/true));
      direct = std::move(gathered);
      has_direct = true;
      return Status::kSuccess;
    }
    const size_t width = slots.has_value() ? slots->size() : src.ColumnCount();
    RETURN_IF_FAIL(EnsureBuilderUntyped(width));
    return builder.AppendGather(src, logical_rows, slots, copy_strings);
  }

  [[nodiscard]] Status AppendRow(const Row& row, RowPosition pos = {}) {
    RETURN_IF_FAIL(EnsureBuilderUntyped(row.Count()));
    return builder.AppendRow(row, pos);
  }

  [[nodiscard]] Status AppendCombined(const Row& left, const Row& right,
                                      RowPosition pos = {}) {
    RETURN_IF_FAIL(EnsureBuilderUntyped(left.Count() + right.Count()));
    return builder.AppendCombinedRow(left, right, pos);
  }

  [[nodiscard]] Status AppendNullPadded(const Row& present, size_t null_width,
                                        bool null_on_left,
                                        RowPosition pos = {}) {
    RETURN_IF_FAIL(EnsureBuilderUntyped(present.Count() + null_width));
    return builder.AppendNullPaddedRow(present, null_width, null_on_left, pos);
  }

  [[nodiscard]] StatusOr<bool> Finish(TileView* out) {
    if (Empty()) {
      builder.Abort();
      direct.Reset();
      has_direct = false;
      arena.Rewind(start_mark);
      finished = true;
      out->Reset();
      return false;
    }
    if (has_direct) {
      *out = std::move(direct);
      has_direct = false;
      finished = true;
      return true;
    }
    RETURN_IF_FAIL(builder.Finish(out));
    finished = true;
    return true;
  }

  void Discard() noexcept {
    builder.Abort();
    direct.Reset();
    has_direct = false;
    arena.Rewind(start_mark);
    finished = true;
  }
};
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
bool IsIntOrDate(Vt t) noexcept {
  return t == Vt::kInt64 || t == Vt::kDate || t == Vt::kTime;
}
bool IsMemcomparableByteRfType(Vt t) noexcept {
  return t == Vt::kTimestamp || t == Vt::kDatetime || t == Vt::kInterval;
}
bool IsByteLikeRfType(Vt t) noexcept {
  return t == Vt::kVarChar || t == Vt::kBytes || IsMemcomparableByteRfType(t);
}
std::optional<int64_t> CanonicalDoubleTransferKey(double value) noexcept {
  if (std::isnan(value)) {
    return std::nullopt;
  }
  const uint64_t bits =
      (value == 0.0) ? uint64_t{0} : std::bit_cast<uint64_t>(value);
  return static_cast<int64_t>(bits);
}
Value BoxIntLike(Vt t, int64_t v) {
  if (t == Vt::kDate) return Value::DateFromDays(v);
  if (t == Vt::kTime) return Value::TimeFromNanos(v);
  return Value(v);
}
bool IsDirectIntCol(const TileColumnView& cv, Vt t) noexcept {
  return cv.logical_type == t && !cv.IsUnsigned() && !cv.is_heterogeneous &&
         cv.encoding == TileEncoding::kFlat &&
         cv.phys_type.kind == PhysTypeKind::kI64 && cv.data != nullptr;
}
bool IsDirectStrCol(const TileColumnView& cv) noexcept {
  return cv.logical_type == Vt::kVarChar && !cv.is_heterogeneous &&
         !cv.is_json && cv.encoding == TileEncoding::kFlat &&
         cv.phys_type.kind == PhysTypeKind::kSlice16 && cv.data != nullptr;
}
bool IsTileColAllNull(const TileColumnView& cv) noexcept {
  return !cv.is_heterogeneous &&
         (cv.logical_type == Vt::kNull ||
          cv.phys_type.kind == PhysTypeKind::kNull ||
          (cv.encoding == TileEncoding::kConst && cv.const_is_null) ||
          cv.IsAllNull());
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
bool CanCheckRf(const JoinCtx& jc, const Slots& pcols) noexcept {
  return jc.runtime_filter != nullptr && !jc.dynamic_filter_published &&
         pcols.size() == 1;
}
bool KeepProbeUnmatched(const Spec& s) noexcept;
bool KeepBuildUnmatched(const Spec& s) noexcept;
// R13: an empty build produces zero rows whenever unmatched probe rows are
// discarded (kInner, kSemi, build-left kAnti/kNullAwareAnti/kLeftOuter, and
// build-right kRightOuter).
bool IsEmptyBuildShortCircuit(const JoinCtx& jc) noexcept {
  return jc.finalized && jc.build_total_rows == 0 &&
         !KeepProbeUnmatched(jc.spec);
}
bool JoinKeyMayHoldCollatedText(const Spec& spec) noexcept {
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  auto col_may_hold_text = [](const Schema& sc, slot_t slot) noexcept {
    if (slot >= sc.ColumnCount()) {
      return true;
    }
    const ValueType vt = sc.GetColumn(slot).Type();
    return vt == ValueType::kVarChar || vt == ValueType::kStruct ||
           vt == ValueType::kArray || vt == ValueType::kNull;
  };
  for (const slot_t c : bcols) {
    if (col_may_hold_text(bschema, c)) {
      return true;
    }
  }
  for (const slot_t c : pcols) {
    if (col_may_hold_text(pschema, c)) {
      return true;
    }
  }
  return false;
}
bool IsNullAntiEmpty(const JoinCtx& jc) noexcept {
  return jc.spec.kind == JoinKind::kNullAwareAnti && !jc.spec.build_left &&
         !jc.any_null_safe && !jc.spec.residual_predicate &&
         jc.build_has_null_key && !JoinKeyMayHoldCollatedText(jc.spec);
}
// R13: do not suppress observable Strict-mode probe-side filter/projection
// errors (e.g. division by zero) when short-circuiting an empty build or
// NULL-bearing NOT IN build.
bool IsSafeToSkipEval(const Expression& expr, const Schema& schema) noexcept {
  if (!expr) {
    return true;
  }
  try {
    for (const ColumnName& col : expr->TouchedColumns()) {
      if (schema.Offset(col) < 0) {
        return false;
      }
    }
    return SafeToReduceEvaluationCountWithSchema(expr, schema);
  } catch (...) {
    return false;
  }
}
bool HasPotentiallyThrowingProbeOp(
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) noexcept {
  for (const auto& op : ops) {
    if (op == nullptr) continue;
    if (const auto* f = dynamic_cast<const FilterOp*>(op.get())) {
      if (f->Predicate() &&
          !IsSafeToSkipEval(f->Predicate(), f->InputSchema())) {
        return true;
      }
    } else if (const auto* p = dynamic_cast<const ProjectOp*>(op.get())) {
      for (const auto& ne : p->Expressions()) {
        if (ne.expression &&
            !IsSafeToSkipEval(ne.expression, p->InputSchema())) {
          return true;
        }
      }
    } else if (!op->IsPassThrough() &&
               dynamic_cast<const RenameOp*>(op.get()) == nullptr) {
      return true;
    }
  }
  return false;
}
bool HasPotentiallyThrowingProbeSource(const PipelineSource* src) noexcept {
  const PipelineSource* cur = src;
  for (size_t depth = 0; cur != nullptr && depth < 16; ++depth) {
    if (const auto* def = dynamic_cast<const DeferredPipelineSource*>(cur)) {
      if (def->OnDemand()) {
        return true;
      }
      cur = def->Bound().get();
      if (cur == nullptr) {
        return true;
      }
      continue;
    }
    if (const auto* scan = dynamic_cast<const ParallelTableScanSource*>(cur)) {
      if (scan->HasRowFilter()) {
        const auto& conjs = scan->RowFilterConjuncts();
        if (conjs.empty()) {
          return true;
        }
        const Schema& out_schema = scan->OutputSchema();
        const Schema* eval_schema =
            out_schema.ColumnCount() > 0
                ? &out_schema
                : (scan->TablePtr() != nullptr ? &scan->TablePtr()->GetSchema()
                                               : nullptr);
        if (eval_schema == nullptr || eval_schema->ColumnCount() == 0) {
          return true;
        }
        for (const Expression& conj : conjs) {
          if (!conj || !IsSafeToSkipEval(conj, *eval_schema)) {
            return true;
          }
        }
      }
      return false;
    }
    if (dynamic_cast<const EmptyPipelineSource*>(cur) != nullptr ||
        dynamic_cast<const TileVectorSource*>(cur) != nullptr ||
        dynamic_cast<const RowVectorSource*>(cur) != nullptr ||
        dynamic_cast<const SpillableStoreSource*>(cur) != nullptr ||
        dynamic_cast<const OocSharedCteSource*>(cur) != nullptr) {
      return false;
    }
    if (const auto* tc = dynamic_cast<const TupleCollectionSource*>(cur)) {
      return tc->HasFusedQualifyFilter();
    }
    return true;
  }
  return cur != nullptr;
}
bool HasPotentiallyThrowingProbeStream(
    const JoinCtx& jc, const PipelineSource* src,
    const std::vector<std::shared_ptr<PipelineOperator>>& ops) noexcept {
  if (!jc.spec.safe_key_guards.empty() && jc.build_total_rows > 0) {
    return true;
  }
  return HasPotentiallyThrowingProbeOp(ops) ||
         HasPotentiallyThrowingProbeSource(src);
}
// R14: residual-free existence and mark joins building the right side only
// inspect key membership (plus build_has_null_key), so duplicate build keys
// may be dropped immediately while keeping unique_keys == true.
bool IsExistenceDedupEligible(const Spec& s) noexcept {
  return !s.build_left && !s.residual_predicate && !KeepBuildUnmatched(s) &&
         (s.kind == JoinKind::kSemi || s.kind == JoinKind::kAnti ||
          s.kind == JoinKind::kNullAwareAnti || s.kind == JoinKind::kMark);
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
                  std::vector<GraceRowBatch>& batches,
                  std::vector<GraceTileStage>* tile_stages = nullptr) noexcept {
  for (WriterPtr& w : writers) {
    if (w != nullptr) {
      w->Abort();
    }
  }
  writers.clear();
  batches.clear();
  if (tile_stages != nullptr) {
    for (GraceTileStage& stage : *tile_stages) {
      stage.Clear();
    }
    tile_stages->clear();
  }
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
uint64_t HashInt64Key(int64_t k) noexcept { return HashInt64(k); }
uint64_t HashBytesKey(std::string_view k) noexcept { return HashBytes64(k); }
// True when a non-null-safe SQL `=` comparison on `v` can NEVER evaluate to
// TRUE against any value: top-level or nested NULL inside ARRAY/STRUCT
// (`STRUCT(NULL) = STRUCT(NULL)` -> NULL, `[1, NULL] = [1, NULL]` -> NULL)
// or NaN at any nesting depth (`NaN = NaN` -> FALSE).
bool ContainsUnmatchableKeyPart(const Value& v) {
  if (v.IsNull()) {
    return true;
  }
  if (v.type == Vt::kDouble) {
    return std::isnan(v.value.double_value);
  }
  if (v.type == Vt::kArray) {
    return std::ranges::any_of(v.ArrayElements(), ContainsUnmatchableKeyPart);
  }
  if (v.type == Vt::kStruct) {
    return std::ranges::any_of(v.StructFields(), [](const auto& field) {
      return ContainsUnmatchableKeyPart(field.second);
    });
  }
  return false;
}

uint64_t BSwap64(uint64_t v) { return __builtin_bswap64(v); }
uint32_t BSwap32(uint32_t v) { return __builtin_bswap32(v); }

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

void AppendBe32(uint32_t v, std::string* out) {
  const uint32_t be = BSwap32(v);
  std::array<char, 4> buf{};
  std::memcpy(buf.data(), &be, buf.size());
  out->append(buf.data(), buf.size());
}

void AppendBe64(uint64_t be, std::string* out, uint8_t xor_byte0 = 0) {
  std::array<char, 8> buf{};
  std::memcpy(buf.data(), &be, buf.size());
  buf[0] = static_cast<char>(static_cast<uint8_t>(buf[0]) ^ xor_byte0);
  out->append(buf.data(), buf.size());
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
      AppendJoinComparableVarCharBytes(v.value.varchar_value, out,
                                       force_ci || v.IsCaseInsensitive());
      break;
    case ValueType::kBytes:
      AppendMemcomparableBytes(static_cast<char>(v.IsVector() ? 9 : 8),
                               v.value.varchar_value, out);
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
    case ValueType::kArray: {
      out->push_back(static_cast<char>(ValueType::kArray));
      const auto& elems = v.ArrayElements();
      AppendBe32(static_cast<uint32_t>(elems.size()), out);
      const std::string type_enc =
          Value::Array({}, v.ArrayElementSqlType()).EncodeMemcomparableFormat();
      AppendBe32(static_cast<uint32_t>(type_enc.size()), out);
      out->append(type_enc);
      for (const Value& elem : elems) {
        if (elem.IsNull()) {
          out->push_back('\0');
        } else {
          out->push_back('\1');
          AppendJoinComparableValue(elem, out, force_ci);
        }
      }
      break;
    }
    case ValueType::kStruct: {
      // Tag 10 matches kMemcomparableStruct (distinct from kInterval tag 7).
      // SQL STRUCT equality is positional: ignore field names and recursively
      // normalize each field value.
      out->push_back(static_cast<char>(10));
      const auto& fields = v.StructFields();
      AppendBe32(static_cast<uint32_t>(fields.size()), out);
      for (const auto& [_, field] : fields) {
        if (field.IsNull()) {
          out->push_back('\0');
        } else {
          out->push_back('\1');
          AppendJoinComparableValue(field, out, force_ci);
        }
      }
      break;
    }
    case ValueType::kNumeric:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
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
    // Keep scanning after an unmatchable NaN or composite nested NULL/NaN so a
    // later non-safe top-level NULL is still recorded.
    if (!safe && ContainsUnmatchableKeyPart(v)) {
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

// Columnar L23 partition hash computation over a TileView. Produces hashes
// bit-identical to `PartitionHashForRow` without materializing payload columns
// into `Row` objects, and optionally records `build_key_ci` / `has_null_key`.
void ComputeJoinTilePartitionHashes(const TileView& tile, const Slots& cols,
                                    const std::vector<bool>* null_safe,
                                    bool any_null_safe, std::string* scratch,
                                    uint64_t* hashes_out,
                                    std::vector<uint8_t>* build_key_ci_out,
                                    bool* build_has_null_key_out) {
  const uint32_t n = tile.Size();
  if (n == 0) return;

  // Fast columnar single-key INT64/DATE path (zero Value boxing, zero heap).
  if (cols.size() == 1 && !any_null_safe && cols[0] < tile.ColumnCount()) {
    const TileColumnView& col = tile.Col(cols[0]);
    if (!col.is_heterogeneous && col.encoding != TileEncoding::kRowRef &&
        (col.logical_type == Vt::kInt64 || col.logical_type == Vt::kDate) &&
        (col.phys_type.kind == PhysTypeKind::kNull ||
         tile_detail::IsIntLikePhysKind(col.phys_type.kind))) {
      const bool all_null =
          col.phys_type.kind == PhysTypeKind::kNull || col.IsAllNull();
      if (all_null) {
        if (build_has_null_key_out != nullptr) *build_has_null_key_out = true;
        std::fill_n(hashes_out, n, uint64_t{0});
        return;
      }
      const bool is_date = col.logical_type == Vt::kDate;
      const bool is_unsigned = !is_date && col.IsUnsigned();
      const int64_t* flat_i64 = (col.encoding == TileEncoding::kFlat &&
                                 col.phys_type.kind == PhysTypeKind::kI64)
                                    ? col.As<int64_t>()
                                    : nullptr;
      const bool has_nulls = col.HasNulls() || tile.HasSelection();
      char buf[9];
      for (uint32_t r = 0; r < n; ++r) {
        const uint32_t pr = tile.MapRow(r);
        if (has_nulls && (pr == kNullRowIndex || col.IsNullPhysical(pr))) {
          if (build_has_null_key_out != nullptr) *build_has_null_key_out = true;
          hashes_out[r] = 0ULL;
          continue;
        }
        const int64_t v = flat_i64 != nullptr
                              ? flat_i64[pr]
                              : tile_detail::ReadIntPhysical(col, pr);
        uint64_t be = BSwap64(static_cast<uint64_t>(v));
        if (is_date) {
          buf[0] = static_cast<char>(Vt::kDate);
          std::memcpy(buf + 1, &be, 8);
          buf[1] = static_cast<char>(static_cast<uint8_t>(buf[1]) ^ 0x80U);
        } else {
          buf[0] = (!is_unsigned && v < 0) ? kJoinNegativeIntTag
                                           : static_cast<char>(Vt::kInt64);
          std::memcpy(buf + 1, &be, 8);
        }
        hashes_out[r] = HashBytesKey(std::string_view(buf, sizeof(buf)));
      }
      return;
    }
  }

  // General columnar key path: extract ONLY the join key columns (skipping all
  // payload columns) and encode identically to `PartitionHashForRow`.
  const size_t ncols = tile.ColumnCount();
  for (uint32_t r = 0; r < n; ++r) {
    scratch->clear();
    bool saw_null = false;
    bool saw_nan = false;
    for (size_t i = 0; i < cols.size(); ++i) {
      const slot_t c = cols[i];
      const bool in_range = c < ncols;
      const Value v = in_range ? tile.ValueAt(c, r) : Value();
      const bool safe =
          null_safe != nullptr && i < null_safe->size() && (*null_safe)[i];
      if (v.IsNull()) {
        if (build_has_null_key_out != nullptr && !any_null_safe) {
          *build_has_null_key_out = true;
        }
        if (safe) {
          scratch->push_back('\0');
        } else {
          saw_null = true;
        }
        continue;
      }
      if (build_key_ci_out != nullptr && i < build_key_ci_out->size() &&
          HoldsCaseInsensitiveText(v)) {
        (*build_key_ci_out)[i] = 1;
      }
      if (!safe && ContainsUnmatchableKeyPart(v)) {
        saw_nan = true;
        continue;
      }
      if (saw_null) continue;
      if (any_null_safe) {
        scratch->push_back('\1');
      }
      if (safe && v.type == Vt::kDouble && std::isnan(v.value.double_value)) {
        scratch->append(Value(std::numeric_limits<double>::quiet_NaN())
                            .EncodeMemcomparableFormat());
      } else {
        AppendJoinComparableValue(v, scratch, /*force_ci=*/true);
      }
    }
    hashes_out[r] = (!saw_null && !saw_nan) ? HashBytesKey(*scratch) : 0ULL;
  }
}

// `unknown_out` (optional) is set when the residual evaluates to NULL.
StatusOr<bool> EvalResidual(const OocHashJoinSpec& spec, const Row& left,
                            const Row& right, Row* combined_out = nullptr,
                            bool* unknown_out = nullptr) {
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
  if (!pass && unknown_out != nullptr && v.IsNull()) {
    *unknown_out = true;
  }
  return pass;
}

bool IsLaterGuardedKey(const OocHashJoinSpec& spec, size_t k,
                       size_t guard_key_index) noexcept {
  for (const auto& g : spec.safe_key_guards) {
    if (g.key_index == k && g.key_index > guard_key_index) {
      return true;
    }
  }
  return false;
}

bool HasSafeKeyPriorConstraint(
    const OocHashJoinSpec& spec,
    const OocHashJoinSpec::SafeKeyGuard& guard) noexcept {
  if (guard.check_residual_first && spec.residual_predicate) {
    return true;
  }
  for (size_t k = 0; k < spec.left_cols.size() && k < spec.right_cols.size();
       ++k) {
    if (k != guard.key_index && !IsLaterGuardedKey(spec, k, guard.key_index)) {
      return true;
    }
  }
  return false;
}

bool SafeKeyPriorKeysMatch(const OocHashJoinSpec& spec,
                           const OocHashJoinSpec::SafeKeyGuard& guard,
                           const Row& left_row, const Row& right_row) {
  for (size_t k = 0; k < spec.left_cols.size() && k < spec.right_cols.size();
       ++k) {
    if (k == guard.key_index || IsLaterGuardedKey(spec, k, guard.key_index)) {
      continue;
    }
    const slot_t lc = spec.left_cols[k];
    const slot_t rc = spec.right_cols[k];
    if (lc >= left_row.Count() || rc >= right_row.Count()) {
      return false;
    }
    const Value& lv = left_row[lc];
    const Value& rv = right_row[rc];
    const bool ns = k < spec.key_null_safe.size() && spec.key_null_safe[k];
    if (!ns &&
        (ContainsUnmatchableKeyPart(lv) || ContainsUnmatchableKeyPart(rv))) {
      return false;
    }
    if (!EqualUnderCollation(lv, rv)) {
      return false;
    }
  }
  return true;
}

StatusOr<bool> SafeKeyPairMatches(const OocHashJoinSpec& spec,
                                  const OocHashJoinSpec::SafeKeyGuard& guard,
                                  const Row& left_row, const Row& right_row) {
  if (!SafeKeyPriorKeysMatch(spec, guard, left_row, right_row)) {
    return false;
  }
  if (guard.check_residual_first && spec.residual_predicate) {
    return EvalResidual(spec, left_row, right_row);
  }
  return true;
}

bool TileMayOverflowSafeGuard(
    const TileView& tile, const OocHashJoinSpec::SafeKeyGuard& guard) noexcept {
  if (guard.safe_slot >= tile.ColumnCount()) {
    return false;
  }
  const TileColumnView& scol = tile.Col(guard.safe_slot);
  if (scol.null_count == 0) {
    return false;
  }
  if (!tile.HasSelection() && guard.src_slots.size() == 1 &&
      guard.src_slots[0] < tile.ColumnCount() &&
      scol.null_count == tile.Col(guard.src_slots[0]).null_count) {
    return false;
  }
  return true;
}

bool RowHasAllGuardSourcesNonNull(const TileView& tile,
                                  const OocHashJoinSpec::SafeKeyGuard& guard,
                                  uint32_t row_idx) noexcept {
  for (const slot_t s : guard.src_slots) {
    if (s >= tile.ColumnCount() || tile.IsNull(s, row_idx)) {
      return false;
    }
  }
  return true;
}

bool ExtractFullBuildRow(const OocHashJoinContext& jc, size_t row_idx,
                         Row* out) {
  if (out == nullptr || row_idx >= jc.BuildRowCount()) {
    return false;
  }
  if (!jc.build_rows.empty()) {
    *out = jc.build_rows[row_idx];
    return true;
  }
  if (jc.build_tile.has_value()) {
    *out = jc.build_tile->RowAt(static_cast<uint32_t>(row_idx));
    return true;
  }
  if (jc.build_tuples.has_value() && row_idx < jc.build_tuple_ptrs.size()) {
    TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted, 512);
    TileView tmp;
    const uint8_t* ptr = jc.build_tuple_ptrs[row_idx];
    if (!jc.build_tuples
             ->GatherRowsToTile(std::span(&ptr, 1), tmp_arena, &tmp, {},
                                /*copy_strings=*/false)
             .ok() ||
        tmp.Size() != 1) {
      return false;
    }
    *out = tmp.RowAt(0);
    return true;
  }
  return false;
}

Status ObserveSafeKeyGuardsOnBuildTile(OocHashJoinContext& jc,
                                       const TileView& input) {
  if (jc.spec.safe_key_guards.empty() || input.Empty()) {
    return Status::kSuccess;
  }
  const Schema& build_sc =
      jc.spec.build_left ? jc.spec.left_schema : jc.spec.right_schema;
  for (size_t gi = 0; gi < jc.spec.safe_key_guards.size(); ++gi) {
    const auto& g = jc.spec.safe_key_guards[gi];
    if (g.on_left != jc.spec.build_left || !g.orig_side_expr ||
        !TileMayOverflowSafeGuard(input, g)) {
      continue;
    }
    const bool need_pair_check = HasSafeKeyPriorConstraint(jc.spec, g);
    for (uint32_t r = 0; r < input.Size(); ++r) {
      if (!input.IsNull(g.safe_slot, r) ||
          !RowHasAllGuardSourcesNonNull(input, g, r)) {
        continue;
      }
      Row row = input.RowAt(r);
      const auto eval_or = g.orig_side_expr->TryEvaluate(row, build_sc);
      if (eval_or.HasValue()) {
        continue;
      }
      std::lock_guard<std::mutex> lk(jc.safe_key_overflow_mu);
      if (!need_pair_check &&
          std::ranges::any_of(jc.build_safe_key_overflows, [&](const auto& o) {
            return o.guard_index == gi;
          })) {
        break;
      }
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            ReserveGeometric(jc.build_safe_key_overflows, 1);
            jc.build_safe_key_overflows.push_back(
                OocHashJoinContext::SafeKeyOverflowRecord{
                    .guard_index = gi,
                    .row = std::move(row),
                    .error = eval_or.GetStatus(),
                });
          },
          "hash join safe-key overflow record alloc failed"));
      jc.build_safe_key_overflow_seen.store(true, std::memory_order_release);
      if (!need_pair_check) {
        break;
      }
    }
  }
  return Status::kSuccess;
}

Status CheckSafeKeyGuardsOnProbeTile(PipelineContext* ctx,
                                     OocHashJoinContext& jc,
                                     const TileView& probe_tile) {
  if (jc.spec.safe_key_guards.empty() || probe_tile.Empty()) {
    return Status::kSuccess;
  }
  if (jc.build_safe_key_overflow_seen.load(std::memory_order_acquire)) {
    std::lock_guard<std::mutex> lk(jc.safe_key_overflow_mu);
    for (const auto& rec : jc.build_safe_key_overflows) {
      const auto& g = jc.spec.safe_key_guards[rec.guard_index];
      if (!HasSafeKeyPriorConstraint(jc.spec, g)) {
        return rec.error;
      }
      for (uint32_t r = 0; r < probe_tile.Size(); ++r) {
        Row prow = probe_tile.RowAt(r);
        const Row& lrow = jc.spec.build_left ? rec.row : prow;
        const Row& rrow = jc.spec.build_left ? prow : rec.row;
        ASSIGN_OR_RETURN(bool, matched,
                         SafeKeyPairMatches(jc.spec, g, lrow, rrow));
        if (matched) {
          return rec.error;
        }
      }
    }
  }
  if (jc.build_total_rows == 0) {
    return Status::kSuccess;
  }
  const Schema& probe_sc =
      jc.spec.build_left ? jc.spec.right_schema : jc.spec.left_schema;
  for (size_t gi = 0; gi < jc.spec.safe_key_guards.size(); ++gi) {
    const auto& g = jc.spec.safe_key_guards[gi];
    if (g.on_left == jc.spec.build_left || !g.orig_side_expr ||
        !TileMayOverflowSafeGuard(probe_tile, g)) {
      continue;
    }
    const bool need_pair_check = HasSafeKeyPriorConstraint(jc.spec, g);
    for (uint32_t r = 0; r < probe_tile.Size(); ++r) {
      if (!probe_tile.IsNull(g.safe_slot, r) ||
          !RowHasAllGuardSourcesNonNull(probe_tile, g, r)) {
        continue;
      }
      Row prow = probe_tile.RowAt(r);
      const auto eval_or = g.orig_side_expr->TryEvaluate(prow, probe_sc);
      if (eval_or.HasValue()) {
        continue;
      }
      if (!need_pair_check) {
        return eval_or.GetStatus();
      }
      const size_t resident_n = jc.BuildRowCount();
      Row brow;
      for (size_t bi = 0; bi < resident_n; ++bi) {
        if (!ExtractFullBuildRow(jc, bi, &brow)) {
          continue;
        }
        const Row& lrow = jc.spec.build_left ? brow : prow;
        const Row& rrow = jc.spec.build_left ? prow : brow;
        ASSIGN_OR_RETURN(bool, matched,
                         SafeKeyPairMatches(jc.spec, g, lrow, rrow));
        if (matched) {
          return eval_or.GetStatus();
        }
      }
      if (ctx != nullptr) {
        TileArena read_arena = MakePipelineWireArena();
        std::string scratch;
        TileView btile;
        for (const OocBuildSpillBucket& bucket : jc.build_buckets) {
          for (const SpillSegmentId seg : bucket.segment_ids) {
            if (seg == kInvalidSeg) continue;
            SpillSegmentReader reader(&ctx->spill_store, seg, jc.io_buf_bytes);
            while (true) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              ResetWireTile(ctx, read_arena, btile);
              ASSIGN_OR_RETURN(bool, has,
                               ReadTile(&reader, read_arena, &btile, &scratch));
              if (!has) break;
              for (uint32_t br = 0; br < btile.Size(); ++br) {
                Row sbrow = btile.RowAt(br);
                const Row& lrow = jc.spec.build_left ? sbrow : prow;
                const Row& rrow = jc.spec.build_left ? prow : sbrow;
                ASSIGN_OR_RETURN(bool, matched,
                                 SafeKeyPairMatches(jc.spec, g, lrow, rrow));
                if (matched) {
                  return eval_or.GetStatus();
                }
              }
            }
          }
        }
      }
    }
  }
  return Status::kSuccess;
}

// Build-side facts a probe row without a TRUE match needs for its mark.
struct MarkBuildFacts {
  uint64_t build_total_rows{0};
  bool build_has_null_key{false};
  // Key columns whose index bytes are folded (see FoldedKeysMatch).
  const std::vector<uint8_t>* key_ci{nullptr};
};

// Three-valued IN mark of a probe row without a TRUE match: FALSE for an
// empty build (`NULL IN ()`), NULL when the comparison against some build
// row was UNKNOWN, otherwise FALSE. ValidateMarkSingleSpec limits the key
// shapes so the probe/build NULL-key facts are exact.
bool MarkIsUnknown(const Spec& spec, const MarkBuildFacts& facts,
                   bool probe_non_safe_null, bool residual_unknown) noexcept {
  if (spec.kind != JoinKind::kMark || !spec.mark_null_aware ||
      facts.build_total_rows == 0) {
    return false;
  }
  return residual_unknown || probe_non_safe_null || facts.build_has_null_key;
}

Status EmitUnmatchedProbeTuple(const Spec& spec, const Row& probe_row,
                               const RowPosition& probe_pos, JoinOutTile* out,
                               bool mark_unknown = false) {
  if (spec.kind == JoinKind::kMark) {
    return out->AppendCombined(
        probe_row, Row({mark_unknown ? Value() : Value(int64_t{0})}),
        probe_pos);
  }
  if (IsExistenceJoin(spec.kind)) {
    return out->AppendRow(probe_row, probe_pos);
  }
  return out->AppendNullPadded(probe_row, BuildSchema(spec).ColumnCount(),
                               spec.build_left,
                               spec.build_left ? RowPosition() : probe_pos);
}

bool KeepProbeUnmatched(const Spec& s) noexcept {
  if (s.build_left) {
    return s.kind == JoinKind::kRightOuter || s.kind == JoinKind::kFullOuter;
  }
  return s.kind == JoinKind::kLeftOuter || s.kind == JoinKind::kFullOuter ||
         s.kind == JoinKind::kAnti || s.kind == JoinKind::kNullAwareAnti ||
         s.kind == JoinKind::kSingle || s.kind == JoinKind::kMark;
}

bool KeepBuildUnmatched(const Spec& s) noexcept {
  if (s.build_left && (s.kind == JoinKind::kSemi || s.kind == JoinKind::kAnti ||
                       s.kind == JoinKind::kMark)) {
    return true;
  }
  return s.kind == JoinKind::kFullOuter ||
         s.kind ==
             (s.build_left ? JoinKind::kLeftOuter : JoinKind::kRightOuter);
}

// Mark and single joins preserve every probe row, so they must probe from
// the left and never prune it with a probe-side filter. A three-valued mark
// needs exact NULL facts per correlation group: with every key null-safe
// the hash bucket is the group and the residual's UNKNOWN is observed per
// candidate; with one non-null-safe key and no residual the group is the
// whole build and its NULL-key flag is global.
bool IsCompositeJoinKeyCol(const Schema& sc, slot_t slot) noexcept {
  if (slot >= sc.ColumnCount()) {
    return false;
  }
  const ValueType vt = sc.GetColumn(slot).Type();
  return vt == ValueType::kArray || vt == ValueType::kStruct;
}

Status ValidateMarkSingleSpec(const Spec& s) {
  if (s.preserve_probe_order) {
    const bool kind_ok = s.kind == JoinKind::kInner ||
                         s.kind == JoinKind::kLeftOuter ||
                         s.kind == JoinKind::kSemi || s.kind == JoinKind::kAnti;
    if (!kind_ok || s.build_left || s.semi_reduction ||
        s.allow_build_side_flip) {
      return StatusError(StatusCode::kInvalidArgument,
                         "HashJoin preserve_probe_order requires right-built "
                         "INNER/LEFT/SEMI/ANTI without semi-reduction or flip");
    }
  }
  if (s.mark_null_aware && s.kind != JoinKind::kMark) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HashJoin mark_null_aware requires a mark join");
  }
  if (s.kind == JoinKind::kNullAwareAnti) {
    const bool safe0 = !s.key_null_safe.empty() && s.key_null_safe[0];
    if (s.left_cols.size() != 1 || safe0 || s.residual_predicate ||
        s.build_left) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "HashJoin null-aware anti join needs one plain key without a "
          "residual, building right");
    }
    if (IsCompositeJoinKeyCol(s.left_schema, s.left_cols[0]) ||
        (!s.right_cols.empty() &&
         IsCompositeJoinKeyCol(s.right_schema, s.right_cols[0]))) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "HashJoin null-aware anti join does not support ARRAY/STRUCT keys");
    }
    return Status::kSuccess;
  }
  if (s.kind != JoinKind::kMark && s.kind != JoinKind::kSingle) {
    return Status::kSuccess;
  }
  if (s.kind == JoinKind::kSingle) {
    if (s.build_left || s.dynamic_filter ||
        s.runtime_filter_probe_target != nullptr ||
        !s.runtime_filter_bindings.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "HashJoin mark/single join must build right without a "
                         "probe-side filter");
    }
    return Status::kSuccess;
  }
  if (s.build_left) {
    if (s.mark_null_aware) {
      return StatusError(StatusCode::kInvalidArgument,
                         "HashJoin three-valued mark join must build right");
    }
    return Status::kSuccess;
  }
  if (s.dynamic_filter || s.runtime_filter_probe_target != nullptr ||
      !s.runtime_filter_bindings.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HashJoin mark/single join must build right without a "
                       "probe-side filter");
  }
  if (!s.mark_null_aware) {
    return Status::kSuccess;
  }
  const size_t keys = s.left_cols.size();
  const auto safe = [&](size_t i) {
    return i < s.key_null_safe.size() && s.key_null_safe[i];
  };
  bool all_safe = keys > 0;
  for (size_t i = 0; i < keys; ++i) all_safe = all_safe && safe(i);
  const bool single_plain_key = keys == 1 && !safe(0) && !s.residual_predicate;
  if (!all_safe && !single_plain_key) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HashJoin three-valued mark needs all null-safe keys, "
                       "or one plain key without a residual");
  }
  if (!all_safe && single_plain_key &&
      (IsCompositeJoinKeyCol(s.left_schema, s.left_cols[0]) ||
       (!s.right_cols.empty() &&
        IsCompositeJoinKeyCol(s.right_schema, s.right_cols[0])))) {
    return StatusError(StatusCode::kInvalidArgument,
                       "HashJoin three-valued mark join with plain key does "
                       "not support ARRAY/STRUCT keys");
  }
  return Status::kSuccess;
}

// Reserve the index and its per-build-row match flags together. A failed
// reservation must still be able to spill before publishing the build.
size_t BuildIndexBytes(const Spec& spec, uint64_t rows,
                       KeyMode mode = KeyMode::kBytes) noexcept {
  const size_t index = PipelineJoinHashIndex::EstimateFixedBytes(rows, mode);
  if (!KeepBuildUnmatched(spec)) return index;
  return rows > SIZE_MAX - index ? SIZE_MAX : index + static_cast<size_t>(rows);
}

enum class ProbeBitTarget : uint8_t {
  kProbeMatched,
  kProbeUnknown,
  kBuildMatched,
};

struct ProbeBitUndo {
  ProbeBitTarget target{ProbeBitTarget::kProbeMatched};
  size_t byte_idx{0};
  uint8_t old_val{0};
};

Status MarkBitUndoable(std::vector<uint8_t>* bits, uint64_t idx,
                       ProbeBitTarget target, std::vector<ProbeBitUndo>* undo) {
  if (bits == nullptr || bits->empty()) {
    return Status::kSuccess;
  }
  const uint64_t byte = idx >> 3;
  if (byte >= bits->size()) {
    return StatusError(StatusCode::kCorrupt,
                       "spill join probe row exceeds match bitmap");
  }
  const uint8_t old = (*bits)[static_cast<size_t>(byte)];
  const uint8_t bit = static_cast<uint8_t>(1U << (idx & 7U));
  if ((old & bit) == 0) {
    if (undo != nullptr) {
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        undo->push_back(ProbeBitUndo{target, static_cast<size_t>(byte), old});
        return Status::kSuccess;
      }));
    }
    (*bits)[static_cast<size_t>(byte)] = static_cast<uint8_t>(old | bit);
  }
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

// One und:ci value folds the index bytes of its whole key column, so untagged
// 'X' and 'x' can meet in one chain. SQL `=` folds a pair only when either of
// its two values asks for it, and rejects und:ci against explicit binary.
StatusOr<bool> FoldedKeyPartMatches(  // NOLINT(misc-no-recursion)
    const Value& left, const Value& right) {
  if (left.type != right.type) {
    return true;
  }
  if (left.type == ValueType::kVarChar) {
    if (HaveConflictingCollations(left, right)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "Collation conflict between comparison operands");
    }
    return left.IsCaseInsensitive() || right.IsCaseInsensitive() ||
           left.value.varchar_value == right.value.varchar_value;
  }
  const bool is_array = left.type == ValueType::kArray;
  if (!is_array && left.type != ValueType::kStruct) {
    return true;
  }
  const size_t n =
      is_array ? left.ArrayElements().size() : left.StructFields().size();
  if (n !=
      (is_array ? right.ArrayElements().size() : right.StructFields().size())) {
    return false;
  }
  for (size_t i = 0; i < n; ++i) {
    ASSIGN_OR_RETURN(
        bool, same,
        is_array ? FoldedKeyPartMatches(left.ArrayElements()[i],
                                        right.ArrayElements()[i])
                 : FoldedKeyPartMatches(left.StructFields()[i].second,
                                        right.StructFields()[i].second));
    if (!same) {
      return false;
    }
  }
  return true;
}

// Rechecks a build / probe pair whose folded index bytes are equal. As in any
// conjunction, a key column that differs hides an error raised by another one.
StatusOr<bool> FoldedKeysMatch(const Spec& spec,
                               const std::vector<uint8_t>* key_ci,
                               const Row& build_row, const Row& probe_row) {
  if (key_ci == nullptr) {
    return true;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  Status failure = Status::kSuccess;
  for (size_t i = 0; i < key_ci->size() && i < bcols.size(); ++i) {
    if ((*key_ci)[i] == 0U || bcols[i] >= build_row.Count() ||
        pcols[i] >= probe_row.Count()) {
      continue;
    }
    const StatusOr<bool> same =
        FoldedKeyPartMatches(build_row[bcols[i]], probe_row[pcols[i]]);
    if (!same.HasValue()) {
      if (failure.ok()) {
        failure = same.GetStatus();
      }
    } else if (!same.Value()) {
      return false;
    }
  }
  RETURN_IF_FAIL(failure);
  return true;
}

// The collation of each text part of a key, in key order. Rows with equal key
// bytes match, or conflict with, the same probes only when these agree too.
void AppendKeyFoldTags(const Value& v,  // NOLINT(misc-no-recursion)
                       std::string* out) {
  if (v.type == ValueType::kVarChar) {
    out->push_back(static_cast<char>(v.Collation()));
  } else if (v.type == ValueType::kArray) {
    for (const Value& elem : v.ArrayElements()) {
      AppendKeyFoldTags(elem, out);
    }
  } else if (v.type == ValueType::kStruct) {
    for (const auto& field : v.StructFields()) {
      AppendKeyFoldTags(field.second, out);
    }
  }
}

// True when some text in `v` names its collation.
bool HoldsCollatedText(const Value& v) {  // NOLINT(misc-no-recursion)
  if (v.type == ValueType::kArray) {
    return std::ranges::any_of(v.ArrayElements(), HoldsCollatedText);
  }
  if (v.type == ValueType::kStruct) {
    return std::ranges::any_of(v.StructFields(), [](const auto& field) {
      return HoldsCollatedText(field.second);
    });
  }
  return CollationOf(v) != Collation::kNone;
}

// True when AppendKeyFoldTags would append the same bytes for both values.
bool SameKeyFoldTags(const Value& a,  // NOLINT(misc-no-recursion)
                     const Value& b) {
  const auto holds_text = [](const Value& v) {
    return v.type == ValueType::kVarChar || v.type == ValueType::kArray ||
           v.type == ValueType::kStruct;
  };
  if (a.type != b.type) {
    return !holds_text(a) && !holds_text(b);
  }
  if (a.type == ValueType::kVarChar) {
    return a.Collation() == b.Collation();
  }
  if (a.type == ValueType::kArray) {
    return std::ranges::equal(a.ArrayElements(), b.ArrayElements(),
                              SameKeyFoldTags);
  }
  return a.type != ValueType::kStruct ||
         std::ranges::equal(a.StructFields(), b.StructFields(),
                            [](const auto& x, const auto& y) {
                              return SameKeyFoldTags(x.second, y.second);
                            });
}

// True when some key column compares under und:ci.
bool AnyKeyFolds(const std::vector<uint8_t>& key_ci) noexcept {
  return std::ranges::any_of(key_ci, [](uint8_t ci) { return ci != 0; });
}

bool KeyMayHoldText(const Row& row, const Slots& cols) noexcept {
  return std::ranges::any_of(cols, [&](slot_t c) {
    return c < row.Count() && (row[c].type == ValueType::kVarChar ||
                               row[c].type == ValueType::kStruct ||
                               row[c].type == ValueType::kArray);
  });
}

struct BuildIdEmitter {
  const JoinCtx::SurrogateDimTable* sdim{nullptr};
  std::vector<uint32_t>* out{nullptr};
  uint32_t null_pad_id{0};
  bool has_null_pad{false};
  bool raw_ids{false};
  [[nodiscard]] bool Active() const noexcept {
    return out != nullptr && (raw_ids || sdim != nullptr);
  }
  [[nodiscard]] bool CanPadNull() const noexcept {
    return raw_ids ? has_null_pad : (sdim != nullptr && sdim->has_null_pad);
  }
  [[nodiscard]] uint32_t PadId() const noexcept {
    return raw_ids ? null_pad_id : sdim->null_pad_id;
  }
  [[nodiscard]] uint32_t Map(size_t bi) const noexcept {
    return raw_ids ? static_cast<uint32_t>(bi) : sdim->IdForBuildRow(bi);
  }
};

// An existence probe stops at its first match, but whether it matches or
// conflicts must not depend on the order of the build rows: a tagged probe
// value also looks at the other keys sharing its folded bytes. The index keeps
// one of each (IsDuplicateExistenceKey) unless a residual tells rows apart.
Status CheckRestOfChain(const Spec& spec, const PipelineJoinHashIndex& index,
                        const std::vector<Row>& build_rows,
                        const std::vector<uint8_t>* key_ci,
                        const TileView* build_tile, size_t entry,
                        const Row& probe_row) {
  if (entry == kNil || key_ci == nullptr || spec.build_left ||
      spec.residual_predicate || !AnyKeyFolds(*key_ci) ||
      std::ranges::none_of(ProbeCols(spec), [&](slot_t c) {
        return c < probe_row.Count() && HoldsCollatedText(probe_row[c]);
      })) {
    return Status::kSuccess;
  }
  for (; entry != kNil; entry = index.ChainNext(entry)) {
    const size_t bi = index.RowIndex(entry);
    RETURN_IF_FAIL(FoldedKeysMatch(
                       spec, key_ci,
                       build_tile ? build_tile->RowAt(static_cast<uint32_t>(bi))
                                  : build_rows[bi],
                       probe_row)
                       .GetStatus());
  }
  return Status::kSuccess;
}

Status StepActiveProbeRow(const OocHashJoinSpec& spec,
                          const PipelineJoinHashIndex& index,
                          const std::vector<Row>& build_rows,
                          const std::vector<RowPosition>& build_positions,
                          std::vector<uint8_t>* build_matched,
                          bool chunked_skew_mode, const MarkBuildFacts& facts,
                          std::vector<uint8_t>* probe_matched_bits,
                          std::vector<uint8_t>* probe_unknown_bits,
                          ProbeState* state, JoinOutTile* out, size_t max_rows,
                          const TileView* build_tile = nullptr,
                          const BuildIdEmitter& id_emitter = {},
                          std::vector<ProbeBitUndo>* bit_undo = nullptr) {
  const bool exist = IsExistenceJoin(spec.kind);
  const bool reuse_combined =
      spec.residual_predicate && !exist && spec.kind != JoinKind::kMark;
  const bool track_unknown =
      spec.kind == JoinKind::kMark && spec.mark_null_aware;
  const bool unique_keys = index.HasUniqueKeys();
  size_t chain_iter = 0;
  while (state->next_entry != kNil && out->Size() < max_rows) {
    RETURN_IF_FAIL(PollCancel(nullptr, chain_iter++));
    const size_t bi = index.RowIndex(state->next_entry);
    state->next_entry = unique_keys ? kNil : index.ChainNext(state->next_entry);
    // Probe workers share the immutable build. A scalar residual only
    // needs the current candidate, including when a chain spans batches.
    Row candidate;
    if (build_tile) candidate = build_tile->RowAt(static_cast<uint32_t>(bi));
    const Row& brow = build_tile ? candidate : build_rows[bi];
    ASSIGN_OR_RETURN(bool, keys_match,
                     FoldedKeysMatch(spec, facts.key_ci, brow, state->row));
    if (!keys_match) {
      continue;
    }
    const Row& left_r = spec.build_left ? brow : state->row;
    const Row& right_r = spec.build_left ? state->row : brow;
    Row residual_combined;
    bool unknown = false;
    ASSIGN_OR_RETURN(bool, pass,
                     EvalResidual(spec, left_r, right_r,
                                  reuse_combined ? &residual_combined : nullptr,
                                  track_unknown ? &unknown : nullptr));
    if (!pass) {
      if (unknown) {
        state->residual_unknown = true;
        if (chunked_skew_mode) {
          RETURN_IF_FAIL(MarkBitUndoable(probe_unknown_bits, state->gidx,
                                         ProbeBitTarget::kProbeUnknown,
                                         bit_undo));
        }
      }
      continue;
    }
    if (spec.kind == JoinKind::kSingle &&
        (state->matched_any ||
         (chunked_skew_mode && TestBit(probe_matched_bits, state->gidx)))) {
      return StatusError(StatusCode::kInvalidArgument,
                         "HashJoin single join matched more than one row");
    }
    if (exist || spec.kind == JoinKind::kMark) {
      RETURN_IF_FAIL(CheckRestOfChain(spec, index, build_rows, facts.key_ci,
                                      build_tile, state->next_entry,
                                      state->row));
    }
    state->matched_any = true;
    if (build_matched != nullptr && !build_matched->empty()) {
      std::atomic_ref<uint8_t> slot((*build_matched)[bi]);
      if (slot.load(std::memory_order_relaxed) == 0) {
        if (bit_undo != nullptr) {
          RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
            bit_undo->push_back(
                ProbeBitUndo{ProbeBitTarget::kBuildMatched, bi, 0});
            return Status::kSuccess;
          }));
        }
        slot.store(1, std::memory_order_relaxed);
      }
    }
    if (chunked_skew_mode && spec.kind != JoinKind::kSemi &&
        spec.kind != JoinKind::kMark) {
      RETURN_IF_FAIL(MarkBitUndoable(probe_matched_bits, state->gidx,
                                     ProbeBitTarget::kProbeMatched, bit_undo));
    }
    if (spec.kind == JoinKind::kMark) {
      if (spec.build_left) {
        // Left-built two-valued mark: keep scanning so every matching left
        // build row gets marked in build_matched; emission happens in
        // DrainUnmatchedBuildRows/Tile with 1/0.
        continue;
      }
      if (!chunked_skew_mode || !TestBit(probe_matched_bits, state->gidx)) {
        if (chunked_skew_mode) {
          RETURN_IF_FAIL(MarkBitUndoable(probe_matched_bits, state->gidx,
                                         ProbeBitTarget::kProbeMatched,
                                         bit_undo));
        }
        RETURN_IF_FAIL(out->AppendCombined(state->row, Row({Value(int64_t{1})}),
                                           state->pos));
      }
      state->next_entry = kNil;
      break;
    }
    if (exist) {
      if (spec.build_left &&
          (spec.kind == JoinKind::kSemi || spec.kind == JoinKind::kAnti)) {
        // RightSemi / RightAnti: keep scanning the chain so every matching
        // left build row gets marked in build_matched; emission happens in
        // DrainUnmatchedBuildRows/Tile.
        continue;
      }
      if (spec.kind == JoinKind::kSemi &&
          (!chunked_skew_mode || !TestBit(probe_matched_bits, state->gidx))) {
        if (chunked_skew_mode) {
          RETURN_IF_FAIL(MarkBitUndoable(probe_matched_bits, state->gidx,
                                         ProbeBitTarget::kProbeMatched,
                                         bit_undo));
        }
        RETURN_IF_FAIL(out->AppendRow(state->row, state->pos));
      }
      state->next_entry = kNil;
      break;
    }
    const RowPosition emit_pos =
        spec.build_left
            ? (build_tile ? build_tile->PositionAt(static_cast<uint32_t>(bi))
                          : build_positions[bi])
            : state->pos;
    if (reuse_combined) {
      RETURN_IF_FAIL(out->AppendRow(residual_combined, emit_pos));
    } else {
      RETURN_IF_FAIL(out->AppendCombined(left_r, right_r, emit_pos));
    }
    if (id_emitter.Active()) {
      id_emitter.out->push_back(id_emitter.Map(bi));
    }
  }
  if (state->next_entry != kNil) {
    return Status::kSuccess;
  }
  if (!chunked_skew_mode && !state->matched_any && KeepProbeUnmatched(spec) &&
      (spec.kind != JoinKind::kNullAwareAnti || facts.build_total_rows == 0 ||
       (!facts.build_has_null_key && !state->has_non_safe_null))) {
    if (out->Size() >= max_rows) {
      return Status::kSuccess;
    }
    RETURN_IF_FAIL(EmitUnmatchedProbeTuple(
        spec, state->row, state->pos, out,
        MarkIsUnknown(spec, facts, state->has_non_safe_null,
                      state->residual_unknown)));
    if (id_emitter.Active() && id_emitter.CanPadNull()) {
      id_emitter.out->push_back(id_emitter.PadId());
    }
  }
  state->Reset();
  return Status::kSuccess;
}

constexpr uint32_t kTupleNil = JitHtProbeStage::kTupleNil;
using TupleHashTable = OocHashJoinContext::TupleHashTable;

// P3-1a: whether build key `k` (a binary VARCHAR equi-key) may be packed into
// the K18a slab as a zero-padded 16 B `StringSlice`. Requires both key
// columns to be untagged binary text and no case-insensitive promotion at
// probe time, so slice equality matches `TupleRowKeysEqual`.
bool TupleSliceKeyEligible(const OocHashJoinContext& jc,
                           const ooc::TupleRowLayout& layout, size_t k) {
  const Spec& spec = jc.spec;
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  if (k >= bcols.size() || k >= pcols.size() ||
      bcols.size() > JitHtProbeStage::kMaxCompositeKeys ||
      jc.probe_may_promote_ci || jc.any_null_safe ||
      bcols[k] >= layout.ColumnCount() ||
      layout.TypeAt(bcols[k]) != ValueType::kVarChar) {
    return false;
  }
  if (k < jc.build_key_ci.size() && jc.build_key_ci[k] != 0) return false;
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  if (bcols[k] >= bschema.ColumnCount() || pcols[k] >= pschema.ColumnCount()) {
    return false;
  }
  const Column& bc = bschema.GetColumn(bcols[k]);
  const Column& pc = pschema.GetColumn(pcols[k]);
  return bc.Type() == ValueType::kVarChar && pc.Type() == ValueType::kVarChar &&
         CollationOf(bc.GetCollation()) == Collation::kNone &&
         CollationOf(pc.GetCollation()) == Collation::kNone;
}

// Count of P3-1a slab-inlined slice keys for `layout` (0 for pure-INT64 keys).
size_t TupleSliceKeyCount(const OocHashJoinContext& jc,
                          const ooc::TupleRowLayout& layout) {
  size_t n = 0;
  for (size_t k = 0; k < BuildCols(jc.spec).size(); ++k) {
    if (TupleSliceKeyEligible(jc, layout, k)) ++n;
  }
  return n;
}

// K18a: builds the colocated salted block table (`jc.tuple_table`) over the
// tuple collection. `prepaid_index_bytes` is the index reservation the caller
// already holds for this build (Finalize's `BuildIndexBytes` when the table
// replaces the row index); only the excess is reserved here. P3-1a slice
// words are reserved with the table; a denied slice reservation (or slab
// allocation) retries the INT64-only layout. A denied reservation or a failed
// table allocation of that layout keeps the collection without an index so
// the caller takes the row path.
Status BuildTupleJoinIndexFromCollection(Ctx* ctx, OocHashJoinContext& jc,
                                         ooc::TupleDataCollection collection,
                                         size_t parallel_dop = 1,
                                         size_t prepaid_index_bytes = 0) {
  const Spec& spec = jc.spec;
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  const size_t bn = collection.RowCount();
  if (bn == 0 || !JoinCtx::FitsTupleIndex(bn)) {
    // Preserve the only copy for the row fallback if this was a direct build.
    jc.build_tuples.emplace(std::move(collection));
    return Status::kSuccess;
  }
  return RunAllocSafe([&]() -> Status {
    const auto t_start = std::chrono::steady_clock::now();
    std::vector<const uint8_t*> ptrs;
    collection.BuildRowIndex(&ptrs);

    // Tagged directory over bit_ceil(ceil(4/3 * rows)) buckets (load <= 0.75,
    // matching FlatAoS16) plus one packed inline-key record per build row
    // (raw 8 B INT64/DATE/TIME keys only; non-inline keys take zero words).
    const size_t min_buckets = static_cast<size_t>(
        (static_cast<unsigned __int128>(bn) * 4U + 2U) / 3U);
    const size_t nbuckets =
        std::max<size_t>(size_t{2}, std::bit_ceil(min_buckets));
    const size_t mask = nbuckets - 1;
    std::vector<size_t> bkey_cols(bcols.begin(), bcols.end());
    std::vector<size_t> pkey_cols(pcols.begin(), pcols.end());
    std::vector<size_t> key_ordinals(bkey_cols.size());
    std::iota(key_ordinals.begin(), key_ordinals.end(), size_t{0});
    const auto& tlayout = collection.Layout();
    // Leading INT64/DATE/TIME words (key order), then 2-word slices.
    std::array<size_t, JitHtProbeStage::kMaxCompositeKeys> inline_off{};
    std::array<size_t, JitHtProbeStage::kMaxCompositeKeys> slice_off{};
    uint32_t int_words = 0;
    uint32_t slice_keys = 0;
    std::array<TupleHashTable::KeyKind, JitHtProbeStage::kMaxCompositeKeys>
        key_kind{};
    std::array<uint8_t, JitHtProbeStage::kMaxCompositeKeys> key_word{};
    std::array<bool, JitHtProbeStage::kMaxCompositeKeys> slice_ok{};
    const bool fits_keys =
        bkey_cols.size() <= JitHtProbeStage::kMaxCompositeKeys;
    if (fits_keys) {
      for (size_t k = 0; k < bkey_cols.size(); ++k) {
        const ValueType t = tlayout.TypeAt(bkey_cols[k]);
        if (t == ValueType::kInt64 || t == ValueType::kDate ||
            t == ValueType::kTime) {
          key_kind[k] = TupleHashTable::KeyKind::kInt64;
          key_word[k] = static_cast<uint8_t>(int_words);
          inline_off[int_words++] = tlayout.OffsetAt(bkey_cols[k]);
        } else {
          slice_ok[k] = TupleSliceKeyEligible(jc, tlayout, k);
          if (slice_ok[k]) ++slice_keys;
        }
      }
    }
    BatchCache* const grant = jc.resident_grant_cache.get();
    TupleHashTable table;
    size_t charge = 0;
    uint32_t key_words = 0;
    uint32_t stride = 0;
    // Lays out the record (`with_slices`), reserves its excess over the
    // prepaid index and allocates `table`; false (nothing held) on a denied
    // reservation or a failed allocation.
    auto try_layout = [&](bool with_slices) -> bool {
      key_words = int_words + (with_slices ? 2U * slice_keys : 0U);
      stride = JitHtProbeStage::TupleRecordStride(key_words);
      const size_t table_bytes = TupleHashTable::Bytes(nbuckets, bn, stride);
      charge = table_bytes > prepaid_index_bytes
                   ? table_bytes - prepaid_index_bytes
                   : 0U;
      if (grant != nullptr && charge > 0U && !grant->Reserve(charge)) {
        return false;
      }
      const size_t lines = (bn * stride + sizeof(TupleHashTable::Line) - 1) /
                           sizeof(TupleHashTable::Line);
      table = {};
      const Status alloc_st = RunAllocSafe([&]() {
        table.dir = std::make_unique_for_overwrite<uint64_t[]>(nbuckets);
        table.slab =
            std::make_unique_for_overwrite<TupleHashTable::Line[]>(lines);
      });
      if (!alloc_st.ok()) {
        table = {};
        if (grant != nullptr && charge > 0U) grant->Release(charge);
        return false;
      }
      table.key_kind = key_kind;
      table.key_word = key_word;
      table.all_keys_inline = fits_keys && !bkey_cols.empty();
      uint32_t s = 0;
      for (size_t k = 0; k < bkey_cols.size() && fits_keys; ++k) {
        if (key_kind[k] == TupleHashTable::KeyKind::kInt64) continue;
        if (!with_slices || !slice_ok[k]) {
          table.all_keys_inline = false;
          continue;
        }
        table.key_kind[k] = TupleHashTable::KeyKind::kSlice;
        table.key_word[k] = static_cast<uint8_t>(int_words + 2U * s);
        slice_off[s++] = tlayout.OffsetAt(bkey_cols[k]);
      }
      return true;
    };
    const bool laid_out =
        (slice_keys > 0U && try_layout(/*with_slices=*/true)) ||
        try_layout(/*with_slices=*/false);
    if (!laid_out) {
      jc.build_tuples.emplace(std::move(collection));
      return Status::kSuccess;
    }
    const uint32_t slice_words = key_words - int_words;
    ScopeExit unreserve([&]() {
      if (grant != nullptr && charge > 0U) grant->Release(charge);
    });
    table.buckets = nbuckets;
    table.rows = bn;
    table.stride = stride;
    table.key_words = key_words;
    table.int_words = int_words;
    std::fill_n(table.dir.get(), nbuckets, JitHtProbeStage::kTupleDirEmpty);
    // Writes every field of record `rid` (padding included); NULL-key rows
    // are never linked and keep zero keys. Inline (`len <= 12`) slices are
    // re-zero-padded so 2-word equality matches `StringSlice::Equals`.
    auto stamp = [&](uint32_t rid, uint16_t salt, bool null_key) noexcept {
      uint8_t* rec = table.Rec(rid);
      std::memset(rec, 0, stride);
      std::memcpy(rec + JitHtProbeStage::kTupleRecNextOff, &kTupleNil,
                  sizeof(kTupleNil));
      std::memcpy(rec + JitHtProbeStage::kTupleRecSaltOff, &salt, sizeof(salt));
      if (null_key) return;
      for (uint32_t k = 0; k < int_words; ++k) {
        std::memcpy(rec + JitHtProbeStage::kTupleRecKeyOff + 8U * k,
                    ptrs[rid] + inline_off[k], sizeof(uint64_t));
      }
      for (uint32_t s = 0; 2U * s < slice_words; ++s) {
        StringSlice sl;
        std::memcpy(&sl, ptrs[rid] + slice_off[s], sizeof(sl));
        if (sl.IsInlined()) sl = StringSlice::MakeInline(sl.View());
        std::memcpy(
            rec + JitHtProbeStage::kTupleRecKeyOff + 8U * (int_words + 2U * s),
            &sl, sizeof(sl));
      }
    };
    auto link = [&](size_t bucket, uint32_t rid) noexcept {
      JitHtProbeStage::TupleDirLink(&table.dir[bucket], table.Rec(rid),
                                    table.Salt(rid), rid);
    };

    const auto& bschema =
        spec.build_left ? spec.left_schema : spec.right_schema;
    bool check_unique = !jc.probe_may_promote_ci;
    if (check_unique) {
      for (const uint8_t ci : jc.build_key_ci) {
        if (ci != 0) {
          check_unique = false;
          break;
        }
      }
    }
    if (check_unique) {
      for (const slot_t bc : bcols) {
        if (bc >= bschema.ColumnCount() ||
            bschema.GetColumn(bc).Type() == ValueType::kDouble ||
            CollationOf(bschema.GetColumn(bc).GetCollation()) ==
                Collation::kCaseInsensitive) {
          check_unique = false;
          break;
        }
      }
    }
    const bool dedup_existence = check_unique && IsExistenceDedupEligible(spec);
    enum class ChainDup : uint8_t { kNone, kExact, kTooDeep };
    auto bucket_chain_dup = [&](uint32_t rid, uint32_t head) -> ChainDup {
      size_t depth = 0;
      const uint16_t rsalt = table.Salt(rid);
      for (uint32_t cur = head; cur != kTupleNil; cur = table.Next(cur)) {
        if (++depth > 16) return ChainDup::kTooDeep;
        if (table.Salt(cur) == rsalt && collection.Layout().IdenticalKeys(
                                            ptrs[rid], ptrs[cur], bkey_cols)) {
          return ChainDup::kExact;
        }
      }
      return ChainDup::kNone;
    };
    auto publish = [&](bool unique) {
      jc.build_tuples.emplace(std::move(collection));
      jc.build_tuple_ptrs = std::move(ptrs);
      table.charged_bytes = grant != nullptr ? charge : 0U;
      jc.tuple_table = std::move(table);
      unreserve.Release();
      jc.tuple_build_keys = std::move(bkey_cols);
      jc.tuple_probe_keys = std::move(pkey_cols);
      jc.tuple_keys_unique = unique;
      jc.tuple_index_ready = true;
    };
    const size_t nblocks = collection.BlockCount();
    const size_t workers = (bn >= 8192 && parallel_dop > 1 && nblocks > 1)
                               ? std::min(parallel_dop, nblocks)
                               : 1;
    if (workers > 1) {
      std::vector<size_t> block_bases(nblocks, 0);
      for (size_t b = 1; b < nblocks; ++b) {
        block_bases[b] = block_bases[b - 1] + collection.RowsInBlock(b - 1);
      }
      // Partition buckets into `nparts` disjoint power-of-two ranges so each
      // partition's directory slots are written without locks.
      size_t nparts = 1;
      while (nparts * 2 <= workers * 2 && nparts * 2 <= nbuckets) {
        nparts <<= 1;
      }
      const size_t part_shift = std::countr_zero(nbuckets / nparts);
      struct BucketEntry {
        uint32_t bucket;
        uint32_t rid;
      };
      std::vector<std::vector<std::vector<BucketEntry>>> staged(workers);
      for (auto& ws : staged) {
        ws.resize(nparts);
      }
      std::atomic<bool> any_null{false};
      std::atomic<bool> gather_failed{false};
      std::atomic<bool> worker_failed{false};
      std::mutex err_mu;
      Status first_err = Status::kSuccess;
      auto record_err = [&](Status st) {
        worker_failed.store(true, std::memory_order_relaxed);
        std::scoped_lock lock(err_mu);
        if (first_err.ok()) {
          first_err = std::move(st);
        }
      };
      const Status hash_st = RunParallelTasks(workers, [&](size_t tid) {
        const Status wst = RunAllocSafe([&]() -> Status {
          const size_t b_lo = (nblocks * tid) / workers;
          const size_t b_hi = (nblocks * (tid + 1)) / workers;
          TileArena blk_arena = MakePipelineWireArena();
          TileView blk;
          std::vector<uint64_t> hashes;
          std::vector<uint8_t> has_null;
          auto& local_parts = staged[tid];
          bool local_null = false;
          for (size_t b = b_lo; b < b_hi; ++b) {
            if (gather_failed.load(std::memory_order_relaxed) ||
                worker_failed.load(std::memory_order_relaxed)) {
              return Status::kSuccess;
            }
            RETURN_IF_FAIL(PollCancel(ctx, b, 0U));
            const size_t row_base = block_bases[b];
            const size_t cnt = collection.RowsInBlock(b);
            blk.Reset();
            blk_arena.Reset();
            if (!collection
                     .GatherRowsToTile(std::span(ptrs).subspan(row_base, cnt),
                                       blk_arena, &blk,
                                       std::span<const size_t>(bkey_cols),
                                       /*copy_strings=*/false)
                     .ok()) {
              gather_failed.store(true, std::memory_order_relaxed);
              return Status::kSuccess;
            }
            hashes.resize(cnt);
            has_null.resize(cnt);
            ooc::HashTupleKeys(blk, key_ordinals, hashes.data(),
                               has_null.data());
            for (size_t i = 0; i < cnt; ++i) {
              const uint32_t rid = static_cast<uint32_t>(row_base + i);
              if (has_null[i] != 0) {
                stamp(rid, 0, /*null_key=*/true);
                local_null = true;
                continue;
              }
              const uint64_t h = hashes[i];
              stamp(rid, HashSpec::Salt16(h), /*null_key=*/false);
              const uint32_t bucket =
                  static_cast<uint32_t>(HashSpec::Bucket(h, mask));
              local_parts[bucket >> part_shift].push_back({bucket, rid});
            }
          }
          if (local_null) {
            any_null.store(true, std::memory_order_relaxed);
          }
          return Status::kSuccess;
        });
        if (!wst.ok()) {
          record_err(wst);
        }
      });
      if (worker_failed.load(std::memory_order_relaxed)) {
        return first_err;
      }
      if (hash_st.ok() && !gather_failed.load(std::memory_order_relaxed)) {
        if (any_null.load(std::memory_order_relaxed)) {
          jc.build_has_null_key = true;
        }
        std::atomic<bool> unique_flag{check_unique};
        std::atomic<uint64_t> dedup_dropped_total{0};
        const Status link_st = RunParallelTasks(nparts, [&](size_t p) {
          size_t seen = 0;
          uint64_t local_dropped = 0;
          for (size_t tid = 0; tid < workers; ++tid) {
            for (const BucketEntry& e : staged[tid][p]) {
              if (worker_failed.load(std::memory_order_relaxed)) return;
              const Status cst = PollCancel(ctx, seen++);
              if (!cst.ok()) {
                record_err(cst);
                return;
              }
              const uint32_t head = table.RawHead(e.bucket);
              if ((dedup_existence ||
                   unique_flag.load(std::memory_order_relaxed)) &&
                  head != kTupleNil) {
                const ChainDup dup = bucket_chain_dup(e.rid, head);
                if (dup == ChainDup::kExact && dedup_existence) {
                  ++local_dropped;
                  continue;
                }
                if (dup != ChainDup::kNone) {
                  unique_flag.store(false, std::memory_order_relaxed);
                }
              }
              link(e.bucket, e.rid);
            }
          }
          if (local_dropped > 0U) {
            dedup_dropped_total.fetch_add(local_dropped,
                                          std::memory_order_relaxed);
          }
        });
        if (worker_failed.load(std::memory_order_relaxed)) {
          return first_err;
        }
        if (link_st.ok()) {
          if (ctx != nullptr) {
            const uint64_t dropped =
                dedup_dropped_total.load(std::memory_order_relaxed);
            if (dropped > 0U) {
              ctx->r14_dedup_dropped_rows.fetch_add(dropped,
                                                    std::memory_order_relaxed);
            }
          }
          publish(unique_flag.load(std::memory_order_relaxed));
          return Status::kSuccess;
        }
      }
      std::fill_n(table.dir.get(), nbuckets, JitHtProbeStage::kTupleDirEmpty);
    }

    std::vector<uint64_t> hashes;
    std::vector<uint8_t> has_null;
    size_t row_base = 0;
    TileArena blk_arena = MakePipelineWireArena();
    TileView blk;
    for (size_t b = 0; b < nblocks; ++b) {
      RETURN_IF_FAIL(PollCancel(ctx, b, 0U));
      const size_t cnt = collection.RowsInBlock(b);
      blk.Reset();
      blk_arena.Reset();
      if (!collection
               .GatherRowsToTile(std::span(ptrs).subspan(row_base, cnt),
                                 blk_arena, &blk,
                                 std::span<const size_t>(bkey_cols),
                                 /*copy_strings=*/false)
               .ok()) {
        jc.build_tuples.emplace(std::move(collection));
        return Status::kSuccess;
      }
      hashes.resize(cnt);
      has_null.resize(cnt);
      ooc::HashTupleKeys(blk, key_ordinals, hashes.data(), has_null.data());
      uint64_t local_dropped = 0;
      for (size_t i = 0; i < cnt; ++i) {
        const uint32_t rid = static_cast<uint32_t>(row_base + i);
        if (has_null[i] != 0) {
          stamp(rid, 0, /*null_key=*/true);
          jc.build_has_null_key = true;
          continue;
        }
        const uint64_t h = hashes[i];
        stamp(rid, HashSpec::Salt16(h), /*null_key=*/false);
        const size_t bucket = HashSpec::Bucket(h, mask);
        const uint32_t head = table.RawHead(bucket);
        if ((dedup_existence || check_unique) && head != kTupleNil) {
          const ChainDup dup = bucket_chain_dup(rid, head);
          if (dup == ChainDup::kExact && dedup_existence) {
            ++local_dropped;
            continue;
          }
          if (dup != ChainDup::kNone) {
            check_unique = false;
          }
        }
        link(bucket, rid);
      }
      if (ctx != nullptr && local_dropped > 0U) {
        ctx->r14_dedup_dropped_rows.fetch_add(local_dropped,
                                              std::memory_order_relaxed);
      }
      row_base += cnt;
    }
    const auto elapsed_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - t_start)
            .count());
    OocQueryScope::RecordSerialWorkNs(elapsed_ns);

    publish(check_unique);
    return Status::kSuccess;
  });
}

Status TryBuildTupleJoinIndex(Ctx* ctx, OocHashJoinContext& jc,
                              size_t mem_bytes, size_t budget) {
  const Spec& spec = jc.spec;
  if (jc.build_tile.has_value() || jc.build_rows.empty() ||
      !JoinCtx::FitsTupleIndex(jc.build_rows.size()) || jc.any_null_safe ||
      (spec.residual_predicate && !jc.tuple_residual)) {
    return Status::kSuccess;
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
    return Status::kSuccess;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  if (bcols.empty() || bcols.size() != pcols.size()) {
    return Status::kSuccess;
  }
  for (uint8_t ci : jc.build_key_ci) {
    if (ci != 0) {
      return Status::kSuccess;
    }
  }
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  if (bschema.ColumnCount() == 0 ||
      !ooc::TupleRowLayout::CanRepresent(bschema)) {
    return Status::kSuccess;
  }
  for (size_t k = 0; k < bcols.size(); ++k) {
    if (bcols[k] >= bschema.ColumnCount() ||
        pcols[k] >= pschema.ColumnCount()) {
      return Status::kSuccess;
    }
    const Column& bc = bschema.GetColumn(bcols[k]);
    const Column& pc = pschema.GetColumn(pcols[k]);
    if (bc.Type() != pc.Type() || bc.IsUnsigned() != pc.IsUnsigned() ||
        bc.GetCollation() != 0 || pc.GetCollation() != 0) {
      return Status::kSuccess;
    }
  }
  ooc::TupleRowLayout layout;
  if (!layout.Initialize(bschema, spec.build_left)) {
    return Status::kSuccess;
  }
  ooc::TupleDataCollection collection(layout);
  TileArena tmp_arena = MakePipelineWireArena();
  TileView tmp;
  // The optional tuple copy coexists with the row index. Charge its blocks
  // (including positions) before appending, or retain the row implementation.
  size_t reserved = 0;
  ScopeExit rollback([&] {
    if (reserved && jc.resident_grant_cache)
      jc.resident_grant_cache->Release(reserved);
  });
  auto append = [&]() {
    const size_t bytes = collection.AppendAllocationBytes(tmp);
    if (WillAdd2Exceed(mem_bytes, reserved, bytes, budget) ||
        (jc.resident_grant_cache && !jc.resident_grant_cache->Reserve(bytes)))
      return false;
    bool appended = false;
    const Status ast = RunAllocSafe([&]() -> Status {
      appended = collection.AppendTile(tmp);
      return Status::kSuccess;
    });
    if (!ast.ok() || !appended) {
      if (jc.resident_grant_cache) jc.resident_grant_cache->Release(bytes);
      return false;
    }
    reserved += bytes;
    return true;
  };
  for (size_t base = 0; base < jc.build_rows.size();
       base += kDefaultVectorSize) {
    RETURN_IF_FAIL(PollCancel(ctx, base, 0U));
    const size_t take =
        std::min<size_t>(kDefaultVectorSize, jc.build_rows.size() - base);
    tmp.Reset();
    tmp_arena.Reset();
    TileBuilder builder;
    ScopeExit abort_b([&]() { builder.Abort(); });
    builder.Reset(tmp_arena, bschema, static_cast<uint32_t>(take),
                  spec.build_left, /*exact_capacity=*/true);
    for (size_t j = 0; j < take; ++j) {
      const size_t i = base + j;
      const Row& r = jc.build_rows[i];
      if (r.Count() != bschema.ColumnCount()) {
        return Status::kSuccess;
      }
      const RowPosition pos = spec.build_left && i < jc.build_positions.size()
                                  ? jc.build_positions[i]
                                  : RowPosition{};
      if (!builder.AppendRow(r, pos).ok()) {
        return Status::kSuccess;
      }
    }
    if (!builder.Finish(&tmp).ok() || !append()) {
      return Status::kSuccess;
    }
  }
  tmp.Reset();
  tmp_arena.ReleaseAll();
  const Status st =
      BuildTupleJoinIndexFromCollection(ctx, jc, std::move(collection));
  if (st.ok()) {
    rollback.Release();
  }
  return st;
}

bool CanProbeTupleBatchWithKeys(const JoinCtx& jc, const TileView& probe_tile,
                                std::span<const size_t> probe_keys) noexcept {
  if (!jc.tuple_index_ready || !jc.build_tuples.has_value() ||
      jc.build_tuple_ptrs.empty() ||
      probe_keys.size() != jc.tuple_build_keys.size()) {
    return false;
  }
  const auto& bl = jc.build_tuples->Layout();
  for (size_t k = 0; k < probe_keys.size(); ++k) {
    const size_t pc = probe_keys[k];
    const size_t bc = jc.tuple_build_keys[k];
    if (pc >= probe_tile.ColumnCount()) {
      return false;
    }
    const TileColumnView& pcol = probe_tile.Col(pc);
    // Only keys are compared with the tuple encoding. Gather preserves
    // the original probe payload, including per-lane collations.
    if (pcol.is_heterogeneous || pcol.has_mixed_collation || pcol.is_json ||
        pcol.collation != Collation::kNone ||
        pcol.encoding == TileEncoding::kRowRef ||
        (pcol.logical_type != ValueType::kNumeric &&
         pcol.phys_type.kind == PhysTypeKind::kBoxedValue)) {
      return false;
    }
    if (pcol.logical_type != ValueType::kNull &&
        (pcol.logical_type != bl.TypeAt(bc) ||
         pcol.IsUnsigned() != bl.IsUnsignedAt(bc))) {
      return false;
    }
  }
  return true;
}

bool CanProbeTupleBatch(const JoinCtx& jc,
                        const TileView& probe_tile) noexcept {
  return CanProbeTupleBatchWithKeys(jc, probe_tile, jc.tuple_probe_keys);
}

// P3-1a: whether every probe key of `probe_tile` can be compared against the
// inline slab record alone (all keys inline, binary untagged probe text).
// Callers fall back to `TupleRowKeysEqual` otherwise.
bool CanCompareTupleInline(const JoinCtx& jc,
                           const TileView& probe_tile) noexcept {
  const auto& tt = jc.tuple_table;
  const size_t nk = jc.tuple_probe_keys.size();
  if (!tt.all_keys_inline || nk == 0 ||
      nk > JitHtProbeStage::kMaxCompositeKeys ||
      nk != jc.tuple_build_keys.size()) {
    return false;
  }
  for (size_t k = 0; k < nk; ++k) {
    const size_t pc = jc.tuple_probe_keys[k];
    if (pc >= probe_tile.ColumnCount()) return false;
    const TileColumnView& col = probe_tile.Col(pc);
    if (col.encoding == TileEncoding::kRowRef || col.is_heterogeneous ||
        col.has_mixed_collation || col.is_json ||
        col.collation != Collation::kNone) {
      return false;
    }
    switch (tt.key_kind[k]) {
      case TupleHashTable::KeyKind::kInt64:
        if ((col.logical_type != ValueType::kInt64 &&
             col.logical_type != ValueType::kDate &&
             col.logical_type != ValueType::kTime) ||
            col.phys_type.kind == PhysTypeKind::kBoxedValue ||
            col.phys_type.kind == PhysTypeKind::kNull) {
          return false;
        }
        break;
      case TupleHashTable::KeyKind::kSlice:
        if (col.logical_type != ValueType::kVarChar ||
            col.phys_type.kind != PhysTypeKind::kSlice16) {
          return false;
        }
        break;
      case TupleHashTable::KeyKind::kNone:
        return false;
    }
  }
  return true;
}

// P3-1a: SQL `=` of probe row `pr` (physical) against slab record `rec`
// without touching the build tuple: INT64 words compare directly, `len <= 12`
// slices compare their two zero-padded words and `len > 12` slices reject on
// length + 4 B prefix before reading the tail. Requires
// `CanCompareTupleInline`. Bit-identical to `TupleRowKeysEqual` there.
bool TupleInlineKeysEqual(const TupleHashTable& tt, const uint8_t* rec,
                          const TileView& probe, uint32_t pr,
                          std::span<const size_t> probe_keys) noexcept {
  if (pr == kNullRowIndex) return false;
  const uint8_t* keys = rec + JitHtProbeStage::kTupleRecKeyOff;
  for (size_t k = 0; k < probe_keys.size(); ++k) {
    const TileColumnView& pcol = probe.Col(probe_keys[k]);
    if (pcol.IsNullPhysical(pr)) return false;
    const uint8_t* w = keys + 8U * tt.key_word[k];
    if (tt.key_kind[k] == TupleHashTable::KeyKind::kInt64) {
      int64_t bv = 0;
      std::memcpy(&bv, w, sizeof(bv));
      if (bv != tile_detail::ReadIntPhysical(pcol, pr)) return false;
      continue;
    }
    StringSlice ps = tile_detail::ReadSlicePhysical(pcol, pr);
    if (ps.IsInlined() && !pcol.repr.slice_zero_padded) {
      ps = StringSlice::MakeInline(ps.View());
    }
    std::array<uint64_t, 2> bw{};
    std::array<uint64_t, 2> pw{};
    std::memcpy(bw.data(), w, sizeof(bw));
    std::memcpy(pw.data(), &ps, sizeof(pw));
    if (bw[0] != pw[0]) return false;
    if (ps.IsInlined()) {
      if (bw[1] != pw[1]) return false;
      continue;
    }
    StringSlice bs;
    std::memcpy(&bs, w, sizeof(bs));
    if (std::memcmp(bs.tail.ptr + 4, ps.tail.ptr + 4, ps.length - 4U) != 0) {
      return false;
    }
  }
  return true;
}

// Encode repeated physical rows once, preserving the exact ordered bag
// as a selection. The source may already have a selection of its own.
// Reuse the match scratch after match accounting; never retain input pages.
StatusOr<bool> ProjectRepeatedRows(const JoinCtx& jc, const TileView& probe,
                                   std::vector<uint32_t>& matches,
                                   JoinOutTile* out) {
  const auto& layout = jc.output_layout;
  const auto& repeat = jc.spec.repeat;
  if (!repeat || repeat->matches.use != HighMultiplicity::Use::kRuns ||
      repeat->axis != 0 || jc.spec.build_left || !layout.build.empty() ||
      layout.probe.empty() || !out->Empty() ||
      matches.size() > kDefaultVectorSize ||
      std::ranges::adjacent_find(matches) == matches.end())
    return false;
  std::array<uint32_t, kDefaultVectorSize> expansion;
  size_t unique = 0;
  for (size_t i = 0; i < matches.size(); ++i) {
    const auto row = matches[i];
    if (unique == 0 || matches[unique - 1] != row) matches[unique++] = row;
    expansion[i] = static_cast<uint32_t>(unique - 1);
  }
  TileView gathered;
  RETURN_IF_FAIL(TileView::GatherInto(
      probe, std::span<const uint32_t>(matches.data(), unique), out->arena,
      &gathered, std::span<const size_t>(layout.probe),
      /*copy_strings=*/true, /*preserve_dict=*/true));
  ASSIGN_OR_RETURN(
      uint32_t*, sel,
      out->arena.AllocTypedPadded<uint32_t>(matches.size(), false));
  std::memcpy(sel, expansion.data(), matches.size() * sizeof(uint32_t));
  gathered.SetSelection(sel, static_cast<uint32_t>(matches.size()));
  RETURN_IF_FAIL(out->AppendTile(std::move(gathered)));
  return true;
}

void SetJoinLayout(const Spec& spec, const std::vector<size_t>& slots,
                   JoinOutputLayout& layout) {
  layout = {};
  layout.slots = slots;
  const size_t left_width = spec.left_schema.ColumnCount();
  for (size_t slot : slots) {
    const bool left = slot < left_width;
    auto& columns = left == spec.build_left ? layout.build : layout.probe;
    columns.push_back(left ? slot : slot - left_width);
  }
}

Status GatherTuplePairs(const JoinCtx& jc, const TileView& probe_tile,
                        std::span<const uint32_t> psel,
                        std::span<const uint8_t* const> bptrs_out,
                        const JoinOutputLayout* layout, TileArena& arena,
                        TileView* out, bool copy_probe_strings) {
  if (psel.size() > TileBuilder::kMaxRows) {
    return StatusError(StatusCode::kTooBigData,
                       "GatherTuplePairs exceeds TileView row limit");
  }
  const TileArena::Watermark mark = arena.Mark();
  ScopeExit rollback([&]() { arena.Rewind(mark); });
  TileView b_out;
  TileView p_out;
  const RowPosition* probe_only_pos = nullptr;
  if (layout) {
    const bool need_build_gather = !layout->build.empty() || jc.spec.build_left;
    if (need_build_gather) {
      RETURN_IF_FAIL(jc.build_tuples->GatherRowsToTile(
          bptrs_out, arena, &b_out, std::span<const size_t>(layout->build),
          /*copy_strings=*/false));
    }
    // TileView::GatherInto treats an empty slot span as "all columns", so
    // skip it when the projection takes zero probe columns.
    if (!layout->probe.empty()) {
      RETURN_IF_FAIL(TileView::GatherInto(
          probe_tile, psel, arena, &p_out,
          std::span<const size_t>(layout->probe), copy_probe_strings,
          /*preserve_dict=*/true));
    } else if (!jc.spec.build_left) {
      RETURN_IF_FAIL(
          GatherPositionsInto(probe_tile, psel, arena, &probe_only_pos));
    }
    // Single-side projections already have columns in `layout->slots` order
    // (see SetJoinLayout), avoiding a `cols` vector allocation and pin copy.
    if (!need_build_gather) {
      if (!layout->probe.empty()) {
        rollback.Release();
        *out = std::move(p_out);
        return Status::kSuccess;
      }
      TileView empty_proj;
      empty_proj.SetColumns(static_cast<uint32_t>(psel.size()), {});
      empty_proj.SetPositions(probe_only_pos);
      rollback.Release();
      *out = std::move(empty_proj);
      return Status::kSuccess;
    }
    if (layout->probe.empty()) {
      if (!jc.spec.build_left) {
        b_out.SetPositions(probe_only_pos);
      }
      rollback.Release();
      *out = std::move(b_out);
      return Status::kSuccess;
    }
    std::vector<TileColumnView> cols;
    RETURN_IF_FAIL(
        RunAllocSafe([&]() { cols.reserve(layout->slots.size()); },
                     "GatherTuplePairs column vector allocation failed"));
    size_t bi = 0, pi = 0;
    for (size_t slot : layout->slots) {
      const bool build =
          (slot < jc.spec.left_schema.ColumnCount()) == jc.spec.build_left;
      cols.push_back(build ? b_out.Col(bi++) : p_out.Col(pi++));
    }
    TileView combined;
    combined.SetColumns(static_cast<uint32_t>(psel.size()), std::move(cols));
    if (jc.spec.build_left) {
      combined.SetPositions(b_out.Positions());
    } else {
      combined.SetPositions(p_out.HasPositions() ? p_out.Positions()
                                                 : probe_only_pos);
    }
    for (const BufferPin& pin : b_out.Pins()) {
      combined.AddPin(pin);
    }
    if (!copy_probe_strings) {
      for (const BufferPin& pin : p_out.Pins()) {
        combined.AddPin(pin);
      }
    }
    rollback.Release();
    *out = std::move(combined);
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(jc.build_tuples->GatherRowsToTile(
      bptrs_out, arena, &b_out, std::nullopt, /*copy_strings=*/false));
  RETURN_IF_FAIL(TileView::GatherInto(probe_tile, psel, arena, &p_out, {},
                                      copy_probe_strings,
                                      /*preserve_dict=*/true));
  std::vector<TileColumnView> cols;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() { cols.reserve(b_out.ColumnCount() + p_out.ColumnCount()); },
      "GatherTuplePairs column vector allocation failed"));
  for (const TileView* part : {jc.spec.build_left ? &b_out : &p_out,
                               jc.spec.build_left ? &p_out : &b_out}) {
    for (size_t i = 0; i < part->ColumnCount(); ++i) {
      cols.push_back(part->Col(i));
    }
  }
  TileView combined;
  combined.SetColumns(static_cast<uint32_t>(psel.size()), std::move(cols));
  if (jc.spec.build_left) {
    combined.SetPositions(b_out.Positions());
  } else {
    combined.SetPositions(p_out.HasPositions() ? p_out.Positions()
                                               : probe_only_pos);
  }
  for (const BufferPin& pin : b_out.Pins()) {
    combined.AddPin(pin);
  }
  if (!copy_probe_strings) {
    for (const BufferPin& pin : p_out.Pins()) {
      combined.AddPin(pin);
    }
  }
  rollback.Release();
  *out = std::move(combined);
  return Status::kSuccess;
}

Status ProbeTupleBatch(
    Ctx* ctx, const JoinCtx& jc, const TileView& probe_chunk, size_t max_rows,
    size_t* rcur, size_t* ccur, std::vector<uint32_t>* psel,
    std::vector<const uint8_t*>* bptrs_out, JoinOutTile* out,
    OocHashProbeStats& stats, std::vector<uint8_t>* build_matched,
    const JoinOutputLayout* layout, PipelineWeights* weights,
    std::vector<uint32_t>* bsel_out, const BuildIdEmitter& id_emitter,
    std::vector<uint64_t>* cached_hashes, std::vector<uint8_t>* cached_has_null,
    bool* hashes_valid, bool allow_slice_jit) {
  if (!jc.tuple_index_ready || *rcur >= probe_chunk.Size() ||
      out->Size() >= max_rows) {
    return Status::kSuccess;
  }
  const size_t n = probe_chunk.Size();
  const auto* residual = jc.tuple_residual.get();
  const size_t cap =
      residual ? std::min<size_t>(max_rows - out->Size(), kDefaultVectorSize)
               : max_rows - out->Size();
  const bool encode = weights && layout && jc.key_mode != KeyMode::kInt64 &&
                      !jc.match_counts.empty() && cap <= weights->values.size();
  const auto& bl = jc.build_tuples->Layout();
  const auto& tt = jc.tuple_table;
  const JoinKind kind = jc.spec.kind;
  const bool is_semi = (kind == JoinKind::kSemi && !jc.spec.build_left);
  const bool is_anti =
      !jc.spec.build_left &&
      (kind == JoinKind::kAnti ||
       (kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_probe_outer = KeepProbeUnmatched(jc.spec);

  const bool emit_ids = (id_emitter.Active() && !encode && !is_semi &&
                         !is_anti && bsel_out != nullptr);
  constexpr uint32_t kNullPadBuildIdx = std::numeric_limits<uint32_t>::max();
  if (*rcur == 0 && *ccur == kNil) {
    *hashes_valid = false;
  }

  psel->clear();
  bptrs_out->clear();
  psel->reserve(std::min(cap, n - *rcur));
  if (!is_semi && !is_anti) {
    bptrs_out->reserve(std::min(cap, n - *rcur));
  }
  if (emit_ids) {
    bsel_out->clear();
    bsel_out->reserve(std::min(cap, n - *rcur));
  }

  uint8_t* const matched_data =
      (build_matched != nullptr && !build_matched->empty())
          ? build_matched->data()
          : nullptr;
  auto mark_matched = [matched_data](uint32_t bi) noexcept {
    if (matched_data != nullptr) {
      std::atomic_ref<uint8_t> slot(matched_data[bi]);
      if (slot.load(std::memory_order_relaxed) == 0) {
        slot.store(1, std::memory_order_relaxed);
      }
    }
  };

  const size_t start_r = *rcur;
  size_t r = start_r;
  uint32_t cur_entry =
      (*ccur == kNil) ? kTupleNil : static_cast<uint32_t>(*ccur);
  uint64_t matched_count = 0;

  // P2-1: compiled composite-key tuple probe (`u128` 2-col int64, multi-col
  // int64, or mixed int64 + dict-code keys) on initial entries (resumed 1:N
  // chains and `encode` fall through to the canonical C++ hash+probe loop).
  const size_t num_keys = jc.tuple_probe_keys.size();
  const bool comp_mode_ok =
      !encode && cur_entry == kTupleNil && !jc.any_null_safe &&
      kind != JoinKind::kMark &&
      !(kind == JoinKind::kNullAwareAnti && jc.build_has_null_key) &&
      num_keys >= 1 && num_keys <= JitHtProbeStage::kMaxCompositeKeys &&
      num_keys == jc.tuple_build_keys.size() && !tt.Empty();
  auto is_tuple_int64 = [](ValueType vt) noexcept {
    return vt == ValueType::kInt64 || vt == ValueType::kDate ||
           vt == ValueType::kTime;
  };
  bool all_int = comp_mode_ok;
  bool use_comp_dict = comp_mode_ok && num_keys >= 2 &&
                       jc.composite_dict_index != nullptr &&
                       jc.composite_dict_index->cols.size() == num_keys;
  uint32_t inline_key_words = 0U;
  for (size_t k = 0; k < num_keys && (all_int || use_comp_dict); ++k) {
    const TileColumnView& pc = probe_chunk.Col(jc.tuple_probe_keys[k]);
    const ValueType bt = bl.TypeAt(jc.tuple_build_keys[k]);
    const bool b_int = is_tuple_int64(bt);
    const bool p_int = is_tuple_int64(pc.logical_type) && b_int;
    if (b_int) ++inline_key_words;
    if (!p_int) all_int = false;
    if (use_comp_dict) {
      const auto& dc = jc.composite_dict_index->cols[k];
      if (!dc.is_dict) {
        if (!p_int) use_comp_dict = false;
      } else {
        const uint8_t cb = pc.meta.dict.code_bytes;
        if (b_int || pc.encoding != TileEncoding::kDict ||
            pc.phys_type.kind != PhysTypeKind::kSlice16 ||
            pc.logical_type != dc.type || pc.collation != Collation::kNone ||
            pc.is_json || pc.has_mixed_collation || pc.is_heterogeneous ||
            pc.data == nullptr || pc.meta.dict.values == nullptr ||
            pc.meta.dict.dict_size == 0 ||
            pc.meta.dict.dict_size >
                OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries ||
            (cb != 1 && cb != 2 && cb != 4)) {
          use_comp_dict = false;
        }
      }
    }
  }
  if (all_int) use_comp_dict = false;
  // Integer kernels compare only the leading INT64 words; P3-1a slice words
  // trail them (pure-INT64 tables have none).
  if (tt.int_words != inline_key_words) {
    all_int = false;
    use_comp_dict = false;
  }
  if (all_int && tt.SliceWords() != 0U) all_int = false;
  const bool inline_cmp = CanCompareTupleInline(jc, probe_chunk);
  // P3-1b: binary VARCHAR / mixed INT64 + VARCHAR keys over the P3-1a slab
  // (every key inline, untagged binary probe text). `allow_slice_jit` is the
  // probe source's `Open()`-time stage-JIT gate.
  const bool use_slice = allow_slice_jit && comp_mode_ok && !all_int &&
                         !use_comp_dict && inline_cmp &&
                         tt.SliceWords() != 0U &&
                         num_keys <= JitHtProbeStage::kMaxSliceKeys;
  using SliceKind = TupleHashTable::KeyKind;
  // Build entry `e` matches logical probe row `lr` under SQL `=`.
  auto keys_equal = [&](uint32_t e, uint32_t lr) noexcept {
    if (inline_cmp) {
      return TupleInlineKeysEqual(tt, tt.Rec(e), probe_chunk,
                                  probe_chunk.MapRow(lr), jc.tuple_probe_keys);
    }
    return ooc::TupleRowKeysEqual(bl, jc.build_tuple_ptrs[e], probe_chunk, lr,
                                  jc.tuple_build_keys, jc.tuple_probe_keys);
  };
  bool jit_done = false;
  if (all_int || use_comp_dict || use_slice) {
    static_assert(kPaxDictCodeMiss == std::numeric_limits<uint32_t>::max());
    const auto kernel =
        all_int ? (num_keys == 2 ? JitHtProbeStage::Kernel::kTupleU128
                                 : JitHtProbeStage::Kernel::kTupleMultiInt64)
        : use_slice ? JitHtProbeStage::Kernel::kTupleSlice
                    : JitHtProbeStage::Kernel::kTupleComposite;
    const auto ht_jit = JitHtProbeStage::Acquire(kernel);
    if (ht_jit) {
      using CM = JitHtProbeStage::CompositeMode;
      const CM cmode =
          is_semi ? CM::kSemi
                  : (is_anti ? (kind == JoinKind::kNullAwareAnti
                                    ? CM::kNullAwareAnti
                                    : CM::kAnti)
                             : (is_probe_outer ? CM::kProbeOuter : CM::kInner));
      std::array<std::vector<uint32_t>, JitHtProbeStage::kMaxCompositeKeys>
          remaps;
      BatchCache remap_cache;
      bool remap_ok = true;
      if (use_comp_dict) {
        size_t need_bytes = 0;
        for (size_t k = 0; k < num_keys; ++k) {
          if (!jc.composite_dict_index->cols[k].is_dict) continue;
          const uint32_t dsz =
              probe_chunk.Col(jc.tuple_probe_keys[k]).meta.dict.dict_size;
          need_bytes += dsz * (sizeof(uint32_t) + sizeof(std::string_view));
        }
        if (ctx != nullptr) {
          remap_cache = BatchCache(&ctx->grant, 0);
          remap_ok = remap_cache.Reserve(need_bytes);
        }
        if (remap_ok) {
          std::vector<std::string_view> pviews;
          const Status rst = RunAllocSafe(
              [&]() {
                for (size_t k = 0; k < num_keys; ++k) {
                  const auto& dc = jc.composite_dict_index->cols[k];
                  if (!dc.is_dict) continue;
                  const TileColumnView& pc =
                      probe_chunk.Col(jc.tuple_probe_keys[k]);
                  const auto* slices =
                      static_cast<const StringSlice*>(pc.meta.dict.values);
                  pviews.resize(pc.meta.dict.dict_size);
                  for (uint32_t i = 0; i < pc.meta.dict.dict_size; ++i) {
                    pviews[i] = slices[i].View();
                  }
                  bool injective = false;
                  if (!BuildPaxDictCodeRemap(pviews, dc.entry_views,
                                             /*case_insensitive=*/false,
                                             &remaps[k], &injective)) {
                    remap_ok = false;
                    break;
                  }
                }
              },
              "composite dict remap failed");
          if (!rst.ok()) remap_ok = false;
        }
      }
      if (remap_ok) {
        bool zero_copy = true;
        for (size_t k = 0; k < num_keys; ++k) {
          const TileColumnView& pc = probe_chunk.Col(jc.tuple_probe_keys[k]);
          if (use_comp_dict && jc.composite_dict_index->cols[k].is_dict) {
            continue;
          }
          const bool slice_key =
              use_slice && tt.key_kind[k] == SliceKind::kSlice;
          const PhysTypeKind want_kind =
              slice_key ? PhysTypeKind::kSlice16 : PhysTypeKind::kI64;
          // `kTupleSlice` compares zero-padded slices; unproven padding is
          // normalized by the decode path below.
          if (pc.encoding != TileEncoding::kFlat ||
              pc.phys_type.kind != want_kind || pc.data == nullptr ||
              (slice_key && !pc.repr.slice_zero_padded)) {
            zero_copy = false;
          }
        }
        // Match K18a `kProbeMicroBufRows` (256 rows). Keep decoded key
        // buffers in grant-tracked heap scratch allocated only when
        // `!zero_copy` so stack stays ~6.2 KiB instead of ~54 KiB with
        // `kMaxCompositeKeys == 16`.
        constexpr size_t kCompWin = 256;
        const size_t dec_win = std::min<size_t>({cap, n - r, kCompWin});
        std::vector<int64_t> dec_vals;
        std::vector<uint32_t> dec_codes;
        std::vector<StringSlice> dec_slices;
        std::array<size_t, JitHtProbeStage::kMaxCompositeKeys> dec_off{};
        bool dec_ok = true;
        if (!zero_copy) {
          size_t int_dec_cols = 0;
          size_t dict_dec_cols = 0;
          size_t slice_dec_cols = 0;
          for (size_t k = 0; k < num_keys; ++k) {
            if (use_comp_dict && jc.composite_dict_index->cols[k].is_dict) {
              dec_off[k] = dict_dec_cols * dec_win;
              ++dict_dec_cols;
            } else if (use_slice && tt.key_kind[k] == SliceKind::kSlice) {
              dec_off[k] = slice_dec_cols * dec_win;
              ++slice_dec_cols;
            } else {
              dec_off[k] = int_dec_cols * dec_win;
              ++int_dec_cols;
            }
          }
          const size_t dec_bytes =
              int_dec_cols * dec_win * sizeof(int64_t) +
              dict_dec_cols * dec_win * sizeof(uint32_t) +
              slice_dec_cols * dec_win * sizeof(StringSlice);
          if (ctx != nullptr) {
            if (!use_comp_dict) {
              remap_cache = BatchCache(&ctx->grant, 0);
            }
            dec_ok = remap_cache.Reserve(dec_bytes);
          }
          if (dec_ok) {
            const Status dst = RunAllocSafe(
                [&]() {
                  if (int_dec_cols > 0) {
                    dec_vals.resize(int_dec_cols * dec_win);
                  }
                  if (dict_dec_cols > 0) {
                    dec_codes.resize(dict_dec_cols * dec_win);
                  }
                  if (slice_dec_cols > 0) {
                    dec_slices.resize(slice_dec_cols * dec_win);
                  }
                },
                "composite probe decode scratch failed");
            if (!dst.ok()) dec_ok = false;
          }
        }
        if (dec_ok) {
          std::array<std::array<uint64_t, (kCompWin + 63) / 64>,
                     JitHtProbeStage::kMaxCompositeKeys>
              dec_nulls;
          std::array<const int64_t*, JitHtProbeStage::kMaxCompositeKeys>
              int_ptrs{};
          std::array<const uint64_t*, JitHtProbeStage::kMaxCompositeKeys>
              null_ptrs{};
          std::array<JitHtProbeStage::CompositeKeyCol,
                     JitHtProbeStage::kMaxCompositeKeys>
              comp_cols{};
          std::array<JitHtProbeStage::SliceKeyCol,
                     JitHtProbeStage::kMaxSliceKeys>
              slice_cols{};
          // P3-1b key `k` reading `data` (record word from the P3-1a layout).
          auto set_slice_col = [&](size_t k, const void* data,
                                   const uint64_t* nbm) {
            if (!use_slice) return;
            const bool is_s = tt.key_kind[k] == SliceKind::kSlice;
            slice_cols[k] = {data, nbm, tt.key_word[k], is_s ? 1U : 0U};
          };
          std::array<uint32_t, kCompWin> fh_p;
          std::array<uint32_t, kCompWin> fh_b;
          std::array<uint32_t, kCompWin> cp;
          std::array<uint32_t, kCompWin> cn;
          const uint32_t* probe_sel = probe_chunk.SelectionData();
          const JitHtProbeStage::TupleTable tview = tt.View();
          const uint8_t* const* bptrs_p = jc.build_tuple_ptrs.data();
          const bool is_pair = !is_semi && !is_anti;
          if (zero_copy) {
            for (size_t k = 0; k < num_keys; ++k) {
              const TileColumnView& pc =
                  probe_chunk.Col(jc.tuple_probe_keys[k]);
              if (use_comp_dict && jc.composite_dict_index->cols[k].is_dict) {
                const auto& dc = jc.composite_dict_index->cols[k];
                comp_cols[k] = {pc.meta.dict.code_bytes,
                                pc.data,
                                pc.HasNulls() ? pc.null_bm : nullptr,
                                remaps[k].data(),
                                pc.meta.dict.dict_size,
                                dc.entry_hashes.data(),
                                dc.build_codes.data()};
              } else {
                int_ptrs[k] = pc.As<int64_t>();
                null_ptrs[k] = pc.HasNulls() ? pc.null_bm : nullptr;
                comp_cols[k] = {8, int_ptrs[k], null_ptrs[k], nullptr,
                                0, nullptr,     nullptr};
                set_slice_col(k, pc.data, null_ptrs[k]);
              }
            }
          }
          while (r < n && psel->size() < cap) {
            const size_t win =
                std::min<size_t>({cap - psel->size(), n - r, kCompWin});
            if (!zero_copy) {
              for (size_t k = 0; k < num_keys; ++k) {
                const TileColumnView& pc =
                    probe_chunk.Col(jc.tuple_probe_keys[k]);
                dec_nulls[k].fill(0);
                const bool all_null =
                    pc.logical_type == ValueType::kNull ||
                    pc.phys_type.kind == PhysTypeKind::kNull ||
                    (pc.encoding == TileEncoding::kConst && pc.const_is_null);
                const bool has_n = pc.HasNulls();
                bool any_n = false;
                const bool is_d =
                    use_comp_dict && jc.composite_dict_index->cols[k].is_dict;
                const bool is_s =
                    use_slice && tt.key_kind[k] == SliceKind::kSlice;
                int64_t* dst_vals =
                    (is_d || is_s) ? nullptr : (dec_vals.data() + dec_off[k]);
                uint32_t* dst_codes =
                    is_d ? (dec_codes.data() + dec_off[k]) : nullptr;
                StringSlice* dst_slices =
                    is_s ? (dec_slices.data() + dec_off[k]) : nullptr;
                for (size_t i = 0; i < win; ++i) {
                  const uint32_t pr =
                      probe_chunk.MapRow(static_cast<uint32_t>(r + i));
                  if (all_null || pr == kNullRowIndex ||
                      (has_n && pc.IsNullPhysical(pr))) {
                    dec_nulls[k][i >> 6U] |= (uint64_t{1} << (i & 63U));
                    any_n = true;
                    continue;
                  }
                  if (is_s) {
                    const StringSlice& sl =
                        tile_detail::ReadSlicePhysical(pc, pr);
                    dst_slices[i] = sl.IsInlined()
                                        ? StringSlice::MakeInline(sl.View())
                                        : sl;
                  } else if (is_d) {
                    const uint8_t cb = pc.meta.dict.code_bytes;
                    dst_codes[i] = cb == 1
                                       ? pc.As<uint8_t>()[pr]
                                       : (cb == 2 ? static_cast<uint32_t>(
                                                        pc.As<uint16_t>()[pr])
                                                  : pc.As<uint32_t>()[pr]);
                  } else {
                    dst_vals[i] = tile_detail::ReadIntPhysical(pc, pr);
                  }
                }
                const uint64_t* nbm = any_n ? dec_nulls[k].data() : nullptr;
                if (is_d) {
                  const auto& dc = jc.composite_dict_index->cols[k];
                  comp_cols[k] = {4,
                                  dst_codes,
                                  nbm,
                                  remaps[k].data(),
                                  pc.meta.dict.dict_size,
                                  dc.entry_hashes.data(),
                                  dc.build_codes.data()};
                } else if (is_s) {
                  set_slice_col(k, dst_slices, nbm);
                } else {
                  int_ptrs[k] = dst_vals;
                  null_ptrs[k] = nbm;
                  comp_cols[k] = {8, int_ptrs[k], nbm,    nullptr,
                                  0, nullptr,     nullptr};
                  set_slice_col(k, dst_vals, nbm);
                }
              }
            }
            const uint32_t* call_sel = zero_copy ? probe_sel : nullptr;
            const size_t call_begin = zero_copy ? r : 0;
            const uint32_t base_off = zero_copy ? 0U : static_cast<uint32_t>(r);
            size_t cont_n = 0;
            uint32_t* out_b = is_pair ? fh_b.data() : nullptr;
            uint32_t* out_cp = is_pair ? cp.data() : nullptr;
            uint32_t* out_cn = is_pair ? cn.data() : nullptr;
            size_t* out_cc = is_pair ? &cont_n : nullptr;
            size_t fh_n = 0;
            if (kernel == JitHtProbeStage::Kernel::kTupleU128) {
              fh_n = ht_jit->ProbeTupleU128(
                  cmode, tview, int_ptrs[0], null_ptrs[0], int_ptrs[1],
                  null_ptrs[1], call_sel, call_begin, win, fh_p.data(), out_b,
                  out_cp, out_cn, out_cc);
            } else if (kernel == JitHtProbeStage::Kernel::kTupleMultiInt64) {
              fh_n = ht_jit->ProbeTupleMultiInt64(
                  cmode, tview, static_cast<uint32_t>(num_keys),
                  int_ptrs.data(), null_ptrs.data(), call_sel, call_begin, win,
                  fh_p.data(), out_b, out_cp, out_cn, out_cc);
            } else if (kernel == JitHtProbeStage::Kernel::kTupleSlice) {
              fh_n = ht_jit->ProbeTupleSlice(
                  cmode, tview, slice_cols.data(),
                  static_cast<uint32_t>(num_keys), call_sel, call_begin, win,
                  fh_p.data(), out_b, out_cp, out_cn, out_cc);
            } else {
              fh_n = ht_jit->ProbeTupleComposite(
                  cmode, tview, comp_cols.data(),
                  static_cast<uint32_t>(num_keys), call_sel, call_begin, win,
                  fh_p.data(), out_b, out_cp, out_cn, out_cc);
            }
            if (fh_n == SIZE_MAX) return Status::kCorrupt;
            ++stats.jit_probe_batches;
            if (fh_n == 0) {
              stats.ht_probe_llvm_rows += win;
              r += win;
              continue;
            }
            if (!is_pair) {
              const size_t base = psel->size();
              psel->resize(base + fh_n);
              uint32_t* __restrict p_dst = psel->data() + base;
              if (base_off == 0U) {
                std::memcpy(p_dst, fh_p.data(), fh_n * sizeof(uint32_t));
              } else {
                for (size_t k = 0; k < fh_n; ++k) {
                  p_dst[k] = fh_p[k] + base_off;
                }
              }
              matched_count += fh_n;
              stats.ht_probe_llvm_rows += win;
              r += win;
              continue;
            }
            if (cont_n == 0) {
              const size_t base = psel->size();
              const size_t next_sz = base + fh_n;
              psel->resize(next_sz);
              bptrs_out->resize(next_sz);
              uint32_t* __restrict p_dst = psel->data() + base;
              const uint8_t** __restrict b_dst = bptrs_out->data() + base;
              if (base_off == 0U) {
                std::memcpy(p_dst, fh_p.data(), fh_n * sizeof(uint32_t));
              } else {
                for (size_t k = 0; k < fh_n; ++k) {
                  p_dst[k] = fh_p[k] + base_off;
                }
              }
              uint32_t* __restrict id_dst = nullptr;
              if (emit_ids) {
                bsel_out->resize(next_sz);
                id_dst = bsel_out->data() + base;
              }
              if (!is_probe_outer) {
                for (size_t k = 0; k < fh_n; ++k) {
                  b_dst[k] = bptrs_p[fh_b[k]];
                }
                if (emit_ids) {
                  std::memcpy(id_dst, fh_b.data(), fh_n * sizeof(uint32_t));
                }
                if (matched_data != nullptr) {
                  for (size_t k = 0; k < fh_n; ++k) {
                    mark_matched(fh_b[k]);
                  }
                }
                matched_count += fh_n;
              } else {
                for (size_t k = 0; k < fh_n; ++k) {
                  const uint32_t e0 = fh_b[k];
                  if (e0 == kTupleNil) {
                    b_dst[k] = nullptr;
                    if (emit_ids) id_dst[k] = kNullPadBuildIdx;
                    continue;
                  }
                  b_dst[k] = bptrs_p[e0];
                  if (emit_ids) id_dst[k] = e0;
                  mark_matched(e0);
                  ++matched_count;
                }
              }
              stats.ht_probe_llvm_rows += win;
              r += win;
              continue;
            }
            const size_t extra =
                std::min<size_t>(cap - psel->size(), fh_n + cont_n);
            RETURN_IF_FAIL(RunAllocSafe(
                [&]() {
                  ReserveGeometric(*psel, extra);
                  ReserveGeometric(*bptrs_out, extra);
                  if (emit_ids) ReserveGeometric(*bsel_out, extra);
                },
                "composite probe output reserve failed"));
            size_t consumed = win;
            size_t ci = 0;
            for (size_t k = 0; k < fh_n; ++k) {
              const uint32_t pr = fh_p[k] + base_off;
              if (psel->size() >= cap) {
                consumed = static_cast<size_t>(pr) - r;
                cur_entry = kTupleNil;
                break;
              }
              const uint32_t e0 = fh_b[k];
              psel->push_back(pr);
              if (e0 == kTupleNil) {
                bptrs_out->push_back(nullptr);
                if (emit_ids) bsel_out->push_back(kNullPadBuildIdx);
                continue;
              }
              bptrs_out->push_back(bptrs_p[e0]);
              if (emit_ids) bsel_out->push_back(e0);
              mark_matched(e0);
              ++matched_count;
              if (ci < cont_n && (cp[ci] + base_off) == pr) {
                uint32_t ce = cn[ci++];
                // `e0` already matched `pr` under exact non-CI equality, so its
                // stored salt equals `HashSpec::Salt16(hash(pr))`.
                const uint16_t ws = tt.Salt(e0);
                while (ce != kTupleNil && psel->size() < cap) {
                  if (tt.Salt(ce) == ws && keys_equal(ce, pr)) {
                    psel->push_back(pr);
                    bptrs_out->push_back(bptrs_p[ce]);
                    if (emit_ids) bsel_out->push_back(ce);
                    mark_matched(ce);
                    ++matched_count;
                  }
                  ce = tt.Next(ce);
                }
                if (ce != kTupleNil) {
                  consumed = static_cast<size_t>(pr) - r;
                  cur_entry = ce;
                  break;
                }
              }
            }
            stats.ht_probe_llvm_rows += consumed;
            r += consumed;
            if (cur_entry != kTupleNil) break;
          }
          jit_done = true;
        }
      }
    }
  }

  const uint64_t* hashes = nullptr;
  const uint8_t* has_null = nullptr;
  if (!jit_done) {
    if (!*hashes_valid || cached_hashes->size() != n ||
        cached_has_null->size() != n) {
      cached_hashes->resize(n);
      cached_has_null->resize(n);
      ooc::HashTupleKeys(probe_chunk, jc.tuple_probe_keys,
                         cached_hashes->data(), cached_has_null->data());
      *hashes_valid = true;
    }
    hashes = cached_hashes->data();
    has_null = cached_has_null->data();
  }

  while (!jit_done && r < n && psel->size() < cap) {
    if (has_null[r] != 0) {
      if (is_anti) {
        if (kind == JoinKind::kAnti) {
          psel->push_back(static_cast<uint32_t>(r));
          ++matched_count;
        }
      } else if (is_probe_outer) {
        psel->push_back(static_cast<uint32_t>(r));
        bptrs_out->push_back(nullptr);
        if (emit_ids) {
          bsel_out->push_back(kNullPadBuildIdx);
        }
      }
      ++r;
      cur_entry = kTupleNil;
      continue;
    }
    const uint64_t h = hashes[r];
    const uint16_t salt = HashSpec::Salt16(h);
    const bool resumed = (cur_entry != kTupleNil);
    if (!resumed) {
      cur_entry = tt.Head(h);
    }
    if (is_semi || is_anti) {
      bool found = false;
      while (cur_entry != kTupleNil) {
        if (tt.Salt(cur_entry) == salt &&
            keys_equal(cur_entry, static_cast<uint32_t>(r))) {
          found = true;
          break;
        }
        cur_entry = tt.Next(cur_entry);
      }
      if ((is_semi && found) || (is_anti && !found)) {
        psel->push_back(static_cast<uint32_t>(r));
        ++matched_count;
      }
      ++r;
      cur_entry = kTupleNil;
      continue;
    }
    // A hash bucket can contain unrelated keys, even with the same salt.
    // Only a proven identical bucket permits skipping its links.
    if (encode && cur_entry != kTupleNil && jc.match_counts[cur_entry]) {
      if (tt.Salt(cur_entry) == salt &&
          keys_equal(cur_entry, static_cast<uint32_t>(r))) {
        const auto count = jc.match_counts[cur_entry];
        weights->values[psel->size()] = count;
        matched_count += count;
        psel->push_back(static_cast<uint32_t>(r));
      }
      ++r;
      cur_entry = kTupleNil;
      continue;
    }
    // Inner / probe-outer join: emit all matching build tuples up to `cap`.
    bool matched = resumed;
    while (cur_entry != kTupleNil && psel->size() < cap) {
      if (tt.Salt(cur_entry) == salt &&
          keys_equal(cur_entry, static_cast<uint32_t>(r))) {
        psel->push_back(static_cast<uint32_t>(r));
        if (encode)
          weights->values[psel->size() - 1] = 1;
        else {
          bptrs_out->push_back(jc.build_tuple_ptrs[cur_entry]);
          if (emit_ids) {
            bsel_out->push_back(cur_entry);
          }
        }
        mark_matched(cur_entry);
        ++matched_count;
        matched = true;
      }
      cur_entry = tt.Next(cur_entry);
    }
    if (cur_entry == kTupleNil) {
      if (is_probe_outer && !matched) {
        psel->push_back(static_cast<uint32_t>(r));
        bptrs_out->push_back(nullptr);
        if (emit_ids) {
          bsel_out->push_back(kNullPadBuildIdx);
        }
      }
      ++r;
    }
  }
  *rcur = r;
  *ccur = (cur_entry == kTupleNil) ? kNil : static_cast<size_t>(cur_entry);

  // Only inner joins can discard a candidate without tracking unmatched
  // rows. Evaluate on the matching pairs in chain order before copying
  // payload columns. Both selections remain aligned across batch splits.
  if (residual && !psel->empty()) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    const auto* stage =
        std::get_if<LambProjectionStage::Bound>(&residual->program);
    if (!stage) return Status::kCorrupt;
    BatchCache scratch;
    // Charge numeric gather, selection, and interpreter scratch for the
    // actual candidates, including the checked-kernel error path.
    const auto rows = psel->size();
    const auto per_column = 2 * (sizeof(TileColumnView) + sizeof(ZoneMap)) +
                            sizeof(ValueType) + sizeof(uint64_t) +
                            rows * (sizeof(int64_t) + sizeof(uint8_t));
    const auto bytes =
        residual->layout.slots.size() * per_column +
        rows * (3 * sizeof(RowPosition) + sizeof(uint32_t)) +
        stage->stage.program.code.size() * (sizeof(Value) + sizeof(uint32_t)) +
        stage->stage.inputs.size() * sizeof(LambScalar::Input);
    if (ctx) scratch = BatchCache(&ctx->grant, 0);
    const bool replay =
        !ctx || ctx->grant.SpillRequested() || !scratch.Reserve(bytes);
    size_t dst = 0;
    auto retain = [&](size_t src) {
      (*psel)[dst] = (*psel)[src];
      (*bptrs_out)[dst] = (*bptrs_out)[src];
      if (emit_ids) {
        (*bsel_out)[dst] = (*bsel_out)[src];
      }
      ++dst;
    };
    if (replay) {
      // Strict ON evaluation also applies to the one-pair low-credit path.
      TileArena pair_arena(nullptr, TileArenaBilling::kExternallyAccounted,
                           1024);
      TileView pair;
      for (size_t src = 0; src < psel->size(); ++src) {
        pair.Reset();
        pair_arena.Reset();
        RETURN_IF_FAIL(GatherTuplePairs(
            jc, probe_chunk, std::span(*psel).subspan(src, 1),
            std::span(*bptrs_out).subspan(src, 1), &residual->layout,
            pair_arena, &pair, /*copy_probe_strings=*/false));
        ASSIGN_OR_RETURN(Value, value,
                         jc.spec.residual_predicate->TryEvaluate(
                             pair.RowAt(0), residual->schema));
        if (relational_detail::Truthy(value)) retain(src);
      }
    } else {
      // `scratch` already reserved the stage candidate bytes on `ctx->grant`.
      TileArena res_arena = MakePipelineWireArena();
      TileView inputs;
      RETURN_IF_FAIL(GatherTuplePairs(jc, probe_chunk, *psel, *bptrs_out,
                                      &residual->layout, res_arena, &inputs,
                                      /*copy_probe_strings=*/false));
      // Gather order fixes the integer-slot mapping. Only compact after
      // every candidate has passed strict ON evaluation.
      std::vector<uint32_t> selected;
      const auto result =
          SelectStageRows(ctx, inputs, residual->schema, *stage,
                          residual->selection, residual->threshold, selected);
      if (!result.HasValue()) return result.GetStatus();
      for (auto src : selected) retain(src);
    }
    psel->resize(dst);
    bptrs_out->resize(dst);
    if (emit_ids) {
      bsel_out->resize(dst);
    }
    matched_count = dst;
  }
  stats.actual_probe_rows += r - start_r;
  stats.join_matches += matched_count;
  if (psel->empty()) {
    return Status::kSuccess;
  }
  if (is_semi || is_anti) {
    return out->AppendGather(probe_chunk, *psel, std::nullopt,
                             /*copy_strings=*/true);
  }
  if (encode) {
    weights->size = psel->size();
    return out->AppendGather(probe_chunk, *psel,
                             std::span<const size_t>(layout->probe),
                             /*copy_strings=*/true);
  }
  auto flush_tuple_ids = [&]() {
    if (!emit_ids) return;
    bool ok = true;
    const size_t base = id_emitter.out->size();
    for (const uint32_t bi : *bsel_out) {
      if (bi == kNullPadBuildIdx) {
        if (!id_emitter.CanPadNull()) {
          ok = false;
          break;
        }
        id_emitter.out->push_back(id_emitter.PadId());
      } else {
        id_emitter.out->push_back(id_emitter.Map(bi));
      }
    }
    if (!ok) {
      id_emitter.out->resize(base);
    }
  };
  if (layout) {
    ASSIGN_OR_RETURN(bool, repeated,
                     ProjectRepeatedRows(jc, probe_chunk, *psel, out));
    if (repeated) {
      flush_tuple_ids();
      return Status::kSuccess;
    }
  }
  TileView gathered;
  RETURN_IF_FAIL(GatherTuplePairs(jc, probe_chunk, *psel, *bptrs_out, layout,
                                  out->arena, &gathered,
                                  /*copy_probe_strings=*/true));
  RETURN_IF_FAIL(out->AppendTile(std::move(gathered)));
  flush_tuple_ids();
  return Status::kSuccess;
}

bool ShouldCountSmallBuildRf(const JoinCtx& jc) noexcept {
  return jc.small_build_runtime_filter && !jc.dynamic_filter_published &&
         jc.runtime_filter == nullptr && jc.spec.kind == JoinKind::kInner;
}

uint8_t CollationTag(Collation c) noexcept {
  switch (c) {
    case Collation::kNone:
      return 0;
    case Collation::kBinary:
      return 1;
    case Collation::kCaseInsensitive:
      return 2;
  }
  return 0;
}

bool IsDictCodeJoinEligibleSpec(const JoinCtx& jc) noexcept {
  const Spec& spec = jc.spec;
  if (jc.any_null_safe || spec.residual_predicate != nullptr) {
    return false;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  if (bcols.size() != 1 || pcols.size() != 1) {
    return false;
  }
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  if (bcols[0] >= bschema.ColumnCount() || pcols[0] >= pschema.ColumnCount()) {
    return false;
  }
  const ValueType btype = bschema.GetColumn(bcols[0]).Type();
  const ValueType ptype = pschema.GetColumn(pcols[0]).Type();
  if (btype != ptype ||
      (btype != ValueType::kVarChar && btype != ValueType::kBytes)) {
    return false;
  }
  const bool is_semi = (spec.kind == JoinKind::kSemi && !spec.build_left);
  const bool is_anti =
      !spec.build_left &&
      (spec.kind == JoinKind::kAnti ||
       (spec.kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_outer =
      (spec.kind == JoinKind::kLeftOuter ||
       spec.kind == JoinKind::kRightOuter || spec.kind == JoinKind::kFullOuter);
  return spec.kind == JoinKind::kInner || is_semi || is_anti || is_outer;
}

void ReleaseBuildDictSnapshot(OocHashBuildSink::BuildDictSnapshot* snap,
                              size_t* mem_bytes, BatchCache* cache) noexcept {
  if (snap == nullptr) return;
  if (snap->entries_charged_bytes > 0) {
    if (mem_bytes != nullptr) {
      *mem_bytes = *mem_bytes >= snap->entries_charged_bytes
                       ? (*mem_bytes - snap->entries_charged_bytes)
                       : 0;
    }
    if (cache != nullptr) {
      cache->Release(snap->entries_charged_bytes);
    }
    snap->entries_charged_bytes = 0;
  }
  FreeContainer(snap->entries);
}

void ObserveBuildDictTile(const JoinCtx& jc, const TileView& input,
                          OocHashBuildSink::BuildDictSnapshot* snap,
                          size_t* mem_bytes, size_t budget,
                          BatchCache* cache) noexcept {
  using State = OocHashBuildSink::BuildDictSnapshot::State;
  if (snap == nullptr || snap->state == State::kMixed || input.Empty()) {
    return;
  }
  if (!IsDictCodeJoinEligibleSpec(jc)) {
    ReleaseBuildDictSnapshot(snap, mem_bytes, cache);
    snap->state = State::kMixed;
    return;
  }
  const slot_t bcol_slot = BuildCols(jc.spec)[0];
  if (bcol_slot >= input.ColumnCount()) {
    ReleaseBuildDictSnapshot(snap, mem_bytes, cache);
    snap->state = State::kMixed;
    return;
  }
  const TileColumnView& bcol = input.Col(bcol_slot);
  const uint8_t cb = bcol.meta.dict.code_bytes;
  const bool dict_ok =
      bcol.encoding == TileEncoding::kDict &&
      bcol.phys_type.kind == PhysTypeKind::kSlice16 && !bcol.is_heterogeneous &&
      !bcol.is_json && !bcol.has_mixed_collation &&
      bcol.meta.dict.dict_id != 0 && bcol.meta.dict.gen != 0 &&
      bcol.meta.dict.dict_size > 0 &&
      bcol.meta.dict.dict_size <=
          OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries &&
      bcol.meta.dict.values != nullptr && (cb == 1 || cb == 2 || cb == 4);
  if (!dict_ok) {
    ReleaseBuildDictSnapshot(snap, mem_bytes, cache);
    snap->state = State::kMixed;
    return;
  }
  if (snap->state == State::kSingleDict) {
    if (snap->dict_id == bcol.meta.dict.dict_id &&
        snap->dict_gen == bcol.meta.dict.gen &&
        snap->dict_size == bcol.meta.dict.dict_size && snap->code_bytes == cb &&
        snap->collation == bcol.collation &&
        snap->value_type == bcol.logical_type) {
      return;
    }
    ReleaseBuildDictSnapshot(snap, mem_bytes, cache);
    snap->state = State::kMixed;
    return;
  }
  const auto* slices = static_cast<const StringSlice*>(bcol.meta.dict.values);
  const uint32_t dsz = bcol.meta.dict.dict_size;
  size_t total_str_bytes = 0;
  for (uint32_t i = 0; i < dsz; ++i) {
    total_str_bytes += slices[i].length;
    if (total_str_bytes >
        OocHashJoinContext::DictCodeJoinIndex::kMaxCapturedEntryBytes) {
      snap->state = State::kMixed;
      return;
    }
  }
  const size_t charge =
      dsz * sizeof(std::string) + total_str_bytes + size_t{64};
  if (budget > 0 && mem_bytes != nullptr &&
      WillAddExceed(*mem_bytes, charge, budget)) {
    snap->state = State::kMixed;
    return;
  }
  if (cache != nullptr && !cache->Reserve(charge)) {
    snap->state = State::kMixed;
    return;
  }
  std::vector<std::string> copied;
  const Status st = RunAllocSafe(
      [&]() {
        copied.reserve(dsz);
        for (uint32_t i = 0; i < dsz; ++i) {
          copied.emplace_back(slices[i].View());
        }
      },
      "dict join build snapshot alloc failed");
  if (!st.ok()) {
    if (cache != nullptr) {
      cache->Release(charge);
    }
    snap->state = State::kMixed;
    return;
  }
  if (mem_bytes != nullptr) {
    *mem_bytes += charge;
  }
  snap->state = State::kSingleDict;
  snap->dict_id = bcol.meta.dict.dict_id;
  snap->dict_gen = bcol.meta.dict.gen;
  snap->dict_size = dsz;
  snap->code_bytes = cb;
  snap->collation = bcol.collation;
  snap->value_type = bcol.logical_type;
  snap->entries = std::move(copied);
  snap->entries_charged_bytes = charge;
}

Status BuildDictCodeJoinIndex(PipelineContext* ctx, OocHashJoinContext& jc,
                              OocHashBuildSink::BuildDictSnapshot* build_dict,
                              size_t* mem_bytes, size_t budget) {
  const ScopeExit cleanup_snap([&]() noexcept {
    ReleaseBuildDictSnapshot(build_dict, mem_bytes,
                             jc.resident_grant_cache.get());
  });
  if (jc.spilled || !IsDictCodeJoinEligibleSpec(jc)) {
    return Status::kSuccess;
  }
  const bool use_tuples = jc.tuple_index_ready && jc.build_tuples.has_value() &&
                          !jc.build_tuple_ptrs.empty();
  const bool use_rows = !use_tuples && !jc.build_rows.empty();
  if (!use_tuples && !use_rows) {
    return Status::kSuccess;
  }
  const size_t bn =
      use_tuples ? jc.build_tuple_ptrs.size() : jc.build_rows.size();
  if (bn == 0 || bn >= static_cast<size_t>(kTupleNil)) {
    return Status::kSuccess;
  }
  const Spec& spec = jc.spec;
  const slot_t bcol = BuildCols(spec)[0];
  const slot_t pcol = ProbeCols(spec)[0];
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  const ValueType btype = bschema.GetColumn(bcol).Type();
  const Collation b_schema_coll =
      CollationOf(bschema.GetColumn(bcol).GetCollation());
  const Collation p_schema_coll =
      CollationOf(pschema.GetColumn(pcol).GetCollation());
  if ((b_schema_coll == Collation::kBinary &&
       p_schema_coll == Collation::kCaseInsensitive) ||
      (b_schema_coll == Collation::kCaseInsensitive &&
       p_schema_coll == Collation::kBinary)) {
    return Status::kSuccess;
  }
  const bool ci = btype == ValueType::kVarChar &&
                  (b_schema_coll == Collation::kCaseInsensitive ||
                   p_schema_coll == Collation::kCaseInsensitive ||
                   (!jc.build_key_ci.empty() && jc.build_key_ci[0] != 0));
  const ooc::TupleRowLayout* bl =
      use_tuples ? &jc.build_tuples->Layout() : nullptr;
  if (use_tuples && (bcol >= bl->ColumnCount() || bl->TypeAt(bcol) != btype)) {
    return Status::kSuccess;
  }

  bool plain_build = use_tuples;  // Tuples hold untagged text only.
  bool binary_build = false;
  auto read_build_key = [&](size_t bi, bool* is_null, StringSlice* slice_buf,
                            std::string_view* sv_out) -> bool {
    *is_null = false;
    if (use_tuples) {
      const uint8_t* ptr = jc.build_tuple_ptrs[bi];
      if (ooc::TupleRowLayout::IsNullBit(ptr, bcol)) {
        *is_null = true;
        return true;
      }
      // Copy into caller-owned `slice_buf` so inlined slices (<= 12 bytes)
      // remain valid after returning `sv_out`, while keeping unaligned access
      // free of UB.
      std::memcpy(slice_buf, ptr + bl->OffsetAt(bcol), sizeof(*slice_buf));
      *sv_out = slice_buf->View();
      return true;
    }
    const Row& row = jc.build_rows[bi];
    if (bcol >= row.Count()) return false;
    const Value& v = row[bcol];
    if (v.IsNull()) {
      *is_null = true;
      return true;
    }
    if (v.type != btype || v.IsJson() || (!ci && v.IsCaseInsensitive())) {
      return false;
    }
    plain_build |= !v.IsCaseInsensitive();
    binary_build |= CollationOf(v) == Collation::kBinary;
    *sv_out = v.value.varchar_value;
    return true;
  };

  constexpr uint32_t kMaxEntries =
      OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries;
  constexpr size_t kMaxEntryBytes =
      OocHashJoinContext::DictCodeJoinIndex::kMaxCapturedEntryBytes;
  std::vector<std::string> entries;
  size_t entry_str_bytes = 0;
  bool single_source_dict = false;
  uint64_t dict_id = 0;
  uint64_t dict_gen = 0;
  uint8_t code_bytes = 1;
  uint8_t coll_tag =
      ci ? uint8_t{2}
         : (btype == ValueType::kBytes ? uint8_t{1}
                                       : CollationTag(b_schema_coll));

  if (build_dict != nullptr &&
      build_dict->state ==
          OocHashBuildSink::BuildDictSnapshot::State::kSingleDict &&
      !build_dict->entries.empty() &&
      build_dict->entries.size() <= kMaxEntries && build_dict->dict_id != 0 &&
      build_dict->dict_gen != 0 && build_dict->value_type == btype && !ci &&
      build_dict->collation == Collation::kNone) {
    // Verify pairwise distinctness and bounded string bytes before allowing
    // kDirectCodeCompare.
    std::unordered_set<std::string_view> uniq;
    bool distinct_ok = true;
    size_t snap_str_bytes = 0;
    const Status st = RunAllocSafe(
        [&]() {
          uniq.reserve(build_dict->entries.size());
          for (const std::string& e : build_dict->entries) {
            if (e.size() > kMaxEntryBytes ||
                snap_str_bytes > kMaxEntryBytes - e.size() ||
                !uniq.emplace(e).second) {
              distinct_ok = false;
              break;
            }
            snap_str_bytes += e.size();
          }
        },
        "dict join build distinct check failed");
    if (st.ok() && distinct_ok) {
      entries = std::move(build_dict->entries);
      entry_str_bytes = snap_str_bytes;
      single_source_dict = true;
      dict_id = build_dict->dict_id;
      dict_gen = build_dict->dict_gen;
      code_bytes = build_dict->code_bytes;
      coll_tag = CollationTag(build_dict->collation);
    }
  }
  ReleaseBuildDictSnapshot(build_dict, mem_bytes,
                           jc.resident_grant_cache.get());

  auto sat_add = [](size_t a, size_t b) noexcept {
    return a > SIZE_MAX - b ? SIZE_MAX : (a + b);
  };
  auto calc_idx_bytes = [&](size_t entry_count, size_t str_bytes) noexcept {
    const size_t entry_bytes =
        sat_add(entry_count * (sizeof(std::string) + sizeof(std::string_view)),
                str_bytes);
    const size_t chain_bytes = (entry_count * 2 + bn) * sizeof(uint32_t);
    return sat_add(sizeof(OocHashJoinContext::DictCodeJoinIndex),
                   sat_add(entry_bytes, chain_bytes));
  };
  const size_t cur_mem = mem_bytes != nullptr ? *mem_bytes : 0;
  const size_t min_idx_bytes = calc_idx_bytes(entries.size(), entry_str_bytes);
  if (budget > 0 && WillAddExceed(cur_mem, min_idx_bytes, budget)) {
    return Status::kSuccess;
  }
  size_t reserved_bytes = 0;
  ScopeExit release_reserved([&]() noexcept {
    if (reserved_bytes > 0 && jc.resident_grant_cache != nullptr) {
      jc.resident_grant_cache->Release(reserved_bytes);
    }
  });
  if (jc.resident_grant_cache != nullptr) {
    if (!jc.resident_grant_cache->Reserve(min_idx_bytes)) {
      return Status::kSuccess;
    }
    reserved_bytes = min_idx_bytes;
  }

  std::unordered_map<std::string, uint32_t> str_to_code;
  bool has_null = jc.build_has_null_key;
  std::vector<uint32_t> row_codes;
  Status cancel_st = Status::kSuccess;
  const Status scan_st = RunAllocSafe(
      [&]() -> Status {
        if (single_source_dict) {
          str_to_code.reserve(entries.size());
          for (uint32_t c = 0; c < entries.size(); ++c) {
            str_to_code.emplace(entries[c], c);
          }
        }
        row_codes.assign(bn, kTupleNil);
        std::string folded;
        const size_t max_raw_sv = ci ? (kMaxEntryBytes * 4) : kMaxEntryBytes;
        for (size_t bi = 0; bi < bn; ++bi) {
          if ((bi & 4095U) == 0 && ctx != nullptr) {
            const Status cst = ctx->CheckCancelled();
            if (!cst.ok()) {
              cancel_st = cst;
              return cst;
            }
          }
          bool is_null = false;
          StringSlice slice_buf{};
          std::string_view sv;
          if (!read_build_key(bi, &is_null, &slice_buf, &sv)) {
            return Status::kInvalidArgument;
          }
          if (is_null) {
            has_null = true;
            continue;
          }
          if (sv.size() > max_raw_sv) {
            return Status::kInvalidArgument;
          }
          if (ci) {
            folded = FoldCaseForCollation(sv);
          } else {
            folded.assign(sv.data(), sv.size());
          }
          auto it = str_to_code.find(folded);
          if (it == str_to_code.end()) {
            if (single_source_dict || entries.size() >= kMaxEntries ||
                folded.size() > kMaxEntryBytes ||
                entry_str_bytes > kMaxEntryBytes - folded.size()) {
              return Status::kInvalidArgument;
            }
            const size_t next_str_bytes = entry_str_bytes + folded.size();
            const size_t next_total_bytes =
                calc_idx_bytes(entries.size() + 1, next_str_bytes);
            if (budget > 0 &&
                WillAddExceed(cur_mem, next_total_bytes, budget)) {
              return Status::kInvalidArgument;
            }
            if (next_total_bytes > reserved_bytes &&
                jc.resident_grant_cache != nullptr) {
              const size_t delta = next_total_bytes - reserved_bytes;
              if (!jc.resident_grant_cache->Reserve(delta)) {
                return Status::kInvalidArgument;
              }
              reserved_bytes = next_total_bytes;
            }
            const uint32_t next_code = static_cast<uint32_t>(entries.size());
            entries.push_back(folded);
            entry_str_bytes = next_str_bytes;
            it = str_to_code.emplace(std::move(folded), next_code).first;
          }
          row_codes[bi] = it->second;
        }
        return Status::kSuccess;
      },
      "dict join index scan failed");
  FreeContainer(str_to_code);
  if (!cancel_st.ok()) {
    return cancel_st;
  }
  if (!scan_st.ok() || entries.empty()) {
    return Status::kSuccess;
  }

  if (!single_source_dict) {
    dict_id = NextTileDictId();
    dict_gen = 1;
    code_bytes = entries.size() <= 256 ? 1 : 2;
  }
  const CodecDesc build_codec = BindTlcsCodecDesc(
      TlcsColumnEncoding::kNarrowDict, TlcsDictKind::kCompleteNarrow, btype,
      BlockVisibility::kAllVisible, /*is_unsigned=*/false, has_null,
      static_cast<uint8_t>(code_bytes * 8U), coll_tag, dict_id, dict_gen,
      static_cast<uint32_t>(entries.size()));
  if (!CodecBoundaryValid(build_codec)) {
    return Status::kSuccess;
  }

  const size_t total_idx_bytes =
      calc_idx_bytes(entries.size(), entry_str_bytes);
  if (budget > 0 && WillAddExceed(cur_mem, total_idx_bytes, budget)) {
    return Status::kSuccess;
  }
  if (total_idx_bytes > reserved_bytes && jc.resident_grant_cache != nullptr) {
    const size_t delta = total_idx_bytes - reserved_bytes;
    if (!jc.resident_grant_cache->Reserve(delta)) {
      return Status::kSuccess;
    }
    reserved_bytes = total_idx_bytes;
  }
  std::shared_ptr<OocHashJoinContext::DictCodeJoinIndex> idx;
  const Status alloc_st = RunAllocSafeWithRollback(
      [&]() -> Status {
        idx = std::make_shared<OocHashJoinContext::DictCodeJoinIndex>();
        idx->build_codec = build_codec;
        idx->case_insensitive = ci;
        idx->plain_build = plain_build;
        idx->binary_build = binary_build;
        idx->single_source_dict = single_source_dict;
        idx->entry_storage = std::move(entries);
        idx->entry_views.reserve(idx->entry_storage.size());
        for (const std::string& e : idx->entry_storage) {
          idx->entry_views.emplace_back(e);
        }
        idx->code_heads.assign(idx->entry_views.size(), kTupleNil);
        idx->code_next = std::move(row_codes);
        idx->code_counts.assign(idx->entry_views.size(), 0);
        for (size_t bi = bn; bi-- > 0;) {
          const uint32_t code = idx->code_next[bi];
          if (code == kTupleNil) continue;
          idx->code_next[bi] = idx->code_heads[code];
          idx->code_heads[code] = static_cast<uint32_t>(bi);
          ++idx->code_counts[code];
        }
        return Status::kSuccess;
      },
      [&]() { idx.reset(); });
  if (!alloc_st.ok()) {
    return Status::kSuccess;
  }
  release_reserved.Release();
  if (mem_bytes != nullptr) {
    *mem_bytes = sat_add(*mem_bytes, total_idx_bytes);
  }
  jc.dict_join_index = std::move(idx);
  return Status::kSuccess;
}

Status BuildCompositeDictIndex(PipelineContext* ctx, OocHashJoinContext& jc,
                               size_t* mem_bytes, size_t budget) {
  if (jc.spilled || jc.any_null_safe || !jc.tuple_index_ready ||
      !jc.build_tuples.has_value() || jc.build_tuple_ptrs.empty()) {
    return Status::kSuccess;
  }
  const size_t num_keys = jc.tuple_build_keys.size();
  const size_t bn = jc.build_tuple_ptrs.size();
  if (num_keys < 2 || num_keys > JitHtProbeStage::kMaxCompositeKeys ||
      num_keys != jc.tuple_probe_keys.size() ||
      bn >= static_cast<size_t>(kTupleNil)) {
    return Status::kSuccess;
  }
  const auto& bl = jc.build_tuples->Layout();
  const Schema& bschema = BuildSchema(jc.spec);
  const Schema& pschema = ProbeSchema(jc.spec);
  size_t dict_col_count = 0;
  for (size_t k = 0; k < num_keys; ++k) {
    const size_t bc = jc.tuple_build_keys[k];
    const size_t pc = jc.tuple_probe_keys[k];
    if (bc >= bl.ColumnCount() || bc >= bschema.ColumnCount() ||
        pc >= pschema.ColumnCount()) {
      return Status::kSuccess;
    }
    if (!jc.build_key_ci.empty() && k < jc.build_key_ci.size() &&
        jc.build_key_ci[k] != 0) {
      return Status::kSuccess;
    }
    const ValueType bt = bl.TypeAt(bc);
    if (bt == ValueType::kVarChar || bt == ValueType::kBytes) {
      if (CollationOf(bschema.GetColumn(bc).GetCollation()) !=
              Collation::kNone ||
          CollationOf(pschema.GetColumn(pc).GetCollation()) !=
              Collation::kNone) {
        return Status::kSuccess;
      }
      ++dict_col_count;
    } else if (bt != ValueType::kInt64 && bt != ValueType::kDate &&
               bt != ValueType::kTime) {
      return Status::kSuccess;
    }
  }
  if (dict_col_count == 0) return Status::kSuccess;

  constexpr uint32_t kMaxEntries =
      OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries;
  constexpr size_t kMaxEntryBytes =
      OocHashJoinContext::DictCodeJoinIndex::kMaxCapturedEntryBytes;
  auto sat_add = [](size_t a, size_t b) noexcept {
    return a > SIZE_MAX - b ? SIZE_MAX : (a + b);
  };
  const size_t cur_mem = mem_bytes != nullptr ? *mem_bytes : 0;
  size_t total_bytes =
      sat_add(sizeof(OocHashJoinContext::CompositeDictIndex),
              num_keys * sizeof(OocHashJoinContext::CompositeDictIndex::Col));
  const size_t per_dict_codes = bn * sizeof(uint32_t);
  for (size_t d = 0; d < dict_col_count; ++d) {
    total_bytes = sat_add(total_bytes, per_dict_codes);
  }
  if (budget > 0 && WillAddExceed(cur_mem, total_bytes, budget)) {
    return Status::kSuccess;
  }
  size_t reserved_bytes = 0;
  ScopeExit release_reserved([&]() noexcept {
    if (reserved_bytes > 0 && jc.resident_grant_cache != nullptr) {
      jc.resident_grant_cache->Release(reserved_bytes);
    }
  });
  if (jc.resident_grant_cache != nullptr) {
    if (!jc.resident_grant_cache->Reserve(total_bytes)) {
      return Status::kSuccess;
    }
    reserved_bytes = total_bytes;
  }

  std::shared_ptr<OocHashJoinContext::CompositeDictIndex> idx;
  Status cancel_st = Status::kSuccess;
  const Status st = RunAllocSafe(
      [&]() -> Status {
        idx = std::make_shared<OocHashJoinContext::CompositeDictIndex>();
        idx->cols.resize(num_keys);
        for (size_t k = 0; k < num_keys; ++k) {
          const size_t bc = jc.tuple_build_keys[k];
          const ValueType bt = bl.TypeAt(bc);
          if (bt != ValueType::kVarChar && bt != ValueType::kBytes) continue;
          auto& col = idx->cols[k];
          col.is_dict = true;
          col.type = bt;
          col.build_codes.assign(bn, kTupleNil);
          const size_t off = bl.OffsetAt(bc);
          std::unordered_map<std::string, uint32_t> str_to_code;
          size_t str_bytes = 0;
          std::string tmp;
          for (size_t bi = 0; bi < bn; ++bi) {
            if ((bi & 4095U) == 0 && ctx != nullptr) {
              const Status cst = ctx->CheckCancelled();
              if (!cst.ok()) {
                cancel_st = cst;
                return cst;
              }
            }
            const uint8_t* ptr = jc.build_tuple_ptrs[bi];
            if (ooc::TupleRowLayout::IsNullBit(ptr, bc)) continue;
            StringSlice slice{};
            std::memcpy(&slice, ptr + off, sizeof(slice));
            const std::string_view sv = slice.View();
            if (sv.size() > kMaxEntryBytes) return Status::kInvalidArgument;
            tmp.assign(sv.data(), sv.size());
            auto it = str_to_code.find(tmp);
            if (it == str_to_code.end()) {
              if (col.entry_storage.size() >= kMaxEntries ||
                  str_bytes > kMaxEntryBytes - sv.size()) {
                return Status::kInvalidArgument;
              }
              const size_t add_b = sizeof(std::string) +
                                   sizeof(std::string_view) + sizeof(uint64_t) +
                                   sv.size();
              const size_t next_total = sat_add(total_bytes, add_b);
              if (budget > 0 && WillAddExceed(cur_mem, next_total, budget)) {
                return Status::kInvalidArgument;
              }
              if (jc.resident_grant_cache != nullptr &&
                  next_total > reserved_bytes) {
                if (!jc.resident_grant_cache->Reserve(next_total -
                                                      reserved_bytes)) {
                  return Status::kInvalidArgument;
                }
                reserved_bytes = next_total;
              }
              total_bytes = next_total;
              str_bytes += sv.size();
              const uint32_t code =
                  static_cast<uint32_t>(col.entry_storage.size());
              col.entry_storage.push_back(tmp);
              col.entry_hashes.push_back(HashBytes64(sv));
              it = str_to_code.emplace(std::move(tmp), code).first;
            }
            col.build_codes[bi] = it->second;
          }
          if (col.entry_storage.empty()) return Status::kInvalidArgument;
          col.entry_views.reserve(col.entry_storage.size());
          for (const std::string& e : col.entry_storage) {
            col.entry_views.emplace_back(e);
          }
        }
        return Status::kSuccess;
      },
      "composite dict index build failed");
  if (!cancel_st.ok()) return cancel_st;
  if (!st.ok()) return Status::kSuccess;
  release_reserved.Release();
  if (mem_bytes != nullptr) {
    *mem_bytes = sat_add(*mem_bytes, total_bytes);
  }
  jc.composite_dict_index = std::move(idx);
  return Status::kSuccess;
}

[[nodiscard]] uint64_t CountNullProbeKeys(const uint64_t* null_bm,
                                          const uint32_t* row_map,
                                          const uint16_t* active_in,
                                          size_t start_pos,
                                          size_t count) noexcept {
  if (count == 0 || (null_bm == nullptr && row_map == nullptr)) return 0;
  if (row_map == nullptr && active_in == nullptr) {
    uint64_t nulls = 0;
    size_t pos = start_pos;
    const size_t end = start_pos + count;
    while (pos < end) {
      const size_t w = pos >> 6U;
      const unsigned bit = static_cast<unsigned>(pos & 63U);
      const size_t take = std::min<size_t>(64U - bit, end - pos);
      uint64_t word = null_bm[w] >> bit;
      if (take < 64U) word &= (uint64_t{1} << take) - 1U;
      nulls += static_cast<uint64_t>(std::popcount(word));
      pos += take;
    }
    return nulls;
  }
  uint64_t nulls = 0;
  for (size_t i = 0; i < count; ++i) {
    const uint32_t logical =
        active_in != nullptr ? static_cast<uint32_t>(active_in[start_pos + i])
                             : static_cast<uint32_t>(start_pos + i);
    const uint32_t pr = row_map != nullptr ? row_map[logical] : logical;
    if (pr == kNullRowIndex ||
        (null_bm != nullptr &&
         ((null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL)) {
      ++nulls;
    }
  }
  return nulls;
}

StatusOr<bool> TryProbeDictCodeBatch(
    const JoinCtx& jc, const TileView& probe_chunk, const Slots& probe_cols,
    size_t max_rows, size_t* rcur, size_t* ccur, std::vector<uint32_t>* psel,
    std::vector<uint32_t>* bsel, std::vector<const uint8_t*>* bptrs_out,
    JoinOutTile* out, OocHashProbeStats& stats,
    std::vector<uint8_t>* build_matched, const JoinOutputLayout* layout,
    PipelineWeights* weights, const BuildIdEmitter& id_emitter,
    std::unique_ptr<OocHashJoinContext::DictJoinRemapCache>* cache_slot) {
  if (jc.dict_join_index == nullptr || jc.spilled ||
      jc.runtime_filter != nullptr || *rcur >= probe_chunk.Size() ||
      out->Size() >= max_rows || probe_cols.size() != 1 ||
      probe_cols[0] >= probe_chunk.ColumnCount() || cache_slot == nullptr) {
    return false;
  }
  const size_t cap = max_rows - out->Size();
  const bool encode = weights != nullptr && layout != nullptr &&
                      !jc.match_counts.empty() && out->Empty() &&
                      *ccur == kNil && max_rows <= weights->values.size();
  const auto& idx = *jc.dict_join_index;
  const TileColumnView& pcol = probe_chunk.Col(probe_cols[0]);
  if (pcol.encoding != TileEncoding::kDict ||
      pcol.phys_type.kind != PhysTypeKind::kSlice16 || pcol.is_heterogeneous ||
      pcol.is_json || pcol.has_mixed_collation ||
      pcol.logical_type != idx.build_codec.value_type ||
      pcol.meta.dict.dict_size == 0 ||
      pcol.meta.dict.dict_size >
          OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries ||
      pcol.meta.dict.values == nullptr || pcol.data == nullptr) {
    return false;
  }
  const uint8_t p_coll = CollationTag(pcol.collation);
  // Folded entries answer `=` only for pairs in which one side is und:ci.
  if ((idx.case_insensitive && p_coll != 2 && idx.plain_build) ||
      (idx.case_insensitive && p_coll == 1) ||
      (p_coll == 2 && (idx.binary_build || idx.build_codec.collation == 1))) {
    return false;
  }
  const PhysType code_phys = PhysType::DictCode(
      pcol.meta.dict.code_bytes, static_cast<uint32_t>(probe_cols[0]));
  const size_t code_width = code_phys.ElementBytes();
  if (code_width != 1 && code_width != 2 && code_width != 4) {
    return false;
  }
  for (size_t c = 0; c < probe_chunk.ColumnCount(); ++c) {
    const TileColumnView& col = probe_chunk.Col(c);
    if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef) {
      return false;
    }
  }
  const Spec& spec = jc.spec;
  const JoinKind kind = spec.kind;
  const bool is_semi = (kind == JoinKind::kSemi && !spec.build_left);
  const bool is_anti =
      !spec.build_left &&
      (kind == JoinKind::kAnti ||
       (kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_probe_outer = KeepProbeUnmatched(spec);
  const bool use_tuples = jc.tuple_index_ready && jc.build_tuples.has_value() &&
                          !jc.build_tuple_ptrs.empty();
  if (!use_tuples && jc.build_rows.empty()) {
    return false;
  }
  if (!out->Empty()) {
    const size_t expected =
        (is_semi || is_anti)
            ? probe_chunk.ColumnCount()
            : (BuildSchema(spec).ColumnCount() + probe_chunk.ColumnCount());
    if (out->ColumnCount() != expected) {
      return false;
    }
  }

  if (*cache_slot == nullptr) {
    const Status cache_st = RunAllocSafe(
        [&]() {
          *cache_slot =
              std::make_unique<OocHashJoinContext::DictJoinRemapCache>();
        },
        "dict join remap cache alloc failed");
    if (!cache_st.ok()) {
      return cache_st;
    }
  }
  auto& cache = **cache_slot;
  const uint64_t p_dict_id = pcol.meta.dict.dict_id;
  const uint64_t p_dict_gen = pcol.meta.dict.gen;
  const uint32_t p_dict_size = pcol.meta.dict.dict_size;

  if (!cache.tile_active) {
    const bool cross_tile_hit =
        cache.valid && p_dict_id != 0 && p_dict_gen != 0 &&
        cache.probe_dict_id == p_dict_id &&
        cache.probe_dict_gen == p_dict_gen &&
        cache.probe_dict_size == p_dict_size && cache.probe_collation == p_coll;
    if (!cross_tile_hit) {
      const CodecDesc probe_codec = BindTlcsCodecDesc(
          TlcsColumnEncoding::kNarrowDict, TlcsDictKind::kCompleteNarrow,
          pcol.logical_type, BlockVisibility::kAllVisible,
          /*is_unsigned=*/false, pcol.HasNulls(),
          static_cast<uint8_t>(code_width * 8U), p_coll, p_dict_id, p_dict_gen,
          p_dict_size);
      const uint64_t est_rows =
          std::max<uint64_t>({jc.spec.estimated_probe_rows, probe_chunk.Size(),
                              stats.actual_probe_rows + probe_chunk.Size()});
      const DictJoinPlan plan =
          PlanDictCodeJoin(idx.build_codec, probe_codec, est_rows);
      if (plan.strategy == DictJoinStrategy::kDecode) {
        return false;
      }
      if (plan.strategy == DictJoinStrategy::kDirectCodeCompare) {
        if (plan.check_partial_frozen_exceptions || plan.many_to_one ||
            !idx.single_source_dict || p_dict_size != idx.entry_views.size()) {
          return false;
        }
      } else {
        if (p_dict_size >
                OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries ||
            idx.entry_views.size() >
                OocHashJoinContext::DictCodeJoinIndex::kMaxDictEntries) {
          return false;
        }
        const auto* p_slices =
            static_cast<const StringSlice*>(pcol.meta.dict.values);
        const bool ci_remap =
            plan.many_to_one || idx.case_insensitive || p_coll == 2;
        bool remap_ok = false;
        bool injective = false;
        const Status remap_st = RunAllocSafe(
            [&]() {
              cache.probe_views_scratch.resize(p_dict_size);
              for (uint32_t i = 0; i < p_dict_size; ++i) {
                cache.probe_views_scratch[i] = p_slices[i].View();
              }
              remap_ok = BuildPaxDictCodeRemap(cache.probe_views_scratch,
                                               idx.entry_views, ci_remap,
                                               &cache.remap, &injective);
            },
            "dict join code remap failed");
        if (!remap_st.ok() || !remap_ok) {
          cache.valid = false;
          cache.tile_active = false;
          return false;
        }
      }
      cache.probe_dict_id = p_dict_id;
      cache.probe_dict_gen = p_dict_gen;
      cache.probe_dict_size = p_dict_size;
      cache.probe_collation = p_coll;
      cache.strategy = plan.strategy;
      cache.many_to_one = plan.many_to_one;
      cache.check_partial_frozen = plan.check_partial_frozen_exceptions;
      cache.valid = (p_dict_id != 0 && p_dict_gen != 0);
    }
    cache.tile_active = true;
  }

  const bool direct_compare =
      (cache.strategy == DictJoinStrategy::kDirectCodeCompare &&
       !cache.check_partial_frozen && !cache.many_to_one);
  const size_t n = probe_chunk.Size();
  const uint32_t* probe_sel = probe_chunk.SelectionData();
  const bool col_has_nulls = pcol.HasNulls();
  const bool count_small = ShouldCountSmallBuildRf(jc);
  const bool emit_ids =
      (id_emitter.Active() && !encode && !is_semi && !is_anti);
  constexpr uint32_t kNullPadBuildIdx = std::numeric_limits<uint32_t>::max();

  psel->clear();
  bsel->clear();
  const size_t reserve_est = std::min(cap, n - *rcur);
  psel->reserve(reserve_est);
  if (!encode && !is_semi && !is_anti) {
    bsel->reserve(reserve_est);
  }

  const auto* codes_u8 = code_width == 1 ? pcol.As<uint8_t>() : nullptr;
  const auto* codes_u16 = code_width == 2 ? pcol.As<uint16_t>() : nullptr;
  const auto* codes_u32 = code_width == 4 ? pcol.As<uint32_t>() : nullptr;
  const uint32_t* remap_ptr = direct_compare ? nullptr : cache.remap.data();
  const uint32_t* heads_ptr = idx.code_heads.data();
  const uint32_t* next_ptr = idx.code_next.data();
  const uint32_t* counts_ptr = idx.code_counts.data();
  const size_t heads_size = idx.code_heads.size();

  uint8_t* const matched_data =
      (build_matched != nullptr && !build_matched->empty())
          ? build_matched->data()
          : nullptr;
  auto mark_matched = [matched_data](uint32_t bi) noexcept {
    if (matched_data != nullptr) {
      std::atomic_ref<uint8_t> slot(matched_data[bi]);
      if (slot.load(std::memory_order_relaxed) == 0) {
        slot.store(1, std::memory_order_relaxed);
      }
    }
  };

  const size_t start_r = *rcur;
  size_t r = start_r;
  uint32_t cur_entry =
      (*ccur == kNil) ? kTupleNil : static_cast<uint32_t>(*ccur);
  uint64_t matched_count = 0;
  uint64_t df_null_rej = 0;
  uint64_t df_rej = 0;

  // C3: Compiled dictionary-domain join probe via `JitEncodedCodecStage`
  // (schedule-early dict-code probe with zero per-row string decoding).
  const bool fast_dict_probe =
      !encode && !is_probe_outer && cur_entry == kTupleNil &&
      kind != JoinKind::kNullAwareAnti && (is_semi || is_anti);
  if (fast_dict_probe) {
    const size_t take = std::min(cap, n - start_r);
    psel->resize(take);
    const auto codec_jit =
        JitEncodedCodecStage::Acquire(JitEncodedCodecStage::Kernel::kDictProbe);
    const size_t out_n =
        codec_jit
            ? codec_jit->ProbeDictCodes(
                  static_cast<uint8_t>(code_width), pcol.data,
                  col_has_nulls ? pcol.null_bm : nullptr, probe_sel, remap_ptr,
                  p_dict_size, heads_ptr, static_cast<uint32_t>(heads_size),
                  start_r, take, is_anti, psel->data(), nullptr)
            : ProbeDictCodesTierC0(static_cast<uint8_t>(code_width), pcol.data,
                                   col_has_nulls ? pcol.null_bm : nullptr,
                                   probe_sel, remap_ptr, p_dict_size, heads_ptr,
                                   static_cast<uint32_t>(heads_size), start_r,
                                   take, is_anti, psel->data(), nullptr);
    if (out_n == SIZE_MAX) return Status::kCorrupt;
    if (codec_jit) stats.ht_probe_llvm_rows += take;
    psel->resize(out_n);
    r = start_r + take;
    matched_count = out_n;
    if (count_small && is_semi) {
      const uint64_t null_cnt =
          CountNullProbeKeys(col_has_nulls ? pcol.null_bm : nullptr, probe_sel,
                             nullptr, start_r, take);
      const uint64_t total_rej = static_cast<uint64_t>(take - out_n);
      df_null_rej = null_cnt;
      df_rej = total_rej > null_cnt ? total_rej - null_cnt : 0;
    }
  } else if (!encode && !is_probe_outer && cur_entry == kTupleNil && !is_semi &&
             !is_anti) {
    // Compiled first-hit dict-code probe + 1:N chain continuation.
    constexpr size_t kDictWin = 256;
    std::array<uint32_t, kDictWin> fh_p;
    std::array<uint32_t, kDictWin> fh_h;
    const auto codec_jit =
        JitEncodedCodecStage::Acquire(JitEncodedCodecStage::Kernel::kDictProbe);
    while (r < n && psel->size() < cap) {
      const size_t win =
          std::min<size_t>({cap - psel->size(), n - r, kDictWin});
      const size_t fh_n =
          codec_jit ? codec_jit->ProbeDictCodes(
                          static_cast<uint8_t>(code_width), pcol.data,
                          col_has_nulls ? pcol.null_bm : nullptr, probe_sel,
                          remap_ptr, p_dict_size, heads_ptr,
                          static_cast<uint32_t>(heads_size), r, win, false,
                          fh_p.data(), fh_h.data())
                    : ProbeDictCodesTierC0(
                          static_cast<uint8_t>(code_width), pcol.data,
                          col_has_nulls ? pcol.null_bm : nullptr, probe_sel,
                          remap_ptr, p_dict_size, heads_ptr,
                          static_cast<uint32_t>(heads_size), r, win, false,
                          fh_p.data(), fh_h.data());
      if (fh_n == SIZE_MAX) return Status::kCorrupt;
      if (codec_jit) stats.ht_probe_llvm_rows += win;
      size_t consumed = win;
      size_t hits = fh_n;
      for (size_t k = 0; k < fh_n; ++k) {
        if (psel->size() >= cap) {
          consumed = static_cast<size_t>(fh_p[k]) - r;
          hits = k;
          cur_entry = kTupleNil;
          break;
        }
        uint32_t e = fh_h[k];
        while (e != kTupleNil && psel->size() < cap) {
          psel->push_back(fh_p[k]);
          bsel->push_back(e);
          mark_matched(e);
          ++matched_count;
          e = next_ptr[e];
        }
        if (e != kTupleNil) {
          consumed = static_cast<size_t>(fh_p[k]) - r;
          hits = k + 1U;
          cur_entry = e;
          break;
        }
      }
      const size_t win_r = r;
      r += consumed;
      if (count_small && consumed >= hits) {
        const uint64_t null_cnt =
            CountNullProbeKeys(col_has_nulls ? pcol.null_bm : nullptr,
                               probe_sel, nullptr, win_r, consumed);
        const uint64_t total_rej = static_cast<uint64_t>(consumed - hits);
        df_null_rej += null_cnt;
        df_rej += total_rej > null_cnt ? total_rej - null_cnt : 0;
      }
      if (cur_entry != kTupleNil) break;
    }
  } else {
    while (r < n && psel->size() < cap) {
      const uint32_t pr =
          probe_sel != nullptr ? probe_sel[r] : static_cast<uint32_t>(r);
      if (pr == kNullRowIndex || (col_has_nulls && pcol.IsNullPhysical(pr))) {
        if (is_anti) {
          if (kind == JoinKind::kAnti) {
            psel->push_back(static_cast<uint32_t>(r));
            ++matched_count;
          }
        } else if (is_probe_outer) {
          psel->push_back(static_cast<uint32_t>(r));
          bsel->push_back(kNullPadBuildIdx);
        } else if (count_small) {
          ++df_null_rej;
        }
        ++r;
        cur_entry = kTupleNil;
        continue;
      }
      const uint32_t pcode =
          codes_u8 != nullptr
              ? static_cast<uint32_t>(codes_u8[pr])
              : (codes_u16 != nullptr ? static_cast<uint32_t>(codes_u16[pr])
                                      : codes_u32[pr]);
      if (pcode >= p_dict_size) {
        return Status::kCorrupt;
      }
      const uint32_t bcode = direct_compare ? pcode : remap_ptr[pcode];
      if (bcode == kPaxDictCodeMiss || bcode >= heads_size) {
        if (is_anti) {
          psel->push_back(static_cast<uint32_t>(r));
          ++matched_count;
        } else if (is_probe_outer) {
          psel->push_back(static_cast<uint32_t>(r));
          bsel->push_back(kNullPadBuildIdx);
        } else if (count_small) {
          ++df_rej;
        }
        ++r;
        cur_entry = kTupleNil;
        continue;
      }
      const bool resumed = (cur_entry != kTupleNil);
      if (!resumed) {
        cur_entry = heads_ptr[bcode];
      }
      if (is_semi || is_anti) {
        const bool found = (cur_entry != kTupleNil);
        if ((is_semi && found) || (is_anti && !found)) {
          psel->push_back(static_cast<uint32_t>(r));
          ++matched_count;
        }
        ++r;
        cur_entry = kTupleNil;
        continue;
      }
      if (encode) {
        const uint32_t cnt = counts_ptr[bcode];
        if (cnt > 0) {
          weights->values[psel->size()] = cnt;
          matched_count += cnt;
          psel->push_back(static_cast<uint32_t>(r));
        } else if (count_small) {
          ++df_rej;
        }
        ++r;
        cur_entry = kTupleNil;
        continue;
      }
      if (cur_entry == kTupleNil && !resumed) {
        if (is_probe_outer) {
          psel->push_back(static_cast<uint32_t>(r));
          bsel->push_back(kNullPadBuildIdx);
        } else if (count_small) {
          ++df_rej;
        }
        ++r;
        continue;
      }
      bool matched = resumed;
      while (cur_entry != kTupleNil && psel->size() < cap) {
        psel->push_back(static_cast<uint32_t>(r));
        bsel->push_back(cur_entry);
        mark_matched(cur_entry);
        ++matched_count;
        matched = true;
        cur_entry = next_ptr[cur_entry];
      }
      if (cur_entry == kTupleNil) {
        if (is_probe_outer && !matched) {
          psel->push_back(static_cast<uint32_t>(r));
          bsel->push_back(kNullPadBuildIdx);
        }
        ++r;
      }
    }
  }

  *rcur = r;
  *ccur = (cur_entry == kTupleNil) ? kNil : static_cast<size_t>(cur_entry);
  stats.actual_probe_rows += r - start_r;
  stats.join_matches += matched_count;
  stats.dynamic_filter_null_rejected += df_null_rej;
  stats.dynamic_filter_rejected += df_rej;
  ++stats.dict_code_probe_batches;
  if (direct_compare) {
    ++stats.dict_code_direct_batches;
  }
  if (psel->empty()) {
    return true;
  }
  if (is_semi || is_anti) {
    RETURN_IF_FAIL(out->AppendGather(probe_chunk, *psel, std::nullopt,
                                     /*copy_strings=*/true));
    return true;
  }
  if (encode) {
    weights->size = psel->size();
    RETURN_IF_FAIL(out->AppendGather(probe_chunk, *psel,
                                     std::span<const size_t>(layout->probe),
                                     /*copy_strings=*/true));
    return true;
  }
  auto flush_ids = [&]() {
    if (!emit_ids) return;
    bool ok = true;
    const size_t base = id_emitter.out->size();
    for (const uint32_t bi : *bsel) {
      if (bi == kNullPadBuildIdx) {
        if (!id_emitter.CanPadNull()) {
          ok = false;
          break;
        }
        id_emitter.out->push_back(id_emitter.PadId());
      } else {
        id_emitter.out->push_back(id_emitter.Map(bi));
      }
    }
    if (!ok) {
      id_emitter.out->resize(base);
    }
  };
  if (use_tuples) {
    if (layout != nullptr) {
      ASSIGN_OR_RETURN(bool, repeated,
                       ProjectRepeatedRows(jc, probe_chunk, *psel, out));
      if (repeated) {
        flush_ids();
        return true;
      }
    }
    bptrs_out->resize(bsel->size());
    for (size_t i = 0; i < bsel->size(); ++i) {
      const uint32_t bi = (*bsel)[i];
      (*bptrs_out)[i] =
          bi == kNullPadBuildIdx ? nullptr : jc.build_tuple_ptrs[bi];
    }
    TileView gathered;
    RETURN_IF_FAIL(GatherTuplePairs(jc, probe_chunk, *psel, *bptrs_out, layout,
                                    out->arena, &gathered,
                                    /*copy_probe_strings=*/true));
    RETURN_IF_FAIL(out->AppendTile(std::move(gathered)));
    flush_ids();
    return true;
  }
  for (size_t i = 0; i < psel->size(); ++i) {
    const uint32_t pr_i = (*psel)[i];
    const uint32_t bi = (*bsel)[i];
    const Row prow = probe_chunk.RowAt(pr_i);
    const RowPosition ppos = probe_chunk.PositionAt(pr_i);
    if (bi == kNullPadBuildIdx) {
      RETURN_IF_FAIL(EmitUnmatchedProbeTuple(spec, prow, ppos, out,
                                             /*mark_unknown=*/false));
    } else {
      const Row& br = jc.build_rows[bi];
      const RowPosition emit_pos =
          spec.build_left ? jc.build_positions[bi] : ppos;
      RETURN_IF_FAIL(out->AppendCombined(
          spec.build_left ? br : prow, spec.build_left ? prow : br, emit_pos));
    }
  }
  flush_ids();
  return true;
}

bool CanProbeInt64Batch(const JoinCtx& jc, const TileView& probe_tile,
                        const JoinOutTile& out, const Slots& probe_cols,
                        bool encode) noexcept {
  const JoinKind kind = jc.spec.kind;
  const bool build_left_mark_only =
      jc.spec.build_left &&
      (kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
       (kind == JoinKind::kMark && !jc.spec.mark_null_aware));
  const bool build_only_outer =
      KeepBuildUnmatched(jc.spec) && !KeepProbeUnmatched(jc.spec) &&
      !(jc.spec.build_left &&
        (IsExistenceJoin(kind) || kind == JoinKind::kMark));
  const bool is_anti =
      !jc.spec.build_left &&
      (kind == JoinKind::kAnti ||
       (kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_mark = !jc.spec.build_left && kind == JoinKind::kMark;
  if (jc.key_mode != KeyMode::kInt64 || jc.any_null_safe ||
      jc.spec.residual_predicate != nullptr ||
      (!build_left_mark_only && !build_only_outer && !is_anti && !is_mark &&
       ((kind != JoinKind::kInner && kind != JoinKind::kSemi) ||
        KeepBuildUnmatched(jc.spec) || KeepProbeUnmatched(jc.spec))) ||
      probe_cols.size() != 1 || probe_cols[0] >= probe_tile.ColumnCount()) {
    return false;
  }
  const TileColumnView& kcol = probe_tile.Col(probe_cols[0]);
  if (kcol.logical_type != jc.int_key_type || kcol.IsUnsigned() ||
      kcol.is_heterogeneous || kcol.encoding == TileEncoding::kRowRef ||
      (kcol.phys_type.kind != PhysTypeKind::kNull &&
       !tile_detail::IsIntLikePhysKind(kcol.phys_type.kind))) {
    return false;
  }
  for (size_t c = 0; c < probe_tile.ColumnCount(); ++c) {
    const TileColumnView& col = probe_tile.Col(c);
    if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef) {
      return false;
    }
  }
  if (encode) return true;
  if (!jc.build_tile || jc.build_tile->Empty() ||
      jc.build_tile->HasSelection()) {
    return false;
  }
  if (out.Empty()) {
    return true;
  }
  const size_t expected =
      (kind == JoinKind::kSemi || is_anti)
          ? probe_tile.ColumnCount()
          : (is_mark
                 ? (probe_tile.ColumnCount() + 1)
                 : (jc.build_tile->ColumnCount() + probe_tile.ColumnCount()));
  return out.ColumnCount() == expected;
}

constexpr size_t kAmacLlcBytes = size_t{4} << 20;

// L7 + K12: 16-slot Asynchronous Memory Access Chaining ring state machine for
// out-of-LLC INT64 `FlatAoS16Slot` hash-table probes (1 cache-line prefetch per
// bucket, 4 slots per 64B line). Callers pass only non-NULL, RF-passing keys
// and their precomputed K14 `hashes`, and all in-flight slots drain before
// returning so Yield / cap limits never retain or drop pending probes.
void ProbeInt64Amac(const PipelineJoinHashIndex::Int64Slots& slots,
                    const int64_t* keys, const uint64_t* hashes, size_t count,
                    size_t* out) noexcept {
  constexpr size_t kAmacSlots = 16;
  struct Slot {
    size_t pos{};
    size_t start{};
    int64_t key{};
    uint32_t out_idx{};
    bool active{};
  };
  std::array<Slot, kAmacSlots> ring{};
  size_t next_in = 0;
  size_t active = 0;
  auto fill = [&](Slot& s) noexcept {
    const int64_t k = keys[next_in];
    const size_t start = HashSpec::Bucket(hashes[next_in], slots.mask);
    s = {.pos = start,
         .start = start,
         .key = k,
         .out_idx = static_cast<uint32_t>(next_in),
         .active = true};
    ++next_in;
    ++active;
#if defined(__GNUC__) || defined(__clang__)
    __builtin_prefetch(&slots.slots[start], 0, 1);
#endif
  };
  for (Slot& s : ring) {
    if (next_in >= count) break;
    fill(s);
  }
  while (active > 0) {
    for (Slot& s : ring) {
      if (!s.active) continue;
      const FlatAoS16Slot& bucket = slots.slots[s.pos];
      if (bucket.head == FlatAoS16Slot::kEmpty) {
        out[s.out_idx] = kNil;
        s.active = false;
        --active;
        if (next_in < count) fill(s);
        continue;
      }
      if (bucket.key == s.key) {
        out[s.out_idx] = static_cast<size_t>(bucket.head);
        s.active = false;
        --active;
        if (next_in < count) fill(s);
        continue;
      }
      s.pos = (s.pos + 1) & slots.mask;
      if (s.pos == s.start) {
        out[s.out_idx] = kNil;
        s.active = false;
        --active;
        if (next_in < count) fill(s);
        continue;
      }
#if defined(__GNUC__) || defined(__clang__)
      if ((s.pos & 3U) == 0U) {
        __builtin_prefetch(&slots.slots[s.pos], 0, 1);
      }
#endif
    }
  }
}

LowProbe::InsertResult LinkInt64Inline(FlatAoS16Slot* slots, size_t mask,
                                       LowProbe::Entry* entries, size_t entry,
                                       size_t row, uint64_t hash, int64_t key,
                                       size_t limit = 0,
                                       bool dedup = false) noexcept {
  const size_t start = HashSpec::Bucket(hash, mask);
  size_t pos = start;
  while (slots[pos].head != FlatAoS16Slot::kEmpty && slots[pos].key != key) {
    if (pos + 1 == limit) return LowProbe::InsertResult::kOverflow;
    pos = (pos + 1) & mask;
    if (pos == start) return LowProbe::InsertResult::kOverflow;
  }
  const uint64_t head = slots[pos].head;
  if (dedup && head != FlatAoS16Slot::kEmpty) {
    return LowProbe::InsertResult::kExisting;
  }
  slots[pos].key = key;
  entries[entry] = {
      row, head == FlatAoS16Slot::kEmpty ? kNil : static_cast<size_t>(head)};
  slots[pos].head = static_cast<uint64_t>(entry);
  return head == FlatAoS16Slot::kEmpty ? LowProbe::InsertResult::kNew
                                       : LowProbe::InsertResult::kExisting;
}

// R13: columnar passthrough when the build side is empty and unmatched probe
// rows are preserved (kAnti/kNullAwareAnti pass probe rows through including
// NULL keys; kMark appends constant 0 since `NULL IN ()` is FALSE; outer and
// kSingle joins pad the empty build side with constant NULL columns).
StatusOr<bool> TryEmitEmptyBuildProbeBatch(
    const JoinCtx& jc, const TileView& probe_tile, size_t max_rows,
    size_t* rcur, std::vector<uint32_t>* psel, JoinOutTile* out,
    OocHashProbeStats& stats, const BuildIdEmitter& id_emitter,
    Ctx* ctx = nullptr) {
  const Spec& spec = jc.spec;
  if (jc.build_total_rows != 0 || jc.spilled || !KeepProbeUnmatched(spec) ||
      id_emitter.Active() || *rcur >= probe_tile.Size() ||
      out->Size() >= max_rows || probe_tile.ColumnCount() == 0) {
    return false;
  }
  for (size_t c = 0; c < probe_tile.ColumnCount(); ++c) {
    const TileColumnView& col = probe_tile.Col(c);
    if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef) {
      return false;
    }
  }
  const bool is_anti =
      !spec.build_left &&
      (spec.kind == JoinKind::kAnti || spec.kind == JoinKind::kNullAwareAnti);
  const bool is_mark = !spec.build_left && spec.kind == JoinKind::kMark;
  const Schema& bschema = BuildSchema(spec);
  const size_t expected_cols =
      is_anti ? probe_tile.ColumnCount()
              : (is_mark ? (probe_tile.ColumnCount() + 1)
                         : (probe_tile.ColumnCount() + bschema.ColumnCount()));
  if (!out->Empty() && out->ColumnCount() != expected_cols) {
    return false;
  }
  const uint32_t take = static_cast<uint32_t>(
      std::min<size_t>(max_rows - out->Size(), probe_tile.Size() - *rcur));
  psel->resize(take);
  for (uint32_t i = 0; i < take; ++i) {
    (*psel)[i] = static_cast<uint32_t>(*rcur) + i;
  }
  if (is_anti) {
    RETURN_IF_FAIL(out->AppendGather(probe_tile, *psel, std::nullopt,
                                     /*copy_strings=*/true));
  } else {
    TileView gathered;
    RETURN_IF_FAIL(TileView::GatherInto(probe_tile, *psel, out->arena,
                                        &gathered, {},
                                        /*copy_strings=*/true,
                                        /*preserve_dict=*/true));
    const RowPosition* pos = spec.build_left ? nullptr : gathered.Positions();
    std::vector<TileColumnView> cols;
    cols.reserve(expected_cols);
    if (is_mark) {
      const auto pcols = gathered.Columns();
      cols.insert(cols.end(), pcols.begin(), pcols.end());
      ASSIGN_OR_RETURN(
          TileColumnView, mark_col,
          TileColumnView::MakeConstValue(Value(int64_t{0}), take, out->arena));
      cols.push_back(mark_col);
    } else {
      auto append_null_build = [&]() -> Status {
        for (size_t c = 0; c < bschema.ColumnCount(); ++c) {
          ASSIGN_OR_RETURN(
              TileColumnView, nc,
              MakeSchemaConstNull(bschema.GetColumn(c), take, out->arena));
          cols.push_back(nc);
        }
        return Status::kSuccess;
      };
      const auto pcols = gathered.Columns();
      if (spec.build_left) {
        RETURN_IF_FAIL(append_null_build());
        cols.insert(cols.end(), pcols.begin(), pcols.end());
      } else {
        cols.insert(cols.end(), pcols.begin(), pcols.end());
        RETURN_IF_FAIL(append_null_build());
      }
    }
    gathered.SetColumns(take, std::move(cols));
    if (pos != nullptr) gathered.SetPositions(pos);
    RETURN_IF_FAIL(out->AppendTile(std::move(gathered)));
  }
  *rcur += take;
  stats.actual_probe_rows += take;
  stats.join_matches += take;
  if (ctx != nullptr) {
    ctx->r13_empty_bypasses.fetch_add(1, std::memory_order_relaxed);
  }
  return true;
}

bool CanDirectArenaProbe(const JoinCtx& jc) noexcept {
  if (jc.spilled || !jc.hash_index.HasUniqueKeys() ||
      jc.key_mode != KeyMode::kInt64 || jc.any_null_safe ||
      jc.spec.residual_predicate != nullptr) {
    return false;
  }
  const JoinKind kind = jc.spec.kind;
  const bool build_left_mark_only =
      jc.spec.build_left &&
      (kind == JoinKind::kSemi || kind == JoinKind::kAnti ||
       (kind == JoinKind::kMark && !jc.spec.mark_null_aware));
  const bool build_only_outer =
      KeepBuildUnmatched(jc.spec) && !KeepProbeUnmatched(jc.spec) &&
      !(jc.spec.build_left &&
        (IsExistenceJoin(kind) || kind == JoinKind::kMark));
  const bool is_anti =
      !jc.spec.build_left &&
      (kind == JoinKind::kAnti ||
       (kind == JoinKind::kNullAwareAnti && !jc.build_has_null_key));
  const bool is_mark = !jc.spec.build_left && kind == JoinKind::kMark;
  if (!build_left_mark_only && !build_only_outer && !is_anti && !is_mark &&
      ((kind != JoinKind::kInner && kind != JoinKind::kSemi) ||
       KeepBuildUnmatched(jc.spec) || KeepProbeUnmatched(jc.spec))) {
    return false;
  }
  return jc.build_tile && !jc.build_tile->Empty() &&
         !jc.build_tile->HasSelection();
}

StatusOr<bool> TryProbeInt64Batch(
    const JoinCtx& jc, const TileView& probe_chunk, const Slots& probe_cols,
    size_t max_rows, bool check_rf, size_t* rcur, size_t* ccur,
    std::vector<uint32_t>* psel, std::vector<uint32_t>* bsel, JoinOutTile* out,
    OocHashProbeStats& stats, std::vector<uint8_t>* build_matched = nullptr,
    std::span<const size_t> output_columns = {},
    PipelineWeights* weights = nullptr, const BuildIdEmitter& id_emitter = {},
    bool probe_in_out_arena = false, Ctx* ctx = nullptr) {
  if (*rcur >= probe_chunk.Size() || out->Size() >= max_rows) return false;
  const size_t start_r = *rcur;
  const bool encode = weights && !jc.match_counts.empty() &&
                      !output_columns.empty() && out->Empty() &&
                      max_rows <= weights->values.size() && *ccur == kNil;
  if (!CanProbeInt64Batch(jc, probe_chunk, *out, probe_cols, encode))
    return false;
  const auto kcol = probe_cols[0];
  const PipelineJoinHashIndex& index = jc.hash_index;
  const RuntimeFilterGroup* rf = jc.runtime_filter.get();
  const bool count_small = ShouldCountSmallBuildRf(jc);
  const size_t cap = max_rows - out->Size();
  uint64_t logical_matches = 0;
  const size_t n = probe_chunk.Size();
  const size_t reserve_est = std::min(cap, n - *rcur);
  psel->clear();
  bsel->clear();
  psel->reserve(reserve_est);
  bsel->reserve(reserve_est);

  const PipelineJoinHashIndex::Int64Slots slots = index.ViewInt64Slots();
  const PipelineJoinHashIndex::DirectInt64View direct = index.ViewDirectInt64();
  const auto singleton = index.ViewSingletonInt64();
  const bool use_singleton = singleton.has_value();
  const bool use_direct =
      use_singleton || direct.mode != PipelineJoinHashIndex::DirectMode::kNone;
  const TileColumnView& key_col = probe_chunk.Col(kcol);
  const uint32_t* probe_sel = probe_chunk.SelectionData();
  const bool all_null_col = IsTileColAllNull(key_col);
  const bool col_has_nulls = key_col.HasNulls();
  const bool flat_i64 = key_col.encoding == TileEncoding::kFlat &&
                        key_col.phys_type.kind == PhysTypeKind::kI64 &&
                        key_col.data != nullptr;
  const int64_t* flat_ints = flat_i64 ? key_col.As<int64_t>() : nullptr;
  auto key_is_null = [&](size_t r) noexcept -> bool {
    if (all_null_col) return true;
    const uint32_t pr =
        probe_sel != nullptr ? probe_sel[r] : static_cast<uint32_t>(r);
    return pr == kNullRowIndex || (col_has_nulls && key_col.IsNullPhysical(pr));
  };
  auto key_int_at = [&](size_t r) noexcept -> int64_t {
    const uint32_t pr =
        probe_sel != nullptr ? probe_sel[r] : static_cast<uint32_t>(r);
    return flat_ints != nullptr ? flat_ints[pr]
                                : tile_detail::ReadIntPhysical(key_col, pr);
  };
  const bool is_semi = (jc.spec.kind == JoinKind::kSemi);
  const bool is_anti = (jc.spec.kind == JoinKind::kAnti ||
                        jc.spec.kind == JoinKind::kNullAwareAnti);
  const bool is_null_aware_anti = (jc.spec.kind == JoinKind::kNullAwareAnti);
  const bool is_mark = (jc.spec.kind == JoinKind::kMark);
  const bool unique_keys = index.HasUniqueKeys();
  const bool prefetch = (slots.mask >= 4095U);
  uint64_t actual_probe = 0, df_probe = 0, df_null_rej = 0, df_rej = 0;

  // Consume a bounded window so a suspended duplicate chain never owns
  // pointers into a previous probe batch. Filtering and accounting remain
  // in logical row order, even when the selection repeats a physical row.
  constexpr size_t kProbeBatchSize = 64;
  constexpr size_t kProbeScanLimit = 256;
  std::array<size_t, kProbeBatchSize> matches;
  std::array<uint64_t, kProbeBatchSize> hashes;
  std::array<int64_t, kProbeBatchSize> live_keys;
  std::array<uint32_t, kProbeBatchSize> live_rows;
  size_t begin = 0, end = 0, live_count = 0, live_cursor = 0;
  const bool filter_rf = !is_anti && !is_mark && check_rf;
  const bool may_skip = all_null_col || col_has_nulls || probe_sel != nullptr ||
                        filter_rf || !flat_i64;
  const bool can_batch = !use_direct && !all_null_col &&
                         key_col.encoding != TileEncoding::kConst &&
                         slots.slots != nullptr;
  const bool use_amac = can_batch && index.AllocatedBytes() > kAmacLlcBytes;
  const bool native = can_batch && !use_amac;
  const bool batched = native || use_amac;
  const bool use_swiss16 = slots.ctrl != nullptr;
  // Probe-only mark pass for build_left existence/mark joins (kSemi, kAnti,
  // two-valued kMark): mark matched build rows without materializing probe
  // output rows (final rows are emitted by DrainUnmatchedBuildRows/Tile).
  const bool build_left_mark_only =
      jc.spec.build_left && (is_semi || jc.spec.kind == JoinKind::kAnti ||
                             (is_mark && !jc.spec.mark_null_aware));
  const bool fast_bitset_i64 =
      !build_left_mark_only && !is_mark &&
      direct.mode == PipelineJoinHashIndex::DirectMode::kBitset &&
      (is_semi || is_anti) && !is_null_aware_anti && !encode && !check_rf &&
      !all_null_col && !col_has_nulls && probe_sel == nullptr && flat_i64 &&
      *ccur == kNil;
  const bool fast_unique_i64 =
      !build_left_mark_only && !fast_bitset_i64 && unique_keys && !is_semi &&
      !is_anti && !is_mark && !encode && !check_rf && !all_null_col &&
      !col_has_nulls && probe_sel == nullptr && flat_i64 && *ccur == kNil &&
      !use_swiss16 &&
      (direct.mode == PipelineJoinHashIndex::DirectMode::kArray ||
       use_singleton || batched);
  // L15 First-Hit Expand split: probe all rows in the compiled loop, emit 1:1
  // hits inline, and route only 1:N chains (`next != kNil`) to continuation.
  const bool fast_first_hit_i64 =
      !build_left_mark_only && !fast_bitset_i64 && !fast_unique_i64 &&
      !unique_keys && !is_semi && !is_anti && !is_mark && !encode &&
      !check_rf && !all_null_col && !col_has_nulls && probe_sel == nullptr &&
      flat_i64 && *ccur == kNil && !use_swiss16 &&
      (direct.mode == PipelineJoinHashIndex::DirectMode::kArray || batched);
  // F1/L15 compiled star-step path: handles selected/nullable probe batches
  // and Semi/Anti on FlatAoS16 / DirectArray / Bitset / Singleton without
  // dropping to the scalar C++ loop or `ProbeFlatAoS16Batch`.
  const bool fast_star_step_i64 =
      !build_left_mark_only && !fast_bitset_i64 && !fast_unique_i64 &&
      !fast_first_hit_i64 &&
      (unique_keys || ((is_semi || is_anti) &&
                       (build_matched == nullptr || build_matched->empty()))) &&
      !is_mark && !is_null_aware_anti && !encode && !check_rf &&
      !all_null_col && flat_i64 && *ccur == kNil && !use_swiss16 &&
      (direct.mode == PipelineJoinHashIndex::DirectMode::kBitset ||
       direct.mode == PipelineJoinHashIndex::DirectMode::kArray ||
       use_singleton || batched) &&
      (direct.mode != PipelineJoinHashIndex::DirectMode::kBitset || is_semi ||
       is_anti);
  // F1/L7: acquire ONLY the single per-layout kernel needed by the selected
  // probe path so cold processes never compile unused layouts.
  std::optional<JitHtProbeStage::Kernel> needed_ht_kernel;
  if (!all_null_col && key_col.encoding != TileEncoding::kConst &&
      (batched || use_direct)) {
    if (fast_bitset_i64) {
      needed_ht_kernel = JitHtProbeStage::Kernel::kBitset;
    } else if (fast_unique_i64) {
      if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
        needed_ht_kernel = JitHtProbeStage::Kernel::kDirectFirstHit;
      } else if (use_singleton) {
        needed_ht_kernel = JitHtProbeStage::Kernel::kSingleton;
      } else {
        needed_ht_kernel = JitHtProbeStage::Kernel::kFlatPairs;
      }
    } else if (fast_first_hit_i64) {
      needed_ht_kernel =
          direct.mode == PipelineJoinHashIndex::DirectMode::kArray
              ? JitHtProbeStage::Kernel::kDirectFirstHit
              : JitHtProbeStage::Kernel::kFlatFirstHit;
    } else if (fast_star_step_i64) {
      if (direct.mode == PipelineJoinHashIndex::DirectMode::kBitset) {
        needed_ht_kernel = JitHtProbeStage::Kernel::kStarStepBitset;
      } else if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
        needed_ht_kernel = JitHtProbeStage::Kernel::kStarStepDirect;
      } else if (use_singleton) {
        needed_ht_kernel = JitHtProbeStage::Kernel::kStarStepSingleton;
      } else {
        needed_ht_kernel = JitHtProbeStage::Kernel::kStarStepFlat16;
      }
    } else if (batched) {
      needed_ht_kernel = use_swiss16 ? JitHtProbeStage::Kernel::kSwiss16
                                     : JitHtProbeStage::Kernel::kFlatHeads;
    }
  }
  const std::optional<JitHtProbeStage> ht_jit =
      needed_ht_kernel ? JitHtProbeStage::Acquire(*needed_ht_kernel)
                       : std::nullopt;
  auto find = [&](size_t r) {
    if (batched && r >= end) {
      begin = r;
      if (!may_skip) {
        end = r + std::min(n - r, matches.size());
        const size_t cnt = end - begin;
        if (use_swiss16) {
          if (ht_jit) {
            ht_jit->ProbeSwiss16Heads(slots.ctrl, slots.slots, slots.mask,
                                      flat_ints + begin, cnt, matches.data());
            stats.ht_probe_llvm_rows += cnt;
          } else {
            ProbeSwiss16HeadsTierC0(slots.ctrl, slots.slots, slots.mask,
                                    flat_ints + begin, cnt, matches.data());
          }
        } else if (ht_jit) {
          ht_jit->ProbeHeads(slots.slots, slots.mask, flat_ints + begin, cnt,
                             matches.data());
          stats.ht_probe_llvm_rows += cnt;
        } else if (HashInt64Batch(flat_ints + begin, cnt, hashes.data());
                   use_amac) {
          ProbeInt64Amac(slots, flat_ints + begin, hashes.data(), cnt,
                         matches.data());
          stats.ht_probe_cpp_fallback_rows += cnt;
        } else {
          ProbeFlatAoS16Batch(slots.slots, slots.mask, flat_ints, nullptr, 0,
                              begin, cnt, matches.data(), hashes.data());
          stats.ht_probe_cpp_fallback_rows += cnt;
        }
      } else {
        // Compact only non-NULL, RF-passing rows into a dense buffer so
        // rejected rows never trigger random hash-table probes and
        // kNullRowIndex entries are never dereferenced.
        const size_t scan_end = r + std::min(n - r, kProbeScanLimit);
        live_count = 0;
        live_cursor = 0;
        // Caller already verified row `r` is non-NULL and passed `rf`.
        live_keys[live_count] = key_int_at(r);
        live_rows[live_count] = static_cast<uint32_t>(r);
        ++live_count;
        size_t j = r + 1;
        for (; j < scan_end && live_count < matches.size(); ++j) {
          if (key_is_null(j)) continue;
          const int64_t k = key_int_at(j);
          if (filter_rf && rf->Reject(k)) continue;
          live_keys[live_count] = k;
          live_rows[live_count] = static_cast<uint32_t>(j);
          ++live_count;
        }
        end = j;
        if (use_swiss16) {
          if (ht_jit) {
            ht_jit->ProbeSwiss16Heads(slots.ctrl, slots.slots, slots.mask,
                                      live_keys.data(), live_count,
                                      matches.data());
            stats.ht_probe_llvm_rows += live_count;
          } else {
            ProbeSwiss16HeadsTierC0(slots.ctrl, slots.slots, slots.mask,
                                    live_keys.data(), live_count,
                                    matches.data());
          }
        } else if (ht_jit) {
          ht_jit->ProbeHeads(slots.slots, slots.mask, live_keys.data(),
                             live_count, matches.data());
          stats.ht_probe_llvm_rows += live_count;
        } else if (HashInt64Batch(live_keys.data(), live_count, hashes.data());
                   use_amac) {
          ProbeInt64Amac(slots, live_keys.data(), hashes.data(), live_count,
                         matches.data());
          stats.ht_probe_cpp_fallback_rows += live_count;
        } else {
          ProbeFlatAoS16Batch(slots.slots, slots.mask, live_keys.data(),
                              nullptr, 0, 0, live_count, matches.data(),
                              hashes.data());
          stats.ht_probe_cpp_fallback_rows += live_count;
        }
      }
      // Count actual batch probe calls, not rows scanned or duplicate-chain
      // resumes.
      if (native) {
        ++stats.jit_probe_batches;
      }
    }
    if (batched) {
      return may_skip ? matches[live_cursor++] : matches[r - begin];
    }
    if (use_singleton) {
      return key_int_at(r) == singleton->key ? singleton->entry : kNil;
    }
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kBitset) {
      return direct.ContainsBit(key_int_at(r)) ? 0 : kNil;
    }
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
      const uint32_t h = direct.LookupHead(key_int_at(r));
      return h == PipelineJoinHashIndex::kDirectNil ? kNil
                                                    : static_cast<size_t>(h);
    }
    const auto k = key_int_at(r);
    return index.Find(HashInt64Key(k), k, {});
  };

  if (build_left_mark_only) {
    if (build_matched == nullptr || build_matched->empty() || encode ||
        direct.mode == PipelineJoinHashIndex::DirectMode::kBitset) {
      return false;
    }
    for (size_t r = *rcur; r < n; ++r) {
      ++actual_probe;
      if (key_is_null(r)) {
        df_null_rej += static_cast<uint64_t>(count_small);
        continue;
      }
      if (filter_rf) {
        ++df_probe;
        const bool rejected =
            (batched && r < end)
                ? (live_cursor >= live_count || live_rows[live_cursor] != r)
                : rf->Reject(key_int_at(r));
        if (rejected) {
          ++df_rej;
          continue;
        }
      }
      size_t entry = find(r);
      if (entry == kNil) {
        df_rej += static_cast<uint64_t>(count_small);
        continue;
      }
      while (entry != kNil) {
        const uint32_t bi = static_cast<uint32_t>(index.RowIndex(entry));
        std::atomic_ref<uint8_t> slot((*build_matched)[bi]);
        if (slot.load(std::memory_order_relaxed) == 0) {
          slot.store(1, std::memory_order_relaxed);
        }
        entry = unique_keys ? kNil : index.ChainNext(entry);
      }
    }
    *rcur = n;
    *ccur = kNil;
    stats.actual_probe_rows += actual_probe;
    stats.dynamic_filter_probe_rows += df_probe;
    stats.dynamic_filter_null_rejected += df_null_rej;
    stats.dynamic_filter_rejected += df_rej;
    return true;
  }

  // R15: Word64-batched 2VL/3VL mark-join probe (1 = match, 0 = false, NULL =
  // unknown when mark_null_aware and build is non-empty with probe/build NULL).
  if (is_mark) {
    const uint32_t take = static_cast<uint32_t>(std::min(cap, n - *rcur));
    const bool null_aware = jc.spec.mark_null_aware && jc.build_total_rows > 0;
    const bool build_has_null = jc.build_has_null_key;
    TileColumnWriter::Options wopts;
    wopts.zero_null_bitmap = false;
    ASSIGN_OR_RETURN(TileColumnWriter, mark_writer,
                     TileColumnWriter::BeginFlat(
                         out->arena, ValueType::kInt64,
                         PhysType::FromLogical(ValueType::kInt64), take,
                         /*may_have_nulls=*/null_aware, wopts));
    int64_t* mark_vals = mark_writer.DataAs<int64_t>();
    uint64_t* mark_nulls = mark_writer.NullBitmap();
    uint32_t null_count = 0;
    psel->resize(take);
    for (uint32_t base = 0; base < take; base += 64U) {
      const uint32_t len = std::min<uint32_t>(64U, take - base);
      const uint64_t valid_mask =
          len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1ULL);
      uint64_t mark_word = 0ULL;
      uint64_t probe_null_word = 0ULL;
      for (uint32_t b = 0; b < len; ++b) {
        const uint32_t i = base + b;
        const size_t r = *rcur + i;
        (*psel)[i] = static_cast<uint32_t>(r);
        if (key_is_null(r)) {
          probe_null_word |= (uint64_t{1} << b);
          mark_vals[i] = 0;
        } else if (find(r) != kNil) {
          mark_word |= (uint64_t{1} << b);
          mark_vals[i] = 1;
        } else {
          mark_vals[i] = 0;
        }
      }
      if (null_aware) {
        const uint64_t null_word =
            build_has_null ? (~mark_word & valid_mask) : probe_null_word;
        mark_nulls[base >> 6U] = null_word;
        null_count += static_cast<uint32_t>(std::popcount(null_word));
      }
    }
    const TileColumnView mark_col = mark_writer.Commit(take, null_count);
    TileView marked;
    if (probe_in_out_arena && *rcur == 0 && take == n &&
        !probe_chunk.HasSelection() && out->Empty()) {
      std::vector<TileColumnView> cols(probe_chunk.Columns().begin(),
                                       probe_chunk.Columns().end());
      cols.push_back(mark_col);
      marked.SetColumns(take, std::move(cols));
      if (probe_chunk.HasPositions()) {
        marked.SetPositions(probe_chunk.Positions());
      }
      for (const BufferPin& pin : probe_chunk.Pins()) {
        marked.AddPin(pin);
      }
    } else {
      RETURN_IF_FAIL(TileView::GatherInto(probe_chunk, *psel, out->arena,
                                          &marked, {},
                                          /*copy_strings=*/!probe_in_out_arena,
                                          /*preserve_dict=*/true));
      const RowPosition* pos = marked.Positions();
      std::vector<TileColumnView> cols(marked.Columns().begin(),
                                       marked.Columns().end());
      cols.push_back(mark_col);
      marked.SetColumns(take, std::move(cols));
      if (pos != nullptr) marked.SetPositions(pos);
    }
    RETURN_IF_FAIL(out->AppendTile(std::move(marked)));
    *rcur += take;
    stats.actual_probe_rows += take;
    stats.join_matches += take;
    if (ctx != nullptr) {
      ctx->r15_mark_mask_batches.fetch_add(1, std::memory_order_relaxed);
      if (use_singleton) {
        ctx->r13_singleton_batches.fetch_add(1, std::memory_order_relaxed);
      }
    }
    return true;
  }

  if (fast_bitset_i64) {
    const size_t take = std::min(cap, n - start_r);
    psel->resize(take);
    const size_t out_n =
        ht_jit ? ht_jit->ProbeBitset(direct.bits, direct.min_key,
                                     direct.span_minus_1, flat_ints, start_r,
                                     take, is_anti, psel->data())
               : ProbeBitsetTierC0(direct.bits, direct.min_key,
                                   direct.span_minus_1, flat_ints, start_r,
                                   take, is_anti, psel->data());
    if (ht_jit) stats.ht_probe_llvm_rows += take;
    psel->resize(out_n);
    *rcur = start_r + take;
    actual_probe = take;
    if (count_small && is_semi) df_rej = take - out_n;
  } else if (fast_unique_i64) {
    const size_t take = std::min(cap, n - start_r);
    psel->resize(take);
    bsel->resize(take);
    uint32_t* __restrict ps = psel->data();
    uint32_t* __restrict bs = bsel->data();
    size_t out_n = 0;
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
      out_n = ht_jit ? ht_jit->ProbeDirectArrayPairs(
                           direct.heads, direct.min_key, direct.span_minus_1,
                           flat_ints, start_r, take, nullptr, ps, bs, nullptr,
                           nullptr, nullptr)
                     : ProbeDirectArrayPairsTierC0(
                           direct.heads, direct.min_key, direct.span_minus_1,
                           flat_ints, start_r, take, nullptr, ps, bs, nullptr,
                           nullptr, nullptr);
      if (ht_jit) stats.ht_probe_llvm_rows += take;
    } else if (use_singleton) {
      const uint32_t srow =
          static_cast<uint32_t>(index.RowIndex(singleton->entry));
      out_n = ht_jit
                  ? ht_jit->ProbeSingletonPairs(singleton->key, srow, flat_ints,
                                                start_r, take, ps, bs)
                  : ProbeSingletonPairsTierC0(singleton->key, srow, flat_ints,
                                              start_r, take, ps, bs);
      if (ht_jit) stats.ht_probe_llvm_rows += take;
    } else if (ht_jit) {
      out_n = ht_jit->ProbePairs(slots.slots, slots.mask, flat_ints, start_r,
                                 take, index.EntriesData(), ps, bs);
      stats.ht_probe_llvm_rows += take;
      if (native) {
        stats.jit_probe_batches +=
            (take + kProbeBatchSize - 1U) / kProbeBatchSize;
      }
    } else {
      for (size_t off = 0; off < take; off += kProbeBatchSize) {
        const size_t cnt = std::min(kProbeBatchSize, take - off);
        const size_t base = start_r + off;
        HashInt64Batch(flat_ints + base, cnt, hashes.data());
        if (use_amac) {
          ProbeInt64Amac(slots, flat_ints + base, hashes.data(), cnt,
                         matches.data());
          stats.ht_probe_cpp_fallback_rows += cnt;
        } else {
          ProbeFlatAoS16Batch(slots.slots, slots.mask, flat_ints, nullptr, 0,
                              base, cnt, matches.data(), hashes.data());
          stats.ht_probe_cpp_fallback_rows += cnt;
          ++stats.jit_probe_batches;
        }
        for (size_t i = 0; i < cnt; ++i) {
          const size_t entry = matches[i];
          if (entry != kNil) {
            ps[out_n] = static_cast<uint32_t>(base + i);
            bs[out_n] = static_cast<uint32_t>(index.RowIndex(entry));
            ++out_n;
          }
        }
      }
    }
    psel->resize(out_n);
    bsel->resize(out_n);
    *rcur = start_r + take;
    actual_probe = take;
    if (count_small) df_rej = take - out_n;
  } else if (fast_first_hit_i64) {
    constexpr size_t kFhWindow = 256;
    std::array<uint32_t, kFhWindow> fh_p;
    std::array<uint32_t, kFhWindow> fh_b;
    std::array<uint32_t, kFhWindow> cont_p;
    std::array<uint64_t, kFhWindow> cont_next;
    while (*rcur < n && psel->size() < cap) {
      const size_t win_start = *rcur;
      const size_t win =
          std::min<size_t>({cap - psel->size(), n - win_start, kFhWindow});
      size_t cont_n = 0;
      size_t fh_n = 0;
      if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
        fh_n = ht_jit ? ht_jit->ProbeDirectArrayPairs(
                            direct.heads, direct.min_key, direct.span_minus_1,
                            flat_ints, win_start, win, index.EntriesData(),
                            fh_p.data(), fh_b.data(), cont_p.data(),
                            cont_next.data(), &cont_n)
                      : ProbeDirectArrayPairsTierC0(
                            direct.heads, direct.min_key, direct.span_minus_1,
                            flat_ints, win_start, win, index.EntriesData(),
                            fh_p.data(), fh_b.data(), cont_p.data(),
                            cont_next.data(), &cont_n);
      } else {
        fh_n = ht_jit ? ht_jit->ProbeFirstHitExpand(
                            slots.slots, slots.mask, flat_ints, win_start, win,
                            index.EntriesData(), fh_p.data(), fh_b.data(),
                            cont_p.data(), cont_next.data(), &cont_n)
                      : ProbeFlatAoS16FirstHitTierC0(
                            slots.slots, slots.mask, flat_ints, win_start, win,
                            index.EntriesData(), fh_p.data(), fh_b.data(),
                            cont_p.data(), cont_next.data(), &cont_n);
        if (native) {
          stats.jit_probe_batches +=
              (win + kProbeBatchSize - 1U) / kProbeBatchSize;
        }
      }
      if (ht_jit) stats.ht_probe_llvm_rows += win;
      if (cont_n == 0) {
        // 1:1 path: every matching lane in this window had a single build row.
        psel->insert(psel->end(), fh_p.data(), fh_p.data() + fh_n);
        bsel->insert(bsel->end(), fh_b.data(), fh_b.data() + fh_n);
        *rcur = win_start + win;
        actual_probe += win;
        if (count_small) df_rej += win - fh_n;
        continue;
      }
      // 1:N continuation region: preserve exact row order, `cap`, and resume
      // state (`*rcur`, `*ccur`).
      size_t ci = 0;
      size_t consumed_rows = win;
      size_t matched_in_win = fh_n;
      for (size_t k = 0; k < fh_n; ++k) {
        if (psel->size() >= cap) {
          consumed_rows = static_cast<size_t>(fh_p[k]) - win_start;
          matched_in_win = k;
          *rcur = fh_p[k];
          *ccur = kNil;
          break;
        }
        const uint32_t pr = fh_p[k];
        psel->push_back(pr);
        bsel->push_back(fh_b[k]);
        if (ci < cont_n && cont_p[ci] == pr) {
          size_t entry = static_cast<size_t>(cont_next[ci++]);
          while (entry != kNil && psel->size() < cap) {
            psel->push_back(pr);
            bsel->push_back(static_cast<uint32_t>(index.RowIndex(entry)));
            entry = index.ChainNext(entry);
          }
          if (entry != kNil) {
            consumed_rows = static_cast<size_t>(pr) - win_start + 1U;
            matched_in_win = k + 1U;
            *rcur = pr;
            *ccur = entry;
            break;
          }
        }
      }
      if (*ccur == kNil && consumed_rows == win) {
        *rcur = win_start + win;
      }
      actual_probe += consumed_rows;
      if (count_small && consumed_rows >= matched_in_win) {
        df_rej += consumed_rows - matched_in_win;
      }
      if (*ccur != kNil) break;
    }
  } else if (fast_star_step_i64) {
    constexpr size_t kStarWin = 1024;
    std::array<uint16_t, kStarWin> surv_pos;
    std::array<uint32_t, kStarWin> step_build;
    std::array<uint32_t, kStarWin> slice_map;
    const bool need_build = !is_semi && !is_anti;
    const uint64_t* key_nulls = col_has_nulls ? key_col.null_bm : nullptr;
    auto layout = StageProgram::HtLayout::kFlatAoS16;
    const void* tbl_ptr = slots.slots;
    uint64_t param0 = slots.mask;
    uint64_t param1 = 0;
    const LowProbe::Entry* entries_ptr =
        need_build ? index.EntriesData() : nullptr;
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kBitset) {
      layout = StageProgram::HtLayout::kBitset;
      tbl_ptr = direct.bits;
      param0 = static_cast<uint64_t>(direct.min_key);
      param1 = direct.span_minus_1;
      entries_ptr = nullptr;
    } else if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
      layout = StageProgram::HtLayout::kDirectArray;
      tbl_ptr = direct.heads;
      param0 = static_cast<uint64_t>(direct.min_key);
      param1 = direct.span_minus_1;
      entries_ptr = nullptr;
    } else if (use_singleton) {
      layout = StageProgram::HtLayout::kSingleton;
      tbl_ptr = nullptr;
      param0 = static_cast<uint64_t>(singleton->key);
      param1 = static_cast<uint64_t>(index.RowIndex(singleton->entry));
      entries_ptr = nullptr;
    }
    const size_t take = std::min(cap, n - start_r);
    for (size_t off = 0; off < take; off += kStarWin) {
      const size_t win = std::min(kStarWin, take - off);
      const size_t base = start_r + off;
      const uint32_t* row_map = nullptr;
      if (probe_sel != nullptr) {
        row_map = probe_sel + base;
      } else if (base > 0) {
        for (size_t i = 0; i < win; ++i) {
          slice_map[i] = static_cast<uint32_t>(base + i);
        }
        row_map = slice_map.data();
      }
      const size_t out_n =
          ht_jit
              ? ht_jit->ProbeStarStep(
                    layout, tbl_ptr, param0, param1, entries_ptr, flat_ints,
                    key_nulls, row_map, nullptr, win, is_anti, surv_pos.data(),
                    need_build ? step_build.data() : nullptr)
              : ProbeStarStepTierC0(layout, tbl_ptr, param0, param1,
                                    entries_ptr, flat_ints, key_nulls, row_map,
                                    nullptr, win, is_anti, surv_pos.data(),
                                    need_build ? step_build.data() : nullptr);
      if (ht_jit) stats.ht_probe_llvm_rows += win;
      for (size_t i = 0; i < out_n; ++i) {
        psel->push_back(static_cast<uint32_t>(base + surv_pos[i]));
      }
      if (need_build) {
        bsel->insert(bsel->end(), step_build.data(), step_build.data() + out_n);
      }
    }
    *rcur = start_r + take;
    actual_probe = take;
    if (count_small && !is_anti) {
      const uint64_t null_cnt =
          CountNullProbeKeys(key_nulls, probe_sel, nullptr, start_r, take);
      const uint64_t total_rej = static_cast<uint64_t>(take - psel->size());
      df_null_rej = null_cnt;
      df_rej = total_rej > null_cnt ? total_rej - null_cnt : 0;
    }
  }

  const bool fast_handled = fast_bitset_i64 || fast_unique_i64 ||
                            fast_first_hit_i64 || fast_star_step_i64;
  while (!fast_handled && *rcur < n && psel->size() < cap) {
    const size_t r = *rcur;
    size_t entry = *ccur;
    if (entry == kNil) {
#if defined(__GNUC__) || defined(__clang__)
      if (!batched && !use_direct && prefetch && r + 8 < n &&
          !key_is_null(r + 8)) {
        const size_t pb =
            HashSpec::Bucket(HashInt64Key(key_int_at(r + 8)), slots.mask);
        __builtin_prefetch(&slots.slots[pb], 0, 1);
      }
#endif
      ++actual_probe;
      const bool is_null = key_is_null(r);
      if (is_anti) {
        if (is_null) {
          if (!is_null_aware_anti) {
            psel->push_back(static_cast<uint32_t>(r));
          }
          ++(*rcur);
          continue;
        }
        if (find(r) == kNil) {
          psel->push_back(static_cast<uint32_t>(r));
        }
        ++(*rcur);
        continue;
      }
      if (check_rf) {
        ++df_probe;
        if (is_null) {
          ++df_null_rej;
          ++(*rcur);
          continue;
        }
        const bool rejected =
            (batched && r < end)
                ? (live_cursor >= live_count || live_rows[live_cursor] != r)
                : rf->Reject(key_int_at(r));
        if (rejected) {
          ++df_rej;
          ++(*rcur);
          continue;
        }
      } else if (is_null) {
        df_null_rej += static_cast<uint64_t>(count_small);
        ++(*rcur);
        continue;
      }
      entry = find(r);
      if (entry == kNil) {
        df_rej += static_cast<uint64_t>(count_small);
        ++(*rcur);
        continue;
      }
    }
    if (is_semi) {
      psel->push_back(static_cast<uint32_t>(r));
      if (direct.mode != PipelineJoinHashIndex::DirectMode::kBitset) {
        bsel->push_back(static_cast<uint32_t>(index.RowIndex(entry)));
      }
      *ccur = kNil;
      ++(*rcur);
      continue;
    }
    if (encode) {
      const auto count = jc.match_counts[entry];
      weights->values[psel->size()] = count;
      logical_matches += count;
      psel->push_back(static_cast<uint32_t>(r));
      ++(*rcur);
      continue;
    }
    if (unique_keys) {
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
    const bool copy_probe_s = !probe_in_out_arena;
    const bool probe_is_identity =
        probe_in_out_arena &&
        (unique_keys || is_semi || is_anti || is_mark || encode) &&
        start_r == 0 && emitted == n && !probe_chunk.HasSelection();
    if (encode) {
      weights->size = emitted;
      if (probe_is_identity && out->Empty() &&
          !jc.output_layout.probe.empty() &&
          std::ranges::all_of(jc.output_layout.probe, [&](size_t slot) {
            return slot < probe_chunk.ColumnCount();
          })) {
        std::vector<TileColumnView> cols;
        cols.reserve(jc.output_layout.probe.size());
        for (const size_t slot : jc.output_layout.probe) {
          cols.push_back(probe_chunk.Col(slot));
        }
        TileView borrowed;
        borrowed.SetColumns(static_cast<uint32_t>(emitted), std::move(cols));
        if (probe_chunk.HasPositions()) {
          borrowed.SetPositions(probe_chunk.Positions());
        }
        for (const BufferPin& pin : probe_chunk.Pins()) {
          borrowed.AddPin(pin);
        }
        RETURN_IF_FAIL(out->AppendTile(std::move(borrowed)));
      } else {
        RETURN_IF_FAIL(out->AppendGather(
            probe_chunk, *psel, std::span<const size_t>(jc.output_layout.probe),
            /*copy_strings=*/copy_probe_s));
      }
    } else if (is_semi || is_anti) {
      if (probe_is_identity && out->Empty()) {
        TileView borrowed = probe_chunk;
        RETURN_IF_FAIL(out->AppendTile(std::move(borrowed)));
        if (ctx != nullptr) {
          ctx->r15_existence_filter_batches.fetch_add(
              1, std::memory_order_relaxed);
        }
      } else if (probe_in_out_arena && out->Empty() && !out->builder.Active()) {
        // R15: zero-copy domain.filter via composed selection vector.
        ASSIGN_OR_RETURN(uint32_t*, sel,
                         out->arena.AllocTypedPadded<uint32_t>(emitted, false));
        if (probe_sel != nullptr) {
          for (size_t i = 0; i < emitted; ++i) {
            sel[i] = probe_sel[(*psel)[i]];
          }
        } else {
          std::memcpy(sel, psel->data(), emitted * sizeof(uint32_t));
        }
        TileView borrowed = probe_chunk;
        borrowed.SetSelection(sel, static_cast<uint32_t>(emitted));
        RETURN_IF_FAIL(out->AppendTile(std::move(borrowed)));
        if (ctx != nullptr) {
          ctx->r15_existence_filter_batches.fetch_add(
              1, std::memory_order_relaxed);
        }
      } else {
        RETURN_IF_FAIL(out->AppendGather(probe_chunk, *psel, std::nullopt,
                                         /*copy_strings=*/copy_probe_s));
      }
    } else {
      bool repeated = false;
      if (!output_columns.empty()) {
        ASSIGN_OR_RETURN(bool, rep,
                         ProjectRepeatedRows(jc, probe_chunk, *psel, out));
        repeated = rep;
      }
      if (!repeated) {
        const TileView& build_tile = *jc.build_tile;
        const bool bl = jc.spec.build_left;
        const bool copy_build_s = build_tile.Pins().empty();
        if (output_columns.empty() && !out->Empty()) {
          RETURN_IF_FAIL(out->EnsureBuilderUntyped(build_tile.ColumnCount() +
                                                   probe_chunk.ColumnCount()));
          RETURN_IF_FAIL(out->builder.AppendJoinedGather(
              bl ? build_tile : probe_chunk, bl ? *bsel : *psel,
              bl ? probe_chunk : build_tile, bl ? *psel : *bsel, std::nullopt,
              std::nullopt, /*copy_strings=*/true,
              TileJoinPositionSide::kLeft));
        } else {
          TileView joined;
          RETURN_IF_FAIL(GatherJoinedToTile(
              bl ? build_tile : probe_chunk, bl ? *bsel : *psel,
              bl ? copy_build_s : copy_probe_s, bl ? probe_chunk : build_tile,
              bl ? *psel : *bsel, bl ? copy_probe_s : copy_build_s,
              TileJoinPositionSide::kLeft, output_columns, out->arena, &joined,
              /*borrow_left_identity=*/!bl && probe_is_identity,
              /*borrow_right_identity=*/bl && probe_is_identity,
              /*indices_validated=*/true));
          RETURN_IF_FAIL(out->AppendTile(std::move(joined)));
        }
      }
    }
    if (id_emitter.Active() && !encode && !is_semi && !is_anti) {
      for (const uint32_t bi : *bsel) {
        id_emitter.out->push_back(id_emitter.Map(bi));
      }
    }
  }
  stats.actual_probe_rows += actual_probe;
  stats.dynamic_filter_probe_rows += df_probe;
  stats.dynamic_filter_null_rejected += df_null_rej;
  stats.dynamic_filter_rejected += df_rej;
  stats.join_matches += encode ? logical_matches : emitted;
  if (ctx != nullptr && use_singleton && actual_probe > 0U) {
    ctx->r13_singleton_batches.fetch_add(1, std::memory_order_relaxed);
  }
  return true;
}

// Use the same 70% load limit for admission, initial allocation and
// rehash. Counts that cannot fit even the chain entries must never wrap.
size_t JoinSlotCount(uint64_t rows) noexcept {
  if (rows > SIZE_MAX / std::max<size_t>(16, sizeof(LowProbe::Entry)))
    return SIZE_MAX;
  return std::bit_ceil(
      std::max<size_t>(16, (static_cast<size_t>(rows) * 10 + 6) / 7));
}

// When owners reload independently the downstream consumer keeps half
// the budget. Use the same split for planning and for actual replay.
size_t GraceReloadBudget(size_t budget, size_t owners) noexcept {
  return owners > 1 ? budget / 2 / owners : budget;
}

uint32_t GraceRootBits(size_t budget, size_t workers, size_t estimate,
                       size_t* writer_bytes) noexcept {
  const auto limit =
      RecursivePartitioner::ComputeFanoutBits(budget, writer_bytes);
  if (!budget || !estimate) return limit;
  // Leave half of each reload share for the hash index, key arena and
  // reader buffers. Keep enough buckets for parallel owners within the
  // writer budget. Actual bytes govern all recursive splits.
  const size_t target =
      std::max<size_t>(1, GraceReloadBudget(budget, workers) / 2);
  const size_t needed = 1 + (estimate - 1) / target;
  const auto bits = std::bit_width(std::max({size_t{8}, workers, needed}) - 1);
  return std::min(limit, static_cast<uint32_t>(bits));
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

using SwcJitCache = OocHashBuildSink::SwcJitCache;

struct GraceSwcScatterInput {
  std::span<const uint64_t> hashes{};
  uint64_t level_offset{0};
  uint32_t fanout_bits{0};
  const GraceBloom* bloom{nullptr};
  uint64_t* out_rejected{nullptr};
  SwcJitCache* jit_cache{nullptr};
};

// L8b/L23: Runs the LambSSA-compiled 64B SWC scatter kernel when eligible and
// budget-approved via `SwcPolicy::TryReserve`. Falls back (returns false) for
// `level_offset + fanout_bits > HashSpec::kRadixBits` (where
// `RecursivePartitioner::RadixBucketAtOffset` remixes via `MixHashWithDepth`),
// `fanout_bits` outside `[1, 6]`, tiny tiles, disabled/unavailable JIT, or
// grant pressure.
[[nodiscard]] bool TryScatterWithSwcJit(const TileView& tile, uint32_t begin,
                                        uint32_t end, size_t fanout,
                                        const GraceSwcScatterInput& swc,
                                        QueryMemoryGrant* grant,
                                        uint32_t* phys_rows,
                                        uint32_t* scattered, size_t* counts,
                                        size_t* kept_out) noexcept {
  const uint32_t span_n = end - begin;
  const bool has_bloom = swc.bloom != nullptr && swc.bloom->words != nullptr;
  if (swc.jit_cache == nullptr || !swc.jit_cache->enabled ||
      span_n < ooc::kSwcRadixMinRows || swc.hashes.size() < end ||
      swc.fanout_bits < SwcScatterDesc::kMinFanoutBits ||
      swc.fanout_bits > SwcScatterDesc::kMaxFanoutBits ||
      swc.level_offset > HashSpec::kRadixBits - swc.fanout_bits ||
      fanout != (size_t{1} << swc.fanout_bits)) {
    return false;
  }
  if (has_bloom &&
      (swc.bloom->count == 0 || !std::has_single_bit(swc.bloom->count))) {
    return false;
  }
  std::optional<QueryMemoryGrant::LocalBatchCache> swc_cache;
  if (!ooc::SwcPolicy::TryReserve(1, fanout, grant, &swc_cache)) {
    return false;
  }
  const bool has_sel = (tile.Selection().data() != nullptr) || (begin > 0);
  const auto kernel = JitSwcScatterStage::SelectKernel(has_bloom, has_sel);
  const JitSwcScatterStage* jit = swc.jit_cache->Get(kernel);
  if (jit == nullptr) {
    return false;
  }
  alignas(64) std::array<uint32_t, SwcScatterDesc::kMaxFanout *
                                       SwcScatterDesc::kLineSlots>
      swc_lines{};
  if ((reinterpret_cast<uintptr_t>(swc_lines.data()) & 63U) != 0U) {
    return false;
  }
  if (has_sel) {
    for (uint32_t i = 0; i < span_n; ++i) {
      phys_rows[i] = tile.MapRow(begin + i);
    }
  }
  std::array<uint32_t, SwcScatterDesc::kMaxFanout + 1> counts32{};
  std::array<uint32_t, SwcScatterDesc::kMaxFanout> cursors32{};
  std::array<uint32_t, SwcScatterDesc::kMaxFanout> swc_counts{};
  uint32_t rejected32 = 0;
  const SwcScatterDesc desc{
      .hashes = swc.hashes.data() + begin,
      .phys_rows = has_sel ? phys_rows : nullptr,
      .bloom_words = has_bloom ? swc.bloom->words.get() : nullptr,
      .bloom_mask =
          has_bloom ? static_cast<uint64_t>(swc.bloom->count - 1) : 0ULL,
      .counts = counts32.data(),
      .cursors = cursors32.data(),
      .scattered_out = scattered,
      .swc_lines = swc_lines.data(),
      .swc_counts = swc_counts.data(),
      .out_rejected = has_bloom ? &rejected32 : nullptr,
      .count = span_n,
      .fanout_bits = swc.fanout_bits,
      .bit_offset =
          static_cast<uint32_t>(64U - swc.level_offset - swc.fanout_bits),
  };
  const size_t kept = jit->Scatter(desc);
  if (has_bloom && swc.out_rejected != nullptr) {
    *swc.out_rejected += rejected32;
  }
  for (size_t b = 0; b <= fanout; ++b) {
    counts[b] = counts32[b];
  }
  *kept_out = kept;
  return true;
}

struct GraceBucketRef {
  GraceBucketRef(std::vector<WriterPtr>* w, std::vector<GraceRowBatch>* c,
                 std::vector<size_t>* bb, std::vector<GraceTileStage>* ts,
                 std::vector<uint64_t>* rc, std::vector<uint64_t>* eb,
                 size_t* tb, std::string* s) noexcept
      : writers(w),
        batches(c),
        batch_bytes(bb),
        tile_stages(ts),
        row_counts(rc),
        est_bytes(eb),
        total_bytes(tb),
        scratch(s) {}
  std::vector<WriterPtr>* writers;
  std::vector<GraceRowBatch>* batches;
  std::vector<size_t>* batch_bytes;
  std::vector<GraceTileStage>* tile_stages;
  std::vector<uint64_t>* row_counts;
  std::vector<uint64_t>* est_bytes;
  size_t* total_bytes;
  std::string* scratch;

  void SubtractTotalBytes(size_t bytes) const noexcept {
    *total_bytes = *total_bytes > bytes ? (*total_bytes - bytes) : 0;
  }

  Status FlushRowBatch(size_t b, BatchCache* cache) const {
    GraceRowBatch& batch = (*batches)[b];
    if (batch.empty()) {
      return Status::kSuccess;
    }
    const size_t flushed = (*batch_bytes)[b];
    const size_t init_slab = std::clamp<size_t>(flushed, kTileAlignBytes,
                                                TileArena::kMaxGrowthSlabBytes);
    TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
    TileView tile;
    RETURN_IF_FAIL(PackRowPairsToTile(batch, arena, &tile));
    RETURN_IF_FAIL(
        WriteTile((*writers)[b].get(), tile, scratch, kGraceWriteBatchBytes));
    batch.clear();
    (*batch_bytes)[b] = 0;
    SubtractTotalBytes(flushed);
    if (cache != nullptr && flushed > 0) {
      cache->Release(flushed);
    }
    return Status::kSuccess;
  }

  Status FlushTileStage(size_t b, BatchCache* cache,
                        QueryMemoryGrant* grant) const {
    if (tile_stages == nullptr || b >= tile_stages->size()) {
      return Status::kSuccess;
    }
    GraceTileStage& stage = (*tile_stages)[b];
    if (stage.Empty()) {
      return Status::kSuccess;
    }
    SpillSegmentWriter* writer = (*writers)[b].get();
    if (writer == nullptr) {
      SubtractTotalBytes(stage.charged_bytes);
      stage.Clear();
      return Status::kSuccess;
    }
    const size_t frame_cap = stage.last_frame_cap > 0
                                 ? std::max<size_t>(4096, stage.last_frame_cap)
                                 : kGraceWriteBatchBytes;
    const size_t num_chunks = stage.chunks.size();
    size_t written_prefix = 0;
    ScopeExit trim_partial([&]() noexcept {
      if (written_prefix == 0) {
        return;
      }
      if (written_prefix >= stage.chunks.size()) {
        SubtractTotalBytes(stage.charged_bytes);
        stage.Clear();
        return;
      }
      uint32_t drop_rows = 0;
      size_t drop_bytes = 0;
      for (size_t i = 0; i < written_prefix; ++i) {
        drop_rows += stage.chunks[i].tile.Size();
        drop_bytes += stage.chunks[i].est_bytes;
      }
      stage.chunks.erase(
          stage.chunks.begin(),
          stage.chunks.begin() + static_cast<std::ptrdiff_t>(written_prefix));
      stage.rows = stage.rows > drop_rows ? (stage.rows - drop_rows) : 0;
      stage.est_bytes =
          stage.est_bytes > drop_bytes ? (stage.est_bytes - drop_bytes) : 0;
    });
    std::array<uint32_t, kDefaultVectorSize> identity{};
    bool identity_ready = false;
    auto write_chunks_direct = [&](size_t begin, size_t end) -> Status {
      for (size_t k = begin; k < end; ++k) {
        RETURN_IF_FAIL(
            WriteTile(writer, stage.chunks[k].tile, scratch, frame_cap));
        written_prefix = k + 1;
      }
      return Status::kSuccess;
    };
    for (size_t g_begin = 0; g_begin < num_chunks;) {
      size_t g_end = g_begin + 1;
      uint32_t group_rows = stage.chunks[g_begin].tile.Size();
      size_t group_bytes = stage.chunks[g_begin].est_bytes;
      bool keep_pos = stage.chunks[g_begin].tile.Positions() != nullptr;
      while (g_end < num_chunks &&
             group_rows + stage.chunks[g_end].tile.Size() <=
                 static_cast<uint32_t>(kDefaultVectorSize)) {
        group_rows += stage.chunks[g_end].tile.Size();
        group_bytes += stage.chunks[g_end].est_bytes;
        keep_pos =
            keep_pos || (stage.chunks[g_end].tile.Positions() != nullptr);
        ++g_end;
      }
      if (g_end - g_begin == 1) {
        RETURN_IF_FAIL(write_chunks_direct(g_begin, g_end));
        g_begin = g_end;
        continue;
      }
      if (!identity_ready) {
        for (uint32_t i = 0; i < static_cast<uint32_t>(kDefaultVectorSize);
             ++i) {
          identity[i] = i;
        }
        identity_ready = true;
      }
      const size_t init_slab = std::clamp<size_t>(
          std::max<size_t>(group_bytes, kTileAlignBytes), kTileAlignBytes,
          std::min<size_t>(frame_cap, TileArena::kMaxGrowthSlabBytes));
      TileArena flush_arena(grant, TileArenaBilling::kGrantOrGlobal, init_slab);
      TileBuilder tb;
      TileView dense;
      Status coalesce_st = RunAllocSafe(
          [&]() -> Status {
            tb.ResetUntyped(flush_arena, stage.col_count, group_rows, keep_pos,
                            /*exact_capacity=*/true);
            for (size_t k = g_begin; k < g_end; ++k) {
              const TileView& chunk = stage.chunks[k].tile;
              // Stage arena outlives `WriteTile`, so skip copying strings.
              RETURN_IF_FAIL(tb.AppendGather(
                  chunk,
                  std::span<const uint32_t>(identity.data(), chunk.Size()),
                  std::nullopt, /*copy_strings=*/false));
            }
            return tb.Finish(&dense);
          },
          "Grace tile stage coalesce alloc failed");
      if (!coalesce_st.ok()) {
        tb.Abort();
        flush_arena.ReleaseAll();
        FlushUnusedCache(cache);
        RETURN_IF_FAIL(write_chunks_direct(g_begin, g_end));
        g_begin = g_end;
        continue;
      }
      RETURN_IF_FAIL(WriteTile(writer, dense, scratch, frame_cap));
      written_prefix = g_end;
      g_begin = g_end;
    }
    return Status::kSuccess;
  }

  Status Flush(size_t b, BatchCache* cache,
               QueryMemoryGrant* grant = nullptr) const {
    RETURN_IF_FAIL(FlushTileStage(b, cache, grant));
    return FlushRowBatch(b, cache);
  }

  Status FlushAll(BatchCache* cache, size_t start = 0,
                  QueryMemoryGrant* grant = nullptr) const {
    for (size_t b = start; b < writers->size(); ++b) {
      if ((*writers)[b] != nullptr) {
        RETURN_IF_FAIL(Flush(b, cache, grant));
      }
    }
    return Status::kSuccess;
  }

  Status Append(BatchCache* cache, size_t b, Row&& row, RowPosition pos,
                size_t rb, size_t batch_cap, size_t total_cap,
                QueryMemoryGrant* grant = nullptr) const {
    if (tile_stages != nullptr && b < tile_stages->size() &&
        !(*tile_stages)[b].Empty()) {
      RETURN_IF_FAIL(FlushTileStage(b, cache, grant));
    }
    if (total_cap > 0 && *total_bytes + rb > total_cap) {
      RETURN_IF_FAIL(FlushAll(cache, 0, grant));
    }
    if (cache != nullptr && !cache->Reserve(rb)) {
      RETURN_IF_FAIL(FlushAll(cache, 0, grant));
      cache->ReleaseAll();
      if (!cache->Reserve(rb)) {
        // Direct write without staging when row exceeds remaining grant.
        const std::pair<Row, RowPosition> single_row(std::move(row), pos);
        const size_t init_slab = std::clamp<size_t>(
            rb, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
        TileArena arena(nullptr, TileArenaBilling::kExternallyAccounted,
                        init_slab);
        TileView single;
        RETURN_IF_FAIL(
            PackRowPairsToTile(std::span(&single_row, 1), arena, &single));
        RETURN_IF_FAIL(WriteTile((*writers)[b].get(), single, scratch,
                                 kGraceWriteBatchBytes));
        ++(*row_counts)[b];
        (*est_bytes)[b] += rb;
        return Status::kSuccess;
      }
    }
    {
      ScopeExit undo([&]() {
        if (cache != nullptr && rb > 0) cache->Release(rb);
      });
      (*batches)[b].emplace_back(std::move(row), pos);
      undo.Release();
    }
    (*batch_bytes)[b] += rb;
    *total_bytes += rb;
    ++(*row_counts)[b];
    (*est_bytes)[b] += rb;
    if ((*batches)[b].size() >= kGraceWriteBatchRows ||
        (*batch_bytes)[b] >= batch_cap) {
      RETURN_IF_FAIL(FlushRowBatch(b, cache));
    }
    return Status::kSuccess;
  }

  // F3 (L23 + L8b) + R19-2: Direct columnar TileView spill using 64-byte
  // Software Write Combining radix scatter (`JitSwcScatterStage::Scatter` with
  // clean fallback to `ScatterRowIndicesWithSwc`) and grant-tracked per-bucket
  // columnar staging up to `frame_cap` (128 KiB target) / `4096` rows.
  Status AppendTile(PipelineContext* ctx, BatchCache* cache,
                    const TileView& tile, const GraceSwcScatterInput& swc,
                    size_t max_frame, size_t total_cap = 0) const {
    if (swc.out_rejected != nullptr) *swc.out_rejected = 0;
    const uint32_t n = tile.Size();
    if (n == 0) return Status::kSuccess;
    const size_t fanout = writers->size();
    if (fanout == 0 || swc.hashes.size() < n) {
      return StatusError(Sc::kInvalidArgument,
                         "invalid fanout or hashes in Grace AppendTile");
    }
    QueryMemoryGrant* grant = ctx != nullptr ? &ctx->grant : nullptr;
    const size_t per_row_base =
        sizeof(Row) + sizeof(RowPosition) + tile.ColumnCount() * sizeof(Value);
    const size_t tile_bytes = std::max<size_t>(
        static_cast<size_t>(n) * per_row_base,
        tile.EstimateBytes() +
            static_cast<size_t>(n) * (sizeof(Row) + sizeof(RowPosition)));
    const size_t frame_cap = max_frame > 0 ? std::max<size_t>(4096, max_frame)
                                           : kGraceWriteBatchBytes;
    const size_t effective_total_cap =
        total_cap > 0 ? total_cap : GraceTotalStagingCapFor(0);
    const bool pressure = grant != nullptr && grant->SpillRequested();
    const bool has_bloom = swc.bloom != nullptr && swc.bloom->words != nullptr;
    const bool bloom_pow2 = has_bloom && swc.bloom->count > 0 &&
                            std::has_single_bit(swc.bloom->count);

    auto emit_range = [&](uint32_t begin, uint32_t end, uint32_t* phys_rows,
                          uint32_t* scattered, uint32_t* bucket_ids,
                          size_t* counts, size_t* cursor) -> Status {
      size_t kept = 0;
      if (!TryScatterWithSwcJit(tile, begin, end, fanout, swc, grant, phys_rows,
                                scattered, counts, &kept)) {
        const uint32_t span_n = end - begin;
        uint64_t rejected = 0;
        for (uint32_t i = 0; i < span_n; ++i) {
          phys_rows[i] = tile.MapRow(begin + i);
          const uint64_t h = swc.hashes[begin + i];
          if (bloom_pow2) {
            const uint64_t mask = BlockedBloomRuntimeFilter::WordMask(h);
            if ((swc.bloom->words[(h >> 32U) & (swc.bloom->count - 1)] &
                 mask) != mask) {
              bucket_ids[i] = ooc::kSwcSkipBucket;
              ++rejected;
              continue;
            }
          }
          bucket_ids[i] = RecursivePartitioner::RadixBucketAtOffset(
              h, swc.level_offset, swc.fanout_bits);
        }
        if (bloom_pow2 && swc.out_rejected != nullptr) {
          *swc.out_rejected += rejected;
        }
        kept = ooc::ScatterRowIndicesWithSwc(
            fanout, std::span<const uint32_t>(bucket_ids, span_n),
            std::span<const uint32_t>(phys_rows, span_n), grant, counts, cursor,
            scattered);
      }
      if (kept == 0) return Status::kSuccess;
      // `scattered` holds physical row indices (via `tile.MapRow`), so strip
      // any selection before passing to `TileBuilder::AppendGather`.
      TileView raw_tile = tile;
      raw_tile.ClearSelection();
      if (pressure) {
        RETURN_IF_FAIL(FlushAll(cache, 0, grant));
      }
      for (size_t b = 0; b < fanout; ++b) {
        const size_t b_begin = counts[b];
        const size_t b_end = counts[b + 1];
        if (b_begin == b_end) continue;
        if ((*writers)[b] == nullptr) continue;
        if (!(*batches)[b].empty()) {
          RETURN_IF_FAIL(FlushRowBatch(b, cache));
        }
        const size_t cnt = b_end - b_begin;
        const uint64_t est = std::max<uint64_t>(
            1, (tile_bytes / n) * cnt + ((tile_bytes % n) * cnt) / n);
        TileView sel_view = tile;
        sel_view.SetSelection(scattered + b_begin, static_cast<uint32_t>(cnt));
        auto write_direct = [&]() -> Status {
          if (tile_stages != nullptr && b < tile_stages->size() &&
              !(*tile_stages)[b].Empty()) {
            RETURN_IF_FAIL(FlushTileStage(b, cache, grant));
          }
          RETURN_IF_FAIL(
              WriteTile((*writers)[b].get(), sel_view, scratch, frame_cap));
          (*row_counts)[b] += cnt;
          (*est_bytes)[b] += est;
          return Status::kSuccess;
        };
        if (pressure || tile_stages == nullptr ||
            cnt >= kGraceTileStageMaxRows || est >= frame_cap) {
          RETURN_IF_FAIL(write_direct());
          continue;
        }
        if (tile_stages->size() < fanout) {
          const Status resize_st =
              RunAllocSafe([&]() { tile_stages->resize(fanout); },
                           "Grace tile stage resize failed");
          if (!resize_st.ok()) {
            RETURN_IF_FAIL(FlushAll(cache, 0, grant));
            RETURN_IF_FAIL(write_direct());
            continue;
          }
        }
        GraceTileStage& stage = (*tile_stages)[b];
        if (!stage.Empty() && stage.col_count != tile.ColumnCount()) {
          RETURN_IF_FAIL(FlushTileStage(b, cache, grant));
        }
        if (effective_total_cap > 0 &&
            *total_bytes + static_cast<size_t>(est) > effective_total_cap) {
          RETURN_IF_FAIL(FlushAll(cache, 0, grant));
        }
        if (!stage.arena) {
          const size_t init_slab = std::clamp<size_t>(
              std::max<size_t>(static_cast<size_t>(est),
                               std::min<size_t>(4096, frame_cap)),
              kTileAlignBytes,
              std::min<size_t>(frame_cap, TileArena::kMaxGrowthSlabBytes));
          stage.arena.emplace(grant, TileArenaBilling::kGrantOrGlobal,
                              init_slab);
        }
        const TileArena::Watermark mark = stage.arena->Mark();
        TileBuilder tb;
        TileView chunk;
        const Status stage_st = RunAllocSafe(
            [&]() -> Status {
              tb.ResetFromColumns(
                  *stage.arena, raw_tile.Columns(), static_cast<uint32_t>(cnt),
                  /*keep_positions=*/raw_tile.Positions() != nullptr,
                  /*exact_capacity=*/true);
              RETURN_IF_FAIL(tb.AppendGather(
                  raw_tile, std::span<const uint32_t>(scattered + b_begin, cnt),
                  std::nullopt, /*copy_strings=*/true));
              RETURN_IF_FAIL(tb.Finish(&chunk));
              stage.chunks.push_back(GraceStagedTileChunk{
                  .tile = std::move(chunk),
                  .est_bytes = static_cast<size_t>(est),
              });
              return Status::kSuccess;
            },
            "Grace tile stage append failed");
        if (!stage_st.ok()) {
          tb.Abort();
          stage.arena->Rewind(mark);
          if (stage.Empty()) {
            stage.Clear();
          }
          RETURN_IF_FAIL(FlushAll(cache, 0, grant));
          FlushUnusedCache(cache);
          RETURN_IF_FAIL(write_direct());
          continue;
        }
        stage.col_count = tile.ColumnCount();
        stage.rows += static_cast<uint32_t>(cnt);
        stage.est_bytes += static_cast<size_t>(est);
        stage.last_frame_cap = frame_cap;
        const size_t prev_charged = stage.charged_bytes;
        const size_t next_charged = stage.arena->CapacityBytes();
        SubtractTotalBytes(prev_charged);
        *total_bytes += next_charged;
        stage.charged_bytes = next_charged;
        (*row_counts)[b] += cnt;
        (*est_bytes)[b] += est;
        if (stage.rows >= kGraceTileStageMaxRows ||
            stage.chunks.size() >= kGraceTileStageMaxChunks ||
            stage.arena->UsedBytes() >= frame_cap) {
          RETURN_IF_FAIL(FlushTileStage(b, cache, grant));
        }
      }
      return Status::kSuccess;
    };

    if (n <= kDefaultVectorSize && fanout <= ooc::kMaxSwcRadixFanout) {
      std::array<size_t, ooc::kMaxSwcRadixFanout + 1> counts_arr{};
      std::array<size_t, ooc::kMaxSwcRadixFanout + 1> cursor_arr{};
      std::array<uint32_t, kDefaultVectorSize> phys_arr{};
      std::array<uint32_t, kDefaultVectorSize> scattered_arr{};
      std::array<uint32_t, kDefaultVectorSize> bucket_arr{};
      return emit_range(0, n, phys_arr.data(), scattered_arr.data(),
                        bucket_arr.data(), counts_arr.data(),
                        cursor_arr.data());
    }

    std::vector<size_t> counts_vec;
    std::vector<size_t> cursor_vec;
    std::vector<uint32_t> phys_vec;
    std::vector<uint32_t> scattered_vec;
    std::vector<uint32_t> bucket_vec;
    const Status alloc_st = RunAllocSafe(
        [&]() {
          counts_vec.resize(fanout + 1);
          cursor_vec.resize(fanout + 1);
          phys_vec.resize(n);
          scattered_vec.resize(n);
          bucket_vec.resize(n);
        },
        "Grace AppendTile scratch alloc failed");
    if (!alloc_st.ok()) {
      if (fanout <= ooc::kMaxSwcRadixFanout) {
        constexpr uint32_t kStackChunk = 64;
        std::array<size_t, ooc::kMaxSwcRadixFanout + 1> counts_arr{};
        std::array<size_t, ooc::kMaxSwcRadixFanout + 1> cursor_arr{};
        std::array<uint32_t, kStackChunk> phys_arr{};
        std::array<uint32_t, kStackChunk> scattered_arr{};
        std::array<uint32_t, kStackChunk> bucket_arr{};
        for (uint32_t begin = 0; begin < n; begin += kStackChunk) {
          RETURN_IF_FAIL(PollCancel(ctx, begin));
          const uint32_t end = std::min<uint32_t>(n, begin + kStackChunk);
          RETURN_IF_FAIL(emit_range(begin, end, phys_arr.data(),
                                    scattered_arr.data(), bucket_arr.data(),
                                    counts_arr.data(), cursor_arr.data()));
        }
        return Status::kSuccess;
      }
      return alloc_st;
    }
    return emit_range(0, n, phys_vec.data(), scattered_vec.data(),
                      bucket_vec.data(), counts_vec.data(), cursor_vec.data());
  }

  Status FinishBuckets(const PipelineContext* ctx, BatchCache* cache,
                       std::vector<OocBuildSpillBucket>* out,
                       bool check_cancel = false,
                       bool repartition = false) const {
    const size_t fanout = writers->size();
    QueryMemoryGrant* grant =
        ctx != nullptr ? const_cast<QueryMemoryGrant*>(&ctx->grant) : nullptr;
    out->resize(fanout);
    for (size_t b = 0; b < fanout; ++b) {
      if (check_cancel) {
        RETURN_IF_FAIL(PollCancel(ctx, b));
      }
      RETURN_IF_FAIL(Flush(b, cache, grant));
      if ((*row_counts)[b] > 0) {
        const auto written = (*writers)[b]->BytesWritten();
        ASSIGN_OR_RETURN(SpillSegmentId, seg, (*writers)[b]->Finish(false));
        if (repartition) OocQueryScope::RecordSpillPartition(written, true);
        (*out)[b] = OocBuildSpillBucket{
            .segment_ids = {seg},
            .encoded_bytes = written,
            .row_count = (*row_counts)[b],
            .estimated_bytes = (*est_bytes)[b],
        };
      } else {
        (*writers)[b]->Abort();
      }
    }
    writers->clear();
    batches->clear();
    if (tile_stages != nullptr) {
      tile_stages->clear();
    }
    return Status::kSuccess;
  }
};

struct GraceBucketSet {
  GraceBucketSet() = default;
  GraceBucketSet(const GraceBucketSet&) = delete;
  GraceBucketSet& operator=(const GraceBucketSet&) = delete;
  GraceBucketSet(GraceBucketSet&&) = delete;
  GraceBucketSet& operator=(GraceBucketSet&&) = delete;
  ~GraceBucketSet() { AbortWriters(writers, batches, &tile_stages); }

  std::vector<WriterPtr> writers;
  std::vector<GraceRowBatch> batches;
  std::vector<size_t> batch_bytes;
  std::vector<GraceTileStage> tile_stages;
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
    batches.resize(fanout);
    batch_bytes.assign(fanout, 0);
    tile_stages.clear();
    row_counts.assign(fanout, 0);
    est_bytes.assign(fanout, 0);
    total_bytes = 0;
    for (size_t b = start; b < fanout; ++b) {
      writers[b] = std::make_unique<SpillSegmentWriter>(store, wbuf);
    }
  }

  GraceBucketRef Ref() noexcept {
    return {&writers,    &batches,   &batch_bytes, &tile_stages,
            &row_counts, &est_bytes, &total_bytes, &scratch};
  }

  Status Append(BatchCache* cache, size_t b, Row&& row, RowPosition pos,
                size_t rb) {
    return Ref().Append(cache, b, std::move(row), pos, rb, batch_cap,
                        total_cap);
  }
};

void MoveBucketSetTo(GraceBucketSet& src, std::vector<WriterPtr>& writers,
                     std::vector<GraceRowBatch>& batches,
                     std::vector<size_t>& batch_bytes,
                     std::vector<GraceTileStage>& tile_stages,
                     std::vector<uint64_t>& row_counts,
                     std::vector<uint64_t>& est_bytes,
                     size_t& total_bytes) noexcept {
  writers = std::move(src.writers);
  batches = std::move(src.batches);
  batch_bytes = std::move(src.batch_bytes);
  tile_stages = std::move(src.tile_stages);
  row_counts = std::move(src.row_counts);
  est_bytes = std::move(src.est_bytes);
  total_bytes = src.total_bytes;
}

GraceBloom BeginGraceBloom(PipelineContext* ctx, const JoinCtx& jc,
                           size_t budget) {
  const auto& spec = jc.spec;
  if (!spec.dynamic_filter || jc.any_null_safe ||
      !(spec.kind == JoinKind::kInner ||
        (spec.kind == JoinKind::kSemi && !spec.build_left)) ||
      spec.left_cols.empty() || spec.left_cols.size() != spec.right_cols.size())
    return {};
  const auto cols_in_bounds = [](const Schema& schema, const Slots& cols) {
    return std::ranges::all_of(
        cols, [&](slot_t slot) { return slot < schema.ColumnCount(); });
  };
  if (!cols_in_bounds(spec.left_schema, spec.left_cols) ||
      !cols_in_bounds(spec.right_schema, spec.right_cols))
    return {};
  // R19-1: Uses the canonical K14 partition hash shared by build and probe
  // (`PartitionHashForRow` / `ComputeJoinTilePartitionHashes`), so all
  // non-null-safe equi-joins where unmatched probe rows are dropped are sound
  // (including composite, DATE, DOUBLE, unsigned INT64, and CI VARCHAR keys).
  // Bound every local copy by its worker share, including during merge.
  const size_t bytes = std::bit_floor(std::min<size_t>(budget / 64, 1U << 20));
  GraceBloom filter;
  if (bytes < 64) return {};
  filter.charge.emplace(&ctx->grant, 0);
  if (!filter.charge->Reserve(bytes)) return {};
  filter.count = bytes / sizeof(uint64_t);
  filter.words.reset(new (std::nothrow) uint64_t[filter.count]());
  if (!filter.words) return {};
  return filter;
}

uint32_t BuildBucket(const JoinCtx& jc, const Row& row, std::string* scratch,
                     GraceBloom& filter) {
  const uint64_t h = PartitionHashForRow(row, BuildCols(jc.spec),
                                         NullSafePtr(jc.spec, jc.any_null_safe),
                                         jc.any_null_safe, scratch);
  if (filter.words)
    filter.words[(h >> 32U) & (filter.count - 1)] |=
        BlockedBloomRuntimeFilter::WordMask(h);
  return RecursivePartitioner::RadixBucket(h, 0, jc.root_fanout_bits);
}

std::optional<uint32_t> ProbeBucket(JoinCtx& jc, const Row& row,
                                    std::string* scratch) {
  const uint64_t h = PartitionHashForRow(row, ProbeCols(jc.spec),
                                         NullSafePtr(jc.spec, jc.any_null_safe),
                                         jc.any_null_safe, scratch);
  const auto& filter = jc.grace_bloom;
  if (jc.finalized && filter.words) {
    ++jc.probe_stats.dynamic_filter_probe_rows;
    const uint64_t mask = BlockedBloomRuntimeFilter::WordMask(h);
    if ((filter.words[(h >> 32U) & (filter.count - 1)] & mask) != mask) {
      ++jc.probe_stats.dynamic_filter_rejected;
      return std::nullopt;
    }
  }
  return RecursivePartitioner::RadixBucket(h, 0, jc.root_fanout_bits);
}

template <typename W>
GraceBucketRef WorkerBucketRef(W& w) noexcept {
  return {&w.bucket_writers,           &w.bucket_batches,
          &w.bucket_batch_bytes,       &w.bucket_tile_stages,
          &w.bucket_row_counts,        &w.bucket_est_bytes,
          &w.bucket_total_batch_bytes, &w.codec_scratch};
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
Status IngestBuildRow(const Spec& spec, std::vector<Row>& rows,
                      std::vector<RowPosition>& pos, size_t& mem, size_t budget,
                      BatchCache* cache, size_t& peak, bool spilled, Row&& row,
                      RowPosition p, size_t rb, TransitionFn&& transition,
                      SpillFn&& spill) {
  if (spilled) {
    return spill(std::move(row));
  }
  const size_t next_idx = BuildIndexBytes(spec, rows.size() + 1);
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
    RETURN_IF_FAIL(gb.Flush(b, cache, ctx != nullptr ? &ctx->grant : nullptr));
    if ((*gb.row_counts)[b] == 0 ||
        (jc.build_buckets[b].row_count == 0 && !KeepProbeUnmatched(spec))) {
      (*gb.writers)[b]->Abort();
      continue;
    }
    ASSIGN_OR_RETURN(SpillSegmentId, pseg, (*gb.writers)[b]->Finish(false));
    OocQueryScope::RecordSpillPartition((*gb.writers)[b]->BytesWritten());
    probe_segs[b] = pseg;
  }
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<std::vector<SpillSegmentId>> staged(fanout);
        for (size_t b = start; b < fanout; ++b) {
          const uint64_t pc = (*gb.row_counts)[b];
          const bool keep_p = pc > 0 && (jc.build_buckets[b].row_count > 0 ||
                                         KeepProbeUnmatched(spec));
          if (keep_p && probe_segs[b] != kInvalidSeg) {
            staged[b].reserve(1);
          }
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
          if (keep_p && probe_segs[b] != kInvalidSeg) {
            staged[b].push_back(std::exchange(probe_segs[b], kInvalidSeg));
          }
          pairs->push_back(PairT{
              .build_segs = keep_b ? std::exchange(bb.segment_ids, {})
                                   : std::vector<SpillSegmentId>{},
              .build_rows = keep_b ? bb.row_count : 0,
              .build_bytes = keep_b ? bb.estimated_bytes : 0,
              .build_parent_bytes = jc.total_build_bytes,
              .probe_segs =
                  keep_p ? std::move(staged[b]) : std::vector<SpillSegmentId>{},
              .probe_rows = keep_p ? pc : 0,
              .probe_bytes = keep_p ? (*gb.est_bytes)[b] : 0,
              .depth = 0,
              .bit_offset = jc.root_fanout_bits,
              .side = nullptr,
          });
        }
        guard.committed = true;
        return Status::kSuccess;
      },
      "Grace probe bucket merge alloc failed");
}

struct WorkerProbeBucketResult {
  std::vector<SpillSegmentId> segs;
  std::vector<uint64_t> rows;
  std::vector<uint64_t> est_bytes;
  std::vector<uint64_t> written_bytes;
  Status status{Status::kSuccess};
};

void FinishWorkerProbeBuckets(PipelineContext* ctx, const JoinCtx& jc,
                              const GraceBucketRef& gb, BatchCache* cache,
                              size_t start, WorkerProbeBucketResult* out) {
  const Spec& spec = jc.spec;
  const size_t fanout = jc.build_buckets.size();
  out->status = RunAllocSafe(
      [&]() -> Status {
        out->segs.assign(fanout, kInvalidSeg);
        out->rows.assign(fanout, 0);
        out->est_bytes.assign(fanout, 0);
        out->written_bytes.assign(fanout, 0);
        for (size_t b = start; b < fanout; ++b) {
          RETURN_IF_FAIL(PollCancel(ctx, b));
          if ((*gb.writers)[b] == nullptr) {
            continue;
          }
          RETURN_IF_FAIL(
              gb.Flush(b, cache, ctx != nullptr ? &ctx->grant : nullptr));
          if ((*gb.row_counts)[b] == 0 || (jc.build_buckets[b].row_count == 0 &&
                                           !KeepProbeUnmatched(spec))) {
            (*gb.writers)[b]->Abort();
            continue;
          }
          ASSIGN_OR_RETURN(SpillSegmentId, pseg,
                           (*gb.writers)[b]->Finish(false));
          out->segs[b] = pseg;
          out->rows[b] = (*gb.row_counts)[b];
          out->est_bytes[b] = (*gb.est_bytes)[b];
          out->written_bytes[b] = (*gb.writers)[b]->BytesWritten();
        }
        return Status::kSuccess;
      },
      "Grace probe bucket finish alloc failed");
}

template <typename PairT>
Status MergeWorkerProbeBuckets(
    Ctx* ctx, JoinCtx& jc, std::span<WorkerProbeBucketResult> worker_results,
    size_t start, bool keep_build_only, std::vector<PairT>* pairs) {
  const Spec& spec = jc.spec;
  const size_t fanout = jc.build_buckets.size();
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<std::vector<SpillSegmentId>> staged(fanout);
        for (size_t b = start; b < fanout; ++b) {
          size_t cnt = 0;
          for (const auto& wr : worker_results) {
            if (b < wr.segs.size() && wr.segs[b] != kInvalidSeg) {
              ++cnt;
            }
          }
          if (cnt > 0) {
            staged[b].reserve(cnt);
          }
        }
        RETURN_IF_FAIL(ReservePairs(*pairs, fanout));
        for (size_t b = start; b < fanout; ++b) {
          uint64_t pc = 0;
          uint64_t pe = 0;
          uint64_t pw = 0;
          for (auto& wr : worker_results) {
            if (b < wr.segs.size() && wr.segs[b] != kInvalidSeg) {
              staged[b].push_back(std::exchange(wr.segs[b], kInvalidSeg));
              pc += wr.rows[b];
              pe += wr.est_bytes[b];
              pw += wr.written_bytes[b];
            }
          }
          if (!staged[b].empty()) {
            OocQueryScope::RecordSpillPartition(pw);
          }
          OocBuildSpillBucket& bb = jc.build_buckets[b];
          const bool keep_b =
              bb.row_count > 0 &&
              (pc > 0 || (keep_build_only && KeepBuildUnmatched(spec)));
          const bool keep_p =
              pc > 0 && (bb.row_count > 0 || KeepProbeUnmatched(spec));
          if (!keep_b) {
            DropSpillSegments(&ctx->spill_store, &bb.segment_ids);
          }
          if (!keep_p) {
            DropSpillSegments(&ctx->spill_store, &staged[b]);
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
              .probe_segs =
                  keep_p ? std::move(staged[b]) : std::vector<SpillSegmentId>{},
              .probe_rows = keep_p ? pc : 0,
              .probe_bytes = keep_p ? pe : 0,
              .depth = 0,
              .bit_offset = jc.root_fanout_bits,
              .side = nullptr,
          });
        }
        return Status::kSuccess;
      },
      "Grace probe bucket merge alloc failed");
}

void ObserveRowBuildKeyMeta(const Row& row, const Slots& build_cols,
                            std::vector<uint8_t>& key_ci, bool any_null_safe,
                            bool& has_null_key) noexcept {
  for (size_t i = 0; i < build_cols.size(); ++i) {
    const slot_t c = build_cols[i];
    if (c >= row.Count() || row[c].IsNull()) {
      has_null_key = has_null_key || !any_null_safe;
    } else if (HoldsCaseInsensitiveText(row[c])) {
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
  const TileView* tile{nullptr};
};

JoinSide SideOf(JoinCtx& jc) noexcept {
  return {.spec = jc.spec,
          .rows = jc.build_rows,
          .ci = &jc.build_key_ci,
          .idx = &jc.hash_index,
          .mode = jc.key_mode,
          .int_t = jc.int_key_type,
          .any_ns = jc.any_null_safe,
          .tile = jc.build_rows.empty() && jc.build_tile ? &*jc.build_tile
                                                         : nullptr};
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

// An existence join only asks whether some build key matches, so one row per
// key is enough. Keys that share index bytes under different tags are not
// duplicates: explicit binary conflicts with und:ci probes, untagged does not.
bool IsDuplicateExistenceKey(const JoinSide& s, const ExtractedJoinKey& k,
                             std::string_view bytes, const Row& row) {
  constexpr size_t kMaxChainSteps = 16;
  const auto& bcols = BuildCols(s.spec);
  const bool folds = AnyKeyFolds(*s.ci);
  size_t entry = s.idx->Find(k.hash, k.int_key, bytes);
  if (s.mode == KeyMode::kInt64) {
    return entry != kNil;
  }
  for (size_t step = 0; entry != kNil && step < kMaxChainSteps; ++step) {
    const Row& seen = s.rows[s.idx->RowIndex(entry)];
    const bool same = std::ranges::all_of(bcols, [&](slot_t c) {
      if (!SameKeyFoldTags(seen[c], row[c])) {
        return false;
      }
      if (!folds) {
        return true;
      }
      // Alike tags cannot conflict, so only a mismatch is left to look for.
      const StatusOr<bool> match = FoldedKeyPartMatches(seen[c], row[c]);
      return match.HasValue() && match.Value();
    });
    if (same) {
      return true;
    }
    entry = s.idx->ChainNext(entry);
  }
  return false;
}

Status BuildHashIndexFromRows(const Ctx* ctx, const JoinSide& s,
                              std::string* scratch, uint64_t mask = 4095U) {
  // Folded keys keep every tag in one chain, which an existence probe reads to
  // the end (CheckRestOfChain); duplicates must not make it long.
  const bool dedup = s.mode == KeyMode::kBytes && AnyKeyFolds(*s.ci) &&
                     IsExistenceDedupEligible(s.spec);
  return BuildHashIndexWithCallback(
      ctx, s, scratch,
      [&](size_t idx, const Row& row, const ExtractedJoinKey& k,
          std::string_view bk) {
        if (k.valid && !(dedup && IsDuplicateExistenceKey(s, k, bk, row))) {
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
        HoldsCaseInsensitiveText(probe_row[c])) {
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
  state.residual_unknown = false;
  state.next_entry =
      (pk.valid && (!s.rows.empty() || (s.tile && !s.tile->Empty())))
          ? s.idx->Find(pk.hash, pk.int_key, *scratch)
          : kNil;
  return pk;
}

Status StepContextProbe(JoinCtx& jc, bool track_matched, ProbeState& state,
                        JoinOutTile* out, size_t max_rows,
                        const BuildIdEmitter& id_emitter = {}) {
  return StepActiveProbeRow(
      jc.spec, jc.hash_index, jc.build_rows, jc.build_positions,
      track_matched ? &jc.build_matched : nullptr, false,
      MarkBuildFacts{.build_total_rows = jc.build_total_rows,
                     .build_has_null_key = jc.build_has_null_key,
                     .key_ci = &jc.build_key_ci},
      nullptr, nullptr, &state, out, max_rows, SideOf(jc).tile, id_emitter);
}

Status CopyTileSuffixPinned(const TileView& src, size_t from, TileView* out,
                            size_t* out_alloc_bytes = nullptr) {
  if (out_alloc_bytes != nullptr) {
    *out_alloc_bytes = 0;
  }
  if (from >= src.Size()) {
    out->Reset();
    return Status::kSuccess;
  }
  const uint32_t count = src.Size() - static_cast<uint32_t>(from);
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<uint32_t> idx(count);
        std::iota(idx.begin(), idx.end(), static_cast<uint32_t>(from));
        const size_t init_slab = std::clamp<size_t>(
            std::max(src.EstimateBytes(), EstimateTileMemoryBytes(src)),
            kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
        TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted,
                        init_slab);
        TileView copy;
        RETURN_IF_FAIL(TileView::GatherInto(src, idx, owned, &copy, {},
                                            /*copy_strings=*/true,
                                            /*preserve_dict=*/true));
        const size_t alloc_bytes = owned.CapacityBytes();
        ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
        if (pin) {
          copy.AddPin(std::move(pin));
        }
        if (out_alloc_bytes != nullptr) {
          *out_alloc_bytes = alloc_bytes;
        }
        *out = std::move(copy);
        return Status::kSuccess;
      },
      "Grace tile suffix copy failed", Sc::kTooBigData);
}

enum class SlotCollationTrace : uint8_t {
  kUnknown = 0,
  kTraced = 1,
  kKnownUncollated = 2,
};

SlotCollationTrace TraceOpChainUncollatedSlot(slot_t slot, const OpVec& ops,
                                              slot_t* out_slot) noexcept {
  for (size_t i = ops.size(); i-- > 0;) {
    const auto& op = ops[i];
    if (op == nullptr) {
      return SlotCollationTrace::kUnknown;
    }
    if (op->IsPassThrough() || !op->BlocksRuntimeFilterPushdown() ||
        dynamic_cast<const LimitOp*>(op.get()) != nullptr ||
        dynamic_cast<const AdjacentDistinctOp*>(op.get()) != nullptr) {
      continue;
    }
    if (const auto* proj = dynamic_cast<const ProjectOp*>(op.get())) {
      const auto& exprs = proj->Expressions();
      if (slot >= exprs.size() || !exprs[slot].expression) {
        return SlotCollationTrace::kUnknown;
      }
      const Expression& expr = exprs[slot].expression;
      if (expr->Type() == TypeTag::kColumnValue) {
        const int in_slot =
            proj->InputSchema().Offset(expr->AsColumnValue().GetColumnName());
        if (in_slot < 0) {
          return SlotCollationTrace::kUnknown;
        }
        slot = static_cast<slot_t>(in_slot);
        continue;
      }
      if (expr->Type() == TypeTag::kConstantValue) {
        const Value& v = expr->AsConstantValue().GetValue();
        if (v.IsNull() || (v.type == ValueType::kVarChar &&
                           CollationOf(v) == Collation::kNone && !v.IsJson())) {
          return SlotCollationTrace::kKnownUncollated;
        }
        return SlotCollationTrace::kUnknown;
      }
      return SlotCollationTrace::kUnknown;
    }
    return SlotCollationTrace::kUnknown;
  }
  *out_slot = slot;
  return SlotCollationTrace::kTraced;
}

bool SourceEmitsUncollatedVarchar(  // NOLINT(misc-no-recursion)
    const PipelineSource& source, slot_t slot, int depth = 0) noexcept {
  if (depth > 16) {
    return false;
  }
  if (source.EmitsUncollatedVarchar(slot)) {
    return true;
  }
  if (const auto* deferred =
          dynamic_cast<const DeferredPipelineSource*>(&source)) {
    const auto& bound = deferred->Bound();
    return bound != nullptr &&
           SourceEmitsUncollatedVarchar(*bound, slot, depth + 1);
  }
  if (const auto* hj =
          dynamic_cast<const OocAdaptiveHashProbeSource*>(&source)) {
    const OocHashJoinContext* jc = hj->State();
    if (jc == nullptr || !jc->finalized) {
      return false;
    }
    const Spec& spec = jc->spec;
    size_t raw_slot = slot;
    if (!jc->output_layout.slots.empty()) {
      if (raw_slot >= jc->output_layout.slots.size()) {
        return false;
      }
      raw_slot = jc->output_layout.slots[raw_slot];
    }
    const size_t lw = spec.left_schema.ColumnCount();
    const size_t rw = spec.right_schema.ColumnCount();
    bool from_build = false;
    slot_t side_slot = 0;
    if (IsExistenceJoin(spec.kind)) {
      from_build = spec.build_left;
      side_slot = static_cast<slot_t>(raw_slot);
    } else if (spec.kind == JoinKind::kMark) {
      if (raw_slot >= lw) {
        return false;
      }
      from_build = spec.build_left;
      side_slot = static_cast<slot_t>(raw_slot);
    } else if (spec.kind == JoinKind::kInner ||
               spec.kind == JoinKind::kLeftOuter ||
               spec.kind == JoinKind::kRightOuter ||
               spec.kind == JoinKind::kFullOuter ||
               spec.kind == JoinKind::kSingle) {
      if (raw_slot < lw) {
        from_build = spec.build_left;
        side_slot = static_cast<slot_t>(raw_slot);
      } else if (raw_slot < lw + rw) {
        from_build = !spec.build_left;
        side_slot = static_cast<slot_t>(raw_slot - lw);
      } else {
        return false;
      }
    } else {
      return false;
    }
    if (from_build) {
      const Schema& bschema = BuildSchema(spec);
      if (side_slot >= bschema.ColumnCount()) {
        return false;
      }
      const Column& bc = bschema.GetColumn(side_slot);
      if (bc.Type() != ValueType::kVarChar || bc.GetCollation() != 0) {
        return false;
      }
      return !jc->spilled &&
             (jc->build_tuples.has_value() || jc->build_total_rows == 0);
    }
    const Schema& pschema = ProbeSchema(spec);
    if (side_slot >= pschema.ColumnCount()) {
      return false;
    }
    const Column& pc = pschema.GetColumn(side_slot);
    if (pc.Type() != ValueType::kVarChar || pc.GetCollation() != 0 ||
        (jc->semi_intake_completed && jc->reduced_probe_store != nullptr)) {
      return false;
    }
    const PipelineSource* ps = hj->ProbeInput();
    if (ps == nullptr) {
      return false;
    }
    slot_t traced = 0;
    const SlotCollationTrace tr =
        TraceOpChainUncollatedSlot(side_slot, hj->ProbeOps(), &traced);
    if (tr == SlotCollationTrace::kKnownUncollated) {
      return true;
    }
    return tr == SlotCollationTrace::kTraced &&
           SourceEmitsUncollatedVarchar(*ps, traced, depth + 1);
  }
  return false;
}

// A probe value tagged und:ci can force a rebuild of the shared byte index.
// Trace each uncollated VARCHAR key backwards through collation-preserving ops
// (failing closed on computed expressions, COLLATE, STRUCT/ARRAY, or unknown
// ops) and require the upstream source to prove uncollated output.
bool ProbeMayPromoteCollation(const OocHashJoinSpec& spec,
                              const std::vector<uint8_t>& key_ci,
                              const PipelineSource& source,
                              const OpVec& ops) noexcept {
  const Schema& schema = ProbeSchema(spec);
  const auto& keys = ProbeCols(spec);
  for (size_t i = 0; i < keys.size(); ++i) {
    if (i < key_ci.size() && key_ci[i]) continue;
    const auto slot = keys[i];
    if (slot >= schema.ColumnCount()) return true;
    const auto& col = schema.GetColumn(slot);
    if (col.Type() == ValueType::kStruct || col.Type() == ValueType::kArray) {
      return true;
    }
    if (col.Type() != ValueType::kVarChar) {
      continue;
    }
    if (col.GetCollation() != 0) {
      return true;
    }
    slot_t traced = 0;
    const SlotCollationTrace tr =
        TraceOpChainUncollatedSlot(slot, ops, &traced);
    if (tr == SlotCollationTrace::kKnownUncollated) {
      continue;
    }
    if (tr == SlotCollationTrace::kUnknown ||
        !SourceEmitsUncollatedVarchar(source, traced)) {
      return true;
    }
  }
  return false;
}

void RegisterProbeCollationSource(JoinCtx& jc,
                                  const std::shared_ptr<PipelineSource>& source,
                                  const OpVec& ops) {
  const bool was_may_promote = jc.probe_may_promote_ci;
  jc.probe_may_promote_ci |=
      ProbeMayPromoteCollation(jc.spec, {}, *source, ops);
  const auto prev = jc.probe_source_weak.lock();
  auto same_ops = [&]() {
    if (jc.probe_ops_explain.size() != ops.size()) return false;
    for (size_t i = 0; i < ops.size(); ++i) {
      if (jc.probe_ops_explain[i].op.lock() != ops[i]) return false;
    }
    return true;
  };
  if (prev == source && same_ops()) {
    return;
  }
  if (!was_may_promote && prev == nullptr && jc.probe_ops_explain.empty()) {
    jc.probe_source_weak = source;
    if (!ops.empty()) {
      jc.SetProbeOpsExplain(ops);
    }
    return;
  }
  // Multiple distinct probe consumers share this context: clear the single
  // tracked source (unless semi-reduction EXPLAIN owns it) so Finalize stays
  // fail-closed.
  if (!jc.spec.semi_reduction) {
    jc.probe_source_weak.reset();
    jc.probe_ops_explain.clear();
  }
}

void RefreshProbeMayPromoteCollation(JoinCtx& jc) {
  if (!jc.probe_may_promote_ci ||
      (jc.semi_intake_completed && jc.reduced_probe_store != nullptr)) {
    return;
  }
  const auto ps = jc.probe_source_weak.lock();
  if (!ps) {
    return;
  }
  OpVec ops;
  ops.reserve(jc.probe_ops_explain.size());
  for (const auto& ref : jc.probe_ops_explain) {
    auto op = ref.op.lock();
    if (!op) {
      return;
    }
    ops.push_back(std::move(op));
  }
  jc.probe_may_promote_ci =
      ProbeMayPromoteCollation(jc.spec, jc.build_key_ci, *ps, ops);
}

bool CheckProbeRuntimeFilter(const JoinCtx& jc, bool enabled,
                             const TileView& tile, const Slots& pcols, size_t r,
                             OocHashProbeStats& st) {
  ++st.actual_probe_rows;
  if (!enabled) {
    return true;
  }
  ++st.dynamic_filter_probe_rows;
  if (pcols[0] >= tile.ColumnCount()) {
    ++st.dynamic_filter_null_rejected;
    return false;
  }
  const Value key = tile.ValueAt(pcols[0], static_cast<uint32_t>(r));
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

void NoteSmallBuildMiss(const JoinCtx& jc, size_t head, bool valid,
                        bool has_null, OocHashProbeStats& st) noexcept {
  if (head == kNil && ShouldCountSmallBuildRf(jc)) {
    ++((!valid && has_null) ? st.dynamic_filter_null_rejected
                            : st.dynamic_filter_rejected);
  }
}

Status PrepareProbeTileRow(PipelineContext* ctx, OocHashJoinContext& jc,
                           const Slots& pcols, const TileView& tile, size_t* r,
                           bool rf, bool prom, bool miss, ProbeState* ps,
                           std::string* ks, OocHashProbeStats& st,
                           bool* skipped) {
  *skipped = false;
  if (!CheckProbeRuntimeFilter(jc, rf, tile, pcols, *r, st)) {
    ++(*r);
    *skipped = true;
    return Status::kSuccess;
  }
  const auto ri = static_cast<uint32_t>((*r)++);
  ps->row = tile.RowAt(ri);
  ps->pos = tile.PositionAt(ri);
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
  const auto bucket = ProbeBucket(jc, row, ks);
  if (!bucket) {
    *went_p0 = false;
    return Status::kSuccess;
  }
  const uint32_t b = *bucket;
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

Status DrainUnmatchedBuildRows(
    const PipelineContext* ctx, const OocHashJoinSpec& spec,
    const std::vector<Row>& rows, const std::vector<RowPosition>& positions,
    const std::vector<uint8_t>& matched, size_t* cursor, JoinOutTile* out,
    size_t max_rows, const BuildIdEmitter& id_emitter = {}) {
  const bool build_left_mark = spec.build_left && spec.kind == JoinKind::kMark;
  const bool want_matched = spec.build_left && spec.kind == JoinKind::kSemi;
  const bool emit_build_only =
      spec.build_left &&
      (spec.kind == JoinKind::kSemi || spec.kind == JoinKind::kAnti);
  const size_t null_w = ProbeSchema(spec).ColumnCount();
  size_t iter = 0;
  while (out->Size() < max_rows && *cursor < rows.size()) {
    RETURN_IF_FAIL(PollCancel(ctx, iter++));
    const size_t bi = (*cursor)++;
    if (build_left_mark) {
      RETURN_IF_FAIL(out->AppendCombined(
          rows[bi], Row({Value(int64_t{matched[bi] != 0 ? 1 : 0})}),
          positions[bi]));
      if (id_emitter.Active()) {
        id_emitter.out->push_back(id_emitter.Map(bi));
      }
      continue;
    }
    const bool keep = want_matched ? (matched[bi] != 0) : (matched[bi] == 0);
    if (keep) {
      if (emit_build_only) {
        RETURN_IF_FAIL(out->AppendRow(rows[bi], positions[bi]));
      } else {
        RETURN_IF_FAIL(out->AppendNullPadded(
            rows[bi], null_w, !spec.build_left,
            spec.build_left ? positions[bi] : RowPosition()));
      }
      if (id_emitter.Active()) {
        id_emitter.out->push_back(id_emitter.Map(bi));
      }
    }
  }
  return Status::kSuccess;
}

Status PadBuildTileWithNullProbe(const OocHashJoinSpec& spec,
                                 const TileView& build_out,
                                 const RowPosition* positions, TileArena& arena,
                                 TileView* out) {
  const uint32_t take = build_out.Size();
  const Schema& pschema = ProbeSchema(spec);
  std::vector<TileColumnView> cols;
  cols.reserve(pschema.ColumnCount() + build_out.ColumnCount());
  auto append_null_probe_cols = [&]() -> Status {
    for (size_t c = 0; c < pschema.ColumnCount(); ++c) {
      ASSIGN_OR_RETURN(TileColumnView, nv,
                       MakeSchemaConstNull(pschema.GetColumn(c), take, arena));
      cols.push_back(nv);
    }
    return Status::kSuccess;
  };
  if (spec.build_left) {
    for (size_t c = 0; c < build_out.ColumnCount(); ++c) {
      cols.push_back(build_out.Col(c));
    }
    RETURN_IF_FAIL(append_null_probe_cols());
  } else {
    RETURN_IF_FAIL(append_null_probe_cols());
    for (size_t c = 0; c < build_out.ColumnCount(); ++c) {
      cols.push_back(build_out.Col(c));
    }
  }
  TileView combined;
  combined.SetColumns(take, std::move(cols));
  combined.SetPositions(positions);
  for (const BufferPin& pin : build_out.Pins()) {
    combined.AddPin(pin);
  }
  *out = std::move(combined);
  return Status::kSuccess;
}

Status DrainUnmatchedBuildTile(const PipelineContext* ctx,
                               const OocHashJoinSpec& spec,
                               const TileView& build_tile,
                               const std::vector<uint8_t>& matched,
                               size_t* cursor, JoinOutTile* out,
                               size_t max_rows,
                               const BuildIdEmitter& id_emitter = {}) {
  const size_t n = build_tile.Size();
  const size_t cap = max_rows > out->Size() ? (max_rows - out->Size()) : 0;
  if (cap == 0 || *cursor >= n) {
    return Status::kSuccess;
  }
  if (spec.build_left && spec.kind == JoinKind::kMark) {
    const uint32_t take = static_cast<uint32_t>(std::min(cap, n - *cursor));
    std::vector<uint32_t> batch_idx(take);
    ASSIGN_OR_RETURN(
        TileColumnWriter, mark_writer,
        TileColumnWriter::BeginFlat(out->arena, ValueType::kInt64,
                                    PhysType{.kind = PhysTypeKind::kI64}, take,
                                    /*may_have_nulls=*/false));
    auto* marks = static_cast<int64_t*>(mark_writer.Data());
    for (uint32_t i = 0; i < take; ++i) {
      const size_t bi = (*cursor)++;
      batch_idx[i] = static_cast<uint32_t>(bi);
      marks[i] = matched[bi] != 0 ? 1 : 0;
    }
    ASSIGN_OR_RETURN(TileColumnView, mark_col, mark_writer.Commit(take));
    const bool copy_strings = build_tile.Pins().empty();
    TileView build_out;
    RETURN_IF_FAIL(TileView::GatherInto(build_tile, batch_idx, out->arena,
                                        &build_out, {}, copy_strings,
                                        /*preserve_dict=*/true));
    std::vector<TileColumnView> cols;
    cols.reserve(build_out.ColumnCount() + 1);
    for (size_t c = 0; c < build_out.ColumnCount(); ++c) {
      cols.push_back(build_out.Col(c));
    }
    cols.push_back(mark_col);
    TileView combined;
    combined.SetColumns(take, std::move(cols));
    combined.SetPositions(build_out.Positions());
    for (const BufferPin& pin : build_out.Pins()) {
      combined.AddPin(pin);
    }
    RETURN_IF_FAIL(out->AppendTile(std::move(combined)));
    if (id_emitter.Active()) {
      for (const uint32_t idx : batch_idx) {
        id_emitter.out->push_back(id_emitter.Map(idx));
      }
    }
    return Status::kSuccess;
  }
  const bool want_matched = spec.build_left && spec.kind == JoinKind::kSemi;
  const bool emit_build_only =
      spec.build_left &&
      (spec.kind == JoinKind::kSemi || spec.kind == JoinKind::kAnti);
  std::vector<uint32_t> unmatched_idx;
  unmatched_idx.reserve(std::min(cap, n - *cursor));
  size_t iter = 0;
  while (unmatched_idx.size() < cap && *cursor < n) {
    RETURN_IF_FAIL(PollCancel(ctx, iter++));
    const size_t bi = (*cursor)++;
    const bool keep = want_matched ? (matched[bi] != 0) : (matched[bi] == 0);
    if (keep) {
      unmatched_idx.push_back(static_cast<uint32_t>(bi));
    }
  }
  if (unmatched_idx.empty()) {
    return Status::kSuccess;
  }
  const bool copy_strings = build_tile.Pins().empty();
  if (emit_build_only) {
    RETURN_IF_FAIL(out->AppendGather(build_tile, unmatched_idx, std::nullopt,
                                     copy_strings));
  } else {
    TileView build_out;
    RETURN_IF_FAIL(TileView::GatherInto(build_tile, unmatched_idx, out->arena,
                                        &build_out, {}, copy_strings,
                                        /*preserve_dict=*/true));
    TileView combined;
    RETURN_IF_FAIL(PadBuildTileWithNullProbe(
        spec, build_out, build_out.Positions(), out->arena, &combined));
    RETURN_IF_FAIL(out->AppendTile(std::move(combined)));
  }
  if (id_emitter.Active()) {
    for (const uint32_t idx : unmatched_idx) {
      id_emitter.out->push_back(id_emitter.Map(idx));
    }
  }
  return Status::kSuccess;
}

Status DrainUnmatchedBuildTuples(const PipelineContext* ctx,
                                 const OocHashJoinSpec& spec,
                                 const ooc::TupleDataCollection& tuples,
                                 const std::vector<const uint8_t*>& ptrs,
                                 const std::vector<uint8_t>& matched,
                                 size_t* cursor, JoinOutTile* out,
                                 size_t max_rows,
                                 const BuildIdEmitter& id_emitter = {}) {
  const size_t n = ptrs.size();
  const size_t cap = max_rows > out->Size() ? (max_rows - out->Size()) : 0;
  if (cap == 0 || *cursor >= n) {
    return Status::kSuccess;
  }
  std::vector<const uint8_t*> batch_ptrs;
  std::vector<uint32_t> batch_build_ids;
  batch_ptrs.reserve(std::min(cap, n - *cursor));
  if (id_emitter.Active()) {
    batch_build_ids.reserve(std::min(cap, n - *cursor));
  }
  size_t iter = 0;
  while (batch_ptrs.size() < cap && *cursor < n) {
    RETURN_IF_FAIL(PollCancel(ctx, iter++));
    const size_t bi = (*cursor)++;
    if (matched[bi] == 0) {
      batch_ptrs.push_back(ptrs[bi]);
      if (id_emitter.Active()) {
        batch_build_ids.push_back(static_cast<uint32_t>(bi));
      }
    }
  }
  if (batch_ptrs.empty()) {
    return Status::kSuccess;
  }
  TileView build_out;
  RETURN_IF_FAIL(tuples.GatherRowsToTile(batch_ptrs, out->arena, &build_out,
                                         std::nullopt,
                                         /*copy_strings=*/false));
  TileView combined;
  RETURN_IF_FAIL(PadBuildTileWithNullProbe(
      spec, build_out, spec.build_left ? build_out.Positions() : nullptr,
      out->arena, &combined));
  RETURN_IF_FAIL(out->AppendTile(std::move(combined)));
  if (id_emitter.Active()) {
    for (const uint32_t bi : batch_build_ids) {
      id_emitter.out->push_back(id_emitter.Map(bi));
    }
  }
  return Status::kSuccess;
}

[[nodiscard]] Status DemoteTupleCollectionToRows(
    const ooc::TupleDataCollection& tuples, std::vector<Row>* out_rows,
    std::vector<RowPosition>* out_positions) {
  const size_t bn = tuples.RowCount();
  ReserveGeometric(*out_rows, bn);
  ReserveGeometric(*out_positions, bn);
  TileArena blk_arena = MakePipelineWireArena();
  TileView blk;
  for (size_t b = 0; b < tuples.BlockCount(); ++b) {
    blk.Reset();
    blk_arena.Reset();
    RETURN_IF_FAIL(tuples.ScatterBlockToTile(b, blk_arena, &blk,
                                             /*copy_strings=*/false));
    for (uint32_t r = 0; r < blk.Size(); ++r) {
      out_rows->push_back(blk.RowAt(r));
      out_positions->push_back(blk.PositionAt(r));
    }
  }
  return Status::kSuccess;
}

void DemoteTilesToRows(std::vector<TileView>& tiles, size_t total_rows,
                       std::vector<Row>* out_rows,
                       std::vector<RowPosition>* out_positions) {
  ReserveGeometric(*out_rows, total_rows);
  ReserveGeometric(*out_positions, total_rows);
  for (TileView& t : tiles) {
    for (uint32_t i = 0; i < t.Size(); ++i) {
      out_rows->push_back(t.RowAt(i));
      out_positions->push_back(t.PositionAt(i));
    }
    t.Reset();
  }
  FreeContainer(tiles);
}

void OrNullWord(uint64_t* dst, size_t wi, uint64_t mask,
                bool atomic_edge) noexcept {
  if (mask == 0) return;
  if (atomic_edge) {
    std::atomic_ref<uint64_t>(dst[wi]).fetch_or(mask,
                                                std::memory_order_relaxed);
  } else {
    dst[wi] |= mask;
  }
}

void SetNullRangeBits(uint64_t* dst, uint32_t dst_off, uint32_t count,
                      bool parallel) noexcept {
  if (count == 0) return;
  const size_t first_w = dst_off >> 6U;
  const size_t last_w = (dst_off + count - 1U) >> 6U;
  const uint64_t first_mask = ~uint64_t{0} << (dst_off & 63U);
  const uint32_t end_rem = (dst_off + count) & 63U;
  const uint64_t last_mask =
      end_rem == 0 ? ~uint64_t{0} : ((uint64_t{1} << end_rem) - 1ULL);
  if (first_w == last_w) {
    OrNullWord(dst, first_w, first_mask & last_mask, parallel);
    return;
  }
  OrNullWord(dst, first_w, first_mask, parallel);
  for (size_t w = first_w + 1; w < last_w; ++w) {
    dst[w] = ~uint64_t{0};
  }
  OrNullWord(dst, last_w, last_mask, parallel);
}

void CopyNullRangeBits(uint64_t* dst, uint32_t dst_off, const uint64_t* src,
                       uint32_t count, bool parallel) noexcept {
  if (count == 0 || src == nullptr) return;
  const size_t first_w = dst_off >> 6U;
  const size_t last_w = (dst_off + count - 1U) >> 6U;
  uint32_t bit = 0;
  while (bit < count) {
    const uint32_t take = std::min<uint32_t>(count - bit, 64U);
    uint64_t word = src[bit >> 6U];
    if (take < 64U) {
      word &= (uint64_t{1} << take) - 1ULL;
    }
    if (word != 0) {
      const uint32_t pos = dst_off + bit;
      const size_t dw = pos >> 6U;
      const uint32_t shift = pos & 63U;
      OrNullWord(dst, dw, word << shift,
                 parallel && (dw == first_w || dw == last_w));
      if (shift != 0 && shift + take > 64U) {
        const size_t dw2 = dw + 1;
        OrNullWord(dst, dw2, word >> (64U - shift),
                   parallel && (dw2 == first_w || dw2 == last_w));
      }
    }
    bit += take;
  }
}

[[nodiscard]] Status CoalesceBuildTiles(
    const Ctx* ctx, const Schema& bschema, size_t total_rows,
    std::span<std::vector<TileView>*> sources, TileView* out,
    bool allow_parallel = true, size_t* out_alloc_bytes = nullptr) {
  out->Reset();
  if (out_alloc_bytes != nullptr) {
    *out_alloc_bytes = 0;
  }
  if (total_rows == 0) {
    return Status::kSuccess;
  }
  if (total_rows > TileBuilder::kMaxRows) {
    return StatusError(Sc::kTooBigData,
                       "columnar build exceeds TileView row limit");
  }
  struct TileSpan {
    TileView* tile{nullptr};
    uint32_t offset{0};
    uint32_t count{0};
  };
  TileView* single = nullptr;
  size_t non_empty = 0;
  bool keep_pos = false;
  size_t est_bytes = 0;
  for (std::vector<TileView>* vec : sources) {
    non_empty += vec->size();
  }
  std::vector<TileSpan> spans;
  spans.reserve(non_empty);
  non_empty = 0;
  const size_t ncols = bschema.ColumnCount();
  bool can_direct = ncols > 0;
  std::vector<uint8_t> has_proto(ncols, 0);
  std::vector<TileColumnView> proto(ncols);
  std::vector<TileColumnView> first_col(ncols);
  std::vector<uint8_t> col_has_null(ncols, 0);
  size_t cursor = 0;
  for (std::vector<TileView>* vec : sources) {
    for (TileView& t : *vec) {
      if (t.Empty()) continue;
      ++non_empty;
      single = &t;
      const uint32_t cnt = t.Size();
      if (cnt > total_rows - cursor) {
        can_direct = false;
      } else {
        spans.push_back({&t, static_cast<uint32_t>(cursor), cnt});
        cursor += cnt;
      }
      keep_pos |= t.HasPositions();
      const size_t tb = t.EstimateBytes();
      est_bytes = (tb > SIZE_MAX - est_bytes) ? SIZE_MAX : (est_bytes + tb);
      if (can_direct) {
        if (t.HasSelection() || t.ColumnCount() != ncols) {
          can_direct = false;
        } else {
          for (size_t c = 0; c < ncols; ++c) {
            const TileColumnView& col = t.Col(c);
            if (non_empty == 1) {
              first_col[c] = col;
            }
            if (col.is_heterogeneous || col.has_mixed_collation ||
                col.is_json || col.encoding == TileEncoding::kRowRef) {
              can_direct = false;
              break;
            }
            if (IsTileColAllNull(col)) {
              col_has_null[c] = 1;
              continue;
            }
            if (col.logical_type != bschema.GetColumn(c).Type() ||
                !col.phys_type.IsTrivial() ||
                col.phys_type.ElementBytes() == 0 ||
                col.phys_type.kind == PhysTypeKind::kDictCode ||
                col.phys_type.kind == PhysTypeKind::kRowRef ||
                (col.encoding == TileEncoding::kForBp &&
                 col.phys_type.kind != PhysTypeKind::kI64) ||
                ((col.encoding == TileEncoding::kFlat ||
                  col.encoding == TileEncoding::kConst ||
                  col.encoding == TileEncoding::kRle) &&
                 col.data == nullptr) ||
                (col.encoding == TileEncoding::kDict &&
                 (col.data == nullptr || col.meta.dict.values == nullptr ||
                  col.meta.dict.dict_size == 0))) {
              can_direct = false;
              break;
            }
            if (!has_proto[c]) {
              has_proto[c] = 1;
              proto[c] = col;
            } else {
              const TileColumnView& p = proto[c];
              if (col.logical_type != p.logical_type ||
                  col.phys_type.kind != p.phys_type.kind ||
                  col.phys_type.is_unsigned != p.phys_type.is_unsigned ||
                  col.phys_type.scale != p.phys_type.scale ||
                  col.collation != p.collation ||
                  col.precision != p.precision || col.is_bool != p.is_bool) {
                can_direct = false;
                break;
              }
            }
            if (col.HasNulls()) {
              col_has_null[c] = 1;
            }
          }
        }
      }
    }
  }
  if (non_empty == 1 && !single->HasSelection()) {
    *out = std::move(*single);
    for (std::vector<TileView>* vec : sources) {
      FreeContainer(*vec);
    }
    return Status::kSuccess;
  }
  if (can_direct && cursor == total_rows) {
    const uint32_t total_u32 = static_cast<uint32_t>(total_rows);
    const size_t init_slab = std::clamp<size_t>(est_bytes, kTileAlignBytes,
                                                TileArena::kMaxGrowthSlabBytes);
    TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
    std::vector<TileColumnWriter> writers(ncols);
    ScopeExit abort_writers([&]() {
      for (size_t c = writers.size(); c-- > 0;) {
        writers[c].Abort();
      }
    });
    for (size_t c = 0; c < ncols; ++c) {
      if (!has_proto[c]) continue;
      TileColumnWriter::Options opts;
      opts.collation = proto[c].collation;
      opts.precision = proto[c].precision;
      opts.is_bool = proto[c].is_bool;
      opts.zero_null_bitmap = col_has_null[c] != 0;
      ASSIGN_OR_RETURN(TileColumnWriter, w,
                       TileColumnWriter::BeginFlat(
                           owned, proto[c].logical_type, proto[c].phys_type,
                           total_u32, col_has_null[c] != 0, opts));
      writers[c] = std::move(w);
    }
    RowPosition* dst_pos = nullptr;
    if (keep_pos) {
      ASSIGN_OR_RETURN(RowPosition*, p,
                       owned.AllocTypedPadded<RowPosition>(total_rows));
      dst_pos = p;
    }
    const size_t dop =
        (allow_parallel && ctx != nullptr && ctx->permitted_dop > 1)
            ? ParallelWorkerCount(ctx->permitted_dop)
            : 1;
    const size_t workers = (dop > 1 && total_rows >= 4096 && spans.size() > 1)
                               ? std::min(dop, spans.size())
                               : 1;
    std::vector<size_t> cuts(workers + 1, spans.size());
    cuts[0] = 0;
    for (size_t w = 1; w < workers; ++w) {
      const size_t target = (total_rows * w) / workers;
      const auto it = std::lower_bound(
          spans.begin() + static_cast<ptrdiff_t>(cuts[w - 1]), spans.end(),
          target, [](const TileSpan& s, size_t tgt) { return s.offset < tgt; });
      cuts[w] = static_cast<size_t>(it - spans.begin());
    }
    struct alignas(64) CopyWorker {
      std::optional<TileArena> str_arena;
      std::vector<uint32_t> null_counts;
      Status status{Status::kSuccess};
    };
    std::vector<CopyWorker> cworkers(workers);
    const bool parallel = workers > 1;
    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    auto run_worker = [&](size_t wi) {
      Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
      CopyWorker& cw = cworkers[wi];
      const size_t s_lo = cuts[wi];
      const size_t s_hi = cuts[wi + 1];
      if (s_lo >= s_hi) return;
      cw.status = RunAllocSafe([&]() -> Status {
        cw.null_counts.assign(ncols, 0);
        auto ensure_str_arena = [&]() -> TileArena& {
          if (!cw.str_arena.has_value()) {
            cw.str_arena.emplace(nullptr,
                                 TileArenaBilling::kExternallyAccounted,
                                 size_t{64} << 10);
          }
          return *cw.str_arena;
        };
        auto copy_slice = [&](const StringSlice& s,
                              StringSlice* dst_s) -> Status {
          if (s.IsInlined()) {
            *dst_s = s;
            return Status::kSuccess;
          }
          ASSIGN_OR_RETURN(const char*, p,
                           ensure_str_arena().StoreBytes(s.View()));
          *dst_s = StringSlice::MakePointer(p, s.length);
          return Status::kSuccess;
        };
        std::vector<StringSlice> dict_cache;
        std::vector<uint32_t> dict_epoch;
        uint32_t cur_epoch = 0;
        for (size_t si = s_lo; si < s_hi; ++si) {
          RETURN_IF_FAIL(PollCancel(ctx, si, 15U));
          const TileSpan& sp = spans[si];
          const TileView& t = *sp.tile;
          const uint32_t off = sp.offset;
          const uint32_t cnt = sp.count;
          if (dst_pos != nullptr) {
            if (t.HasPositions()) {
              std::memcpy(dst_pos + off, t.Positions(),
                          static_cast<size_t>(cnt) * sizeof(RowPosition));
            } else {
              std::fill_n(dst_pos + off, cnt, RowPosition{});
            }
          }
          for (size_t c = 0; c < ncols; ++c) {
            if (!has_proto[c]) continue;
            const TileColumnView& col = t.Col(c);
            const size_t elem_bytes = proto[c].phys_type.ElementBytes();
            const bool is_slice =
                proto[c].phys_type.kind == PhysTypeKind::kSlice16;
            if (IsTileColAllNull(col)) {
              if (writers[c].NullBitmap() != nullptr) {
                SetNullRangeBits(writers[c].NullBitmap(), off, cnt, parallel);
              }
              if (is_slice) {
                std::memset(writers[c].DataAs<StringSlice>() + off, 0,
                            static_cast<size_t>(cnt) * sizeof(StringSlice));
              }
              cw.null_counts[c] += cnt;
              continue;
            }
            const uint64_t* src_nulls = col.null_bm;
            if (src_nulls != nullptr) {
              CopyNullRangeBits(writers[c].NullBitmap(), off, src_nulls, cnt,
                                parallel);
              cw.null_counts[c] += col.null_count;
            }
            if (!is_slice) {
              auto* dst_raw = static_cast<uint8_t*>(writers[c].Data()) +
                              static_cast<size_t>(off) * elem_bytes;
              switch (col.encoding) {
                case TileEncoding::kFlat:
                  std::memcpy(dst_raw, col.data,
                              static_cast<size_t>(cnt) * elem_bytes);
                  break;
                case TileEncoding::kConst:
                  if (elem_bytes == 8) {
                    uint64_t v = 0;
                    std::memcpy(&v, col.data, 8);
                    std::fill_n(reinterpret_cast<uint64_t*>(dst_raw), cnt, v);
                  } else if (elem_bytes == 4) {
                    uint32_t v = 0;
                    std::memcpy(&v, col.data, 4);
                    std::fill_n(reinterpret_cast<uint32_t*>(dst_raw), cnt, v);
                  } else if (elem_bytes == 1) {
                    std::memset(dst_raw, *static_cast<const uint8_t*>(col.data),
                                cnt);
                  } else {
                    for (uint32_t r = 0; r < cnt; ++r) {
                      std::memcpy(dst_raw + static_cast<size_t>(r) * elem_bytes,
                                  col.data, elem_bytes);
                    }
                  }
                  break;
                case TileEncoding::kForBp: {
                  auto* dst_i64 = reinterpret_cast<int64_t*>(dst_raw);
                  if (src_nulls == nullptr) {
                    for (uint32_t r = 0; r < cnt; ++r) {
                      dst_i64[r] = col.ForBpValueAt(r);
                    }
                  } else {
                    for (uint32_t r = 0; r < cnt; ++r) {
                      dst_i64[r] = tile_detail::TestNullBit(src_nulls, r)
                                       ? 0
                                       : col.ForBpValueAt(r);
                    }
                  }
                  break;
                }
                case TileEncoding::kDict:
                case TileEncoding::kRle:
                  if (elem_bytes == 8) {
                    auto* dst_u64 = reinterpret_cast<uint64_t*>(dst_raw);
                    for (uint32_t r = 0; r < cnt; ++r) {
                      if (src_nulls != nullptr &&
                          tile_detail::TestNullBit(src_nulls, r)) {
                        dst_u64[r] = 0;
                        continue;
                      }
                      const auto [base, idx] = tile_detail::ResolveSlot(col, r);
                      std::memcpy(&dst_u64[r],
                                  static_cast<const uint8_t*>(base) + idx * 8,
                                  8);
                    }
                  } else {
                    for (uint32_t r = 0; r < cnt; ++r) {
                      if (src_nulls != nullptr &&
                          tile_detail::TestNullBit(src_nulls, r)) {
                        continue;
                      }
                      const auto [base, idx] = tile_detail::ResolveSlot(col, r);
                      std::memcpy(
                          dst_raw + static_cast<size_t>(r) * elem_bytes,
                          static_cast<const uint8_t*>(base) + idx * elem_bytes,
                          elem_bytes);
                    }
                  }
                  break;
                case TileEncoding::kRowRef:
                  return StatusCode::kCorrupt;
              }
            } else {
              auto* dst_s = writers[c].DataAs<StringSlice>() + off;
              switch (col.encoding) {
                case TileEncoding::kFlat: {
                  const auto* src_s = col.As<StringSlice>();
                  if (src_nulls == nullptr) {
                    for (uint32_t r = 0; r < cnt; ++r) {
                      RETURN_IF_FAIL(copy_slice(src_s[r], &dst_s[r]));
                    }
                  } else {
                    for (uint32_t r = 0; r < cnt; ++r) {
                      if (tile_detail::TestNullBit(src_nulls, r)) {
                        dst_s[r] = StringSlice{};
                      } else {
                        RETURN_IF_FAIL(copy_slice(src_s[r], &dst_s[r]));
                      }
                    }
                  }
                  break;
                }
                case TileEncoding::kConst: {
                  StringSlice copied{};
                  RETURN_IF_FAIL(copy_slice(*col.As<StringSlice>(), &copied));
                  std::fill_n(dst_s, cnt, copied);
                  break;
                }
                case TileEncoding::kDict: {
                  const uint32_t dsize = col.meta.dict.dict_size;
                  const auto* dvals =
                      static_cast<const StringSlice*>(col.meta.dict.values);
                  const bool use_cache = dsize <= cnt && dsize <= 4096U;
                  if (use_cache) {
                    if (++cur_epoch == 0) {
                      std::fill(dict_epoch.begin(), dict_epoch.end(), 0);
                      cur_epoch = 1;
                    }
                    if (dict_cache.size() < dsize) {
                      dict_cache.resize(dsize);
                      dict_epoch.assign(dsize, 0);
                    }
                  }
                  for (uint32_t r = 0; r < cnt; ++r) {
                    if (src_nulls != nullptr &&
                        tile_detail::TestNullBit(src_nulls, r)) {
                      dst_s[r] = StringSlice{};
                      continue;
                    }
                    const uint32_t code = col.DictCodeAt(r);
                    if (code >= dsize) return StatusCode::kCorrupt;
                    if (use_cache) {
                      if (dict_epoch[code] != cur_epoch) {
                        RETURN_IF_FAIL(
                            copy_slice(dvals[code], &dict_cache[code]));
                        dict_epoch[code] = cur_epoch;
                      }
                      dst_s[r] = dict_cache[code];
                    } else {
                      RETURN_IF_FAIL(copy_slice(dvals[code], &dst_s[r]));
                    }
                  }
                  break;
                }
                case TileEncoding::kRle:
                  for (uint32_t r = 0; r < cnt; ++r) {
                    if (src_nulls != nullptr &&
                        tile_detail::TestNullBit(src_nulls, r)) {
                      dst_s[r] = StringSlice{};
                    } else {
                      RETURN_IF_FAIL(copy_slice(
                          tile_detail::ReadSlicePhysical(col, r), &dst_s[r]));
                    }
                  }
                  break;
                case TileEncoding::kForBp:
                case TileEncoding::kRowRef:
                  return StatusCode::kCorrupt;
              }
            }
          }
        }
        return Status::kSuccess;
      });
    };
    if (parallel) {
      RETURN_IF_FAIL(RunParallelTasks(workers, run_worker));
    } else {
      run_worker(0);
    }
    for (const CopyWorker& cw : cworkers) {
      RETURN_IF_FAIL(cw.status);
    }
    std::vector<TileColumnView> cols(ncols);
    for (size_t c = 0; c < ncols; ++c) {
      if (!has_proto[c]) {
        ASSIGN_OR_RETURN(TileColumnView, nc,
                         TileColumnView::MakeConstNull(
                             first_col[c].logical_type, first_col[c].phys_type,
                             total_u32, owned));
        nc.collation = first_col[c].collation;
        nc.precision = first_col[c].precision;
        nc.is_bool = first_col[c].is_bool;
        cols[c] = nc;
        continue;
      }
      uint32_t nulls = 0;
      for (const CopyWorker& cw : cworkers) {
        if (!cw.null_counts.empty()) {
          nulls += cw.null_counts[c];
        }
      }
      cols[c] = writers[c].Commit(total_u32, nulls);
    }
    TileView merged;
    merged.SetColumns(total_u32, std::move(cols));
    if (dst_pos != nullptr) {
      merged.SetPositions(dst_pos);
    }
    size_t alloc_bytes = owned.CapacityBytes();
    ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
    if (pin) {
      merged.AddPin(std::move(pin));
    }
    for (CopyWorker& cw : cworkers) {
      if (cw.str_arena.has_value()) {
        const size_t scap = cw.str_arena->CapacityBytes();
        alloc_bytes =
            alloc_bytes > SIZE_MAX - scap ? SIZE_MAX : alloc_bytes + scap;
        ASSIGN_OR_RETURN(BufferPin, spin, cw.str_arena->FreezeToPin());
        if (spin) {
          merged.AddPin(std::move(spin));
        }
      }
    }
    for (std::vector<TileView>* vec : sources) {
      for (TileView& t : *vec) {
        t.Reset();
      }
      FreeContainer(*vec);
    }
    if (out_alloc_bytes != nullptr) {
      *out_alloc_bytes = alloc_bytes;
    }
    *out = std::move(merged);
    return Status::kSuccess;
  }
  const size_t init_slab = std::clamp<size_t>(est_bytes, kTileAlignBytes,
                                              TileArena::kMaxGrowthSlabBytes);
  TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
  TileBuilder builder;
  ScopeExit abort_b([&]() { builder.Abort(); });
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        builder.Reset(owned, bschema, static_cast<uint32_t>(total_rows),
                      keep_pos, /*exact_capacity=*/true);
      },
      "columnar build coalesce init failed"));
  for (std::vector<TileView>* vec : sources) {
    for (TileView& t : *vec) {
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      if (!t.Empty()) {
        RETURN_IF_FAIL(AppendWholeTile(builder, t, /*copy_strings=*/true));
      }
      t.Reset();
    }
    FreeContainer(*vec);
  }
  TileView merged;
  RETURN_IF_FAIL(builder.Finish(&merged));
  if (out_alloc_bytes != nullptr) {
    *out_alloc_bytes = owned.CapacityBytes();
  }
  ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
  if (pin) {
    merged.AddPin(std::move(pin));
  }
  *out = std::move(merged);
  return Status::kSuccess;
}

[[nodiscard]] Status EnsureBuildRowsMaterialized(JoinCtx& jc) {
  if (!jc.build_rows.empty()) {
    return Status::kSuccess;
  }
  if (jc.build_tile.has_value() && !jc.build_tile->Empty()) {
    std::scoped_lock lock(jc.materialize_mu);
    if (!jc.build_rows.empty() || !jc.build_tile.has_value() ||
        jc.build_tile->Empty()) {
      return Status::kSuccess;
    }
    const uint32_t bn = jc.build_tile->Size();
    jc.build_rows.reserve(bn);
    jc.build_positions.reserve(bn);
    for (uint32_t i = 0; i < bn; ++i) {
      jc.build_rows.push_back(jc.build_tile->RowAt(i));
      jc.build_positions.push_back(jc.build_tile->PositionAt(i));
    }
    return Status::kSuccess;
  }
  if (jc.build_tuples.has_value() && !jc.build_tuples->Empty()) {
    std::scoped_lock lock(jc.materialize_mu);
    if (!jc.build_rows.empty() || !jc.build_tuples.has_value() ||
        jc.build_tuples->Empty()) {
      return Status::kSuccess;
    }
    return DemoteTupleCollectionToRows(*jc.build_tuples, &jc.build_rows,
                                       &jc.build_positions);
  }
  return Status::kSuccess;
}

size_t EstimateRowFallbackBytes(const JoinCtx& jc, size_t bn,
                                bool include_rows) noexcept {
  const size_t idx_bytes =
      PipelineJoinHashIndex::EstimateFixedBytes(bn, KeyMode::kBytes);
  if (!include_rows) {
    return idx_bytes;
  }
  const size_t per_row = sizeof(Row) + sizeof(RowPosition) +
                         BuildSchema(jc.spec).ColumnCount() * sizeof(Value);
  if (per_row == 0 || bn > SIZE_MAX / per_row) {
    return SIZE_MAX;
  }
  const size_t row_bytes = bn * per_row;
  return row_bytes > SIZE_MAX - idx_bytes ? SIZE_MAX : row_bytes + idx_bytes;
}

// Lazily materializes `build_rows` and `hash_index` from a direct-built
// `build_tuples` collection when a serial probe tile cannot use tuple probing
// (for example, a runtime und:ci, explicit binary, or mixed-collation key).
// Rolls back completely on error so non-empty `build_rows` always implies a
// valid `hash_index`.
[[nodiscard]] Status EnsureRowIndexFromTuplesSerial(const PipelineContext* ctx,
                                                    JoinCtx& jc,
                                                    const TileView& probe_tile,
                                                    size_t probe_row,
                                                    std::string* key_scratch) {
  if (jc.spilled || !jc.build_rows.empty() || !jc.build_tuples.has_value() ||
      jc.build_tuples->Empty()) {
    return Status::kSuccess;
  }
  const size_t bn = jc.build_tuples->RowCount();
  const size_t need_bytes =
      EstimateRowFallbackBytes(jc, bn, /*include_rows=*/true);
  size_t reserved = 0;
  if (jc.resident_grant_cache != nullptr && need_bytes > 0) {
    if (!jc.resident_grant_cache->Reserve(need_bytes)) {
      return StatusError(Sc::kMemoryLimitExceeded,
                         "hash join tuple row fallback exceeds memory grant");
    }
    reserved = need_bytes;
  }
  ScopeExit rollback([&]() noexcept {
    ReleaseRows(jc.build_rows, jc.build_positions);
    jc.hash_index = PipelineJoinHashIndex();
    if (reserved > 0 && jc.resident_grant_cache != nullptr) {
      jc.resident_grant_cache->Release(reserved);
    }
  });
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() -> Status {
        return DemoteTupleCollectionToRows(*jc.build_tuples, &jc.build_rows,
                                           &jc.build_positions);
      },
      "hash join tuple demotion failed"));
  const auto& bcols = BuildCols(jc.spec);
  const auto& pcols = ProbeCols(jc.spec);
  jc.build_key_ci.assign(bcols.size(), 0);
  if (probe_row < probe_tile.Size()) {
    const Row prow = probe_tile.RowAt(static_cast<uint32_t>(probe_row));
    for (size_t i = 0; i < pcols.size() && i < jc.build_key_ci.size(); ++i) {
      const slot_t pc = pcols[i];
      if (pc < prow.Count() && !prow[pc].IsNull() &&
          HoldsCaseInsensitiveText(prow[pc])) {
        jc.build_key_ci[i] = 1;
      }
    }
  }
  if (AnyKeyFolds(jc.build_key_ci)) {
    jc.key_mode = KeyMode::kBytes;
  } else {
    ASSIGN_OR_RETURN(
        bool, unused_same,
        DetectInt64KeyMode(ctx, jc.build_rows, bcols, jc.any_null_safe,
                           &jc.key_mode, &jc.int_key_type));
    (void)unused_same;
  }
  RETURN_IF_FAIL(BuildHashIndexFromRows(ctx, SideOf(jc), key_scratch));
  rollback.Release();
  return Status::kSuccess;
}

bool CanUseColumnarBuild(const OocHashJoinContext& jc) noexcept;

bool CanUseDirectTupleBuild(const OocHashJoinContext& jc) noexcept {
  const Spec& spec = jc.spec;
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  const bool has_rf_target = spec.runtime_filter_probe_target != nullptr ||
                             !spec.runtime_filter_bindings.empty();
  const bool single_key_varchar_rf =
      bcols.size() == 1 && bcols[0] < bschema.ColumnCount() &&
      bschema.GetColumn(bcols[0]).Type() == ValueType::kVarChar &&
      (spec.runtime_filter_probe_type == ValueType::kVarChar ||
       (!has_rf_target && spec.runtime_filter_probe_type == ValueType::kNull));
  // TupleDataCollection::AppendTile rejects collated/mixed/heterogeneous build
  // tiles, and collated probe tiles lazily demote build_tuples to a row index.
  // Single-key dynamic filters are only supported on build_tuples for VARCHAR
  // (built via BuildStringRuntimeFilter in PublishDynamicFilters). When a
  // single-key VARCHAR join has no probe target and an unset probe type,
  // PublishDynamicFilters skips with no_probe_target (staying on direct tuples
  // instead of forcing build_rows).
  if (jc.any_null_safe || jc.semi_intake_completed ||
      (spec.dynamic_filter && bcols.size() == 1 && !single_key_varchar_rf) ||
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
  if (jc.any_null_safe || bcols.size() != 1 || bschema.ColumnCount() == 0 ||
      bcols[0] >= bschema.ColumnCount()) {
    return false;
  }
  const Column& kc = bschema.GetColumn(bcols[0]);
  if (!IsIntOrDate(kc.Type()) || kc.IsUnsigned()) {
    return false;
  }
  const bool build_only_outer =
      KeepBuildUnmatched(spec) && !KeepProbeUnmatched(spec);
  // Residual-free right-built anti, null-aware anti, and mark joins share the
  // columnar integer membership path; build_has_null_key is tracked on ingest
  // (for spill safety) and during BuildInt64Parallel.
  return spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi ||
         (!spec.build_left && !spec.residual_predicate &&
          (spec.kind == JoinKind::kAnti ||
           spec.kind == JoinKind::kNullAwareAnti ||
           spec.kind == JoinKind::kMark)) ||
         build_only_outer;
}

bool CanAppendTileColumnar(const TileView& input, const Schema& bschema,
                           slot_t key_col) noexcept {
  if (input.ColumnCount() != bschema.ColumnCount()) {
    return false;
  }
  for (size_t c = 0; c < bschema.ColumnCount(); ++c) {
    const TileColumnView& col = input.Col(c);
    if (col.is_heterogeneous || col.is_json ||
        col.encoding == TileEncoding::kRowRef ||
        col.logical_type != bschema.GetColumn(c).Type()) {
      return false;
    }
    if (c == key_col &&
        (col.IsUnsigned() ||
         (col.phys_type.kind != PhysTypeKind::kNull &&
          !tile_detail::IsIntLikePhysKind(col.phys_type.kind)))) {
      return false;
    }
  }
  return true;
}

size_t EstimateTileBuildMemBytes(const TileView& tile, size_t n) noexcept {
  if (n == 0) return 0;
  size_t bytes = n * sizeof(RowPosition);
  const uint32_t sample_n =
      static_cast<uint32_t>(std::min<size_t>(n, tile.Size()));
  for (size_t c = 0; c < tile.ColumnCount(); ++c) {
    const TileColumnView& col = tile.Col(c);
    if (col.logical_type == ValueType::kVarChar ||
        col.logical_type == ValueType::kBytes) {
      bytes += n * 32;
      if (col.encoding == TileEncoding::kDict) {
        bytes += n * std::max<size_t>(1, col.meta.dict.code_bytes);
        if (col.meta.dict.values != nullptr &&
            col.phys_type.kind == PhysTypeKind::kSlice16) {
          bytes += static_cast<size_t>(col.meta.dict.dict_size) *
                   sizeof(StringSlice);
          const auto* dict_slices =
              static_cast<const StringSlice*>(col.meta.dict.values);
          for (uint32_t d = 0; d < col.meta.dict.dict_size; ++d) {
            bytes += dict_slices[d].length;
          }
        }
      } else if (col.phys_type.kind == PhysTypeKind::kSlice16 &&
                 !IsTileColAllNull(col)) {
        for (uint32_t r = 0; r < sample_n; ++r) {
          const uint32_t pr = tile.MapRow(r);
          if (pr != kNullRowIndex && !col.IsNullPhysical(pr)) {
            bytes += tile_detail::ReadSlicePhysical(col, pr).length;
          }
        }
      }
    } else if (col.logical_type == ValueType::kTimestamp ||
               col.logical_type == ValueType::kDatetime) {
      bytes += n * sizeof(TimestampValue);
    } else if (col.logical_type == ValueType::kInterval) {
      bytes += n * sizeof(IntervalValue);
    } else if (col.logical_type == ValueType::kNumeric) {
      const size_t elem = col.phys_type.kind == PhysTypeKind::kDec64
                              ? sizeof(int64_t)
                              : (col.phys_type.kind == PhysTypeKind::kDec128
                                     ? sizeof(Decimal128Bits)
                                     : sizeof(Value));
      bytes += n * elem;
    } else {
      bytes += n * sizeof(int64_t);
    }
  }
  return std::max<size_t>(bytes, n * 16);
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
        cloned->SetRuntimeFactCounter(op->RuntimeFactCounterPtr());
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
  if (expected == ValueType::kVarChar && v.type == ValueType::kVarChar) {
    AppendTupleKeyString(buf, v.value.varchar_value, /*case_insensitive=*/true);
    return true;
  }
  return false;
}

static_assert(kMinRptBloomBytes == BlockedBloomRuntimeFilter::kSplitBlockBytes);

[[nodiscard]] bool CanAutoGrowJoinRf(const PipelineContext* ctx,
                                     const JoinCtx& jc) noexcept {
  return ctx != nullptr && !ctx->grant.Unlimited() &&
         jc.planned_budget_bytes == 0 && ctx->grant.AllowAutoGrow() &&
         !ctx->grant.SpillRequested() && !ctx->HasWaveMemoryOverride() &&
         !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
         ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0;
}

[[nodiscard]] size_t ComputeJoinBloomCapBytes(const PipelineContext* ctx,
                                              const JoinCtx& jc,
                                              size_t denom) noexcept {
  const size_t safe_denom = std::max<size_t>(1, denom);
  const size_t op_budget = ActiveBudget(jc, ctx, 0);
  if (op_budget == 0) {
    return RuntimeFilterBuilder::kMaxJoinBloomBytes;
  }
  const size_t ceiling = op_budget / safe_denom;
  if (ceiling < BlockedBloomRuntimeFilter::kSplitBlockBytes) {
    return 0;
  }
  const size_t target = std::clamp(op_budget / safe_denom / 16U,
                                   RuntimeFilterBuilder::kMinJoinBloomBytes,
                                   RuntimeFilterBuilder::kMaxJoinBloomBytes);
  const size_t capped = std::min(target, ceiling);
  return capped >= BlockedBloomRuntimeFilter::kSplitBlockBytes
             ? std::bit_floor(capped)
             : 0;
}

[[nodiscard]] RuntimeFilterBuilder MakeJoinRuntimeFilterBuilder(
    PipelineContext* ctx, const JoinCtx& jc, size_t expected_keys,
    size_t denom = 1, bool allow_auto_grow = true) noexcept {
  const size_t safe_denom = std::max<size_t>(1, denom);
  const size_t op_budget = ActiveBudget(jc, ctx, 0);
  size_t tracked = RuntimeFilterBuilder::kDefaultJoinTrackedKeys;
  if (op_budget > 0) {
    // Allow dense-PK joins with 1M-16M keys to retain their staging vector
    // long enough for `CanUseDenseBitmap` (0 FP, avoiding wasted compaction
    // sort and Bloom demotion) whenever it fits inside `op_budget / 32`, while
    // keeping tight budgets bounded by `op_budget / 8` and still demoting to a
    // budgeted BlockedBloom on overflow or grant exhaustion.
    const size_t hard = op_budget / safe_denom / 8U / sizeof(int64_t);
    const size_t comfortable = op_budget / safe_denom / 32U / sizeof(int64_t);
    const size_t hi = std::min(RuntimeFilterBuilder::kMaxJoinTrackedKeys, hard);
    tracked = std::clamp(comfortable, std::min(tracked, hi), hi);
  }
  return RuntimeFilterBuilder(
      tracked,
      RuntimeFilterBudgetConfig{
          .grant = ctx != nullptr ? &ctx->grant : nullptr,
          .bloom_max_bytes = ComputeJoinBloomCapBytes(ctx, jc, safe_denom),
          .expected_keys = expected_keys,
          .max_tracked_bytes = 0,
          .allow_auto_grow = allow_auto_grow && CanAutoGrowJoinRf(ctx, jc),
      });
}

// Estimated FPR of a `BlockedBloomRuntimeFilter` holding `distinct_keys` in at
// most `budget_bytes`: the cache-line split-block layout (512-bit blocks, 8
// probes; the `split_block` case matches `EstimatedSplitBlockBloomFpr` in
// `executor/detail/rpt_transfer_graph.cpp`) or the register-blocked layout
// used for INT64/DATE/DOUBLE keys (64-bit words, 3 probes).
[[nodiscard]] double EstimatedBlockedBloomFpr(size_t distinct_keys,
                                              size_t budget_bytes,
                                              bool split_block) noexcept {
  if (budget_bytes == 0 || distinct_keys == 0) {
    return 0.0;
  }
  const size_t block_bytes = split_block
                                 ? BlockedBloomRuntimeFilter::kSplitBlockBytes
                                 : sizeof(uint64_t);
  const size_t blocks = budget_bytes / block_bytes;
  if (blocks == 0) {
    return 1.0;
  }
  const size_t usable_bytes = std::bit_floor(blocks) * block_bytes;
  const double total_bits = static_cast<double>(usable_bytes) * 8.0;
  const double probes = split_block ? 8.0 : 3.0;
  const double fill =
      -std::expm1((-probes * static_cast<double>(distinct_keys)) / total_bits);
  if (!split_block) {
    return fill * fill * fill;
  }
  const double f2 = fill * fill;
  const double f4 = f2 * f2;
  return f4 * f4;
}

// Zero-allocation read of a resident build VARCHAR cell for runtime filters.
// Returns kMissing if the representation cannot provide a VARCHAR value.
enum class FilterCellKind : uint8_t { kMissing = 0, kNull = 1, kValue = 2 };

FilterCellKind ReadFilterStringCell(const JoinCtx& jc,
                                    const ooc::TupleRowLayout* layout, size_t i,
                                    slot_t col,
                                    std::string_view* out) noexcept {
  if (layout == nullptr) {
    if (col >= jc.build_rows[i].Count()) return FilterCellKind::kMissing;
    const Value& v = jc.build_rows[i][col];
    if (v.IsNull()) return FilterCellKind::kNull;
    if (v.type != ValueType::kVarChar) return FilterCellKind::kMissing;
    *out = v.value.varchar_value;
    return FilterCellKind::kValue;
  }
  const uint8_t* row = jc.build_tuple_ptrs[i];
  if (ooc::TupleRowLayout::IsNullBit(row, col)) return FilterCellKind::kNull;
  StringSlice slice;
  std::memcpy(&slice, row + layout->OffsetAt(col), sizeof(slice));
  *out = slice.View();
  return FilterCellKind::kValue;
}

bool AppendFilterCellToTupleKey(const JoinCtx& jc,
                                const ooc::TupleRowLayout* layout, size_t i,
                                slot_t col, ValueType expected,
                                std::string* buf, bool* any_null) {
  if (layout == nullptr) {
    if (col >= jc.build_rows[i].Count()) return false;
    return AppendTupleKeyValue(jc.build_rows[i][col], expected, buf, any_null);
  }
  if (col >= layout->ColumnCount() || layout->IsUnsignedAt(col)) return false;
  const uint8_t* row = jc.build_tuple_ptrs[i];
  if (ooc::TupleRowLayout::IsNullBit(row, col)) {
    *any_null = true;
    return true;
  }
  const ValueType type = layout->TypeAt(col);
  if (type != expected) return false;
  const uint8_t* cell = row + layout->OffsetAt(col);
  if (IsIntOrDate(expected)) {
    int64_t v = 0;
    std::memcpy(&v, cell, sizeof(v));
    AppendTupleKeyInt64(buf, v);
    return true;
  }
  if (expected == ValueType::kVarChar) {
    StringSlice slice;
    std::memcpy(&slice, cell, sizeof(slice));
    AppendTupleKeyString(buf, slice.View(), /*case_insensitive=*/true);
    return true;
  }
  return false;
}

StatusOr<std::optional<RfGroupPtr>> BuildStringRuntimeFilter(
    PipelineContext* ctx, const JoinCtx& jc, slot_t bcol) {
  const size_t bn = jc.BuildRowCount();
  const bool use_rows = !jc.build_rows.empty();
  const ooc::TupleRowLayout* layout = nullptr;
  if (!use_rows) {
    if (!jc.build_tuples || jc.build_tuple_ptrs.size() < bn) {
      return bn == 0
                 ? std::optional<RfGroupPtr>{StringRuntimeFilterBuilder(true)
                                                 .Build(true)}
                 : std::optional<RfGroupPtr>{std::nullopt};
    }
    layout = &jc.build_tuples->Layout();
    if (bn > 0 &&
        (bcol >= layout->ColumnCount() || layout->IsUnsignedAt(bcol) ||
         (layout->TypeAt(bcol) != Vt::kVarChar))) {
      // A non-VARCHAR tuple column could still be all-NULL; fall back only if
      // needed to preserve FilterKey's exact semantics.
      for (size_t i = 0; i < bn; ++i) {
        if (bcol >= layout->ColumnCount() || layout->IsUnsignedAt(bcol) ||
            !ooc::TupleRowLayout::IsNullBit(jc.build_tuple_ptrs[i], bcol)) {
          return std::optional<RfGroupPtr>{std::nullopt};
        }
      }
      StringRuntimeFilterBuilder sb(/*case_insensitive=*/true);
      sb.ObserveNull();
      return std::optional<RfGroupPtr>{sb.Build(/*allow_reject_all=*/true)};
    }
  }
  // Always fold ASCII case so probe-only CI collation never drops valid
  // matches. Demotes directly to a budgeted BlockedBloom past
  // kMaxExactStringKeys in a single pass with no 65K cutoff or second scan.
  const size_t op_budget = ActiveBudget(jc, ctx, 0);
  StringRuntimeFilterBuilder sb(
      /*case_insensitive=*/true,
      RuntimeFilterBudgetConfig{
          .grant = ctx != nullptr ? &ctx->grant : nullptr,
          .bloom_max_bytes = ComputeJoinBloomCapBytes(ctx, jc, /*denom=*/4),
          .expected_keys = bn,
          .max_tracked_bytes =
              op_budget > 0 ? std::max<size_t>(1, op_budget / 8U) : 0,
          .allow_auto_grow = CanAutoGrowJoinRf(ctx, jc),
      });
  for (size_t i = 0; i < bn; ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    std::string_view sv;
    const FilterCellKind kind = ReadFilterStringCell(jc, layout, i, bcol, &sv);
    if (kind == FilterCellKind::kMissing) {
      return std::optional<RfGroupPtr>{std::nullopt};
    }
    if (kind == FilterCellKind::kNull) {
      sb.ObserveNull();
    } else {
      sb.Observe(sv);
      if (layout != nullptr && sb.overflowed() && !sb.HasBloom()) {
        return std::optional<RfGroupPtr>{nullptr};
      }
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
    if (pushed) {
      spec.runtime_filter_probe_target->AttributeRuntimeFilterWriter(
          spec.join_resource_id);
    }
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
      b.probe_target->AttributeRuntimeFilterWriter(spec.join_resource_id);
      pushed = true;
    }
  }
  return pushed;
}

[[nodiscard]] bool AllowsProbeDynamicFilter(
    const OocHashJoinSpec& spec) noexcept {
  // Filtering the probe side is sound whenever unmatched probe rows cannot
  // produce output (or suppress a build-side output row): INNER, SEMI on
  // either build side, non-null-aware ANTI when building the left side
  // (unmatched/NULL right rows can never eliminate a left row), and
  // single-sided OUTER when the preserved side is the build side (unmatched
  // build rows are still drained after probing).
  return spec.kind == JoinKind::kInner || spec.kind == JoinKind::kSemi ||
         (spec.kind == JoinKind::kAnti && spec.build_left) ||
         (spec.kind == JoinKind::kRightOuter && !spec.build_left) ||
         (spec.kind == JoinKind::kLeftOuter && spec.build_left);
}

Status PublishDynamicFilters(PipelineContext* ctx, OocHashJoinContext& jc,
                             bool collect_rf, ValueType first_t,
                             RuntimeFilterBuilder& rf_builder) {
  const OocHashJoinSpec& spec = jc.spec;
  const auto& build_cols = BuildCols(spec);
  const bool rf_kind_ok = AllowsProbeDynamicFilter(spec);
  const bool enable_dynamic_bypass =
      !::tinylamb::platform::EnvTruthy("TINYLAMB_DISABLE_RPT_DYNAMIC");
  auto publish_single = [&](RfGroupPtr rf, Vt type, bool ok_type,
                            bool allow_mismatch, bool keep_local) {
    if (rf == nullptr || rf->empty() || !ok_type) {
      jc.dynamic_filter_description = "skipped=unusable_domain";
      return;
    }
    if (IsIntOrDate(type) && !rf->RejectsAll() && enable_dynamic_bypass) {
      rf->EnableDynamicBypass();
    }
    const bool pushed =
        AttachPrimaryAndBindings(spec, rf, type, allow_mismatch);
    jc.dynamic_filter_published = pushed;
    jc.dynamic_filter_keys = rf->DistinctKeys();
    jc.dynamic_filter_description = rf->Describe();
    if (pushed) {
      jc.published_runtime_filter = rf;
    } else if (keep_local) {
      jc.runtime_filter = std::move(rf);
    }
  };
  if (spec.bypass_optional_rf) {
    jc.dynamic_filter_description = "bypassed=l1a";
    return Status::kSuccess;
  }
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
  if (!jc.any_null_safe && rf_kind_ok && build_cols.size() == 1 &&
      spec.runtime_filter_probe_target &&
      spec.runtime_filter_probe_col.has_value() &&
      spec.runtime_filter_probe_type == Vt::kVarChar) {
    ASSIGN_OR_RETURN(std::optional<RfGroupPtr>, rf_opt,
                     BuildStringRuntimeFilter(ctx, jc, build_cols[0]));
    if (!rf_opt.has_value()) {
      jc.dynamic_filter_description = "skipped=incompatible_key_type";
    } else {
      publish_single(std::move(*rf_opt), Vt::kVarChar, true, false, false);
    }
    return Status::kSuccess;
  }
  if (!jc.any_null_safe && rf_kind_ok && build_cols.size() > 1 &&
      !spec.runtime_filter_bindings.empty()) {
    size_t published = 0, largest_domain = 0;
    size_t total_keys = 0;
    std::string desc;
    auto record = [&](const RfGroupPtr& rf, std::string_view label) {
      ++published;
      largest_domain = std::max(largest_domain, rf->DistinctKeys());
      total_keys += rf->DistinctKeys();
      AppendFilterDesc(desc, label);
    };
    auto target_of = [&](const auto& b) -> const auto& {
      return b.probe_target ? b.probe_target : spec.runtime_filter_probe_target;
    };
    const size_t bn = jc.BuildRowCount();
    const bool use_rows = !jc.build_rows.empty();
    const ooc::TupleRowLayout* layout =
        (!use_rows && jc.build_tuples && jc.build_tuple_ptrs.size() >= bn)
            ? &jc.build_tuples->Layout()
            : nullptr;
    const bool direct_supported = use_rows || layout != nullptr || bn == 0;
    struct BindingPlan {
      size_t orig_idx{0};
      slot_t bcol{0};
      bool is_varchar{false};
      bool direct_tuple_int{false};
      size_t tuple_offset{0};
      ValueType tuple_type{ValueType::kNull};
      bool ok{true};
      ValueType ct{ValueType::kNull};
      bool saw_null{false};
      RuntimeFilterBuilder int_builder{0};
      RfGroupPtr rf;
      ValueType eff{ValueType::kNull};
    };
    std::vector<BindingPlan> plans;
    plans.reserve(spec.runtime_filter_bindings.size());
    std::vector<size_t> int_plan_indices;
    for (size_t bi = 0; bi < spec.runtime_filter_bindings.size(); ++bi) {
      const auto& b = spec.runtime_filter_bindings[bi];
      const auto& target = target_of(b);
      if (b.key_index >= build_cols.size() || !target) {
        continue;
      }
      BindingPlan bp;
      bp.orig_idx = bi;
      bp.bcol = build_cols[b.key_index];
      bp.is_varchar = b.probe_type == ValueType::kVarChar;
      if (!bp.is_varchar) {
        if (!direct_supported) {
          bp.ok = false;
        } else if (layout != nullptr && bn > 0) {
          if (bp.bcol >= layout->ColumnCount() ||
              layout->IsUnsignedAt(bp.bcol)) {
            bp.ok = false;
          } else {
            const ValueType lt = layout->TypeAt(bp.bcol);
            bp.tuple_offset = layout->OffsetAt(bp.bcol);
            bp.tuple_type = lt;
            bp.direct_tuple_int = IsIntOrDate(lt);
          }
        }
        int_plan_indices.push_back(plans.size());
      }
      plans.push_back(std::move(bp));
    }
    const size_t dop = (ctx != nullptr && ctx->permitted_dop > 1)
                           ? ParallelWorkerCount(ctx->permitted_dop)
                           : 1;
    // Single-pass typed extraction across all INT/DATE bindings. When the build
    // is large enough and the query grant admits the per-worker scratch buffers
    // (or is unlimited), extract in parallel; otherwise use a bounded 4096-key
    // batch buffer per binding to keep extra scratch memory O(1) per binding.
    if (!int_plan_indices.empty() && bn > 0 && direct_supported) {
      const size_t n_int = int_plan_indices.size();
      for (const size_t pi : int_plan_indices) {
        if (plans[pi].ok) {
          plans[pi].int_builder =
              MakeJoinRuntimeFilterBuilder(ctx, jc, bn, n_int);
        }
      }
      const bool within_tracked =
          bn <= RuntimeFilterBuilder::kMaxJoinTrackedKeys / n_int;
      const size_t max_scratch =
          within_tracked ? (n_int * bn * sizeof(int64_t)) : SIZE_MAX;
      size_t extract_workers = (dop > 1 && bn >= 8192 && within_tracked)
                                   ? std::min(dop, bn / 2048)
                                   : 1;
      bool charged_scratch = false;
      if (extract_workers > 1 && ctx != nullptr && !ctx->grant.Unlimited()) {
        if (max_scratch != SIZE_MAX) {
          // Return the resident cache's unused refill credit first so it
          // neither hides headroom nor forces a needless TryGrow.
          if (jc.resident_grant_cache != nullptr) {
            jc.resident_grant_cache->FlushUnusedCache();
          }
          const size_t granted = ctx->grant.GrantedBytes();
          const size_t used = ctx->grant.UsedBytes();
          const size_t avail = granted > used ? (granted - used) : 0;
          if (max_scratch > avail && CanAutoGrowJoinRf(ctx, jc)) {
            (void)ctx->grant.TryGrow(max_scratch - avail);
          }
          charged_scratch = ctx->grant.TryConsume(max_scratch);
        }
        if (!charged_scratch) {
          extract_workers = 1;
        }
      }
      const ScopeExit release_scratch([&]() {
        if (charged_scratch) {
          ctx->grant.ReleaseConsumed(max_scratch);
        }
      });
      if (extract_workers == 1) {
        constexpr size_t kBatch = 1024;
        struct SerialBuf {
          std::vector<int64_t> keys;
        };
        std::vector<SerialBuf> bufs(n_int);
        for (size_t k = 0; k < n_int; ++k) {
          if (plans[int_plan_indices[k]].ok) {
            bufs[k].keys.reserve(std::min(bn, kBatch));
          }
        }
        auto flush_one = [&](size_t k) {
          if (!bufs[k].keys.empty()) {
            plans[int_plan_indices[k]].int_builder.Observe(bufs[k].keys);
            bufs[k].keys.clear();
          }
        };
        for (size_t i = 0; i < bn; ++i) {
          RETURN_IF_FAIL(PollCancel(ctx, i));
          const uint8_t* trow =
              layout != nullptr ? jc.build_tuple_ptrs[i] : nullptr;
          const Row* rrow = layout == nullptr ? &jc.build_rows[i] : nullptr;
          for (size_t k = 0; k < n_int; ++k) {
            BindingPlan& bp = plans[int_plan_indices[k]];
            if (!bp.ok) continue;
            if (bp.direct_tuple_int) {
              if (ooc::TupleRowLayout::IsNullBit(trow, bp.bcol)) {
                bp.saw_null = true;
              } else {
                int64_t v = 0;
                std::memcpy(&v, trow + bp.tuple_offset, sizeof(v));
                bp.ct = bp.tuple_type;
                bufs[k].keys.push_back(v);
                if (bufs[k].keys.size() == kBatch) flush_one(k);
              }
            } else if (layout != nullptr) {
              if (ooc::TupleRowLayout::IsNullBit(trow, bp.bcol)) {
                bp.saw_null = true;
              } else {
                bp.ok = false;
                bufs[k].keys.clear();
              }
            } else if (bp.bcol >= rrow->Count()) {
              bp.ok = false;
              bufs[k].keys.clear();
            } else {
              const Value& v = (*rrow)[bp.bcol];
              if (v.IsNull()) {
                bp.saw_null = true;
              } else if (v.IsUnsigned() || !IsIntOrDate(v.type) ||
                         (bp.ct != ValueType::kNull && v.type != bp.ct)) {
                bp.ok = false;
                bufs[k].keys.clear();
              } else {
                bp.ct = v.type;
                bufs[k].keys.push_back(v.value.int_value);
                if (bufs[k].keys.size() == kBatch) flush_one(k);
              }
            }
          }
        }
        for (size_t k = 0; k < n_int; ++k) {
          BindingPlan& bp = plans[int_plan_indices[k]];
          if (!bp.ok) continue;
          const ValueType probe_t =
              spec.runtime_filter_bindings[bp.orig_idx].probe_type;
          if (bp.ct != ValueType::kNull && bp.ct != probe_t) {
            bp.ok = false;
            continue;
          }
          if (bp.saw_null) bp.int_builder.ObserveNull();
          flush_one(k);
        }
      } else {
        struct LocalIntCol {
          std::vector<int64_t> keys;
          ValueType ct{ValueType::kNull};
          bool ok{true};
          bool saw_null{false};
        };
        struct alignas(64) ExtractWorker {
          std::vector<LocalIntCol> cols;
          Status status{Status::kSuccess};
        };
        std::vector<ExtractWorker> eworkers(extract_workers);
        const size_t stride =
            (bn / extract_workers) + (bn % extract_workers != 0);
        const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
        RETURN_IF_FAIL(RunParallelTasks(extract_workers, [&](size_t wi) {
          Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
          ExtractWorker& ew = eworkers[wi];
          const size_t begin = wi * stride;
          const size_t end = std::min(bn, begin + stride);
          if (begin >= end) return;
          ew.status = RunAllocSafe([&]() -> Status {
            ew.cols.resize(n_int);
            const size_t count = end - begin;
            for (size_t k = 0; k < n_int; ++k) {
              const BindingPlan& bp = plans[int_plan_indices[k]];
              ew.cols[k].ok = bp.ok;
              if (bp.ok) {
                ew.cols[k].keys.reserve(count);
              }
            }
            for (size_t i = begin; i < end; ++i) {
              RETURN_IF_FAIL(PollCancel(ctx, i));
              const uint8_t* trow =
                  layout != nullptr ? jc.build_tuple_ptrs[i] : nullptr;
              const Row* rrow = layout == nullptr ? &jc.build_rows[i] : nullptr;
              for (size_t k = 0; k < n_int; ++k) {
                LocalIntCol& lc = ew.cols[k];
                if (!lc.ok) continue;
                const BindingPlan& bp = plans[int_plan_indices[k]];
                if (bp.direct_tuple_int) {
                  if (ooc::TupleRowLayout::IsNullBit(trow, bp.bcol)) {
                    lc.saw_null = true;
                  } else {
                    int64_t v = 0;
                    std::memcpy(&v, trow + bp.tuple_offset, sizeof(v));
                    lc.ct = bp.tuple_type;
                    lc.keys.push_back(v);
                  }
                } else if (layout != nullptr) {
                  if (ooc::TupleRowLayout::IsNullBit(trow, bp.bcol)) {
                    lc.saw_null = true;
                  } else {
                    lc.ok = false;
                    lc.keys.clear();
                  }
                } else if (bp.bcol >= rrow->Count()) {
                  lc.ok = false;
                  lc.keys.clear();
                } else {
                  const Value& v = (*rrow)[bp.bcol];
                  if (v.IsNull()) {
                    lc.saw_null = true;
                  } else if (v.IsUnsigned() || !IsIntOrDate(v.type) ||
                             (lc.ct != ValueType::kNull && v.type != lc.ct)) {
                    lc.ok = false;
                    lc.keys.clear();
                  } else {
                    lc.ct = v.type;
                    lc.keys.push_back(v.value.int_value);
                  }
                }
              }
            }
            return Status::kSuccess;
          });
        }));
        for (const ExtractWorker& ew : eworkers) {
          RETURN_IF_FAIL(ew.status);
        }
        for (size_t k = 0; k < n_int; ++k) {
          BindingPlan& bp = plans[int_plan_indices[k]];
          if (!bp.ok) continue;
          size_t total_k = 0;
          for (const ExtractWorker& ew : eworkers) {
            if (ew.cols.empty()) continue;
            const LocalIntCol& lc = ew.cols[k];
            if (!lc.ok) {
              bp.ok = false;
              break;
            }
            if (lc.ct != ValueType::kNull) {
              if (bp.ct != ValueType::kNull && bp.ct != lc.ct) {
                bp.ok = false;
                break;
              }
              bp.ct = lc.ct;
            }
            bp.saw_null |= lc.saw_null;
            total_k += lc.keys.size();
          }
          if (!bp.ok) continue;
          const ValueType probe_t =
              spec.runtime_filter_bindings[bp.orig_idx].probe_type;
          if (bp.ct != ValueType::kNull && bp.ct != probe_t) {
            bp.ok = false;
            continue;
          }
          if (bp.saw_null) {
            bp.int_builder.ObserveNull();
          }
          bp.int_builder.Reserve(total_k);
          for (ExtractWorker& ew : eworkers) {
            if (ew.cols.empty() || ew.cols[k].keys.empty()) continue;
            bp.int_builder.Observe(ew.cols[k].keys);
            std::vector<int64_t>().swap(ew.cols[k].keys);
          }
        }
      }
    }
    std::vector<Status> build_statuses(plans.size(), Status::kSuccess);
    const int64_t build_deadline_ns = Transaction::ThreadStatementDeadlineNs();
    auto build_one = [&](size_t pi) {
      Transaction::ScopedThreadStatementDeadline guard(build_deadline_ns);
      BindingPlan& bp = plans[pi];
      const auto& b = spec.runtime_filter_bindings[bp.orig_idx];
      if (bp.is_varchar) {
        auto rf_or = BuildStringRuntimeFilter(ctx, jc, bp.bcol);
        if (!rf_or.HasValue()) {
          build_statuses[pi] = rf_or.GetStatus();
          return;
        }
        if (rf_or.Value().has_value()) {
          bp.rf = std::move(*rf_or.Value());
        }
        bp.eff = ValueType::kVarChar;
        return;
      }
      bp.eff = bp.ct != ValueType::kNull ? bp.ct : b.probe_type;
      if (bp.ok && (bp.ct == ValueType::kNull || bp.eff == b.probe_type)) {
        bp.rf = bp.int_builder.Build(/*allow_reject_all=*/true);
      }
      bp.int_builder = RuntimeFilterBuilder{0};
    };
    if (plans.size() >= 2 && bn >= 4096 && dop > 1) {
      RETURN_IF_FAIL(RunParallelTasks(plans.size(), build_one));
    } else {
      for (size_t pi = 0; pi < plans.size(); ++pi) {
        build_one(pi);
      }
    }
    for (const Status& st : build_statuses) {
      RETURN_IF_FAIL(st);
    }
    for (BindingPlan& bp : plans) {
      const auto& b = spec.runtime_filter_bindings[bp.orig_idx];
      const auto& target = target_of(b);
      if (bp.is_varchar) {
        if (bp.rf && !bp.rf->empty() &&
            target->AttachRuntimeFilter(bp.rf, b.probe_leaf_col,
                                        ValueType::kVarChar)) {
          target->AttributeRuntimeFilterWriter(spec.join_resource_id);
          record(bp.rf, bp.rf->Describe());
        }
      } else if (bp.rf && !bp.rf->empty() &&
                 (bp.rf->RejectsAll() || IsIntOrDate(bp.eff))) {
        if (IsIntOrDate(bp.eff) && !bp.rf->RejectsAll() &&
            enable_dynamic_bypass) {
          bp.rf->EnableDynamicBypass();
        }
        if (target->AttachRuntimeFilter(bp.rf, b.probe_leaf_col, bp.eff)) {
          target->AttributeRuntimeFilterWriter(spec.join_resource_id);
          record(bp.rf, bp.rf->Describe());
        }
      }
    }
    // Tuple-level composite filter when all bindings share one leaf scan.
    const auto& primary = target_of(spec.runtime_filter_bindings[0]);
    // With every component already pushed, avoid a second approximate
    // filter when even one component exceeds the exact composite budget.
    // Use observed distinct counts so repeated rows do not suppress an
    // exact filter on a small domain.
    const bool covered =
        published == spec.runtime_filter_bindings.size() &&
        largest_domain > StringRuntimeFilterBuilder::kMaxExactStringKeys;
    const bool same =
        !covered && spec.runtime_filter_bindings.size() >= 2 &&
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
        const size_t op_budget = ActiveBudget(jc, ctx, 0);
        StringRuntimeFilterBuilder tb(
            /*case_insensitive=*/false,
            RuntimeFilterBudgetConfig{
                .grant = ctx != nullptr ? &ctx->grant : nullptr,
                .bloom_max_bytes =
                    ComputeJoinBloomCapBytes(ctx, jc, /*denom=*/4),
                .expected_keys = bn,
                .max_tracked_bytes =
                    op_budget > 0 ? std::max<size_t>(1, op_budget / 8U) : 0,
                .allow_auto_grow = CanAutoGrowJoinRf(ctx, jc),
            });
        std::string buf;
        bool ok = direct_supported;
        for (size_t i = 0; i < bn && ok; ++i) {
          RETURN_IF_FAIL(PollCancel(ctx, i));
          buf.clear();
          bool any_null = false;
          for (const auto& b : spec.runtime_filter_bindings) {
            if (ok && b.key_index < build_cols.size() && !any_null) {
              ok = AppendFilterCellToTupleKey(jc, layout, i,
                                              build_cols[b.key_index],
                                              b.probe_type, &buf, &any_null);
            }
          }
          if (ok) {
            any_null ? tb.ObserveNull() : tb.Observe(buf);
            if (tb.overflowed() && !tb.HasBloom()) {
              break;
            }
          }
        }
        RfGroupPtr trf = ok ? tb.Build(/*allow_reject_all=*/true) : nullptr;
        if (trf && !trf->empty() &&
            primary->AttachCompositeRuntimeFilter(trf, t_cols, t_types, t_ci)) {
          primary->AttributeRuntimeFilterWriter(spec.join_resource_id);
          record(trf, "tuple(" + trf->Describe() + ")");
        }
      }
    }
    const bool any_pushed = published != 0;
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
                                  : !rf_kind_ok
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
    if (!IsIntOrDate(vt) && vt != ValueType::kDouble) {
      all_fixed_width = false;
      break;
    }
  }
  const size_t nrows = jc.build_rows.size();
  const size_t null_pad = (ncols / 8U) + 1U;
  constexpr size_t kMaxSz = std::numeric_limits<size_t>::max();
  if (ncols == 0 || nrows == 0 || nrows > TileBuilder::kMaxRows ||
      ncols > (kMaxSz - sizeof(RowPosition) - null_pad) / sizeof(int64_t)) {
    return Status::kSuccess;
  }
  const size_t fixed_per_row =
      (ncols * sizeof(int64_t)) + sizeof(RowPosition) + null_pad;
  if (nrows > kMaxSz / fixed_per_row) {
    return Status::kSuccess;
  }
  const size_t fixed_est = nrows * fixed_per_row;
  const size_t est_bytes =
      all_fixed_width ? fixed_est : std::max(mem_bytes, fixed_est);
  const size_t op_budget = ActiveBudget(jc, ctx, 0);
  const size_t cap_bytes =
      OocHashJoinContext::ColumnarBuildCapBytes(op_budget, mem_bytes);
  if (jc.key_mode != KeyMode::kInt64 || spec.residual_predicate ||
      (!build_only_outer && spec.kind != JoinKind::kInner &&
       spec.kind != JoinKind::kSemi) ||
      est_bytes > cap_bytes) {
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
  for (size_t i = 0; i < nrows; ++i) {
    RETURN_IF_FAIL(PollCancel(ctx, i));
    if (jc.build_rows[i].Count() != ncols) {
      return Status::kSuccess;
    }
  }
  TileView btile;
  const Status build_st = RunAllocSafe([&]() -> Status {
    const size_t init_slab = std::clamp<size_t>(est_bytes, kTileAlignBytes,
                                                TileArena::kMaxGrowthSlabBytes);
    TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted, init_slab);
    TileBuilder builder;
    ScopeExit abort_b([&]() { builder.Abort(); });
    builder.Reset(owned, bschema, static_cast<uint32_t>(nrows),
                  !jc.build_positions.empty(), /*exact_capacity=*/true);
    for (size_t i = 0; i < nrows; ++i) {
      RETURN_IF_FAIL(PollCancel(ctx, i));
      RETURN_IF_FAIL(
          builder.AppendRow(jc.build_rows[i], i < jc.build_positions.size()
                                                  ? jc.build_positions[i]
                                                  : RowPosition()));
    }
    TileView built;
    RETURN_IF_FAIL(builder.Finish(&built));
    for (size_t i = 0; i < ncols; ++i) {
      if (built.Col(i).is_heterogeneous) {
        return Status::kSuccess;
      }
    }
    ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
    if (pin) {
      built.AddPin(std::move(pin));
    }
    btile = std::move(built);
    return Status::kSuccess;
  });
  if (!build_st.ok()) {
    btile.Reset();
    return build_st.GetCode() == Sc::kMemoryLimitExceeded ? Status::kSuccess
                                                          : build_st;
  }
  if (btile.Empty()) {
    return Status::kSuccess;
  }
  jc.build_tile = std::move(btile);
  release_res.Release();
  return Status::kSuccess;
}

template <typename Workers, typename GetSet>
RfGroupPtr DrainStringSetsToFilter(Workers& workers, GetSet&& get_set,
                                   bool saw_null,
                                   bool case_insensitive = false) {
  StringRuntimeFilterBuilder sb(case_insensitive);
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
                        const OocHashJoinContext& jc,
                        const OocHashProbeStats& stats, bool full_details) {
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
  if (stats.jit_probe_batches)
    out << cpad << "jit_probe_batches=" << stats.jit_probe_batches << "\n";
  if (stats.ht_probe_llvm_rows)
    out << cpad << "ht_probe_llvm_rows=" << stats.ht_probe_llvm_rows << "\n";
  if (stats.ht_probe_cpp_fallback_rows)
    out << cpad
        << "ht_probe_cpp_fallback_rows=" << stats.ht_probe_cpp_fallback_rows
        << "\n";
  if (stats.star_chain_fused_steps)
    out << cpad << "star_chain_fused_steps=" << stats.star_chain_fused_steps
        << "\n";
  if (stats.dict_code_probe_batches) {
    out << cpad << "dict_join_batches=" << stats.dict_code_probe_batches;
    if (stats.dict_code_direct_batches) {
      out << " dict_join_direct=" << stats.dict_code_direct_batches;
    }
    out << "\n";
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
      if (!jc.dynamic_filter_published && !jc.spilled) {
        out << " attach_reason="
            << (spec.runtime_filter_probe_target ? "target_refused"
                                                 : "no_probe_target");
      }
      out << " " << jc.dynamic_filter_description << "\n"
          << cpad << "probe_rows_scanned=" << stats.dynamic_filter_probe_rows
          << " probe_rows_pruned=" << stats.dynamic_filter_rejected << "\n"
          << cpad
          << "probe_rows_null_rejected=" << stats.dynamic_filter_null_rejected
          << "\n";
    }
  }
  if (jc.finalized && spec.kind == JoinKind::kInner) {
    out << cpad << "HashJoin actual_build_rows=" << jc.build_total_rows
        << " actual_probe_rows=" << stats.actual_probe_rows
        << " join_matches=" << stats.join_matches
        << " spill=" << (jc.spilled ? "true" : "false") << "\n";
    if (jc.build_total_rows == 0 && !jc.probe_opened) {
      out << cpad << "EmptyBuildShortCircuit probe_opened=false\n";
    }
    if (jc.small_build_runtime_filter) {
      uint64_t scan_rej = 0;
      if (jc.runtime_filter != nullptr) {
        scan_rej = jc.runtime_filter->RejectedRows();
      } else if (auto prf = jc.published_runtime_filter.lock();
                 prf != nullptr) {
        scan_rej = prf->RejectedRows();
      }
      out << cpad << "RuntimeFilter type=exact_set keys="
          << jc.small_build_distinct_keys << "\n"
          << cpad << "probe_rows_rejected="
          << (stats.dynamic_filter_rejected +
              stats.dynamic_filter_null_rejected + scan_rej)
          << "\n"
          << cpad
          << "probe_rows_null_rejected=" << stats.dynamic_filter_null_rejected
          << "\n";
    }
  }
  if (const auto& gp = jc.grace_payload;
      full_details && gp.side_segments.load(std::memory_order_relaxed) > 0) {
    out << cpad << "GracePayloadSide root_buckets="
        << gp.side_segments.load(std::memory_order_relaxed)
        << " rows=" << gp.side_rows.load(std::memory_order_relaxed)
        << " chunks=" << gp.side_chunks.load(std::memory_order_relaxed)
        << " chunk_reads=" << gp.chunk_reads.load(std::memory_order_relaxed)
        << " gathered_rows=" << gp.gathered_rows.load(std::memory_order_relaxed)
        << " max_depth=" << gp.max_depth.load(std::memory_order_relaxed)
        << "\n";
  }
}

}  // namespace

static_assert(FlatAoS16Slot::kEmpty == PipelineJoinHashIndex::kNil);

namespace {
constexpr size_t kParallelInitMinBytes = size_t{2} << 20;
constexpr size_t kParallelInitBytesPerWorker = size_t{512} << 10;

template <class T>
Status FillRangeParallel(T* data, size_t count, const T& value, size_t dop,
                         const PipelineContext* ctx = nullptr) {
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (count == 0) return Status::kSuccess;
  if (count > SIZE_MAX / sizeof(T)) {
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "hash index fill size overflow");
  }
  const size_t bytes = count * sizeof(T);
  const size_t workers =
      (dop > 1 && bytes >= kParallelInitMinBytes)
          ? std::min(dop,
                     std::max<size_t>(1, bytes / kParallelInitBytesPerWorker))
          : 1;
  if (workers <= 1) {
    std::fill_n(data, count, value);
    return Status::kSuccess;
  }
  constexpr size_t kPageElems = std::max<size_t>(1, 4096 / sizeof(T));
  const size_t stride = (count / workers) + (count % workers != 0);
  const size_t aligned_stride =
      ((stride + kPageElems - 1) / kPageElems) * kPageElems;
  const size_t tasks = (count + aligned_stride - 1) / aligned_stride;
  if (tasks <= 1) {
    std::fill_n(data, count, value);
    return Status::kSuccess;
  }
  return RunParallelTasks(
      tasks, [data, count, aligned_stride, val = value](size_t w) {
        const size_t lo = w * aligned_stride;
        const size_t hi = std::min(count, lo + aligned_stride);
        if (lo < hi) {
          std::fill_n(data + lo, hi - lo, val);
        }
      });
}

Status ObserveFlatAoS16Keys(const PipelineContext* ctx,
                            const FlatAoS16Slot* slots, size_t cap,
                            size_t occupied_slots, const int64_t* flat_keys,
                            size_t n, bool all_non_null,
                            RuntimeFilterBuilder* rf_builder) {
  if (rf_builder == nullptr) return Status::kSuccess;
  if (!all_non_null) rf_builder->ObserveNull();
  RETURN_IF_FAIL(RunAllocSafe([&] { rf_builder->Reserve(occupied_slots); },
                              "runtime filter buffer allocation failed"));
  if (flat_keys != nullptr && all_non_null && occupied_slots == n) {
    return RunAllocSafe(
        [&] { rf_builder->Observe(std::span<const int64_t>(flat_keys, n)); },
        "runtime filter buffer allocation failed");
  }
  std::array<int64_t, 4096> rf_buf;
  size_t rf_n = 0;
  for (size_t s = 0; s < cap; ++s) {
    RETURN_IF_FAIL(PollCancel(ctx, s));
    const FlatAoS16Slot& slot = slots[s];
    rf_buf[rf_n] = slot.key;
    rf_n += static_cast<size_t>(slot.head != FlatAoS16Slot::kEmpty);
    if (rf_n == rf_buf.size()) [[unlikely]] {
      RETURN_IF_FAIL(RunAllocSafe(
          [&] {
            rf_builder->Observe(std::span<const int64_t>(rf_buf.data(), rf_n));
          },
          "runtime filter buffer allocation failed"));
      rf_n = 0;
    }
  }
  if (rf_n > 0) {
    RETURN_IF_FAIL(RunAllocSafe(
        [&] {
          rf_builder->Observe(std::span<const int64_t>(rf_buf.data(), rf_n));
        },
        "runtime filter buffer allocation failed"));
  }
  return Status::kSuccess;
}
}  // namespace

size_t PipelineJoinHashIndex::EstimateFixedBytes(uint64_t rows,
                                                 KeyMode mode) noexcept {
  const size_t slots = JoinSlotCount(rows);
  if (slots == SIZE_MAX) return SIZE_MAX;
  const size_t entries = static_cast<size_t>(rows) * sizeof(Entry);
  const size_t stride =
      mode == KeyMode::kInt64
          ? sizeof(FlatAoS16Slot)
          : (sizeof(size_t) + sizeof(uint8_t) + sizeof(LowProbe::Slice));
  if (slots > (SIZE_MAX - entries) / stride) return SIZE_MAX;
  return entries + slots * stride;
}

size_t PipelineJoinHashIndex::AllocatedBytes() const {
  return (direct_heads_.capacity() * sizeof(uint32_t)) +
         (direct_bits_.capacity() * sizeof(uint64_t)) +
         (int_slots_.capacity() * sizeof(FlatAoS16Slot)) +
         (slots_.capacity() * sizeof(size_t)) +
         (byte_ctrl_.capacity() * sizeof(uint8_t)) +
         (slot_byte_keys_.capacity() * sizeof(LowProbe::Slice)) +
         (entries_.capacity() * sizeof(Entry)) +
         (arena_.empty() ? 0 : arena_.capacity());
}

Status PipelineJoinHashIndex::InitInt64(size_t expected_entries, size_t dop,
                                        const PipelineContext* ctx) {
  mode_ = KeyMode::kInt64;
  direct_mode_ = DirectMode::kNone;
  direct_min_ = 0;
  direct_span_minus_1_ = 0;
  first_valid_row_ = 0;
  singleton_key_ = 0;
  singleton_entry_ = kNil;
  FreeContainer(direct_heads_);
  FreeContainer(direct_bits_);
  // A new build can carry a smaller grant than the previous one.
  FreeContainer(arena_);
  FreeContainer(slots_);
  FreeContainer(byte_ctrl_);
  FreeContainer(slot_byte_keys_);
  entries_.clear();
  if (entries_.capacity() > expected_entries) FreeContainer(entries_);
  const size_t slots = JoinSlotCount(expected_entries);
  if (slots == SIZE_MAX) {
    FreeContainer(int_slots_);
    FreeContainer(entries_);
    mask_ = 0;
    occupied_slots_ = 0;
    unique_keys_ = true;
    swiss16_int64_ = false;
    return StatusError(StatusCode::kMemoryLimitExceeded,
                       "hash index slot count overflow");
  }
  int_slots_.clear();
  if (int_slots_.capacity() > slots) FreeContainer(int_slots_);
  mask_ = 0;
  occupied_slots_ = 0;
  unique_keys_ = true;
  swiss16_int64_ = false;
  RETURN_IF_FAIL(RunAllocSafeWithRollback(
      [&] {
        int_slots_.ResizeForOverwrite(slots);
        entries_.reserve(expected_entries);
      },
      [&]() noexcept {
        FreeContainer(int_slots_);
        FreeContainer(entries_);
      },
      "hash index allocation failed"));
  if (const Status fill_st = FillRangeParallel(int_slots_.data(), slots,
                                               FlatAoS16Slot{}, dop, ctx);
      !fill_st.ok()) {
    FreeContainer(int_slots_);
    FreeContainer(entries_);
    return fill_st;
  }
  mask_ = slots - 1;
  return Status::kSuccess;
}

void PipelineJoinHashIndex::Init(KeyMode mode, size_t expected_entries) {
  if (mode == KeyMode::kInt64) {
    const Status st = InitInt64(expected_entries, 1, nullptr);
    if (!st.ok()) {
      throw std::bad_alloc();
    }
    return;
  }
  mode_ = mode;
  direct_mode_ = DirectMode::kNone;
  direct_min_ = 0;
  direct_span_minus_1_ = 0;
  first_valid_row_ = 0;
  singleton_key_ = 0;
  singleton_entry_ = kNil;
  FreeContainer(direct_heads_);
  FreeContainer(direct_bits_);
  // A new build can carry a smaller grant than the previous one.
  FreeContainer(arena_);
  entries_.clear();
  if (entries_.capacity() > expected_entries) FreeContainer(entries_);
  const size_t slots = JoinSlotCount(expected_entries);
  FreeContainer(int_slots_);
  if (slots_.capacity() > slots) FreeContainer(slots_);
  if (byte_ctrl_.capacity() > slots) FreeContainer(byte_ctrl_);
  if (slot_byte_keys_.capacity() > slots) FreeContainer(slot_byte_keys_);
  slots_.assign(slots, kNil);
  byte_ctrl_.assign(slots, SwissGroup16::kEmpty);
  slot_byte_keys_.assign(slots, {0, 0});
  mask_ = slots - 1;
  occupied_slots_ = 0;
  unique_keys_ = true;
  swiss16_int64_ = false;
  entries_.reserve(expected_entries);
}

uint64_t PipelineJoinHashIndex::HashInt64(int64_t key) {
  return HashInt64Key(key);
}

uint64_t PipelineJoinHashIndex::HashBytes(std::string_view key) {
  return HashBytesKey(key);
}

bool PipelineJoinHashIndex::SlotKeyEquals(size_t slot,
                                          std::string_view byte_key) const {
  const auto& span = slot_byte_keys_[slot];
  return std::string_view(arena_.data() + span.offset, span.length) == byte_key;
}

void PipelineJoinHashIndex::Insert(uint64_t hash, int64_t int_key,
                                   std::string_view byte_key,
                                   size_t row_index) {
  const size_t cap =
      mode_ == KeyMode::kInt64 ? int_slots_.size() : slots_.size();
  if (occupied_slots_ * 10 >= cap * 7) {
    Grow();
  }
  if (mode_ == KeyMode::kInt64) {
    const auto entry = entries_.size();
    entries_.emplace_back();
    const auto result =
        LinkInt64Inline(int_slots_.data(), mask_, entries_.data(), entry,
                        row_index, hash, int_key);
    if (result == LowProbe::InsertResult::kNew) {
      ++occupied_slots_;
      if (occupied_slots_ == 1) {
        singleton_key_ = int_key;
        singleton_entry_ = entry;
      }
    } else {
      unique_keys_ = false;
    }
    return;
  }
  const size_t idx = Bucket(hash, byte_key);
  const auto head = slots_[idx];
  if (head == kNil) {
    const size_t off = arena_.size();
    arena_.append(byte_key);
    slot_byte_keys_[idx] = {off, byte_key.size()};
    byte_ctrl_[idx] = HashSpec::Tag7(hash);
    ++occupied_slots_;
  } else {
    unique_keys_ = false;
  }
  entries_.push_back(Entry{.row = row_index, .next = head});
  slots_[idx] = entries_.size() - 1;
}

Status PipelineJoinHashIndex::BuildInt64Parallel(
    const std::vector<Row>& rows, slot_t key_col, size_t dop,
    RuntimeFilterBuilder* rf_builder, PipelineContext* ctx, bool existence_only,
    bool* has_null_out, size_t* distinct_out, bool reverse_insert,
    size_t already_used_bytes, size_t prepaid_index_bytes) {
  return BuildIntegers(
      rows.size(), dop, rf_builder, ctx,
      [&](size_t r) -> std::optional<int64_t> {
        const auto& row = rows[r];
        if (key_col >= row.Count() || !IsIntOrDate(row[key_col].type))
          return std::nullopt;
        return row[key_col].value.int_value;
      },
      existence_only, has_null_out, distinct_out, reverse_insert, nullptr,
      already_used_bytes, prepaid_index_bytes);
}
Status PipelineJoinHashIndex::BuildInt64Parallel(
    const TileView& tile, slot_t key_col, size_t dop,
    RuntimeFilterBuilder* rf_builder, PipelineContext* ctx, bool existence_only,
    bool* has_null_out, size_t* distinct_out, bool reverse_insert,
    size_t already_used_bytes, size_t prepaid_index_bytes) {
  if (tile.Empty()) {
    Init(KeyMode::kInt64, 0);
    if (distinct_out != nullptr) *distinct_out = 0;
    return Status::kSuccess;
  }
  const TileColumnView& col = tile.Col(key_col);
  const uint32_t* sel = tile.SelectionData();
  const bool all_null = IsTileColAllNull(col);
  const bool has_nulls = col.HasNulls();
  const int64_t* flat_ints = (col.encoding == TileEncoding::kFlat &&
                              col.phys_type.kind == PhysTypeKind::kI64)
                                 ? col.As<int64_t>()
                                 : nullptr;
  return BuildIntegers(
      tile.Size(), dop, rf_builder, ctx,
      [&](size_t r) -> std::optional<int64_t> {
        if (all_null) return std::nullopt;
        const uint32_t pr = sel != nullptr ? sel[r] : static_cast<uint32_t>(r);
        if (pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr))) {
          return std::nullopt;
        }
        return flat_ints != nullptr ? flat_ints[pr]
                                    : tile_detail::ReadIntPhysical(col, pr);
      },
      existence_only, has_null_out, distinct_out, reverse_insert,
      (flat_ints != nullptr && sel == nullptr && !has_nulls && !all_null)
          ? flat_ints
          : nullptr,
      already_used_bytes, prepaid_index_bytes);
}

template <class KeyAt>
Status PipelineJoinHashIndex::BuildIntegers(
    size_t n, size_t dop, RuntimeFilterBuilder* rf_builder,
    PipelineContext* ctx, KeyAt key_at, bool existence_only, bool* has_null_out,
    size_t* distinct_out, bool reverse_insert, const int64_t* flat_keys,
    size_t already_used_bytes, size_t prepaid_index_bytes) {
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (distinct_out != nullptr) *distinct_out = 0;
  if (n == 0) {
    Init(KeyMode::kInt64, 0);
    return Status::kSuccess;
  }
  if (n >= kMinDirectBuildRows && n < kDirectNil) {
    constexpr size_t kMinParallelDirectRows = 8192;
    const size_t direct_workers =
        (dop > 1 && n >= kMinParallelDirectRows && !reverse_insert)
            ? std::min(dop, n / 4096)
            : 1;
    bool saw_valid = false;
    bool saw_null = false;
    int64_t min_k = 0;
    int64_t max_k = 0;
    uint32_t first_row = 0;
    size_t non_null_count = 0;
    if (direct_workers > 1) {
      struct alignas(64) ScanPart {
        bool saw_valid{false};
        bool saw_null{false};
        int64_t min_k{0};
        int64_t max_k{0};
        uint32_t first_row{0};
        size_t non_null_count{0};
        Status status{Status::kSuccess};
      };
      std::vector<ScanPart> parts(direct_workers);
      const size_t stride = (n / direct_workers) + (n % direct_workers != 0);
      RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
        ScanPart& p = parts[w];
        const size_t begin = w * stride;
        const size_t end = std::min(n, begin + stride);
        if (flat_keys != nullptr) {
          if (begin < end) {
            int64_t lo = flat_keys[begin];
            int64_t hi = lo;
            for (size_t r = begin + 1; r < end; ++r) {
              const int64_t k = flat_keys[r];
              lo = std::min(lo, k);
              hi = std::max(hi, k);
            }
            p.saw_valid = true;
            p.min_k = lo;
            p.max_k = hi;
            p.first_row = static_cast<uint32_t>(begin);
            p.non_null_count = end - begin;
          }
          return;
        }
        for (size_t r = begin; r < end; ++r) {
          if (const Status st = PollCancel(ctx, r); !st.ok()) {
            p.status = st;
            return;
          }
          auto key = key_at(r);
          if (!key) {
            p.saw_null = true;
            continue;
          }
          const int64_t k = *key;
          if (!p.saw_valid) {
            p.saw_valid = true;
            p.min_k = k;
            p.max_k = k;
            p.first_row = static_cast<uint32_t>(r);
          } else {
            p.min_k = std::min(p.min_k, k);
            p.max_k = std::max(p.max_k, k);
          }
          ++p.non_null_count;
        }
      }));
      for (const ScanPart& p : parts) {
        RETURN_IF_FAIL(p.status);
        saw_null |= p.saw_null;
        non_null_count += p.non_null_count;
        if (p.saw_valid) {
          if (!saw_valid) {
            saw_valid = true;
            min_k = p.min_k;
            max_k = p.max_k;
            first_row = p.first_row;
          } else {
            min_k = std::min(min_k, p.min_k);
            max_k = std::max(max_k, p.max_k);
            first_row = std::min(first_row, p.first_row);
          }
        }
      }
    } else {
      for (size_t r = 0; r < n; ++r) {
        RETURN_IF_FAIL(PollCancel(ctx, r));
        auto key = key_at(r);
        if (!key) {
          saw_null = true;
          continue;
        }
        const int64_t k = *key;
        if (!saw_valid) {
          saw_valid = true;
          min_k = k;
          max_k = k;
          first_row = static_cast<uint32_t>(r);
        } else {
          min_k = std::min(min_k, k);
          max_k = std::max(max_k, k);
        }
        ++non_null_count;
      }
    }
    if (!saw_valid) {
      Init(KeyMode::kInt64, 0);
      if (saw_null && has_null_out != nullptr) *has_null_out = true;
      if (saw_null && rf_builder != nullptr) rf_builder->ObserveNull();
      return Status::kSuccess;
    }
    const uint64_t span_minus_1 =
        static_cast<uint64_t>(max_k) - static_cast<uint64_t>(min_k);
    const size_t op_budget = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
    size_t eff_used = already_used_bytes;
    if (ctx != nullptr && op_budget > 0 && !ctx->grant.Unlimited()) {
      const size_t granted = ctx->grant.GrantedBytes();
      const size_t gused = ctx->grant.UsedBytes();
      const size_t gused_other =
          gused > prepaid_index_bytes ? (gused - prepaid_index_bytes) : 0;
      const size_t grant_avail =
          granted > gused_other ? (granted - gused_other) : 0;
      if (grant_avail < op_budget && op_budget - grant_avail > eff_used) {
        eff_used = op_budget - grant_avail;
      }
    }
    const uint64_t bitset_cap = DirectBitsetSpanCap(op_budget, eff_used);
    const uint64_t array_cap = DirectArraySpanCap(op_budget, eff_used);
    const size_t ht_slots = JoinSlotCount(n);
    const size_t ht_slot_bytes =
        (ht_slots == SIZE_MAX || ht_slots > SIZE_MAX / sizeof(FlatAoS16Slot))
            ? SIZE_MAX
            : (ht_slots * sizeof(FlatAoS16Slot));
    const uint64_t max_bitset_words_from_ht = ht_slot_bytes / sizeof(uint64_t);
    const size_t max_array_slots_from_ht = ht_slot_bytes / sizeof(uint32_t);
    const uint64_t span_u64 =
        span_minus_1 == UINT64_MAX ? UINT64_MAX : (span_minus_1 + 1);
    const uint64_t bitset_words =
        span_minus_1 < UINT64_MAX - 64U ? (span_u64 + 63U) / 64U : UINT64_MAX;
    const bool can_bitset =
        existence_only && span_minus_1 < bitset_cap &&
        non_null_count <= UINT64_MAX / 16 &&
        span_u64 <= std::max<uint64_t>(non_null_count * 16, 1024) &&
        bitset_words <= max_bitset_words_from_ht;
    // Above kMaxDirectArraySpan (4 MiB of uint32_t heads), direct_heads_
    // spills out of L2/small L3; require >= 50% density (span <= 2 * rows) so
    // moderately sparse non-unique spans stay on FlatAoS16 instead of paying
    // large memset and aborted-CAS refill overhead, while dense primary-key
    // spans keep DirectArray.
    const uint64_t array_density_mult =
        span_u64 > kMaxDirectArraySpan ? uint64_t{2} : uint64_t{4};
    const bool can_array =
        !can_bitset && span_minus_1 < array_cap &&
        non_null_count <= UINT64_MAX / array_density_mult &&
        span_u64 <=
            std::max<uint64_t>(non_null_count * array_density_mult, 256) &&
        span_u64 <= max_array_slots_from_ht;
    if (can_bitset || can_array) {
      mode_ = KeyMode::kInt64;
      mask_ = 0;
      occupied_slots_ = 0;
      unique_keys_ = true;
      direct_min_ = min_k;
      direct_span_minus_1_ = span_minus_1;
      first_valid_row_ = first_row;
      singleton_key_ = 0;
      singleton_entry_ = kNil;
      FreeContainer(arena_);
      FreeContainer(entries_);
      FreeContainer(int_slots_);
      FreeContainer(slots_);
      FreeContainer(byte_ctrl_);
      FreeContainer(slot_byte_keys_);
      FreeContainer(direct_heads_);
      FreeContainer(direct_bits_);
      const size_t span = static_cast<size_t>(span_minus_1 + 1);
      if (can_bitset) {
        direct_mode_ = DirectMode::kBitset;
        const size_t words = (span + 63U) / 64U;
        RETURN_IF_FAIL(
            RunAllocSafe([&] { direct_bits_.assign(words, uint64_t{0}); }));
        if (direct_workers > 1) {
          struct alignas(64) BitPart {
            size_t occupied{0};
            Status status{Status::kSuccess};
          };
          std::vector<BitPart> parts(direct_workers);
          const size_t stride =
              (n / direct_workers) + (n % direct_workers != 0);
          RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
            BitPart& p = parts[w];
            const size_t begin = w * stride;
            const size_t end = std::min(n, begin + stride);
            for (size_t r = begin; r < end; ++r) {
              if (const Status st = PollCancel(ctx, r); !st.ok()) {
                p.status = st;
                return;
              }
              auto key = key_at(r);
              if (!key) continue;
              const uint64_t off =
                  static_cast<uint64_t>(*key) - static_cast<uint64_t>(min_k);
              const uint64_t bit = uint64_t{1} << (off & 63U);
              std::atomic_ref<uint64_t> word(
                  direct_bits_[static_cast<size_t>(off >> 6)]);
              if ((word.load(std::memory_order_relaxed) & bit) != 0) {
                continue;
              }
              if ((word.fetch_or(bit, std::memory_order_relaxed) & bit) == 0) {
                ++p.occupied;
              }
            }
          }));
          for (const BitPart& p : parts) {
            RETURN_IF_FAIL(p.status);
            occupied_slots_ += p.occupied;
          }
        } else {
          for (size_t r = 0; r < n; ++r) {
            RETURN_IF_FAIL(PollCancel(ctx, r));
            auto key = key_at(r);
            if (!key) continue;
            const uint64_t off =
                static_cast<uint64_t>(*key) - static_cast<uint64_t>(min_k);
            const uint64_t bit = uint64_t{1} << (off & 63U);
            uint64_t& word = direct_bits_[static_cast<size_t>(off >> 6)];
            if ((word & bit) == 0) {
              word |= bit;
              ++occupied_slots_;
            }
          }
        }
        if (rf_builder != nullptr) {
          if (saw_null) rf_builder->ObserveNull();
          rf_builder->Reserve(occupied_slots_);
          std::array<int64_t, 4096> rf_buf;
          size_t rf_n = 0;
          for (size_t wi = 0; wi < words; ++wi) {
            RETURN_IF_FAIL(PollCancel(ctx, wi, 1023U));
            uint64_t w = direct_bits_[wi];
            while (w != 0) {
              const uint64_t off = (static_cast<uint64_t>(wi) << 6) +
                                   static_cast<uint64_t>(std::countr_zero(w));
              rf_buf[rf_n++] =
                  static_cast<int64_t>(static_cast<uint64_t>(min_k) + off);
              if (rf_n == rf_buf.size()) {
                RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
                  rf_builder->Observe(
                      std::span<const int64_t>(rf_buf.data(), rf_n));
                  return Status::kSuccess;
                }));
                rf_n = 0;
              }
              w &= w - 1;
            }
          }
          if (rf_n > 0) {
            RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
              rf_builder->Observe(
                  std::span<const int64_t>(rf_buf.data(), rf_n));
              return Status::kSuccess;
            }));
          }
        }
      } else {
        direct_mode_ = DirectMode::kArray;
        RETURN_IF_FAIL(RunAllocSafeWithRollback(
            [&] { direct_heads_.ResizeForOverwrite(span); },
            [&]() noexcept { FreeContainer(direct_heads_); },
            "direct hash heads allocation failed"));
        if (const Status fill_st = FillRangeParallel(
                direct_heads_.data(), span, kDirectNil, direct_workers, ctx);
            !fill_st.ok()) {
          FreeContainer(direct_heads_);
          return fill_st;
        }
        if (direct_workers > 1) {
          struct alignas(64) ArrPart {
            size_t occupied{0};
            bool saw_dup{false};
            Status status{Status::kSuccess};
          };
          const size_t stride =
              (n / direct_workers) + (n % direct_workers != 0);
          std::vector<ArrPart> parts(direct_workers);
          if (existence_only) {
            RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
              ArrPart& p = parts[w];
              const size_t begin = w * stride;
              const size_t end = std::min(n, begin + stride);
              for (size_t r = begin; r < end; ++r) {
                if (const Status st = PollCancel(ctx, r); !st.ok()) {
                  p.status = st;
                  return;
                }
                auto key = key_at(r);
                if (!key) continue;
                const auto off = static_cast<size_t>(
                    static_cast<uint64_t>(*key) - static_cast<uint64_t>(min_k));
                std::atomic_ref<uint32_t> head(direct_heads_[off]);
                if (head.load(std::memory_order_relaxed) != kDirectNil) {
                  continue;
                }
                if (head.exchange(static_cast<uint32_t>(r),
                                  std::memory_order_relaxed) == kDirectNil) {
                  ++p.occupied;
                }
              }
            }));
            for (const ArrPart& p : parts) {
              RETURN_IF_FAIL(p.status);
              occupied_slots_ += p.occupied;
            }
          } else {
            // By pigeonhole principle, duplicates are guaranteed whenever
            // non_null_count > span; skip the optimistic CAS pass and head
            // reset.
            bool any_dup = non_null_count > span;
            const bool ran_cas_pass = !any_dup;
            if (ran_cas_pass) {
              RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
                ArrPart& p = parts[w];
                const size_t begin = w * stride;
                const size_t end = std::min(n, begin + stride);
                for (size_t r = begin; r < end; ++r) {
                  if (const Status st = PollCancel(ctx, r); !st.ok()) {
                    p.status = st;
                    return;
                  }
                  int64_t k = 0;
                  if (flat_keys != nullptr) {
                    k = flat_keys[r];
                  } else {
                    auto key = key_at(r);
                    if (!key) continue;
                    k = *key;
                  }
                  const auto off = static_cast<size_t>(
                      static_cast<uint64_t>(k) - static_cast<uint64_t>(min_k));
                  std::atomic_ref<uint32_t> head(direct_heads_[off]);
                  uint32_t expected = kDirectNil;
                  if (head.compare_exchange_strong(expected,
                                                   static_cast<uint32_t>(r),
                                                   std::memory_order_relaxed)) {
                    ++p.occupied;
                  } else {
                    p.saw_dup = true;
                    return;
                  }
                }
              }));
              for (const ArrPart& p : parts) {
                RETURN_IF_FAIL(p.status);
                any_dup |= p.saw_dup;
                occupied_slots_ += p.occupied;
              }
            }
            if (any_dup) {
              unique_keys_ = false;
              occupied_slots_ = 0;
              if (ran_cas_pass) {
                if (span >= 65536) {
                  const size_t hstride =
                      (span / direct_workers) + (span % direct_workers != 0);
                  RETURN_IF_FAIL(
                      RunParallelTasks(direct_workers, [&](size_t w) {
                        const size_t lo = w * hstride;
                        const size_t hi = std::min(span, lo + hstride);
                        if (lo < hi) {
                          std::fill_n(direct_heads_.data() + lo, hi - lo,
                                      kDirectNil);
                        }
                      }));
                } else {
                  std::fill_n(direct_heads_.data(), direct_heads_.size(),
                              kDirectNil);
                }
              }
              RETURN_IF_FAIL(
                  RunAllocSafe([&] { entries_.ResizeForOverwrite(n); }));
              // Partition [0, span) into disjoint cache-line-aligned (16 x u32)
              // ranges so each worker links direct_heads_ with plain writes and
              // zero atomic exchange contention on hot duplicate keys.
              constexpr size_t kMaxDirParts = 64;
              constexpr size_t kLineElems = 16;
              struct DirWriter {
                std::array<size_t, kMaxDirParts> cursor{}, end{};
                Status status{Status::kSuccess};
              };
              const size_t dir_bytes = direct_workers * sizeof(DirWriter);
              if (ctx == nullptr || ctx->grant.TryConsume(dir_bytes)) {
                ScopeExit release_dir([&] {
                  if (ctx != nullptr) ctx->grant.ReleaseConsumed(dir_bytes);
                });
                const size_t part_span = std::max<size_t>(
                    kLineElems,
                    std::bit_ceil((span + kMaxDirParts - 1U) / kMaxDirParts));
                const unsigned pshift =
                    static_cast<unsigned>(std::countr_zero(part_span));
                const size_t nparts = (span + part_span - 1U) >> pshift;
                std::vector<DirWriter> dwriters;
                RETURN_IF_FAIL(
                    RunAllocSafe([&] { dwriters.resize(direct_workers); }));
                const int64_t dir_deadline_ns =
                    Transaction::ThreadStatementDeadlineNs();
                RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
                  Transaction::ScopedThreadStatementDeadline guard(
                      dir_deadline_ns);
                  DirWriter& dw = dwriters[w];
                  const size_t begin = w * stride;
                  const size_t end = std::min(n, begin + stride);
                  for (size_t r = begin; r < end; ++r) {
                    if (const Status st = PollCancel(ctx, r); !st.ok()) {
                      dw.status = st;
                      return;
                    }
                    int64_t k = 0;
                    if (flat_keys != nullptr) {
                      k = flat_keys[r];
                    } else {
                      auto key = key_at(r);
                      if (!key) {
                        entries_[r].next = kNil;
                        continue;
                      }
                      k = *key;
                    }
                    const auto off =
                        static_cast<size_t>(static_cast<uint64_t>(k) -
                                            static_cast<uint64_t>(min_k));
                    const size_t p = off >> pshift;
                    entries_[r].next = p;
                    ++dw.end[p];
                  }
                }));
                for (const DirWriter& dw : dwriters) {
                  RETURN_IF_FAIL(dw.status);
                }
                std::array<size_t, kMaxDirParts + 1> pbase{};
                for (size_t p = 0; p < nparts; ++p) {
                  size_t end = pbase[p];
                  for (DirWriter& dw : dwriters) {
                    dw.cursor[p] = end;
                    end += dw.end[p];
                  }
                  pbase[p + 1] = end;
                }
                RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
                  Transaction::ScopedThreadStatementDeadline guard(
                      dir_deadline_ns);
                  DirWriter& dw = dwriters[w];
                  const size_t begin = w * stride;
                  const size_t end = std::min(n, begin + stride);
                  for (size_t r = begin; r < end; ++r) {
                    if (const Status st = PollCancel(ctx, r); !st.ok()) {
                      dw.status = st;
                      return;
                    }
                    const size_t p = entries_[r].next;
                    if (p == kNil) continue;
                    entries_[dw.cursor[p]++].row = r;
                  }
                }));
                for (const DirWriter& dw : dwriters) {
                  RETURN_IF_FAIL(dw.status);
                }
                std::array<size_t, kMaxDirParts> part_occ{};
                std::atomic<size_t> next_p{0};
                RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
                  Transaction::ScopedThreadStatementDeadline guard(
                      dir_deadline_ns);
                  DirWriter& dw = dwriters[w];
                  for (;;) {
                    const size_t p =
                        next_p.fetch_add(1, std::memory_order_relaxed);
                    if (p >= nparts) return;
                    size_t occ = 0;
                    for (size_t i = pbase[p]; i < pbase[p + 1]; ++i) {
                      if (const Status st = PollCancel(ctx, i); !st.ok()) {
                        dw.status = st;
                        return;
                      }
                      const size_t r = entries_[i].row;
                      const int64_t k =
                          flat_keys != nullptr ? flat_keys[r] : *key_at(r);
                      const auto off =
                          static_cast<size_t>(static_cast<uint64_t>(k) -
                                              static_cast<uint64_t>(min_k));
                      const uint32_t prev = direct_heads_[off];
                      if (prev == kDirectNil) {
                        ++occ;
                        entries_[i].next = kNil;
                      } else {
                        entries_[i].next = static_cast<size_t>(prev);
                      }
                      direct_heads_[off] = static_cast<uint32_t>(i);
                    }
                    part_occ[p] = occ;
                  }
                }));
                for (const DirWriter& dw : dwriters) {
                  RETURN_IF_FAIL(dw.status);
                }
                for (size_t p = 0; p < nparts; ++p) {
                  occupied_slots_ += part_occ[p];
                }
              } else {
                for (ArrPart& p : parts) {
                  p = ArrPart{};
                }
                RETURN_IF_FAIL(RunParallelTasks(direct_workers, [&](size_t w) {
                  ArrPart& p = parts[w];
                  const size_t begin = w * stride;
                  const size_t end = std::min(n, begin + stride);
                  for (size_t r = begin; r < end; ++r) {
                    if (const Status st = PollCancel(ctx, r); !st.ok()) {
                      p.status = st;
                      return;
                    }
                    auto key = key_at(r);
                    if (!key) continue;
                    const auto off =
                        static_cast<size_t>(static_cast<uint64_t>(*key) -
                                            static_cast<uint64_t>(min_k));
                    std::atomic_ref<uint32_t> head(direct_heads_[off]);
                    const uint32_t prev = head.exchange(
                        static_cast<uint32_t>(r), std::memory_order_relaxed);
                    if (prev == kDirectNil) {
                      ++p.occupied;
                      entries_[r] = Entry{.row = r, .next = kNil};
                    } else {
                      entries_[r] =
                          Entry{.row = r, .next = static_cast<size_t>(prev)};
                    }
                  }
                }));
                for (const ArrPart& p : parts) {
                  RETURN_IF_FAIL(p.status);
                  occupied_slots_ += p.occupied;
                }
              }
            }
          }
        } else {
          for (size_t step = 0; step < n; ++step) {
            RETURN_IF_FAIL(PollCancel(ctx, step));
            const size_t r = reverse_insert ? (n - 1 - step) : step;
            auto key = key_at(r);
            if (!key) continue;
            const auto off = static_cast<size_t>(static_cast<uint64_t>(*key) -
                                                 static_cast<uint64_t>(min_k));
            const uint32_t prev = direct_heads_[off];
            if (prev == kDirectNil) {
              ++occupied_slots_;
              if (!unique_keys_) {
                entries_[r] = Entry{.row = r, .next = kNil};
              }
            } else if (existence_only) {
              continue;
            } else {
              if (unique_keys_) {
                unique_keys_ = false;
                RETURN_IF_FAIL(
                    RunAllocSafe([&] { entries_.ResizeForOverwrite(n); }));
                for (size_t i = 0; i < n; ++i) {
                  entries_[i] = Entry{.row = i, .next = kNil};
                }
              }
              entries_[r] = Entry{.row = r, .next = static_cast<size_t>(prev)};
            }
            direct_heads_[off] = static_cast<uint32_t>(r);
          }
        }
        if (rf_builder != nullptr) {
          if (saw_null) rf_builder->ObserveNull();
          rf_builder->Reserve(occupied_slots_);
          std::array<int64_t, 4096> rf_buf;
          size_t rf_n = 0;
          for (size_t off = 0; off < span; ++off) {
            RETURN_IF_FAIL(PollCancel(ctx, off, 4095U));
            if (direct_heads_[off] != kDirectNil) {
              rf_buf[rf_n++] = static_cast<int64_t>(
                  static_cast<uint64_t>(min_k) + static_cast<uint64_t>(off));
              if (rf_n == rf_buf.size()) {
                rf_builder->Observe(
                    std::span<const int64_t>(rf_buf.data(), rf_n));
                rf_n = 0;
              }
            }
          }
          if (rf_n > 0) {
            rf_builder->Observe(std::span<const int64_t>(rf_buf.data(), rf_n));
          }
        }
      }
      if (occupied_slots_ == 1 && unique_keys_) {
        singleton_key_ = min_k;
        singleton_entry_ = static_cast<size_t>(first_row);
      }
      if (saw_null && has_null_out != nullptr) *has_null_out = true;
      if (distinct_out != nullptr) *distinct_out = occupied_slots_;
      if (ctx != nullptr && existence_only &&
          non_null_count > occupied_slots_) {
        ctx->r14_dedup_dropped_rows.fetch_add(non_null_count - occupied_slots_,
                                              std::memory_order_relaxed);
      }
      return Status::kSuccess;
    }
  }
  RETURN_IF_FAIL(InitInt64(n, dop, ctx));
  const size_t cap = int_slots_.size();
  // K12 Swiss16 Pareto-dominance path: for large sparse existence-only
  // (Semi/Anti/Mark) INT64 tables exceeding L2 where DirectBitset/DirectArray
  // did not fit, 1B/slot control tags let `<16 x i8>` SIMD reject misses
  // without faulting the 16x-larger `int_slots_` cache lines.
  if (existence_only && cap >= 4096U) {
    if (RunAllocSafe([&] {
          byte_ctrl_.assign(cap, SwissGroup16::kEmpty);
        }).ok()) {
      swiss16_int64_ = true;
      constexpr size_t kGroupMask = ~(SwissGroup16::kWidth - 1U);
      size_t swiss_non_null = 0;
      for (size_t r = 0; r < n; ++r) {
        RETURN_IF_FAIL(PollCancel(ctx, r));
        auto key = key_at(r);
        if (!key) {
          if (has_null_out != nullptr) *has_null_out = true;
          if (rf_builder != nullptr) rf_builder->ObserveNull();
          continue;
        }
        ++swiss_non_null;
        const int64_t k = *key;
        const uint64_t h = HashInt64(k);
        const uint8_t tag = HashSpec::Tag7(h);
        const size_t start = HashSpec::Bucket(h, mask_) & kGroupMask;
        size_t group = start;
        bool exists = false;
        size_t dst = SIZE_MAX;
        for (;;) {
          uint16_t hits = SwissGroup16::MatchTag(&byte_ctrl_[group], tag);
          while (hits != 0U) {
            const size_t idx =
                group + static_cast<size_t>(std::countr_zero(hits));
            if (int_slots_[idx].key == k) {
              exists = true;
              break;
            }
            hits &= static_cast<uint16_t>(hits - 1U);
          }
          if (exists) break;
          const uint16_t emp = SwissGroup16::MatchEmpty(&byte_ctrl_[group]);
          if (emp != 0U) {
            dst = group + static_cast<size_t>(std::countr_zero(emp));
            break;
          }
          group = (group + SwissGroup16::kWidth) & mask_;
          if (group == start) break;
        }
        if (exists || dst == SIZE_MAX) continue;
        const size_t entry = entries_.size();
        entries_.push_back(Entry{.row = r, .next = kNil});
        int_slots_[dst] = {.key = k, .head = static_cast<uint64_t>(entry)};
        byte_ctrl_[dst] = tag;
        ++occupied_slots_;
        if (occupied_slots_ == 1) {
          singleton_key_ = k;
          singleton_entry_ = entry;
        }
        if (rf_builder != nullptr) rf_builder->Observe(k);
      }
      if (distinct_out != nullptr) *distinct_out = occupied_slots_;
      if (ctx != nullptr && swiss_non_null > occupied_slots_) {
        ctx->r14_dedup_dropped_rows.fetch_add(swiss_non_null - occupied_slots_,
                                              std::memory_order_relaxed);
      }
      return Status::kSuccess;
    }
  }
  constexpr size_t kParts = 64;
  struct Range {
    size_t cursor{}, end{};
  };
  struct Writer {
    std::array<Range, kParts> ranges{};
    Status status{Status::kSuccess};
  };
  const size_t workers = std::min(dop, kParts);
  const size_t bytes = workers * sizeof(Writer);
  if (cap < kParts * 16 || workers <= 1 ||
      (ctx && !ctx->grant.TryConsume(bytes))) {
    if (flat_keys != nullptr && n > 0 && n * 10 < cap * 7) {
      // F2: 1T compiled `ht.insert_build` over flat non-null INT64 keys
      // (preserving `reverse_insert` chain order via entry row assignment).
      RETURN_IF_FAIL(RunAllocSafe([&] { entries_.ResizeForOverwrite(n); }));
      for (size_t step = 0; step < n; ++step) {
        entries_[step] =
            Entry{.row = reverse_insert ? (n - 1U - step) : step, .next = kNil};
      }
      size_t occ = 0;
      bool dup = false;
      size_t deferred = kNil;
      const auto build_jit =
          JitHtProbeStage::Acquire(JitHtProbeStage::Kernel::kInsertBuildFlat16,
                                   /*allow_async_compile=*/n >= 4096U);
      constexpr size_t kBuildChunk = 8192;
      for (size_t off = 0; off < n; off += kBuildChunk) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
        const size_t chunk_end = std::min(n, off + kBuildChunk);
        size_t chunk_occ = 0;
        bool chunk_dup = false;
        size_t chunk_def = kNil;
        if (build_jit) {
          build_jit->InsertBuildFlatAoS16(
              int_slots_.data(), mask_, entries_.data(), flat_keys, off,
              chunk_end, /*limit=*/0, existence_only, &chunk_occ, &chunk_dup,
              &chunk_def);
        } else {
          InsertBuildFlatAoS16TierC0(int_slots_.data(), mask_, entries_.data(),
                                     flat_keys, off, chunk_end, /*limit=*/0,
                                     existence_only, &chunk_occ, &chunk_dup,
                                     &chunk_def);
        }
        occ += chunk_occ;
        dup |= chunk_dup;
        if (chunk_def != kNil) deferred = chunk_def;
      }
      if (deferred != kNil) return StatusCode::kCorrupt;
      occupied_slots_ = occ;
      if (dup && !existence_only) unique_keys_ = false;
      if (occupied_slots_ == 1 && unique_keys_) {
        singleton_key_ = flat_keys[entries_[0].row];
        singleton_entry_ = 0;
      }
      if (distinct_out != nullptr) *distinct_out = occupied_slots_;
      if (ctx != nullptr && existence_only && n > occupied_slots_) {
        ctx->r14_dedup_dropped_rows.fetch_add(n - occupied_slots_,
                                              std::memory_order_relaxed);
      }
      RETURN_IF_FAIL(ObserveFlatAoS16Keys(ctx, int_slots_.data(), cap,
                                          occupied_slots_, flat_keys, n,
                                          /*all_non_null=*/true, rf_builder));
      return Status::kSuccess;
    }
    size_t serial_dropped = 0;
    for (size_t step = 0; step < n; ++step) {
      RETURN_IF_FAIL(PollCancel(ctx, step));
      const size_t r = reverse_insert ? (n - 1 - step) : step;
      auto key = key_at(r);
      if (!key) {
        if (has_null_out != nullptr) *has_null_out = true;
        if (rf_builder != nullptr) {
          rf_builder->ObserveNull();
        }
        continue;
      }
      const int64_t k = *key;
      const uint64_t h = HashInt64(k);
      if (existence_only && Find(h, k, {}) != kNil) {
        ++serial_dropped;
        continue;
      }
      Insert(h, k, {}, r);
      if (rf_builder != nullptr) {
        rf_builder->Observe(k);
      }
    }
    if (ctx != nullptr && serial_dropped > 0U) {
      ctx->r14_dedup_dropped_rows.fetch_add(serial_dropped,
                                            std::memory_order_relaxed);
    }
    if (distinct_out != nullptr) *distinct_out = occupied_slots_;
    return Status::kSuccess;
  }
  ScopeExit release([&] {
    if (ctx) ctx->grant.ReleaseConsumed(bytes);
  });
  std::vector<Writer> writers;
  RETURN_IF_FAIL(RunAllocSafe([&] { writers.resize(workers); }));
  auto phase = [&](auto task) -> Status {
    RETURN_IF_FAIL(RunParallelTasks(
        workers, [&](size_t w) { writers[w].status = task(w); }));
    for (const auto& writer : writers) RETURN_IF_FAIL(writer.status);
    return Status::kSuccess;
  };

  // Count in input order. Until linking, next is the source row's
  // destination and row is the exclusive scatter target. Both are already
  // charged to the index and have disjoint scalar storage.
  RETURN_IF_FAIL(RunAllocSafe([&] { entries_.ResizeForOverwrite(n); }));
  const size_t part_size = cap / kParts;
  const auto shift = static_cast<unsigned>(std::countr_zero(part_size));
  const size_t stride = n / workers + (n % workers != 0);
  RETURN_IF_FAIL(phase([&](size_t w) -> Status {
    auto& ranges = writers[w].ranges;
    const auto end = std::min(n, (w + 1) * stride);
    if (flat_keys != nullptr) {
      for (size_t r = w * stride; r < end; ++r) {
        RETURN_IF_FAIL(PollCancel(ctx, r));
        const auto p =
            HashSpec::Bucket(HashInt64(flat_keys[r]), mask_) >> shift;
        entries_[r].next = p;
        ++ranges[p].end;
      }
      return Status::kSuccess;
    }
    for (size_t r = w * stride; r < end; ++r) {
      RETURN_IF_FAIL(PollCancel(ctx, r));
      auto key = key_at(r);
      if (!key) {
        entries_[r].next = kNil;
        continue;
      }
      const auto p = HashSpec::Bucket(HashInt64(*key), mask_) >> shift;
      entries_[r].next = p;
      ++ranges[p].end;
    }
    return Status::kSuccess;
  }));
  std::array<size_t, kParts + 1> base{};
  for (size_t p = 0; p < kParts; ++p) {
    auto end = base[p];
    for (auto& writer : writers) {
      auto& range = writer.ranges[p];
      if (range.end > n - end) return StatusCode::kCorrupt;
      range.cursor = end;
      end += range.end;
      range.end = end;
    }
    base[p + 1] = end;
  }
  RETURN_IF_FAIL(phase([&](size_t w) -> Status {
    auto& ranges = writers[w].ranges;
    const auto end = std::min(n, (w + 1) * stride);
    for (size_t r = w * stride; r < end; ++r) {
      RETURN_IF_FAIL(PollCancel(ctx, r));
      const size_t p = entries_[r].next;
      if (p == kNil) continue;
      auto& range = ranges[p];
      if (range.cursor >= range.end) return StatusCode::kCorrupt;
      entries_[range.cursor++].row = r;
    }
    for (const auto& range : ranges)
      if (range.cursor != range.end) return StatusCode::kCorrupt;
    return Status::kSuccess;
  }));

  // Owners mutate only their entry interval and slot range. An unlinked
  // entry can carry its own deferred-list link until the owner barrier.
  struct Owner {
    size_t occupied{}, deferred{kNil};
    bool duplicate{};
  };
  std::array<Owner, kParts> owners{};
  auto link = [&](size_t i, size_t p, size_t limit) {
    const auto row = entries_[i].row;
    const auto key = key_at(row);
    if (!key) return LowProbe::InsertResult::kOverflow;
    const auto hash = HashInt64(*key);
    if ((HashSpec::Bucket(hash, mask_) >> shift) != p)
      return LowProbe::InsertResult::kOverflow;
    return LinkInt64Inline(int_slots_.data(), mask_, entries_.data(), i, row,
                           hash, *key, limit, existence_only);
  };
  // F2: compiled `ht.insert_build` over flat non-null INT64 keys with L7
  // write-intent prefetch; Tier C0 `InsertBuildFlatAoS16TierC0` serves
  // LLVM-OFF and async tier-up.
  const std::optional<JitHtProbeStage> build_jit =
      flat_keys != nullptr ? JitHtProbeStage::Acquire(
                                 JitHtProbeStage::Kernel::kInsertBuildFlat16,
                                 /*allow_async_compile=*/n >= 4096U)
                           : std::nullopt;
  std::atomic<size_t> next_p{0};
  RETURN_IF_FAIL(phase([&](size_t) -> Status {
    for (;;) {
      const size_t p = next_p.fetch_add(1, std::memory_order_relaxed);
      if (p >= kParts) return Status::kSuccess;
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      auto& owner = owners[p];
      if (flat_keys != nullptr) {
        if (build_jit) {
          build_jit->InsertBuildFlatAoS16(
              int_slots_.data(), mask_, entries_.data(), flat_keys, base[p],
              base[p + 1], (p + 1) * part_size, existence_only, &owner.occupied,
              &owner.duplicate, &owner.deferred);
        } else {
          InsertBuildFlatAoS16TierC0(
              int_slots_.data(), mask_, entries_.data(), flat_keys, base[p],
              base[p + 1], (p + 1) * part_size, existence_only, &owner.occupied,
              &owner.duplicate, &owner.deferred);
        }
        continue;
      }
      auto* tail = &owner.deferred;
      for (size_t i = base[p]; i < base[p + 1]; ++i) {
        RETURN_IF_FAIL(PollCancel(ctx, i));
        const auto result = link(i, p, (p + 1) * part_size);
        if (result == LowProbe::InsertResult::kNew) {
          ++owner.occupied;
        } else if (result == LowProbe::InsertResult::kExisting) {
          if (!existence_only) owner.duplicate = true;
        } else if (result == LowProbe::InsertResult::kOverflow) {
          *tail = i;
          tail = &entries_[i].next;
        }
      }
      *tail = kNil;
    }
  }));
  for (size_t p = 0; p < kParts; ++p) {
    occupied_slots_ += owners[p].occupied;
    if (owners[p].duplicate) unique_keys_ = false;
    size_t visits = 0;
    for (size_t i = owners[p].deferred; i != kNil;) {
      RETURN_IF_FAIL(PollCancel(ctx, visits++));
      const auto next = entries_[i].next;
      const auto result = link(i, p, 0);
      if (result == LowProbe::InsertResult::kOverflow)
        return StatusCode::kCorrupt;
      if (result == LowProbe::InsertResult::kNew) {
        ++occupied_slots_;
      } else if (!existence_only) {
        unique_keys_ = false;
      }
      i = next;
    }
  }
  if (occupied_slots_ == 1 && unique_keys_) {
    for (size_t s = 0; s < cap; ++s) {
      if (int_slots_[s].head != FlatAoS16Slot::kEmpty) {
        singleton_key_ = int_slots_[s].key;
        singleton_entry_ = static_cast<size_t>(int_slots_[s].head);
        break;
      }
    }
  }
  if (base.back() != n && has_null_out != nullptr) *has_null_out = true;
  if (distinct_out != nullptr) *distinct_out = occupied_slots_;
  if (ctx != nullptr && existence_only && base.back() > occupied_slots_) {
    ctx->r14_dedup_dropped_rows.fetch_add(base.back() - occupied_slots_,
                                          std::memory_order_relaxed);
  }
  return ObserveFlatAoS16Keys(ctx, int_slots_.data(), cap, occupied_slots_,
                              flat_keys, n, base.back() == n, rf_builder);
}

size_t PipelineJoinHashIndex::Find(uint64_t hash, int64_t int_key,
                                   std::string_view byte_key) const {
  if (direct_mode_ == DirectMode::kArray) {
    const uint32_t h = ViewDirectInt64().LookupHead(int_key);
    return h == kDirectNil ? kNil : static_cast<size_t>(h);
  }
  if (direct_mode_ == DirectMode::kBitset) {
    return ViewDirectInt64().ContainsBit(int_key)
               ? static_cast<size_t>(first_valid_row_)
               : kNil;
  }
  if (mode_ == KeyMode::kInt64) {
    if (swiss16_int64_) {
      return ProbeSwiss16OneTierC0(byte_ctrl_.data(), int_slots_.data(), mask_,
                                   hash, int_key);
    }
    return ProbeFlatAoS16One(int_slots_.data(), mask_, hash, int_key);
  }
  return slots_[Bucket(hash, byte_key)];
}
size_t PipelineJoinHashIndex::Bucket(uint64_t hash,
                                     std::string_view byte_key) const {
  // JoinSlotCount is always a power of two >= SwissGroup16::kWidth (16), so
  // aligned group probing needs no mirrored tail bytes.
  constexpr size_t kGroupMask = ~(SwissGroup16::kWidth - 1U);
  const uint8_t tag = HashSpec::Tag7(hash);
  const size_t start = HashSpec::Bucket(hash, mask_) & kGroupMask;
  size_t group = start;
  for (;;) {
    uint16_t hits = SwissGroup16::MatchTag(&byte_ctrl_[group], tag);
    while (hits != 0) {
      const size_t idx = group + static_cast<size_t>(std::countr_zero(hits));
      if (SlotKeyEquals(idx, byte_key)) return idx;
      hits &= static_cast<uint16_t>(hits - 1U);
    }
    const uint16_t empty = SwissGroup16::MatchEmpty(&byte_ctrl_[group]);
    if (empty != 0) {
      return group + static_cast<size_t>(std::countr_zero(empty));
    }
    group = (group + SwissGroup16::kWidth) & mask_;
    if (group == start) [[unlikely]] {
      return start;
    }
  }
}

size_t PipelineJoinHashIndex::ChainNext(size_t entry) const {
  if (direct_mode_ != DirectMode::kNone && unique_keys_) return kNil;
  return entries_[entry].next;
}

size_t PipelineJoinHashIndex::RowIndex(size_t entry) const {
  if (direct_mode_ != DirectMode::kNone && unique_keys_) return entry;
  return entries_[entry].row;
}

PipelineJoinHashIndex::Int64Slots PipelineJoinHashIndex::ViewInt64Slots()
    const {
  return {.slots = int_slots_.data(),
          .mask = mask_,
          .ctrl = swiss16_int64_ ? byte_ctrl_.data() : nullptr};
}

PipelineJoinHashIndex::DirectInt64View PipelineJoinHashIndex::ViewDirectInt64()
    const noexcept {
  return {.mode = direct_mode_,
          .min_key = direct_min_,
          .span_minus_1 = direct_span_minus_1_,
          .heads = direct_heads_.data(),
          .bits = direct_bits_.data()};
}

std::optional<PipelineJoinHashIndex::SingletonInt64>
PipelineJoinHashIndex::ViewSingletonInt64() const noexcept {
  if (mode_ == KeyMode::kInt64 && occupied_slots_ == 1 && unique_keys_ &&
      singleton_entry_ != kNil) {
    return SingletonInt64{.key = singleton_key_, .entry = singleton_entry_};
  }
  return std::nullopt;
}

void PipelineJoinHashIndex::PrefetchInt64(uint64_t hash) const {
  if (direct_mode_ != DirectMode::kNone) return;
#if defined(__GNUC__) || defined(__clang__)
  __builtin_prefetch(&int_slots_[HashSpec::Bucket(hash, mask_)], 0, 1);
#else
  (void)hash;
#endif
}

void PipelineJoinHashIndex::Grow() {
  const size_t new_count = JoinSlotCount(occupied_slots_ + 1);
  const size_t new_mask = new_count - 1;
  if (mode_ == KeyMode::kInt64) {
    RawBuffer<FlatAoS16Slot> new_slots;
    new_slots.ResizeForOverwrite(new_count);
    std::fill_n(new_slots.data(), new_count, FlatAoS16Slot{});
    for (size_t old = 0; old <= mask_; ++old) {
      const FlatAoS16Slot& s = int_slots_[old];
      if (s.head == FlatAoS16Slot::kEmpty) continue;
      size_t idx = HashSpec::Bucket(HashInt64Key(s.key), new_mask);
      while (new_slots[idx].head != FlatAoS16Slot::kEmpty) {
        idx = (idx + 1) & new_mask;
      }
      new_slots[idx] = s;
    }
    int_slots_ = std::move(new_slots);
    mask_ = new_mask;
    return;
  }
  constexpr size_t kGroupMask = ~(SwissGroup16::kWidth - 1U);
  std::vector<size_t> new_slots(new_count, kNil);
  std::vector<uint8_t> new_ctrl(new_count, SwissGroup16::kEmpty);
  decltype(slot_byte_keys_) new_byte_keys(new_count);
  for (size_t old = 0; old <= mask_; ++old) {
    if (slots_[old] == kNil) continue;
    const uint64_t hash = HashBytesKey(
        std::string_view(arena_.data() + slot_byte_keys_[old].offset,
                         slot_byte_keys_[old].length));
    size_t group = HashSpec::Bucket(hash, new_mask) & kGroupMask;
    for (;;) {
      const uint16_t empty = SwissGroup16::MatchEmpty(&new_ctrl[group]);
      if (empty != 0) {
        const size_t idx = group + static_cast<size_t>(std::countr_zero(empty));
        new_ctrl[idx] = HashSpec::Tag7(hash);
        new_byte_keys[idx] = slot_byte_keys_[old];
        new_slots[idx] = slots_[old];
        break;
      }
      group = (group + SwissGroup16::kWidth) & new_mask;
    }
  }
  slots_ = std::move(new_slots);
  byte_ctrl_ = std::move(new_ctrl);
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
  grace_bloom = {};
  runtime_filter.reset();
  // swap releases capacity without allocating (shrink_to_fit may throw).
  build_tile.reset();
  tuple_index_ready = false;
  FreeContainer(build_tuple_ptrs);
  // `resident_grant_cache.reset()` below returns `tuple_table.charged_bytes`.
  tuple_table = {};
  FreeContainer(tuple_build_keys);
  FreeContainer(tuple_probe_keys);
  build_tuples.reset();
  ReleaseRows(build_rows, build_positions);
  FreeContainer(build_matched);
  FreeContainer(match_counts);
  dict_join_index.reset();
  composite_dict_index.reset();
  surrogate_dim.reset();
  hash_index = PipelineJoinHashIndex();
  hybrid_p0_resident = false;
  resident_grant_cache.reset();
  resident_guard.reset();
  ClearSemiDomain(*this);
}

OocHashJoinContext::SurrogateDimTable::~SurrogateDimTable() {
  dict.clear();
  FreeContainer(ids_u8);
  FreeContainer(ids_u16);
  FreeContainer(ids_u32);
  if (grant_cache.has_value()) {
    grant_cache->ReleaseAll();
    grant_cache.reset();
  }
}

uint32_t OocHashJoinContext::SurrogateDimTable::IdForBuildRow(
    size_t row_idx) const noexcept {
  switch (width) {
    case Width::kU8:
      return ids_u8[row_idx];
    case Width::kU16:
      return ids_u16[row_idx];
    case Width::kU32:
      return ids_u32[row_idx];
  }
  return 0;
}

namespace {

bool IsSurrogateScalarType(ValueType vt) noexcept {
  return vt != ValueType::kArray && vt != ValueType::kStruct;
}

Value CanonicalSurrogateCell(const Value& raw, Collation coll) {
  const Value collated =
      (coll == Collation::kCaseInsensitive && raw.type == ValueType::kVarChar &&
       !raw.IsNull() && !raw.IsJson())
          ? ApplyCollation(raw, Collation::kCaseInsensitive)
          : raw;
  return relational_detail::CanonicalDistinctValue(collated);
}

void MaybeBuildSurrogateDimTable(PipelineContext* ctx, OocHashJoinContext& jc) {
  jc.surrogate_dim.reset();
  if (jc.spilled || !jc.spec.surrogate_dim_spec.has_value()) {
    return;
  }
  const auto& sspec = *jc.spec.surrogate_dim_spec;
  const Schema& bschema = BuildSchema(jc.spec);
  if (sspec.build_cols.empty() || sspec.max_distinct == 0 ||
      sspec.l2_budget_bytes == 0 ||
      (!sspec.collations.empty() &&
       sspec.collations.size() != sspec.build_cols.size())) {
    return;
  }
  const size_t op_budget =
      ctx != nullptr ? ctx->OperatorBudgetBytes() : size_t{0};
  const size_t budget_cap = op_budget > 0
                                ? std::min(sspec.l2_budget_bytes, op_budget / 4)
                                : sspec.l2_budget_bytes;
  if (budget_cap == 0) {
    return;
  }
  try {
    std::vector<Collation> collations;
    collations.reserve(sspec.build_cols.size());
    for (size_t k = 0; k < sspec.build_cols.size(); ++k) {
      const slot_t col = sspec.build_cols[k];
      if (col >= bschema.ColumnCount()) {
        return;
      }
      const Column& cdef = bschema.GetColumn(col);
      if (!IsSurrogateScalarType(cdef.Type())) {
        return;
      }
      const Collation schema_coll = CollationOf(cdef.GetCollation());
      const Collation spec_coll =
          sspec.collations.empty() ? schema_coll : sspec.collations[k];
      if (spec_coll != schema_coll) {
        return;
      }
      collations.push_back(spec_coll);
    }
    const size_t bn = jc.BuildRowCount();
    const bool has_null_pad =
        sspec.allow_null_pad_slot || jc.spec.kind == JoinKind::kFullOuter ||
        (jc.spec.kind == JoinKind::kLeftOuter && !jc.spec.build_left) ||
        (jc.spec.kind == JoinKind::kRightOuter && jc.spec.build_left);

    auto table = std::make_shared<OocHashJoinContext::SurrogateDimTable>();
    table->has_null_pad = has_null_pad;
    if (ctx != nullptr) {
      table->grant_cache.emplace(
          &ctx->grant, ComputeOocGrantRefillBytes(budget_cap, size_t{4096}));
    }
    auto reserve = [&](size_t bytes) -> bool {
      if (bytes == 0) {
        return true;
      }
      if (WillAddExceed(table->charged_bytes, bytes, budget_cap)) {
        return false;
      }
      if (table->grant_cache.has_value() &&
          !table->grant_cache->Reserve(bytes)) {
        return false;
      }
      table->charged_bytes += bytes;
      return true;
    };
    auto release = [&](size_t bytes) noexcept {
      if (bytes == 0) {
        return;
      }
      const size_t drop = std::min(table->charged_bytes, bytes);
      table->charged_bytes -= drop;
      if (table->grant_cache.has_value()) {
        table->grant_cache->Release(drop);
      }
    };
    constexpr uint32_t kNullPadSentinel = std::numeric_limits<uint32_t>::max();
    std::vector<uint32_t> raw_ids;
    if (!reserve(bn * sizeof(uint32_t))) {
      return;
    }
    raw_ids.reserve(bn);
    relational_detail::GroupKeyMap key_to_id;
    size_t key_map_bytes = 0;

    bool aborted = false;
    auto process_row = [&](size_t /*r*/, const auto& get_cell) {
      if (aborted) {
        return;
      }
      std::vector<Value> raw_vals;
      std::vector<Value> canon_vals;
      raw_vals.reserve(sspec.build_cols.size());
      canon_vals.reserve(sspec.build_cols.size());
      bool all_null = true;
      for (size_t k = 0; k < sspec.build_cols.size(); ++k) {
        Value v = get_cell(sspec.build_cols[k]);
        if (v.type == ValueType::kArray || v.type == ValueType::kStruct ||
            v.IsJson()) {
          aborted = true;
          return;
        }
        if (v.type == ValueType::kVarChar && !v.IsNull() &&
            v.IsCaseInsensitive() &&
            collations[k] != Collation::kCaseInsensitive) {
          aborted = true;
          return;
        }
        if (!v.IsNull()) {
          all_null = false;
        }
        Value cv = CanonicalSurrogateCell(v, collations[k]);
        raw_vals.push_back(std::move(v));
        canon_vals.push_back(std::move(cv));
      }
      if (has_null_pad && all_null) {
        raw_ids.push_back(kNullPadSentinel);
        return;
      }
      Row canon_row(std::move(canon_vals));
      const auto it = key_to_id.find(canon_row);
      if (it != key_to_id.end()) {
        raw_ids.push_back(static_cast<uint32_t>(it->second));
        return;
      }
      const size_t next_id = table->dict.size();
      if (next_id >= sspec.max_distinct ||
          next_id >= std::numeric_limits<uint32_t>::max() - 1U) {
        aborted = true;
        return;
      }
      Row dict_row(std::move(raw_vals));
      const size_t dict_bytes = EstimateRowMemoryBytes(dict_row);
      const size_t map_bytes = EstimateRowMemoryBytes(canon_row) + 64;
      if (!reserve(dict_bytes + map_bytes)) {
        aborted = true;
        return;
      }
      key_map_bytes += map_bytes;
      key_to_id.emplace(std::move(canon_row), next_id);
      table->dict.push_back(std::move(dict_row));
      raw_ids.push_back(static_cast<uint32_t>(next_id));
    };

    if (!jc.build_rows.empty()) {
      for (size_t r = 0; r < jc.build_rows.size() && !aborted; ++r) {
        const Row& row = jc.build_rows[r];
        process_row(r, [&](slot_t col) {
          return col < row.Count() ? row[col] : Value();
        });
      }
    } else if (jc.build_tile.has_value() && !jc.build_tile->Empty()) {
      const TileView& tile = *jc.build_tile;
      for (uint32_t r = 0; r < tile.Size() && !aborted; ++r) {
        process_row(r, [&](slot_t col) { return tile.ValueAt(col, r); });
      }
    } else if (jc.build_tuples.has_value() && !jc.build_tuple_ptrs.empty()) {
      const size_t total = jc.build_tuple_ptrs.size();
      TileArena batch_arena = MakePipelineWireArena();
      TileView batch;
      for (size_t off = 0; off < total && !aborted; off += 1024) {
        const size_t take = std::min<size_t>(1024, total - off);
        ResetWireTile(ctx, batch_arena, batch);
        if (!jc.build_tuples
                 ->GatherRowsToTile(std::span<const uint8_t* const>(
                                        jc.build_tuple_ptrs.data() + off, take),
                                    batch_arena, &batch, std::nullopt,
                                    /*copy_strings=*/false)
                 .ok()) {
          aborted = true;
          break;
        }
        for (uint32_t r = 0; r < batch.Size() && !aborted; ++r) {
          process_row(off + r,
                      [&](slot_t col) { return batch.ValueAt(col, r); });
        }
      }
    } else if (bn > 0) {
      aborted = true;
    }
    if (aborted) {
      return;
    }

    // Free build-time dedup map immediately so only dict + packed IDs stay
    // live.
    relational_detail::GroupKeyMap{}.swap(key_to_id);
    release(key_map_bytes);

    table->distinct_count = table->dict.size();
    if (has_null_pad) {
      table->null_pad_id = static_cast<uint32_t>(table->distinct_count);
      std::vector<Value> nulls(sspec.build_cols.size());
      Row null_row(std::move(nulls));
      const size_t null_b = EstimateRowMemoryBytes(null_row) + 16;
      if (!reserve(null_b)) {
        return;
      }
      table->dict.push_back(std::move(null_row));
    }
    const size_t max_id =
        has_null_pad
            ? table->distinct_count
            : (table->distinct_count > 0 ? table->distinct_count - 1 : 0);
    const size_t raw_bytes = bn * sizeof(uint32_t);
    if (max_id <= std::numeric_limits<uint8_t>::max()) {
      const size_t packed_bytes = raw_ids.size() * sizeof(uint8_t);
      if (!reserve(packed_bytes)) {
        return;
      }
      table->width = OocHashJoinContext::SurrogateDimTable::Width::kU8;
      table->ids_u8.resize(raw_ids.size());
      for (size_t i = 0; i < raw_ids.size(); ++i) {
        const uint32_t id =
            raw_ids[i] == kNullPadSentinel ? table->null_pad_id : raw_ids[i];
        table->ids_u8[i] = static_cast<uint8_t>(id);
      }
      std::vector<uint32_t>().swap(raw_ids);
      release(raw_bytes);
    } else if (max_id <= std::numeric_limits<uint16_t>::max()) {
      const size_t packed_bytes = raw_ids.size() * sizeof(uint16_t);
      if (!reserve(packed_bytes)) {
        return;
      }
      table->width = OocHashJoinContext::SurrogateDimTable::Width::kU16;
      table->ids_u16.resize(raw_ids.size());
      for (size_t i = 0; i < raw_ids.size(); ++i) {
        const uint32_t id =
            raw_ids[i] == kNullPadSentinel ? table->null_pad_id : raw_ids[i];
        table->ids_u16[i] = static_cast<uint16_t>(id);
      }
      std::vector<uint32_t>().swap(raw_ids);
      release(raw_bytes);
    } else {
      table->width = OocHashJoinContext::SurrogateDimTable::Width::kU32;
      for (uint32_t& id : raw_ids) {
        if (id == kNullPadSentinel) {
          id = table->null_pad_id;
        }
      }
      table->ids_u32 = std::move(raw_ids);
    }
    if (table->grant_cache.has_value()) {
      table->grant_cache->FlushUnusedCache();
    }
    jc.surrogate_dim = std::move(table);
  } catch (const std::bad_alloc&) {
    jc.surrogate_dim.reset();
  }
}

size_t ResidentGrantBytes(const JoinCtx& jc) noexcept {
  size_t bytes = jc.resident_grant_cache != nullptr
                     ? jc.resident_grant_cache->HeldBytes()
                     : 0;
  if (jc.surrogate_dim != nullptr &&
      jc.surrogate_dim->grant_cache.has_value()) {
    const size_t dim_bytes = jc.surrogate_dim->grant_cache->HeldBytes();
    bytes = bytes > SIZE_MAX - dim_bytes ? SIZE_MAX : (bytes + dim_bytes);
  }
  if (jc.grace_bloom.charge.has_value()) {
    const size_t bloom_bytes = jc.grace_bloom.charge->HeldBytes();
    bytes = bytes > SIZE_MAX - bloom_bytes ? SIZE_MAX : (bytes + bloom_bytes);
  }
  return bytes;
}

void FinalizeResidentGuard(JoinCtx& jc,
                           std::optional<ConsumerGuard>& src_guard) {
  FlushUnusedCache(jc.resident_grant_cache.get());
  FlushUnusedCache(CachePtr(jc.grace_bloom.charge));
  jc.resident_guard = std::exchange(src_guard, std::nullopt);
  if (jc.resident_guard.has_value()) {
    jc.resident_guard->MarkResident(ResidentGrantBytes(jc));
  }
}

void DemoteResidentGuard(PipelineContext* ctx,
                         std::optional<ConsumerGuard>& guard) {
  if (!guard.has_value() || !guard->IsResident()) {
    return;
  }
  if (ctx != nullptr) {
    // Construct the replacement before overwriting so active_consumers_ never
    // transiently dips to 0.
    ConsumerGuard fresh(&ctx->grant);
    guard = std::move(fresh);
  } else {
    guard.reset();
  }
}

}  // namespace

bool OocHashJoinContext::TryBindTupleResidual(const Expression& predicate,
                                              const Schema& schema) {
  if (!predicate || spec.kind != JoinKind::kInner || spec.repeat ||
      schema.ColumnCount() !=
          spec.left_schema.ColumnCount() + spec.right_schema.ColumnCount() ||
      !CanUseDirectTupleBuild(*this))
    return false;
  std::vector<size_t> slots;
  for (const auto& name : predicate->TouchedColumns()) {
    const int slot = schema.Offset(name);
    if (slot < 0) return false;
    slots.push_back(slot);
  }
  std::ranges::sort(slots);
  slots.erase(std::unique(slots.begin(), slots.end()), slots.end());
  if (slots.empty() || slots.size() == schema.ColumnCount()) return false;
  std::vector<Column> columns;
  for (size_t slot : slots) columns.push_back(schema.GetColumn(slot));
  auto residual = std::make_shared<TupleResidual>();
  residual->schema = Schema(schema.Name(), std::move(columns));
  residual->program =
      BatchExpression::Bind(predicate, residual->schema, std::nullopt);
  if (std::holds_alternative<std::monostate>(residual->program)) return false;
  if (const auto* stage =
          std::get_if<LambProjectionStage::Bound>(&residual->program)) {
    // The candidate reservation only covers fixed-width input. Evaluate
    // variable payloads after probe until gather charges their actual sizes.
    if (std::ranges::any_of(stage->stage.program.code, [](const auto& inst) {
          return LambScalar::SliceInput(inst.type);
        }))
      return false;
  }
  SetJoinLayout(spec, slots, residual->layout);
  tuple_residual = std::move(residual);
  // Row probing and recursive spill replay still need the unprojected schema.
  spec.residual_predicate = predicate;
  spec.residual_schema = schema;
  return true;
}

bool OocHashJoinContext::HasUniqueBuildKeys() const noexcept {
  if (BuildRowCount() == 0) {
    return true;
  }
  return tuple_index_ready ? tuple_keys_unique : hash_index.HasUniqueKeys();
}

bool OocHashJoinContext::ExtractBuildRowValues(
    size_t row_idx, std::span<const slot_t> build_cols,
    std::vector<Value>* out) const {
  if (out == nullptr || row_idx >= BuildRowCount()) {
    return false;
  }
  out->resize(build_cols.size());
  if (!build_rows.empty()) {
    const Row& row = build_rows[row_idx];
    for (size_t k = 0; k < build_cols.size(); ++k) {
      if (build_cols[k] >= row.Count()) return false;
      (*out)[k] = row[build_cols[k]];
    }
    return true;
  }
  if (build_tile.has_value()) {
    for (size_t k = 0; k < build_cols.size(); ++k) {
      if (build_cols[k] >= build_tile->ColumnCount()) return false;
      (*out)[k] =
          build_tile->ValueAt(build_cols[k], static_cast<uint32_t>(row_idx));
    }
    return true;
  }
  if (build_tuples.has_value() && row_idx < build_tuple_ptrs.size()) {
    std::vector<size_t> cols(build_cols.begin(), build_cols.end());
    TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted, 512);
    TileView tmp;
    const uint8_t* ptr = build_tuple_ptrs[row_idx];
    if (!build_tuples
             ->GatherRowsToTile(std::span(&ptr, 1), tmp_arena, &tmp,
                                std::span<const size_t>(cols),
                                /*copy_strings=*/false)
             .ok()) {
      return false;
    }
    if (tmp.Size() != 1 || tmp.ColumnCount() != build_cols.size()) {
      return false;
    }
    for (size_t k = 0; k < build_cols.size(); ++k) {
      (*out)[k] = tmp.ValueAt(k, 0);
    }
    return true;
  }
  return false;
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
  workers_.clear();
  consumer_guard_.reset();
}

void OocSemiProbeIntakeSink::CapWorkerState(WorkerState& w) noexcept {
  w.domain_capped = true;
  w.domain.reset();
  w.domain_bytes = 0;
  w.semi_rf_overflow = true;
  std::vector<int64_t>().swap(w.semi_rf_keys);
  if (w.semi_rf_reserved_bytes > 0) {
    if (w.grant_cache.has_value()) {
      w.grant_cache->Release(w.semi_rf_reserved_bytes);
    }
    w.semi_rf_reserved_bytes = 0;
  }
  ReleaseCache(CachePtr(w.grant_cache));
}

Status OocSemiProbeIntakeSink::Init(PipelineContext* ctx, size_t worker_count) {
  auto& jc = *join_ctx_;
  InitJoinStore(ctx, jc, consumer_guard_);
  budget_bytes_ = ctx->OperatorBudgetBytes();
  domain_cap_bytes_ = budget_bytes_ > 0
                          ? std::max<size_t>(budget_bytes_ / 2, 32768)
                          : std::numeric_limits<size_t>::max();
  max_domain_keys_ =
      jc.spec.semi_reduction_max_domain_keys.value_or(size_t{1} << 20);
  worker_count_ = std::max<size_t>(1, worker_count);
  if (jc.semi_probe_rescan) {
    jc.reduced_probe_store.reset();
  } else {
    SpillableStore::Options opts;
    opts.spill_store = &ctx->spill_store;
    opts.memory_budget_bytes =
        budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_ / 2, 16384) : 0;
    opts.grant = &ctx->grant;
    opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    opts.register_consumer_guard = false;
    jc.reduced_probe_store = std::make_unique<SpillableStore>(opts);
  }
  jc.semi_domain_grant_cache.reset();
  jc.semi_domain_guard.reset();
  any_capped_.store(false, std::memory_order_relaxed);
  shared_domain_bytes_.store(0, std::memory_order_relaxed);
  workers_.clear();
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    workers_.resize(worker_count_);
    return Status::kSuccess;
  }));
  const bool rf_ok = !jc.any_null_safe && ProbeCols(jc.spec).size() == 1;
  const size_t w_floor =
      PipelineContext::WorkerBudgetBytes(domain_cap_bytes_, worker_count_);
  const size_t w_refill = ComputeOocGrantRefillBytes(w_floor, 4096);
  for (WorkerState& w : workers_) {
    w.domain = std::make_unique<PipelineJoinHashIndex>();
    w.domain->Init(KeyMode::kBytes, 0);
    w.grant_cache.emplace(&ctx->grant, w_refill);
    w.semi_rf_ok = rf_ok;
    w.semi_rf_type = Vt::kNull;
  }
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::ConsumeTile(PipelineContext* ctx,
                                           size_t worker_id,
                                           const TileView& input) {
  auto& jc = *join_ctx_;
  if (input.Empty()) {
    return Status::kSuccess;
  }
  if (jc.reduced_probe_store != nullptr) {
    std::scoped_lock lock(consume_mu_);
    RETURN_IF_FAIL(jc.reduced_probe_store->AppendTile(input));
  }
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "semi probe intake worker_id out of range");
  }
  WorkerState& w = workers_[worker_id];
  auto drop_semi_rf = [&](WorkerState& ws) {
    ws.semi_rf_overflow = true;
    std::vector<int64_t>().swap(ws.semi_rf_keys);
    if (ws.semi_rf_reserved_bytes > 0) {
      if (worker_count_ > 1) {
        ws.op_credit_bytes += ws.semi_rf_reserved_bytes;
      }
      if (ws.grant_cache.has_value()) {
        ws.grant_cache->Release(ws.semi_rf_reserved_bytes);
      }
      ws.semi_rf_reserved_bytes = 0;
    }
  };
  auto cap_worker = [&]() {
    any_capped_.store(true, std::memory_order_release);
    CapWorkerState(w);
  };
  if (any_capped_.load(std::memory_order_acquire)) {
    if (!w.domain_capped || w.domain != nullptr || !w.semi_rf_keys.empty()) {
      CapWorkerState(w);
    }
    return Status::kSuccess;
  }
  if (w.domain_capped || w.domain == nullptr) {
    return Status::kSuccess;
  }
  auto reserve_shared_bytes = [&](size_t est) -> bool {
    if (worker_count_ <= 1) {
      return !WillAdd2Exceed(w.domain_bytes, w.semi_rf_reserved_bytes, est,
                             domain_cap_bytes_);
    }
    if (w.op_credit_bytes >= est) {
      w.op_credit_bytes -= est;
      return true;
    }
    const size_t deficit = est - w.op_credit_bytes;
    const size_t refill = std::max<size_t>(
        1, std::min<size_t>(4096, domain_cap_bytes_ / worker_count_ / 4));
    const size_t chunk = std::max(deficit, refill);
    auto try_add = [&](size_t add) noexcept {
      size_t cur = shared_domain_bytes_.load(std::memory_order_relaxed);
      while (true) {
        if (WillAddExceedRaw(cur, add, domain_cap_bytes_)) {
          return false;
        }
        if (shared_domain_bytes_.compare_exchange_weak(
                cur, cur + add, std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
          return true;
        }
      }
    };
    if (try_add(chunk)) {
      w.op_credit_bytes = chunk - deficit;
      return true;
    }
    if (chunk != deficit && try_add(deficit)) {
      w.op_credit_bytes = 0;
      return true;
    }
    return false;
  };
  const auto& pcols = ProbeCols(jc.spec);
  const auto* ns = NullSafePtr(jc.spec, jc.any_null_safe);
  const TileColumnView* direct_col = nullptr;
  Vt direct_int_type = Vt::kNull;
  const int64_t* direct_flat_keys = nullptr;
  bool direct_all_null = false;
  const size_t rf_cap = RuntimeFilterBuilder::kMaxTrackedKeys / worker_count_;
  if (pcols.size() == 1 && !jc.any_null_safe &&
      pcols[0] < input.ColumnCount()) {
    const TileColumnView& pcol = input.Col(pcols[0]);
    const Vt pt = pcol.logical_type;
    if (pt == Vt::kNull && !pcol.is_heterogeneous) {
      // All-NULL batch contributes no keys to runtime filter or domain.
      return Status::kSuccess;
    } else if (!pcol.is_heterogeneous && !pcol.IsUnsigned() &&
               IsIntOrDate(pt) && pcol.encoding != TileEncoding::kRowRef &&
               (pcol.phys_type.kind == PhysTypeKind::kNull ||
                tile_detail::IsIntLikePhysKind(pcol.phys_type.kind))) {
      direct_col = &pcol;
      direct_int_type = pt;
      direct_all_null = IsTileColAllNull(pcol);
      if (pcol.encoding == TileEncoding::kFlat &&
          pcol.phys_type.kind == PhysTypeKind::kI64) {
        direct_flat_keys = pcol.As<int64_t>();
      }
      if (w.semi_rf_ok &&
          (w.semi_rf_type == Vt::kNull || w.semi_rf_type == pt)) {
        w.semi_rf_type = pt;
        if (!direct_all_null && !w.semi_rf_overflow) {
          const bool has_nulls = pcol.HasNulls();
          for (uint32_t r = 0; r < input.Size(); ++r) {
            const uint32_t pr = input.MapRow(r);
            if (pr == kNullRowIndex || (has_nulls && pcol.IsNullPhysical(pr))) {
              continue;
            }
            if (w.semi_rf_keys.size() >= rf_cap) {
              drop_semi_rf(w);
              break;
            }
            if (w.semi_rf_keys.size() == w.semi_rf_keys.capacity()) {
              const size_t old_cap = w.semi_rf_keys.capacity();
              const size_t new_cap =
                  old_cap == 0 ? std::min<size_t>(rf_cap, 256)
                               : std::min<size_t>(rf_cap, old_cap > (rf_cap / 2)
                                                              ? rf_cap
                                                              : old_cap * 2);
              if (new_cap <= old_cap) {
                drop_semi_rf(w);
                break;
              }
              const size_t add_bytes = (new_cap - old_cap) * sizeof(int64_t);
              if (!reserve_shared_bytes(add_bytes)) {
                drop_semi_rf(w);
                break;
              }
              if (w.grant_cache.has_value() &&
                  !w.grant_cache->Reserve(add_bytes)) {
                if (worker_count_ > 1) {
                  w.op_credit_bytes += add_bytes;
                }
                drop_semi_rf(w);
                break;
              }
              const Status r_st = RunAllocSafe([&]() -> Status {
                w.semi_rf_keys.reserve(new_cap);
                return Status::kSuccess;
              });
              if (!r_st.ok()) {
                if (worker_count_ > 1) {
                  w.op_credit_bytes += add_bytes;
                }
                if (w.grant_cache.has_value()) {
                  w.grant_cache->Release(add_bytes);
                }
                drop_semi_rf(w);
                break;
              }
              w.semi_rf_reserved_bytes += add_bytes;
            }
            const int64_t kv = direct_flat_keys != nullptr
                                   ? direct_flat_keys[pr]
                                   : tile_detail::ReadIntPhysical(pcol, pr);
            w.semi_rf_keys.push_back(kv);
          }
        }
      } else {
        w.semi_rf_ok = false;
        drop_semi_rf(w);
      }
    } else {
      w.semi_rf_ok = false;
      drop_semi_rf(w);
    }
  } else {
    w.semi_rf_ok = false;
    drop_semi_rf(w);
  }
  const bool direct_has_nulls = direct_col != nullptr && direct_col->HasNulls();
  for (uint32_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, r));
    uint64_t key_hash = 0;
    if (direct_col != nullptr) {
      if (direct_all_null) {
        continue;
      }
      const uint32_t pr = input.MapRow(r);
      if (pr == kNullRowIndex ||
          (direct_has_nulls && direct_col->IsNullPhysical(pr))) {
        continue;
      }
      const int64_t kv = direct_flat_keys != nullptr
                             ? direct_flat_keys[pr]
                             : tile_detail::ReadIntPhysical(*direct_col, pr);
      w.key_scratch.clear();
      const Value v = BoxIntLike(direct_int_type, kv);
      AppendJoinComparableValue(v, &w.key_scratch, false);
      key_hash = HashBytesKey(w.key_scratch);
    } else {
      const ExtractedJoinKey k =
          ExtractJoinKey(input.RowAt(r), pcols, KeyMode::kBytes, Vt::kInt64,
                         &w.key_scratch, ns, jc.any_null_safe, nullptr, true);
      if (!k.valid) {
        continue;
      }
      key_hash = k.hash;
    }
    if (w.domain->Find(key_hash, 0, w.key_scratch) != kNil) {
      continue;
    }
    const size_t est = w.key_scratch.size() + 48;
    if (w.domain_keys >= max_domain_keys_ || !reserve_shared_bytes(est) ||
        (w.grant_cache.has_value() && !w.grant_cache->Reserve(est))) {
      cap_worker();
      break;
    }
    const Status ins_st = RunAllocSafe([&]() -> Status {
      w.domain->Insert(key_hash, 0, w.key_scratch, w.domain_keys);
      return Status::kSuccess;
    });
    if (!ins_st.ok()) {
      if (w.grant_cache.has_value()) {
        w.grant_cache->Release(est);
      }
      return ins_st;
    }
    ++w.domain_keys;
    w.domain_bytes += est;
    ObserveOocPeakMemory(w.domain_bytes, &w.last_reported_peak_bytes);
  }
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::OnSpillRequested(PipelineContext* /*ctx*/,
                                                size_t worker_id) {
  {
    std::scoped_lock lock(consume_mu_);
    if (join_ctx_ != nullptr && join_ctx_->reduced_probe_store != nullptr) {
      RETURN_IF_FAIL(join_ctx_->reduced_probe_store->ForceSpill());
    }
  }
  any_capped_.store(true, std::memory_order_release);
  if (worker_id < workers_.size()) {
    CapWorkerState(workers_[worker_id]);
  }
  return Status::kSuccess;
}

Status OocSemiProbeIntakeSink::OnSpillRequested(PipelineContext* /*ctx*/) {
  {
    std::scoped_lock lock(consume_mu_);
    if (join_ctx_ != nullptr && join_ctx_->reduced_probe_store != nullptr) {
      RETURN_IF_FAIL(join_ctx_->reduced_probe_store->ForceSpill());
    }
  }
  any_capped_.store(true, std::memory_order_release);
  for (WorkerState& w : workers_) {
    CapWorkerState(w);
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSemiProbeIntakeSink::Finalize(
    PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  CaptureSourceDumpSnapshot(jc.probe_source_weak, &jc.probe_explain_snapshot);
  SnapshotOpRefsDumpExplain(&jc.probe_ops_explain);
  if (jc.reduced_probe_store != nullptr) {
    RETURN_IF_FAIL(jc.reduced_probe_store->Seal());
    RETURN_IF_FAIL(jc.reduced_probe_store->ResetCursor());
  }
  ClearSemiDomain(jc);
  bool capped = any_capped_.load(std::memory_order_acquire);
  for (WorkerState& w : workers_) {
    FlushOocPeakMemory(w.domain_bytes, &w.last_reported_peak_bytes);
    capped |= w.domain_capped;
  }
  std::unique_ptr<PipelineJoinHashIndex> merged_domain;
  std::optional<BatchCache> merged_cache;
  size_t merged_keys = 0;
  size_t merged_bytes = 0;
  bool rf_ok = true;
  Vt rf_type = Vt::kNull;
  size_t semi_rf_hint = 0;
  for (const WorkerState& w : workers_) {
    semi_rf_hint += std::min(w.semi_rf_keys.size(),
                             std::numeric_limits<size_t>::max() - semi_rf_hint);
  }
  RuntimeFilterBuilder rf_builder = MakeJoinRuntimeFilterBuilder(
      ctx, jc, semi_rf_hint, /*denom=*/1, /*allow_auto_grow=*/false);
  auto release_rf_keys = [](WorkerState& ws, std::optional<BatchCache>& cache) {
    std::vector<int64_t>().swap(ws.semi_rf_keys);
    if (ws.semi_rf_reserved_bytes > 0) {
      if (cache.has_value()) {
        cache->Release(ws.semi_rf_reserved_bytes);
      }
      ws.semi_rf_reserved_bytes = 0;
    }
  };
  if (!capped && !workers_.empty()) {
    size_t first_non_empty = workers_.size();
    size_t non_empty_count = 0;
    for (size_t i = 0; i < workers_.size(); ++i) {
      WorkerState& w = workers_[i];
      if (w.domain_keys > 0) {
        if (first_non_empty == workers_.size()) {
          first_non_empty = i;
        }
        ++non_empty_count;
      }
      if (w.domain_keys > 0 || !w.semi_rf_keys.empty() || w.semi_rf_overflow ||
          !w.semi_rf_ok) {
        if (!w.semi_rf_ok || w.semi_rf_overflow) {
          rf_ok = false;
        } else if (w.semi_rf_type != Vt::kNull) {
          if (rf_type == Vt::kNull) {
            rf_type = w.semi_rf_type;
          } else if (rf_type != w.semi_rf_type) {
            rf_ok = false;
          }
        }
      }
    }
    if (first_non_empty == workers_.size()) {
      merged_domain = std::move(workers_[0].domain);
      merged_cache = std::move(workers_[0].grant_cache);
    } else if (non_empty_count == 1) {
      WorkerState& only = workers_[first_non_empty];
      merged_domain = std::move(only.domain);
      merged_cache = std::move(only.grant_cache);
      merged_keys = only.domain_keys;
      merged_bytes = only.domain_bytes;
      if (rf_ok && rf_type != Vt::kNull) {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          rf_builder.Observe(only.semi_rf_keys);
          return Status::kSuccess;
        }));
      }
      release_rf_keys(only, merged_cache);
    } else {
      WorkerState& base = workers_[first_non_empty];
      merged_domain = std::move(base.domain);
      merged_cache = std::move(base.grant_cache);
      merged_keys = base.domain_keys;
      merged_bytes = base.domain_bytes;
      if (rf_ok && rf_type != Vt::kNull) {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          rf_builder.Observe(base.semi_rf_keys);
          return Status::kSuccess;
        }));
      }
      release_rf_keys(base, merged_cache);
      for (size_t i = first_non_empty + 1; i < workers_.size() && !capped;
           ++i) {
        WorkerState& w = workers_[i];
        if (w.domain_keys == 0 || w.domain == nullptr) {
          release_rf_keys(w, w.grant_cache);
          ReleaseCache(CachePtr(w.grant_cache));
          continue;
        }
        if (rf_ok && rf_type != Vt::kNull) {
          RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
            rf_builder.Observe(w.semi_rf_keys);
            return Status::kSuccess;
          }));
        }
        release_rf_keys(w, w.grant_cache);
        Status merge_st = Status::kSuccess;
        size_t iter = 0;
        w.domain->ForEachByteKey([&](std::string_view key) {
          if (capped || !merge_st.ok()) return;
          if (const Status cst = PollCancel(ctx, iter++); !cst.ok()) {
            merge_st = cst;
            return;
          }
          const uint64_t h = HashBytesKey(key);
          if (merged_domain->Find(h, 0, key) != kNil) return;
          const size_t est = key.size() + 48;
          if (merged_keys >= max_domain_keys_ ||
              WillAddExceedRaw(merged_bytes, est, domain_cap_bytes_) ||
              (merged_cache.has_value() && !merged_cache->Reserve(est))) {
            capped = true;
            return;
          }
          merge_st = RunAllocSafe([&]() -> Status {
            merged_domain->Insert(h, 0, key, merged_keys);
            return Status::kSuccess;
          });
          if (merge_st.ok()) {
            ++merged_keys;
            merged_bytes += est;
          }
        });
        w.domain.reset();
        ReleaseCache(CachePtr(w.grant_cache));
        RETURN_IF_FAIL(merge_st);
      }
    }
  }
  workers_.clear();
  if (capped) {
    merged_domain.reset();
    ReleaseCache(CachePtr(merged_cache));
    jc.semi_reduction_probe_keys = 0;
    jc.semi_reduction_description = "fallback=domain_cap";
  } else if (merged_keys > 0 && merged_cache.has_value() &&
             !merged_cache->Reserve(merged_keys)) {
    merged_domain.reset();
    ReleaseCache(CachePtr(merged_cache));
    jc.semi_reduction_probe_keys = 0;
    jc.semi_reduction_description = "fallback=domain_cap";
  } else {
    const Status ord_st = RunAllocSafe([&]() -> Status {
      jc.semi_kept_ordinals.assign(merged_keys, 0);
      return Status::kSuccess;
    });
    if (!ord_st.ok()) {
      if (merged_keys > 0 && merged_cache.has_value()) {
        merged_cache->Release(merged_keys);
      }
      return ord_st;
    }
    merged_bytes += merged_keys;
    jc.semi_probe_domain = std::move(merged_domain);
    jc.semi_reduction_probe_keys = merged_keys;
    jc.semi_reduction_description =
        merged_keys == 0 ? "empty_probe_domain" : "probe_key_domain";
    if (rf_ok && merged_keys > 0 && rf_type != Vt::kNull) {
      auto rf = rf_builder.Build();
      if (rf && !rf->empty()) {
        jc.semi_probe_runtime_filter = rf;
        if (jc.spec.kind != JoinKind::kNullAwareAnti &&
            jc.spec.semi_build_rf_target != nullptr &&
            jc.spec.semi_build_rf_type == rf_type) {
          if (jc.spec.semi_build_rf_target->AttachRuntimeFilter(
                  rf, jc.spec.semi_build_rf_col, rf_type)) {
            jc.spec.semi_build_rf_target->AttributeRuntimeFilterWriter(
                jc.spec.join_resource_id);
          }
        }
      }
    }
    if (merged_bytes > 0) {
      FlushUnusedCache(CachePtr(merged_cache));
      jc.semi_domain_grant_cache = std::move(merged_cache);
      jc.semi_domain_guard = std::exchange(consumer_guard_, std::nullopt);
      if (jc.semi_domain_guard.has_value()) {
        jc.semi_domain_guard->MarkResident(
            jc.semi_domain_grant_cache.has_value()
                ? jc.semi_domain_grant_cache->HeldBytes()
                : 0);
      }
    }
  }
  jc.semi_intake_completed = true;
  consumer_guard_.reset();
  return EmptySource("SemiProbeIntakeDone");
}

// --- OocHashBuildSink ---

OocHashBuildSink::OocHashBuildSink(std::shared_ptr<OocHashJoinContext> join_ctx,
                                   std::string label)
    : join_ctx_(std::move(join_ctx)), label_(std::move(label)) {}

OocHashBuildSink::~OocHashBuildSink() {
  for (WorkerState& ws : workers_) {
    AbortWriters(ws.bucket_writers, ws.bucket_batches, &ws.bucket_tile_stages);
    ReleaseCache(ws.grant_cache.get());
  }
  workers_.clear();
  AbortWriters(bucket_writers_, bucket_batches_, &bucket_tile_stages_);
  ResetCache(spill_grant_cache_);
  if (join_ctx_ != nullptr && !join_ctx_->finalized) {
    join_ctx_->ReleaseResidentMemory();
  }
  consumer_guard_.reset();
}

Status OocHashBuildSink::Publish(LambValue done) {
  if (!join_ctx_ || !join_ctx_->publication || !join_ctx_->finalized ||
      join_ctx_->published_ready ||
      join_ctx_->publication->build.Done() != done)
    return Status::kInvalidArgument;
  join_ctx_->published_ready = join_ctx_->publication->build.Ready();
  return Status::kSuccess;
}

void OocHashBuildSink::ApplyPartitionCountHint(size_t parts) noexcept {
  if (!join_ctx_ || join_ctx_->finalized || join_ctx_->published_ready) return;
  join_ctx_->spec.partition_count_hint = parts;
}

void OocHashBuildSink::SetBypassOptionalFilter(bool bypass) noexcept {
  if (!bypass || !join_ctx_ || join_ctx_->finalized ||
      join_ctx_->dynamic_filter_published) {
    return;
  }
  const auto& spec = join_ctx_->spec;
  if (spec.runtime_filter_probe_target != nullptr ||
      !spec.runtime_filter_bindings.empty() ||
      spec.semi_build_rf_target != nullptr) {
    return;
  }
  join_ctx_->spec.bypass_optional_rf = true;
}

Status OocHashBuildSink::Init(PipelineContext* ctx, size_t worker_count) {
  if (join_ctx_ && join_ctx_->published_ready) return Status::kInvalidArgument;
  auto& jc = *join_ctx_;
  RETURN_IF_FAIL(ValidateMarkSingleSpec(jc.spec));
  InitJoinStore(ctx, jc, consumer_guard_);
  jc.grace_bloom = {};
  partition_.PublishResident();
  const size_t init_budget = ActiveBudget(jc, ctx);
  budget_bytes_.store(init_budget, std::memory_order_relaxed);
  jc.resident_grant_cache = std::make_unique<BatchCache>(
      &ctx->grant, ComputeOocGrantRefillBytes(init_budget, 16384));
  worker_count_ = std::max<size_t>(1, worker_count);
  const bool parallel = worker_count_ > 1 && (!jc.semi_intake_completed ||
                                              jc.semi_probe_domain != nullptr);
  const size_t pwb = PipelineContext::WorkerBudgetBytes(
      init_budget, parallel ? worker_count_ : 1);
  size_t base_io = 0;
  jc.root_fanout_bits = GraceRootBits(init_budget, parallel ? worker_count_ : 1,
                                      jc.spec.estimated_build_bytes, &base_io);
  if (jc.spec.partition_count_hint > 0) {
    const size_t clamped =
        std::clamp<size_t>(jc.spec.partition_count_hint, 8, 128);
    uint32_t hint_bits = 0;
    while ((size_t{1} << hint_bits) < clamped && hint_bits < 7) {
      ++hint_bits;
    }
    jc.root_fanout_bits = std::max(jc.root_fanout_bits, hint_bits);
  }
  const size_t fanout = size_t{1} << jc.root_fanout_bits;
  jc.serial_io_buf_bytes = base_io;
  jc.io_buf_bytes =
      (parallel && init_budget > 0)
          ? std::max<size_t>(
                2048,
                std::min(base_io, (init_budget / 2) / (worker_count_ * fanout)))
          : base_io;
  combined_ = hybrid_p0_active_ = false;
  hybrid_p0_budget_bytes_ = 0;
  build_dict_ = BuildDictSnapshot{};
  partition_budget_.SetLimit(init_budget);
  spill_grant_cache_.reset();
  swc_jit_.reset();
  // With one worker the resident batch and its grant move to the
  // probe without a merge copy. A capped domain still needs serial dedup.
  const bool batch_build =
      jc.semi_intake_completed
          ? jc.semi_probe_domain && !jc.spec.residual_predicate &&
                CanUseColumnarBuild(jc)
          : CanUseColumnarBuild(jc) ||
                ((!jc.spec.residual_predicate || jc.tuple_residual) &&
                 CanUseDirectTupleBuild(jc));
  if (parallel || batch_build) {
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
  w->partition.Attach(partition_budget_);
  w->build_key_ci.assign(BuildCols(join_ctx_->spec).size(), 0);
  if (ctx != nullptr) {
    w->grant_cache = std::make_unique<BatchCache>(&ctx->grant, w->refill_bytes);
  }
}

bool OocHashBuildSink::CanGrowBudget(const PipelineContext* ctx,
                                     size_t cur_budget) const noexcept {
  return ctx != nullptr && cur_budget > 0 &&
         join_ctx_->planned_budget_bytes == 0 && ctx->grant.AllowAutoGrow() &&
         !ctx->grant.Unlimited() && !ctx->grant.SpillRequested() &&
         !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
         ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
         !ctx->HasWaveMemoryOverride();
}

size_t OocHashBuildSink::TryGrowBudget(PipelineContext* ctx,
                                       size_t needed_total,
                                       size_t alloc_bytes) noexcept {
  size_t cur = budget_bytes_.load(std::memory_order_acquire);
  if (cur == 0 || needed_total <= cur || needed_total == SIZE_MAX ||
      !CanGrowBudget(ctx, cur)) {
    return cur;
  }
  std::scoped_lock lock(budget_grow_mu_);
  cur = budget_bytes_.load(std::memory_order_acquire);
  if (cur == 0 || needed_total <= cur || !CanGrowBudget(ctx, cur)) {
    return cur;
  }
  auto grant_deficit_for = [&](size_t req) noexcept -> size_t {
    const size_t granted = ctx->grant.GrantedBytes();
    const size_t used = ctx->grant.UsedBytes();
    const size_t avail = granted > used ? (granted - used) : 0;
    return req > avail ? (req - avail) : 0;
  };
  const size_t op_budget = ctx->OperatorBudgetBytes();
  size_t updated = std::max(cur, op_budget);
  if (op_budget >= needed_total) {
    const size_t alloc_deficit = grant_deficit_for(alloc_bytes);
    if (alloc_deficit > 0) {
      const size_t cur_granted = ctx->grant.GrantedBytes();
      const size_t step = std::min<size_t>(cur_granted / 2, size_t{64} << 20);
      const size_t geom_grow = std::max(alloc_deficit, step);
      const bool grew =
          ctx->grant.TryGrow(geom_grow) ||
          (geom_grow > alloc_deficit && ctx->grant.TryGrow(alloc_deficit));
      if (!grew) {
        return cur;
      }
      updated = std::max(updated, ctx->OperatorBudgetBytes());
    }
    if (updated > cur) {
      budget_bytes_.store(updated, std::memory_order_release);
    }
    return updated;
  }
  const size_t cur_granted = ctx->grant.GrantedBytes();
  const size_t growing = std::max<size_t>(1, ctx->grant.GrowingConsumerCount());
  const size_t wave_stages = ctx->WaveStageCount();
  const size_t mult = std::max(growing, wave_stages);
  const size_t fixed = ctx->grant.FixedResidentBytes();
  const size_t base_used =
      wave_stages > 0 ? std::max(fixed, ctx->WaveStartUsedBytes()) : fixed;
  if (needed_total > SIZE_MAX / mult) {
    return cur;
  }
  const size_t needed_growing = needed_total * mult;
  if (needed_growing > SIZE_MAX - base_used) {
    return cur;
  }
  const size_t needed_granted = base_used + needed_growing;
  const size_t op_grow =
      needed_granted > cur_granted ? (needed_granted - cur_granted) : 0;
  const size_t min_grow = std::max(op_grow, grant_deficit_for(alloc_bytes));
  if (min_grow == 0) {
    updated = std::max(updated, ctx->OperatorBudgetBytes());
    if (updated > cur) {
      budget_bytes_.store(updated, std::memory_order_release);
    }
    return updated;
  }
  // Grow geometrically (at least 1.5x operator budget, capped at +64 MiB above
  // the current grant unless the immediate deficit is larger) so growth stays
  // O(log N) and never causes per-row lock/atomic traffic.
  const size_t op_step = std::min<size_t>(cur / 2, size_t{64} << 20);
  const size_t geom_op = std::max(
      needed_total, cur > SIZE_MAX - op_step ? SIZE_MAX : (cur + op_step));
  size_t geom_grow = min_grow;
  if (geom_op <= SIZE_MAX / mult) {
    const size_t geom_growing = geom_op * mult;
    if (geom_growing <= SIZE_MAX - base_used) {
      const size_t target_granted = base_used + geom_growing;
      if (target_granted > cur_granted) {
        geom_grow = std::max(min_grow, target_granted - cur_granted);
      }
    }
  }
  geom_grow = std::min(geom_grow, std::max(min_grow, size_t{64} << 20));
  const bool grew = ctx->grant.TryGrow(geom_grow) ||
                    (geom_grow > min_grow && ctx->grant.TryGrow(min_grow));
  if (!grew) {
    return cur;
  }
  updated = std::max(updated, ctx->OperatorBudgetBytes());
  if (updated > cur) {
    budget_bytes_.store(updated, std::memory_order_release);
  }
  return updated;
}

bool OocHashBuildSink::EnsureWorkerBudget(PipelineContext* ctx, WorkerState* w,
                                          size_t cur_mem, size_t add_bytes,
                                          size_t idx_bytes, size_t alloc_bytes,
                                          size_t* effective_budget) noexcept {
  if (*effective_budget == 0 ||
      !WillAdd2Exceed(cur_mem, add_bytes, idx_bytes, *effective_budget)) {
    return true;
  }
  const size_t ab =
      add_bytes > SIZE_MAX - idx_bytes ? SIZE_MAX : (add_bytes + idx_bytes);
  const size_t local_need = cur_mem > SIZE_MAX - ab ? SIZE_MAX : (cur_mem + ab);
  const size_t other_bytes = w->partition.OtherBytes();
  const size_t needed_total = local_need > SIZE_MAX - other_bytes
                                  ? SIZE_MAX
                                  : (local_need + other_bytes);
  const size_t updated = TryGrowBudget(ctx, needed_total, alloc_bytes);
  if (updated == 0) {
    *effective_budget = 0;
    return true;
  }
  w->budget_bytes =
      std::max(w->budget_bytes,
               PipelineContext::WorkerBudgetBytes(updated, workers_.size()));
  *effective_budget =
      updated > other_bytes ? (updated - other_bytes) : w->budget_bytes;
  return !WillAdd2Exceed(cur_mem, add_bytes, idx_bytes, *effective_budget);
}

Status OocHashBuildSink::SpillHybridPartitionZero(PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  if (!hybrid_p0_active_) {
    return Status::kSuccess;
  }
  // Hybrid intake retains every bucket-zero row. The live writer is
  // therefore empty until this transfer commits, including on a retry.
  if (bucket_row_counts_.empty() || bucket_row_counts_[0] != 0)
    return StatusError(Sc::kCorrupt, "hybrid bucket zero already spilled");
  if (!jc.build_rows.empty()) {
    const size_t budget =
        ActiveBudget(jc, ctx, budget_bytes_.load(std::memory_order_relaxed));
    const size_t fanout = bucket_writers_.size();
    const size_t wbuf = SerialWriterBuf(jc, budget, fanout);
    BatchCache staging(&ctx->grant, wbuf);
    GraceBucketSet pending;
    pending.Init(&ctx->spill_store, 1, wbuf, budget);
    pending.batch_cap = GraceWriteBatchBytesFor(budget, fanout);
    for (size_t i = 0; i < jc.build_rows.size(); ++i) {
      RETURN_IF_FAIL(PollCancel(ctx, i));
      const Row& row = jc.build_rows[i];
      RETURN_IF_FAIL(pending.Append(&staging, 0, Row(row),
                                    jc.build_positions[i], RowMemBytes(row)));
    }
    RETURN_IF_FAIL(pending.Ref().Flush(0, &staging));
    RETURN_IF_FAIL(pending.writers[0]->Flush());
    bucket_writers_[0] = std::move(pending.writers[0]);
    bucket_row_counts_[0] = pending.row_counts[0];
    bucket_est_bytes_[0] = pending.est_bytes[0];
    jc.total_build_bytes += pending.est_bytes[0];
  }
  hybrid_p0_active_ = false;
  ReleaseCache(jc.resident_grant_cache.get());
  ReleaseRows(jc.build_rows, jc.build_positions);
  mem_bytes_ = 0;
  return Status::kSuccess;
}

// Both worker spill and late grant denial stream the resident input into
// temporary writers. The caller commits ownership only after every write.
template <typename Emit>
static Status SpillBuildColumns(PipelineContext* ctx,
                                std::span<const TileView> tiles,
                                const ooc::TupleDataCollection* tuples,
                                size_t wbuf, Emit emit) {
  for (const TileView& tile : tiles) {
    for (uint32_t i = 0; i < tile.Size(); ++i) {
      RETURN_IF_FAIL(emit(tile.RowAt(i), tile.PositionAt(i)));
    }
  }
  if (tuples != nullptr) {
    BatchCache decode(&ctx->grant, wbuf);
    TileArena decode_arena = MakePipelineWireArena();
    TileView batch;
    for (size_t b = 0; b < tuples->BlockCount(); ++b) {
      const size_t bytes = tuples->Layout().RowWidth() * tuples->RowsInBlock(b);
      if (decode.Reserve(bytes)) {
        ScopeExit release_decode([&]() {
          ResetWireTile(ctx, decode_arena, batch, /*release=*/true);
          decode.Release(bytes);
        });
        RETURN_IF_FAIL(tuples->ScatterBlockToTile(b, decode_arena, &batch,
                                                  /*copy_strings=*/false));
        for (uint32_t i = 0; i < batch.Size(); ++i) {
          RETURN_IF_FAIL(emit(batch.RowAt(i), batch.PositionAt(i)));
        }
      } else {
        for (size_t i = 0; i < tuples->RowsInBlock(b); ++i) {
          ResetWireTile(ctx, decode_arena, batch);
          const uint8_t* ptr = tuples->RowPtr(b, i);
          RETURN_IF_FAIL(tuples->GatherRowsToTile({&ptr, 1}, decode_arena,
                                                  &batch, std::nullopt,
                                                  /*copy_strings=*/false));
          RETURN_IF_FAIL(emit(batch.RowAt(0), batch.PositionAt(0)));
        }
        ResetWireTile(ctx, decode_arena, batch, /*release=*/true);
      }
    }
  }
  return Status::kSuccess;
}

Status OocHashBuildSink::TransitionToSpill(PipelineContext* ctx,
                                           bool allow_hybrid_p0) {
  auto& jc = *join_ctx_;
  if (partition_.Partitioned()) {
    return (!allow_hybrid_p0 && hybrid_p0_active_)
               ? SpillHybridPartitionZero(ctx)
               : Status::kSuccess;
  }
  const size_t fanout = size_t{1} << jc.root_fanout_bits;
  const size_t budget =
      ActiveBudget(jc, ctx, budget_bytes_.load(std::memory_order_relaxed));
  const size_t wbuf = SerialWriterBuf(jc, budget, fanout);
  GraceBucketSet gb;
  gb.Init(&ctx->spill_store, fanout, wbuf, budget);
  auto bloom = BeginGraceBloom(ctx, jc, budget);
  gb.scratch = std::move(codec_scratch_);
  auto staging = std::make_unique<BatchCache>(&ctx->grant, wbuf);
  const bool columnar =
      jc.build_rows.empty() && (jc.build_tile || jc.build_tuples);
  bool keep_p0 = allow_hybrid_p0 &&
                 !ProcessMemoryBudget::Global().AlwaysSpillEnabled() &&
                 !jc.semi_intake_completed && !jc.spec.preserve_probe_order &&
                 jc.spec.kind != JoinKind::kNullAwareAnti &&
                 budget >= (size_t{256} << 10) && !ctx->grant.SpillRequested();
  const size_t p0_budget = keep_p0 ? (budget / 2) : 0;
  std::vector<Row> p0_rows;
  std::vector<RowPosition> p0_pos;
  size_t p0_mem = 0, spilled_bytes = 0;
  std::unique_ptr<BatchCache> p0_grant;
  if (keep_p0) {
    p0_grant = std::make_unique<BatchCache>(&ctx->grant,
                                            ComputeOocGrantRefillBytes(budget));
  }
  // Stage retained rows separately until every bucket write succeeds.
  // The original rows, columns or tuples remain available on failure.
  size_t seen = 0;
  auto emit = [&](Row row, RowPosition pos) -> Status {
    RETURN_IF_FAIL(PollCancel(ctx, seen++));
    const uint32_t bucket = BuildBucket(jc, row, &key_scratch_, bloom);
    const size_t rb = RowMemBytes(row);
    if (bucket == 0 && keep_p0) {
      if (!WillAdd2Exceed(p0_mem, rb,
                          BuildIndexBytes(jc.spec, p0_rows.size() + 1),
                          p0_budget) &&
          p0_grant->Reserve(rb)) {
        p0_rows.push_back(std::move(row));
        p0_pos.push_back(pos);
        p0_mem += rb;
        return Status::kSuccess;
      }
      keep_p0 = false;
      for (size_t i = 0; i < p0_rows.size(); ++i) {
        RETURN_IF_FAIL(PollCancel(ctx, i));
        const size_t bytes = RowMemBytes(p0_rows[i]);
        p0_grant->Release(bytes);
        RETURN_IF_FAIL(gb.Append(staging.get(), 0, std::move(p0_rows[i]),
                                 p0_pos[i], bytes));
      }
      spilled_bytes += p0_mem;
      ReleaseRows(p0_rows, p0_pos);
      ResetCache(p0_grant);
      p0_mem = 0;
    }
    RETURN_IF_FAIL(gb.Append(staging.get(), bucket, std::move(row), pos, rb));
    spilled_bytes += rb;
    return Status::kSuccess;
  };
  for (size_t i = 0; i < jc.build_rows.size(); ++i)
    RETURN_IF_FAIL(emit(jc.build_rows[i], jc.build_positions[i]));
  if (columnar) {
    const std::span<const TileView> tiles =
        jc.build_tile ? std::span<const TileView>(&*jc.build_tile, 1)
                      : std::span<const TileView>{};
    RETURN_IF_FAIL(SpillBuildColumns(
        ctx, tiles, jc.build_tuples ? &*jc.build_tuples : nullptr, wbuf, emit));
    jc.build_tile.reset();
    jc.build_tuples.reset();
  }
  ReleaseBuildDictSnapshot(&build_dict_, &mem_bytes_,
                           jc.resident_grant_cache.get());
  build_dict_.state = BuildDictSnapshot::State::kMixed;
  MoveBucketSetTo(gb, bucket_writers_, bucket_batches_, bucket_batch_bytes_,
                  bucket_tile_stages_, bucket_row_counts_, bucket_est_bytes_,
                  bucket_total_batch_bytes_);
  codec_scratch_ = std::move(gb.scratch);
  spill_grant_cache_ = std::move(staging);
  jc.total_build_bytes += spilled_bytes;
  if (keep_p0) {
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
  jc.grace_bloom = std::move(bloom);
  hybrid_p0_active_ = keep_p0;
  hybrid_p0_budget_bytes_ = keep_p0 ? p0_budget : 0;
  partition_.PublishSpill();
  return Status::kSuccess;
}

Status OocHashBuildSink::TransitionWorkerToSpill(PipelineContext* ctx,
                                                 WorkerState* w) {
  auto& jc = *join_ctx_;
  if (w->partition.Partitioned()) {
    return Status::kSuccess;
  }
  const size_t fanout = size_t{1} << jc.root_fanout_bits;
  const size_t wbuf =
      GraceWriterBufferBytesFor(w->budget_bytes, fanout, jc.io_buf_bytes);
  GraceBucketSet gb;
  gb.Init(&ctx->spill_store, fanout, wbuf, w->budget_bytes);
  auto bloom = BeginGraceBloom(ctx, jc, w->budget_bytes);
  gb.scratch = std::move(w->codec_scratch);
  BatchCache staging(&ctx->grant, wbuf);
  // Keep resident storage intact until every write succeeds. Decode at
  // most one tuple when the grant cannot fund another batch.
  size_t seen = 0;
  auto emit = [&](Row row, RowPosition pos) -> Status {
    RETURN_IF_FAIL(PollCancel(ctx, seen++));
    const auto bucket = BuildBucket(jc, row, &w->key_scratch, bloom);
    const size_t bytes = RowMemBytes(row);
    return gb.Append(&staging, bucket, std::move(row), pos, bytes);
  };
  for (size_t i = 0; i < w->build_rows.size(); ++i) {
    RETURN_IF_FAIL(emit(w->build_rows[i], w->build_positions[i]));
  }
  RETURN_IF_FAIL(SpillBuildColumns(
      ctx, w->build_tiles, w->build_tuples ? &*w->build_tuples : nullptr, wbuf,
      emit));
  MoveBucketSetTo(gb, w->bucket_writers, w->bucket_batches,
                  w->bucket_batch_bytes, w->bucket_tile_stages,
                  w->bucket_row_counts, w->bucket_est_bytes,
                  w->bucket_total_batch_bytes);
  w->codec_scratch = std::move(gb.scratch);
  FreeContainer(w->build_tiles);
  w->build_tile_rows = 0;
  w->build_tuples.reset();
  w->tuple_mode = w->columnar_mode = false;
  w->columnar_disabled = true;
  ReleaseBuildDictSnapshot(&w->build_dict, &w->mem_bytes, w->grant_cache.get());
  w->build_dict.state = BuildDictSnapshot::State::kMixed;
  ReleaseRows(w->build_rows, w->build_positions);
  if (w->grant_cache != nullptr) {
    w->grant_cache->ReleaseAll();
    *w->grant_cache = std::move(staging);
  }
  w->partition.Detach();
  w->total_build_bytes += std::exchange(w->mem_bytes, 0);
  w->grace_bloom = std::move(bloom);
  w->partition.PublishSpill();
  return Status::kSuccess;
}

Status OocHashBuildSink::ConsumeWorker(PipelineContext* ctx, WorkerState* w,
                                       const TileView& input) {
  auto& jc = *join_ctx_;
  if (input.Empty()) {
    return Status::kSuccess;
  }
  EnsureWorkerInitialized(ctx, w);
  const auto& bcols = BuildCols(jc.spec);
  if (!w->partition.Partitioned() &&
      ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
  }
  const GraceBucketRef gb = WorkerBucketRef(*w);
  const size_t other_bytes = w->partition.OtherBytes();
  const size_t cur_budget = budget_bytes_.load(std::memory_order_acquire);
  size_t effective_budget =
      cur_budget == 0 ? 0
                      : (cur_budget > other_bytes ? (cur_budget - other_bytes)
                                                  : w->budget_bytes);
  if (!w->partition.Partitioned()) {
    ObserveBuildDictTile(jc, input, &w->build_dict, &w->mem_bytes,
                         effective_budget, w->grant_cache.get());
  }
  const bool semi_filter =
      jc.semi_intake_completed && jc.semi_probe_domain != nullptr;
  const bool null_aware_anti = jc.spec.kind == JoinKind::kNullAwareAnti;
  const auto& ns = jc.spec.key_null_safe;
  const auto* semi_rf = jc.semi_probe_runtime_filter.get();
  const TileColumnView* semi_rf_col = nullptr;
  const int64_t* semi_rf_flat_keys = nullptr;
  bool semi_rf_all_null = false;
  if (semi_filter && bcols.size() == 1 && bcols[0] < input.ColumnCount() &&
      !jc.any_null_safe) {
    const TileColumnView& bc = input.Col(bcols[0]);
    if (!bc.is_heterogeneous && !bc.IsUnsigned() &&
        IsIntOrDate(bc.logical_type) && bc.encoding != TileEncoding::kRowRef &&
        (bc.phys_type.kind == PhysTypeKind::kNull ||
         tile_detail::IsIntLikePhysKind(bc.phys_type.kind))) {
      semi_rf_col = &bc;
      semi_rf_all_null = IsTileColAllNull(bc);
      if (bc.encoding == TileEncoding::kFlat &&
          bc.phys_type.kind == PhysTypeKind::kI64) {
        semi_rf_flat_keys = bc.As<int64_t>();
      }
    }
  }
  const bool direct_domain = semi_rf_col != nullptr;
  auto claim = [&](size_t entry) {
    if (entry == kNil) return false;
    if (jc.spec.residual_predicate) return true;
    const size_t ord = jc.semi_probe_domain->RowIndex(entry);
    std::atomic_ref<uint8_t> flag(jc.semi_kept_ordinals[ord]);
    if (flag.load(std::memory_order_relaxed) != 0U ||
        flag.exchange(1, std::memory_order_relaxed) != 0U) {
      ++w->semi_duplicate_keys_pruned;
      return false;
    }
    return true;
  };
  auto accept_direct = [&](uint32_t pr) {
    if (semi_rf_all_null || pr == kNullRowIndex ||
        semi_rf_col->IsNullPhysical(pr)) {
      w->build_has_null_key = true;
      return false;
    }
    const int64_t key = semi_rf_flat_keys != nullptr
                            ? semi_rf_flat_keys[pr]
                            : tile_detail::ReadIntPhysical(*semi_rf_col, pr);
    if ((null_aware_anti && w->build_has_null_key) ||
        jc.semi_reduction_probe_keys == 0 || (semi_rf && semi_rf->Reject(key)))
      return false;
    w->key_scratch.clear();
    const Value kv = BoxIntLike(semi_rf_col->logical_type, key);
    AppendJoinComparableValue(kv, &w->key_scratch, false);
    return claim(jc.semi_probe_domain->Find(HashBytesKey(w->key_scratch), 0,
                                            w->key_scratch));
  };
  const bool serial =
      workers_.size() == 1 && !semi_filter && !w->partition.Partitioned();
  if (!w->partition.Partitioned() && !w->columnar_disabled &&
      CanUseColumnarBuild(jc)) {
    const Schema& bschema = BuildSchema(jc.spec);
    const bool compatible =
        (!semi_filter || (direct_domain && !jc.spec.residual_predicate)) &&
        CanAppendTileColumnar(input, bschema, bcols[0]);
    if (!w->columnar_mode && w->build_rows.empty() && compatible) {
      w->columnar_mode = true;
    }
    if (w->tuple_mode && w->build_tuples.has_value()) {
      RETURN_IF_FAIL(DemoteTupleCollectionToRows(
          *w->build_tuples, &w->build_rows, &w->build_positions));
      w->build_tuples.reset();
      w->tuple_mode = false;
      w->columnar_disabled = true;
    }
    if (w->columnar_mode) {
      const size_t chunk_n = input.Size();
      size_t est_bytes = EstimateTileBuildMemBytes(input, chunk_n);
      const size_t next_rows = w->build_tile_rows + chunk_n;
      const size_t idx_est =
          BuildIndexBytes(join_ctx_->spec, next_rows, KeyMode::kInt64);
      const bool shape_ok = next_rows <= TileBuilder::kMaxRows &&
                            JoinCtx::FitsGather(next_rows) && compatible;
      const bool fits_budget =
          shape_ok && EnsureWorkerBudget(ctx, w, w->mem_bytes, est_bytes,
                                         idx_est, est_bytes, &effective_budget);
      if (fits_budget &&
          (w->grant_cache == nullptr || w->grant_cache->Reserve(est_bytes))) {
        ScopeExit release_est([&]() {
          if (w->grant_cache != nullptr && est_bytes > 0) {
            w->grant_cache->Release(est_bytes);
          }
        });
        RETURN_IF_FAIL(PollCancel(ctx, w->build_total_rows));
        bool cloned_ok = true;
        if (!semi_filter) {
          TileView pinned;
          size_t alloc_bytes = 0;
          const Status cst = CloneTileToPinned(
              input, &pinned, nullptr, TileArenaBilling::kExternallyAccounted,
              &alloc_bytes);
          if (!cst.ok()) {
            if (cst.GetCode() != Sc::kMemoryLimitExceeded) {
              return cst;
            }
            cloned_ok = false;
          } else {
            const size_t actual_bytes = std::max(
                {EstimateTileMemoryBytes(pinned),
                 EstimateTileBuildMemBytes(pinned, chunk_n), alloc_bytes});
            if (actual_bytes > est_bytes) {
              const size_t extra = actual_bytes - est_bytes;
              const bool extra_fits =
                  EnsureWorkerBudget(ctx, w, w->mem_bytes, actual_bytes,
                                     idx_est, extra, &effective_budget);
              if (!extra_fits || (w->grant_cache != nullptr &&
                                  !w->grant_cache->Reserve(extra))) {
                cloned_ok = false;
              } else {
                est_bytes = actual_bytes;
              }
            } else if (est_bytes > actual_bytes) {
              if (w->grant_cache != nullptr) {
                w->grant_cache->Release(est_bytes - actual_bytes);
              }
              est_bytes = actual_bytes;
            }
            if (cloned_ok) {
              if (!w->build_has_null_key &&
                  (null_aware_anti || (jc.spec.kind == JoinKind::kMark &&
                                       jc.spec.mark_null_aware))) {
                const TileColumnView& kc = pinned.Col(bcols[0]);
                if (IsTileColAllNull(kc)) {
                  w->build_has_null_key = pinned.Size() > 0;
                } else if (!pinned.HasSelection()) {
                  w->build_has_null_key = kc.HasNulls();
                } else {
                  const bool col_nulls = kc.HasNulls();
                  for (uint32_t r = 0; r < pinned.Size(); ++r) {
                    const uint32_t pr = pinned.MapRow(r);
                    if (pr == kNullRowIndex ||
                        (col_nulls && kc.IsNullPhysical(pr))) {
                      w->build_has_null_key = true;
                      break;
                    }
                  }
                }
              }
              RETURN_IF_FAIL(RunAllocSafe(
                  [&]() { w->build_tiles.push_back(std::move(pinned)); },
                  "hash build tile list alloc failed"));
              w->build_tile_rows += chunk_n;
            }
          }
        } else {
          // Reserve for the entire input before claiming keys. A rejected
          // reservation can still spill and retry with no ordinals consumed.
          std::array<uint32_t, kDefaultVectorSize> selected;
          size_t kept = 0;
          size_t retained = 0;
          const size_t tiles_before = w->build_tiles.size();
          ScopeExit rollback_tiles([&]() {
            w->build_tiles.resize(tiles_before);
            w->build_tile_rows -= kept;
          });
          for (size_t base = 0; base < chunk_n; base += selected.size()) {
            RETURN_IF_FAIL(CheckOocCancel(ctx));
            size_t n = 0;
            for (size_t r = base; r < std::min(chunk_n, base + selected.size());
                 ++r) {
              if (accept_direct(input.MapRow(static_cast<uint32_t>(r)))) {
                selected[n++] = static_cast<uint32_t>(r);
              }
            }
            if (n > 0) {
              const size_t init_slab = std::clamp<size_t>(
                  n * std::max<size_t>(16, input.ColumnCount() * 8),
                  kTileAlignBytes, TileArena::kMaxGrowthSlabBytes);
              TileArena owned(nullptr, TileArenaBilling::kExternallyAccounted,
                              init_slab);
              TileView gathered;
              RETURN_IF_FAIL(TileView::GatherInto(
                  input, std::span<const uint32_t>(selected.data(), n), owned,
                  &gathered, {}, /*copy_strings=*/true,
                  /*preserve_dict=*/true));
              const size_t alloc_bytes = owned.CapacityBytes();
              ASSIGN_OR_RETURN(BufferPin, pin, owned.FreezeToPin());
              if (pin) {
                gathered.AddPin(std::move(pin));
              }
              const size_t tile_bytes = std::max(
                  {EstimateTileMemoryBytes(gathered),
                   EstimateTileBuildMemBytes(gathered, n), alloc_bytes});
              retained = (tile_bytes > SIZE_MAX - retained)
                             ? SIZE_MAX
                             : (retained + tile_bytes);
              RETURN_IF_FAIL(RunAllocSafe(
                  [&]() { w->build_tiles.push_back(std::move(gathered)); },
                  "hash build semi tile list alloc failed"));
              w->build_tile_rows += n;
              kept += n;
            }
          }
          rollback_tiles.Release();
          w->semi_build_rows += chunk_n;
          w->semi_build_rows_kept += kept;
          if (retained > est_bytes) {
            const size_t extra = retained - est_bytes;
            const bool extra_fits =
                EnsureWorkerBudget(ctx, w, w->mem_bytes, retained, idx_est,
                                   extra, &effective_budget);
            if (extra_fits &&
                (w->grant_cache == nullptr || w->grant_cache->Reserve(extra))) {
              est_bytes = retained;
            } else {
              // Keys were already claimed by accept_direct; spill the staged
              // tiles now rather than dropping them or holding unbilled bytes.
              release_est.Release();
              w->mem_bytes += est_bytes;
              w->build_total_rows += chunk_n;
              RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
              return Status::kSuccess;
            }
          } else if (w->grant_cache && est_bytes > retained) {
            w->grant_cache->Release(est_bytes - retained);
            est_bytes = retained;
          } else {
            est_bytes = retained;
          }
        }
        if (cloned_ok) {
          release_est.Release();
          w->mem_bytes += est_bytes;
          w->build_total_rows += chunk_n;
          FlushOocPeakMemory(w->mem_bytes, &w->last_reported_peak_bytes);
          w->partition.Publish(w->mem_bytes);
          return Status::kSuccess;
        }
      }
      if (!serial) RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
    }
  }
  if (!w->partition.Partitioned() && !semi_filter && !w->columnar_disabled &&
      !w->columnar_mode && (!jc.spec.residual_predicate || jc.tuple_residual) &&
      CanUseDirectTupleBuild(jc)) {
    const Schema& bschema = BuildSchema(jc.spec);
    if (!w->tuple_mode && w->build_rows.empty()) {
      ooc::TupleRowLayout layout;
      if (layout.Initialize(bschema, jc.spec.build_left)) {
        w->tuple_mode = true;
        w->build_tuples.emplace(std::move(layout));
      }
    }
    if (w->tuple_mode && w->build_tuples.has_value()) {
      const size_t chunk_n = input.Size();
      const size_t est_bytes = w->build_tuples->AppendAllocationBytes(input);
      const size_t next_rows = w->build_tuples->RowCount() + chunk_n;
      const size_t idx_est = BuildIndexBytes(join_ctx_->spec, next_rows);
      RETURN_IF_FAIL(PollCancel(ctx, w->build_total_rows));
      const bool reserved =
          JoinCtx::FitsTupleIndex(next_rows) &&
          EnsureWorkerBudget(ctx, w, w->mem_bytes, est_bytes, idx_est,
                             est_bytes, &effective_budget) &&
          (!w->grant_cache || w->grant_cache->Reserve(est_bytes));
      if (reserved && w->build_tuples->AppendTile(input)) {
        w->mem_bytes += est_bytes;
        w->build_total_rows += chunk_n;
        FlushOocPeakMemory(w->mem_bytes, &w->last_reported_peak_bytes);
        w->partition.Publish(w->mem_bytes);
        return Status::kSuccess;
      }
      if (reserved) {
        if (w->grant_cache) {
          w->grant_cache->Release(est_bytes);
        }
        // Reservation succeeded, so AppendTile rejected the tile's format
        // (e.g. runtime collation or mixed-collation VARCHAR). If no tuples
        // were appended yet, drop back to in-memory rows without spilling.
        if (w->build_tuples->Empty()) {
          w->build_tuples.reset();
          w->tuple_mode = false;
          w->columnar_disabled = true;
        }
      }
      if (!serial && w->tuple_mode) {
        RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, w));
      }
    }
  }
  if (serial) {
    // No lanes from this input have been consumed. Publish the previous
    // batches before switching to the serial hybrid spill writer.
    RETURN_IF_FAIL(MergeWorkersIntoContext(ctx));
    return ConsumeSerial(ctx, input);
  }
  // F3 (L23 + L8b): Direct columnar spill with 64B SWC radix scatter once this
  // worker has transitioned to Grace partitioning (non-semi-filtered path).
  if (w->partition.Partitioned() && !semi_filter &&
      !w->bucket_writers.empty()) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    const uint32_t n = input.Size();
    std::vector<uint64_t> hashes;
    std::array<uint64_t, kDefaultVectorSize> stack_hashes{};
    uint64_t* hptr = stack_hashes.data();
    if (n > kDefaultVectorSize) {
      RETURN_IF_FAIL(
          RunAllocSafe([&]() { hashes.resize(n); },
                       "Grace worker columnar spill hash alloc failed"));
      hptr = hashes.data();
    }
    ComputeJoinTilePartitionHashes(
        input, bcols, NullSafePtr(jc.spec, jc.any_null_safe), jc.any_null_safe,
        &w->key_scratch, hptr, &w->build_key_ci, &w->build_has_null_key);
    auto& bloom = w->grace_bloom;
    const uint32_t fbits = jc.root_fanout_bits;
    if (bloom.words) {
      const size_t mask_idx = bloom.count - 1;
      for (uint32_t r = 0; r < n; ++r) {
        const uint64_t h = hptr[r];
        bloom.words[(h >> 32U) & mask_idx] |=
            BlockedBloomRuntimeFilter::WordMask(h);
      }
    }
    if (!w->swc_jit) {
      w->swc_jit.reset(new (std::nothrow) SwcJitCache());
    }
    RETURN_IF_FAIL(gb.AppendTile(
        ctx, w->grant_cache.get(), input,
        GraceSwcScatterInput{
            .hashes = std::span<const uint64_t>(hptr, n),
            .level_offset = 0,
            .fanout_bits = fbits,
            .jit_cache = w->swc_jit.get(),
        },
        GraceWriteBatchBytesFor(w->budget_bytes, w->bucket_writers.size()),
        GraceTotalStagingCapFor(w->budget_bytes)));
    w->build_total_rows += n;
    const size_t per_row_base =
        sizeof(Row) + sizeof(RowPosition) + input.ColumnCount() * sizeof(Value);
    w->total_build_bytes += std::max<size_t>(
        static_cast<size_t>(n) * per_row_base,
        input.EstimateBytes() +
            static_cast<size_t>(n) * (sizeof(Row) + sizeof(RowPosition)));
    w->partition.Publish(w->mem_bytes);
    return Status::kSuccess;
  }
  for (uint32_t r = 0; r < input.Size(); ++r) {
    RETURN_IF_FAIL(PollCancel(ctx, w->build_total_rows));
    ++w->build_total_rows;
    if (direct_domain) {
      ++w->semi_build_rows;
      if (!accept_direct(input.MapRow(r))) continue;
      ++w->semi_build_rows_kept;
    }
    Row row = input.RowAt(r);
    const RowPosition pos = input.PositionAt(r);
    ObserveRowBuildKeyMeta(row, bcols, w->build_key_ci, jc.any_null_safe,
                           w->build_has_null_key);
    if (semi_filter && !direct_domain) {
      ++w->semi_build_rows;
      if (null_aware_anti && w->build_has_null_key &&
          !JoinKeyMayHoldCollatedText(jc.spec)) {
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
      // The domain folds text, so one entry can stand for distinct keys.
      if (!KeyMayHoldText(row, bcols) && !claim(entry)) continue;
      ++w->semi_build_rows_kept;
    }
    const size_t rb = RowMemBytes(row);
    if (!w->partition.Partitioned() && effective_budget > 0) {
      const size_t next_idx =
          BuildIndexBytes(join_ctx_->spec, w->build_rows.size() + 1);
      if (WillAdd2Exceed(w->mem_bytes, rb, next_idx, effective_budget)) {
        (void)EnsureWorkerBudget(ctx, w, w->mem_bytes, rb, next_idx, rb,
                                 &effective_budget);
      }
    }
    RETURN_IF_FAIL(IngestBuildRow(
        join_ctx_->spec, w->build_rows, w->build_positions, w->mem_bytes,
        effective_budget, w->grant_cache.get(), w->last_reported_peak_bytes,
        w->partition.Partitioned(), std::move(row), pos, rb,
        [&]() { return TransitionWorkerToSpill(ctx, w); },
        [&](Row&& srow) {
          const uint32_t b =
              BuildBucket(jc, srow, &w->key_scratch, w->grace_bloom);
          w->total_build_bytes += rb;
          return gb.Append(w->grant_cache.get(), b, std::move(srow), pos, rb,
                           GraceWriteBatchBytesFor(w->budget_bytes,
                                                   w->bucket_writers.size()),
                           GraceTotalStagingCapFor(w->budget_bytes),
                           ctx != nullptr ? &ctx->grant : nullptr);
        }));
  }
  w->partition.Publish(w->mem_bytes);
  return Status::kSuccess;
}

Status OocHashBuildSink::OnSpillRequested(PipelineContext* ctx) {
  // Finalize transfers ownership to the probe, including the hash index.
  if (join_ctx_->finalized) return Status::kSuccess;
  if (!workers_.empty()) {
    for (size_t wi = 0; wi < workers_.size(); ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    FlushUnusedCache(join_ctx_->resident_grant_cache.get());
    return Status::kSuccess;
  }
  if (!partition_.Partitioned()) {
    if (join_ctx_->BuildRowCount() != 0) {
      RETURN_IF_FAIL(TransitionToSpill(ctx, /*allow_hybrid_p0=*/false));
    }
  } else if (hybrid_p0_active_) {
    RETURN_IF_FAIL(SpillHybridPartitionZero(ctx));
  }
  if (partition_.Partitioned() && !bucket_writers_.empty()) {
    const GraceBucketRef gb{&bucket_writers_,           &bucket_batches_,
                            &bucket_batch_bytes_,       &bucket_tile_stages_,
                            &bucket_row_counts_,        &bucket_est_bytes_,
                            &bucket_total_batch_bytes_, &codec_scratch_};
    RETURN_IF_FAIL(gb.FlushAll(spill_grant_cache_.get(), 0,
                               ctx != nullptr ? &ctx->grant : nullptr));
    FlushUnusedCache(spill_grant_cache_.get());
  }
  FlushUnusedCache(join_ctx_->resident_grant_cache.get());
  return Status::kSuccess;
}

Status OocHashBuildSink::OnSpillRequested(PipelineContext* ctx,
                                          size_t worker_id) {
  if (workers_.empty()) return OnSpillRequested(ctx);
  if (worker_id >= workers_.size() || !workers_[worker_id].initialized) {
    return Status::kSuccess;
  }
  if (workers_.size() == 1 && !workers_[0].partition.Partitioned() &&
      workers_[0].build_total_rows > 0) {
    RETURN_IF_FAIL(MergeWorkersIntoContext(ctx));
    return OnSpillRequested(ctx);
  }
  WorkerState& w = workers_[worker_id];
  if (!w.partition.Partitioned() &&
      (!w.build_rows.empty() || w.build_tile_rows > 0 ||
       (w.build_tuples && !w.build_tuples->Empty()))) {
    RETURN_IF_FAIL(TransitionWorkerToSpill(ctx, &w));
  }
  if (w.partition.Partitioned() && !w.bucket_writers.empty()) {
    RETURN_IF_FAIL(WorkerBucketRef(w).FlushAll(
        w.grant_cache.get(), 0, ctx != nullptr ? &ctx->grant : nullptr));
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
    const size_t w_rows = w.columnar_mode
                              ? w.build_tile_rows
                              : ((w.tuple_mode && w.build_tuples.has_value())
                                     ? w.build_tuples->RowCount()
                                     : w.build_rows.size());
    FlushOocPeakMemory(
        w.mem_bytes + BuildIndexBytes(
                          join_ctx_->spec, w_rows,
                          w.columnar_mode ? KeyMode::kInt64 : KeyMode::kBytes),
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
    any_spilled |= w.partition.Partitioned();
    total_rows += w_rows;
    if (w.partition.Partitioned() || w_rows > 0) {
      active_workers.push_back(wi);
      if (!w.columnar_mode) {
        all_columnar = false;
      }
      if (!w.tuple_mode || !w.build_tuples.has_value()) {
        all_tuple = false;
      }
    }
  }
  // Reconcile per-worker C7 build-dict snapshots before summing `total_bytes`
  // so only at most one copy of `entries` stays resident in `w0.mem_bytes`.
  bool shared_single_dict = !active_workers.empty() && !any_spilled;
  if (shared_single_dict) {
    const BuildDictSnapshot& ref = workers_[active_workers[0]].build_dict;
    if (ref.state != BuildDictSnapshot::State::kSingleDict ||
        ref.entries.empty() || ref.dict_id == 0 || ref.dict_gen == 0) {
      shared_single_dict = false;
    } else {
      for (size_t ai = 1; ai < active_workers.size(); ++ai) {
        const BuildDictSnapshot& cur = workers_[active_workers[ai]].build_dict;
        if (cur.state != BuildDictSnapshot::State::kSingleDict ||
            cur.dict_id != ref.dict_id || cur.dict_gen != ref.dict_gen ||
            cur.dict_size != ref.dict_size ||
            cur.code_bytes != ref.code_bytes ||
            cur.collation != ref.collation ||
            cur.value_type != ref.value_type) {
          shared_single_dict = false;
          break;
        }
      }
    }
  }
  for (size_t wi = 0; wi < workers_.size(); ++wi) {
    const bool keep = shared_single_dict && wi == active_workers[0];
    if (!keep) {
      ReleaseBuildDictSnapshot(&workers_[wi].build_dict,
                               &workers_[wi].mem_bytes,
                               workers_[wi].grant_cache.get());
      workers_[wi].build_dict.state = BuildDictSnapshot::State::kMixed;
    }
    total_bytes += workers_[wi].mem_bytes;
  }
  auto adopt_merged_build_dict = [&]() {
    if (shared_single_dict) {
      build_dict_ = std::move(workers_[active_workers[0]].build_dict);
    } else {
      build_dict_ = BuildDictSnapshot{};
      build_dict_.state = BuildDictSnapshot::State::kMixed;
    }
  };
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

  const size_t merge_idx_bytes =
      BuildIndexBytes(join_ctx_->spec, total_rows,
                      all_columnar ? KeyMode::kInt64 : KeyMode::kBytes);
  const bool row_limits_ok =
      (!all_columnar || (total_rows <= TileBuilder::kMaxRows &&
                         JoinCtx::FitsGather(total_rows))) &&
      (!all_tuple || JoinCtx::FitsTupleIndex(total_rows));
  size_t merge_budget = budget_bytes_.load(std::memory_order_acquire);
  if (!any_spilled && row_limits_ok && merge_budget > 0 &&
      WillAddExceed(total_bytes, merge_idx_bytes, merge_budget)) {
    const size_t needed = total_bytes > SIZE_MAX - merge_idx_bytes
                              ? SIZE_MAX
                              : (total_bytes + merge_idx_bytes);
    merge_budget = TryGrowBudget(ctx, needed, merge_idx_bytes);
  }
  const bool need_spill =
      any_spilled || !row_limits_ok ||
      WillAddExceed(total_bytes, merge_idx_bytes, merge_budget);
  if (!need_spill) {
    if (all_columnar) {
      if (active_workers.size() == 1) {
        WorkerState& only = workers_[active_workers[0]];
        std::array<std::vector<TileView>*, 1> src{&only.build_tiles};
        TileView merged;
        RETURN_IF_FAIL(CoalesceBuildTiles(ctx, BuildSchema(join_ctx_->spec),
                                          total_rows, src, &merged));
        only.build_tile_rows = 0;
        if (only.grant_cache != nullptr) {
          join_ctx_->resident_grant_cache = std::move(only.grant_cache);
        }
        mem_bytes_ = std::exchange(only.mem_bytes, 0);
        join_ctx_->build_tile = std::move(merged);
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
        std::vector<std::vector<TileView>*> sources;
        sources.reserve(active_workers.size());
        for (const size_t wi : active_workers) {
          sources.push_back(&workers_[wi].build_tiles);
        }
        TileView merged;
        RETURN_IF_FAIL(CoalesceBuildTiles(ctx, BuildSchema(join_ctx_->spec),
                                          total_rows, sources, &merged));
        for (const size_t wi : active_workers) {
          workers_[wi].build_tile_rows = 0;
        }
        join_ctx_->build_tile = std::move(merged);
        workers_.clear();
        return Status::kSuccess;
      }
      // Fall through to spill path by materializing worker tiles.
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        DemoteTilesToRows(w.build_tiles, w.build_tile_rows, &w.build_rows,
                          &w.build_positions);
        w.build_tile_rows = 0;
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
        adopt_merged_build_dict();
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
        adopt_merged_build_dict();
        workers_.clear();
        return Status::kSuccess;
      }
      for (const size_t wi : active_workers) {
        WorkerState& w = workers_[wi];
        RETURN_IF_FAIL(DemoteTupleCollectionToRows(
            *w.build_tuples, &w.build_rows, &w.build_positions));
        w.build_tuples.reset();
        w.tuple_mode = false;
      }
      all_tuple = false;
    }
    for (const size_t wi : active_workers) {
      WorkerState& w = workers_[wi];
      if (w.tuple_mode && w.build_tuples.has_value()) {
        RETURN_IF_FAIL(DemoteTupleCollectionToRows(
            *w.build_tuples, &w.build_rows, &w.build_positions));
        w.build_tuples.reset();
        w.tuple_mode = false;
      }
      if (w.columnar_mode && !w.build_tiles.empty()) {
        DemoteTilesToRows(w.build_tiles, w.build_tile_rows, &w.build_rows,
                          &w.build_positions);
        w.build_tile_rows = 0;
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
      adopt_merged_build_dict();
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
      adopt_merged_build_dict();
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
    adopt_merged_build_dict();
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
    Status st =
        (!w.partition.Partitioned() &&
         (!w.build_rows.empty() || (w.columnar_mode && w.build_tile_rows > 0) ||
          (w.tuple_mode && w.build_tuples.has_value() &&
           !w.build_tuples->Empty())))
            ? TransitionWorkerToSpill(ctx, &w)
            : Status::kSuccess;
    worker_buckets[wi].resize(fanout);
    if (st.ok() && w.partition.Partitioned()) {
      st = WorkerBucketRef(w).FinishBuckets(ctx, w.grant_cache.get(),
                                            &worker_buckets[wi], true);
      AbortWriters(w.bucket_writers, w.bucket_batches, &w.bucket_tile_stages);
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
  if (!active_workers.empty()) {
    auto& bloom = join_ctx_->grace_bloom;
    bloom = std::move(workers_[active_workers.front()].grace_bloom);
    for (size_t i = 1; i < active_workers.size() && bloom.words; ++i) {
      const auto& other = workers_[active_workers[i]].grace_bloom;
      if (!other.words || other.count != bloom.count) {
        bloom = {};
        break;
      }
      for (size_t j = 0; j < bloom.count; ++j) bloom.words[j] |= other.words[j];
    }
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
      dst.encoded_bytes += wb.encoded_bytes;
      dst.row_count += wb.row_count;
      dst.estimated_bytes += wb.estimated_bytes;
      wb.segment_ids.clear();
    }
  }
  partition_.PublishSpill();
  return Status::kSuccess;
}

Status OocHashBuildSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                     const TileView& input) {
  RETURN_IF_FAIL(ObserveSafeKeyGuardsOnBuildTile(*join_ctx_, input));
  if (workers_.size() == 1 && !workers_[0].partition.Partitioned() &&
      ProcessMemoryBudget::Global().AlwaysSpillEnabled())
    RETURN_IF_FAIL(MergeWorkersIntoContext(ctx));
  if (!workers_.empty()) {
    if (worker_id >= workers_.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "hash build worker_id out of range");
    }
    return ConsumeWorker(ctx, &workers_[worker_id], input);
  }
  return ConsumeSerial(ctx, input);
}

Status OocHashBuildSink::ConsumeSerial(PipelineContext* ctx,
                                       const TileView& input) {
  if (input.Empty()) {
    return Status::kSuccess;
  }
  const auto& build_cols = BuildCols(join_ctx_->spec);
  const auto* ns = NullSafePtr(join_ctx_->spec, join_ctx_->any_null_safe);
  if (join_ctx_->build_key_ci.size() != build_cols.size()) {
    join_ctx_->build_key_ci.assign(build_cols.size(), 0);
  }
  // After handing off a batch, a failed spill still owns those columns.
  // Retry the write before appending rows, even if pressure has subsided.
  if (!partition_.Partitioned() &&
      (join_ctx_->build_tile || join_ctx_->build_tuples ||
       ProcessMemoryBudget::Global().AlwaysSpillEnabled())) {
    RETURN_IF_FAIL(TransitionToSpill(ctx));
  }
  size_t serial_budget = budget_bytes_.load(std::memory_order_relaxed);
  if (!partition_.Partitioned()) {
    ObserveBuildDictTile(*join_ctx_, input, &build_dict_, &mem_bytes_,
                         serial_budget, join_ctx_->resident_grant_cache.get());
  }
  const GraceBucketRef gb{&bucket_writers_,           &bucket_batches_,
                          &bucket_batch_bytes_,       &bucket_tile_stages_,
                          &bucket_row_counts_,        &bucket_est_bytes_,
                          &bucket_total_batch_bytes_, &codec_scratch_};
  // F3 (L23 + L8b): Direct columnar spill with 64B SWC radix scatter when
  // already in pure Grace spill mode (non-hybrid-p0, non-semi-intake).
  if (partition_.Partitioned() && !hybrid_p0_active_ &&
      !join_ctx_->semi_intake_completed && !bucket_writers_.empty()) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    auto& jc = *join_ctx_;
    const uint32_t n = input.Size();
    std::vector<uint64_t> hashes;
    std::array<uint64_t, kDefaultVectorSize> stack_hashes{};
    uint64_t* hptr = stack_hashes.data();
    if (n > kDefaultVectorSize) {
      RETURN_IF_FAIL(
          RunAllocSafe([&]() { hashes.resize(n); },
                       "Grace serial columnar spill hash alloc failed"));
      hptr = hashes.data();
    }
    ComputeJoinTilePartitionHashes(input, build_cols, ns, jc.any_null_safe,
                                   &key_scratch_, hptr, &jc.build_key_ci,
                                   &jc.build_has_null_key);
    auto& bloom = jc.grace_bloom;
    const uint32_t fbits = jc.root_fanout_bits;
    if (bloom.words) {
      const size_t mask_idx = bloom.count - 1;
      for (uint32_t r = 0; r < n; ++r) {
        const uint64_t h = hptr[r];
        bloom.words[(h >> 32U) & mask_idx] |=
            BlockedBloomRuntimeFilter::WordMask(h);
      }
    }
    const size_t budget = ActiveBudget(jc, ctx, serial_budget);
    if (!swc_jit_) {
      swc_jit_.reset(new (std::nothrow) SwcJitCache());
    }
    RETURN_IF_FAIL(
        gb.AppendTile(ctx, spill_grant_cache_.get(), input,
                      GraceSwcScatterInput{
                          .hashes = std::span<const uint64_t>(hptr, n),
                          .level_offset = 0,
                          .fanout_bits = fbits,
                          .jit_cache = swc_jit_.get(),
                      },
                      GraceWriteBatchBytesFor(budget, bucket_writers_.size()),
                      GraceTotalStagingCapFor(budget)));
    jc.build_total_rows += n;
    const size_t per_row_base =
        sizeof(Row) + sizeof(RowPosition) + input.ColumnCount() * sizeof(Value);
    jc.total_build_bytes += std::max<size_t>(
        static_cast<size_t>(n) * per_row_base,
        input.EstimateBytes() +
            static_cast<size_t>(n) * (sizeof(Row) + sizeof(RowPosition)));
    return Status::kSuccess;
  }
  for (uint32_t r = 0; r < input.Size(); ++r) {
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
        dedup_exact = KeyMayHoldText(row, build_cols);
        // Domain membership still filters keys, but rows sharing a key
        // can disagree on the residual, including after a spill.
        if (!dedup_exact && !join_ctx_->spec.residual_predicate) {
          const size_t ord = join_ctx_->semi_probe_domain->RowIndex(entry);
          if (join_ctx_->semi_kept_ordinals[ord] != 0U) {
            ++join_ctx_->semi_duplicate_keys_pruned;
            continue;
          }
          join_ctx_->semi_kept_ordinals[ord] = 1;
        }
      }
      if (dedup_exact && !join_ctx_->spec.residual_predicate &&
          !semi_seen_capped_) {
        if (!semi_seen_keys_) {
          semi_seen_keys_ = std::make_unique<PipelineJoinHashIndex>();
          semi_seen_keys_->Init(KeyMode::kBytes, 0);
        }
        ExtractedJoinKey sk =
            ExtractJoinKey(row, build_cols, KeyMode::kBytes, ValueType::kInt64,
                           &key_scratch_, ns, join_ctx_->any_null_safe);
        if (!sk.valid) {
          continue;
        }
        for (const slot_t c : build_cols) {
          if (c < row.Count()) {
            AppendKeyFoldTags(row[c], &key_scratch_);
          }
        }
        sk.hash = HashBytesKey(key_scratch_);
        if (semi_seen_keys_->Find(sk.hash, 0, key_scratch_) != kNil) {
          ++join_ctx_->semi_duplicate_keys_pruned;
          continue;
        }
        const size_t est = key_scratch_.size() + 48;
        const size_t cap = std::max<size_t>(serial_budget / 2, 32768);
        if ((serial_budget > 0 &&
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
    if (!partition_.Partitioned() && serial_budget > 0) {
      const size_t next_idx =
          BuildIndexBytes(join_ctx_->spec, join_ctx_->build_rows.size() + 1);
      if (WillAdd2Exceed(mem_bytes_, rb, next_idx, serial_budget)) {
        const size_t ab = rb > SIZE_MAX - next_idx ? SIZE_MAX : (rb + next_idx);
        const size_t needed =
            mem_bytes_ > SIZE_MAX - ab ? SIZE_MAX : (mem_bytes_ + ab);
        serial_budget = TryGrowBudget(ctx, needed, rb);
      }
    }
    RETURN_IF_FAIL(IngestBuildRow(
        join_ctx_->spec, join_ctx_->build_rows, join_ctx_->build_positions,
        mem_bytes_, serial_budget, join_ctx_->resident_grant_cache.get(),
        last_reported_peak_bytes_, partition_.Partitioned(), std::move(row),
        pos, rb, [&]() { return TransitionToSpill(ctx); },
        [&](Row&& srow) -> Status {
          auto& jc = *join_ctx_;
          const uint32_t bucket =
              BuildBucket(jc, srow, &key_scratch_, jc.grace_bloom);
          auto spill_bucket = [&](Row&& br) {
            const size_t budget = ActiveBudget(jc, ctx, serial_budget);
            jc.total_build_bytes += rb;
            return gb.Append(
                spill_grant_cache_.get(), bucket, std::move(br), pos, rb,
                GraceWriteBatchBytesFor(budget, bucket_writers_.size()),
                GraceTotalStagingCapFor(budget),
                ctx != nullptr ? &ctx->grant : nullptr);
          };
          if (bucket == 0 && hybrid_p0_active_) {
            return IngestBuildRow(
                join_ctx_->spec, jc.build_rows, jc.build_positions, mem_bytes_,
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
      mem_bytes_ + BuildIndexBytes(jc.spec, jc.build_rows.size()),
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
  size_t reserved_idx_bytes = 0;
  if (!partition_.Partitioned() && jc.resident_grant_cache != nullptr) {
    const size_t idx_bytes = BuildIndexBytes(
        spec, jc.BuildRowCount(),
        jc.build_rows.empty() && jc.build_tile && !jc.build_tile->Empty()
            ? KeyMode::kInt64
            : KeyMode::kBytes);
    const size_t cached = jc.resident_grant_cache->CachedBytes();
    const size_t alloc_bytes = idx_bytes > cached ? (idx_bytes - cached) : 0;
    const size_t needed_total =
        mem_bytes_ > SIZE_MAX - idx_bytes ? SIZE_MAX : (mem_bytes_ + idx_bytes);
    TryGrowBudget(ctx, needed_total, alloc_bytes);
    if (!jc.resident_grant_cache->Reserve(idx_bytes)) {
      RETURN_IF_FAIL(TransitionToSpill(ctx));
    } else {
      reserved_idx_bytes = idx_bytes;
    }
  }
  if (partition_.Partitioned()) {
    bool keep_p0 = false;
    if (hybrid_p0_active_) {
      const size_t p0_idx = BuildIndexBytes(spec, jc.build_rows.size());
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
      const GraceBucketRef gb{&bucket_writers_,           &bucket_batches_,
                              &bucket_batch_bytes_,       &bucket_tile_stages_,
                              &bucket_row_counts_,        &bucket_est_bytes_,
                              &bucket_total_batch_bytes_, &codec_scratch_};
      RETURN_IF_FAIL(
          gb.FinishBuckets(ctx, spill_grant_cache_.get(), &jc.build_buckets));
    }
    ResetCache(spill_grant_cache_);
    if (spec.dynamic_filter && !spec.bypass_optional_rf) {
      auto& bloom = jc.grace_bloom;
      if (bloom.words) {
        size_t set = 0;
        for (size_t i = 0; i < bloom.count; ++i)
          set += std::popcount(bloom.words[i]);
        if (set >= 56 * bloom.count) bloom = {};
      }
      jc.dynamic_filter_description =
          bloom.words ? "grace_bloom bytes=" +
                            std::to_string(bloom.count * sizeof(uint64_t))
                      : "skipped=build_spilled";
    } else if (spec.bypass_optional_rf) {
      jc.dynamic_filter_description = "bypassed=l1a";
    }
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
      FinalizeResidentGuard(jc, consumer_guard_);
    } else {
      ReleaseCache(jc.resident_grant_cache.get());
    }
    jc.hybrid_p0_resident = keep_p0;
    consumer_guard_.reset();
    // Record root builds here, after Combine has merged all worker segments.
    // A resident hybrid bucket has no spill bytes.
    for (const auto& bucket : jc.build_buckets)
      OocQueryScope::RecordSpillPartition(bucket.encoded_bytes);
    jc.spilled = jc.finalized = true;
    return EmptySource("BuildSpilled");
  }

  jc.spilled = false;
  RefreshProbeMayPromoteCollation(jc);
  if (jc.build_rows.empty() && jc.build_tuples.has_value() &&
      !jc.build_tuples->Empty()) {
    ooc::TupleDataCollection merged = std::move(*jc.build_tuples);
    jc.build_tuples.reset();
    const size_t tuple_dop = (ctx != nullptr && ctx->permitted_dop > 1)
                                 ? ParallelWorkerCount(ctx->permitted_dop)
                                 : 1;
    // Finalize already holds `BuildIndexBytes` for the index this table
    // replaces (the reservation above succeeded or the build spilled).
    const size_t prepaid = jc.resident_grant_cache != nullptr
                               ? PipelineJoinHashIndex::EstimateFixedBytes(
                                     merged.RowCount(), KeyMode::kBytes)
                               : 0U;
    // P3-1a slice words (16 B per build row and binary VARCHAR key) are
    // charged with the table; offer the budget that growth first. A denied
    // reservation still falls back to the INT64-only slab layout.
    if (const size_t nslice = TupleSliceKeyCount(jc, merged.Layout());
        ctx != nullptr && jc.resident_grant_cache != nullptr && nslice > 0U &&
        merged.RowCount() <= SIZE_MAX / (32U * nslice)) {
      const size_t extra = merged.RowCount() * 16U * nslice;
      const size_t base =
          mem_bytes_ > SIZE_MAX - prepaid ? SIZE_MAX : mem_bytes_ + prepaid;
      TryGrowBudget(ctx, base > SIZE_MAX - extra ? SIZE_MAX : base + extra,
                    extra);
    }
    RETURN_IF_FAIL(BuildTupleJoinIndexFromCollection(ctx, jc, std::move(merged),
                                                     tuple_dop, prepaid));
    if (jc.tuple_index_ready) {
      jc.finalized = true;
      RuntimeFilterBuilder builder(0);
      RETURN_IF_FAIL(PublishDynamicFilters(ctx, jc, false, Vt::kNull, builder));
      if (KeepBuildUnmatched(spec)) {
        const size_t bn = jc.build_tuple_ptrs.size();
        jc.build_matched.assign(bn, 0);
      }
      const size_t final_budget = budget_bytes_.load(std::memory_order_acquire);
      RETURN_IF_FAIL(BuildDictCodeJoinIndex(ctx, jc, &build_dict_, &mem_bytes_,
                                            final_budget));
      RETURN_IF_FAIL(
          BuildCompositeDictIndex(ctx, jc, &mem_bytes_, final_budget));
      MaybeBuildSurrogateDimTable(ctx, jc);
      FinalizeResidentGuard(jc, consumer_guard_);
      return EmptySource("BuildComplete");
    }
    RETURN_IF_FAIL(EnsureBuildRowsMaterialized(jc));
  }
  if (jc.build_rows.empty() && jc.build_tile.has_value() &&
      !jc.build_tile->Empty()) {
    const TileView& btile = *jc.build_tile;
    const size_t bn = btile.Size();
    const ValueType kt = BuildSchema(spec).GetColumn(bcols[0]).Type();
    jc.key_mode = KeyMode::kInt64;
    jc.int_key_type = kt;
    const bool rf_kind_ok = AllowsProbeDynamicFilter(spec);
    const bool collect_rf = !spec.bypass_optional_rf && spec.dynamic_filter &&
                            !jc.any_null_safe && rf_kind_ok &&
                            bcols.size() == 1 && ProbeCols(spec).size() == 1;
    RuntimeFilterBuilder rf_builder =
        collect_rf ? MakeJoinRuntimeFilterBuilder(ctx, jc, bn)
                   : RuntimeFilterBuilder(0);
    const bool small_rf = !spec.bypass_optional_rf &&
                          spec.kind == JoinKind::kInner && !jc.any_null_safe &&
                          bn <= kSmallBuildThreshold && bcols.size() == 1;
    size_t small_distinct = 0;
    const bool existence_only = !jc.any_null_safe && bcols.size() == 1 &&
                                ProbeCols(spec).size() == 1 &&
                                IsExistenceDedupEligible(spec);
    const size_t parallel_dop = (ctx != nullptr && ctx->permitted_dop > 1)
                                    ? ParallelWorkerCount(ctx->permitted_dop)
                                    : 1;
    const bool parallel_build = !small_rf && bn >= 8192 && parallel_dop > 1;
    RETURN_IF_FAIL(jc.hash_index.BuildInt64Parallel(
        btile, bcols[0], parallel_build ? parallel_dop : 1,
        collect_rf ? &rf_builder : nullptr, ctx, existence_only,
        &jc.build_has_null_key, small_rf ? &small_distinct : nullptr,
        /*reverse_insert=*/!parallel_build, mem_bytes_, reserved_idx_bytes));
    jc.finalized = true;
    jc.small_build_runtime_filter = small_rf;
    jc.small_build_distinct_keys = small_distinct;
    RETURN_IF_FAIL(PublishDynamicFilters(ctx, jc, collect_rf, kt, rf_builder));
    if (KeepBuildUnmatched(spec)) {
      jc.build_matched.assign(bn, 0);
    }
    MaybeBuildSurrogateDimTable(ctx, jc);
    FinalizeResidentGuard(jc, consumer_guard_);
    return EmptySource("BuildComplete");
  }
  Vt first_t = Vt::kNull;
  ASSIGN_OR_RETURN(
      bool, all_same_int,
      DetectInt64KeyMode(ctx, jc.build_rows, bcols, jc.any_null_safe,
                         &jc.key_mode, &jc.int_key_type, &first_t));
  const bool rf_kind_ok = AllowsProbeDynamicFilter(spec);
  const bool collect_rf = !spec.bypass_optional_rf && spec.dynamic_filter &&
                          !jc.any_null_safe && rf_kind_ok &&
                          bcols.size() == 1 && ProbeCols(spec).size() == 1 &&
                          all_same_int;
  RuntimeFilterBuilder rf_builder =
      collect_rf ? MakeJoinRuntimeFilterBuilder(ctx, jc, jc.build_rows.size())
                 : RuntimeFilterBuilder(0);
  const bool small_rf =
      !spec.bypass_optional_rf && spec.kind == JoinKind::kInner &&
      !jc.any_null_safe && !jc.build_rows.empty() &&
      jc.build_rows.size() <= kSmallBuildThreshold && bcols.size() == 1;
  size_t small_distinct = 0;
  const size_t parallel_dop = (ctx != nullptr && ctx->permitted_dop > 1)
                                  ? ParallelWorkerCount(ctx->permitted_dop)
                                  : 1;
  const bool dedup_existence = IsExistenceDedupEligible(spec);
  if (jc.key_mode == KeyMode::kInt64 && !small_rf && !jc.any_null_safe &&
      bcols.size() == 1 && jc.build_rows.size() >= 8192 && parallel_dop > 1) {
    const bool existence_only = dedup_existence && ProbeCols(spec).size() == 1;
    RETURN_IF_FAIL(jc.hash_index.BuildInt64Parallel(
        jc.build_rows, bcols[0], parallel_dop,
        collect_rf ? &rf_builder : nullptr, ctx, existence_only,
        &jc.build_has_null_key, /*distinct_out=*/nullptr,
        /*reverse_insert=*/false, mem_bytes_, reserved_idx_bytes));
  } else {
    if (collect_rf) {
      rf_builder.Reserve(jc.build_rows.size());
    }
    uint64_t dedup_dropped = 0;
    const JoinSide side = SideOf(jc);
    RETURN_IF_FAIL(BuildHashIndexWithCallback(
        ctx, side, &key_scratch_,
        [&](size_t idx, const Row& row, const ExtractedJoinKey& k,
            std::string_view bk) {
          if (k.valid) {
            if (dedup_existence && IsDuplicateExistenceKey(side, k, bk, row)) {
              ++dedup_dropped;
              return;
            }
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
    if (ctx != nullptr && dedup_dropped > 0U) {
      ctx->r14_dedup_dropped_rows.fetch_add(dedup_dropped,
                                            std::memory_order_relaxed);
    }
  }
  jc.finalized = true;
  jc.small_build_runtime_filter = small_rf;
  jc.small_build_distinct_keys = small_distinct;
  RETURN_IF_FAIL(
      PublishDynamicFilters(ctx, jc, collect_rf, first_t, rf_builder));
  if (KeepBuildUnmatched(spec)) {
    const size_t n = jc.build_rows.size();
    jc.build_matched.assign(n, 0);
  }
  const size_t final_budget = budget_bytes_.load(std::memory_order_acquire);
  RETURN_IF_FAIL(TryBuildColumnarBuildChunk(ctx, jc, mem_bytes_));
  RETURN_IF_FAIL(TryBuildTupleJoinIndex(ctx, jc, mem_bytes_, final_budget));
  RETURN_IF_FAIL(
      BuildDictCodeJoinIndex(ctx, jc, &build_dict_, &mem_bytes_, final_budget));
  RETURN_IF_FAIL(BuildCompositeDictIndex(ctx, jc, &mem_bytes_, final_budget));
  MaybeBuildSurrogateDimTable(ctx, jc);
  FinalizeResidentGuard(jc, consumer_guard_);
  return EmptySource("BuildComplete");
}

// --- OocTransferFilterBuildSink ---

OocTransferFilterBuildSink::OocTransferFilterBuildSink(
    std::vector<slot_t> src_key_slots, std::vector<ValueType> key_types,
    std::string label, std::vector<size_t> key_est_ndv, size_t src_est_rows,
    bool allow_dynamic_bypass)
    : src_key_slots_(std::move(src_key_slots)),
      key_types_(std::move(key_types)),
      label_(std::move(label)),
      key_est_ndv_(std::move(key_est_ndv)),
      src_est_rows_(src_est_rows),
      allow_dynamic_bypass_(allow_dynamic_bypass) {}

OocTransferFilterBuildSink::~OocTransferFilterBuildSink() {
  for (WorkerState& w : workers_) {
    ClearWorkerState(&w);
  }
  workers_.clear();
  consumer_guard_.reset();
}

void OocTransferFilterBuildSink::AddTarget(
    std::shared_ptr<PipelineSource> target, std::vector<slot_t> slots) {
  if (target && slots.size() == src_key_slots_.size() &&
      slots.size() == key_types_.size() &&
      std::ranges::find(targets_, target, &Target::source) == targets_.end()) {
    targets_.push_back({std::move(target), std::move(slots)});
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

void OocTransferFilterBuildSink::ClearWorkerState(WorkerState* w) noexcept {
  for (auto& col : w->columns) {
    FreeContainer(col.int_keys);
    FreeContainer(col.str_keys);
    col.bloom.reset();
  }
  FreeContainer(w->tuple_keys);
  w->tuple_bloom.reset();
  w->mem_bytes = 0;
  ReleaseCache(CachePtr(w->grant_cache));
  w->grant_cache.reset();
}

void OocTransferFilterBuildSink::ReleaseWorkerExactMem(WorkerState* w,
                                                       size_t bytes) noexcept {
  const size_t drop = std::min(w->mem_bytes, bytes);
  w->mem_bytes -= drop;
  if (w->grant_cache.has_value() && drop > 0) {
    w->grant_cache->Release(drop);
  }
}

void OocTransferFilterBuildSink::DemoteColumnIntToBloom(
    PipelineContext* ctx, WorkerState* w, size_t col_idx,
    WorkerColumnState* col) noexcept {
  if (col->int_overflowed) {
    return;
  }
  const size_t freed = col->int_keys.capacity() * sizeof(int64_t);
  std::vector<int64_t> drained;
  drained.swap(col->int_keys);
  ReleaseWorkerExactMem(w, freed);
  if (w->grant_cache.has_value()) {
    w->grant_cache->FlushUnusedCache();
  }
  col->int_overflowed = true;
  const ColumnMeta& meta = column_metas_[col_idx];
  if (col->bloom_failed || col->bloom != nullptr || meta.bloom_max_bytes == 0) {
    return;
  }
  // split_block=false enables RuntimeFilterGroup's inline blocked_bloom_only_
  // fast path for INT64/DATE keys.
  auto bb = BlockedBloomRuntimeFilter::CreateBudgeted(
      meta.bloom_expected_keys, meta.bloom_max_bytes,
      ctx != nullptr ? &ctx->grant : nullptr, /*split_block=*/false);
  if (bb == nullptr) {
    col->bloom_failed = true;
    return;
  }
  for (const int64_t k : drained) {
    bb->Insert(k);
  }
  col->bloom = std::move(bb);
}

void OocTransferFilterBuildSink::DemoteColumnStrToBloom(
    PipelineContext* ctx, WorkerState* w, size_t col_idx,
    WorkerColumnState* col) noexcept {
  if (col->str_overflowed) {
    return;
  }
  size_t freed = 0;
  for (const std::string& s : col->str_keys) {
    freed += s.capacity() + 48;
  }
  std::unordered_set<std::string> drained;
  drained.swap(col->str_keys);
  ReleaseWorkerExactMem(w, freed);
  if (w->grant_cache.has_value()) {
    w->grant_cache->FlushUnusedCache();
  }
  col->str_overflowed = true;
  const ColumnMeta& meta = column_metas_[col_idx];
  if (col->bloom_failed || col->bloom != nullptr || meta.bloom_max_bytes == 0) {
    return;
  }
  auto bb = BlockedBloomRuntimeFilter::CreateBudgeted(
      meta.bloom_expected_keys, meta.bloom_max_bytes,
      ctx != nullptr ? &ctx->grant : nullptr, /*split_block=*/true);
  if (bb == nullptr) {
    col->bloom_failed = true;
    return;
  }
  const bool ci_fold = (meta.type == ValueType::kVarChar);
  for (const std::string& s : drained) {
    bb->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(s, ci_fold));
  }
  col->bloom = std::move(bb);
}

void OocTransferFilterBuildSink::DemoteTupleToBloom(PipelineContext* ctx,
                                                    WorkerState* w) noexcept {
  if (w->tuple_overflowed) {
    return;
  }
  size_t freed = 0;
  for (const std::string& s : w->tuple_keys) {
    freed += s.size() + 48;
  }
  std::unordered_set<std::string> drained;
  drained.swap(w->tuple_keys);
  ReleaseWorkerExactMem(w, freed);
  if (w->grant_cache.has_value()) {
    w->grant_cache->FlushUnusedCache();
  }
  w->tuple_overflowed = true;
  if (w->tuple_bloom_failed || w->tuple_bloom != nullptr ||
      tuple_bloom_max_bytes_ == 0) {
    return;
  }
  auto bb = BlockedBloomRuntimeFilter::CreateBudgeted(
      tuple_expected_keys_, tuple_bloom_max_bytes_,
      ctx != nullptr ? &ctx->grant : nullptr, /*split_block=*/true);
  if (bb == nullptr) {
    w->tuple_bloom_failed = true;
    return;
  }
  for (const std::string& s : drained) {
    bb->InsertHash(
        BlockedBloomRuntimeFilter::HashBytesKey(s, /*case_insensitive=*/false));
  }
  w->tuple_bloom = std::move(bb);
}

void OocTransferFilterBuildSink::SpillWorkerExactSets(PipelineContext* ctx,
                                                      WorkerState* w) noexcept {
  for (size_t ci = 0; ci < w->columns.size(); ++ci) {
    auto& col = w->columns[ci];
    if (!col.int_keys.empty()) {
      DemoteColumnIntToBloom(ctx, w, ci, &col);
    }
    if (!col.str_keys.empty()) {
      DemoteColumnStrToBloom(ctx, w, ci, &col);
    }
  }
  if (!w->tuple_keys.empty()) {
    DemoteTupleToBloom(ctx, w);
  }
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
  const size_t n = std::min(src_key_slots_.size(), key_types_.size());
  column_metas_.clear();
  column_metas_.reserve(n);
  bool all_init_ok = n >= 2;
  for (size_t i = 0; i < n; ++i) {
    const ValueType vt = key_types_[i];
    const bool is_tuple_compat = IsIntOrDate(vt) || vt == ValueType::kVarChar;
    const bool compat =
        is_tuple_compat || vt == ValueType::kDouble || IsByteLikeRfType(vt);
    all_init_ok &= is_tuple_compat;
    column_metas_.push_back({src_key_slots_[i], vt, compat});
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
  const size_t pwb =
      PipelineContext::WorkerBudgetBytes(budget_bytes_, worker_count_);
  const size_t bloom_denom = std::max<size_t>(
      1, column_metas_.size() + static_cast<size_t>(track_tuple_));
  // Deterministic per-column bloom sizing across workers so MergeOr matches.
  // Divide directly (avoiding WorkerBudgetBytes' 16 KiB floor on tiny grants
  // and preventing overflow via division-before-multiply), keeping half the
  // operator budget for exact-set buffering and finalize scratch. Also bound
  // per-worker ConsumeTile Blooms so aggregate footprint stays within
  // kMaxRptBloomBytes (with a 256 KiB per-worker floor) instead of replicating
  // a full 4 MiB Bloom per worker and thrashing L2/L3; Finalize still uses the
  // full kMaxRptBloomBytes when workers stay in exact sets.
  constexpr size_t kMinPerWorkerRptBloomBytes = size_t{256} << 10;
  const size_t aggregate_worker_cap =
      std::max(kMinPerWorkerRptBloomBytes, kMaxRptBloomBytes / worker_count_);
  const size_t worker_bloom_share =
      budget_bytes_ / worker_count_ / bloom_denom / 2;
  // A zero operator budget means unlimited (the OOC sink convention), so it
  // keeps the aggregate per-worker cap instead of disabling every Bloom.
  const auto budget_bounded_cap = [&](size_t worker_cap) {
    return (ctx == nullptr || budget_bytes_ == 0)
               ? ClampRptBloomBudgetBytes(worker_cap)
               : ClampRptBloomBudgetBytes(
                     std::min(worker_bloom_share, worker_cap));
  };
  const size_t col_cap = budget_bounded_cap(aggregate_worker_cap);
  // Above 8 workers the aggregate cap shrinks each worker's Bloom below the
  // 8-worker size, so a key set that 8 workers would publish saturates and
  // loses its exact-set overflow fallback. Such a key set may use the
  // 8-worker cap instead, still bounded by the worker's budget share. These
  // Blooms are only allocated on overflow and are charged to ctx->grant.
  constexpr size_t kOverflowFallbackWorkers = 8;
  const size_t overflow_cap = std::max(
      col_cap,
      budget_bounded_cap(kMaxRptBloomBytes / kOverflowFallbackWorkers));
  // Bloom bytes for `keys`: `col_cap` unless the estimate saturates it, then
  // `overflow_cap` unless that saturates too (0 = no Bloom).
  const auto bloom_bytes_for = [&](size_t keys, bool known_expected,
                                   bool split_block) -> size_t {
    for (const size_t cap : {col_cap, overflow_cap}) {
      if (cap > 0 && (!known_expected ||
                      EstimatedBlockedBloomFpr(keys, cap, split_block) <=
                          BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr)) {
        return BlockedBloomRuntimeFilter::BoundedBytesForKeys(keys, cap,
                                                              split_block);
      }
    }
    return 0;
  };
  const size_t fallback_keys = std::max<size_t>(1, (col_cap / 3) * 2);
  bool all_ndv_known = !column_metas_.empty();
  size_t tuple_ndv_prod = 1;
  for (size_t i = 0; i < column_metas_.size(); ++i) {
    ColumnMeta& meta = column_metas_[i];
    size_t ndv = i < key_est_ndv_.size() ? key_est_ndv_[i] : 0;
    if (src_est_rows_ > 0 && ndv > src_est_rows_) {
      ndv = src_est_rows_;
    }
    meta.est_ndv = ndv;
    if (ndv > 0) {
      tuple_ndv_prod = ndv > (std::numeric_limits<size_t>::max() /
                              std::max<size_t>(1, tuple_ndv_prod))
                           ? std::numeric_limits<size_t>::max()
                           : tuple_ndv_prod * ndv;
    } else {
      all_ndv_known = false;
    }
    const bool known_expected = ndv > 0 || src_est_rows_ > 0;
    meta.bloom_expected_keys =
        ndv > 0 ? ndv : (src_est_rows_ > 0 ? src_est_rows_ : fallback_keys);
    // INT64/DATE/DOUBLE keys demote to the register-blocked layout.
    const bool split_block =
        !IsIntOrDate(meta.type) && meta.type != ValueType::kDouble;
    meta.bloom_max_bytes =
        bloom_bytes_for(meta.bloom_expected_keys, known_expected, split_block);
  }
  if (track_tuple_ && col_cap > 0) {
    size_t expected = all_ndv_known ? tuple_ndv_prod : src_est_rows_;
    const bool known_expected = expected > 0;
    if (!known_expected) {
      expected = fallback_keys;
    } else if (src_est_rows_ > 0 && expected > src_est_rows_) {
      expected = src_est_rows_;
    }
    tuple_expected_keys_ = expected;
    tuple_bloom_max_bytes_ = bloom_bytes_for(
        tuple_expected_keys_, known_expected, /*split_block=*/true);
  } else {
    tuple_expected_keys_ = 0;
    tuple_bloom_max_bytes_ = 0;
  }
  InitWorkers(workers_, worker_count_, pwb,
              ComputeOocGrantRefillBytes(pwb, 16384));
  rows_consumed_ = keys_published_ = targets_attached_ = 0;
  filter_description_.clear();
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::OnSpillRequested(PipelineContext* ctx) {
  for (WorkerState& w : workers_) {
    if (w.initialized) {
      SpillWorkerExactSets(ctx, &w);
    }
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::OnSpillRequested(PipelineContext* ctx,
                                                    size_t worker_id) {
  if (worker_id < workers_.size() && workers_[worker_id].initialized) {
    SpillWorkerExactSets(ctx, &workers_[worker_id]);
  }
  return Status::kSuccess;
}

Status OocTransferFilterBuildSink::ConsumeTile(PipelineContext* ctx,
                                               size_t worker_id,
                                               const TileView& input) {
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
  const uint32_t n_rows = input.Size();
  const size_t n_cols = input.ColumnCount();
  w.rows_consumed += n_rows;

  const size_t num_key_cols = column_metas_.size();
  std::vector<const TileColumnView*> col_vecs(num_key_cols, nullptr);
  std::vector<const int64_t*> int_ptrs(num_key_cols, nullptr);
  std::vector<const StringSlice*> str_ptrs(num_key_cols, nullptr);
  auto obs_int = [&](size_t ci, WorkerColumnState& col, int64_t kv,
                     bool update_minmax) {
    if (update_minmax) {
      UpdateMinMax(col.has_minmax, col.lo, col.hi, kv);
    }
    if (col.int_overflowed) {
      if (col.bloom != nullptr) {
        col.bloom->Insert(kv);
      }
      return;
    }
    if (col.int_keys.size() >= col.int_key_cap) {
      DemoteColumnIntToBloom(ctx, &w, ci, &col);
      if (col.bloom != nullptr) {
        col.bloom->Insert(kv);
      }
    } else if (!ReserveWorkerBytes(&w, VecGrowthBytes(col.int_keys))) {
      SpillWorkerExactSets(ctx, &w);
      if (!col.int_overflowed) {
        DemoteColumnIntToBloom(ctx, &w, ci, &col);
      }
      if (col.bloom != nullptr) {
        col.bloom->Insert(kv);
      }
    } else {
      col.int_keys.push_back(kv);
    }
  };
  auto obs_str = [&](size_t ci, WorkerColumnState& col, std::string_view sv,
                     bool ci_fold) -> bool {
    if (col.str_overflowed) {
      if (col.bloom != nullptr) {
        col.bloom->InsertHash(
            BlockedBloomRuntimeFilter::HashBytesKey(sv, ci_fold));
        return true;
      }
      return false;
    }
    if (col.str_keys.size() >=
        StringRuntimeFilterBuilder::kMaxTrackedStringKeys) {
      DemoteColumnStrToBloom(ctx, &w, ci, &col);
      if (col.bloom != nullptr) {
        col.bloom->InsertHash(
            BlockedBloomRuntimeFilter::HashBytesKey(sv, ci_fold));
        return true;
      }
      return false;
    }
    std::string key_str(sv);
    if (!col.str_keys.contains(key_str)) {
      if (!ReserveWorkerBytes(&w, key_str.capacity() + 48)) {
        SpillWorkerExactSets(ctx, &w);
        if (!col.str_overflowed) {
          DemoteColumnStrToBloom(ctx, &w, ci, &col);
        }
        if (col.bloom != nullptr) {
          col.bloom->InsertHash(
              BlockedBloomRuntimeFilter::HashBytesKey(sv, ci_fold));
          return true;
        }
        return false;
      }
      col.str_keys.insert(std::move(key_str));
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
    const TileColumnView& cv = input.Col(meta.src_slot);
    col_vecs[ci] = &cv;
    const bool is_int = IsIntOrDate(meta.type);
    if (is_int && IsDirectIntCol(cv, meta.type)) {
      const int64_t* data = cv.As<int64_t>();
      int_ptrs[ci] = data;
      for (uint32_t r = 0; r < n_rows; ++r) {
        const uint32_t pr = input.MapRow(r);
        if (pr == kNullRowIndex || cv.IsNullPhysical(pr)) {
          col.saw_null = true;
        } else {
          obs_int(ci, col, data[pr], /*update_minmax=*/true);
        }
      }
      continue;
    }
    if (meta.type == Vt::kDouble && cv.logical_type == Vt::kDouble &&
        !cv.is_heterogeneous && cv.encoding == TileEncoding::kFlat &&
        cv.phys_type.kind == PhysTypeKind::kF64 && cv.data != nullptr) {
      const double* ddata = cv.As<double>();
      for (uint32_t r = 0; r < n_rows; ++r) {
        const uint32_t pr = input.MapRow(r);
        if (pr == kNullRowIndex || cv.IsNullPhysical(pr)) {
          col.saw_null = true;
        } else if (const auto kv = CanonicalDoubleTransferKey(ddata[pr])) {
          obs_int(ci, col, *kv, /*update_minmax=*/false);
        }
      }
      continue;
    }
    if (meta.type == Vt::kVarChar && IsDirectStrCol(cv)) {
      const StringSlice* sdata = cv.As<StringSlice>();
      str_ptrs[ci] = sdata;
      if (col.str_overflowed && col.bloom == nullptr) {
        continue;
      }
      for (uint32_t r = 0; r < n_rows; ++r) {
        const uint32_t pr = input.MapRow(r);
        if (pr == kNullRowIndex || cv.IsNullPhysical(pr)) {
          col.saw_null = true;
        } else if (!obs_str(ci, col, sdata[pr].View(),
                            /*ci_fold=*/true)) {
          break;
        }
      }
      continue;
    }
    const bool is_memcmp = IsMemcomparableByteRfType(meta.type);
    for (uint32_t r = 0; r < n_rows; ++r) {
      const Value v = input.ValueAt(meta.src_slot, r);
      if (v.IsNull()) {
        col.saw_null = true;
      } else if (is_int && !v.IsUnsigned() && v.type == meta.type) {
        obs_int(ci, col, v.value.int_value, /*update_minmax=*/true);
      } else if (meta.type == Vt::kDouble && v.type == Vt::kDouble) {
        if (const auto kv = CanonicalDoubleTransferKey(v.value.double_value)) {
          obs_int(ci, col, *kv, /*update_minmax=*/false);
        }
      } else if (meta.type == Vt::kVarChar && v.type == Vt::kVarChar) {
        (void)obs_str(ci, col, v.value.varchar_value, /*ci_fold=*/true);
      } else if (meta.type == Vt::kBytes && v.type == Vt::kBytes) {
        (void)obs_str(ci, col, v.value.varchar_value, /*ci_fold=*/false);
      } else if (is_memcmp && v.type == meta.type) {
        if ((meta.type == Vt::kTimestamp || meta.type == Vt::kDatetime) &&
            !v.value.timestamp_value.IsValid()) {
          col.compatible = false;
          break;
        }
        std::array<char, 1 + std::max(kTimestampSerializedSize,
                                      kIntervalSerializedSize)>
            buf{};
        const size_t len = v.EncodeMemcomparableFormatTo(buf.data());
        (void)obs_str(ci, col, std::string_view(buf.data(), len),
                      /*ci_fold=*/false);
      } else {
        col.compatible = false;
        break;
      }
    }
  }

  if (track_tuple_ && w.tuple_compatible &&
      (!w.tuple_overflowed || w.tuple_bloom != nullptr)) {
    for (size_t ci = 0; ci < num_key_cols; ++ci) {
      if (!w.columns[ci].compatible || col_vecs[ci] == nullptr) {
        w.tuple_compatible = false;
        FreeContainer(w.tuple_keys);
        w.tuple_bloom.reset();
        break;
      }
    }
    for (uint32_t r = 0; w.tuple_compatible && r < n_rows; ++r) {
      RETURN_IF_FAIL(PollCancel(ctx, r));
      if (!w.tuple_overflowed &&
          (w.rows_consumed >
               StringRuntimeFilterBuilder::kMaxTrackedStringKeys ||
           w.tuple_keys.size() >=
               StringRuntimeFilterBuilder::kMaxTrackedStringKeys)) {
        DemoteTupleToBloom(ctx, &w);
        if (w.tuple_bloom == nullptr) {
          break;
        }
      }
      const uint32_t pr = input.MapRow(r);
      w.tuple_scratch.clear();
      bool any_null = false;
      for (size_t ci = 0; ci < num_key_cols; ++ci) {
        const TileColumnView* cv = col_vecs[ci];
        if (pr == kNullRowIndex) {
          any_null = true;
          break;
        }
        if (int_ptrs[ci] != nullptr || str_ptrs[ci] != nullptr) {
          if (cv->IsNullPhysical(pr)) {
            any_null = true;
            break;
          }
          if (int_ptrs[ci] != nullptr) {
            AppendTupleKeyInt64(&w.tuple_scratch, int_ptrs[ci][pr]);
          } else {
            AppendTupleKeyString(&w.tuple_scratch, str_ptrs[ci][pr].View(),
                                 true);
          }
        } else if (!AppendTupleKeyValue(cv->ValueAtPhysical(pr),
                                        column_metas_[ci].type,
                                        &w.tuple_scratch, &any_null)) {
          w.tuple_compatible = false;
          break;
        } else if (any_null) {
          break;
        }
      }
      if (!w.tuple_compatible) {
        FreeContainer(w.tuple_keys);
        w.tuple_bloom.reset();
        break;
      }
      if (any_null) {
        w.tuple_saw_null = true;
      } else if (w.tuple_bloom != nullptr) {
        w.tuple_bloom->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(
            w.tuple_scratch, /*case_insensitive=*/false));
      } else if (!w.tuple_keys.contains(w.tuple_scratch)) {
        if (!ReserveWorkerBytes(&w, w.tuple_scratch.size() + 48)) {
          DemoteTupleToBloom(ctx, &w);
          if (w.tuple_bloom != nullptr) {
            w.tuple_bloom->InsertHash(BlockedBloomRuntimeFilter::HashBytesKey(
                w.tuple_scratch, /*case_insensitive=*/false));
          } else {
            break;
          }
        } else {
          w.tuple_keys.insert(w.tuple_scratch);
        }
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

namespace {

constexpr size_t kRptParallelMinKeys = 8192;
constexpr size_t kRptParallelMinMergeWords = size_t{32} << 10;
constexpr size_t kRptMinWordsPerStripe = 4096;
constexpr size_t kRptMergeTileWords = 1024;
constexpr size_t kRptParallelMinFreeStrings = 2048;
constexpr size_t kRptDefaultRadixBatch = 32768;
constexpr size_t kRptMinRadixBatch = 1024;
constexpr size_t kRptMaxRadixScratchBytes = size_t{8} << 20;

[[nodiscard]] constexpr size_t RptSatAdd(size_t a, size_t b) noexcept {
  return a > std::numeric_limits<size_t>::max() - b
             ? std::numeric_limits<size_t>::max()
             : a + b;
}

[[nodiscard]] constexpr size_t RptCeilDiv(size_t a, size_t b) noexcept {
  return (a / b) + (a % b != 0 ? size_t{1} : size_t{0});
}

struct alignas(64) RptAlignedCount {
  size_t value{0};
};

struct alignas(64) RptAlignedStatus {
  Status status{Status::kSuccess};
};

// Budget-accounted radix scratch for atomic-free parallel Bloom / dense-bitmap
// population. `cache` precedes all containers so heap memory is always freed
// before the grant reservation is released.
struct RptRadixScratch {
  QueryMemoryGrant::LocalBatchCache cache;
  bool has_grant{false};
  std::vector<uint64_t> buf;
  std::vector<uint32_t> counts;
  std::vector<uint32_t> cursor;

  explicit RptRadixScratch(QueryMemoryGrant* grant) noexcept
      : cache(grant, /*refill_bytes=*/0), has_grant(grant != nullptr) {}
  RptRadixScratch(const RptRadixScratch&) = delete;
  RptRadixScratch& operator=(const RptRadixScratch&) = delete;
  ~RptRadixScratch() { Reset(); }

  void Reset() noexcept {
    FreeContainer(cursor);
    FreeContainer(counts);
    FreeContainer(buf);
    cache.ReleaseAll();
  }

  [[nodiscard]] bool TryAllocate(size_t num_shards, size_t num_parts,
                                 size_t batch, size_t slots_per_key) noexcept {
    Reset();
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    if (num_shards == 0 || num_parts == 0 || batch == 0 || slots_per_key == 0 ||
        num_parts > kMax - 1) {
      return false;
    }
    if (num_shards > kMax / batch) {
      return false;
    }
    const size_t shard_batch = num_shards * batch;
    if (shard_batch > kMax / slots_per_key) {
      return false;
    }
    const size_t buf_elems = shard_batch * slots_per_key;
    if (buf_elems > kMax / sizeof(uint64_t)) {
      return false;
    }
    const size_t buf_bytes = buf_elems * sizeof(uint64_t);
    const size_t pp1 = num_parts + 1;
    if (num_shards > kMax / pp1) {
      return false;
    }
    const size_t count_elems = num_shards * pp1;
    const size_t cursor_elems = num_shards * num_parts;
    if (count_elems > kMax / sizeof(uint32_t) ||
        cursor_elems > kMax / sizeof(uint32_t)) {
      return false;
    }
    const size_t count_bytes = count_elems * sizeof(uint32_t);
    const size_t cursor_bytes = cursor_elems * sizeof(uint32_t);
    if (count_bytes > kMax - cursor_bytes) {
      return false;
    }
    const size_t meta_bytes = count_bytes + cursor_bytes;
    if (buf_bytes > kMax - meta_bytes) {
      return false;
    }
    const size_t total_bytes = buf_bytes + meta_bytes;
    if (has_grant && !cache.Reserve(total_bytes)) {
      return false;
    }
    const Status st = RunAllocSafe([&]() {
      buf.resize(buf_elems);
      counts.assign(count_elems, 0U);
      cursor.resize(cursor_elems);
    });
    if (!st.ok()) {
      Reset();
      return false;
    }
    return true;
  }

  [[nodiscard]] bool TryAllocateAdaptive(size_t num_shards, size_t num_parts,
                                         size_t max_shard, size_t slots_per_key,
                                         size_t scratch_budget,
                                         size_t* out_batch) noexcept {
    if (num_shards == 0 || num_parts == 0 || max_shard == 0 ||
        slots_per_key == 0 || scratch_budget == 0) {
      return false;
    }
    const size_t per_item = slots_per_key * sizeof(uint64_t);
    const size_t cap = std::min(kRptMaxRadixScratchBytes, scratch_budget);
    if (num_shards > cap / per_item) {
      return false;
    }
    const size_t budget_batch = cap / per_item / num_shards;
    const size_t min_batch = std::min(max_shard, kRptMinRadixBatch);
    size_t batch = std::min({max_shard, kRptDefaultRadixBatch, budget_batch});
    while (batch >= min_batch && batch > 0) {
      if (TryAllocate(num_shards, num_parts, batch, slots_per_key)) {
        *out_batch = batch;
        return true;
      }
      batch /= 2;
    }
    return false;
  }
};

Status FirstErrorStatus(const std::vector<RptAlignedStatus>& statuses) {
  for (const RptAlignedStatus& entry : statuses) {
    RETURN_IF_FAIL(entry.status);
  }
  return Status::kSuccess;
}

std::vector<std::span<const int64_t>> SliceIntVectors(
    const std::vector<const std::vector<int64_t>*>& vecs, size_t total_keys,
    size_t dop) {
  std::vector<std::span<const int64_t>> shards;
  if (total_keys == 0 || vecs.empty()) {
    return shards;
  }
  const size_t target = std::max<size_t>(
      kRptMinRadixBatch, RptCeilDiv(total_keys, std::max<size_t>(1, dop)));
  for (const std::vector<int64_t>* vec : vecs) {
    const size_t n = vec->size();
    for (size_t off = 0; off < n; off += target) {
      shards.emplace_back(vec->data() + off, std::min(target, n - off));
    }
  }
  return shards;
}

StatusOr<size_t> ParallelPopcountWords(const PipelineContext* ctx,
                                       std::span<const uint64_t> words,
                                       size_t dop) {
  if (dop <= 1 || words.size() < kRptParallelMinMergeWords) {
    size_t total = 0;
    for (size_t i = 0; i < words.size(); ++i) {
      RETURN_IF_FAIL(PollCancel(ctx, i));
      total += static_cast<size_t>(std::popcount(words[i]));
    }
    return total;
  }
  const size_t tasks =
      std::min(dop, RptCeilDiv(words.size(), kRptMinWordsPerStripe));
  const size_t stride = RptCeilDiv(words.size(), tasks);
  std::vector<RptAlignedCount> pops(tasks);
  std::vector<RptAlignedStatus> statuses(tasks);
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  RETURN_IF_FAIL(RunParallelTasks(tasks, [&](size_t t) {
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
    const size_t beg = t * stride;
    const size_t end = std::min(words.size(), beg + stride);
    size_t local = 0;
    for (size_t i = beg; i < end; ++i) {
      if ((i & 4095U) == 0) {
        const Status st = CheckOocCancel(ctx);
        if (!st.ok()) {
          statuses[t].status = st;
          return;
        }
      }
      local += static_cast<size_t>(std::popcount(words[i]));
    }
    pops[t].value = local;
  }));
  RETURN_IF_FAIL(FirstErrorStatus(statuses));
  size_t total = 0;
  for (const RptAlignedCount& c : pops) {
    total += c.value;
  }
  return total;
}

void PrefixSumAndCopyCursor(uint32_t* cnt, uint32_t* cur,
                            size_t num_parts) noexcept {
  uint32_t running = 0;
  cnt[0] = 0;
  for (size_t p = 0; p < num_parts; ++p) {
    running += cnt[p + 1];
    cnt[p + 1] = running;
    cur[p] = cnt[p];
  }
}

Status RunBloomRadixPhase2(const PipelineContext* ctx, uint64_t* dst,
                           uint64_t block_mask, bool split_block,
                           size_t words_per_part, size_t num_shards,
                           size_t num_parts, size_t shard_stride,
                           size_t scat_offset, const RptRadixScratch& scratch,
                           bool popcount_final,
                           std::vector<RptAlignedCount>* part_pops,
                           std::vector<RptAlignedStatus>* p2_status,
                           int64_t deadline_ns) {
  const size_t pp1 = num_parts + 1;
  RETURN_IF_FAIL(RunParallelTasks(num_parts, [&](size_t p) {
    Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
    (*p2_status)[p].status = Status::kSuccess;
    size_t seen = 0;
    for (size_t s = 0; s < num_shards; ++s) {
      const uint32_t beg = scratch.counts[(s * pp1) + p];
      const uint32_t end = scratch.counts[(s * pp1) + p + 1];
      const uint64_t* sbuf =
          scratch.buf.data() + (s * shard_stride) + scat_offset;
      for (uint32_t j = beg; j < end; ++j) {
        if ((seen++ & 4095U) == 0) {
          const Status st = CheckOocCancel(ctx);
          if (!st.ok()) {
            (*p2_status)[p].status = st;
            return;
          }
        }
        BlockedBloomRuntimeFilter::InsertHashIntoBlocks(dst, block_mask,
                                                        split_block, sbuf[j]);
      }
    }
    if (popcount_final) {
      const size_t wb = p * words_per_part;
      const size_t we = wb + words_per_part;
      size_t local = 0;
      for (size_t i = wb; i < we; ++i) {
        local += static_cast<size_t>(std::popcount(dst[i]));
      }
      (*part_pops)[p].value = local;
    }
  }));
  return FirstErrorStatus(*p2_status);
}

Status InsertIntSpansIntoBloom(
    PipelineContext* ctx, BlockedBloomRuntimeFilter& bloom,
    const std::vector<std::span<const int64_t>>& shards, size_t total_keys,
    size_t dop, size_t scratch_budget, std::optional<size_t>* out_set_bits) {
  if (out_set_bits != nullptr) {
    out_set_bits->reset();
  }
  if (total_keys == 0) {
    return Status::kSuccess;
  }
  const std::span<uint64_t> dst_span = bloom.MutableBlocks();
  if (dst_span.empty()) {
    return Status::kSuccess;
  }
  uint64_t* dst = dst_span.data();
  const uint64_t block_mask = bloom.BlockMask();
  const bool split_block = bloom.IsSplitBlock();
  const size_t block_words =
      split_block ? BlockedBloomRuntimeFilter::kSplitBlockWords : size_t{1};
  const size_t num_blocks = static_cast<size_t>(block_mask) + 1;
  const size_t bloom_bytes = dst_span.size() * sizeof(uint64_t);
  const size_t num_parts = std::bit_floor(
      std::min(dop, bloom_bytes / BlockedBloomRuntimeFilter::kSplitBlockBytes));
  size_t max_shard = 0;
  for (const auto sp : shards) {
    max_shard = std::max(max_shard, sp.size());
  }
  RptRadixScratch scratch(ctx != nullptr ? &ctx->grant : nullptr);
  size_t batch = 0;
  std::vector<size_t> pos;
  std::vector<RptAlignedStatus> p1_status;
  std::vector<RptAlignedStatus> p2_status;
  std::vector<RptAlignedCount> part_pops;
  bool use_parallel =
      dop > 1 && total_keys >= kRptParallelMinKeys && num_parts >= 2 &&
      !shards.empty() &&
      scratch.TryAllocateAdaptive(shards.size(), num_parts, max_shard,
                                  /*slots_per_key=*/1, scratch_budget, &batch);
  if (use_parallel) {
    const Status alloc_st = RunAllocSafe([&]() {
      pos.assign(shards.size(), 0);
      p1_status.resize(shards.size());
      p2_status.resize(num_parts);
      part_pops.resize(num_parts);
    });
    if (!alloc_st.ok()) {
      scratch.Reset();
      use_parallel = false;
    }
  }
  if (!use_parallel) {
    size_t seen = 0;
    for (const auto sp : shards) {
      for (const int64_t k : sp) {
        RETURN_IF_FAIL(PollCancel(ctx, seen++));
        BlockedBloomRuntimeFilter::InsertHashIntoBlocks(
            dst, block_mask, split_block, BlockedBloomRuntimeFilter::MixKey(k));
      }
    }
    bloom.AddDistinctKeys(total_keys);
    return Status::kSuccess;
  }

  const unsigned part_shift = static_cast<unsigned>(
      std::countr_zero(num_blocks) - std::countr_zero(num_parts));
  const size_t words_per_part = (num_blocks / num_parts) * block_words;
  const size_t num_shards = shards.size();
  const size_t pp1 = num_parts + 1;
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  for (;;) {
    bool any_left = false;
    bool final_round = true;
    for (size_t s = 0; s < num_shards; ++s) {
      const size_t rem = shards[s].size() - pos[s];
      if (rem > 0) {
        any_left = true;
        if (rem > batch) {
          final_round = false;
        }
      }
    }
    if (!any_left) {
      break;
    }
    auto phase1 = [&](size_t s) {
      Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
      p1_status[s].status = Status::kSuccess;
      uint32_t* cnt = scratch.counts.data() + (s * pp1);
      std::fill(cnt, cnt + pp1, 0U);
      const size_t rem = shards[s].size() - pos[s];
      if (rem == 0) {
        return;
      }
      const size_t take = std::min(batch, rem);
      const int64_t* src = shards[s].data() + pos[s];
      for (size_t j = 0; j < take; ++j) {
        if ((j & 4095U) == 0) {
          const Status st = CheckOocCancel(ctx);
          if (!st.ok()) {
            p1_status[s].status = st;
            return;
          }
        }
        const uint64_t h = BlockedBloomRuntimeFilter::MixKey(src[j]);
        const size_t p =
            static_cast<size_t>(((h >> 32U) & block_mask) >> part_shift);
        ++cnt[p + 1];
      }
      uint32_t* cur = scratch.cursor.data() + (s * num_parts);
      PrefixSumAndCopyCursor(cnt, cur, num_parts);
      uint64_t* sbuf = scratch.buf.data() + (s * batch);
      for (size_t j = 0; j < take; ++j) {
        const uint64_t h = BlockedBloomRuntimeFilter::MixKey(src[j]);
        const size_t p =
            static_cast<size_t>(((h >> 32U) & block_mask) >> part_shift);
        sbuf[cur[p]++] = h;
      }
      pos[s] += take;
    };
    if (num_shards == 1) {
      phase1(0);
    } else {
      RETURN_IF_FAIL(RunParallelTasks(num_shards, phase1));
    }
    RETURN_IF_FAIL(FirstErrorStatus(p1_status));
    RETURN_IF_FAIL(RunBloomRadixPhase2(
        ctx, dst, block_mask, split_block, words_per_part, num_shards,
        num_parts, /*shard_stride=*/batch, /*scat_offset=*/0, scratch,
        final_round && out_set_bits != nullptr, &part_pops, &p2_status,
        deadline_ns));
  }
  if (out_set_bits != nullptr) {
    size_t total_pop = 0;
    for (const RptAlignedCount& c : part_pops) {
      total_pop += c.value;
    }
    *out_set_bits = total_pop;
  }
  bloom.AddDistinctKeys(total_keys);
  return Status::kSuccess;
}

Status InsertStringSetsIntoBloom(
    PipelineContext* ctx, BlockedBloomRuntimeFilter& bloom,
    const std::vector<const std::unordered_set<std::string>*>& sets,
    bool ci_fold, size_t total_keys, size_t dop, size_t scratch_budget,
    std::optional<size_t>* out_set_bits) {
  if (out_set_bits != nullptr) {
    out_set_bits->reset();
  }
  if (total_keys == 0) {
    return Status::kSuccess;
  }
  const std::span<uint64_t> dst_span = bloom.MutableBlocks();
  if (dst_span.empty()) {
    return Status::kSuccess;
  }
  uint64_t* dst = dst_span.data();
  const uint64_t block_mask = bloom.BlockMask();
  const bool split_block = bloom.IsSplitBlock();
  const size_t block_words =
      split_block ? BlockedBloomRuntimeFilter::kSplitBlockWords : size_t{1};
  const size_t num_blocks = static_cast<size_t>(block_mask) + 1;
  const size_t bloom_bytes = dst_span.size() * sizeof(uint64_t);
  const size_t num_parts = std::bit_floor(
      std::min(dop, bloom_bytes / BlockedBloomRuntimeFilter::kSplitBlockBytes));
  size_t max_shard = 0;
  for (const auto* sset : sets) {
    max_shard = std::max(max_shard, sset->size());
  }
  RptRadixScratch scratch(ctx != nullptr ? &ctx->grant : nullptr);
  size_t batch = 0;
  std::vector<std::unordered_set<std::string>::const_iterator> iters;
  std::vector<size_t> rem_vec;
  std::vector<RptAlignedStatus> p1_status;
  std::vector<RptAlignedStatus> p2_status;
  std::vector<RptAlignedCount> part_pops;
  bool use_parallel =
      dop > 1 && total_keys >= kRptParallelMinKeys && num_parts >= 2 &&
      !sets.empty() &&
      scratch.TryAllocateAdaptive(sets.size(), num_parts, max_shard,
                                  /*slots_per_key=*/2, scratch_budget, &batch);
  if (use_parallel) {
    const Status alloc_st = RunAllocSafe([&]() {
      iters.reserve(sets.size());
      rem_vec.reserve(sets.size());
      for (const auto* sset : sets) {
        iters.push_back(sset->begin());
        rem_vec.push_back(sset->size());
      }
      p1_status.resize(sets.size());
      p2_status.resize(num_parts);
      part_pops.resize(num_parts);
    });
    if (!alloc_st.ok()) {
      scratch.Reset();
      use_parallel = false;
    }
  }
  if (!use_parallel) {
    size_t seen = 0;
    for (const auto* sset : sets) {
      for (const std::string& s : *sset) {
        RETURN_IF_FAIL(PollCancel(ctx, seen++));
        BlockedBloomRuntimeFilter::InsertHashIntoBlocks(
            dst, block_mask, split_block,
            BlockedBloomRuntimeFilter::HashBytesKey(s, ci_fold));
      }
    }
    bloom.AddDistinctKeys(total_keys);
    return Status::kSuccess;
  }

  const unsigned part_shift = static_cast<unsigned>(
      std::countr_zero(num_blocks) - std::countr_zero(num_parts));
  const size_t words_per_part = (num_blocks / num_parts) * block_words;
  const size_t num_shards = sets.size();
  const size_t pp1 = num_parts + 1;
  const size_t shard_stride = batch * 2;
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
  for (;;) {
    bool any_left = false;
    bool final_round = true;
    for (size_t s = 0; s < num_shards; ++s) {
      if (rem_vec[s] > 0) {
        any_left = true;
        if (rem_vec[s] > batch) {
          final_round = false;
        }
      }
    }
    if (!any_left) {
      break;
    }
    auto phase1 = [&](size_t s) {
      Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
      p1_status[s].status = Status::kSuccess;
      uint32_t* cnt = scratch.counts.data() + (s * pp1);
      std::fill(cnt, cnt + pp1, 0U);
      const size_t rem = rem_vec[s];
      if (rem == 0) {
        return;
      }
      const size_t take = std::min(batch, rem);
      uint64_t* hbuf = scratch.buf.data() + (s * shard_stride);
      uint64_t* sbuf = hbuf + batch;
      auto it = iters[s];
      for (size_t j = 0; j < take; ++j, ++it) {
        if ((j & 4095U) == 0) {
          const Status st = CheckOocCancel(ctx);
          if (!st.ok()) {
            p1_status[s].status = st;
            return;
          }
        }
        const uint64_t h =
            BlockedBloomRuntimeFilter::HashBytesKey(*it, ci_fold);
        hbuf[j] = h;
        const size_t p =
            static_cast<size_t>(((h >> 32U) & block_mask) >> part_shift);
        ++cnt[p + 1];
      }
      iters[s] = it;
      rem_vec[s] = rem - take;
      uint32_t* cur = scratch.cursor.data() + (s * num_parts);
      PrefixSumAndCopyCursor(cnt, cur, num_parts);
      for (size_t j = 0; j < take; ++j) {
        const uint64_t h = hbuf[j];
        const size_t p =
            static_cast<size_t>(((h >> 32U) & block_mask) >> part_shift);
        sbuf[cur[p]++] = h;
      }
    };
    if (num_shards == 1) {
      phase1(0);
    } else {
      RETURN_IF_FAIL(RunParallelTasks(num_shards, phase1));
    }
    RETURN_IF_FAIL(FirstErrorStatus(p1_status));
    RETURN_IF_FAIL(RunBloomRadixPhase2(
        ctx, dst, block_mask, split_block, words_per_part, num_shards,
        num_parts, shard_stride, /*scat_offset=*/batch, scratch,
        final_round && out_set_bits != nullptr, &part_pops, &p2_status,
        deadline_ns));
  }
  if (out_set_bits != nullptr) {
    size_t total_pop = 0;
    for (const RptAlignedCount& c : part_pops) {
      total_pop += c.value;
    }
    *out_set_bits = total_pop;
  }
  bloom.AddDistinctKeys(total_keys);
  return Status::kSuccess;
}

StatusOr<bool> FinalizeBloomChecked(const PipelineContext* ctx,
                                    BlockedBloomRuntimeFilter& bloom,
                                    std::optional<size_t> fused_set_bits,
                                    size_t dop) {
  if (bloom.disabled() || bloom.Blocks().empty()) {
    bloom.Disable();
    return false;
  }
  size_t set_bits = 0;
  if (fused_set_bits.has_value()) {
    set_bits = *fused_set_bits;
  } else {
    ASSIGN_OR_RETURN(size_t, counted,
                     ParallelPopcountWords(ctx, bloom.Blocks(), dop));
    set_bits = counted;
  }
  return bloom.FinalizeWithSetBitsOrDisable(
      set_bits, BlockedBloomRuntimeFilter::kDefaultMaxPublishFpr);
}

template <typename InsertExtraFn>
StatusOr<std::unique_ptr<BlockedBloomRuntimeFilter>>
MergeAndFinalizeWorkerBlooms(
    const PipelineContext* ctx,
    const std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>*>& bloom_slots,
    bool any_missing_overflow, bool has_extra, size_t dop,
    InsertExtraFn&& insert_extra) {
  if (any_missing_overflow || bloom_slots.empty()) {
    return std::unique_ptr<BlockedBloomRuntimeFilter>{nullptr};
  }
  std::unique_ptr<BlockedBloomRuntimeFilter> merged =
      std::move(*bloom_slots[0]);
  if (merged == nullptr || merged->disabled()) {
    return std::unique_ptr<BlockedBloomRuntimeFilter>{nullptr};
  }
  const bool split_block = merged->IsSplitBlock();
  const size_t nwords = merged->Blocks().size();
  std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>*> others;
  others.reserve(bloom_slots.size() - 1);
  size_t added_keys = 0;
  for (size_t i = 1; i < bloom_slots.size(); ++i) {
    auto* slot = bloom_slots[i];
    if (*slot == nullptr || (*slot)->disabled() ||
        (*slot)->IsSplitBlock() != split_block ||
        (*slot)->Blocks().size() != nwords) {
      merged->Disable();
      return std::unique_ptr<BlockedBloomRuntimeFilter>{nullptr};
    }
    added_keys = RptSatAdd(added_keys, (*slot)->DistinctKeys());
    others.push_back(slot);
  }

  std::optional<size_t> fused_set_bits;
  if (!others.empty()) {
    const bool parallel_merge =
        dop > 1 && (nwords >= kRptParallelMinMergeWords ||
                    nwords > kRptParallelMinMergeWords / others.size());
    const bool compute_pop = !has_extra && parallel_merge;
    if (parallel_merge) {
      uint64_t* dst = merged->MutableBlocks().data();
      const size_t tasks =
          std::min(dop, RptCeilDiv(nwords, kRptMinWordsPerStripe));
      const size_t stride = RptCeilDiv(nwords, tasks);
      std::vector<RptAlignedCount> pops(tasks);
      std::vector<RptAlignedStatus> statuses(tasks);
      const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
      const Status par_st = RunParallelTasks(tasks, [&](size_t t) {
        Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
        const size_t beg = t * stride;
        const size_t end = std::min(nwords, beg + stride);
        size_t local_pop = 0;
        for (size_t tb = beg; tb < end; tb += kRptMergeTileWords) {
          if (((tb - beg) & 4095U) == 0) {
            const Status st = CheckOocCancel(ctx);
            if (!st.ok()) {
              statuses[t].status = st;
              return;
            }
          }
          const size_t te = std::min(end, tb + kRptMergeTileWords);
          for (auto* oslot : others) {
            const uint64_t* src = (*oslot)->Blocks().data();
            for (size_t i = tb; i < te; ++i) {
              dst[i] |= src[i];
            }
          }
          if (compute_pop) {
            for (size_t i = tb; i < te; ++i) {
              local_pop += static_cast<size_t>(std::popcount(dst[i]));
            }
          }
        }
        pops[t].value = local_pop;
      });
      for (auto* oslot : others) {
        oslot->reset();
      }
      if (!par_st.ok()) {
        merged->Disable();
        return par_st;
      }
      const Status err_st = FirstErrorStatus(statuses);
      if (!err_st.ok()) {
        merged->Disable();
        return err_st;
      }
      merged->AddDistinctKeys(added_keys);
      if (compute_pop) {
        size_t total_pop = 0;
        for (const RptAlignedCount& c : pops) {
          total_pop += c.value;
        }
        fused_set_bits = total_pop;
      }
    } else {
      bool ok = true;
      for (auto* oslot : others) {
        ok &= merged->MergeOr(**oslot);
        oslot->reset();
      }
      if (!ok) {
        merged->Disable();
        return std::unique_ptr<BlockedBloomRuntimeFilter>{nullptr};
      }
    }
  }

  if (has_extra) {
    fused_set_bits.reset();
    const Status extra_st = insert_extra(*merged, &fused_set_bits);
    if (!extra_st.ok()) {
      merged->Disable();
      return extra_st;
    }
  }

  ASSIGN_OR_RETURN(bool, keep,
                   FinalizeBloomChecked(ctx, *merged, fused_set_bits, dop));
  if (!keep) {
    return std::unique_ptr<BlockedBloomRuntimeFilter>{nullptr};
  }
  return merged;
}

StatusOr<RfGroupPtr> TryBuildDenseIntFilterParallel(
    PipelineContext* ctx, const std::vector<std::span<const int64_t>>& shards,
    int64_t lo, int64_t hi, size_t words, size_t dop, size_t scratch_budget) {
  // Charge the bitmap (up to 16 MiB) for the build, while it coexists with
  // the worker key vectors and the radix scratch. Declared before
  // `dense_bits` so a failed build frees the bitmap before releasing the
  // reservation; on success the bitmap moves into the published filter.
  QueryMemoryGrant::LocalBatchCache dense_charge(
      ctx != nullptr ? &ctx->grant : nullptr, /*refill_bytes=*/0);
  if (ctx != nullptr && !dense_charge.Reserve(words * sizeof(uint64_t))) {
    return RfGroupPtr{nullptr};
  }
  std::vector<uint64_t> dense_bits;
  const Status bm_st =
      RunAllocSafe([&]() { dense_bits.assign(words, uint64_t{0}); });
  if (!bm_st.ok()) {
    return RfGroupPtr{nullptr};
  }
  const uint64_t base_u = static_cast<uint64_t>(lo);
  const size_t words_per_part = std::max<size_t>(
      size_t{8}, std::bit_ceil(RptCeilDiv(words, std::max<size_t>(1, dop))));
  const unsigned part_shift =
      static_cast<unsigned>(std::countr_zero(words_per_part));
  const size_t num_parts = RptCeilDiv(words, words_per_part);
  size_t max_shard = 0;
  for (const auto sp : shards) {
    max_shard = std::max(max_shard, sp.size());
  }
  RptRadixScratch scratch(ctx != nullptr ? &ctx->grant : nullptr);
  size_t batch = 0;
  std::vector<size_t> pos;
  std::vector<RptAlignedStatus> p1_status;
  std::vector<RptAlignedStatus> p2_status;
  std::vector<RptAlignedCount> part_pops;
  bool use_parallel =
      dop > 1 && num_parts >= 2 && !shards.empty() &&
      scratch.TryAllocateAdaptive(shards.size(), num_parts, max_shard,
                                  /*slots_per_key=*/1, scratch_budget, &batch);
  if (use_parallel) {
    const Status alloc_st = RunAllocSafe([&]() {
      pos.assign(shards.size(), 0);
      p1_status.resize(shards.size());
      p2_status.resize(num_parts);
      part_pops.resize(num_parts);
    });
    if (!alloc_st.ok()) {
      scratch.Reset();
      use_parallel = false;
    }
  }
  size_t distinct_count = 0;
  if (!use_parallel) {
    size_t seen = 0;
    for (const auto sp : shards) {
      for (const int64_t k : sp) {
        RETURN_IF_FAIL(PollCancel(ctx, seen++));
        if (k >= lo && k <= hi) {
          const uint64_t off = static_cast<uint64_t>(k) - base_u;
          const uint64_t mask = uint64_t{1} << (off & 63U);
          uint64_t& word = dense_bits[off >> 6U];
          if ((word & mask) == 0) {
            word |= mask;
            ++distinct_count;
          }
        }
      }
    }
  } else {
    const size_t num_shards = shards.size();
    const size_t pp1 = num_parts + 1;
    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    uint64_t* dst = dense_bits.data();
    for (;;) {
      bool any_left = false;
      bool final_round = true;
      for (size_t s = 0; s < num_shards; ++s) {
        const size_t rem = shards[s].size() - pos[s];
        if (rem > 0) {
          any_left = true;
          if (rem > batch) {
            final_round = false;
          }
        }
      }
      if (!any_left) {
        break;
      }
      auto phase1 = [&](size_t s) {
        Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
        p1_status[s].status = Status::kSuccess;
        uint32_t* cnt = scratch.counts.data() + (s * pp1);
        std::fill(cnt, cnt + pp1, 0U);
        const size_t rem = shards[s].size() - pos[s];
        if (rem == 0) {
          return;
        }
        const size_t take = std::min(batch, rem);
        const int64_t* src = shards[s].data() + pos[s];
        for (size_t j = 0; j < take; ++j) {
          if ((j & 4095U) == 0) {
            const Status st = CheckOocCancel(ctx);
            if (!st.ok()) {
              p1_status[s].status = st;
              return;
            }
          }
          const int64_t k = src[j];
          if (k >= lo && k <= hi) {
            const uint64_t off = static_cast<uint64_t>(k) - base_u;
            const size_t p = static_cast<size_t>((off >> 6U) >> part_shift);
            ++cnt[p + 1];
          }
        }
        uint32_t* cur = scratch.cursor.data() + (s * num_parts);
        PrefixSumAndCopyCursor(cnt, cur, num_parts);
        uint64_t* sbuf = scratch.buf.data() + (s * batch);
        for (size_t j = 0; j < take; ++j) {
          const int64_t k = src[j];
          if (k >= lo && k <= hi) {
            const uint64_t off = static_cast<uint64_t>(k) - base_u;
            const size_t p = static_cast<size_t>((off >> 6U) >> part_shift);
            sbuf[cur[p]++] = off;
          }
        }
        pos[s] += take;
      };
      if (num_shards == 1) {
        phase1(0);
      } else {
        RETURN_IF_FAIL(RunParallelTasks(num_shards, phase1));
      }
      RETURN_IF_FAIL(FirstErrorStatus(p1_status));
      RETURN_IF_FAIL(RunParallelTasks(num_parts, [&](size_t p) {
        Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
        p2_status[p].status = Status::kSuccess;
        size_t seen = 0;
        for (size_t s = 0; s < num_shards; ++s) {
          const uint32_t beg = scratch.counts[(s * pp1) + p];
          const uint32_t end = scratch.counts[(s * pp1) + p + 1];
          const uint64_t* sbuf = scratch.buf.data() + (s * batch);
          for (uint32_t j = beg; j < end; ++j) {
            if ((seen++ & 4095U) == 0) {
              const Status st = CheckOocCancel(ctx);
              if (!st.ok()) {
                p2_status[p].status = st;
                return;
              }
            }
            const uint64_t off = sbuf[j];
            dst[off >> 6U] |= uint64_t{1} << (off & 63U);
          }
        }
        if (final_round) {
          const size_t wb = p * words_per_part;
          const size_t we = std::min(words, wb + words_per_part);
          size_t local = 0;
          for (size_t i = wb; i < we; ++i) {
            local += static_cast<size_t>(std::popcount(dst[i]));
          }
          part_pops[p].value = local;
        }
      }));
      RETURN_IF_FAIL(FirstErrorStatus(p2_status));
    }
    for (const RptAlignedCount& c : part_pops) {
      distinct_count += c.value;
    }
  }
  scratch.Reset();
  RfGroupPtr rf;
  const Status build_st = RunAllocSafe([&]() {
    std::vector<std::unique_ptr<RuntimeFilter>> parts;
    if (distinct_count <= RuntimeFilterBuilder::kMaxExactKeys) {
      std::vector<int64_t> distinct;
      distinct.reserve(distinct_count);
      for (size_t w = 0; w < words; ++w) {
        const uint64_t word_base = base_u + (static_cast<uint64_t>(w) << 6U);
        for (uint64_t bits = dense_bits[w]; bits != 0; bits &= bits - 1) {
          distinct.push_back(
              static_cast<int64_t>(word_base + std::countr_zero(bits)));
        }
      }
      parts.push_back(std::make_unique<ExactSetRuntimeFilter>(
          std::move(distinct), true, true));
    } else {
      parts.push_back(
          std::make_unique<MinMaxRuntimeFilter>(lo, hi, distinct_count));
      parts.push_back(std::make_unique<BloomRuntimeFilter>(
          std::vector<uint64_t>(8, ~uint64_t{0}), 512, distinct_count));
    }
    rf = std::make_shared<RuntimeFilterGroup>(std::move(parts),
                                              std::move(dense_bits), lo, hi);
  });
  return build_st.ok() ? rf : RfGroupPtr{nullptr};
}

template <typename Workers, typename GetSet, typename ReleaseMem>
void ParallelFreeWorkerStringSets(Workers& workers, size_t dop,
                                  size_t total_nodes, GetSet&& get_set,
                                  bool use_capacity,
                                  ReleaseMem&& release_mem) noexcept {
  auto free_one = [&](size_t wi) noexcept {
    auto& w = workers[wi];
    if (!w.initialized) {
      return;
    }
    auto& sset = get_set(w);
    if (sset.empty()) {
      return;
    }
    size_t freed = 0;
    for (const std::string& s : sset) {
      freed = RptSatAdd(freed, (use_capacity ? s.capacity() : s.size()) + 48);
    }
    FreeContainer(sset);
    release_mem(&w, freed);
  };
  if (dop > 1 && workers.size() > 1 &&
      total_nodes >= kRptParallelMinFreeStrings) {
    (void)RunParallelTasks(workers.size(), free_one);
  } else {
    for (size_t wi = 0; wi < workers.size(); ++wi) {
      free_one(wi);
    }
  }
}

}  // namespace

StatusOr<std::shared_ptr<PipelineSource>> OocTransferFilterBuildSink::Finalize(
    PipelineContext* ctx) {
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  ScopeExit release_workers([&]() {
    for (WorkerState& w : workers_) {
      ClearWorkerState(&w);
    }
    workers_.clear();
    consumer_guard_.reset();
  });
  if (targets_.empty()) {
    filter_description_ = "skipped=no_target";
    return EmptySource("RptTransferComplete");
  }
  for (WorkerState& w : workers_) {
    if (w.initialized && w.grant_cache.has_value()) {
      w.grant_cache->FlushUnusedCache();
    }
  }
  const size_t dop = ParallelWorkerCount(worker_count_);
  const size_t bloom_denom = std::max<size_t>(
      1, column_metas_.size() + static_cast<size_t>(track_tuple_));
  auto live_headroom = [&]() noexcept -> size_t {
    if (ctx == nullptr) {
      return kRptMaxRadixScratchBytes;
    }
    size_t avail = ctx->OperatorBudgetBytes();
    if (!ctx->grant.Unlimited()) {
      const size_t granted = ctx->grant.GrantedBytes();
      const size_t used = std::min(granted, ctx->grant.UsedBytes());
      avail = std::min(avail, granted - used);
    }
    return avail;
  };
  auto compute_final_cap = [&]() noexcept -> size_t {
    if (ctx == nullptr) {
      return kMaxRptBloomBytes;
    }
    const size_t share =
        std::min(ctx->OperatorBudgetBytes() / bloom_denom / 2, live_headroom());
    return ClampRptBloomBudgetBytes(share);
  };
  auto scratch_budget = [&]() noexcept -> size_t {
    if (ctx == nullptr) {
      return kRptMaxRadixScratchBytes;
    }
    const size_t avail = live_headroom();
    return std::min(kRptMaxRadixScratchBytes, avail / 2);
  };
  auto release_exact_and_flush = [](WorkerState* w, size_t freed) noexcept {
    const size_t drop = std::min(w->mem_bytes, freed);
    w->mem_bytes -= drop;
    if (w->grant_cache.has_value()) {
      if (drop > 0) {
        w->grant_cache->Release(drop);
      }
      w->grant_cache->FlushUnusedCache();
    }
  };
  auto free_int_column = [&](size_t ci) noexcept {
    for (WorkerState& w : workers_) {
      if (!w.initialized) {
        continue;
      }
      auto& vec = w.columns[ci].int_keys;
      if (vec.capacity() == 0) {
        continue;
      }
      const size_t freed = vec.capacity() * sizeof(int64_t);
      FreeContainer(vec);
      release_exact_and_flush(&w, freed);
    }
  };
  std::string combined_desc;
  auto attach_all = [&](const RfGroupPtr& rf, auto&& attach_fn,
                        std::string_view label) {
    bool any = false;
    for (const auto& t : targets_) {
      if (attach_fn(t)) {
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

  auto build_string_set_rf = [&](auto&& get_set, bool saw_null, bool ci_fold,
                                 bool free_after,
                                 bool use_capacity) -> StatusOr<RfGroupPtr> {
    std::vector<const std::unordered_set<std::string>*> sets;
    sets.reserve(workers_.size());
    size_t total_keys = 0;
    for (const WorkerState& w : workers_) {
      if (!w.initialized) {
        continue;
      }
      const auto& sset = get_set(w);
      if (!sset.empty()) {
        sets.push_back(&sset);
        total_keys = RptSatAdd(total_keys, sset.size());
      }
    }
    if (total_keys <= StringRuntimeFilterBuilder::kMaxExactStringKeys) {
      return DrainStringSetsToFilter(workers_, get_set, saw_null, ci_fold);
    }
    RfGroupPtr out_rf;
    const size_t max_bytes = compute_final_cap();
    auto bb = max_bytes > 0 ? BlockedBloomRuntimeFilter::CreateBudgeted(
                                  total_keys, max_bytes,
                                  ctx != nullptr ? &ctx->grant : nullptr,
                                  /*split_block=*/true)
                            : nullptr;
    if (bb != nullptr) {
      std::optional<size_t> fused_pop;
      const Status ins_st =
          InsertStringSetsIntoBloom(ctx, *bb, sets, ci_fold, total_keys, dop,
                                    scratch_budget(), &fused_pop);
      if (!ins_st.ok()) {
        bb->Disable();
        return ins_st;
      }
      ASSIGN_OR_RETURN(bool, keep,
                       FinalizeBloomChecked(ctx, *bb, fused_pop, dop));
      if (keep) {
        const size_t distinct_est = bb->DistinctKeys();
        out_rf = RuntimeFilterGroup::FromBlockedBloomString(
            std::move(bb), ci_fold, distinct_est);
      }
    }
    if (free_after) {
      ParallelFreeWorkerStringSets(workers_, dop, total_keys, get_set,
                                   use_capacity, release_exact_and_flush);
    }
    return out_rf;
  };

  for (size_t ci = 0; ci < column_metas_.size(); ++ci) {
    const ColumnMeta& meta = column_metas_[ci];
    bool compat = meta.initial_compatible, saw_null = false, int_ovf = false,
         str_ovf = false, has_mm = false, any_bloom = false,
         any_bloom_failed = false;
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
      any_bloom |= (wc.bloom != nullptr);
      any_bloom_failed |= wc.bloom_failed;
      if (wc.has_minmax) {
        UpdateMinMax(has_mm, lo, hi, wc.lo);
        UpdateMinMax(has_mm, lo, hi, wc.hi);
      }
    }
    if (!compat) {
      continue;
    }
    RfGroupPtr rf;
    if (IsIntOrDate(meta.type) || meta.type == ValueType::kDouble) {
      const bool is_int = IsIntOrDate(meta.type);
      std::vector<const std::vector<int64_t>*> int_vecs;
      int_vecs.reserve(workers_.size());
      size_t total_keys = 0;
      for (const WorkerState& w : workers_) {
        if (w.initialized && !w.columns[ci].int_keys.empty()) {
          int_vecs.push_back(&w.columns[ci].int_keys);
          total_keys = RptSatAdd(total_keys, w.columns[ci].int_keys.size());
        }
      }
      if (int_ovf && any_bloom && !any_bloom_failed) {
        std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>*> bloom_slots;
        bloom_slots.reserve(workers_.size());
        bool missing_overflow = false;
        for (WorkerState& w : workers_) {
          if (!w.initialized) {
            continue;
          }
          auto& wc = w.columns[ci];
          if (wc.bloom != nullptr) {
            bloom_slots.push_back(&wc.bloom);
          } else if (wc.int_overflowed) {
            missing_overflow = true;
          }
        }
        ASSIGN_OR_RETURN(
            std::unique_ptr<BlockedBloomRuntimeFilter>, merged,
            MergeAndFinalizeWorkerBlooms(
                ctx, bloom_slots, missing_overflow, total_keys > 0, dop,
                [&](BlockedBloomRuntimeFilter& dst_bloom,
                    std::optional<size_t>* fused_pop) -> Status {
                  const auto shards =
                      SliceIntVectors(int_vecs, total_keys, dop);
                  return InsertIntSpansIntoBloom(ctx, dst_bloom, shards,
                                                 total_keys, dop,
                                                 scratch_budget(), fused_pop);
                }));
        free_int_column(ci);
        if (merged != nullptr) {
          std::vector<std::unique_ptr<RuntimeFilter>> parts;
          if (is_int && has_mm) {
            parts.push_back(std::make_unique<MinMaxRuntimeFilter>(
                lo, hi, merged->DistinctKeys()));
          }
          parts.push_back(std::move(merged));
          rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
        }
      }
      if (!rf && is_int) {
        size_t dense_words = 0;
        const bool within_tracked =
            !int_ovf && total_keys <= RuntimeFilterBuilder::kMaxTrackedKeys;
        bool can_dense = within_tracked && has_mm && total_keys > 64 &&
                         RuntimeFilterBuilder::CanUseDenseBitmap(
                             lo, hi, total_keys, &dense_words) &&
                         (ctx == nullptr ||
                          dense_words <= live_headroom() / sizeof(uint64_t));
        if (can_dense && dop > 1 && total_keys >= kRptParallelMinKeys) {
          const auto shards = SliceIntVectors(int_vecs, total_keys, dop);
          ASSIGN_OR_RETURN(
              RfGroupPtr, dense_rf,
              TryBuildDenseIntFilterParallel(ctx, shards, lo, hi, dense_words,
                                             dop, scratch_budget()));
          rf = std::move(dense_rf);
          if (rf != nullptr) {
            free_int_column(ci);
          } else {
            can_dense = false;
          }
        }
        if (!rf && within_tracked &&
            total_keys > RuntimeFilterBuilder::kMaxExactKeys && !can_dense) {
          const size_t max_bytes = compute_final_cap();
          auto bb = max_bytes > 0 ? BlockedBloomRuntimeFilter::CreateBudgeted(
                                        total_keys, max_bytes,
                                        ctx != nullptr ? &ctx->grant : nullptr,
                                        /*split_block=*/false)
                                  : nullptr;
          if (bb != nullptr) {
            const auto shards = SliceIntVectors(int_vecs, total_keys, dop);
            std::optional<size_t> fused_pop;
            const Status ins_st =
                InsertIntSpansIntoBloom(ctx, *bb, shards, total_keys, dop,
                                        scratch_budget(), &fused_pop);
            if (!ins_st.ok()) {
              bb->Disable();
              return ins_st;
            }
            ASSIGN_OR_RETURN(bool, keep,
                             FinalizeBloomChecked(ctx, *bb, fused_pop, dop));
            if (keep) {
              std::vector<std::unique_ptr<RuntimeFilter>> parts;
              if (has_mm) {
                parts.push_back(std::make_unique<MinMaxRuntimeFilter>(
                    lo, hi, bb->DistinctKeys()));
              }
              parts.push_back(std::move(bb));
              rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
            }
          }
          if (!rf && has_mm) {
            std::vector<std::unique_ptr<RuntimeFilter>> parts;
            parts.push_back(std::make_unique<MinMaxRuntimeFilter>(lo, hi, 0));
            rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
          }
          free_int_column(ci);
        }
        if (!rf) {
          const bool use_minmax_only =
              int_ovf || total_keys > RuntimeFilterBuilder::kMaxTrackedKeys;
          RuntimeFilterBuilder ib(
              use_minmax_only ? 1 : RuntimeFilterBuilder::kMaxTrackedKeys,
              RuntimeFilterBudgetConfig{
                  .grant = ctx != nullptr ? &ctx->grant : nullptr,
                  .bloom_max_bytes = 0,
                  .expected_keys = total_keys,
                  .max_tracked_bytes = 0,
                  .allow_auto_grow = false,
              });
          if (saw_null) {
            ib.ObserveNull();
          }
          if (use_minmax_only) {
            if (has_mm) {
              ib.Observe(lo);
              ib.Observe(hi);
            }
          } else {
            ib.Reserve(total_keys);
            for (const std::vector<int64_t>* vec : int_vecs) {
              ib.Observe(std::span<const int64_t>(*vec));
            }
          }
          free_int_column(ci);
          rf = ib.Build(/*allow_reject_all=*/true);
        }
      } else if (!rf && !int_ovf) {
        // kDouble must stay bloom-only (no MinMax/bounds, since signed int64_t
        // order inverts negative IEEE-754 bits). NaN keys are skipped on both
        // build and probe so zero false negatives occur; emit RejectAll only on
        // an empty build stream (never on all-NaN).
        if (total_keys == 0) {
          if (rows_consumed_ == 0) {
            std::vector<std::unique_ptr<RuntimeFilter>> parts;
            parts.push_back(std::make_unique<RejectAllRuntimeFilter>());
            rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
          }
        } else {
          const size_t max_bytes = compute_final_cap();
          auto bb = max_bytes > 0 ? BlockedBloomRuntimeFilter::CreateBudgeted(
                                        total_keys, max_bytes,
                                        ctx != nullptr ? &ctx->grant : nullptr,
                                        /*split_block=*/false)
                                  : nullptr;
          if (bb != nullptr) {
            const auto shards = SliceIntVectors(int_vecs, total_keys, dop);
            std::optional<size_t> fused_pop;
            const Status ins_st =
                InsertIntSpansIntoBloom(ctx, *bb, shards, total_keys, dop,
                                        scratch_budget(), &fused_pop);
            if (!ins_st.ok()) {
              bb->Disable();
              return ins_st;
            }
            ASSIGN_OR_RETURN(bool, keep,
                             FinalizeBloomChecked(ctx, *bb, fused_pop, dop));
            if (keep) {
              std::vector<std::unique_ptr<RuntimeFilter>> parts;
              parts.push_back(std::move(bb));
              rf = std::make_shared<RuntimeFilterGroup>(std::move(parts));
            }
          }
        }
        free_int_column(ci);
      }
    } else if (IsByteLikeRfType(meta.type)) {
      const bool ci_fold = (meta.type == ValueType::kVarChar);
      auto get_col_set = [&](auto& w) -> auto& {
        return w.columns[ci].str_keys;
      };
      if (!str_ovf) {
        const bool free_now = track_tuple_ || ci + 1 < column_metas_.size();
        ASSIGN_OR_RETURN(
            RfGroupPtr, str_rf,
            build_string_set_rf(get_col_set, saw_null, ci_fold, free_now,
                                /*use_capacity=*/true));
        rf = std::move(str_rf);
      } else if (any_bloom && !any_bloom_failed) {
        std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>*> bloom_slots;
        bloom_slots.reserve(workers_.size());
        std::vector<const std::unordered_set<std::string>*> extra_sets;
        size_t extra_keys = 0;
        bool missing_overflow = false;
        for (WorkerState& w : workers_) {
          if (!w.initialized) {
            continue;
          }
          auto& wc = w.columns[ci];
          if (wc.bloom != nullptr) {
            bloom_slots.push_back(&wc.bloom);
          } else if (wc.str_overflowed) {
            missing_overflow = true;
          }
          if (!wc.str_keys.empty()) {
            extra_sets.push_back(&wc.str_keys);
            extra_keys = RptSatAdd(extra_keys, wc.str_keys.size());
          }
        }
        ASSIGN_OR_RETURN(
            std::unique_ptr<BlockedBloomRuntimeFilter>, merged,
            MergeAndFinalizeWorkerBlooms(
                ctx, bloom_slots, missing_overflow, extra_keys > 0, dop,
                [&](BlockedBloomRuntimeFilter& dst_bloom,
                    std::optional<size_t>* fused_pop) -> Status {
                  return InsertStringSetsIntoBloom(ctx, dst_bloom, extra_sets,
                                                   ci_fold, extra_keys, dop,
                                                   scratch_budget(), fused_pop);
                }));
        if (extra_keys > 0 && (track_tuple_ || ci + 1 < column_metas_.size())) {
          ParallelFreeWorkerStringSets(workers_, dop, extra_keys, get_col_set,
                                       /*use_capacity=*/true,
                                       release_exact_and_flush);
        }
        if (merged != nullptr) {
          const size_t distinct_est = merged->DistinctKeys();
          rf = RuntimeFilterGroup::FromBlockedBloomString(
              std::move(merged), ci_fold, distinct_est);
        }
      }
    }
    if (!rf || rf->empty()) {
      continue;
    }
    if (allow_dynamic_bypass_ && IsIntOrDate(meta.type) && !rf->RejectsAll() &&
        enable_dynamic_bypass) {
      rf->EnableDynamicBypass();
    }
    attach_all(
        rf,
        [&](const Target& t) {
          return t.source->AttachRuntimeFilter(rf, t.slots[ci], meta.type);
        },
        rf->Describe());
  }

  if (track_tuple_ && column_metas_.size() >= 2) {
    bool ok = true, saw_null = false, ovf = false, any_bloom = false,
         any_bloom_failed = false;
    for (const WorkerState& w : workers_) {
      if (w.initialized) {
        ok &= w.tuple_compatible;
        saw_null |= w.tuple_saw_null;
        ovf |= w.tuple_overflowed;
        any_bloom |= (w.tuple_bloom != nullptr);
        any_bloom_failed |= w.tuple_bloom_failed;
      }
    }
    if (ok) {
      RfGroupPtr trf;
      auto get_tup_set = [&](auto& w) -> auto& { return w.tuple_keys; };
      if (!ovf) {
        ASSIGN_OR_RETURN(
            RfGroupPtr, tup_rf,
            build_string_set_rf(get_tup_set, saw_null,
                                /*ci_fold=*/false, /*free_after=*/false,
                                /*use_capacity=*/false));
        trf = std::move(tup_rf);
      } else if (any_bloom && !any_bloom_failed) {
        std::vector<std::unique_ptr<BlockedBloomRuntimeFilter>*> bloom_slots;
        bloom_slots.reserve(workers_.size());
        std::vector<const std::unordered_set<std::string>*> extra_sets;
        size_t extra_keys = 0;
        bool missing_overflow = false;
        for (WorkerState& w : workers_) {
          if (!w.initialized) {
            continue;
          }
          if (w.tuple_bloom != nullptr) {
            bloom_slots.push_back(&w.tuple_bloom);
          } else if (w.tuple_overflowed) {
            missing_overflow = true;
          }
          if (!w.tuple_keys.empty()) {
            extra_sets.push_back(&w.tuple_keys);
            extra_keys = RptSatAdd(extra_keys, w.tuple_keys.size());
          }
        }
        ASSIGN_OR_RETURN(
            std::unique_ptr<BlockedBloomRuntimeFilter>, merged,
            MergeAndFinalizeWorkerBlooms(
                ctx, bloom_slots, missing_overflow, extra_keys > 0, dop,
                [&](BlockedBloomRuntimeFilter& dst_bloom,
                    std::optional<size_t>* fused_pop) -> Status {
                  return InsertStringSetsIntoBloom(
                      ctx, dst_bloom, extra_sets, /*ci_fold=*/false, extra_keys,
                      dop, scratch_budget(), fused_pop);
                }));
        if (merged != nullptr) {
          const size_t distinct_est = merged->DistinctKeys();
          trf = RuntimeFilterGroup::FromBlockedBloomString(
              std::move(merged), /*case_insensitive=*/false, distinct_est);
        }
      }
      if (trf && !trf->empty()) {
        std::vector<bool> ci_flags;
        ci_flags.reserve(key_types_.size());
        for (const ValueType vt : key_types_) {
          ci_flags.push_back(vt == ValueType::kVarChar);
        }
        attach_all(
            trf,
            [&](const Target& t) {
              return t.source->AttachCompositeRuntimeFilter(
                  trf, t.slots, key_types_, ci_flags);
            },
            "tuple(" + trf->Describe() + ")");
      }
    }
  }
  filter_description_ =
      combined_desc.empty() ? "skipped=unusable_domain" : combined_desc;

  size_t total_str_nodes = 0;
  for (const WorkerState& w : workers_) {
    if (!w.initialized) {
      continue;
    }
    total_str_nodes = RptSatAdd(total_str_nodes, w.tuple_keys.size());
    for (const WorkerColumnState& wc : w.columns) {
      total_str_nodes = RptSatAdd(total_str_nodes, wc.str_keys.size());
    }
  }
  if (dop > 1 && workers_.size() > 1 &&
      total_str_nodes >= kRptParallelMinFreeStrings) {
    (void)RunParallelTasks(workers_.size(),
                           [&](size_t wi) { ClearWorkerState(&workers_[wi]); });
    workers_.clear();
    consumer_guard_.reset();
  }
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

struct OocAdaptiveHashProbeSource::GraceSidePayload {
  struct Chunk {
    uint64_t offset{0};
    uint64_t first_row{0};
    uint32_t seg{0};
    uint32_t rows{0};
    uint32_t frames{0};
    size_t est_bytes{0};
  };
  // Consecutive spill frames are grouped into one cached chunk.
  static constexpr uint32_t kChunkMaxRows = kDefaultVectorSize;
  static constexpr size_t kChunkMaxBytes = size_t{64} << 10;
  GraceSidePayload() = default;
  GraceSidePayload(const GraceSidePayload&) = delete;
  GraceSidePayload& operator=(const GraceSidePayload&) = delete;
  GraceSidePayload(GraceSidePayload&&) = delete;
  GraceSidePayload& operator=(GraceSidePayload&&) = delete;
  ~GraceSidePayload() {
    DropCache();
    DropSegmentsIfAlive(store, alive, segs);
    FreeContainer(chunks);
    FreeContainer(cache_slot);
    FreeContainer(cache);
    ResetCache(charge);
  }
  SpillStore* store{nullptr};
  SpillStore::LifetimeTokenHandle alive;
  // Root bucket segments (full build width), adopted once the depth-1
  // re-partition succeeded; they are the payload side segment.
  std::vector<SpillSegmentId> segs;
  std::vector<Chunk> chunks;
  // Per build column: 1 = deferred payload (NULL in narrow partitions).
  std::vector<uint8_t> is_payload;
  // Deferred payload columns the join output actually reads.
  std::vector<size_t> gather_cols;
  uint64_t rows{0};
  size_t charged_bytes{0};
  // Bills the chunk index and the decoded-chunk cache below.
  std::optional<BatchCache> charge;

  // Decoded side chunks shared by every descendant leaf of this root bucket
  // (LRU, bounded by `cache_cap` and the grant). A sealed pair and all of
  // its descendants have one logical owner (`GraceWork`), so only one cursor
  // touches the cache at a time.
  struct CachedChunk {
    explicit CachedChunk(size_t slab)
        : arena(nullptr, TileArenaBilling::kExternallyAccounted, slab) {}
    TileArena arena;
    TileView tile;
    size_t chunk_idx{0};
    size_t bytes{0};
    uint64_t tick{0};
  };
  std::vector<std::unique_ptr<CachedChunk>> cache;
  std::vector<uint32_t> cache_slot;  // chunk index -> cache position + 1
  std::unique_ptr<SpillSegmentReader> reader;
  std::string codec_scratch;
  size_t reader_seg{std::numeric_limits<size_t>::max()}, reader_bytes{0},
      io_buf_bytes{16384}, cached_bytes{0}, cache_cap{0};
  uint64_t tick{0};

  void Evict(size_t i) noexcept {
    CachedChunk& e = *cache[i];
    cache_slot[e.chunk_idx] = 0;
    e.tile.Reset();
    e.arena.ReleaseAll();
    cached_bytes -= std::min(cached_bytes, e.bytes);
    if (charge) charge->Release(e.bytes);
    if (i + 1 != cache.size()) {
      cache[i] = std::move(cache.back());
      cache_slot[cache[i]->chunk_idx] = static_cast<uint32_t>(i + 1);
    }
    cache.pop_back();
  }

  bool EvictLru() noexcept {
    if (cache.empty()) return false;
    size_t lru = 0;
    for (size_t i = 1; i < cache.size(); ++i) {
      if (cache[i]->tick < cache[lru]->tick) lru = i;
    }
    Evict(lru);
    return true;
  }

  // Cache contents are re-readable: drop them under grant pressure.
  void DropCache() noexcept {
    while (!cache.empty()) Evict(cache.size() - 1);
    reader.reset();
    reader_seg = std::numeric_limits<size_t>::max();
    if (charge && reader_bytes > 0) charge->Release(reader_bytes);
    reader_bytes = 0;
    FreeContainer(codec_scratch);
    FlushUnusedCache(CachePtr(charge));
  }

  [[nodiscard]] bool ReserveCache(size_t bytes) noexcept {
    while (charge && !charge->Reserve(bytes)) {
      if (!EvictLru()) return false;
    }
    return true;
  }

  // Returns decoded chunk `ci`, reading it from `SpillStore` on a miss.
  StatusOr<const TileView*> ChunkTile(size_t ci,
                                      JoinCtx::GracePayloadStats* stats) {
    if (ci >= chunks.size() || chunks[ci].seg >= segs.size()) {
      return StatusError(Sc::kCorrupt, "Grace payload chunk out of range");
    }
    if (cache_slot.size() != chunks.size()) {
      const size_t bytes = chunks.size() * sizeof(uint32_t);
      if (!ReserveCache(bytes)) {
        return StatusError(Sc::kMemoryLimitExceeded,
                           "Grace payload cache index grant exhausted");
      }
      charged_bytes += bytes;
      RETURN_IF_FAIL(
          RunAllocSafe([&]() { cache_slot.assign(chunks.size(), 0); },
                       "Grace payload cache index alloc failed"));
    }
    if (cache_slot[ci] != 0) {
      CachedChunk& hit = *cache[cache_slot[ci] - 1];
      hit.tick = ++tick;
      return &hit.tile;
    }
    const Chunk& ch = chunks[ci];
    while (!cache.empty() && cached_bytes + ch.est_bytes > cache_cap) {
      EvictLru();
    }
    if (!reader || reader_seg != ch.seg) {
      reader.reset();
      reader_seg = std::numeric_limits<size_t>::max();
      if (reader_bytes == 0) {
        if (!ReserveCache(io_buf_bytes)) {
          return StatusError(Sc::kMemoryLimitExceeded,
                             "Grace payload reader grant exhausted");
        }
        reader_bytes = io_buf_bytes;
      }
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            reader = std::make_unique<SpillSegmentReader>(store, segs[ch.seg],
                                                          io_buf_bytes);
          },
          "Grace payload reader alloc failed"));
      reader_seg = ch.seg;
    }
    if (!ReserveCache(ch.est_bytes)) {
      return StatusError(Sc::kMemoryLimitExceeded,
                         "Grace payload chunk grant exhausted");
    }
    size_t held = ch.est_bytes;
    ScopeExit release_held([&]() noexcept {
      if (charge) charge->Release(held);
    });
    std::unique_ptr<CachedChunk> e;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          ReserveGeometric(cache, 1);
          // One slab sized to the decoded frames avoids growth slack.
          e = std::make_unique<CachedChunk>(std::clamp<size_t>(
              ch.est_bytes, kTileAlignBytes, TileArena::kMaxGrowthSlabBytes));
        },
        "Grace payload chunk cache alloc failed"));
    RETURN_IF_FAIL(reader->Seek(ch.offset));
    {
      // Decode frame by frame through a transient wire arena and keep only
      // the gathered payload columns in one dense tile owned by the entry.
      TileArena frame_arena = MakePipelineWireArena();
      TileView frame;
      TileBuilder tb;
      ScopeExit abort_tb([&]() noexcept { tb.Abort(); });
      std::array<uint32_t, kDefaultVectorSize> identity{};
      std::iota(identity.begin(), identity.end(), uint32_t{0});
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            tb.ResetUntyped(e->arena, gather_cols.size(), ch.rows,
                            /*keep_positions=*/false, /*exact_capacity=*/true);
          },
          "Grace payload chunk builder init failed"));
      // Empty frames are never indexed (see `partition_side`): skip them.
      for (uint32_t f = 0; f < ch.frames;) {
        ResetWireTile(nullptr, frame_arena, frame);
        ASSIGN_OR_RETURN(
            bool, has,
            ReadTile(reader.get(), frame_arena, &frame, &codec_scratch));
        if (has && frame.Size() == 0) {
          continue;
        }
        if (!has || frame.Size() > kDefaultVectorSize ||
            tb.Size() + frame.Size() > ch.rows) {
          return StatusError(Sc::kCorrupt, "Grace payload chunk mismatch");
        }
        ++f;
        RETURN_IF_FAIL(tb.AppendGather(
            frame, std::span<const uint32_t>(identity.data(), frame.Size()),
            std::span<const size_t>(gather_cols), /*copy_strings=*/true));
      }
      ResetWireTile(nullptr, frame_arena, frame, /*release=*/true);
      if (tb.Size() != ch.rows) {
        return StatusError(Sc::kCorrupt, "Grace payload chunk mismatch");
      }
      RETURN_IF_FAIL(tb.Finish(&e->tile));
      abort_tb.Release();
    }
    const size_t actual = e->arena.CapacityBytes();
    if (actual > held) {
      if (!ReserveCache(actual - held)) {
        return StatusError(Sc::kMemoryLimitExceeded,
                           "Grace payload chunk grant exhausted");
      }
      held = actual;
    } else if (actual < held && charge) {
      charge->Release(held - actual);
      held = actual;
    }
    e->chunk_idx = ci;
    e->bytes = held;
    e->tick = ++tick;
    cached_bytes += held;
    release_held.Release();
    cache.push_back(std::move(e));
    cache_slot[ci] = static_cast<uint32_t>(cache.size());
    if (stats != nullptr) {
      stats->chunk_reads.fetch_add(1, std::memory_order_relaxed);
    }
    return &cache.back()->tile;
  }

  Status AddChunk(uint64_t offset, uint32_t seg, uint32_t n, size_t est) {
    if (rows + n > kMaxGraceSideRows) {
      return StatusError(Sc::kTooBigData, "Grace payload bucket too large");
    }
    if (!chunks.empty()) {
      Chunk& last = chunks.back();
      if (last.seg == seg && last.rows <= kChunkMaxRows &&
          n <= kChunkMaxRows - last.rows && last.est_bytes <= kChunkMaxBytes &&
          est <= kChunkMaxBytes - last.est_bytes) {
        last.rows += n;
        ++last.frames;
        last.est_bytes += est;
        rows += n;
        return Status::kSuccess;
      }
    }
    if (chunks.size() == chunks.capacity()) {
      const size_t cap = std::max<size_t>(16, chunks.capacity() * 2);
      const size_t add = (cap - chunks.capacity()) * sizeof(Chunk);
      if (charge && !charge->Reserve(add)) {
        return StatusError(Sc::kMemoryLimitExceeded,
                           "Grace payload chunk index grant exhausted");
      }
      charged_bytes += add;
      RETURN_IF_FAIL(RunAllocSafe([&]() { chunks.reserve(cap); },
                                  "Grace payload chunk index alloc failed"));
    }
    chunks.push_back(Chunk{.offset = offset,
                           .first_row = rows,
                           .seg = seg,
                           .rows = n,
                           .frames = 1,
                           .est_bytes = est});
    rows += n;
    return Status::kSuccess;
  }
};

namespace {

// Lambda bodies do not report the columns they capture.
bool HasOpaqueLambda(const Expression& e) {  // NOLINT(misc-no-recursion)
  return e && (e->Type() == TypeTag::kLambdaExp ||
               std::ranges::any_of(ExpressionChildren(e), [](const auto& kid) {
                 return HasOpaqueLambda(kid);
               }));
}

// R19-3 gate: separates `emit_set \ (keys u residual build cols)` only for
// pair-emitting kinds when the deferred columns are wide (any variable-width
// column or >= 2 columns); key-only / SEMI / ANTI / MARK joins never pay.
bool PlanGraceSidePayload(const JoinCtx& jc, std::vector<uint8_t>* is_payload,
                          std::vector<size_t>* gather) {
  const Spec& s = jc.spec;
  const bool pair_kind =
      s.kind == JoinKind::kInner || s.kind == JoinKind::kLeftOuter ||
      s.kind == JoinKind::kRightOuter || s.kind == JoinKind::kFullOuter ||
      (s.kind == JoinKind::kSingle && !s.build_left);
  if (!pair_kind || !s.safe_key_guards.empty() || s.repeat.has_value()) {
    return false;
  }
  const Schema& bs = BuildSchema(s);
  const size_t w = bs.ColumnCount();
  if (w == 0) {
    return false;
  }
  std::vector<uint8_t> mask(w, 1);
  for (const slot_t c : BuildCols(s)) {
    if (c < w) mask[c] = 0;
  }
  if (s.residual_predicate) {
    const size_t lw = s.left_schema.ColumnCount();
    const size_t tw = lw + s.right_schema.ColumnCount();
    if (s.residual_schema.ColumnCount() != tw ||
        relational_detail::ContainsQuery(s.residual_predicate) ||
        HasOpaqueLambda(s.residual_predicate)) {
      return false;
    }
    const size_t off = s.build_left ? 0 : lw;
    for (const ColumnName& name : s.residual_predicate->TouchedColumns()) {
      bool resolved = false;
      for (size_t i = 0; i < tw; ++i) {
        if (!IdentifierEquals(s.residual_schema.GetColumn(i).Name().name,
                              name.name)) {
          continue;
        }
        resolved = true;
        if (i >= off && i < off + w) mask[i - off] = 0;
      }
      if (!resolved) {
        return false;
      }
    }
  }
  size_t payload = 0;
  bool wide = false;
  for (size_t c = 0; c < w; ++c) {
    if (mask[c] == 0) continue;
    ++payload;
    const Column& col = bs.GetColumn(c);
    const Vt t = col.Type();
    wide = wide || col.IsVector() || t == Vt::kVarChar || t == Vt::kBytes ||
           t == Vt::kArray || t == Vt::kStruct;
  }
  if (payload == 0 || (!wide && payload < 2)) {
    return false;
  }
  gather->clear();
  if (jc.output_layout.slots.empty()) {
    for (size_t c = 0; c < w; ++c) {
      if (mask[c] != 0) gather->push_back(c);
    }
  } else {
    for (const size_t c : jc.output_layout.build) {
      if (c < w && mask[c] != 0 &&
          std::ranges::find(*gather, c) == gather->end()) {
        gather->push_back(c);
      }
    }
    std::ranges::sort(*gather);
  }
  *is_payload = std::move(mask);
  return true;
}

// Narrow depth-1 build tile: payload columns become constant NULLs and the
// root row id (`first_row + r`) is appended as a trailing INT64 column.
Status BuildGraceNarrowTile(const TileView& src, const Schema& bschema,
                            const std::vector<uint8_t>& is_payload,
                            uint64_t first_row, TileArena& arena,
                            TileView* out) {
  TileView base = src;
  if (base.HasSelection()) {
    TileView compacted;
    RETURN_IF_FAIL(base.CompactInto(arena, &compacted, /*copy_strings=*/true,
                                    /*preserve_dict=*/true));
    base = std::move(compacted);
  }
  const uint32_t n = base.Size();
  const size_t w = bschema.ColumnCount();
  if (base.ColumnCount() != w || is_payload.size() != w) {
    return StatusError(Sc::kCorrupt, "Grace payload build tile width");
  }
  ASSIGN_OR_RETURN(TileColumnWriter, rid_w,
                   TileColumnWriter::BeginFlat(
                       arena, Vt::kInt64, PhysType{.kind = PhysTypeKind::kI64},
                       n, /*may_have_nulls=*/false));
  auto* rid = static_cast<int64_t*>(rid_w.Data());
  for (uint32_t r = 0; r < n; ++r) {
    rid[r] = static_cast<int64_t>(first_row + r);
  }
  ASSIGN_OR_RETURN(TileColumnView, rid_col, rid_w.Commit(n));
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<TileColumnView> cols;
        cols.reserve(w + 1);
        for (size_t c = 0; c < w; ++c) {
          if (is_payload[c] == 0) {
            cols.push_back(base.Col(c));
            continue;
          }
          ASSIGN_OR_RETURN(TileColumnView, nv,
                           MakeSchemaConstNull(bschema.GetColumn(c), n, arena));
          cols.push_back(nv);
        }
        cols.push_back(rid_col);
        TileView narrow;
        narrow.SetColumns(n, std::move(cols));
        narrow.SetPositions(base.Positions());
        for (const BufferPin& pin : base.Pins()) narrow.AddPin(pin);
        *out = std::move(narrow);
        return Status::kSuccess;
      },
      "Grace payload narrow tile alloc failed");
}

bool CanUseGraceInt64Build(const JoinCtx& jc) noexcept {
  const Spec& spec = jc.spec;
  if (spec.residual_predicate != nullptr ||
      (spec.build_left && spec.kind == JoinKind::kMark &&
       spec.mark_null_aware) ||
      (!spec.build_left && spec.kind == JoinKind::kNullAwareAnti &&
       jc.build_has_null_key)) {
    return false;
  }
  if (!CanUseColumnarBuild(jc)) {
    return false;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  const Schema& bschema = BuildSchema(spec);
  const Schema& pschema = ProbeSchema(spec);
  if (bcols.size() != 1 || pcols.size() != 1 ||
      bcols[0] >= bschema.ColumnCount() || pcols[0] >= pschema.ColumnCount()) {
    return false;
  }
  const Column& bc = bschema.GetColumn(bcols[0]);
  const Column& pc = pschema.GetColumn(pcols[0]);
  return bc.Type() == pc.Type() && !bc.IsUnsigned() && !pc.IsUnsigned();
}

bool CanUseGraceTupleBuild(const JoinCtx& jc) noexcept {
  const Spec& spec = jc.spec;
  if (jc.any_null_safe || jc.probe_may_promote_ci ||
      (spec.residual_predicate && !jc.tuple_residual)) {
    return false;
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

}  // namespace

struct OocAdaptiveHashProbeSource::GracePartitionCursor {
  enum class ProbeRead : uint8_t { kReady, kYield, kEof };
  enum class SliceMode : uint8_t { kRow, kInt64Tile, kTuple };

  GracePartitionCursor() = default;
  GracePartitionCursor(const GracePartitionCursor&) = delete;
  GracePartitionCursor& operator=(const GracePartitionCursor&) = delete;
  GracePartitionCursor(GracePartitionCursor&&) = delete;
  GracePartitionCursor& operator=(GracePartitionCursor&&) = delete;

  SpillStore* spill_store{nullptr};
  SpillStore::LifetimeTokenHandle spill_store_alive;
  const Spec* spec{nullptr};
  BatchCache* grant_cache{nullptr};
  GraceReloadGate* reload_gate{nullptr};
  std::vector<SpillSegmentId> build_segs;
  std::vector<SpillSegmentId> probe_segs;
  std::unique_ptr<SpillSegmentReader> build_slice_reader, probe_reader;
  uint64_t build_total_rows{0}, probe_row_count{0}, probe_global_idx{0},
      pending_chunk_disk_offset{0}, next_build_offset{0};
  size_t budget_bytes{0}, io_buf_bytes{16384}, next_build_seg_idx{0},
      reader_seg_idx{std::numeric_limits<size_t>::max()}, probe_seg_idx{0},
      pending_chunk_disk_seg_idx{0}, probe_row_in_chunk{0},
      unmatched_build_cursor{0}, pending_build_row{0},
      pending_chunk_disk_row{0}, pending_build_skip_rows{0};
  std::vector<Row> slice_build_rows;
  std::vector<RowPosition> slice_build_positions;
  std::vector<uint8_t> slice_build_matched, probe_matched_bits,
      probe_unknown_bits, slice_key_ci;
  std::string key_scratch, codec_scratch;
  ProbeState probe_state;
  TileArena active_probe_arena{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView active_probe_tile, pending_build_tile;
  PipelineJoinHashIndex slice_index;
  KeyMode key_mode{KeyMode::kBytes};
  Vt int_key_type{Vt::kInt64};
  bool any_null_safe{false}, build_has_null_key{false},
      chunked_skew_mode{false}, enforce_budget_cap{false}, slice_active{false},
      build_eof{false}, probe_pass_eof{false}, draining_unmatched_build{false},
      emitting_unmatched_probe_pass{false}, finished{false};

  ooc::PartitionState slice;

  // Canonical columnar/tuple slice state (used for whole-partition spilled
  // builds when eligible; falls back to `slice_build_rows` / `slice_index` on
  // incompatible build/probe tiles, skew slicing, ordered replay, or side
  // payload separation).
  PipelineContext* pipe_ctx{nullptr};
  OocHashProbeStats* probe_stats{nullptr};
  OocHashProbeStats local_probe_stats;
  std::shared_ptr<const OocHashJoinContext::TupleResidual> tuple_residual;
  bool probe_may_promote_ci{false};
  bool allow_slice_jit{false};
  SliceMode slice_mode{SliceMode::kRow};
  std::unique_ptr<OocHashJoinContext> slice_ctx;
  size_t slice_reserved_bytes{0};
  size_t slice_index_reserved_bytes{0};
  bool slice_index_dropped{false};
  bool force_row_mode{false};
  bool retry_row_or_skew_reload{false};
  size_t batch_chain_cursor{kNil};
  std::vector<uint32_t> probe_match_indices;
  std::vector<uint32_t> build_match_indices;
  std::vector<uint64_t> tuple_probe_hashes;
  std::vector<uint8_t> tuple_probe_has_null;
  std::vector<const uint8_t*> tuple_probe_bptrs;
  bool tuple_probe_hashes_valid{false};

  // R19-3 payload side segment state (all null/empty for full-width pairs).
  std::shared_ptr<GraceSidePayload> side;
  JoinCtx::GracePayloadStats* side_stats{nullptr};
  const QueryMemoryGrant* query_grant{nullptr};
  std::optional<BatchCache> side_grant;
  std::vector<uint32_t> slice_row_ids, emit_ids, side_local, side_perm;
  std::vector<uint64_t> side_order;
  size_t side_scratch_bytes{0};

  [[nodiscard]] MarkBuildFacts Facts() const noexcept {
    return {.build_total_rows = build_total_rows,
            .build_has_null_key = build_has_null_key,
            .key_ci = &slice_key_ci};
  }
  JoinSide Side() noexcept {
    return {.spec = *spec,
            .rows = slice_build_rows,
            .ci = &slice_key_ci,
            .idx = &slice_index,
            .mode = key_mode,
            .int_t = int_key_type,
            .any_ns = any_null_safe};
  }

  [[nodiscard]] OocHashProbeStats& Stats() noexcept {
    return probe_stats != nullptr ? *probe_stats : local_probe_stats;
  }

  Status MakeSliceContext(std::unique_ptr<OocHashJoinContext>* out) const {
    return RunAllocSafe(
        [&]() {
          auto sc = std::make_unique<OocHashJoinContext>(*spec);
          sc->any_null_safe = any_null_safe;
          sc->build_total_rows = build_total_rows;
          sc->build_has_null_key = build_has_null_key;
          sc->tuple_residual = tuple_residual;
          sc->probe_may_promote_ci = probe_may_promote_ci;
          sc->build_key_ci.assign(BuildCols(*spec).size(), 0);
          sc->spilled = false;
          sc->finalized = true;
          *out = std::move(sc);
        },
        "Grace slice context alloc failed");
  }

  Status ReserveSliceDelta(size_t delta, bool is_first) {
    if (grant_cache == nullptr || delta == 0) {
      return Status::kSuccess;
    }
    bool reserved = false;
    if (is_first && reload_gate != nullptr) {
      uint64_t epoch = reload_gate->Epoch();
      size_t stalled_waits = 0;
      while (true) {
        if (grant_cache->Reserve(delta)) {
          reserved = true;
          break;
        }
        ReleaseCache(grant_cache);
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        const uint64_t prev_epoch = epoch;
        if (!reload_gate->WaitIfActive(&epoch)) {
          break;
        }
        if (epoch == prev_epoch) {
          if (++stalled_waits >= 4U) {
            break;
          }
        } else {
          stalled_waits = 0;
        }
      }
    } else {
      reserved = grant_cache->Reserve(delta);
    }
    if (!reserved && side != nullptr && side->cached_bytes > 0) {
      side->DropCache();
      reserved = grant_cache->Reserve(delta);
    }
    if (!reserved) {
      return StatusError(Sc::kMemoryLimitExceeded,
                         "slice index grant exhausted");
    }
    if (!slice_active && reload_gate != nullptr) {
      slice_active = true;
      reload_gate->Acquire();
    }
    return Status::kSuccess;
  }

  void ClearSlice() noexcept {
    if (slice_ctx != nullptr) {
      slice_ctx->ReleaseResidentMemory();
      slice_ctx.reset();
    }
    slice_mode = SliceMode::kRow;
    slice_reserved_bytes = 0;
    slice_index_reserved_bytes = 0;
    slice_index_dropped = false;
    batch_chain_cursor = kNil;
    tuple_probe_hashes_valid = false;
    FreeContainer(probe_match_indices);
    FreeContainer(build_match_indices);
    FreeContainer(tuple_probe_hashes);
    FreeContainer(tuple_probe_has_null);
    FreeContainer(tuple_probe_bptrs);
    ReleaseRows(slice_build_rows, slice_build_positions);
    FreeContainer(slice_build_matched);
    FreeContainer(slice_row_ids);
    slice_index = PipelineJoinHashIndex();
    ReleaseCache(grant_cache);
    if (slice_active) {
      slice_active = false;
      if (reload_gate != nullptr) {
        reload_gate->Release();
      }
    }
  }

  ~GracePartitionCursor() {
    ReleaseSide();
    probe_reader.reset();
    build_slice_reader.reset();
    ClearSlice();
    DropSegmentsIfAlive(spill_store, spill_store_alive, build_segs);
    build_segs.clear();
    DropSegmentsIfAlive(spill_store, spill_store_alive, probe_segs);
    probe_segs.clear();
  }

  // R19-3: depth >= 1 partitions of a separated root bucket carry the root
  // row id as one trailing INT64 column after the build schema.
  Status StripGraceRowId(Row* row, uint32_t* rid) const {
    const size_t width = BuildSchema(*spec).ColumnCount();
    if (row->Count() != width + 1 || row->values_.back().IsNull() ||
        row->values_.back().type != ValueType::kInt64) {
      return StatusError(Sc::kCorrupt, "Grace payload row id missing");
    }
    const int64_t v = row->values_.back().value.int_value;
    if (v < 0 || static_cast<uint64_t>(v) >= side->rows) {
      return StatusError(Sc::kCorrupt, "Grace payload row id out of range");
    }
    *rid = static_cast<uint32_t>(v);
    row->values_.pop_back();
    return Status::kSuccess;
  }

  // Pre-sizes (and bills) the per-output-tile id/gather scratch so the
  // emitters below never reallocate mid-tile.
  Status EnsureSideScratch(size_t rows) {
    if (emit_ids.capacity() >= rows && side_local.capacity() >= rows &&
        side_perm.capacity() >= rows && side_order.capacity() >= rows) {
      return Status::kSuccess;
    }
    const size_t need = rows * (3 * sizeof(uint32_t) + sizeof(uint64_t));
    if (need > side_scratch_bytes) {
      if (side_grant && !side_grant->Reserve(need - side_scratch_bytes)) {
        return StatusError(Sc::kMemoryLimitExceeded,
                           "Grace payload gather scratch grant exhausted");
      }
      side_scratch_bytes = need;
    }
    return RunAllocSafe(
        [&]() {
          emit_ids.reserve(rows);
          side_local.reserve(rows);
          side_perm.reserve(rows);
          side_order.reserve(rows);
        },
        "Grace payload gather scratch alloc failed", Sc::kMemoryLimitExceeded,
        "Grace payload gather scratch too large");
  }

  // Maps slice indices pushed by the emitters to root bucket row ids.
  Status TranslateSideIds(size_t from) {
    if (side == nullptr) {
      return Status::kSuccess;
    }
    for (size_t i = from; i < emit_ids.size(); ++i) {
      uint32_t& id = emit_ids[i];
      if (id == kNullRowIndex) {
        continue;
      }
      if (id >= slice_row_ids.size()) {
        return StatusError(Sc::kCorrupt, "Grace payload slice id mismatch");
      }
      id = slice_row_ids[id];
    }
    return Status::kSuccess;
  }

  void ReleaseSide() noexcept {
    FreeContainer(emit_ids);
    FreeContainer(side_local);
    FreeContainer(side_perm);
    FreeContainer(side_order);
    side_scratch_bytes = 0;
    side_grant.reset();
  }

  // Fills the deferred build payload columns of a finished output tile from
  // the root side segment: ids are sorted so each needed chunk is visited
  // once per tile, pads (`kNullRowIndex`) stay NULL.
  Status RehydrateSidePayload(TileArena& arena, TileView* tile) {
    const uint32_t n = tile->Size();
    if (emit_ids.size() != n) {
      return StatusError(Sc::kCorrupt, "Grace payload id count mismatch");
    }
    const std::vector<size_t>& gather = side->gather_cols;
    if (gather.empty() || n == 0) {
      return Status::kSuccess;
    }
    const size_t lw = spec->left_schema.ColumnCount();
    const size_t base = spec->build_left ? 0 : lw;
    if (tile->ColumnCount() != lw + spec->right_schema.ColumnCount() ||
        tile->HasSelection()) {
      return StatusError(Sc::kCorrupt, "Grace payload output shape");
    }
    if (query_grant != nullptr && query_grant->SpillRequested()) {
      side->DropCache();
    }
    RETURN_IF_FAIL(EnsureSideScratch(n));
    side_order.clear();
    side_perm.assign(n, kNullRowIndex);
    for (uint32_t i = 0; i < n; ++i) {
      if (emit_ids[i] != kNullRowIndex) {
        side_order.push_back((uint64_t{emit_ids[i]} << 32U) | i);
      }
    }
    if (side_order.empty()) {
      return Status::kSuccess;
    }
    std::ranges::sort(side_order);
    const auto& chunks = side->chunks;
    const auto m = static_cast<uint32_t>(side_order.size());
    TileBuilder tb;
    ScopeExit abort_tb([&]() noexcept { tb.Abort(); });
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() {
          tb.ResetUntyped(arena, gather.size(), m, /*keep_positions=*/false,
                          /*exact_capacity=*/true);
        },
        "Grace payload gather init failed"));
    uint32_t gi = 0;
    size_t ci = 0;
    for (uint32_t i = 0; i < m;) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      const uint64_t rid = side_order[i] >> 32U;
      ci = static_cast<size_t>(
          std::upper_bound(chunks.begin() + static_cast<std::ptrdiff_t>(ci),
                           chunks.end(), rid,
                           [](uint64_t r, const GraceSidePayload::Chunk& c) {
                             return r < c.first_row;
                           }) -
          chunks.begin());
      if (ci == 0 || rid >= chunks[ci - 1].first_row + chunks[ci - 1].rows) {
        return StatusError(Sc::kCorrupt, "Grace payload row id unindexed");
      }
      --ci;
      const uint64_t first = chunks[ci].first_row;
      const uint64_t end = first + chunks[ci].rows;
      side_local.clear();
      for (; i < m && (side_order[i] >> 32U) < end; ++i) {
        side_local.push_back(
            static_cast<uint32_t>((side_order[i] >> 32U) - first));
        side_perm[static_cast<uint32_t>(side_order[i])] = gi++;
      }
      ASSIGN_OR_RETURN(const TileView*, ct, side->ChunkTile(ci, side_stats));
      RETURN_IF_FAIL(tb.AppendGather(*ct, side_local, std::nullopt,
                                     /*copy_strings=*/true));
    }
    TileView g;
    RETURN_IF_FAIL(tb.Finish(&g));
    abort_tb.Release();
    TileView res;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          std::vector<TileColumnView> cols(tile->Columns().begin(),
                                           tile->Columns().end());
          for (size_t j = 0; j < gather.size(); ++j) {
            // An all-NULL gather keeps the typed constant NULL column.
            if (g.Col(j).phys_type.kind == PhysTypeKind::kNull) continue;
            ASSIGN_OR_RETURN(
                TileColumnView, col,
                TileView::FlattenColumn(g.Col(j), side_perm.data(), n, arena,
                                        /*copy_strings=*/false));
            cols[base + gather[j]] = col;
          }
          res.SetColumns(n, std::move(cols));
          res.SetPositions(tile->Positions());
          for (const BufferPin& pin : tile->Pins()) res.AddPin(pin);
          for (const BufferPin& pin : g.Pins()) res.AddPin(pin);
          return Status::kSuccess;
        },
        "Grace payload gather alloc failed", Sc::kMemoryLimitExceeded,
        "Grace payload gather too large"));
    *tile = std::move(res);
    if (side_stats != nullptr) {
      side_stats->gathered_rows.fetch_add(m, std::memory_order_relaxed);
    }
    return Status::kSuccess;
  }

  [[nodiscard]] bool HasProbeSegments() const noexcept {
    return std::ranges::any_of(
        probe_segs, [](SpillSegmentId s) { return s != kInvalidSeg; });
  }

  Status RewindProbeReader() {
    probe_reader.reset();
    probe_seg_idx = 0;
    while (probe_seg_idx < probe_segs.size() &&
           probe_segs[probe_seg_idx] == kInvalidSeg) {
      ++probe_seg_idx;
    }
    if (probe_seg_idx < probe_segs.size()) {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            probe_reader = std::make_unique<SpillSegmentReader>(
                spill_store, probe_segs[probe_seg_idx], io_buf_bytes);
          },
          "Grace probe reader alloc failed"));
      RETURN_IF_FAIL(probe_reader->Open());
    }
    ResetWireTile(pipe_ctx, active_probe_arena, active_probe_tile,
                  /*release=*/true);
    probe_row_in_chunk = 0;
    batch_chain_cursor = kNil;
    tuple_probe_hashes_valid = false;
    probe_global_idx = 0;
    probe_pass_eof = (probe_seg_idx >= probe_segs.size());
    return Status::kSuccess;
  }

  StatusOr<bool> TryLoadColumnarBuildSlice() {
    if (force_row_mode || chunked_skew_mode || spec->preserve_probe_order ||
        side != nullptr || next_build_seg_idx != 0 || next_build_offset != 0 ||
        pending_build_row < pending_build_tile.Size() ||
        pending_build_skip_rows != 0) {
      return false;
    }
    std::unique_ptr<OocHashJoinContext> sc;
    RETURN_IF_FAIL(MakeSliceContext(&sc));
    const bool want_int64 = CanUseGraceInt64Build(*sc);
    const bool want_tuple = !want_int64 && CanUseGraceTupleBuild(*sc);
    if (!want_int64 && !want_tuple) {
      return false;
    }
    const Schema& bschema = BuildSchema(*spec);
    const auto& bcols = BuildCols(*spec);
    std::vector<TileView> build_tiles;
    std::optional<ooc::TupleDataCollection> collection;
    if (want_tuple) {
      ooc::TupleRowLayout layout;
      if (!layout.Initialize(bschema, spec->build_left)) {
        return false;
      }
      collection.emplace(std::move(layout));
    }
    const size_t bm_bytes =
        probe_matched_bits.capacity() + probe_unknown_bits.capacity();
    const size_t avail =
        budget_bytes > bm_bytes ? (budget_bytes - bm_bytes) : 0;
    auto safe_add4 = [](size_t a, size_t b, size_t c, size_t d,
                        size_t* sum) noexcept -> bool {
      if (a > SIZE_MAX - b) return false;
      const size_t s1 = a + b;
      if (s1 > SIZE_MAX - c) return false;
      const size_t s2 = s1 + c;
      if (s2 > SIZE_MAX - d) return false;
      *sum = s2 + d;
      return true;
    };
    auto fail_to_row = [&]() noexcept -> bool {
      build_tiles.clear();
      collection.reset();
      if (sc != nullptr) {
        sc->ReleaseResidentMemory();
        sc.reset();
      }
      build_slice_reader.reset();
      reader_seg_idx = std::numeric_limits<size_t>::max();
      ClearSlice();
      return false;
    };
    size_t slice_b = 0;
    size_t res_b = 0;
    size_t total_rows = 0;
    TileArena warena = MakePipelineWireArena();
    TileView wtile;
    ScopeExit release_warena([&]() noexcept {
      ResetWireTile(pipe_ctx, warena, wtile, /*release=*/true);
    });
    for (size_t si = 0; si < build_segs.size(); ++si) {
      if (build_segs[si] == kInvalidSeg) {
        continue;
      }
      if (!build_slice_reader || reader_seg_idx != si) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              build_slice_reader = std::make_unique<SpillSegmentReader>(
                  spill_store, build_segs[si], io_buf_bytes);
            },
            "Grace build reader alloc failed"));
        reader_seg_idx = si;
      }
      RETURN_IF_FAIL(build_slice_reader->Seek(0));
      while (true) {
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        const uint64_t off = build_slice_reader->Offset();
        const bool drop_retained =
            query_grant != nullptr && query_grant->SpillRequested();
        ResetWireTile(pipe_ctx, warena, wtile, drop_retained);
        auto has_or =
            ReadTile(build_slice_reader.get(), warena, &wtile, &codec_scratch);
        if (!has_or.HasValue() &&
            has_or.GetStatus().GetCode() == Sc::kMemoryLimitExceeded) {
          const bool had_relief =
              warena.CapacityBytes() > 0 ||
              (grant_cache != nullptr && grant_cache->CachedBytes() > 0);
          ResetWireTile(pipe_ctx, warena, wtile, /*release=*/true);
          FlushUnusedCache(grant_cache);
          RETURN_IF_FAIL(build_slice_reader->Seek(off));
          if (had_relief) {
            has_or = ReadTile(build_slice_reader.get(), warena, &wtile,
                              &codec_scratch);
          }
        }
        ASSIGN_OR_RETURN(bool, has, has_or);
        if (!has) {
          break;
        }
        const size_t chunk_n = wtile.Size();
        if (chunk_n == 0) {
          continue;
        }
        if (want_int64) {
          if (!CanAppendTileColumnar(wtile, bschema, bcols[0]) ||
              chunk_n > TileBuilder::kMaxRows ||
              total_rows > TileBuilder::kMaxRows - chunk_n ||
              !JoinCtx::FitsGather(total_rows + chunk_n)) {
            return fail_to_row();
          }
          const size_t next_rows = total_rows + chunk_n;
          const size_t est = EstimateTileBuildMemBytes(wtile, chunk_n);
          const size_t next_idx =
              BuildIndexBytes(*spec, next_rows, KeyMode::kInt64);
          size_t need_total = 0;
          if ((enforce_budget_cap && budget_bytes > 0 &&
               WillAdd2Exceed(slice_b, est, next_idx, avail)) ||
              !safe_add4(slice_b, est, next_idx, bm_bytes, &need_total)) {
            return StatusError(Sc::kMemoryLimitExceeded,
                               "slice index grant exhausted");
          }
          if (grant_cache != nullptr && need_total > res_b) {
            RETURN_IF_FAIL(
                ReserveSliceDelta(need_total - res_b, total_rows == 0));
            res_b = need_total;
          }
          TileView pinned;
          size_t alloc_bytes = 0;
          RETURN_IF_FAIL(CloneTileToPinned(
              wtile, &pinned, nullptr, TileArenaBilling::kExternallyAccounted,
              &alloc_bytes));
          const size_t actual =
              std::max({EstimateTileMemoryBytes(pinned), est, alloc_bytes});
          if (actual > est) {
            size_t actual_total = 0;
            if ((enforce_budget_cap && budget_bytes > 0 &&
                 WillAdd2Exceed(slice_b, actual, next_idx, avail)) ||
                !safe_add4(slice_b, actual, next_idx, bm_bytes,
                           &actual_total)) {
              return StatusError(Sc::kMemoryLimitExceeded,
                                 "slice index grant exhausted");
            }
            if (grant_cache != nullptr && actual_total > res_b) {
              RETURN_IF_FAIL(ReserveSliceDelta(actual_total - res_b, false));
              res_b = actual_total;
            }
          }
          RETURN_IF_FAIL(RunAllocSafe(
              [&]() {
                ReserveGeometric(build_tiles, 1);
                build_tiles.push_back(std::move(pinned));
              },
              "Grace slice tile list alloc failed"));
          slice_b += actual;
          total_rows = next_rows;
        } else {
          if (total_rows > SIZE_MAX - chunk_n ||
              !JoinCtx::FitsTupleIndex(total_rows + chunk_n)) {
            return fail_to_row();
          }
          const size_t next_rows = total_rows + chunk_n;
          const size_t est = collection->AppendAllocationBytes(wtile);
          const size_t next_idx =
              BuildIndexBytes(*spec, next_rows, KeyMode::kBytes);
          size_t need_total = 0;
          if ((enforce_budget_cap && budget_bytes > 0 &&
               WillAdd2Exceed(slice_b, est, next_idx, avail)) ||
              !safe_add4(slice_b, est, next_idx, bm_bytes, &need_total)) {
            return StatusError(Sc::kMemoryLimitExceeded,
                               "slice index grant exhausted");
          }
          if (grant_cache != nullptr && need_total > res_b) {
            RETURN_IF_FAIL(
                ReserveSliceDelta(need_total - res_b, total_rows == 0));
            res_b = need_total;
          }
          bool appended = false;
          RETURN_IF_FAIL(
              RunAllocSafe([&]() { appended = collection->AppendTile(wtile); },
                           "Grace slice tuple append failed"));
          if (!appended) {
            return fail_to_row();
          }
          slice_b += est;
          total_rows = next_rows;
        }
      }
    }
    ResetWireTile(pipe_ctx, warena, wtile, /*release=*/true);
    if (total_rows == 0) {
      build_eof = true;
      return true;
    }
    if (want_int64) {
      const size_t idx_bytes =
          BuildIndexBytes(*spec, total_rows, KeyMode::kInt64);
      if (build_tiles.size() == 1 && !build_tiles[0].HasSelection()) {
        sc->build_tile = std::move(build_tiles[0]);
        build_tiles.clear();
      } else {
        const size_t coalesce_est = slice_b;
        size_t peak_need = 0;
        if ((enforce_budget_cap && budget_bytes > 0 &&
             WillAdd2Exceed(slice_b, coalesce_est, idx_bytes, avail)) ||
            !safe_add4(slice_b, coalesce_est, idx_bytes, bm_bytes,
                       &peak_need)) {
          return StatusError(Sc::kMemoryLimitExceeded,
                             "slice coalesce grant exhausted");
        }
        size_t coalesce_extra = 0;
        ScopeExit release_coalesce([&]() noexcept {
          if (grant_cache != nullptr && coalesce_extra > 0) {
            grant_cache->Release(coalesce_extra);
            FlushUnusedCache(grant_cache);
          }
        });
        if (grant_cache != nullptr && peak_need > res_b) {
          const size_t extra = peak_need - res_b;
          RETURN_IF_FAIL(ReserveSliceDelta(extra, /*is_first=*/false));
          coalesce_extra = extra;
        }
        TileView merged;
        size_t merged_alloc_bytes = 0;
        std::array<std::vector<TileView>*, 1> srcs{&build_tiles};
        RETURN_IF_FAIL(CoalesceBuildTiles(pipe_ctx, bschema, total_rows, srcs,
                                          &merged, /*allow_parallel=*/false,
                                          &merged_alloc_bytes));
        const size_t merged_b =
            std::max({EstimateTileMemoryBytes(merged),
                      EstimateTileBuildMemBytes(merged, total_rows),
                      merged_alloc_bytes});
        size_t need_after = 0;
        if ((enforce_budget_cap && budget_bytes > 0 &&
             WillAddExceedRaw(merged_b, idx_bytes, avail)) ||
            !safe_add4(merged_b, idx_bytes, bm_bytes, size_t{0}, &need_after)) {
          return StatusError(Sc::kMemoryLimitExceeded,
                             "slice coalesce exceeds budget");
        }
        if (grant_cache != nullptr) {
          const size_t cur_res = res_b + coalesce_extra;
          if (need_after > cur_res) {
            RETURN_IF_FAIL(ReserveSliceDelta(need_after - cur_res,
                                             /*is_first=*/false));
          } else if (cur_res > need_after) {
            grant_cache->Release(cur_res - need_after);
            FlushUnusedCache(grant_cache);
          }
          coalesce_extra = 0;
          res_b = need_after;
        }
        slice_b = merged_b;
        sc->build_tile = std::move(merged);
      }
      sc->key_mode = KeyMode::kInt64;
      sc->int_key_type = bschema.GetColumn(bcols[0]).Type();
      const bool existence_only = !any_null_safe && bcols.size() == 1 &&
                                  ProbeCols(*spec).size() == 1 &&
                                  IsExistenceDedupEligible(*spec);
      bool slice_has_null = false;
      RETURN_IF_FAIL(sc->hash_index.BuildInt64Parallel(
          *sc->build_tile, bcols[0], /*dop=*/1, nullptr, pipe_ctx,
          existence_only, &slice_has_null, nullptr, /*reverse_insert=*/true,
          slice_b, idx_bytes));
      sc->build_has_null_key |= slice_has_null;
      if (!spec->build_left && spec->kind == JoinKind::kNullAwareAnti &&
          sc->build_has_null_key) {
        return fail_to_row();
      }
      if (KeepBuildUnmatched(*spec)) {
        RETURN_IF_FAIL(
            RunAllocSafe([&]() { slice_build_matched.assign(total_rows, 0); },
                         "Grace slice match flags alloc failed"));
      }
      slice_ctx = std::move(sc);
      slice_mode = SliceMode::kInt64Tile;
      slice_reserved_bytes = res_b;
      slice_index_reserved_bytes =
          grant_cache != nullptr ? PipelineJoinHashIndex::EstimateFixedBytes(
                                       total_rows, KeyMode::kInt64)
                                 : 0;
      slice_index_dropped = false;
    } else {
      const size_t prepaid = PipelineJoinHashIndex::EstimateFixedBytes(
          total_rows, KeyMode::kBytes);
      FlushUnusedCache(grant_cache);
      if (grant_cache != nullptr && pipe_ctx != nullptr) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              sc->resident_grant_cache = std::make_unique<BatchCache>(
                  &pipe_ctx->grant,
                  ComputeOocGrantRefillBytes(budget_bytes, 4096));
            },
            "Grace slice tuple cache alloc failed"));
      }
      RETURN_IF_FAIL(BuildTupleJoinIndexFromCollection(
          pipe_ctx, *sc, std::move(*collection), /*parallel_dop=*/1, prepaid));
      collection.reset();
      FlushUnusedCache(sc->resident_grant_cache.get());
      if (!sc->tuple_index_ready) {
        const size_t min_buckets = std::max<size_t>(
            size_t{2},
            std::bit_ceil(static_cast<size_t>(
                (static_cast<unsigned __int128>(total_rows) * 4U + 2U) / 3U)));
        const size_t min_tbl = OocHashJoinContext::TupleHashTable::Bytes(
            min_buckets, total_rows, JitHtProbeStage::TupleRecordStride(0));
        sc->ReleaseResidentMemory();
        sc.reset();
        if (grant_cache != nullptr && min_tbl > prepaid) {
          return StatusError(Sc::kMemoryLimitExceeded,
                             "slice tuple index grant exhausted");
        }
        return fail_to_row();
      }
      if (enforce_budget_cap && budget_bytes > 0 &&
          WillAdd2Exceed(slice_b,
                         BuildIndexBytes(*spec, total_rows, KeyMode::kBytes),
                         sc->tuple_table.charged_bytes, avail)) {
        sc->ReleaseResidentMemory();
        sc.reset();
        return StatusError(Sc::kMemoryLimitExceeded,
                           "slice tuple index exceeds budget");
      }
      if (!spec->build_left && spec->kind == JoinKind::kNullAwareAnti &&
          sc->build_has_null_key) {
        return fail_to_row();
      }
      if (KeepBuildUnmatched(*spec)) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              slice_build_matched.assign(sc->build_tuple_ptrs.size(), 0);
            },
            "Grace slice match flags alloc failed"));
      }
      slice_ctx = std::move(sc);
      slice_mode = SliceMode::kTuple;
      slice_reserved_bytes = res_b;
      slice_index_reserved_bytes = grant_cache != nullptr ? prepaid : 0;
      slice_index_dropped = false;
    }
    RETURN_IF_FAIL(RewindProbeReader());
    probe_state.Reset();
    unmatched_build_cursor = 0;
    draining_unmatched_build = false;
    pending_build_tile.Reset();
    pending_build_row = 0;
    pending_build_skip_rows = 0;
    next_build_seg_idx = build_segs.size();
    next_build_offset = 0;
    build_eof = true;
    FlushUnusedCache(grant_cache);
    return true;
  }

  size_t EstimateSliceRowFallbackBytes(size_t bn) const noexcept {
    size_t need =
        EstimateRowFallbackBytes(*slice_ctx, bn, /*include_rows=*/true);
    size_t var_bytes = 0;
    if (slice_mode == SliceMode::kInt64Tile &&
        slice_ctx->build_tile.has_value()) {
      const TileView& bt = *slice_ctx->build_tile;
      for (size_t c = 0; c < bt.ColumnCount(); ++c) {
        const TileColumnView& col = bt.Col(c);
        if (col.phys_type.kind == PhysTypeKind::kSlice16) {
          for (uint32_t r = 0; r < bt.Size(); ++r) {
            const uint32_t pr = bt.MapRow(r);
            if (pr == kNullRowIndex || col.IsNullPhysical(pr)) continue;
            const uint32_t len = tile_detail::ReadSlicePhysical(col, pr).length;
            var_bytes = var_bytes > SIZE_MAX - len ? SIZE_MAX : var_bytes + len;
          }
        } else if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
          for (uint32_t r = 0; r < bt.Size(); ++r) {
            const uint32_t pr = bt.MapRow(r);
            if (pr == kNullRowIndex || col.IsNullPhysical(pr)) continue;
            const size_t vb = EstimateValueMemoryBytes(col.ValueAtPhysical(pr));
            const size_t extra = vb > sizeof(Value) ? (vb - sizeof(Value)) : 0;
            var_bytes =
                var_bytes > SIZE_MAX - extra ? SIZE_MAX : var_bytes + extra;
          }
        }
      }
    } else if (slice_mode == SliceMode::kTuple &&
               slice_ctx->build_tuples.has_value()) {
      const size_t row_w = slice_ctx->build_tuples->Layout().RowWidth();
      const size_t fixed =
          (row_w == 0 || bn > SIZE_MAX / row_w) ? SIZE_MAX : (bn * row_w);
      const size_t mem = slice_ctx->build_tuples->MemoryBytes();
      var_bytes = mem > fixed ? (mem - fixed) : 0;
    }
    return need > SIZE_MAX - var_bytes ? SIZE_MAX : (need + var_bytes);
  }

  Status ReserveDemoteBytes(size_t delta) {
    if (grant_cache == nullptr || delta == 0) {
      return Status::kSuccess;
    }
    bool reserved = false;
    if (reload_gate != nullptr) {
      uint64_t epoch = reload_gate->Epoch();
      size_t stalled_waits = 0;
      while (true) {
        if (grant_cache->Reserve(delta)) {
          reserved = true;
          break;
        }
        FlushUnusedCache(grant_cache);
        if (side != nullptr && side->cached_bytes > 0) {
          side->DropCache();
          if (grant_cache->Reserve(delta)) {
            reserved = true;
            break;
          }
        }
        RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
        const uint64_t prev_epoch = epoch;
        if (!reload_gate->WaitIfActive(&epoch)) {
          break;
        }
        if (epoch == prev_epoch) {
          if (++stalled_waits >= 4U) {
            break;
          }
        } else {
          stalled_waits = 0;
        }
      }
    } else {
      FlushUnusedCache(grant_cache);
      reserved = grant_cache->Reserve(delta);
      if (!reserved && side != nullptr && side->cached_bytes > 0) {
        side->DropCache();
        reserved = grant_cache->Reserve(delta);
      }
    }
    if (!reserved) {
      return StatusError(Sc::kMemoryLimitExceeded,
                         "Grace slice row demotion grant exhausted");
    }
    return Status::kSuccess;
  }

  Status ReloadPartitionAsRowOrSkew() {
    auto reset_build_cursor = [&]() noexcept {
      build_slice_reader.reset();
      reader_seg_idx = std::numeric_limits<size_t>::max();
      pending_build_tile.Reset();
      pending_build_row = 0;
      pending_chunk_disk_seg_idx = 0;
      pending_chunk_disk_offset = 0;
      pending_chunk_disk_row = 0;
      next_build_seg_idx = 0;
      next_build_offset = 0;
      pending_build_skip_rows = 0;
      build_eof = false;
      probe_pass_eof = false;
      draining_unmatched_build = false;
      emitting_unmatched_probe_pass = false;
      unmatched_build_cursor = 0;
      finished = false;
      probe_state.Reset();
    };
    auto reset_failed_reload = [&](bool mark_retry) noexcept {
      FreeContainer(probe_matched_bits);
      FreeContainer(probe_unknown_bits);
      chunked_skew_mode = false;
      ClearSlice();
      reset_build_cursor();
      retry_row_or_skew_reload = mark_retry;
    };
    force_row_mode = true;
    retry_row_or_skew_reload = false;
    FreeContainer(probe_matched_bits);
    FreeContainer(probe_unknown_bits);
    chunked_skew_mode = false;
    ClearSlice();
    reset_build_cursor();
    Status st = LoadNextBuildSlice();
    if (st.ok()) {
      return Status::kSuccess;
    }
    if (st.GetCode() != Sc::kMemoryLimitExceeded) {
      reset_failed_reload(/*mark_retry=*/false);
      return st;
    }
    ClearSlice();
    reset_build_cursor();
    chunked_skew_mode = true;
    if (KeepProbeUnmatched(*spec) ||
        (!spec->build_left && spec->kind == JoinKind::kSemi)) {
      const uint64_t mbytes = (probe_row_count / 8) +
                              static_cast<uint64_t>(probe_row_count % 8 != 0);
      if (mbytes > probe_matched_bits.max_size()) {
        reset_failed_reload(/*mark_retry=*/false);
        return StatusError(Sc::kTooBigData,
                           "spill join match bitmap is too large");
      }
      const bool unknown_bits =
          spec->mark_null_aware && spec->residual_predicate != nullptr;
      const uint64_t charge = unknown_bits ? mbytes * 2 : mbytes;
      if (grant_cache != nullptr && charge > 0) {
        const Status bm_st = ReserveDemoteBytes(static_cast<size_t>(charge));
        if (!bm_st.ok()) {
          reset_failed_reload(bm_st.GetCode() == Sc::kMemoryLimitExceeded);
          return bm_st;
        }
      }
      const Status alloc_st = RunAllocSafe(
          [&]() {
            probe_matched_bits.assign(static_cast<size_t>(mbytes), 0);
            if (unknown_bits) {
              probe_unknown_bits.assign(static_cast<size_t>(mbytes), 0);
            }
          },
          "Grace skew bitmap alloc failed");
      if (!alloc_st.ok()) {
        reset_failed_reload(alloc_st.GetCode() == Sc::kMemoryLimitExceeded);
        return alloc_st;
      }
    }
    st = LoadNextBuildSlice();
    if (st.ok()) {
      return Status::kSuccess;
    }
    reset_failed_reload(st.GetCode() == Sc::kMemoryLimitExceeded);
    return st;
  }

  Status DemoteSliceToRows() {
    if (slice_mode == SliceMode::kRow) {
      return Status::kSuccess;
    }
    if (slice_ctx == nullptr || batch_chain_cursor != kNil ||
        probe_state.active) {
      return StatusError(Sc::kCorrupt,
                         "cannot demote Grace slice mid-probe chain");
    }
    const size_t bn = slice_mode == SliceMode::kInt64Tile
                          ? slice_ctx->build_tile->Size()
                          : slice_ctx->build_tuples->RowCount();
    if (!slice_index_dropped) {
      if (slice_mode == SliceMode::kInt64Tile) {
        slice_ctx->hash_index = PipelineJoinHashIndex();
      } else {
        slice_ctx->tuple_index_ready = false;
        FreeContainer(slice_ctx->build_tuple_ptrs);
        slice_ctx->tuple_table = {};
        FreeContainer(slice_ctx->tuple_build_keys);
        FreeContainer(slice_ctx->tuple_probe_keys);
        if (slice_ctx->resident_grant_cache != nullptr) {
          slice_ctx->resident_grant_cache->ReleaseAll();
          slice_ctx->resident_grant_cache.reset();
        }
      }
      const size_t release_idx =
          std::min(slice_index_reserved_bytes, slice_reserved_bytes);
      if (grant_cache != nullptr && release_idx > 0) {
        grant_cache->Release(release_idx);
      }
      slice_reserved_bytes -= release_idx;
      slice_index_reserved_bytes = 0;
      slice_index_dropped = true;
      FlushUnusedCache(grant_cache);
    }
    const size_t need = EstimateSliceRowFallbackBytes(bn);
    const size_t bm_bytes =
        probe_matched_bits.capacity() + probe_unknown_bits.capacity();
    const size_t avail =
        budget_bytes > bm_bytes ? (budget_bytes - bm_bytes) : 0;
    if (probe_global_idx == 0 && enforce_budget_cap && budget_bytes > 0 &&
        need > avail) {
      return ReloadPartitionAsRowOrSkew();
    }
    size_t newly_reserved = 0;
    ScopeExit release_new([&]() noexcept {
      if (grant_cache != nullptr && newly_reserved > 0) {
        grant_cache->Release(newly_reserved);
        FlushUnusedCache(grant_cache);
      }
    });
    if (grant_cache != nullptr && need > 0) {
      const Status res_st = ReserveDemoteBytes(need);
      if (!res_st.ok()) {
        if (res_st.GetCode() == Sc::kMemoryLimitExceeded &&
            probe_global_idx == 0) {
          return ReloadPartitionAsRowOrSkew();
        }
        return res_st;
      }
      newly_reserved = need;
    }
    std::vector<Row> rows;
    std::vector<RowPosition> positions;
    if (slice_mode == SliceMode::kInt64Tile) {
      const TileView& bt = *slice_ctx->build_tile;
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            rows.reserve(bn);
            positions.reserve(bn);
            for (uint32_t i = 0; i < bt.Size(); ++i) {
              rows.push_back(bt.RowAt(i));
              positions.push_back(bt.PositionAt(i));
            }
          },
          "Grace slice tile demotion alloc failed"));
    } else {
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() -> Status {
            return DemoteTupleCollectionToRows(*slice_ctx->build_tuples, &rows,
                                               &positions);
          },
          "Grace slice tuple demotion alloc failed"));
    }
    const auto& bcols = BuildCols(*spec);
    KeyMode new_mode = KeyMode::kBytes;
    Vt new_int_t = Vt::kInt64;
    ASSIGN_OR_RETURN(bool, unused_same,
                     DetectInt64KeyMode(pipe_ctx, rows, bcols, any_null_safe,
                                        &new_mode, &new_int_t));
    (void)unused_same;
    std::vector<uint8_t> new_ci(bcols.size(), 0);
    bool unused_null = false;
    for (size_t i = 0; i < rows.size(); ++i) {
      RETURN_IF_FAIL(PollCancel(pipe_ctx, i));
      ObserveRowBuildKeyMeta(rows[i], bcols, new_ci, true, unused_null);
    }
    PipelineJoinHashIndex new_idx;
    const JoinSide new_side{.spec = *spec,
                            .rows = rows,
                            .ci = &new_ci,
                            .idx = &new_idx,
                            .mode = new_mode,
                            .int_t = new_int_t,
                            .any_ns = any_null_safe};
    RETURN_IF_FAIL(BuildHashIndexFromRows(pipe_ctx, new_side, &key_scratch));
    slice_build_rows = std::move(rows);
    slice_build_positions = std::move(positions);
    slice_key_ci = std::move(new_ci);
    slice_index = std::move(new_idx);
    key_mode = new_mode;
    int_key_type = new_int_t;
    slice_ctx->ReleaseResidentMemory();
    slice_ctx.reset();
    release_new.Release();
    const size_t keep_flags = probe_matched_bits.capacity() +
                              probe_unknown_bits.capacity() +
                              (KeepBuildUnmatched(*spec) ? bn : 0U);
    if (grant_cache != nullptr) {
      const size_t release_old = slice_reserved_bytes > keep_flags
                                     ? (slice_reserved_bytes - keep_flags)
                                     : 0;
      if (release_old > 0) {
        grant_cache->Release(release_old);
      }
      slice_reserved_bytes =
          newly_reserved + std::min(slice_reserved_bytes, keep_flags);
    } else {
      slice_reserved_bytes = 0;
    }
    slice_index_reserved_bytes = 0;
    slice_index_dropped = false;
    slice_mode = SliceMode::kRow;
    tuple_probe_hashes_valid = false;
    FlushUnusedCache(grant_cache);
    return Status::kSuccess;
  }

  Status LoadNextBuildSlice() {
    ClearSlice();
    if (build_eof || build_segs.empty()) {
      build_eof = true;
      return Status::kSuccess;
    }
    slice.PublishSpill();
    ooc::PartitionState::Reload reload(slice,
                                       [this]() noexcept { ClearSlice(); });
    ASSIGN_OR_RETURN(bool, loaded_columnar, TryLoadColumnarBuildSlice());
    if (loaded_columnar) {
      reload.Commit();
      return Status::kSuccess;
    }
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
    const size_t bm_bytes =
        probe_matched_bits.capacity() + probe_unknown_bits.capacity();
    const size_t avail =
        budget_bytes > bm_bytes ? (budget_bytes - bm_bytes) : 0;
    const size_t cap =
        chunked_skew_mode
            ? (avail > 0 ? std::max<size_t>(1024, avail / 2) : size_t{1024})
            : std::numeric_limits<size_t>::max();
    size_t slice_b = 0, res_b = 0;
    // Stage cursor in locals so a failed read/reserve/open stays retryable.
    TileArena warena = MakePipelineWireArena();
    TileView wtile;
    bool wtile_pinned = false;
    size_t wtile_alloc_bytes = 0;
    size_t wrow = pending_build_row, disk_seg = pending_chunk_disk_seg_idx,
           disk_base = pending_chunk_disk_row,
           skip_rows = pending_build_skip_rows;
    uint64_t disk_off = pending_chunk_disk_offset;
    if (wrow < pending_build_tile.Size()) {
      RETURN_IF_FAIL(CopyTileSuffixPinned(pending_build_tile, wrow, &wtile,
                                          &wtile_alloc_bytes));
      wtile_pinned = true;
      disk_base += wrow;
      wrow = 0;
    }
    while (true) {
      RETURN_IF_FAIL(Transaction::CheckThreadStatementTimeout());
      if (wrow >= wtile.Size()) {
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
          ResetWireTile(
              pipe_ctx, warena, wtile,
              query_grant != nullptr && query_grant->SpillRequested());
          wtile_pinned = false;
          ASSIGN_OR_RETURN(bool, has,
                           ReadTile(build_slice_reader.get(), warena, &wtile,
                                    &codec_scratch));
          if (has) {
            wrow = std::min<size_t>(skip_rows, wtile.Size());
            skip_rows = 0;
            got = true;
            break;
          }
          ++seg_idx;
          skip_rows = 0;
        }
        if (!got) {
          ResetWireTile(nullptr, warena, wtile,
                        /*release=*/true);
          reached_eof = true;
          break;
        }
      }
      bool full = false;
      while (wrow < wtile.Size()) {
        Row row = wtile.RowAt(static_cast<uint32_t>(wrow));
        uint32_t side_rid = 0;
        if (side != nullptr) {
          RETURN_IF_FAIL(StripGraceRowId(&row, &side_rid));
        }
        const size_t rb =
            RowMemBytes(row) + (side != nullptr ? sizeof(uint32_t) : 0U);
        const size_t ni = BuildIndexBytes(*spec, slice_build_rows.size() + 1);
        const size_t vd =
            VecGrowthBytes(slice_build_rows) +
            VecGrowthBytes(slice_build_positions) +
            (side != nullptr ? VecGrowthBytes(slice_row_ids) : 0U);
        const size_t need = slice_b + rb + ni + vd;
        if (chunked_skew_mode && !slice_build_rows.empty() &&
            (WillAdd2Exceed(slice_b, rb, ni, cap) || need > cap)) {
          full = true;
          break;
        }
        if (!chunked_skew_mode && enforce_budget_cap &&
            !slice_build_rows.empty() &&
            (WillAdd2Exceed(slice_b, rb, ni, avail) ||
             need + bm_bytes > budget_bytes)) {
          if (!KeepProbeUnmatched(*spec) &&
              (spec->build_left || spec->kind != JoinKind::kSemi)) {
            chunked_skew_mode = true;
            full = true;
            break;
          }
          return StatusError(Sc::kMemoryLimitExceeded,
                             "slice index grant exhausted");
        }
        if (grant_cache != nullptr && need + bm_bytes > res_b) {
          const size_t d = (need + bm_bytes) - res_b;
          const Status res_st = ReserveSliceDelta(d, slice_build_rows.empty());
          if (!res_st.ok()) {
            if (res_st.GetCode() == Sc::kMemoryLimitExceeded &&
                !slice_build_rows.empty()) {
              if (chunked_skew_mode) {
                full = true;
                break;
              }
              if (!KeepProbeUnmatched(*spec) &&
                  (spec->build_left || spec->kind != JoinKind::kSemi)) {
                chunked_skew_mode = true;
                full = true;
                break;
              }
            }
            return res_st;
          }
          res_b += d;
        }
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              ReserveGeometric(slice_build_rows, 1);
              ReserveGeometric(slice_build_positions, 1);
              if (side != nullptr) {
                ReserveGeometric(slice_row_ids, 1);
                slice_row_ids.push_back(side_rid);
              }
              slice_build_rows.push_back(std::move(row));
              slice_build_positions.push_back(
                  wtile.PositionAt(static_cast<uint32_t>(wrow)));
            },
            "Grace slice row alloc failed", Sc::kMemoryLimitExceeded,
            "Grace slice buffer too large"));
        slice_b += rb;
        ++wrow;
      }
      const size_t ib = BuildIndexBytes(*spec, slice_build_rows.size());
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
    if (wrow >= wtile.Size()) {
      wtile.Reset();
      wrow = 0;
      c_disk_row = 0;
    } else {
      if (wrow > 0 || !wtile_pinned) {
        TileView pinned_suffix;
        RETURN_IF_FAIL(CopyTileSuffixPinned(wtile, wrow, &pinned_suffix,
                                            &wtile_alloc_bytes));
        wtile = std::move(pinned_suffix);
        wrow = 0;
      }
      pending_b = std::max(EstimateTileMemoryBytes(wtile), wtile_alloc_bytes);
    }
    if (grant_cache != nullptr && pending_b > 0 &&
        !grant_cache->Reserve(pending_b)) {
      wtile.Reset();
      wrow = 0;
      c_seg = disk_seg;
      c_off = disk_off;
      c_skip = c_disk_row;
      c_disk_row = 0;
    }
    if (slice_build_rows.empty()) {
      build_eof = reached_eof;
      reload.Commit();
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
    pending_build_tile = std::move(wtile);
    pending_build_row = wrow;
    pending_chunk_disk_seg_idx = disk_seg;
    pending_chunk_disk_offset = disk_off;
    pending_chunk_disk_row = c_disk_row;
    next_build_seg_idx = c_seg;
    next_build_offset = c_off;
    pending_build_skip_rows = c_skip;
    build_eof = reached_eof &&
                (pending_build_row >= pending_build_tile.Size()) &&
                pending_build_skip_rows == 0;
    FlushUnusedCache(grant_cache);
    reload.Commit();
    return Status::kSuccess;
  }

  StatusOr<ProbeRead> EnsureProbeTile(bool out_nonempty, bool check_eof_flag) {
    while (probe_row_in_chunk >= active_probe_tile.Size()) {
      if ((check_eof_flag && probe_pass_eof) || !probe_reader) {
        probe_pass_eof = true;
        ResetWireTile(nullptr, active_probe_arena, active_probe_tile,
                      /*release=*/true);
        return ProbeRead::kEof;
      }
      if (out_nonempty) {
        return ProbeRead::kYield;
      }
      const auto offset = probe_reader->Offset();
      const bool drop_retained =
          query_grant != nullptr && query_grant->SpillRequested();
      ResetWireTile(nullptr, active_probe_arena, active_probe_tile,
                    drop_retained);
      auto next = ReadTile(probe_reader.get(), active_probe_arena,
                           &active_probe_tile, &codec_scratch);
      if (!next.HasValue() &&
          next.GetStatus().GetCode() == Sc::kMemoryLimitExceeded) {
        const bool had_relief =
            active_probe_arena.CapacityBytes() > 0 ||
            (side != nullptr && side->cached_bytes > 0) ||
            (grant_cache != nullptr && grant_cache->CachedBytes() > 0);
        ResetWireTile(nullptr, active_probe_arena, active_probe_tile,
                      /*release=*/true);
        if (side != nullptr && side->cached_bytes > 0) {
          side->DropCache();
        }
        FlushUnusedCache(grant_cache);
        probe_row_in_chunk = 0;
        RETURN_IF_FAIL(probe_reader->Seek(offset));
        if (had_relief) {
          next = ReadTile(probe_reader.get(), active_probe_arena,
                          &active_probe_tile, &codec_scratch);
        }
      }
      if (!next.HasValue()) {
        ResetWireTile(nullptr, active_probe_arena, active_probe_tile,
                      /*release=*/true);
        probe_row_in_chunk = 0;
        RETURN_IF_FAIL(probe_reader->Seek(offset));
        return next.GetStatus();
      }
      if (!next.Value()) {
        size_t next_idx = probe_seg_idx + 1;
        while (next_idx < probe_segs.size() &&
               probe_segs[next_idx] == kInvalidSeg) {
          ++next_idx;
        }
        if (next_idx >= probe_segs.size()) {
          probe_seg_idx = next_idx;
          probe_reader.reset();
          probe_pass_eof = true;
          ResetWireTile(nullptr, active_probe_arena, active_probe_tile,
                        /*release=*/true);
          return ProbeRead::kEof;
        }
        std::unique_ptr<SpillSegmentReader> next_reader;
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() {
              next_reader = std::make_unique<SpillSegmentReader>(
                  spill_store, probe_segs[next_idx], io_buf_bytes);
            },
            "Grace probe reader alloc failed"));
        RETURN_IF_FAIL(next_reader->Open());
        probe_reader = std::move(next_reader);
        probe_seg_idx = next_idx;
        continue;
      }
      probe_row_in_chunk = 0;
      batch_chain_cursor = kNil;
      tuple_probe_hashes_valid = false;
    }
    if (probe_global_idx >= probe_row_count) {
      return StatusError(Sc::kCorrupt, "spill join probe row count mismatch");
    }
    return ProbeRead::kReady;
  }

  StatusOr<bool> FinishBuildSlice(bool out_nonempty) {
    if (!build_eof) {
      if (out_nonempty) {
        return true;
      }
      RETURN_IF_FAIL(LoadNextBuildSlice());
      if (!slice_build_rows.empty()) {
        return false;
      }
    }
    if (chunked_skew_mode && KeepProbeUnmatched(*spec) && HasProbeSegments()) {
      RETURN_IF_FAIL(RewindProbeReader());
      emitting_unmatched_probe_pass = true;
      return false;
    }
    finished = true;
    return true;
  }

  struct CursorSnapshot {
    bool emitting_unmatched_probe_pass{false};
    bool draining_unmatched_build{false};
    bool finished{false};
    size_t probe_row_in_chunk{0};
    size_t batch_chain_cursor{kNil};
    uint64_t probe_global_idx{0};
    size_t unmatched_build_cursor{0};
    bool state_active{false};
    bool matched_any{false};
    bool has_non_safe_null{false};
    bool residual_unknown{false};
    uint64_t gidx{0};
    int64_t probe_ordinal{0};
    size_t next_entry{kNil};
    Row state_row;
    RowPosition state_pos;
    std::vector<ProbeBitUndo> bit_undo;
    bool valid{false};
  };

  static Status StripTaggedProbeOrdinal(Row* row, size_t expected_left_width,
                                        int64_t* ord_out) noexcept {
    if (row->Count() != expected_left_width + 1 ||
        row->values_.back().IsNull() ||
        row->values_.back().type != ValueType::kInt64) {
      return StatusError(Sc::kCorrupt,
                         "ordered hash join probe row missing ordinal");
    }
    *ord_out = row->values_.back().value.int_value;
    row->values_.pop_back();
    return Status::kSuccess;
  }

  CursorSnapshot SaveCursor() const {
    CursorSnapshot s;
    s.emitting_unmatched_probe_pass = emitting_unmatched_probe_pass;
    s.draining_unmatched_build = draining_unmatched_build;
    s.finished = finished;
    s.probe_row_in_chunk = probe_row_in_chunk;
    s.batch_chain_cursor = batch_chain_cursor;
    s.probe_global_idx = probe_global_idx;
    s.unmatched_build_cursor = unmatched_build_cursor;
    s.state_active = probe_state.active;
    if (probe_state.active) {
      s.matched_any = probe_state.matched_any;
      s.has_non_safe_null = probe_state.has_non_safe_null;
      s.residual_unknown = probe_state.residual_unknown;
      s.gidx = probe_state.gidx;
      s.probe_ordinal = probe_state.probe_ordinal;
      s.next_entry = probe_state.next_entry;
      s.state_row = probe_state.row;
      s.state_pos = probe_state.pos;
    }
    s.valid = true;
    return s;
  }

  void RestoreCursor(CursorSnapshot& s) noexcept {
    if (!s.valid) return;
    for (auto it = s.bit_undo.rbegin(); it != s.bit_undo.rend(); ++it) {
      std::vector<uint8_t>* bits =
          it->target == ProbeBitTarget::kProbeMatched   ? &probe_matched_bits
          : it->target == ProbeBitTarget::kProbeUnknown ? &probe_unknown_bits
                                                        : &slice_build_matched;
      if (it->byte_idx < bits->size()) {
        (*bits)[it->byte_idx] = it->old_val;
      }
    }
    s.bit_undo.clear();
    emitting_unmatched_probe_pass = s.emitting_unmatched_probe_pass;
    draining_unmatched_build = s.draining_unmatched_build;
    finished = s.finished;
    probe_row_in_chunk = s.probe_row_in_chunk;
    batch_chain_cursor = s.batch_chain_cursor;
    tuple_probe_hashes_valid = false;
    probe_global_idx = s.probe_global_idx;
    unmatched_build_cursor = s.unmatched_build_cursor;
    if (s.state_active) {
      probe_state.active = true;
      probe_state.matched_any = s.matched_any;
      probe_state.has_non_safe_null = s.has_non_safe_null;
      probe_state.residual_unknown = s.residual_unknown;
      probe_state.gidx = s.gidx;
      probe_state.probe_ordinal = s.probe_ordinal;
      probe_state.next_entry = s.next_entry;
      probe_state.row = std::move(s.state_row);
      probe_state.pos = s.state_pos;
    } else {
      probe_state.Reset();
    }
  }

  Status NextTile(JoinOutTile* out, size_t max_rows,
                  CursorSnapshot* snap = nullptr,
                  std::vector<int64_t>* out_ordinals = nullptr) {
    auto capture = [&]() {
      if (snap != nullptr && out->Empty()) {
        *snap = SaveCursor();
      }
    };
    if (retry_row_or_skew_reload) {
      RETURN_IF_FAIL(ReloadPartitionAsRowOrSkew());
    } else if (slice.Partitioned()) {
      RETURN_IF_FAIL(LoadNextBuildSlice());
    }
    if (finished) {
      return Status::kSuccess;
    }
    capture();
    BuildIdEmitter side_ids{};
    if (side != nullptr) {
      if (out->Empty()) {
        emit_ids.clear();
      }
      RETURN_IF_FAIL(EnsureSideScratch(std::max(max_rows, out->Cap())));
      side_ids = BuildIdEmitter{.out = &emit_ids,
                                .null_pad_id = kNullRowIndex,
                                .has_null_pad = true,
                                .raw_ids = true};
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
          if (snap != nullptr && out->Empty()) snap->valid = false;
          ASSIGN_OR_RETURN(ProbeRead, pr,
                           EnsureProbeTile(!out->Empty(), false));
          if (pr != ProbeRead::kReady) {
            finished = (pr == ProbeRead::kEof);
            return Status::kSuccess;
          }
          capture();
          if (!chunked_skew_mode && !spec->preserve_probe_order &&
              side == nullptr && spec->kind != JoinKind::kNullAwareAnti &&
              !spec->mark_null_aware) {
            if (slice_ctx == nullptr) {
              RETURN_IF_FAIL(MakeSliceContext(&slice_ctx));
              slice_ctx->build_total_rows = 0;
              slice_ctx->build_has_null_key = false;
            }
            const size_t before_row = probe_row_in_chunk;
            ASSIGN_OR_RETURN(bool, emitted_empty,
                             TryEmitEmptyBuildProbeBatch(
                                 *slice_ctx, active_probe_tile, max_rows,
                                 &probe_row_in_chunk, &probe_match_indices, out,
                                 Stats(), side_ids, pipe_ctx));
            if (emitted_empty) {
              probe_global_idx += (probe_row_in_chunk - before_row);
              continue;
            }
          }
          const auto ri = static_cast<uint32_t>(probe_row_in_chunk++);
          Row prow = active_probe_tile.RowAt(ri);
          const RowPosition ppos = active_probe_tile.PositionAt(ri);
          int64_t probe_ord = 0;
          if (spec->preserve_probe_order) {
            RETURN_IF_FAIL(StripTaggedProbeOrdinal(
                &prow, spec->left_schema.ColumnCount(), &probe_ord));
          }
          const uint64_t gidx = probe_global_idx++;
          if (!TestBit(&probe_matched_bits, gidx)) {
            const bool null_aware_anti =
                spec->kind == JoinKind::kNullAwareAnti && !any_null_safe &&
                build_total_rows > 0;
            if (null_aware_anti && build_has_null_key) {
              continue;
            }
            bool non_safe_null = false;
            if (null_aware_anti || spec->mark_null_aware) {
              const ExtractedJoinKey pk = ExtractJoinKey(
                  prow, probe_cols, KeyMode::kBytes, ValueType::kNull,
                  &key_scratch, ns, any_null_safe);
              non_safe_null = pk.has_non_safe_null;
            }
            if (null_aware_anti && non_safe_null) {
              continue;
            }
            RETURN_IF_FAIL(EmitUnmatchedProbeTuple(
                *spec, prow, ppos, out,
                MarkIsUnknown(*spec, Facts(), non_safe_null,
                              TestBit(&probe_unknown_bits, gidx))));
            if (side != nullptr) {
              emit_ids.push_back(kNullRowIndex);
            }
            if (out_ordinals != nullptr) {
              RETURN_IF_FAIL(
                  RunAllocSafe([&]() { out_ordinals->push_back(probe_ord); }));
            }
          }
        }
        continue;
      }
      if (draining_unmatched_build) {
        capture();
        const size_t ids_before = emit_ids.size();
        size_t build_count = slice_build_rows.size();
        if (slice_mode == SliceMode::kInt64Tile && slice_ctx != nullptr &&
            slice_ctx->build_tile.has_value()) {
          build_count = slice_ctx->build_tile->Size();
          RETURN_IF_FAIL(DrainUnmatchedBuildTile(
              pipe_ctx, *spec, *slice_ctx->build_tile, slice_build_matched,
              &unmatched_build_cursor, out, max_rows, side_ids));
        } else if (slice_mode == SliceMode::kTuple && slice_ctx != nullptr &&
                   slice_ctx->build_tuples.has_value()) {
          build_count = slice_ctx->build_tuple_ptrs.size();
          RETURN_IF_FAIL(DrainUnmatchedBuildTuples(
              pipe_ctx, *spec, *slice_ctx->build_tuples,
              slice_ctx->build_tuple_ptrs, slice_build_matched,
              &unmatched_build_cursor, out, max_rows, side_ids));
        } else {
          RETURN_IF_FAIL(DrainUnmatchedBuildRows(
              pipe_ctx, *spec, slice_build_rows, slice_build_positions,
              slice_build_matched, &unmatched_build_cursor, out, max_rows,
              side_ids));
        }
        RETURN_IF_FAIL(TranslateSideIds(ids_before));
        if (unmatched_build_cursor < build_count) {
          return Status::kSuccess;
        }
        ASSIGN_OR_RETURN(bool, stop, FinishBuildSlice(!out->Empty()));
        if (stop) {
          return Status::kSuccess;
        }
        continue;
      }
      size_t probe_iter = 0;
      while (out->Size() < max_rows) {
        RETURN_IF_FAIL(PollCancel(nullptr, probe_iter++));
        if (!probe_state.active) {
          if (snap != nullptr && out->Empty()) snap->valid = false;
          ASSIGN_OR_RETURN(ProbeRead, pr, EnsureProbeTile(!out->Empty(), true));
          if (pr == ProbeRead::kYield) {
            return Status::kSuccess;
          }
          if (pr == ProbeRead::kEof) {
            if (!out->Empty()) {
              return Status::kSuccess;
            }
            if (KeepBuildUnmatched(*spec)) {
              draining_unmatched_build = true;
              break;
            }
            ASSIGN_OR_RETURN(bool, stop, FinishBuildSlice(!out->Empty()));
            if (stop) {
              return Status::kSuccess;
            }
            capture();
            break;
          }
          capture();
          if (slice_mode != SliceMode::kRow && slice_ctx != nullptr) {
            if (slice_index_dropped) {
              if (!out->Empty()) {
                return Status::kSuccess;
              }
              RETURN_IF_FAIL(DemoteSliceToRows());
              continue;
            }
            const size_t before_row = probe_row_in_chunk;
            std::vector<uint8_t>* matched_ptr =
                KeepBuildUnmatched(*spec) ? &slice_build_matched : nullptr;
            if (slice_mode == SliceMode::kInt64Tile) {
              ASSIGN_OR_RETURN(
                  bool, probed,
                  TryProbeInt64Batch(*slice_ctx, active_probe_tile, probe_cols,
                                     max_rows,
                                     /*check_rf=*/false, &probe_row_in_chunk,
                                     &batch_chain_cursor, &probe_match_indices,
                                     &build_match_indices, out, Stats(),
                                     matched_ptr, {}, nullptr, side_ids,
                                     /*probe_in_out_arena=*/false, pipe_ctx));
              if (probed) {
                probe_global_idx += (probe_row_in_chunk - before_row);
                continue;
              }
              if (!out->Empty()) {
                return Status::kSuccess;
              }
              RETURN_IF_FAIL(DemoteSliceToRows());
              continue;
            }
            if (CanProbeTupleBatch(*slice_ctx, active_probe_tile)) {
              RETURN_IF_FAIL(ProbeTupleBatch(
                  pipe_ctx, *slice_ctx, active_probe_tile, max_rows,
                  &probe_row_in_chunk, &batch_chain_cursor,
                  &probe_match_indices, &tuple_probe_bptrs, out, Stats(),
                  matched_ptr, nullptr, nullptr,
                  side_ids.Active() ? &build_match_indices : nullptr, side_ids,
                  &tuple_probe_hashes, &tuple_probe_has_null,
                  &tuple_probe_hashes_valid, allow_slice_jit));
              probe_global_idx += (probe_row_in_chunk - before_row);
              if (slice_ctx->tuple_residual != nullptr && !out->Empty()) {
                return Status::kSuccess;
              }
              continue;
            }
            if (!out->Empty()) {
              return Status::kSuccess;
            }
            RETURN_IF_FAIL(DemoteSliceToRows());
            continue;
          }
          const auto ri = static_cast<uint32_t>(probe_row_in_chunk++);
          probe_state.row = active_probe_tile.RowAt(ri);
          probe_state.pos = active_probe_tile.PositionAt(ri);
          probe_state.gidx = probe_global_idx++;
          if (spec->preserve_probe_order) {
            RETURN_IF_FAIL(StripTaggedProbeOrdinal(
                &probe_state.row, spec->left_schema.ColumnCount(),
                &probe_state.probe_ordinal));
          }
          const JoinSide side = Side();
          RETURN_IF_FAIL(MaybePromoteRowCiAndRebuild(
              nullptr, side, probe_state.row, &key_scratch));
          LookupProbeRow(side, probe_state, &key_scratch);
        }
        const int64_t cur_ord = probe_state.probe_ordinal;
        const size_t before_out = out->Size();
        const size_t ids_before = emit_ids.size();
        RETURN_IF_FAIL(StepActiveProbeRow(
            *spec, slice_index, slice_build_rows, slice_build_positions,
            &slice_build_matched, chunked_skew_mode, Facts(),
            &probe_matched_bits, &probe_unknown_bits, &probe_state, out,
            max_rows, nullptr, side_ids,
            snap != nullptr ? &snap->bit_undo : nullptr));
        RETURN_IF_FAIL(TranslateSideIds(ids_before));
        if (out_ordinals != nullptr && out->Size() > before_out) {
          const size_t added = out->Size() - before_out;
          RETURN_IF_FAIL(RunAllocSafe([&]() {
            out_ordinals->insert(out_ordinals->end(), added, cur_ord);
          }));
        }
      }
    }
    return Status::kSuccess;
  }
};

struct OocAdaptiveHashProbeSource::HybridGraceProbeState {
  // One probe-stream lane for deadlock-free parallel hybrid Grace probing.
  // Each lane holds `mu` for at most one output batch so idle workers (or a
  // single caller polling lanes sequentially) can steal remaining tiles from
  // other lanes without blocking on a cross-worker barrier.
  struct alignas(64) Lane {
    Lane() = default;
    Lane(const Lane&) = delete;
    Lane& operator=(const Lane&) = delete;
    Lane(Lane&&) = delete;
    Lane& operator=(Lane&&) = delete;
    ~Lane() { ReleaseAll(); }

    void ReleaseAll() noexcept {
      probe_state.Reset();
      scratch.Reset();
      tile.Reset();
      arena.ReleaseAll();
      probe_ops_kernel.reset();
      probe_ops.clear();
      FreeContainer(p0_rows);
      FreeContainer(hashes);
      FreeContainer(key_scratch);
      AbortWriters(buckets.writers, buckets.batches, &buckets.tile_stages);
      ResetCache(cache);
    }

    void ReleaseUpstreamWorker(PipelineSource* src, size_t lane_idx) noexcept {
      if (!worker_released && src != nullptr) {
        worker_released = true;
        src->ReleaseParallelWorker(lane_idx);
      }
    }

    std::mutex mu;
    std::atomic<bool> done{false};
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
    std::optional<JitBatchKernel> probe_ops_kernel;
    TileArena arena{nullptr, TileArenaBilling::kWire};
    TileView tile;
    TileView scratch;
    std::vector<uint32_t> p0_rows;
    size_t p0_cursor{0};
    ProbeState probe_state;
    std::string key_scratch;
    SwcJitCache swc_jit;
    std::vector<uint64_t> hashes;
    GraceBucketSet buckets;
    std::optional<BatchCache> cache;
    bool probe_eof{false};
    bool early_stop{false};
    bool buckets_flushed{false};
    bool worker_released{false};
    Status fatal_error{Status::kSuccess};
  };

  // Serial hybrid state (used when `grace_hybrid_parallel_ == false`).
  GraceBucketSet buckets;
  bool draining_p0_unmatched{false};
  size_t p0_unmatched_idx{0};

  // Parallel hybrid state (shell stays allocated until source destruction so
  // workers observing `!grace_published_` never race with `.reset()`).
  std::vector<std::unique_ptr<Lane>> lanes;
  std::atomic<size_t> remaining_lanes{0};
  std::atomic<bool> any_early_stop{false};
  std::atomic<bool> has_fatal_error{false};
  // Guarded by `grace_producer_mu_`.
  bool lanes_marked_complete{false};
  bool p0_unmatched_started{false};
};

struct alignas(64) OocAdaptiveHashProbeSource::ParallelProbeWorkerState {
  // Shared, write-once row-index fallback for parallel tuple-indexed probes.
  // Stays empty (0 bytes) unless a probe tile fails CanProbeTupleBatch. Never
  // mutates `jc.build_rows` or `jc.hash_index`, keeping concurrent tuple-path
  // workers and `jc.BuildRowCount()` race-free; folding all text-capable keys
  // once keeps `ActiveProbeRowState::next_entry` valid across batches.
  struct SharedFallback {
    std::mutex mu;
    std::atomic<bool> ready{false};
    bool fold_all_text{false};
    std::optional<BatchCache> grant_cache;
    std::vector<Row> owned_rows;
    std::vector<RowPosition> owned_positions;
    std::vector<uint8_t> key_ci;
    PipelineJoinHashIndex index;
    KeyMode key_mode{KeyMode::kBytes};
    Vt int_key_type{Vt::kInt64};

    ~SharedFallback() {
      ReleaseRows(owned_rows, owned_positions);
      index = PipelineJoinHashIndex();
      ReleaseCache(CachePtr(grant_cache));
    }

    [[nodiscard]] Status EnsureInitialized(PipelineContext* ctx,
                                           const JoinCtx& jc,
                                           std::string* key_scratch) {
      if (ready.load(std::memory_order_acquire)) {
        return Status::kSuccess;
      }
      std::scoped_lock lock(mu);
      if (ready.load(std::memory_order_relaxed)) {
        return Status::kSuccess;
      }
      const bool need_demote = jc.build_rows.empty() &&
                               jc.build_tuples.has_value() &&
                               !jc.build_tuples->Empty();
      const size_t bn =
          need_demote ? jc.build_tuples->RowCount() : jc.build_rows.size();
      const size_t need_bytes = EstimateRowFallbackBytes(jc, bn, need_demote);
      ScopeExit rollback([&]() noexcept {
        ReleaseRows(owned_rows, owned_positions);
        index = PipelineJoinHashIndex();
        key_ci.clear();
        ReleaseCache(CachePtr(grant_cache));
        grant_cache.reset();
      });
      if (ctx != nullptr && need_bytes > 0) {
        grant_cache.emplace(&ctx->grant, ComputeOocGrantRefillBytes(
                                             need_bytes, /*min_b=*/4096));
        if (!grant_cache->Reserve(need_bytes)) {
          return StatusError(
              Sc::kMemoryLimitExceeded,
              "hash join parallel collation fallback exceeds grant");
        }
      }
      if (need_demote) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() -> Status {
              return DemoteTupleCollectionToRows(*jc.build_tuples, &owned_rows,
                                                 &owned_positions);
            },
            "hash join parallel tuple demotion failed"));
      }
      const auto& bcols = BuildCols(jc.spec);
      const auto& pcols = ProbeCols(jc.spec);
      const Schema& bschema = BuildSchema(jc.spec);
      const Schema& pschema = ProbeSchema(jc.spec);
      key_ci.assign(bcols.size(), 0);
      for (size_t i = 0; i < bcols.size() && i < jc.build_key_ci.size(); ++i) {
        key_ci[i] |= jc.build_key_ci[i];
      }
      if (fold_all_text) {
        auto may_hold_text = [](ValueType t) noexcept {
          return t == ValueType::kVarChar || t == ValueType::kStruct ||
                 t == ValueType::kArray;
        };
        for (size_t i = 0; i < bcols.size(); ++i) {
          if (bcols[i] >= bschema.ColumnCount() ||
              may_hold_text(bschema.GetColumn(bcols[i]).Type()) ||
              (i < pcols.size() &&
               (pcols[i] >= pschema.ColumnCount() ||
                may_hold_text(pschema.GetColumn(pcols[i]).Type())))) {
            key_ci[i] = 1;
          }
        }
      }
      const auto& rows = need_demote ? owned_rows : jc.build_rows;
      if (AnyKeyFolds(key_ci)) {
        key_mode = KeyMode::kBytes;
      } else if (need_demote) {
        ASSIGN_OR_RETURN(bool, unused_same,
                         DetectInt64KeyMode(ctx, rows, bcols, jc.any_null_safe,
                                            &key_mode, &int_key_type));
        (void)unused_same;
      } else {
        key_mode = jc.key_mode;
        int_key_type = jc.int_key_type;
      }
      const JoinSide side{.spec = jc.spec,
                          .rows = rows,
                          .ci = &key_ci,
                          .idx = &index,
                          .mode = key_mode,
                          .int_t = int_key_type,
                          .any_ns = jc.any_null_safe,
                          .tile = nullptr};
      RETURN_IF_FAIL(BuildHashIndexFromRows(ctx, side, key_scratch));
      rollback.Release();
      ready.store(true, std::memory_order_release);
      return Status::kSuccess;
    }
  };

  OocHashProbeStats stats;
  GraceWork grace;
  std::vector<std::shared_ptr<PipelineOperator>> probe_ops;
  std::optional<JitBatchKernel> probe_ops_kernel;
  TileArena active_probe_arena{nullptr, TileArenaBilling::kExternallyAccounted};
  TileView active_probe_tile;
  TileView scratch_tile;
  size_t active_probe_row{0};
  size_t batch_chain_cursor{PipelineJoinHashIndex::kNil};
  std::vector<uint32_t> probe_match_indices;
  std::vector<uint32_t> build_match_indices;
  std::vector<uint64_t> tuple_probe_hashes;
  std::vector<uint8_t> tuple_probe_has_null;
  std::vector<const uint8_t*> tuple_probe_bptrs;
  bool tuple_probe_hashes_valid{false};
  std::unique_ptr<OocHashJoinContext::DictJoinRemapCache> dict_remap_cache;
  std::shared_ptr<SharedFallback> tuple_fallback;
  bool use_tuple_fallback{false};
  std::vector<uint32_t> surrogate_ids;
  bool probe_eof{false};
  bool probe_finished_signaled{false};
  bool draining_unmatched{false};
  ActiveProbeRowState probe_state;
  std::string key_scratch;
  std::vector<OocHashProbeStats> star_step_stats;
};

struct OocAdaptiveHashProbeSource::StarProbeChain {
  using ColOrigin = OocGroupAggSink::StarProbeLeafView::ColOrigin;
  struct Step {
    OocAdaptiveHashProbeSource* node{nullptr};
    OocHashJoinContext* jc{nullptr};
    ColOrigin key_origin;
    StageProgram::HtLayout layout{StageProgram::HtLayout::kFlatAoS16};
    const void* table_ptr{nullptr};
    uint64_t param0{0};
    uint64_t param1{0};
    const LowProbe::Entry* entries_ptr{nullptr};
    const RuntimeFilterGroup* runtime_filter{nullptr};
    bool is_semi{false};
    bool is_anti{false};
    bool need_build_rows{false};
  };
  std::shared_ptr<PipelineSource> leaf_source;
  std::vector<std::shared_ptr<PipelineOperator>> leaf_ops;
  std::vector<Step> steps;  // steps[0] = innermost, steps.back() = root
  std::vector<ColOrigin> out_cols;
  size_t required_leaf_cols{0};
  bool pos_from_leaf{true};
  size_t pos_dim_idx{0};
  bool need_leaf_phys{false};
  std::mutex stats_mu;
};

OocAdaptiveHashProbeSource::OocAdaptiveHashProbeSource(
    std::shared_ptr<OocHashJoinContext> join_ctx,
    std::shared_ptr<PipelineSource> probe_source,
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops, std::string label,
    std::optional<LambValue> required_ready)
    : join_ctx_(std::move(join_ctx)),
      required_ready_(required_ready),
      probe_source_(std::move(probe_source)),
      probe_ops_(std::move(probe_ops)),
      label_(std::move(label)) {
  // Record probe collation promotion risk (re-checked once deferred sources
  // bind at Finalize/Open so tuple uniqueness stays sound).
  if (join_ctx_ && probe_source_ && !join_ctx_->finalized) {
    RegisterProbeCollationSource(*join_ctx_, probe_source_, probe_ops_);
  }
}

OocAdaptiveHashProbeSource::~OocAdaptiveHashProbeSource() {
  dhj_chain_.reset();
  probe_order_sorter_.reset();
  star_chain_.reset();
  if (hybrid_state_ != nullptr && grace_hybrid_parallel_ &&
      probe_source_ != nullptr) {
    for (size_t i = 0; i < hybrid_state_->lanes.size(); ++i) {
      if (hybrid_state_->lanes[i] != nullptr) {
        hybrid_state_->lanes[i]->ReleaseUpstreamWorker(probe_source_.get(), i);
      }
    }
  }
  hybrid_state_.reset();
  for (auto& worker : parallel_workers_) CleanupGracePairs(worker->grace);
  CleanupGraceQueue();
  CleanupGracePairs(grace_);
  if (join_ctx_ != nullptr && emit_build_row_ids_) {
    // Keep the resident guard tied to join_ctx_ while OocGroupAggSink still
    // owns the build table (released by ReleaseResidentMemory or dtor).
    if (consumer_guard_.has_value() &&
        (join_ctx_->resident_grant_cache != nullptr ||
         join_ctx_->surrogate_dim != nullptr) &&
        !join_ctx_->resident_guard.has_value()) {
      join_ctx_->resident_guard = std::exchange(consumer_guard_, std::nullopt);
    }
    consumer_guard_.reset();
  } else {
    consumer_guard_.reset();
    if (join_ctx_ != nullptr) {
      join_ctx_->ReleaseResidentMemory();
    }
  }
}

void OocAdaptiveHashProbeSource::CleanupGracePairs(GraceWork& work) noexcept {
  work.cursor.reset();
  work.cache.reset();
  if (join_ctx_) {
    for (const PendingJoinPair& p : work.pending) {
      DropSegmentsIfAlive(join_ctx_->spill_store, join_ctx_->spill_store_alive,
                          p.build_segs);
      DropSegmentsIfAlive(join_ctx_->spill_store, join_ctx_->spill_store_alive,
                          p.probe_segs);
    }
  }
  work.pending.clear();
}

void OocAdaptiveHashProbeSource::CleanupGraceQueue() noexcept {
  if (join_ctx_) {
    for (const PendingJoinPair& p : grace_shared_queue_) {
      DropSegmentsIfAlive(join_ctx_->spill_store, join_ctx_->spill_store_alive,
                          p.build_segs);
      DropSegmentsIfAlive(join_ctx_->spill_store, join_ctx_->spill_store_alive,
                          p.probe_segs);
    }
  }
  grace_shared_queue_.clear();
  grace_shared_next_.store(0, std::memory_order_relaxed);
}

bool OocAdaptiveHashProbeSource::ClaimNextGracePair(GraceWork& work) noexcept {
  const size_t total = grace_shared_queue_.size();
  if (total == 0) {
    return false;
  }
  const size_t idx = grace_shared_next_.fetch_add(1, std::memory_order_relaxed);
  if (idx >= total) {
    return false;
  }
  work.pending.push_back(std::move(grace_shared_queue_[idx]));
  return true;
}

Status OocAdaptiveHashProbeSource::PullNextProbeTile(PipelineContext* ctx,
                                                     TileArena& arena,
                                                     TileView* out) {
  out->Reset();
  const bool use_reduced = join_ctx_->semi_intake_completed &&
                           join_ctx_->reduced_probe_store != nullptr;
  for (size_t iter = 0; !probe_eof_; ++iter) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    TileView cur;
    ResetWireTile(ctx, arena, cur);
    ASSIGN_OR_RETURN(bool, has,
                     use_reduced
                         ? join_ctx_->reduced_probe_store->NextTile(arena, &cur)
                         : probe_source_->NextTile(ctx, arena, &cur));
    if (!has) {
      probe_eof_ = true;
      if (!use_reduced) {
        if (probe_source_) probe_source_->MarkObservedComplete();
        for (const auto& op : probe_ops_) {
          if (op) op->MarkObservedComplete();
        }
      }
      ResetWireTile(ctx, arena, cur, /*release=*/true);
      break;
    }
    if (!use_reduced && probe_source_) {
      probe_source_->RecordObservedRows(cur.Size());
    }
    if (!use_reduced && !cur.Empty()) {
      TileView next;
      auto remaining = std::span(probe_ops_);
      RETURN_IF_FAIL(ApplyOperatorChainTile(
          ctx, remaining, arena, &cur, &next, &probe_eof_,
          /*materialize_selection=*/true, &probe_ops_kernel_));
    }
    if (!cur.Empty()) {
      RETURN_IF_FAIL(CheckSafeKeyGuardsOnProbeTile(ctx, *join_ctx_, cur));
      *out = std::move(cur);
      return Status::kSuccess;
    }
  }
  if (probe_eof_) {
    arena.ReleaseAll();
  }
  return Status::kSuccess;
}

size_t OocAdaptiveHashProbeSource::ComputeGracePartitionWorkers(
    PipelineContext* ctx, size_t max_workers, size_t active_buckets) const {
  if (max_workers <= 1 || ctx == nullptr || probe_source_ == nullptr ||
      !probe_source_->SupportsParallelPull()) {
    return 1;
  }
  size_t workers = ParallelWorkerCount(max_workers);
  if (const std::optional<size_t> src_max =
          probe_source_->MaxParallelWorkers(ctx);
      src_max.has_value()) {
    workers = std::min(workers, std::max<size_t>(1, *src_max));
  }
  if (workers <= 1) {
    return 1;
  }
  size_t eff_budget = ActiveBudget(*join_ctx_, ctx);
  if (const size_t grant = ctx->grant.GrantedBytes(); grant > 0) {
    const size_t used = ctx->grant.UsedBytes();
    const size_t avail = grant > used ? (grant - used) : 0;
    if (avail == 0) {
      return 1;
    }
    eff_budget = eff_budget > 0 ? std::min(eff_budget, avail) : avail;
  }
  if (eff_budget > 0) {
    const size_t buckets = std::max<size_t>(1, active_buckets);
    const size_t min_per_worker = buckets * size_t{4096};
    const size_t by_budget =
        std::max<size_t>(1, (eff_budget / 2) / min_per_worker);
    workers = std::min(workers, by_budget);
  }
  return std::max<size_t>(1, workers);
}

Status OocAdaptiveHashProbeSource::OpenProbeSourceParallelForGrace(
    PipelineContext* ctx, size_t part_workers) {
  auto& jc = *join_ctx_;
  if (probe_stream_opened_ ||
      (jc.semi_intake_completed && jc.semi_probe_rescan)) {
    if (probe_source_ == nullptr || !probe_source_->CanReset()) {
      return StatusError(
          Sc::kRuntimeError,
          probe_stream_opened_
              ? "cannot retry hash probe open: probe source is not resettable"
              : "semi-reduction rescan probe source is not resettable");
    }
    if (jc.semi_intake_completed && jc.semi_probe_rescan) {
      probe_source_->AllowObservedRescan();
    }
    RETURN_IF_FAIL(probe_source_->Reset(ctx));
  }
  probe_stream_opened_ = true;
  RETURN_IF_FAIL(probe_source_->OpenParallel(ctx, part_workers));
  probe_source_->MarkObservedStarted();
  if (jc.probe_may_promote_ci && jc.probe_source_weak.lock() == probe_source_) {
    RefreshProbeMayPromoteCollation(jc);
  }
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::OpenHybridGraceProbe(PipelineContext* ctx) {
  const size_t fanout = join_ctx_->build_buckets.size();
  const size_t budget = ActiveBudget(*join_ctx_, ctx);
  auto hs = std::make_unique<HybridGraceProbeState>();
  hs->buckets.Init(&ctx->spill_store, fanout,
                   SerialWriterBuf(*join_ctx_, budget, fanout), budget, 1);
  hybrid_state_ = std::move(hs);
  grace_hybrid_parallel_ = false;
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::OpenHybridGraceProbeParallel(
    PipelineContext* ctx, size_t part_workers) {
  auto& jc = *join_ctx_;
  const size_t fanout = jc.build_buckets.size();
  const size_t active_buckets = fanout > 1 ? (fanout - 1) : 1;
  const size_t budget = ActiveBudget(jc, ctx);
  const size_t grant = ctx->grant.GrantedBytes();
  size_t eff_budget = budget;
  if (grant > 0) {
    const size_t used = ctx->grant.UsedBytes();
    const size_t avail = grant > used ? (grant - used) : 0;
    eff_budget = budget > 0 ? std::min(budget, avail) : avail;
  }
  const bool bounded = (budget > 0 || grant > 0);
  const size_t pw_budget =
      bounded ? std::max<size_t>(size_t{4096}, eff_budget / part_workers) : 0;
  const size_t io_budget =
      bounded ? std::max<size_t>(size_t{4096}, eff_budget) : 0;
  const size_t wbuf = GraceWriterBufferBytesFor(
      pw_budget, active_buckets,
      GraceSerialIoBufferBytesFor(io_budget, jc.serial_io_buf_bytes));
  const size_t refill = ComputeOocGrantRefillBytes(pw_budget, /*min_b=*/4096);
  RETURN_IF_FAIL(OpenProbeSourceParallelForGrace(ctx, part_workers));
  ScopeExit release_all_lanes([&]() noexcept {
    if (probe_source_ != nullptr) {
      for (size_t w = 0; w < part_workers; ++w) {
        probe_source_->ReleaseParallelWorker(w);
      }
    }
  });
  std::unique_ptr<HybridGraceProbeState> hs;
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        hs = std::make_unique<HybridGraceProbeState>();
        hs->lanes.reserve(part_workers);
        for (size_t w = 0; w < part_workers; ++w) {
          auto lane = std::make_unique<HybridGraceProbeState::Lane>();
          lane->buckets.Init(&ctx->spill_store, fanout, wbuf, pw_budget,
                             /*start=*/1);
          lane->cache.emplace(&ctx->grant, refill);
          hs->lanes.push_back(std::move(lane));
        }
      },
      "Grace parallel hybrid state alloc failed"));
  RETURN_IF_FAIL(OpenClonedOps(
      ctx, probe_ops_, part_workers,
      [&](size_t w) -> auto& { return hs->lanes[w]->probe_ops; }));
  for (const auto& op : probe_ops_) {
    if (op) op->MarkObservedStarted();
  }
  hs->remaining_lanes.store(part_workers, std::memory_order_release);
  hybrid_state_ = std::move(hs);
  grace_hybrid_parallel_ = true;
  release_all_lanes.Release();
  return Status::kSuccess;
}

StatusOr<bool> OocAdaptiveHashProbeSource::ReadHybridGraceParallel(
    PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
    size_t max_rows) {
  auto& jc = *join_ctx_;
  auto& hs = *hybrid_state_;
  ParallelProbeWorkerState& pw = *parallel_workers_[worker_id];
  auto record_fatal = [&](const Status& st) -> Status {
    std::scoped_lock lock(grace_producer_mu_);
    if (grace_error_.ok()) {
      grace_error_ = st;
    }
    hs.has_fatal_error.store(true, std::memory_order_release);
    return grace_error_;
  };
  const auto& pcols = ProbeCols(jc.spec);
  const auto* ns = NullSafePtr(jc.spec, jc.any_null_safe);
  const uint32_t fbits = jc.root_fanout_bits;
  const bool use_bloom = jc.finalized && jc.grace_bloom.words != nullptr &&
                         jc.grace_bloom.count > 0 &&
                         std::has_single_bit(jc.grace_bloom.count);
  const size_t nlanes = hs.lanes.size();

  auto drain_lane = [&](size_t lane_idx, HybridGraceProbeState::Lane& lane,
                        bool* fatal_out) -> StatusOr<bool> {
    *fatal_out = false;
    if (!lane.fatal_error.ok()) {
      *fatal_out = true;
      return lane.fatal_error;
    }
    if (lane.done.load(std::memory_order_relaxed)) {
      return false;
    }
    struct LaneSnap {
      size_t p0_cursor{0};
      bool active{false};
      bool matched_any{false};
      bool has_non_safe_null{false};
      bool residual_unknown{false};
      uint64_t gidx{0};
      int64_t probe_ordinal{0};
      size_t next_entry{kNil};
      Row row;
      RowPosition pos;
      bool valid{false};
    };
    LaneSnap snap;
    auto capture = [&]() {
      snap.p0_cursor = lane.p0_cursor;
      snap.active = lane.probe_state.active;
      if (lane.probe_state.active) {
        snap.matched_any = lane.probe_state.matched_any;
        snap.has_non_safe_null = lane.probe_state.has_non_safe_null;
        snap.residual_unknown = lane.probe_state.residual_unknown;
        snap.gidx = lane.probe_state.gidx;
        snap.probe_ordinal = lane.probe_state.probe_ordinal;
        snap.next_entry = lane.probe_state.next_entry;
        snap.row = lane.probe_state.row;
        snap.pos = lane.probe_state.pos;
      }
      snap.valid = true;
    };
    ScopeExit rollback([&]() noexcept {
      if (!snap.valid || *fatal_out) return;
      lane.p0_cursor = snap.p0_cursor;
      if (snap.active) {
        lane.probe_state.active = true;
        lane.probe_state.matched_any = snap.matched_any;
        lane.probe_state.has_non_safe_null = snap.has_non_safe_null;
        lane.probe_state.residual_unknown = snap.residual_unknown;
        lane.probe_state.gidx = snap.gidx;
        lane.probe_state.probe_ordinal = snap.probe_ordinal;
        lane.probe_state.next_entry = snap.next_entry;
        lane.probe_state.row = std::move(snap.row);
        lane.probe_state.pos = snap.pos;
      } else {
        lane.probe_state.Reset();
      }
    });
    auto relieve_lane_writers = [&]() {
      (void)lane.buckets.Ref().FlushAll(CachePtr(lane.cache), /*start=*/1,
                                        &ctx->grant);
      ReleaseCache(CachePtr(lane.cache));
    };

    auto fail_lane = [&](Status st) noexcept -> Status {
      *fatal_out = true;
      if (lane.fatal_error.ok()) {
        lane.fatal_error = st;
      }
      lane.probe_state.Reset();
      lane.p0_rows.clear();
      lane.p0_cursor = 0;
      lane.probe_eof = true;
      lane.scratch.Reset();
      ResetWireTile(ctx, lane.arena, lane.tile, /*release=*/true);
      lane.ReleaseUpstreamWorker(probe_source_.get(), lane_idx);
      lane.done.store(true, std::memory_order_release);
      // Do not decrement `hs.remaining_lanes`: a failed lane must prevent any
      // sibling worker from entering `FinishHybridGraceParallel`.
      return st;
    };
    ScopeExit release_on_fatal([&]() noexcept {
      if (*fatal_out && !lane.done.load(std::memory_order_relaxed)) {
        (void)fail_lane(
            StatusError(Sc::kRuntimeError, "Grace hybrid lane fatal error"));
      }
    });
    JoinOutTile out_b(arena, max_rows);
    const size_t row_cap = out_b.Cap();
    if (lane.probe_state.active) {
      capture();
    }
    for (size_t iter = 0; out_b.Size() < row_cap; ++iter) {
      if (const Status cst = PollCancel(ctx, iter); !cst.ok()) {
        return fail_lane(cst);
      }
      if (!lane.probe_state.active) {
        if (lane.p0_cursor >= lane.p0_rows.size() && !out_b.Empty()) {
          break;
        }
        if (out_b.Empty()) {
          snap.valid = false;
        }
        while (lane.p0_cursor >= lane.p0_rows.size() && !lane.probe_eof) {
          if (const Status cst = ctx->CheckCancelled(); !cst.ok()) {
            return fail_lane(cst);
          }
          lane.scratch.Reset();
          ResetWireTile(ctx, lane.arena, lane.tile);
          lane.p0_rows.clear();
          lane.p0_cursor = 0;
          StatusOr<bool> has_or = probe_source_->NextTileParallel(
              ctx, lane_idx, lane.arena, &lane.tile);
          if (!has_or.HasValue() &&
              has_or.GetStatus().GetCode() == Sc::kMemoryLimitExceeded) {
            const bool had_relief =
                lane.buckets.total_bytes > 0 ||
                lane.arena.CapacityBytes() > 0 ||
                (lane.cache.has_value() && lane.cache->HeldBytes() > 0);
            const Status fl_st = lane.buckets.Ref().FlushAll(
                CachePtr(lane.cache), /*start=*/1, &ctx->grant);
            ReleaseCache(CachePtr(lane.cache));
            ResetWireTile(ctx, lane.arena, lane.tile, /*release=*/true);
            if (!fl_st.ok()) {
              return fail_lane(fl_st);
            }
            if (had_relief) {
              has_or = probe_source_->NextTileParallel(ctx, lane_idx,
                                                       lane.arena, &lane.tile);
            }
          }
          if (!has_or.HasValue()) {
            ResetWireTile(ctx, lane.arena, lane.tile, /*release=*/true);
            if (has_or.GetStatus().GetCode() != Sc::kMemoryLimitExceeded) {
              return fail_lane(has_or.GetStatus());
            }
            return has_or.GetStatus();
          }
          if (!has_or.Value()) {
            lane.probe_eof = true;
            ResetWireTile(ctx, lane.arena, lane.tile, /*release=*/true);
            break;
          }
          probe_source_->RecordObservedRows(lane.tile.Size());
          if (!lane.probe_ops.empty()) {
            const Status op_st = ApplyOperatorChainTile(
                ctx, lane.probe_ops, lane.arena, &lane.tile, &lane.scratch,
                &lane.probe_eof, /*materialize_selection=*/true,
                &lane.probe_ops_kernel);
            if (!op_st.ok()) {
              return fail_lane(op_st);
            }
            if (lane.probe_eof) {
              lane.early_stop = true;
            }
          }
          if (lane.tile.Empty()) {
            continue;
          }
          if (const Status gk_st =
                  CheckSafeKeyGuardsOnProbeTile(ctx, jc, lane.tile);
              !gk_st.ok()) {
            return fail_lane(gk_st);
          }
          const uint32_t n = lane.tile.Size();
          std::array<uint64_t, kDefaultVectorSize> stack_hashes{};
          uint64_t* hptr = stack_hashes.data();
          if (n > kDefaultVectorSize) {
            const Status ha_st =
                RunAllocSafe([&]() { lane.hashes.resize(n); },
                             "Grace hybrid probe hash alloc failed");
            if (!ha_st.ok()) {
              return fail_lane(ha_st);
            }
            hptr = lane.hashes.data();
          }
          ComputeJoinTilePartitionHashes(lane.tile, pcols, ns, jc.any_null_safe,
                                         &lane.key_scratch, hptr, nullptr,
                                         nullptr);
          const Status p0_st = RunAllocSafe(
              [&]() {
                for (uint32_t i = 0; i < n; ++i) {
                  const uint64_t h = hptr[i];
                  if (use_bloom) {
                    const uint64_t mask =
                        BlockedBloomRuntimeFilter::WordMask(h);
                    if ((jc.grace_bloom
                             .words[(h >> 32U) & (jc.grace_bloom.count - 1)] &
                         mask) != mask) {
                      continue;
                    }
                  }
                  if (RecursivePartitioner::RadixBucket(h, 0, fbits) == 0) {
                    ReserveGeometric(lane.p0_rows, 1);
                    lane.p0_rows.push_back(i);
                  }
                }
              },
              "Grace hybrid p0 index alloc failed");
          if (!p0_st.ok()) {
            return fail_lane(p0_st);
          }
          uint64_t rejected = 0;
          const GraceSwcScatterInput swc_input{
              .hashes = std::span<const uint64_t>(hptr, n),
              .level_offset = 0,
              .fanout_bits = fbits,
              .bloom = use_bloom ? &jc.grace_bloom : nullptr,
              .out_rejected = use_bloom ? &rejected : nullptr,
              .jit_cache = &lane.swc_jit,
          };
          const Status ap_st = lane.buckets.Ref().AppendTile(
              ctx, CachePtr(lane.cache), lane.tile, swc_input,
              lane.buckets.batch_cap, lane.buckets.total_cap);
          if (!ap_st.ok()) {
            return fail_lane(ap_st);
          }
          if (use_bloom) {
            pw.stats.dynamic_filter_probe_rows += n;
            pw.stats.dynamic_filter_rejected += rejected;
          }
        }
        if (lane.p0_cursor >= lane.p0_rows.size()) {
          lane.scratch.Reset();
          ResetWireTile(ctx, lane.arena, lane.tile, /*release=*/true);
          if (!lane.buckets_flushed) {
            const Status fl_st = lane.buckets.Ref().FlushAll(
                CachePtr(lane.cache), /*start=*/1, &ctx->grant);
            if (!fl_st.ok()) {
              return fail_lane(fl_st);
            }
            ReleaseCache(CachePtr(lane.cache));
            lane.buckets_flushed = true;
          }
          lane.ReleaseUpstreamWorker(probe_source_.get(), lane_idx);
          if (lane.early_stop) {
            hs.any_early_stop.store(true, std::memory_order_release);
          }
          lane.done.store(true, std::memory_order_release);
          hs.remaining_lanes.fetch_sub(1, std::memory_order_acq_rel);
          break;
        }
        if (out_b.Empty()) {
          capture();
        }
        const uint32_t ri = lane.p0_rows[lane.p0_cursor++];
        lane.probe_state.row = lane.tile.RowAt(ri);
        lane.probe_state.pos = lane.tile.PositionAt(ri);
        LookupProbeRow(SideOf(jc), lane.probe_state, &lane.key_scratch);
      }
      const Status step_st =
          StepContextProbe(jc, true, lane.probe_state, &out_b, row_cap);
      if (!step_st.ok()) {
        if (step_st.GetCode() == Sc::kMemoryLimitExceeded) {
          relieve_lane_writers();
          return step_st;
        }
        return fail_lane(step_st);
      }
    }
    if (out_b.Empty()) {
      rollback.Release();
      out_b.Discard();
      return false;
    }
    const size_t emitted_rows = out_b.Size();
    auto fin_or = out_b.Finish(out);
    if (!fin_or.HasValue()) {
      if (fin_or.GetStatus().GetCode() == Sc::kMemoryLimitExceeded) {
        relieve_lane_writers();
        return fin_or.GetStatus();
      }
      return fail_lane(fin_or.GetStatus());
    }
    rollback.Release();
    pw.stats.join_matches += emitted_rows;
    return fin_or.Value();
  };

  while (!grace_published_.load(std::memory_order_acquire)) {
    if (hs.has_fatal_error.load(std::memory_order_acquire)) {
      std::scoped_lock lock(grace_producer_mu_);
      return grace_error_;
    }
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (hs.remaining_lanes.load(std::memory_order_acquire) > 0 && nlanes > 0) {
      const size_t start = worker_id % nlanes;
      size_t chosen = nlanes;
      std::unique_lock<std::mutex> lane_lock;
      for (size_t off = 0; off < nlanes; ++off) {
        const size_t idx = (start + off) % nlanes;
        if (hs.lanes[idx]->done.load(std::memory_order_acquire)) {
          continue;
        }
        std::unique_lock<std::mutex> lk(hs.lanes[idx]->mu, std::try_to_lock);
        if (lk.owns_lock()) {
          if (!hs.lanes[idx]->fatal_error.ok()) {
            const Status err = hs.lanes[idx]->fatal_error;
            lk.unlock();
            return record_fatal(err);
          }
          if (hs.has_fatal_error.load(std::memory_order_acquire)) {
            lk.unlock();
            std::scoped_lock err_lock(grace_producer_mu_);
            return grace_error_;
          }
          if (!hs.lanes[idx]->done.load(std::memory_order_relaxed)) {
            chosen = idx;
            lane_lock = std::move(lk);
            break;
          }
        }
      }
      if (chosen == nlanes) {
        for (size_t off = 0; off < nlanes; ++off) {
          const size_t idx = (start + off) % nlanes;
          if (hs.lanes[idx]->done.load(std::memory_order_acquire)) {
            continue;
          }
          std::unique_lock<std::mutex> lk(hs.lanes[idx]->mu);
          if (!hs.lanes[idx]->fatal_error.ok()) {
            const Status err = hs.lanes[idx]->fatal_error;
            lk.unlock();
            return record_fatal(err);
          }
          if (hs.has_fatal_error.load(std::memory_order_acquire)) {
            lk.unlock();
            std::scoped_lock err_lock(grace_producer_mu_);
            return grace_error_;
          }
          if (!hs.lanes[idx]->done.load(std::memory_order_relaxed)) {
            chosen = idx;
            lane_lock = std::move(lk);
            break;
          }
        }
      }
      if (chosen < nlanes) {
        bool fatal = false;
        auto got_or = drain_lane(chosen, *hs.lanes[chosen], &fatal);
        lane_lock.unlock();
        if (!got_or.HasValue()) {
          if (fatal) {
            return record_fatal(got_or.GetStatus());
          }
          return got_or.GetStatus();
        }
        if (got_or.Value()) {
          return true;
        }
        continue;
      }
      // Every lane is marked `done`, yet `remaining_lanes > 0`: either a
      // sibling failed a lane without decrementing or is just decrementing now.
      if (hs.remaining_lanes.load(std::memory_order_acquire) > 0) {
        for (size_t idx = 0; idx < nlanes; ++idx) {
          std::unique_lock<std::mutex> lk(hs.lanes[idx]->mu);
          if (!hs.lanes[idx]->fatal_error.ok()) {
            const Status err = hs.lanes[idx]->fatal_error;
            lk.unlock();
            return record_fatal(err);
          }
        }
        continue;
      }
    }
    // All probe lanes finished; serialize p0 unmatched drain and bucket seal.
    std::unique_lock<std::mutex> lock(grace_producer_mu_);
    RETURN_IF_FAIL(grace_error_);
    if (grace_published_.load(std::memory_order_relaxed)) {
      return false;
    }
    if (!hs.lanes_marked_complete) {
      if (!hs.any_early_stop.load(std::memory_order_acquire)) {
        if (probe_source_) probe_source_->MarkObservedComplete();
        for (const auto& op : probe_ops_) {
          if (op) op->MarkObservedComplete();
        }
      }
      hs.lanes_marked_complete = true;
    }
    if (KeepBuildUnmatched(jc.spec) && !jc.build_rows.empty()) {
      if (!hs.p0_unmatched_started) {
        hs.p0_unmatched_started = true;
        hs.p0_unmatched_idx = 0;
      }
      if (hs.p0_unmatched_idx < jc.build_rows.size()) {
        const size_t saved_idx = hs.p0_unmatched_idx;
        JoinOutTile out_b(arena, max_rows);
        const Status dr_st = DrainUnmatchedBuildRows(
            ctx, jc.spec, jc.build_rows, jc.build_positions, jc.build_matched,
            &hs.p0_unmatched_idx, &out_b, out_b.Cap());
        if (!dr_st.ok()) {
          hs.p0_unmatched_idx = saved_idx;
          if (dr_st.GetCode() != Sc::kMemoryLimitExceeded) {
            grace_error_ = dr_st;
            hs.has_fatal_error.store(true, std::memory_order_release);
          }
          return dr_st;
        }
        if (!out_b.Empty()) {
          auto fin_or = out_b.Finish(out);
          if (!fin_or.HasValue()) {
            hs.p0_unmatched_idx = saved_idx;
            if (fin_or.GetStatus().GetCode() != Sc::kMemoryLimitExceeded) {
              grace_error_ = fin_or.GetStatus();
              hs.has_fatal_error.store(true, std::memory_order_release);
            }
            return fin_or.GetStatus();
          }
          return fin_or.Value();
        }
        out_b.Discard();
      }
    }
    std::vector<WorkerProbeBucketResult> results;
    Status fin_st = RunAllocSafe([&]() { results.resize(nlanes); },
                                 "Grace hybrid finish results alloc failed");
    ScopeExit drop_results([&]() noexcept {
      for (auto& r : results) {
        DropSpillSegments(&ctx->spill_store, &r.segs);
      }
    });
    const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();
    auto finish_lane = [&](size_t w) {
      Transaction::ScopedThreadStatementDeadline guard(deadline_ns);
      OocQueryScope ooc_scope(&ctx->ooc_metrics, &ctx->grant);
      auto& lane = *hs.lanes[w];
      std::scoped_lock lk(lane.mu);
      FinishWorkerProbeBuckets(ctx, jc, lane.buckets.Ref(),
                               CachePtr(lane.cache), /*start=*/1, &results[w]);
      lane.ReleaseUpstreamWorker(probe_source_.get(), w);
      lane.ReleaseAll();
    };
    if (fin_st.ok()) {
      if (nlanes >= 2) {
        fin_st = RunParallelTasks(nlanes, finish_lane);
      } else if (nlanes == 1) {
        finish_lane(0);
      }
    }
    for (const auto& r : results) {
      if (fin_st.ok() && !r.status.ok()) {
        fin_st = r.status;
      }
    }
    if (fin_st.ok()) {
      fin_st =
          MergeWorkerProbeBuckets(ctx, jc, results, /*start=*/1,
                                  /*keep_build_only=*/true, &grace_.pending);
    }
    if (!fin_st.ok()) {
      grace_error_ = fin_st;
      hs.has_fatal_error.store(true, std::memory_order_release);
      return grace_error_;
    }
    jc.ReleaseResidentMemory();
    DemoteResidentGuard(ctx, consumer_guard_);
    grace_error_ = PublishGrace(ctx);
    if (!grace_error_.ok()) {
      hs.has_fatal_error.store(true, std::memory_order_release);
      return grace_error_;
    }
    return false;
  }
  return false;
}

Status OocAdaptiveHashProbeSource::FinishHybridGracePartitioning(
    PipelineContext* ctx) {
  if (hybrid_state_ == nullptr) {
    return Status::kSuccess;
  }
  BatchCache* cache = CachePtr(grace_.cache);
  RETURN_IF_FAIL(FinishProbeBuckets(ctx, *join_ctx_,
                                    hybrid_state_->buckets.Ref(), cache, 1,
                                    /*keep_build_only=*/true, &grace_.pending));
  hybrid_state_.reset();
  ReleaseCache(cache);
  // Free partition 0's resident memory BEFORE Grace partitions 1..F-1 load.
  join_ctx_->ReleaseResidentMemory();
  DemoteResidentGuard(ctx, consumer_guard_);
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::PrepareGracePartitions(
    PipelineContext* ctx) {
  if (ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoCtx);
  }
  auto& jc = *join_ctx_;
  if (IsNullAntiEmpty(jc) || IsEmptyBuildShortCircuit(jc)) {
    if (HasPotentiallyThrowingProbeStream(jc, probe_source_.get(),
                                          probe_ops_)) {
      TileArena batch_arena = MakePipelineWireArena();
      TileView batch;
      ScopeExit release_wire([&]() noexcept {
        ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
      });
      while (true) {
        RETURN_IF_FAIL(ctx->CheckCancelled());
        Status pull_st = PullNextProbeTile(ctx, batch_arena, &batch);
        if (!pull_st.ok() && pull_st.GetCode() == Sc::kMemoryLimitExceeded) {
          const bool had_relief = batch_arena.CapacityBytes() > 0;
          ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
          if (had_relief) {
            pull_st = PullNextProbeTile(ctx, batch_arena, &batch);
          }
        }
        RETURN_IF_FAIL(pull_st);
        if (batch.Empty()) {
          break;
        }
      }
      ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
    }
    DropBuckets(&ctx->spill_store, jc.build_buckets);
    jc.grace_bloom = {};
    probe_eof_ = true;
    if (consumer_guard_.has_value()) {
      consumer_guard_->UpdateResidentBytes(ResidentGrantBytes(jc));
    }
    return Status::kSuccess;
  }
  const size_t fanout = jc.build_buckets.size();
  const size_t budget = ActiveBudget(jc, ctx);
  BatchCache* cache = CachePtr(grace_.cache);
  ScopeExit release_cache([&]() { ReleaseCache(cache); });
  GraceBucketSet gb;
  gb.Init(&ctx->spill_store, fanout, SerialWriterBuf(jc, budget, fanout),
          budget);
  TileArena batch_arena = MakePipelineWireArena();
  TileView batch;
  std::vector<uint64_t> hashes;
  std::array<uint64_t, kDefaultVectorSize> stack_hashes{};
  const auto& pcols = ProbeCols(jc.spec);
  const auto* ns = NullSafePtr(jc.spec, jc.any_null_safe);
  const bool use_bloom = jc.finalized && jc.grace_bloom.words != nullptr;
  const uint32_t fbits = jc.root_fanout_bits;
  const bool tag_probe_order = jc.spec.preserve_probe_order;
  SwcJitCache swc_jit;
  int64_t next_probe_ord = 0;
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    Status pull_st = PullNextProbeTile(ctx, batch_arena, &batch);
    if (!pull_st.ok() && pull_st.GetCode() == Sc::kMemoryLimitExceeded) {
      const bool had_relief = gb.total_bytes > 0 ||
                              batch_arena.CapacityBytes() > 0 ||
                              (cache != nullptr && cache->HeldBytes() > 0);
      RETURN_IF_FAIL(gb.Ref().FlushAll(cache, 0, &ctx->grant));
      ReleaseCache(cache);
      ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
      if (had_relief) {
        pull_st = PullNextProbeTile(ctx, batch_arena, &batch);
      }
    }
    RETURN_IF_FAIL(pull_st);
    if (batch.Empty()) {
      break;
    }
    const uint32_t n = batch.Size();
    uint64_t* hptr = stack_hashes.data();
    if (n > kDefaultVectorSize) {
      RETURN_IF_FAIL(RunAllocSafe([&]() { hashes.resize(n); },
                                  "Grace probe partition hash alloc failed"));
      hptr = hashes.data();
    }
    ComputeJoinTilePartitionHashes(batch, pcols, ns, jc.any_null_safe,
                                   &key_scratch_, hptr, nullptr, nullptr);
    uint64_t rejected = 0;
    const GraceSwcScatterInput swc_input{
        .hashes = std::span<const uint64_t>(hptr, n),
        .level_offset = 0,
        .fanout_bits = fbits,
        .bloom = use_bloom ? &jc.grace_bloom : nullptr,
        .out_rejected = use_bloom ? &rejected : nullptr,
        .jit_cache = &swc_jit,
    };
    if (tag_probe_order) {
      TileView base = batch;
      if (base.HasSelection()) {
        TileView compacted;
        RETURN_IF_FAIL(base.CompactInto(batch_arena, &compacted,
                                        /*copy_strings=*/false,
                                        /*preserve_dict=*/true));
        base = std::move(compacted);
      }
      ASSIGN_OR_RETURN(
          TileColumnWriter, ord_w,
          TileColumnWriter::BeginFlat(batch_arena, ValueType::kInt64,
                                      PhysType{.kind = PhysTypeKind::kI64}, n,
                                      /*may_have_nulls=*/false));
      auto* ord_dst = static_cast<int64_t*>(ord_w.Data());
      for (uint32_t r = 0; r < n; ++r) {
        ord_dst[r] = next_probe_ord + static_cast<int64_t>(r);
      }
      ASSIGN_OR_RETURN(TileColumnView, ord_col, ord_w.Commit(n));
      TileView tagged_batch;
      RETURN_IF_FAIL(RunAllocSafe(
          [&]() {
            std::vector<TileColumnView> tagged_cols;
            tagged_cols.reserve(base.ColumnCount() + 1);
            for (size_t c = 0; c < base.ColumnCount(); ++c) {
              tagged_cols.push_back(base.Col(c));
            }
            tagged_cols.push_back(ord_col);
            tagged_batch.SetColumns(n, std::move(tagged_cols));
            tagged_batch.SetPositions(base.Positions());
            for (const BufferPin& pin : base.Pins()) {
              tagged_batch.AddPin(pin);
            }
          },
          "Grace ordered probe tag alloc failed"));
      next_probe_ord += static_cast<int64_t>(n);
      RETURN_IF_FAIL(gb.Ref().AppendTile(ctx, cache, tagged_batch, swc_input,
                                         gb.batch_cap, gb.total_cap));
    } else {
      RETURN_IF_FAIL(gb.Ref().AppendTile(ctx, cache, batch, swc_input,
                                         gb.batch_cap, gb.total_cap));
    }
    if (use_bloom) {
      jc.probe_stats.dynamic_filter_probe_rows += n;
      jc.probe_stats.dynamic_filter_rejected += rejected;
    }
  }
  ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
  RETURN_IF_FAIL(FinishProbeBuckets(ctx, jc, gb.Ref(), cache, 0,
                                    /*keep_build_only=*/true, &grace_.pending));
  jc.grace_bloom = {};
  if (consumer_guard_.has_value()) {
    consumer_guard_->UpdateResidentBytes(ResidentGrantBytes(jc));
  }
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::PrepareGracePartitionsParallel(
    PipelineContext* ctx, size_t part_workers) {
  if (ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoCtx);
  }
  auto& jc = *join_ctx_;
  const bool null_anti_empty =
      IsNullAntiEmpty(jc) || IsEmptyBuildShortCircuit(jc);
  if (null_anti_empty &&
      !HasPotentiallyThrowingProbeStream(jc, probe_source_.get(), probe_ops_)) {
    DropBuckets(&ctx->spill_store, jc.build_buckets);
    jc.grace_bloom = {};
    probe_eof_ = true;
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(OpenProbeSourceParallelForGrace(ctx, part_workers));
  bool workers_launched = false;
  ScopeExit release_all_lanes([&]() noexcept {
    if (!workers_launched && probe_source_ != nullptr) {
      for (size_t w = 0; w < part_workers; ++w) {
        probe_source_->ReleaseParallelWorker(w);
      }
    }
  });
  const size_t fanout = jc.build_buckets.size();
  const size_t budget = ActiveBudget(jc, ctx);
  const size_t grant = ctx->grant.GrantedBytes();
  size_t eff_budget = budget;
  if (grant > 0) {
    const size_t used = ctx->grant.UsedBytes();
    const size_t avail = grant > used ? (grant - used) : 0;
    eff_budget = budget > 0 ? std::min(budget, avail) : avail;
  }
  const bool bounded = (budget > 0 || grant > 0);
  const size_t pw_budget =
      bounded ? std::max<size_t>(size_t{4096}, eff_budget / part_workers) : 0;
  const size_t io_budget =
      bounded ? std::max<size_t>(size_t{4096}, eff_budget) : 0;
  const size_t wbuf = GraceWriterBufferBytesFor(
      pw_budget, fanout,
      GraceSerialIoBufferBytesFor(io_budget, jc.serial_io_buf_bytes));
  const size_t refill = ComputeOocGrantRefillBytes(pw_budget, /*min_b=*/4096);

  struct alignas(64) PartWorker {
    std::vector<std::shared_ptr<PipelineOperator>> ops;
    std::optional<JitBatchKernel> ops_kernel;
    WorkerProbeBucketResult result;
    uint64_t df_probe{0};
    uint64_t df_rejected{0};
    bool early_stop{false};
    bool upstream_released{false};
  };
  std::vector<PartWorker> workers;
  RETURN_IF_FAIL(RunAllocSafe([&]() { workers.resize(part_workers); },
                              "Grace parallel probe workers alloc failed"));
  RETURN_IF_FAIL(
      OpenClonedOps(ctx, probe_ops_, part_workers,
                    [&](size_t w) -> auto& { return workers[w].ops; }));
  for (const auto& op : probe_ops_) {
    if (op) op->MarkObservedStarted();
  }
  ScopeExit release_unlaunched_lanes([&]() noexcept {
    if (probe_source_ == nullptr) return;
    for (size_t w = 0; w < workers.size(); ++w) {
      if (!workers[w].upstream_released) {
        workers[w].upstream_released = true;
        probe_source_->ReleaseParallelWorker(w);
      }
    }
  });
  workers_launched = true;
  ScopeExit drop_results([&]() noexcept {
    for (auto& w : workers) {
      DropSpillSegments(&ctx->spill_store, &w.result.segs);
    }
  });
  const auto& pcols = ProbeCols(jc.spec);
  const auto* ns = NullSafePtr(jc.spec, jc.any_null_safe);
  const bool use_bloom = jc.finalized && jc.grace_bloom.words != nullptr;
  const uint32_t fbits = jc.root_fanout_bits;
  const int64_t deadline_ns = Transaction::ThreadStatementDeadlineNs();

  const Status run_st = RunParallelTasks(part_workers, [&](size_t wi) {
    Transaction::ScopedThreadStatementDeadline deadline_guard(deadline_ns);
    OocQueryScope ooc_scope(&ctx->ooc_metrics, &ctx->grant);
    PartWorker& pw = workers[wi];
    auto release_this_lane = [&]() noexcept {
      if (!pw.upstream_released) {
        pw.upstream_released = true;
        probe_source_->ReleaseParallelWorker(wi);
      }
    };
    ScopeExit release_lane_guard([&]() noexcept { release_this_lane(); });
    pw.result.status = RunAllocSafe(
        [&]() -> Status {
          GraceBucketSet gb;
          if (!null_anti_empty) {
            gb.Init(&ctx->spill_store, fanout, wbuf, pw_budget);
          }
          BatchCache wcache(&ctx->grant, refill);
          ScopeExit release_wcache([&]() noexcept {
            AbortWriters(gb.writers, gb.batches, &gb.tile_stages);
            wcache.ReleaseAll();
          });
          TileArena batch_arena = MakePipelineWireArena();
          TileView batch;
          TileView scratch;
          ScopeExit release_arena([&]() noexcept {
            scratch.Reset();
            ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
          });
          std::string key_scratch;
          std::vector<uint64_t> hashes;
          std::array<uint64_t, kDefaultVectorSize> stack_hashes{};
          SwcJitCache swc_jit;
          bool eof = false;
          while (!eof) {
            RETURN_IF_FAIL(ctx->CheckCancelled());
            scratch.Reset();
            ResetWireTile(ctx, batch_arena, batch);
            StatusOr<bool> has_or =
                probe_source_->NextTileParallel(ctx, wi, batch_arena, &batch);
            if (!has_or.HasValue() &&
                has_or.GetStatus().GetCode() == Sc::kMemoryLimitExceeded) {
              const bool had_relief = gb.total_bytes > 0 ||
                                      batch_arena.CapacityBytes() > 0 ||
                                      wcache.HeldBytes() > 0;
              if (!null_anti_empty) {
                RETURN_IF_FAIL(gb.Ref().FlushAll(&wcache, 0, &ctx->grant));
                wcache.ReleaseAll();
              }
              ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
              if (had_relief) {
                has_or = probe_source_->NextTileParallel(ctx, wi, batch_arena,
                                                         &batch);
              }
            }
            ASSIGN_OR_RETURN(bool, has, has_or);
            if (!has) {
              eof = true;
              break;
            }
            probe_source_->RecordObservedRows(batch.Size());
            if (!pw.ops.empty()) {
              RETURN_IF_FAIL(ApplyOperatorChainTile(
                  ctx, pw.ops, batch_arena, &batch, &scratch, &eof,
                  /*materialize_selection=*/true, &pw.ops_kernel));
              if (eof) {
                pw.early_stop = true;
              }
            }
            if (batch.Empty()) {
              continue;
            }
            RETURN_IF_FAIL(CheckSafeKeyGuardsOnProbeTile(ctx, jc, batch));
            if (null_anti_empty) {
              continue;
            }
            const uint32_t n = batch.Size();
            uint64_t* hptr = stack_hashes.data();
            if (n > kDefaultVectorSize) {
              RETURN_IF_FAIL(
                  RunAllocSafe([&]() { hashes.resize(n); },
                               "Grace probe partition hash alloc failed"));
              hptr = hashes.data();
            }
            ComputeJoinTilePartitionHashes(batch, pcols, ns, jc.any_null_safe,
                                           &key_scratch, hptr, nullptr,
                                           nullptr);
            uint64_t rejected = 0;
            const GraceSwcScatterInput swc_input{
                .hashes = std::span<const uint64_t>(hptr, n),
                .level_offset = 0,
                .fanout_bits = fbits,
                .bloom = use_bloom ? &jc.grace_bloom : nullptr,
                .out_rejected = use_bloom ? &rejected : nullptr,
                .jit_cache = &swc_jit,
            };
            RETURN_IF_FAIL(gb.Ref().AppendTile(ctx, &wcache, batch, swc_input,
                                               gb.batch_cap, gb.total_cap));
            if (use_bloom) {
              pw.df_probe += n;
              pw.df_rejected += rejected;
            }
          }
          scratch.Reset();
          ResetWireTile(ctx, batch_arena, batch, /*release=*/true);
          release_this_lane();
          if (null_anti_empty) {
            return Status::kSuccess;
          }
          FinishWorkerProbeBuckets(ctx, jc, gb.Ref(), &wcache, /*start=*/0,
                                   &pw.result);
          return pw.result.status;
        },
        "Grace parallel probe partitioning alloc failed");
  });
  RETURN_IF_FAIL(run_st);
  bool any_early_stop = false;
  for (const auto& pw : workers) {
    RETURN_IF_FAIL(pw.result.status);
    any_early_stop |= pw.early_stop;
  }
  if (!any_early_stop) {
    if (probe_source_) probe_source_->MarkObservedComplete();
    for (const auto& op : probe_ops_) {
      if (op) op->MarkObservedComplete();
    }
  }
  if (null_anti_empty) {
    DropBuckets(&ctx->spill_store, jc.build_buckets);
    probe_eof_ = true;
    jc.grace_bloom = {};
    if (consumer_guard_.has_value()) {
      consumer_guard_->UpdateResidentBytes(ResidentGrantBytes(jc));
    }
    return Status::kSuccess;
  }
  for (const auto& pw : workers) {
    jc.probe_stats.dynamic_filter_probe_rows += pw.df_probe;
    jc.probe_stats.dynamic_filter_rejected += pw.df_rejected;
  }
  std::vector<WorkerProbeBucketResult> results;
  RETURN_IF_FAIL(RunAllocSafe([&]() { results.reserve(part_workers); },
                              "Grace parallel probe results alloc failed"));
  for (auto& pw : workers) {
    results.push_back(std::move(pw.result));
  }
  ScopeExit drop_moved([&]() noexcept {
    for (auto& r : results) {
      DropSpillSegments(&ctx->spill_store, &r.segs);
    }
  });
  RETURN_IF_FAIL(MergeWorkerProbeBuckets(ctx, jc, results, /*start=*/0,
                                         /*keep_build_only=*/true,
                                         &grace_.pending));
  probe_eof_ = true;
  jc.grace_bloom = {};
  if (consumer_guard_.has_value()) {
    consumer_guard_->UpdateResidentBytes(ResidentGrantBytes(jc));
  }
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::PrepareOrderedGraceOutput(
    PipelineContext* ctx) {
  auto& jc = *join_ctx_;
  const Spec& spec = jc.spec;
  const size_t out_width =
      IsExistenceJoin(spec.kind)
          ? spec.left_schema.ColumnCount()
          : (spec.left_schema.ColumnCount() + spec.right_schema.ColumnCount());
  const size_t budget = ActiveBudget(jc, ctx);
  const size_t sorter_budget = std::max<size_t>(size_t{32} << 10, budget / 2);
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  ExternalSorter::Options sort_opts;
  sort_opts.spill_store = &ctx->spill_store;
  sort_opts.memory_budget_bytes = sorter_budget;
  sort_opts.grant = &ctx->grant;
  sort_opts.keys = {OocSortKey{
      .column_index = static_cast<slot_t>(out_width),
      .ascending = true,
      .nulls_first = true,
      .collation = Collation::kNone,
  }};
  sort_opts.force_spill = force_spill;
  sort_opts.register_consumer_guard = false;
  sort_opts.grant_refill_bytes =
      ComputeOocGrantRefillBytes(sorter_budget, size_t{4096});
  probe_order_sorter_ = std::make_unique<ExternalSorter>(std::move(sort_opts));

  TileArena drain_arena = MakePipelineWireArena();
  TileView drain_tile;
  std::vector<int64_t> ordinals;
  const bool grant_limited = ctx->grant.GrantedBytes() > 0;
  while (true) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (grace_.cursor == nullptr && !grace_.pending.empty() &&
        probe_order_sorter_->TotalRows() > 0 &&
        (grant_limited || force_spill)) {
      RETURN_IF_FAIL(probe_order_sorter_->ForceSpillCurrentRun());
    }
    drain_tile.Reset();
    drain_arena.Reset();
    ordinals.clear();
    ASSIGN_OR_RETURN(bool, produced,
                     PullGrace(ctx, grace_, drain_arena, &drain_tile,
                               kDefaultVectorSize, &ordinals));
    if (!produced) {
      break;
    }
    if (ordinals.size() != drain_tile.Size()) {
      return StatusError(Sc::kCorrupt,
                         "ordered hash join ordinal count mismatch");
    }
    for (uint32_t r = 0; r < drain_tile.Size(); ++r) {
      Row row = drain_tile.RowAt(r);
      RETURN_IF_FAIL(
          RunAllocSafe([&]() { row.values_.push_back(Value(ordinals[r])); }));
      RETURN_IF_FAIL(probe_order_sorter_->AddRow(std::move(row)));
    }
  }
  ResetWireTile(ctx, drain_arena, drain_tile, /*release=*/true);
  CleanupGracePairs(grace_);
  grace_.cache.reset();
  jc.ReleaseResidentMemory();
  DemoteResidentGuard(ctx, consumer_guard_);
  ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                /*release=*/true);
  RETURN_IF_FAIL(probe_order_sorter_->Finish());
  ordered_grace_prepared_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocAdaptiveHashProbeSource::PullGrace(
    PipelineContext* ctx, GraceWork& work, TileArena& arena, TileView* out,
    size_t max_rows, std::vector<int64_t>* out_ordinals,
    OocHashProbeStats* probe_stats) {
  out->Reset();
  if (out_ordinals != nullptr) {
    out_ordinals->clear();
  }
  JoinOutTile out_b(arena, max_rows);
  while (!work.pending.empty() || work.cursor || ClaimNextGracePair(work)) {
    RETURN_IF_FAIL(ctx->CheckCancelled());
    if (!work.cursor) {
      RETURN_IF_FAIL(
          OpenNextPartitionPair(ctx, work, work.pending.back(), probe_stats));
      continue;
    }
    GracePartitionCursor::CursorSnapshot snap;
    ScopeExit restore_cursor([&]() noexcept {
      if (work.cursor) {
        work.cursor->RestoreCursor(snap);
      }
    });
    if (out_ordinals != nullptr) {
      out_ordinals->clear();
    }
    RETURN_IF_FAIL(
        work.cursor->NextTile(&out_b, out_b.Cap(), &snap, out_ordinals));
    if (!out_b.Empty()) {
      TileView done;
      ASSIGN_OR_RETURN(bool, got, out_b.Finish(&done));
      if (work.cursor->side != nullptr) {
        // On failure the snapshot restore rewinds the cursor to this tile.
        RETURN_IF_FAIL(work.cursor->RehydrateSidePayload(arena, &done));
      }
      *out = std::move(done);
      restore_cursor.Release();
      if (work.cursor->finished) work.cursor.reset();
      return got;
    }
    restore_cursor.Release();
    if (work.cursor->finished) work.cursor.reset();
  }
  out_b.Discard();
  work.cache.reset();
  return false;
}

Status OocAdaptiveHashProbeSource::OpenNextPartitionPair(
    PipelineContext* ctx, GraceWork& work, PendingJoinPair pair,
    OocHashProbeStats* probe_stats) {
  BatchCache* cache = CachePtr(work.cache);
  ReleaseCache(cache);
  const OocHashJoinSpec& spec = join_ctx_->spec;
  const size_t eff_shares = spec.preserve_probe_order
                                ? std::max<size_t>(2, work.shares)
                                : work.shares;
  const size_t op_budget =
      GraceReloadBudget(ActiveBudget(*join_ctx_, ctx), eff_shares);
  size_t budget = op_budget;
  const size_t grant = ctx->grant.GrantedBytes();
  const bool grant_limited = grant > 0;
  if (grant_limited) {
    const size_t avail = grant - std::min(grant, ctx->grant.UsedBytes());
    const size_t capped_avail =
        spec.preserve_probe_order
            ? std::max<size_t>(std::min<size_t>(avail, size_t{16} << 10),
                               avail / 2)
            : avail;
    budget = budget == 0 ? capped_avail : std::min(budget, capped_avail);
  }
  const size_t reader_io =
      GraceSerialIoBufferBytesFor(op_budget, join_ctx_->serial_io_buf_bytes);
  const bool fits =
      (budget == 0 && !grant_limited) || pair.build_rows == 0 ||
      !WillAddExceedRaw(pair.build_bytes,
                        BuildIndexBytes(spec, pair.build_rows), budget);
  auto make_cursor = [&](bool skew) {
    auto cur = std::make_unique<GracePartitionCursor>();
    cur->spill_store = &ctx->spill_store;
    cur->spec = &spec;
    cur->any_null_safe = join_ctx_->any_null_safe;
    cur->build_has_null_key = join_ctx_->build_has_null_key;
    cur->build_total_rows = join_ctx_->build_total_rows;
    cur->budget_bytes = budget;
    cur->io_buf_bytes = reader_io;
    cur->build_segs = pair.build_segs;
    cur->probe_segs = pair.probe_segs;
    cur->probe_row_count = pair.probe_rows;
    cur->chunked_skew_mode = skew;
    cur->enforce_budget_cap =
        ((work.shares > 1 || spec.preserve_probe_order) && budget > 0);
    cur->grant_cache = cache;
    cur->reload_gate = work.shares > 1 ? &grace_reload_gate_ : nullptr;
    cur->query_grant = &ctx->grant;
    cur->pipe_ctx = ctx;
    cur->probe_stats = probe_stats;
    cur->tuple_residual = join_ctx_->tuple_residual;
    cur->probe_may_promote_ci = join_ctx_->probe_may_promote_ci;
    cur->allow_slice_jit = tuple_slice_jit_;
    if (pair.side != nullptr) {
      cur->side = pair.side;
      cur->side_stats = &join_ctx_->grace_payload;
      cur->side_grant.emplace(&ctx->grant,
                              ComputeOocGrantRefillBytes(budget, 4096));
    }
    return cur;
  };
  auto detach = [](GracePartitionCursor& cur) {
    cur.build_segs.clear();
    cur.probe_segs.clear();
  };
  auto commit = [&](std::unique_ptr<GracePartitionCursor> cur) {
    // Pending pair owns its segments until the cursor is ready.
    cur->spill_store_alive = ctx->spill_store.LifetimeToken();
    work.pending.pop_back();
    work.cursor = std::move(cur);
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
    if (KeepProbeUnmatched(spec) ||
        (!spec.build_left && spec.kind == JoinKind::kSemi)) {
      const uint64_t mbytes = (pair.probe_rows / 8) +
                              static_cast<uint64_t>(pair.probe_rows % 8 != 0);
      if (mbytes > cur->probe_matched_bits.max_size()) {
        detach(*cur);
        return StatusError(StatusCode::kTooBigData,
                           "spill join match bitmap is too large");
      }
      // A three-valued mark also remembers UNKNOWN residuals across slices.
      const bool unknown_bits =
          spec.mark_null_aware && spec.residual_predicate != nullptr;
      const uint64_t charge = unknown_bits ? mbytes * 2 : mbytes;
      if (cache != nullptr && charge > 0) {
        bool reserved = false;
        if (work.shares > 1) {
          uint64_t epoch = grace_reload_gate_.Epoch();
          size_t stalled_waits = 0;
          while (true) {
            if (cache->Reserve(static_cast<size_t>(charge))) {
              reserved = true;
              break;
            }
            ReleaseCache(cache);
            RETURN_IF_FAIL(ctx->CheckCancelled());
            const uint64_t prev_epoch = epoch;
            if (!grace_reload_gate_.WaitIfActive(&epoch)) {
              break;
            }
            if (epoch == prev_epoch) {
              if (++stalled_waits >= 4U) {
                break;
              }
            } else {
              stalled_waits = 0;
            }
          }
        } else {
          reserved = cache->Reserve(static_cast<size_t>(charge));
        }
        if (!reserved) {
          detach(*cur);
          return StatusError(
              StatusCode::kMemoryLimitExceeded,
              "OOC hash join: probe match bitmap grant exhausted");
        }
      }
      cur->probe_matched_bits.assign(static_cast<size_t>(mbytes), 0);
      if (unknown_bits) {
        cur->probe_unknown_bits.assign(static_cast<size_t>(mbytes), 0);
      }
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
  SwcJitCache swc_jit;
  // R19-3: the first re-partition of a root bucket keeps its segments as the
  // payload side segment and writes only key/residual columns + row id below.
  std::shared_ptr<GraceSidePayload> new_side;
  // Payload chunks are re-read by row id from a grant-billed cache that
  // stays within half of the remaining grant; separate only when the decoded
  // root bucket (an upper bound of its cached payload) fits that cache, so
  // the side segment is read about once instead of thrashing per tile.
  size_t side_cap = std::max<size_t>(
      size_t{512} << 10, budget > SIZE_MAX / 2 ? SIZE_MAX : budget * 2);
  if (grant_limited) {
    const size_t avail = grant - std::min(grant, ctx->grant.UsedBytes());
    side_cap = std::min(side_cap, avail / 2);
  }
  const uint64_t row_overhead =
      pair.build_rows * (sizeof(Row) + sizeof(RowPosition));
  const uint64_t side_est =
      pair.build_bytes > row_overhead ? pair.build_bytes - row_overhead : 0;
  if (pair.side == nullptr && pair.depth == 0 &&
      pair.build_rows <= kMaxGraceSideRows && !emit_build_row_ids_ &&
      !emit_surrogate_ids_) {
    std::vector<uint8_t> is_payload;
    std::vector<size_t> gather;
    Status plan_st = RunAllocSafe(
        [&]() {
          // Deferred columns nobody reads are simply dropped: no gather, so
          // no cache fit is required.
          if (PlanGraceSidePayload(*join_ctx_, &is_payload, &gather) &&
              (gather.empty() || side_est <= side_cap)) {
            new_side = std::make_shared<GraceSidePayload>();
            new_side->store = &ctx->spill_store;
            new_side->alive = ctx->spill_store.LifetimeToken();
            new_side->is_payload = std::move(is_payload);
            new_side->gather_cols = std::move(gather);
            new_side->charge.emplace(&ctx->grant, size_t{4096});
            new_side->io_buf_bytes = reader_io;
            new_side->cache_cap = side_cap;
          }
        },
        "Grace payload plan alloc failed");
    if (!plan_st.ok()) {
      new_side.reset();
    }
  }
  auto partition_side = [&](std::span<const SpillSegmentId> src_segs,
                            const Slots& cols, BucketVec* out,
                            GraceSidePayload* mk) -> Status {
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
          std::string key;
          TileArena read_arena = MakePipelineWireArena();
          TileView c;
          const Schema& bschema = BuildSchema(spec);
          for (size_t si = 0; si < src_segs.size(); ++si) {
            const SpillSegmentId src_seg = src_segs[si];
            if (src_seg == kInvalidSeg) {
              continue;
            }
            SpillSegmentReader reader(&ctx->spill_store, src_seg, wbuf);
            while (true) {
              RETURN_IF_FAIL(ctx->CheckCancelled());
              ResetWireTile(ctx, read_arena, c);
              const uint64_t chunk_off = reader.Offset();
              ASSIGN_OR_RETURN(bool, has,
                               ReadTile(&reader, read_arena, &c, &gb.scratch));
              if (!has) {
                break;
              }
              const uint32_t n = c.Size();
              if (n == 0) continue;
              std::vector<uint64_t> hashes;
              std::array<uint64_t, kDefaultVectorSize> stack_hashes{};
              uint64_t* hptr = stack_hashes.data();
              if (n > kDefaultVectorSize) {
                RETURN_IF_FAIL(
                    RunAllocSafe([&]() { hashes.resize(n); },
                                 "Grace repartition hash alloc failed"));
                hptr = hashes.data();
              }
              ComputeJoinTilePartitionHashes(c, cols, ns,
                                             join_ctx_->any_null_safe, &key,
                                             hptr, nullptr, nullptr);
              TileView narrow;
              if (mk != nullptr) {
                const uint64_t first = mk->rows;
                RETURN_IF_FAIL(mk->AddChunk(chunk_off,
                                            static_cast<uint32_t>(si), n,
                                            EstimateTileMemoryBytes(c)));
                RETURN_IF_FAIL(BuildGraceNarrowTile(
                    c, bschema, mk->is_payload, first, read_arena, &narrow));
              }
              RETURN_IF_FAIL(gb.Ref().AppendTile(
                  ctx, cache, mk != nullptr ? narrow : c,
                  GraceSwcScatterInput{
                      .hashes = std::span<const uint64_t>(hptr, n),
                      .level_offset = pair.bit_offset,
                      .fanout_bits = fbits,
                      .jit_cache = &swc_jit,
                  },
                  gb.batch_cap, gb.total_cap));
            }
          }
          ResetWireTile(ctx, read_arena, c, /*release=*/true);
          RETURN_IF_FAIL(gb.Ref().FinishBuckets(
              ctx, cache, out, /*check_cancel=*/true, /*repartition=*/true));
          ReleaseCache(cache);
          return Status::kSuccess;
        },
        [&]() { ReleaseCache(cache); },
        "Grace hash join repartition out of memory", Sc::kTooBigData,
        "Grace hash join repartition buffer is too large");
  };

  BucketVec b_out, p_out;
  RETURN_IF_FAIL(ReservePairs(work.pending, fanout));
  Status st =
      partition_side(pair.build_segs, BuildCols(spec), &b_out, new_side.get());
  if (st.ok()) {
    st = partition_side(pair.probe_segs, ProbeCols(spec), &p_out, nullptr);
  }
  if (!st.ok()) {
    DropBuckets(&ctx->spill_store, b_out);
    DropBuckets(&ctx->spill_store, p_out);
    ReleaseCache(cache);
    return st;
  }
  work.pending.pop_back();
  std::shared_ptr<GraceSidePayload> child_side = pair.side;
  if (new_side != nullptr) {
    // The root segments now back the side segment (dropped with its last
    // descendant pair / cursor) instead of being dropped here.
    new_side->segs = std::move(pair.build_segs);
    pair.build_segs.clear();
    auto& gp = join_ctx_->grace_payload;
    gp.side_segments.fetch_add(1, std::memory_order_relaxed);
    gp.side_rows.fetch_add(new_side->rows, std::memory_order_relaxed);
    gp.side_chunks.fetch_add(new_side->chunks.size(),
                             std::memory_order_relaxed);
    child_side = std::move(new_side);
  }
  if (child_side != nullptr) {
    auto& max_depth = join_ctx_->grace_payload.max_depth;
    uint32_t seen = max_depth.load(std::memory_order_relaxed);
    while (seen < next_depth &&
           !max_depth.compare_exchange_weak(seen, next_depth,
                                            std::memory_order_relaxed)) {
    }
  }
  DropSpillSegments(&ctx->spill_store, &pair.build_segs);
  DropSpillSegments(&ctx->spill_store, &pair.probe_segs);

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
    work.pending.push_back(PendingJoinPair{
        .build_segs = std::move(bb.segment_ids),
        .build_rows = bb.row_count,
        .build_bytes = bb.estimated_bytes,
        .build_parent_bytes = pair.build_bytes,
        .probe_segs = std::move(pb.segment_ids),
        .probe_rows = pb.row_count,
        .probe_bytes = pb.estimated_bytes,
        .depth = next_depth,
        .bit_offset = pair.bit_offset + fbits,
        .side = child_side,
    });
  }
  return Status::kSuccess;
}

bool OocAdaptiveHashProbeSource::FlipSealedEquiInnerBuildSide(
    std::shared_ptr<PipelineSource>& build_src,
    std::vector<std::shared_ptr<PipelineOperator>>& build_ops) {
  if (!join_ctx_ || !build_src || !probe_source_ || opened_ ||
      emit_build_row_ids_ || emit_surrogate_ids_) {
    return false;
  }
  auto& jc = *join_ctx_;
  auto& spec = jc.spec;
  if (jc.finalized || jc.spilled || jc.semi_intake_completed ||
      jc.semi_probe_domain != nullptr || jc.semi_probe_rescan ||
      jc.semi_reduction_active || jc.dynamic_filter_published ||
      jc.probe_opened || jc.published_ready || !spec.allow_build_side_flip ||
      spec.preserve_probe_order || spec.kind != JoinKind::kInner ||
      jc.any_null_safe || spec.repeat.has_value() || spec.semi_reduction ||
      spec.surrogate_dim_spec.has_value() || spec.residual_predicate ||
      !spec.safe_key_guards.empty() || jc.tuple_residual != nullptr) {
    return false;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = ProbeCols(spec);
  if (bcols.empty() || bcols.size() != pcols.size()) return false;

  // Stage all allocating refreshes before mutating spec or swapping streams so
  // std::bad_alloc leaves the join untouched.
  JoinOutputLayout new_layout;
  bool update_layout = false;
  std::vector<OocHashJoinContext::ExplainOperatorRef> new_build_explain;
  std::vector<OocHashJoinContext::ExplainOperatorRef> new_probe_explain;
  bool new_probe_ci = false;
  try {
    Spec flipped_spec = spec;
    flipped_spec.build_left = !spec.build_left;
    if (!jc.output_layout.slots.empty()) {
      SetJoinLayout(flipped_spec, jc.output_layout.slots, new_layout);
      update_layout = true;
    }
    new_build_explain.reserve(probe_ops_.size());
    new_probe_explain.reserve(build_ops.size());
    for (const auto& op : probe_ops_) {
      if (!op) continue;
      std::ostringstream e_out, d_out;
      op->Explain(e_out, 0);
      op->DumpExplain(d_out, 0);
      new_build_explain.push_back(OocHashJoinContext::ExplainOperatorRef{
          .op = op,
          .explain_fallback = e_out.str(),
          .dump_fallback = d_out.str()});
    }
    for (const auto& op : build_ops) {
      if (!op) continue;
      std::ostringstream e_out, d_out;
      op->Explain(e_out, 0);
      op->DumpExplain(d_out, 0);
      new_probe_explain.push_back(OocHashJoinContext::ExplainOperatorRef{
          .op = op,
          .explain_fallback = e_out.str(),
          .dump_fallback = d_out.str()});
    }
    new_probe_ci =
        ProbeMayPromoteCollation(flipped_spec, {}, *build_src, build_ops);
  } catch (const std::bad_alloc&) {
    return false;
  }

  spec.build_left = !spec.build_left;
  // Detach stale DF/RPT targets bound to the pre-flip orientation so
  // OocHashBuildSink::Finalize never pushes a mismatched filter to the old
  // probe scan after the sides are swapped.
  if (spec.runtime_filter_probe_target != nullptr ||
      spec.runtime_filter_probe_col.has_value() ||
      !spec.runtime_filter_bindings.empty() ||
      spec.semi_build_rf_target != nullptr) {
    spec.dynamic_filter = false;
    spec.runtime_filter_probe_target.reset();
    spec.runtime_filter_probe_col.reset();
    spec.runtime_filter_bindings.clear();
    spec.semi_build_rf_target.reset();
    spec.semi_build_rf_col = 0;
  }
  if (update_layout) {
    jc.output_layout = std::move(new_layout);
  }
  std::swap(build_src, probe_source_);
  std::swap(build_ops, probe_ops_);
  probe_ops_kernel_.reset();
  jc.build_source_weak = build_src;
  jc.probe_source_weak = probe_source_;
  jc.build_ops_explain = std::move(new_build_explain);
  jc.probe_ops_explain = std::move(new_probe_explain);
  jc.probe_may_promote_ci = new_probe_ci;
  return true;
}

bool OocAdaptiveHashProbeSource::Published() const noexcept {
  if (!join_ctx_) return false;
  if (!join_ctx_->publication) return !required_ready_;
  return required_ready_ && join_ctx_->finalized &&
         *required_ready_ == join_ctx_->publication->build.Ready() &&
         join_ctx_->published_ready == required_ready_;
}

namespace {
// P3-1b `JitHtProbeStage::kTupleSlice` gate (`ProbeTupleBatch`).
bool TupleSliceJitEnabled() noexcept {
  return JitInt64Kernels::Available() && StageEvalEnabled() &&
         !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT");
}
}  // namespace

Status OocAdaptiveHashProbeSource::Open(PipelineContext* ctx) {
  if (!Published()) return Status::kInvalidArgument;
  auto& jc = *join_ctx_;
  tuple_slice_jit_ = TupleSliceJitEnabled();
  if (jc.spilled && ctx == nullptr) {
    return StatusError(Sc::kInvalidArgument, kErrNoCtx);
  }
  if (opened_) {
    return Status::kSuccess;
  }
  probe_eof_ = false;
  AdoptConsumerGuard(ctx, jc.resident_guard, consumer_guard_);
  if ((IsEmptyBuildShortCircuit(jc) || IsNullAntiEmpty(jc)) &&
      !HasPotentiallyThrowingProbeStream(jc, probe_source_.get(), probe_ops_)) {
    if (jc.spilled) {
      DropBuckets(&ctx->spill_store, jc.build_buckets);
    }
    jc.probe_opened = false;
    probe_eof_ = true;
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    if (ctx != nullptr) {
      ctx->r13_empty_bypasses.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::kSuccess;
  }
  if (!jc.spilled && TryBuildStarProbeChain(ctx, /*parallel=*/false)) {
    for (auto& step : star_chain_->steps) {
      step.jc->probe_opened = true;
      if (star_chain_->steps.size() >= 2U) {
        step.jc->probe_stats.star_chain_fused_steps = star_chain_->steps.size();
      }
      if (step.node != this) {
        AdoptConsumerGuard(ctx, step.jc->resident_guard,
                           step.node->consumer_guard_);
      }
    }
    auto* innermost = star_chain_->steps.front().node;
    if (innermost->probe_stream_opened_) {
      if (star_chain_->leaf_source == nullptr ||
          !star_chain_->leaf_source->CanReset()) {
        star_chain_.reset();
        return StatusError(
            Sc::kRuntimeError,
            "cannot retry hash probe open: probe source is not resettable");
      }
      RETURN_IF_FAIL(star_chain_->leaf_source->Reset(ctx));
    }
    if (star_chain_->leaf_source) {
      innermost->probe_stream_opened_ = true;
      RETURN_IF_FAIL(star_chain_->leaf_source->Open(ctx));
      star_chain_->leaf_source->MarkObservedStarted();
    }
    for (const auto& op : star_chain_->leaf_ops) {
      RETURN_IF_FAIL(op->Open(ctx));
      op->MarkObservedStarted();
    }
    opened_ = true;
    return Status::kSuccess;
  }
  OocAdaptiveHashProbeSource* dhj_innermost = nullptr;
  if (!jc.spilled && TryBuildDhjChain(ctx, &dhj_innermost)) {
    if (Status st = dhj_chain_->Open(ctx); !st.ok()) {
      if (dhj_innermost != nullptr &&
          dhj_chain_->InnermostProbeOpenAttempted()) {
        dhj_innermost->probe_stream_opened_ = true;
      }
      dhj_chain_.reset();
      dhj_output_slots_.clear();
      return st;
    }
    if (dhj_innermost != nullptr && dhj_chain_->InnermostProbeOpenAttempted()) {
      dhj_innermost->probe_stream_opened_ = true;
    }
    opened_ = true;
    return Status::kSuccess;
  }
  jc.probe_opened = true;
  if (jc.spilled) {
    EnsureCache(ctx, grace_.cache);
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
      if (jc.semi_intake_completed && jc.semi_probe_rescan) {
        probe_source_->AllowObservedRescan();
      }
      RETURN_IF_FAIL(probe_source_->Reset(ctx));
    }
    if (probe_source_) {
      probe_stream_opened_ = true;
      RETURN_IF_FAIL(probe_source_->Open(ctx));
      probe_source_->MarkObservedStarted();
      if (jc.probe_may_promote_ci &&
          jc.probe_source_weak.lock() == probe_source_) {
        RefreshProbeMayPromoteCollation(jc);
      }
    }
    for (const auto& op : probe_ops_) {
      RETURN_IF_FAIL(op->Open(ctx));
      op->MarkObservedStarted();
    }
  }
  if (jc.spilled) {
    RETURN_IF_FAIL(jc.hybrid_p0_resident ? OpenHybridGraceProbe(ctx)
                                         : PrepareGracePartitions(ctx));
    if (jc.spec.preserve_probe_order) {
      RETURN_IF_FAIL(PrepareOrderedGraceOutput(ctx));
    }
  }
  opened_ = true;
  return Status::kSuccess;
}

bool OocAdaptiveHashProbeSource::SupportsParallelPull() const noexcept {
  if (!Published() || !join_ctx_->finalized) return false;
  if (join_ctx_->spec.preserve_probe_order) return false;
  if (join_ctx_->spilled) {
    // Hybrid partition zero retains a single producer until probe EOF.
    return join_ctx_->build_buckets.size() > 1 &&
           std::ranges::all_of(
               probe_ops_,
               [](const auto& op) { return op && op->IsParallelSafe(); }) &&
           (!join_ctx_->spec.residual_predicate ||
            !relational_detail::ContainsQuery(
                join_ctx_->spec.residual_predicate));
  }
  if ((join_ctx_->semi_intake_completed &&
       join_ctx_->reduced_probe_store != nullptr) ||
      probe_source_ == nullptr || !probe_source_->SupportsParallelPull()) {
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
  // Keep serial when a row-only VARCHAR probe key could still trigger CI
  // rebuild. When a tuple index is ready, uncollated tiles probe lock-free and
  // any collated/non-tuple tile lazily builds an immutable folded fallback
  // index once across workers.
  return join_ctx_->key_mode != KeyMode::kBytes ||
         join_ctx_->build_rows.empty() || join_ctx_->tuple_index_ready ||
         !ProbeMayPromoteCollation(spec, join_ctx_->build_key_ci,
                                   *probe_source_, probe_ops_);
}

std::optional<size_t> OocAdaptiveHashProbeSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  if (join_ctx_ && join_ctx_->spilled) {
    if (!SupportsParallelPull() || !ctx) return size_t{1};
    size_t available = ActiveBudget(*join_ctx_, ctx);
    if (const auto grant = ctx->grant.GrantedBytes()) {
      // A downstream sink may need to spill before a second reload can
      // acquire its first row and index. Keep the bounded-grant floor.
      if (grant < (size_t{4} << 20)) return size_t{1};
      available =
          std::min(available, grant - std::min(grant, ctx->grant.UsedBytes()));
    }
    // Leave space for the consumer and cap independent reloads by the
    // existing cache refill quantum and the number of sealed buckets.
    const size_t slots = available / (2 * BatchCache::kDefaultRefillBytes);
    return std::max<size_t>(1,
                            std::min(slots, join_ctx_->build_buckets.size()));
  }
  if (!SupportsParallelPull()) return std::nullopt;
  return probe_source_ != nullptr ? probe_source_->MaxParallelWorkers(ctx)
                                  : std::nullopt;
}

Status OocAdaptiveHashProbeSource::PublishGrace(PipelineContext* ctx) {
  if (grace_published_.load(std::memory_order_acquire)) {
    return Status::kSuccess;
  }
  const size_t owners =
      std::min(parallel_workers_.size(), grace_.pending.size());
  if (owners > 0) {
    const size_t share_budget =
        GraceReloadBudget(ActiveBudget(*join_ctx_, ctx), owners);
    const size_t refill =
        owners > 1
            ? ComputeOocGrantRefillBytes(share_budget, /*min_b=*/4096)
            : ComputeOocGrantRefillBytes(ctx->OperatorBudgetBytes(), 16384);
    for (auto& pw : parallel_workers_) {
      auto& work = pw->grace;
      work.shares = owners;
      work.cache.emplace(&ctx->grant, refill);
      // Reserve one slot so `ClaimNextGracePair` never allocates when stealing.
      RETURN_IF_FAIL(ReservePairs(work.pending, 1));
    }
    // Longest-processing-time (LPT) order reduces skewed-partition tail stalls.
    std::stable_sort(grace_.pending.begin(), grace_.pending.end(),
                     [](const PendingJoinPair& a, const PendingJoinPair& b) {
                       return (a.build_bytes + a.probe_bytes) >
                              (b.build_bytes + b.probe_bytes);
                     });
  }
  // All allocations precede the ownership transfer. Pending pairs are
  // unreachable by workers until the release store.
  grace_shared_queue_ = std::move(grace_.pending);
  grace_.pending.clear();
  grace_shared_next_.store(0, std::memory_order_relaxed);
  grace_.cache.reset();
  grace_published_.store(true, std::memory_order_release);
  return Status::kSuccess;
}

Status OocAdaptiveHashProbeSource::OpenParallel(PipelineContext* ctx,
                                                size_t worker_count) {
  if (!SupportsParallelPull()) {
    return Open(ctx);
  }
  auto& jc = *join_ctx_;
  tuple_slice_jit_ = TupleSliceJitEnabled();
  const size_t nworkers = std::max<size_t>(1, worker_count);
  if (jc.spilled) {
    if (ctx == nullptr) {
      return StatusError(Sc::kInvalidArgument, kErrNoCtx);
    }
    if (opened_ && grace_published_.load(std::memory_order_acquire)) {
      return Status::kSuccess;
    }
    if (!opened_) {
      probe_eof_ = false;
      AdoptConsumerGuard(ctx, jc.resident_guard, consumer_guard_);
      if ((IsEmptyBuildShortCircuit(jc) || IsNullAntiEmpty(jc)) &&
          !HasPotentiallyThrowingProbeStream(jc, probe_source_.get(),
                                             probe_ops_)) {
        DropBuckets(&ctx->spill_store, jc.build_buckets);
        jc.probe_opened = false;
        probe_eof_ = true;
        jc.ReleaseResidentMemory();
        consumer_guard_.reset();
        opened_ = true;
        ctx->r13_empty_bypasses.fetch_add(1, std::memory_order_relaxed);
      } else {
        if (probe_source_ != nullptr && jc.probe_may_promote_ci &&
            jc.probe_source_weak.lock() == probe_source_) {
          RefreshProbeMayPromoteCollation(jc);
        }
        const bool use_reduced =
            jc.semi_intake_completed && jc.reduced_probe_store != nullptr;
        const bool can_par_stream = nworkers > 1 && !use_reduced &&
                                    probe_source_ != nullptr &&
                                    probe_source_->SupportsParallelPull() &&
                                    !jc.spec.preserve_probe_order;
        const size_t fanout = jc.build_buckets.size();
        if (jc.hybrid_p0_resident) {
          const bool p0_ci_safe =
              can_par_stream && probe_source_ != nullptr &&
              (jc.key_mode != KeyMode::kBytes || jc.build_rows.empty() ||
               !ProbeMayPromoteCollation(jc.spec, jc.build_key_ci,
                                         *probe_source_, probe_ops_));
          const size_t active_b = fanout > 1 ? (fanout - 1) : 1;
          const size_t part_w =
              p0_ci_safe ? ComputeGracePartitionWorkers(ctx, nworkers, active_b)
                         : size_t{1};
          if (part_w >= 2) {
            jc.probe_opened = true;
            RETURN_IF_FAIL(OpenHybridGraceProbeParallel(ctx, part_w));
            opened_ = true;
          } else {
            RETURN_IF_FAIL(Open(ctx));
          }
        } else {
          const size_t part_w = can_par_stream ? ComputeGracePartitionWorkers(
                                                     ctx, nworkers, fanout)
                                               : size_t{1};
          if (part_w >= 2) {
            jc.probe_opened = true;
            RETURN_IF_FAIL(PrepareGracePartitionsParallel(ctx, part_w));
            opened_ = true;
          } else {
            RETURN_IF_FAIL(Open(ctx));
          }
        }
      }
    }
    parallel_workers_.clear();
    parallel_workers_.reserve(nworkers);
    for (size_t w = 0; w < nworkers; ++w) {
      parallel_workers_.push_back(std::make_unique<ParallelProbeWorkerState>());
    }
    if (hybrid_state_ != nullptr &&
        !grace_published_.load(std::memory_order_acquire)) {
      return Status::kSuccess;
    }
    return PublishGrace(ctx);
  }
  AdoptConsumerGuard(ctx, jc.resident_guard, consumer_guard_);
  if (probe_source_ != nullptr && jc.probe_may_promote_ci &&
      jc.probe_source_weak.lock() == probe_source_) {
    RefreshProbeMayPromoteCollation(jc);
  }
  std::shared_ptr<ParallelProbeWorkerState::SharedFallback> shared_fallback;
  if (jc.tuple_index_ready) {
    const bool may_promote =
        jc.probe_may_promote_ci ||
        (probe_source_ != nullptr &&
         ProbeMayPromoteCollation(jc.spec, jc.build_key_ci, *probe_source_,
                                  probe_ops_));
    if (jc.build_rows.empty() ||
        (jc.key_mode == KeyMode::kBytes && may_promote)) {
      shared_fallback =
          std::make_shared<ParallelProbeWorkerState::SharedFallback>();
      shared_fallback->fold_all_text = may_promote;
    }
  }
  parallel_workers_.clear();
  parallel_workers_.reserve(nworkers);
  for (size_t w = 0; w < nworkers; ++w) {
    auto pw = std::make_unique<ParallelProbeWorkerState>();
    pw->tuple_fallback = shared_fallback;
    parallel_workers_.push_back(std::move(pw));
  }
  parallel_drain_unmatched_ =
      KeepBuildUnmatched(jc.spec) && jc.BuildRowCount() > 0;
  parallel_remaining_probe_workers_.store(nworkers, std::memory_order_relaxed);
  parallel_probe_early_stop_.store(false, std::memory_order_relaxed);
  unmatched_build_idx_ = 0;
  if (parallel_drain_unmatched_) {
    jc.build_matched.assign(jc.BuildRowCount(), 0);
  }
  if ((IsEmptyBuildShortCircuit(jc) || IsNullAntiEmpty(jc)) &&
      !HasPotentiallyThrowingProbeStream(jc, probe_source_.get(), probe_ops_)) {
    jc.probe_opened = false;
    for (auto& pw : parallel_workers_) {
      pw->probe_eof = true;
    }
    jc.ReleaseResidentMemory();
    consumer_guard_.reset();
    opened_ = true;
    if (ctx != nullptr) {
      ctx->r13_empty_bypasses.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::kSuccess;
  }
  if (TryBuildStarProbeChain(ctx, /*parallel=*/true)) {
    for (auto& step : star_chain_->steps) {
      step.jc->probe_opened = true;
      if (star_chain_->steps.size() >= 2U) {
        step.jc->probe_stats.star_chain_fused_steps = star_chain_->steps.size();
      }
      if (step.node != this) {
        AdoptConsumerGuard(ctx, step.jc->resident_guard,
                           step.node->consumer_guard_);
      }
    }
    for (auto& pw : parallel_workers_) {
      pw->star_step_stats.assign(star_chain_->steps.size(), {});
    }
    RETURN_IF_FAIL(star_chain_->leaf_source->OpenParallel(ctx, nworkers));
    star_chain_->leaf_source->MarkObservedStarted();
    RETURN_IF_FAIL(OpenClonedOps(
        ctx, star_chain_->leaf_ops, nworkers,
        [&](size_t w) -> auto& { return parallel_workers_[w]->probe_ops; }));
    for (const auto& op : star_chain_->leaf_ops) {
      if (op) op->MarkObservedStarted();
    }
    opened_ = true;
    return Status::kSuccess;
  }
  OocAdaptiveHashProbeSource* dhj_innermost = nullptr;
  if (nworkers == 1U && TryBuildDhjChain(ctx, &dhj_innermost)) {
    if (Status st = dhj_chain_->Open(ctx); !st.ok()) {
      if (dhj_innermost != nullptr &&
          dhj_chain_->InnermostProbeOpenAttempted()) {
        dhj_innermost->probe_stream_opened_ = true;
      }
      dhj_chain_.reset();
      dhj_output_slots_.clear();
      return st;
    }
    if (dhj_innermost != nullptr && dhj_chain_->InnermostProbeOpenAttempted()) {
      dhj_innermost->probe_stream_opened_ = true;
    }
    opened_ = true;
    return Status::kSuccess;
  }
  jc.probe_opened = true;
  RETURN_IF_FAIL(probe_source_->OpenParallel(ctx, nworkers));
  probe_source_->MarkObservedStarted();
  RETURN_IF_FAIL(OpenClonedOps(
      ctx, probe_ops_, nworkers,
      [&](size_t w) -> auto& { return parallel_workers_[w]->probe_ops; }));
  for (const auto& op : probe_ops_) {
    if (op) op->MarkObservedStarted();
  }
  opened_ = true;
  return Status::kSuccess;
}

bool OocAdaptiveHashProbeSource::BindOutputColumns(
    const std::vector<size_t>& slots, size_t input_width) {
  const auto& spec = join_ctx_->spec;
  const bool pair_output =
      spec.kind == JoinKind::kInner || spec.kind == JoinKind::kLeftOuter ||
      spec.kind == JoinKind::kRightOuter || spec.kind == JoinKind::kFullOuter;
  if (!pair_output || !join_ctx_->output_layout.slots.empty() ||
      slots.empty() || slots.size() >= input_width ||
      input_width !=
          spec.left_schema.ColumnCount() + spec.right_schema.ColumnCount() ||
      std::ranges::any_of(slots, [&](size_t i) { return i >= input_width; }))
    return false;
  SetJoinLayout(spec, slots, join_ctx_->output_layout);
  return true;
}

StatusOr<bool> OocAdaptiveHashProbeSource::FinishOutput(StatusOr<bool> result,
                                                        TileView* out) const {
  // Row-based residual evaluation and spill replay require the original
  // layout. Apply the same map once their complete batch is available.
  if (result.HasValue() && result.Value() && dhj_chain_ == nullptr &&
      !join_ctx_->output_layout.slots.empty() &&
      out->ColumnCount() != join_ctx_->output_layout.slots.size())
    out->ProjectSlotsInPlace(join_ctx_->output_layout.slots);
  return result;
}

// The integer index chains are equality classes (collisions probe a
// different slot). Count each class once after all writers have finished.
// Keep the links intact for ordered readers, residuals and spill fallback.
StatusOr<bool> OocAdaptiveHashProbeSource::PrepareMultiplicity(
    PipelineContext* ctx) {
  if (!Published()) return Status::kInvalidArgument;
  auto& jc = *join_ctx_;
  if (jc.spilled || !jc.BuildRowCount() ||
      (jc.key_mode != KeyMode::kInt64 && !jc.tuple_index_ready))
    return false;
  const auto n = jc.BuildRowCount();
  if (!jc.spec.repeat ||
      jc.spec.repeat->axis != static_cast<size_t>(jc.spec.build_left) ||
      jc.spec.kind != JoinKind::kInner || jc.spec.residual_predicate ||
      jc.any_null_safe || jc.output_layout.probe.empty() ||
      !jc.output_layout.build.empty() || !jc.resident_grant_cache ||
      n > UINT32_MAX || n > SIZE_MAX / sizeof(uint32_t))
    return false;
  const size_t bytes = n * sizeof(uint32_t);
  if (!jc.resident_grant_cache->Reserve(bytes)) return false;
  RETURN_IF_FAIL(RunAllocSafeWithRollback(
      [&] { jc.match_counts.assign(n, 0); },
      [&] { jc.resident_grant_cache->Release(bytes); }));
  FlushUnusedCache(jc.resident_grant_cache.get());
  const size_t resident_bytes = ResidentGrantBytes(jc);
  if (consumer_guard_.has_value()) {
    consumer_guard_->UpdateResidentBytes(resident_bytes);
  } else if (jc.resident_guard.has_value()) {
    jc.resident_guard->UpdateResidentBytes(resident_bytes);
  }
  size_t visits = 0;
  auto seal = [&](auto heads, auto nil, auto next, auto identical) -> Status {
    size_t i = 0;
    for (auto head : heads) {
      RETURN_IF_FAIL(PollCancel(ctx, i++, 4095U));
      if (head == nil) continue;
      uint32_t count = 1;
      for (auto entry = next(head); entry != nil; entry = next(entry)) {
        RETURN_IF_FAIL(PollCancel(ctx, visits++, 4095U));
        if (!identical(head, entry)) {
          count = 0;
          break;
        }
        ++count;
      }
      jc.match_counts[head] = count;
    }
    return Status::kSuccess;
  };
  if (jc.key_mode == KeyMode::kInt64) {
    const auto direct = jc.hash_index.ViewDirectInt64();
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
      RETURN_IF_FAIL(seal(
          std::span(direct.heads, static_cast<size_t>(direct.span_minus_1 + 1)),
          PipelineJoinHashIndex::kDirectNil,
          [&](uint32_t i) {
            const size_t next = jc.hash_index.ChainNext(i);
            return next == kNil ? PipelineJoinHashIndex::kDirectNil
                                : static_cast<uint32_t>(next);
          },
          [](uint32_t, uint32_t) { return true; }));
    } else {
      const auto index = jc.hash_index.ViewInt64Slots();
      RETURN_IF_FAIL(seal(
          std::span(index.slots, index.mask + 1) |
              std::views::transform(
                  [](const FlatAoS16Slot& s) { return s.head; }),
          FlatAoS16Slot::kEmpty,
          [&](uint64_t i) {
            const size_t next = jc.hash_index.ChainNext(static_cast<size_t>(i));
            return next == kNil ? FlatAoS16Slot::kEmpty
                                : static_cast<uint64_t>(next);
          },
          [](uint64_t, uint64_t) { return true; }));
    }
  } else {
    RETURN_IF_FAIL(seal(
        std::span(jc.tuple_table.dir.get(), jc.tuple_table.buckets) |
            std::views::transform(
                [](uint64_t e) { return static_cast<uint32_t>(e); }),
        kTupleNil, [&](uint32_t i) { return jc.tuple_table.Next(i); },
        [&](uint32_t a, uint32_t b) {
          return jc.build_tuples->Layout().IdenticalKeys(jc.build_tuple_ptrs[a],
                                                         jc.build_tuple_ptrs[b],
                                                         jc.tuple_build_keys);
        }));
  }
  return true;
}

std::span<const uint32_t> OocAdaptiveHashProbeSource::LastBatchSurrogateIds(
    size_t worker_id) const noexcept {
  if (!parallel_workers_.empty()) {
    return worker_id < parallel_workers_.size()
               ? std::span<const uint32_t>(
                     parallel_workers_[worker_id]->surrogate_ids)
               : std::span<const uint32_t>{};
  }
  return std::span<const uint32_t>(serial_surrogate_ids_);
}

void OocAdaptiveHashProbeSource::ClearSurrogateIds(
    std::optional<size_t> worker) noexcept {
  if (worker.has_value()) {
    if (*worker < parallel_workers_.size()) {
      parallel_workers_[*worker]->surrogate_ids.clear();
    }
    return;
  }
  serial_surrogate_ids_.clear();
}

StatusOr<bool> OocAdaptiveHashProbeSource::PullTile(
    PipelineContext* ctx, std::optional<size_t> worker, TileArena& arena,
    TileView* out, size_t limit, PipelineWeights* weights) {
  if (!Published()) {
    ClearSurrogateIds(worker);
    return Status::kInvalidArgument;
  }
  auto result =
      worker ? ReadProbeTileParallel(ctx, *worker, arena, out, limit, weights)
             : ReadProbeTile(ctx, arena, out, limit, weights);
  if (!result.HasValue() || !result.Value() || out->Empty() ||
      (weights != nullptr && weights->size > 0)) {
    ClearSurrogateIds(worker);
  }
  return FinishOutput(std::move(result), out);
}

StatusOr<bool> OocAdaptiveHashProbeSource::NextTileParallel(
    PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
    size_t max_rows) {
  return PullTile(ctx, worker_id, arena, out, max_rows, nullptr);
}

void OocAdaptiveHashProbeSource::ReleaseParallelWorker(
    size_t worker_id) noexcept {
  if (worker_id >= parallel_workers_.size() || !parallel_workers_[worker_id]) {
    return;
  }
  GraceWork& work = parallel_workers_[worker_id]->grace;
  work.cursor.reset();
  ReleaseCache(CachePtr(work.cache));
}
StatusOr<bool> OocAdaptiveHashProbeSource::NextTile(PipelineContext* ctx,
                                                    TileArena& arena,
                                                    TileView* out,
                                                    size_t max_rows) {
  return PullTile(ctx, std::nullopt, arena, out, max_rows, nullptr);
}

StatusOr<bool> OocAdaptiveHashProbeSource::ReadProbeTileParallel(
    PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
    size_t max_rows, PipelineWeights* weights) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= parallel_workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "hash probe worker_id out of range");
  }
  ParallelProbeWorkerState& pw = *parallel_workers_[worker_id];
  pw.surrogate_ids.clear();
  if (star_chain_ != nullptr) {
    return PullStarProbeTile(ctx, worker_id, arena, out, max_rows);
  }
  if (dhj_chain_ != nullptr) {
    if (weights != nullptr) {
      weights->size = 0;
      return StatusError(Sc::kInvalidArgument,
                         "DHJ chain does not support weighted pulls");
    }
    if (worker_id != 0) {
      return false;
    }
    ASSIGN_OR_RETURN(bool, got,
                     dhj_chain_->NextTile(ctx, arena, out, max_rows));
    if (!got) {
      consumer_guard_.reset();
      return false;
    }
    if (!dhj_output_slots_.empty()) {
      out->ProjectSlotsInPlace(dhj_output_slots_);
    }
    return true;
  }
  if (join_ctx_->spilled) {
    if (!grace_published_.load(std::memory_order_acquire)) {
      if (grace_hybrid_parallel_) {
        ASSIGN_OR_RETURN(
            bool, got_hybrid,
            ReadHybridGraceParallel(ctx, worker_id, arena, out, max_rows));
        if (got_hybrid) {
          return true;
        }
      } else {
        std::unique_lock lock(grace_producer_mu_);
        RETURN_IF_FAIL(grace_error_);
        if (!grace_published_.load(std::memory_order_relaxed)) {
          // Consume at most one output batch from resident partition zero.
          // No reader may inspect the sibling writers before their Finish.
          auto part = ReadProbeTile(ctx, arena, out, max_rows);
          if (!part.HasValue()) {
            grace_error_ = part.GetStatus();
            return grace_error_;
          }
          if (!hybrid_state_) {
            grace_error_ = PublishGrace(ctx);
            RETURN_IF_FAIL(grace_error_);
          }
          if (part.Value()) return true;
        }
      }
    }
    return PullGrace(ctx, pw.grace, arena, out, max_rows, nullptr, &pw.stats);
  }
  auto& jc = *join_ctx_;
  const Spec& spec = jc.spec;
  const auto& probe_cols = ProbeCols(spec);
  if (IsNullAntiEmpty(jc) || IsEmptyBuildShortCircuit(jc)) {
    ScopeExit release_wire([&]() noexcept {
      pw.scratch_tile.Reset();
      ResetWireTile(ctx, pw.active_probe_arena, pw.active_probe_tile,
                    /*release=*/true);
    });
    if (probe_source_ == nullptr) {
      pw.probe_eof = true;
    }
    for (size_t iter = 0; !pw.probe_eof; ++iter) {
      if (iter > 0) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
      }
      pw.scratch_tile.Reset();
      ResetWireTile(ctx, pw.active_probe_arena, pw.active_probe_tile);
      ASSIGN_OR_RETURN(
          bool, has,
          probe_source_->NextTileParallel(ctx, worker_id, pw.active_probe_arena,
                                          &pw.active_probe_tile));
      if (!has) {
        pw.probe_eof = true;
        break;
      }
      probe_source_->RecordObservedRows(pw.active_probe_tile.Size());
      if (!pw.probe_ops.empty()) {
        RETURN_IF_FAIL(ApplyOperatorChainTile(
            ctx, pw.probe_ops, pw.active_probe_arena, &pw.active_probe_tile,
            &pw.scratch_tile, &pw.probe_eof, /*materialize_selection=*/true,
            &pw.probe_ops_kernel));
        if (pw.probe_eof) {
          parallel_probe_early_stop_.store(true, std::memory_order_release);
        }
      }
      if (!pw.active_probe_tile.Empty()) {
        RETURN_IF_FAIL(
            CheckSafeKeyGuardsOnProbeTile(ctx, jc, pw.active_probe_tile));
      }
    }
    if (!pw.probe_finished_signaled) {
      pw.probe_finished_signaled = true;
      const bool last_probe_worker =
          parallel_remaining_probe_workers_.fetch_sub(
              1, std::memory_order_acq_rel) == 1;
      if (last_probe_worker && jc.probe_opened &&
          !parallel_probe_early_stop_.load(std::memory_order_acquire)) {
        if (probe_source_) probe_source_->MarkObservedComplete();
        for (const auto& op : probe_ops_) {
          if (op) op->MarkObservedComplete();
        }
      }
    }
    return false;
  }
  BuildIdEmitter id_emitter;
  if (emit_build_row_ids_ && !jc.spilled && jc.BuildRowCount() < UINT32_MAX) {
    id_emitter.out = &pw.surrogate_ids;
    id_emitter.raw_ids = true;
    id_emitter.null_pad_id = static_cast<uint32_t>(jc.BuildRowCount());
    id_emitter.has_null_pad = KeepProbeUnmatched(spec);
  } else if (emit_surrogate_ids_ && !jc.spilled &&
             jc.surrogate_dim != nullptr) {
    id_emitter.sdim = jc.surrogate_dim.get();
    id_emitter.out = &pw.surrogate_ids;
  }
  JoinOutTile out_b(arena, max_rows);
  const size_t row_cap = out_b.Cap();
  while (out_b.Size() < row_cap) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (pw.draining_unmatched) {
      if (jc.build_rows.empty() && jc.build_tile.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildTile(
            ctx, spec, *jc.build_tile, jc.build_matched, &unmatched_build_idx_,
            &out_b, row_cap, id_emitter));
        if (unmatched_build_idx_ >= jc.build_tile->Size()) {
          break;
        }
      } else if (jc.build_rows.empty() && jc.build_tuples.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildTuples(
            ctx, spec, *jc.build_tuples, jc.build_tuple_ptrs, jc.build_matched,
            &unmatched_build_idx_, &out_b, row_cap, id_emitter));
        if (unmatched_build_idx_ >= jc.build_tuple_ptrs.size()) {
          break;
        }
      } else {
        RETURN_IF_FAIL(DrainUnmatchedBuildRows(
            ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
            &unmatched_build_idx_, &out_b, row_cap, id_emitter));
        if (unmatched_build_idx_ >= jc.build_rows.size()) {
          break;
        }
      }
      continue;
    }
    if (out_b.Empty() && !pw.draining_unmatched && !pw.probe_state.active &&
        !pw.probe_eof && pw.active_probe_row >= pw.active_probe_tile.Size() &&
        CanDirectArenaProbe(jc) && probe_source_ != nullptr) {
      bool fallback_to_buffered = false;
      for (size_t iter = 0; !pw.probe_eof && out_b.Empty(); ++iter) {
        if (iter > 0) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
        }
        const TileArena::Watermark pull_mark = arena.Mark();
        TileView direct_tile;
        ASSIGN_OR_RETURN(bool, has,
                         probe_source_->NextTileParallel(
                             ctx, worker_id, arena, &direct_tile, row_cap));
        if (!has) {
          pw.probe_eof = true;
          arena.Rewind(pull_mark);
          break;
        }
        probe_source_->RecordObservedRows(direct_tile.Size());
        if (!pw.probe_ops.empty()) {
          TileView next;
          RETURN_IF_FAIL(ApplyOperatorChainTile(
              ctx, pw.probe_ops, arena, &direct_tile, &next, &pw.probe_eof,
              /*materialize_selection=*/true, &pw.probe_ops_kernel));
          if (pw.probe_eof) {
            parallel_probe_early_stop_.store(true, std::memory_order_release);
          }
        }
        if (direct_tile.Empty()) {
          direct_tile.Reset();
          arena.Rewind(pull_mark);
          continue;
        }
        RETURN_IF_FAIL(CheckSafeKeyGuardsOnProbeTile(ctx, jc, direct_tile));
        size_t direct_row = 0;
        size_t direct_chain = kNil;
        bool probed_i64 = false;
        if (direct_tile.Size() <= row_cap) {
          ASSIGN_OR_RETURN(
              bool, ok,
              TryProbeInt64Batch(
                  jc, direct_tile, probe_cols, row_cap, false, &direct_row,
                  &direct_chain, &pw.probe_match_indices,
                  &pw.build_match_indices, &out_b, pw.stats,
                  parallel_drain_unmatched_ ? &jc.build_matched : nullptr,
                  std::span<const size_t>(join_ctx_->output_layout.slots),
                  weights, id_emitter, /*probe_in_out_arena=*/true, ctx));
          probed_i64 = ok;
        }
        if (!probed_i64 || direct_row < direct_tile.Size()) {
          RETURN_IF_FAIL(SaveTileSuffixToArena(direct_tile, direct_row,
                                               pw.active_probe_arena,
                                               &pw.active_probe_tile));
          pw.active_probe_row = 0;
          pw.batch_chain_cursor = direct_chain;
          pw.tuple_probe_hashes_valid = false;
          if (pw.dict_remap_cache != nullptr) {
            pw.dict_remap_cache->tile_active = false;
          }
          direct_tile.Reset();
          if (out_b.Empty()) {
            arena.Rewind(pull_mark);
          }
          fallback_to_buffered = true;
          break;
        }
        if (out_b.Empty()) {
          direct_tile.Reset();
          arena.Rewind(pull_mark);
          continue;
        }
      }
      if (!fallback_to_buffered && !out_b.Empty() &&
          (!join_ctx_->output_layout.slots.empty() || out_b.Size() >= row_cap ||
           out_b.Size() >= row_cap / 2)) {
        break;
      }
    }
    for (size_t iter = 0; !pw.probe_state.active; ++iter) {
      if (iter > 0) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
      }
      while (pw.active_probe_row >= pw.active_probe_tile.Size() &&
             !pw.probe_eof) {
        pw.scratch_tile.Reset();
        ResetWireTile(ctx, pw.active_probe_arena, pw.active_probe_tile);
        ASSIGN_OR_RETURN(
            bool, has,
            probe_source_->NextTileParallel(
                ctx, worker_id, pw.active_probe_arena, &pw.active_probe_tile));
        if (!has) {
          pw.probe_eof = true;
          ResetWireTile(ctx, pw.active_probe_arena, pw.active_probe_tile,
                        /*release=*/true);
          break;
        }
        probe_source_->RecordObservedRows(pw.active_probe_tile.Size());
        RETURN_IF_FAIL(ApplyOperatorChainTile(
            ctx, pw.probe_ops, pw.active_probe_arena, &pw.active_probe_tile,
            &pw.scratch_tile, &pw.probe_eof, /*materialize_selection=*/true,
            &pw.probe_ops_kernel));
        if (pw.probe_eof) {
          parallel_probe_early_stop_.store(true, std::memory_order_release);
        }
        RETURN_IF_FAIL(
            CheckSafeKeyGuardsOnProbeTile(ctx, jc, pw.active_probe_tile));
        pw.active_probe_row = 0;
        pw.batch_chain_cursor = kNil;
        pw.tuple_probe_hashes_valid = false;
        if (pw.dict_remap_cache != nullptr) {
          pw.dict_remap_cache->tile_active = false;
        }
      }
      if (pw.probe_eof && pw.active_probe_row >= pw.active_probe_tile.Size()) {
        pw.scratch_tile.Reset();
        ResetWireTile(ctx, pw.active_probe_arena, pw.active_probe_tile,
                      /*release=*/true);
        break;
      }
      ASSIGN_OR_RETURN(
          bool, emitted_empty,
          TryEmitEmptyBuildProbeBatch(
              jc, pw.active_probe_tile, row_cap, &pw.active_probe_row,
              &pw.probe_match_indices, &out_b, pw.stats, id_emitter, ctx));
      if (emitted_empty) {
        if (out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      ASSIGN_OR_RETURN(
          bool, probed_i64,
          TryProbeInt64Batch(
              jc, pw.active_probe_tile, probe_cols, row_cap, false,
              &pw.active_probe_row, &pw.batch_chain_cursor,
              &pw.probe_match_indices, &pw.build_match_indices, &out_b,
              pw.stats, parallel_drain_unmatched_ ? &jc.build_matched : nullptr,
              out_b.Empty()
                  ? std::span<const size_t>(join_ctx_->output_layout.slots)
                  : std::span<const size_t>{},
              weights, id_emitter, /*probe_in_out_arena=*/false, ctx));
      if (probed_i64) {
        if ((!join_ctx_->output_layout.slots.empty() && !out_b.Empty()) ||
            out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      ASSIGN_OR_RETURN(
          bool, probed_dict,
          TryProbeDictCodeBatch(
              jc, pw.active_probe_tile, probe_cols, row_cap,
              &pw.active_probe_row, &pw.batch_chain_cursor,
              &pw.probe_match_indices, &pw.build_match_indices,
              &pw.tuple_probe_bptrs, &out_b, pw.stats,
              parallel_drain_unmatched_ ? &jc.build_matched : nullptr,
              !join_ctx_->output_layout.slots.empty() && out_b.Empty()
                  ? &join_ctx_->output_layout
                  : nullptr,
              weights, id_emitter, &pw.dict_remap_cache));
      if (probed_dict) {
        if ((!join_ctx_->output_layout.slots.empty() && !out_b.Empty()) ||
            out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      if (CanProbeTupleBatch(jc, pw.active_probe_tile)) {
        RETURN_IF_FAIL(ProbeTupleBatch(
            ctx, jc, pw.active_probe_tile, row_cap, &pw.active_probe_row,
            &pw.batch_chain_cursor, &pw.probe_match_indices,
            &pw.tuple_probe_bptrs, &out_b, pw.stats,
            parallel_drain_unmatched_ ? &jc.build_matched : nullptr,
            !join_ctx_->output_layout.slots.empty() && out_b.Empty()
                ? &join_ctx_->output_layout
                : nullptr,
            weights, id_emitter.Active() ? &pw.build_match_indices : nullptr,
            id_emitter, &pw.tuple_probe_hashes, &pw.tuple_probe_has_null,
            &pw.tuple_probe_hashes_valid, tuple_slice_jit_));
        if (((jc.tuple_residual || !join_ctx_->output_layout.slots.empty()) &&
             !out_b.Empty()) ||
            out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      if (pw.tuple_fallback != nullptr) {
        RETURN_IF_FAIL(
            pw.tuple_fallback->EnsureInitialized(ctx, jc, &pw.key_scratch));
        pw.use_tuple_fallback = true;
        auto& fb = *pw.tuple_fallback;
        const auto& rows =
            jc.build_rows.empty() ? fb.owned_rows : jc.build_rows;
        const JoinSide side{.spec = jc.spec,
                            .rows = rows,
                            .ci = &fb.key_ci,
                            .idx = &fb.index,
                            .mode = fb.key_mode,
                            .int_t = fb.int_key_type,
                            .any_ns = jc.any_null_safe,
                            .tile = nullptr};
        const auto ri = static_cast<uint32_t>(pw.active_probe_row++);
        ++pw.stats.actual_probe_rows;
        pw.probe_state.row = pw.active_probe_tile.RowAt(ri);
        pw.probe_state.pos = pw.active_probe_tile.PositionAt(ri);
        LookupProbeRow(side, pw.probe_state, &pw.key_scratch);
      } else {
        pw.use_tuple_fallback = false;
        bool skipped = false;
        RETURN_IF_FAIL(PrepareProbeTileRow(
            ctx, jc, probe_cols, pw.active_probe_tile, &pw.active_probe_row,
            false, false, false, &pw.probe_state, &pw.key_scratch, pw.stats,
            &skipped));
      }
    }
    if (out_b.Size() >= row_cap) {
      break;
    }
    if (!pw.probe_state.active) {
      if (pw.probe_eof && pw.active_probe_row >= pw.active_probe_tile.Size() &&
          !pw.probe_finished_signaled) {
        pw.scratch_tile.Reset();
        ResetWireTile(ctx, pw.active_probe_arena, pw.active_probe_tile,
                      /*release=*/true);
        pw.probe_finished_signaled = true;
        const bool last_probe_worker =
            parallel_remaining_probe_workers_.fetch_sub(
                1, std::memory_order_acq_rel) == 1;
        if (last_probe_worker &&
            !parallel_probe_early_stop_.load(std::memory_order_acquire)) {
          if (probe_source_) probe_source_->MarkObservedComplete();
          for (const auto& op : probe_ops_) {
            if (op) op->MarkObservedComplete();
          }
        }
        if (parallel_drain_unmatched_ && last_probe_worker) {
          pw.draining_unmatched = true;
          if (!out_b.Empty() && !join_ctx_->output_layout.slots.empty()) {
            break;
          }
          continue;
        }
      }
      break;
    }
    const auto before = out_b.Size();
    if (pw.use_tuple_fallback && pw.tuple_fallback != nullptr) {
      const auto& fb = *pw.tuple_fallback;
      const auto& rows = jc.build_rows.empty() ? fb.owned_rows : jc.build_rows;
      const auto& positions =
          jc.build_rows.empty() ? fb.owned_positions : jc.build_positions;
      RETURN_IF_FAIL(StepActiveProbeRow(
          jc.spec, fb.index, rows, positions,
          parallel_drain_unmatched_ ? &jc.build_matched : nullptr, false,
          MarkBuildFacts{.build_total_rows = jc.build_total_rows,
                         .build_has_null_key = jc.build_has_null_key,
                         .key_ci = &fb.key_ci},
          nullptr, nullptr, &pw.probe_state, &out_b, row_cap, nullptr,
          id_emitter));
    } else {
      RETURN_IF_FAIL(StepContextProbe(jc, parallel_drain_unmatched_,
                                      pw.probe_state, &out_b, row_cap,
                                      id_emitter));
    }
    pw.stats.join_matches += out_b.Size() - before;
  }
  return out_b.Finish(out);
}

StatusOr<bool> OocAdaptiveHashProbeSource::ReadProbeTile(
    PipelineContext* ctx, TileArena& arena, TileView* out, size_t max_rows,
    PipelineWeights* weights) {
  out->Reset();
  serial_surrogate_ids_.clear();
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
  if (star_chain_ != nullptr && weights == nullptr) {
    return PullStarProbeTile(ctx, std::nullopt, arena, out, max_rows);
  }
  if (dhj_chain_ != nullptr) {
    if (weights != nullptr) {
      weights->size = 0;
      return StatusError(Sc::kInvalidArgument,
                         "DHJ chain does not support weighted pulls");
    }
    ASSIGN_OR_RETURN(bool, got,
                     dhj_chain_->NextTile(ctx, arena, out, max_rows));
    if (!got) {
      consumer_guard_.reset();
      return false;
    }
    if (!dhj_output_slots_.empty()) {
      out->ProjectSlotsInPlace(dhj_output_slots_);
    }
    return true;
  }
  const Spec& spec = jc.spec;
  const auto& probe_cols = ProbeCols(spec);
  auto refill_probe_tile = [&](bool reset_chain) -> Status {
    while (active_probe_row_ >= active_probe_tile_.Size() && !probe_eof_) {
      RETURN_IF_FAIL(
          PullNextProbeTile(ctx, active_probe_arena_, &active_probe_tile_));
      if (active_probe_tile_.Empty()) {
        probe_eof_ = true;
        break;
      }
      active_probe_row_ = 0;
      tuple_probe_hashes_valid_ = false;
      if (dict_remap_cache_ != nullptr) {
        dict_remap_cache_->tile_active = false;
      }
      if (reset_chain) {
        batch_chain_cursor_ = kNil;
      }
    }
    return Status::kSuccess;
  };

  JoinOutTile out_b(arena, max_rows);
  const size_t row_cap = out_b.Cap();
  struct SerialProbeSnap {
    size_t active_probe_row{0};
    size_t batch_chain_cursor{kNil};
    bool tuple_probe_hashes_valid{false};
    bool drain_unmatched_build{false};
    size_t unmatched_build_idx{0};
    bool probe_eof{false};
    bool state_active{false};
    bool matched_any{false};
    bool has_non_safe_null{false};
    bool residual_unknown{false};
    uint64_t gidx{0};
    size_t next_entry{kNil};
    Row state_row;
    RowPosition state_pos;
    OocHashProbeStats probe_stats;
    bool draining_p0_unmatched{false};
    size_t p0_unmatched_idx{0};
    bool valid{false};
  };
  SerialProbeSnap snap;
  auto capture_snap = [&]() {
    if (!out_b.Empty()) return;
    snap.active_probe_row = active_probe_row_;
    snap.batch_chain_cursor = batch_chain_cursor_;
    snap.tuple_probe_hashes_valid = tuple_probe_hashes_valid_;
    snap.drain_unmatched_build = drain_unmatched_build_;
    snap.unmatched_build_idx = unmatched_build_idx_;
    snap.probe_eof = probe_eof_;
    snap.state_active = active_probe_state_.active;
    if (active_probe_state_.active) {
      snap.matched_any = active_probe_state_.matched_any;
      snap.has_non_safe_null = active_probe_state_.has_non_safe_null;
      snap.residual_unknown = active_probe_state_.residual_unknown;
      snap.gidx = active_probe_state_.gidx;
      snap.next_entry = active_probe_state_.next_entry;
      snap.state_row = active_probe_state_.row;
      snap.state_pos = active_probe_state_.pos;
    }
    snap.probe_stats = jc.probe_stats;
    if (hybrid_state_ != nullptr) {
      snap.draining_p0_unmatched = hybrid_state_->draining_p0_unmatched;
      snap.p0_unmatched_idx = hybrid_state_->p0_unmatched_idx;
    }
    snap.valid = true;
  };
  ScopeExit rollback_snap([&]() noexcept {
    if (!snap.valid) return;
    active_probe_row_ = snap.active_probe_row;
    batch_chain_cursor_ = snap.batch_chain_cursor;
    tuple_probe_hashes_valid_ = snap.tuple_probe_hashes_valid;
    if (dict_remap_cache_ != nullptr) {
      dict_remap_cache_->tile_active = false;
    }
    drain_unmatched_build_ = snap.drain_unmatched_build;
    unmatched_build_idx_ = snap.unmatched_build_idx;
    probe_eof_ = snap.probe_eof;
    if (snap.state_active) {
      active_probe_state_.active = true;
      active_probe_state_.matched_any = snap.matched_any;
      active_probe_state_.has_non_safe_null = snap.has_non_safe_null;
      active_probe_state_.residual_unknown = snap.residual_unknown;
      active_probe_state_.gidx = snap.gidx;
      active_probe_state_.next_entry = snap.next_entry;
      active_probe_state_.row = std::move(snap.state_row);
      active_probe_state_.pos = snap.state_pos;
    } else {
      active_probe_state_.Reset();
    }
    jc.probe_stats = snap.probe_stats;
    if (hybrid_state_ != nullptr) {
      hybrid_state_->draining_p0_unmatched = snap.draining_p0_unmatched;
      hybrid_state_->p0_unmatched_idx = snap.p0_unmatched_idx;
    }
    serial_surrogate_ids_.clear();
    if (weights != nullptr) weights->size = 0;
  });
  if (jc.spilled) {
    if (ordered_grace_prepared_) {
      rollback_snap.Release();
      if (probe_order_sorter_ == nullptr) {
        out_b.Discard();
        return false;
      }
      for (size_t iter = 0; out_b.Size() < row_cap; ++iter) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
        Row row;
        ASSIGN_OR_RETURN(bool, has, probe_order_sorter_->NextRow(&row));
        if (!has) {
          break;
        }
        if (row.Count() == 0) {
          return StatusError(Sc::kCorrupt,
                             "ordered hash join sorted row missing ordinal");
        }
        row.values_.pop_back();
        RETURN_IF_FAIL(out_b.AppendRow(row, RowPosition()));
      }
      if (out_b.Empty()) {
        out_b.Discard();
        probe_order_sorter_.reset();
        consumer_guard_.reset();
        return false;
      }
      return out_b.Finish(out);
    }
    while (out_b.Size() < row_cap) {
      RETURN_IF_FAIL(ctx->CheckCancelled());
      if (hybrid_state_ != nullptr) {
        if (hybrid_state_->draining_p0_unmatched) {
          capture_snap();
          RETURN_IF_FAIL(DrainUnmatchedBuildRows(
              ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
              &hybrid_state_->p0_unmatched_idx, &out_b, row_cap));
          if (hybrid_state_->p0_unmatched_idx < jc.build_rows.size() ||
              !out_b.Empty()) {
            break;
          }
          snap.valid = false;
          RETURN_IF_FAIL(FinishHybridGracePartitioning(ctx));
          continue;
        }
        for (size_t iter = 0; out_b.Size() < row_cap; ++iter) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          if (!active_probe_state_.active && !out_b.Empty()) {
            break;
          }
          if (!active_probe_state_.active) {
            snap.valid = false;
          }
          while (!active_probe_state_.active) {
            if (active_probe_row_ > 0) {
              RETURN_IF_FAIL(PollCancel(ctx, active_probe_row_));
            }
            RETURN_IF_FAIL(refill_probe_tile(false));
            if (probe_eof_ && active_probe_row_ >= active_probe_tile_.Size()) {
              break;
            }
            const auto ri = static_cast<uint32_t>(active_probe_row_++);
            Row prow = active_probe_tile_.RowAt(ri);
            const RowPosition ppos = active_probe_tile_.PositionAt(ri);
            bool went_p0 = false;
            RETURN_IF_FAIL(RouteHybridProbeRow(
                ctx, jc, true, hybrid_state_->buckets, CachePtr(grace_.cache),
                std::move(prow), ppos, active_probe_state_, &key_scratch_,
                &went_p0));
            if (went_p0) {
              break;
            }
          }
          if (!active_probe_state_.active) {
            ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                          /*release=*/true);
            if (KeepBuildUnmatched(spec)) {
              hybrid_state_->draining_p0_unmatched = true;
              hybrid_state_->p0_unmatched_idx = 0;
            } else {
              RETURN_IF_FAIL(FinishHybridGracePartitioning(ctx));
            }
            break;
          }
          capture_snap();
          RETURN_IF_FAIL(
              StepContextProbe(jc, true, active_probe_state_, &out_b, row_cap));
        }
        if (!out_b.Empty()) {
          break;
        }
        continue;
      }
      if (!parallel_workers_.empty()) {
        rollback_snap.Release();
        out_b.Discard();
        return false;
      }
      // `out_b` is guaranteed empty here; discard before `PullGrace` writes
      // into `arena` so `~JoinOutTile` does not rewind past its output.
      rollback_snap.Release();
      out_b.Discard();
      ASSIGN_OR_RETURN(bool, produced,
                       PullGrace(ctx, grace_, arena, out, max_rows, nullptr,
                                 &jc.probe_stats));
      if (produced) return true;
      CleanupGracePairs(grace_);
      consumer_guard_.reset();
      join_ctx_->ReleaseResidentMemory();
      ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                    /*release=*/true);
      return false;
    }
    ASSIGN_OR_RETURN(bool, got, out_b.Finish(out));
    rollback_snap.Release();
    return got;
  }

  // In-memory build streaming probe path.
  if (IsNullAntiEmpty(jc) || IsEmptyBuildShortCircuit(jc)) {
    rollback_snap.Release();
    out_b.Discard();
    ScopeExit release_wire([&]() noexcept {
      ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                    /*release=*/true);
    });
    const bool use_reduced =
        jc.semi_intake_completed && jc.reduced_probe_store != nullptr;
    if (!use_reduced && probe_source_ == nullptr) {
      probe_eof_ = true;
    }
    for (size_t iter = 0; !probe_eof_; ++iter) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      RETURN_IF_FAIL(
          PullNextProbeTile(ctx, active_probe_arena_, &active_probe_tile_));
      if (active_probe_tile_.Empty()) {
        probe_eof_ = true;
        break;
      }
      ResetWireTile(ctx, active_probe_arena_, active_probe_tile_);
    }
    ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                  /*release=*/true);
    if (!emit_build_row_ids_) {
      jc.ReleaseResidentMemory();
      consumer_guard_.reset();
    } else {
      if (consumer_guard_.has_value() &&
          (jc.resident_grant_cache != nullptr || jc.surrogate_dim != nullptr) &&
          !jc.resident_guard.has_value()) {
        jc.resident_guard = std::exchange(consumer_guard_, std::nullopt);
      }
      consumer_guard_.reset();
    }
    return false;
  }
  const bool check_rf = CanCheckRf(jc, probe_cols);
  BuildIdEmitter id_emitter;
  if (emit_build_row_ids_ && !jc.spilled && jc.BuildRowCount() < UINT32_MAX) {
    id_emitter.out = &serial_surrogate_ids_;
    id_emitter.raw_ids = true;
    id_emitter.null_pad_id = static_cast<uint32_t>(jc.BuildRowCount());
    id_emitter.has_null_pad = KeepProbeUnmatched(spec);
  } else if (emit_surrogate_ids_ && !jc.spilled &&
             jc.surrogate_dim != nullptr) {
    id_emitter.sdim = jc.surrogate_dim.get();
    id_emitter.out = &serial_surrogate_ids_;
  }
  while (out_b.Size() < row_cap) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    if (drain_unmatched_build_) {
      capture_snap();
      if (jc.build_rows.empty() && jc.build_tile.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildTile(
            ctx, spec, *jc.build_tile, jc.build_matched, &unmatched_build_idx_,
            &out_b, row_cap, id_emitter));
        if (unmatched_build_idx_ >= jc.build_tile->Size()) {
          break;
        }
      } else if (jc.build_rows.empty() && jc.build_tuples.has_value()) {
        RETURN_IF_FAIL(DrainUnmatchedBuildTuples(
            ctx, spec, *jc.build_tuples, jc.build_tuple_ptrs, jc.build_matched,
            &unmatched_build_idx_, &out_b, row_cap, id_emitter));
        if (unmatched_build_idx_ >= jc.build_tuple_ptrs.size()) {
          break;
        }
      } else {
        RETURN_IF_FAIL(DrainUnmatchedBuildRows(
            ctx, spec, jc.build_rows, jc.build_positions, jc.build_matched,
            &unmatched_build_idx_, &out_b, row_cap, id_emitter));
        if (unmatched_build_idx_ >= jc.build_rows.size()) {
          break;
        }
      }
      continue;
    }
    const bool use_reduced =
        jc.semi_intake_completed && jc.reduced_probe_store != nullptr;
    if (out_b.Empty() && !drain_unmatched_build_ &&
        !active_probe_state_.active && !probe_eof_ &&
        active_probe_row_ >= active_probe_tile_.Size() && !use_reduced &&
        probe_source_ != nullptr && CanDirectArenaProbe(jc)) {
      bool fallback_to_buffered = false;
      for (size_t iter = 0; !probe_eof_ && out_b.Empty(); ++iter) {
        if (iter > 0) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
        }
        const TileArena::Watermark pull_mark = arena.Mark();
        TileView direct_tile;
        ASSIGN_OR_RETURN(
            bool, has,
            probe_source_->NextTile(ctx, arena, &direct_tile, row_cap));
        if (!has) {
          probe_eof_ = true;
          probe_source_->MarkObservedComplete();
          for (const auto& op : probe_ops_) {
            if (op) op->MarkObservedComplete();
          }
          arena.Rewind(pull_mark);
          break;
        }
        probe_source_->RecordObservedRows(direct_tile.Size());
        if (!probe_ops_.empty()) {
          TileView next;
          auto remaining = std::span(probe_ops_);
          RETURN_IF_FAIL(ApplyOperatorChainTile(
              ctx, remaining, arena, &direct_tile, &next, &probe_eof_,
              /*materialize_selection=*/true, &probe_ops_kernel_));
        }
        if (direct_tile.Empty()) {
          direct_tile.Reset();
          arena.Rewind(pull_mark);
          continue;
        }
        RETURN_IF_FAIL(CheckSafeKeyGuardsOnProbeTile(ctx, jc, direct_tile));
        capture_snap();
        size_t direct_row = 0;
        size_t direct_chain = kNil;
        bool probed_i64 = false;
        if (direct_tile.Size() <= row_cap) {
          auto probed_or = TryProbeInt64Batch(
              jc, direct_tile, probe_cols, row_cap, check_rf, &direct_row,
              &direct_chain, &probe_match_indices_, &build_match_indices_,
              &out_b, jc.probe_stats,
              KeepBuildUnmatched(spec) ? &jc.build_matched : nullptr,
              std::span<const size_t>(join_ctx_->output_layout.slots), weights,
              id_emitter, /*probe_in_out_arena=*/true, ctx);
          if (!probed_or.HasValue()) {
            // Preserve the already-pulled tile out of caller `arena` before
            // `~JoinOutTile` rewinds `arena` on error rollback.
            if (SaveTileSuffixToArena(direct_tile, 0, active_probe_arena_,
                                      &active_probe_tile_) ==
                Status::kSuccess) {
              snap.active_probe_row = 0;
              snap.batch_chain_cursor = kNil;
              snap.tuple_probe_hashes_valid = false;
            }
            return probed_or.GetStatus();
          }
          probed_i64 = probed_or.Value();
        }
        if (!probed_i64 || direct_row < direct_tile.Size()) {
          RETURN_IF_FAIL(SaveTileSuffixToArena(direct_tile, direct_row,
                                               active_probe_arena_,
                                               &active_probe_tile_));
          active_probe_row_ = 0;
          batch_chain_cursor_ = direct_chain;
          tuple_probe_hashes_valid_ = false;
          if (dict_remap_cache_ != nullptr) {
            dict_remap_cache_->tile_active = false;
          }
          direct_tile.Reset();
          if (out_b.Empty()) {
            arena.Rewind(pull_mark);
            snap.valid = false;
          } else {
            snap.active_probe_row = 0;
            snap.batch_chain_cursor = direct_chain;
            snap.tuple_probe_hashes_valid = false;
          }
          fallback_to_buffered = true;
          break;
        }
        if (out_b.Empty()) {
          direct_tile.Reset();
          arena.Rewind(pull_mark);
          snap.valid = false;
          continue;
        }
      }
      if (!fallback_to_buffered && !out_b.Empty() &&
          (!join_ctx_->output_layout.slots.empty() || out_b.Size() >= row_cap ||
           out_b.Size() >= row_cap / 2)) {
        break;
      }
    }
    for (size_t iter = 0; !active_probe_state_.active; ++iter) {
      if (iter > 0) {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
      }
      if (active_probe_row_ >= active_probe_tile_.Size() && !out_b.Empty()) {
        break;
      }
      if (out_b.Empty()) snap.valid = false;
      RETURN_IF_FAIL(refill_probe_tile(true));
      if (probe_eof_ && active_probe_row_ >= active_probe_tile_.Size()) {
        ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                      /*release=*/true);
        if (KeepBuildUnmatched(spec)) {
          drain_unmatched_build_ = true;
          unmatched_build_idx_ = 0;
        }
        break;
      }
      capture_snap();
      ASSIGN_OR_RETURN(
          bool, emitted_empty,
          TryEmitEmptyBuildProbeBatch(jc, active_probe_tile_, row_cap,
                                      &active_probe_row_, &probe_match_indices_,
                                      &out_b, jc.probe_stats, id_emitter, ctx));
      if (emitted_empty) {
        if (out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      ASSIGN_OR_RETURN(
          bool, probed_i64,
          TryProbeInt64Batch(
              jc, active_probe_tile_, probe_cols, row_cap, check_rf,
              &active_probe_row_, &batch_chain_cursor_, &probe_match_indices_,
              &build_match_indices_, &out_b, jc.probe_stats,
              KeepBuildUnmatched(spec) ? &jc.build_matched : nullptr,
              out_b.Empty()
                  ? std::span<const size_t>(join_ctx_->output_layout.slots)
                  : std::span<const size_t>{},
              weights, id_emitter, /*probe_in_out_arena=*/false, ctx));
      if (probed_i64) {
        if ((!join_ctx_->output_layout.slots.empty() && !out_b.Empty()) ||
            out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      ASSIGN_OR_RETURN(
          bool, probed_dict,
          TryProbeDictCodeBatch(
              jc, active_probe_tile_, probe_cols, row_cap, &active_probe_row_,
              &batch_chain_cursor_, &probe_match_indices_,
              &build_match_indices_, &tuple_probe_bptrs_, &out_b,
              jc.probe_stats,
              KeepBuildUnmatched(spec) ? &jc.build_matched : nullptr,
              !join_ctx_->output_layout.slots.empty() && out_b.Empty()
                  ? &join_ctx_->output_layout
                  : nullptr,
              weights, id_emitter, &dict_remap_cache_));
      if (probed_dict) {
        if ((!join_ctx_->output_layout.slots.empty() && !out_b.Empty()) ||
            out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      if (CanProbeTupleBatch(jc, active_probe_tile_)) {
        RETURN_IF_FAIL(ProbeTupleBatch(
            ctx, jc, active_probe_tile_, row_cap, &active_probe_row_,
            &batch_chain_cursor_, &probe_match_indices_, &tuple_probe_bptrs_,
            &out_b, jc.probe_stats,
            KeepBuildUnmatched(spec) ? &jc.build_matched : nullptr,
            !join_ctx_->output_layout.slots.empty() && out_b.Empty()
                ? &join_ctx_->output_layout
                : nullptr,
            weights, id_emitter.Active() ? &build_match_indices_ : nullptr,
            id_emitter, &tuple_probe_hashes_, &tuple_probe_has_null_,
            &tuple_probe_hashes_valid_, tuple_slice_jit_));
        if (((jc.tuple_residual || !join_ctx_->output_layout.slots.empty()) &&
             !out_b.Empty()) ||
            out_b.Size() >= row_cap) {
          break;
        }
        continue;
      }
      if (!jc.spilled && jc.build_rows.empty() && jc.build_tuples.has_value() &&
          !jc.build_tuples->Empty()) {
        RETURN_IF_FAIL(EnsureRowIndexFromTuplesSerial(
            ctx, jc, active_probe_tile_, active_probe_row_, &key_scratch_));
      }
      bool skipped = false;
      RETURN_IF_FAIL(PrepareProbeTileRow(
          ctx, jc, probe_cols, active_probe_tile_, &active_probe_row_, check_rf,
          true, true, &active_probe_state_, &key_scratch_, jc.probe_stats,
          &skipped));
      if (skipped) {
        continue;
      }
    }
    if (drain_unmatched_build_) {
      if (!out_b.Empty() && !join_ctx_->output_layout.slots.empty()) {
        break;
      }
      continue;
    }
    if (!active_probe_state_.active) {
      break;
    }
    capture_snap();
    const size_t before_out = out_b.Size();
    RETURN_IF_FAIL(StepContextProbe(jc, true, active_probe_state_, &out_b,
                                    row_cap, id_emitter));
    jc.probe_stats.join_matches += (out_b.Size() - before_out);
  }
  if (out_b.Empty()) {
    rollback_snap.Release();
    out_b.Discard();
    if (!emit_build_row_ids_) {
      jc.ReleaseResidentMemory();
      consumer_guard_.reset();
    } else {
      if (consumer_guard_.has_value() &&
          (jc.resident_grant_cache != nullptr || jc.surrogate_dim != nullptr) &&
          !jc.resident_guard.has_value()) {
        jc.resident_guard = std::exchange(consumer_guard_, std::nullopt);
      }
      consumer_guard_.reset();
    }
    ResetWireTile(ctx, active_probe_arena_, active_probe_tile_,
                  /*release=*/true);
    return false;
  }
  ASSIGN_OR_RETURN(bool, got, out_b.Finish(out));
  rollback_snap.Release();
  return got;
}

void OocAdaptiveHashProbeSource::RenderTree(std::ostream& out, int indent,
                                            bool is_dump) const {
  if (dhj_chain_ != nullptr) {
    if (is_dump) {
      dhj_chain_->DumpExplain(out, indent);
    } else {
      dhj_chain_->Explain(out, indent);
    }
    return;
  }
  const OocHashJoinSpec& spec = join_ctx_->spec;
  if (!join_ctx_->output_layout.slots.empty())
    out << std::string(static_cast<size_t>(std::max(0, indent)), ' ')
        << "JoinOutput columns=" << join_ctx_->output_layout.slots.size() << "/"
        << spec.left_schema.ColumnCount() + spec.right_schema.ColumnCount()
        << "\n";
  // Fold worker-local counters only when explaining the completed stage.
  // A second rendering must not accumulate the same batches again.
  auto stats = join_ctx_->probe_stats;
  for (const auto& worker : parallel_workers_) {
    stats.actual_probe_rows += worker->stats.actual_probe_rows;
    stats.jit_probe_batches += worker->stats.jit_probe_batches;
    stats.ht_probe_llvm_rows += worker->stats.ht_probe_llvm_rows;
    stats.ht_probe_cpp_fallback_rows +=
        worker->stats.ht_probe_cpp_fallback_rows;
    if (worker->stats.star_chain_fused_steps > stats.star_chain_fused_steps) {
      stats.star_chain_fused_steps = worker->stats.star_chain_fused_steps;
    }
    stats.dict_code_probe_batches += worker->stats.dict_code_probe_batches;
    stats.dict_code_direct_batches += worker->stats.dict_code_direct_batches;
    stats.join_matches += worker->stats.join_matches;
    stats.dynamic_filter_probe_rows += worker->stats.dynamic_filter_probe_rows;
    stats.dynamic_filter_rejected += worker->stats.dynamic_filter_rejected;
    stats.dynamic_filter_null_rejected +=
        worker->stats.dynamic_filter_null_rejected;
  }
  RenderHashJoinNode(out, indent, is_dump, *join_ctx_, stats,
                     /*full_details=*/true);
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

bool OocAdaptiveHashProbeSource::TryBuildStarProbeChain(PipelineContext* ctx,
                                                        bool parallel) {
  (void)ctx;
  star_chain_.reset();
  const size_t min_steps = allow_single_step_star_ ? 1U : 2U;
  if (!probe_ops_.empty() && min_steps >= 2U) return false;

  auto has_valid_build_tile = [](const OocHashJoinContext& jc) noexcept {
    return jc.build_tile.has_value() && !jc.build_tile->Empty() &&
           !jc.build_tile->HasSelection();
  };

  auto is_step_eligible = [&](OocAdaptiveHashProbeSource* node,
                              bool is_root) -> bool {
    if (node == nullptr || !node->Published() || !node->join_ctx_) return false;
    auto& jc = *node->join_ctx_;
    const auto& spec = jc.spec;
    if (jc.spilled || spec.preserve_probe_order ||
        IsEmptyBuildShortCircuit(jc) || IsNullAntiEmpty(jc)) {
      return false;
    }
    if (!is_root && (node->HasIdEmission() || node->opened_ ||
                     node->probe_stream_opened_)) {
      return false;
    }
    if (jc.key_mode != KeyMode::kInt64 ||
        (jc.int_key_type != ValueType::kInt64 &&
         jc.int_key_type != ValueType::kDate &&
         jc.int_key_type != ValueType::kTime)) {
      return false;
    }
    const auto& pcols = ProbeCols(spec);
    const auto& bcols = BuildCols(spec);
    if (pcols.size() != 1 || bcols.size() != 1) return false;
    if (spec.residual_predicate || jc.any_null_safe ||
        !spec.safe_key_guards.empty() || !jc.match_counts.empty() ||
        jc.semi_intake_completed) {
      return false;
    }
    const bool is_inner = (spec.kind == JoinKind::kInner);
    const bool is_semi = (spec.kind == JoinKind::kSemi && !spec.build_left);
    const bool is_anti = (spec.kind == JoinKind::kAnti && !spec.build_left);
    if (!is_inner && !is_semi && !is_anti) return false;
    if (KeepBuildUnmatched(spec) || KeepProbeUnmatched(spec)) return false;
    // Semi/anti and projected-out inner steps never read build payload columns;
    // `build_tile` is required below only when `step.need_build_rows` is true.
    if (jc.BuildRowCount() == 0) {
      return false;
    }
    const auto& idx = jc.hash_index;
    if (is_inner && !idx.HasUniqueKeys()) return false;
    const auto direct = idx.ViewDirectInt64();
    const auto singleton = idx.ViewSingletonInt64();
    const auto slots = idx.ViewInt64Slots();
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kBitset) {
      if (!is_semi && !is_anti) return false;
    } else if (direct.mode != PipelineJoinHashIndex::DirectMode::kArray &&
               !singleton.has_value() &&
               !(slots.slots != nullptr && slots.ctrl == nullptr)) {
      return false;
    }
    const Schema& pschema =
        spec.build_left ? spec.right_schema : spec.left_schema;
    const Schema& bschema =
        spec.build_left ? spec.left_schema : spec.right_schema;
    if (pcols[0] >= pschema.ColumnCount() ||
        bcols[0] >= bschema.ColumnCount() ||
        (jc.build_tile.has_value() &&
         bcols[0] >= jc.build_tile->ColumnCount())) {
      return false;
    }
    const Column& pcol_meta = pschema.GetColumn(pcols[0]);
    const Column& bcol_meta = bschema.GetColumn(bcols[0]);
    if (pcol_meta.Type() != jc.int_key_type ||
        bcol_meta.Type() != jc.int_key_type ||
        pcol_meta.IsUnsigned() != bcol_meta.IsUnsigned() ||
        pcol_meta.IsBool() != bcol_meta.IsBool()) {
      return false;
    }
    return true;
  };

  if (!is_step_eligible(this, /*is_root=*/true)) return false;
  std::vector<OocAdaptiveHashProbeSource*> rev_nodes;
  rev_nodes.push_back(this);
  OocAdaptiveHashProbeSource* cur = this;
  while (cur->probe_ops_.empty() && cur->probe_source_ != nullptr) {
    auto* next =
        dynamic_cast<OocAdaptiveHashProbeSource*>(cur->probe_source_.get());
    if (next == nullptr || !is_step_eligible(next, /*is_root=*/false)) break;
    rev_nodes.push_back(next);
    cur = next;
  }
  if (rev_nodes.size() < min_steps) return false;
  if (rev_nodes.size() == 1U && join_ctx_->spec.repeat.has_value()) {
    return false;
  }

  // Innermost first -> outermost last.
  std::vector<OocAdaptiveHashProbeSource*> nodes(rev_nodes.rbegin(),
                                                 rev_nodes.rend());
  // Try longest valid suffix `[start..K-1]` whose snowflake dim keys are flat.
  for (size_t start = 0; nodes.size() - start >= min_steps; ++start) {
    auto chain = std::make_unique<StarProbeChain>();
    OocAdaptiveHashProbeSource* inner = nodes[start];
    if (inner->probe_source_ == nullptr || inner->probe_stream_opened_) {
      continue;
    }
    if (parallel) {
      if (!inner->probe_source_->SupportsParallelPull()) continue;
      if (!std::ranges::all_of(inner->probe_ops_, [](const auto& op) {
            return op != nullptr && op->IsParallelSafe();
          })) {
        continue;
      }
    }
    chain->leaf_source = inner->probe_source_;
    chain->leaf_ops = inner->probe_ops_;
    const auto& inner_spec = inner->join_ctx_->spec;
    const Schema& leaf_schema = inner_spec.build_left ? inner_spec.right_schema
                                                      : inner_spec.left_schema;
    const size_t leaf_width = leaf_schema.ColumnCount();
    std::vector<StarProbeChain::ColOrigin> cur_cols(leaf_width);
    for (size_t c = 0; c < leaf_width; ++c) {
      cur_cols[c] = StarProbeChain::ColOrigin{
          .from_leaf = true, .dim_idx = 0, .col_idx = c};
    }
    bool pos_from_leaf = true;
    size_t pos_dim_idx = 0;
    bool ok = true;
    const size_t k_count = nodes.size() - start;
    chain->steps.reserve(k_count);
    for (size_t k = 0; k < k_count; ++k) {
      OocAdaptiveHashProbeSource* node = nodes[start + k];
      auto& jc = *node->join_ctx_;
      const auto& spec = jc.spec;
      const slot_t pcol = ProbeCols(spec)[0];
      if (pcol >= cur_cols.size()) {
        ok = false;
        break;
      }
      const StarProbeChain::ColOrigin key_orig = cur_cols[pcol];
      if (!key_orig.from_leaf) {
        const auto& prev_jc = *chain->steps[key_orig.dim_idx].jc;
        if (!has_valid_build_tile(prev_jc) ||
            key_orig.col_idx >= prev_jc.build_tile->ColumnCount()) {
          ok = false;
          break;
        }
        const TileColumnView& kcv = prev_jc.build_tile->Col(key_orig.col_idx);
        if (kcv.encoding != TileEncoding::kFlat ||
            kcv.phys_type.kind != PhysTypeKind::kI64 || kcv.data == nullptr) {
          ok = false;
          break;
        }
        chain->steps[key_orig.dim_idx].need_build_rows = true;
      } else {
        chain->required_leaf_cols =
            std::max(chain->required_leaf_cols, key_orig.col_idx + 1);
      }
      StarProbeChain::Step step;
      step.node = node;
      step.jc = &jc;
      step.key_origin = key_orig;
      step.is_semi = (spec.kind == JoinKind::kSemi);
      step.is_anti = (spec.kind == JoinKind::kAnti);
      const Schema& step_pschema =
          spec.build_left ? spec.right_schema : spec.left_schema;
      if (!step.is_anti && CanCheckRf(jc, ProbeCols(spec)) &&
          !jc.runtime_filter->empty() &&
          !step_pschema.GetColumn(pcol).IsUnsigned()) {
        step.runtime_filter = jc.runtime_filter.get();
      }
      const auto& idx = jc.hash_index;
      const auto direct = idx.ViewDirectInt64();
      const auto singleton = idx.ViewSingletonInt64();
      const auto slots = idx.ViewInt64Slots();
      if (direct.mode == PipelineJoinHashIndex::DirectMode::kBitset) {
        step.layout = StageProgram::HtLayout::kBitset;
        step.table_ptr = direct.bits;
        step.param0 = static_cast<uint64_t>(direct.min_key);
        step.param1 = direct.span_minus_1;
      } else if (direct.mode == PipelineJoinHashIndex::DirectMode::kArray) {
        step.layout = StageProgram::HtLayout::kDirectArray;
        step.table_ptr = direct.heads;
        step.param0 = static_cast<uint64_t>(direct.min_key);
        step.param1 = direct.span_minus_1;
      } else if (singleton.has_value()) {
        step.layout = StageProgram::HtLayout::kSingleton;
        step.table_ptr = nullptr;
        step.param0 = static_cast<uint64_t>(singleton->key);
        step.param1 = static_cast<uint64_t>(idx.RowIndex(singleton->entry));
      } else {
        step.layout = StageProgram::HtLayout::kFlatAoS16;
        step.table_ptr = slots.slots;
        step.param0 = slots.mask;
        step.entries_ptr = idx.EntriesData();
      }
      chain->steps.push_back(step);

      if (!step.is_semi && !step.is_anti) {
        const size_t bw = jc.build_tile.has_value()
                              ? jc.build_tile->ColumnCount()
                              : BuildSchema(spec).ColumnCount();
        std::vector<StarProbeChain::ColOrigin> next_cols;
        next_cols.reserve(cur_cols.size() + bw);
        auto append_build = [&]() {
          for (size_t b = 0; b < bw; ++b) {
            next_cols.push_back(StarProbeChain::ColOrigin{
                .from_leaf = false, .dim_idx = k, .col_idx = b});
          }
        };
        if (spec.build_left) {
          append_build();
          next_cols.insert(next_cols.end(), cur_cols.begin(), cur_cols.end());
          pos_from_leaf = false;
          pos_dim_idx = k;
        } else {
          next_cols.insert(next_cols.end(), cur_cols.begin(), cur_cols.end());
          append_build();
        }
        if (!jc.output_layout.slots.empty()) {
          std::vector<StarProbeChain::ColOrigin> proj;
          proj.reserve(jc.output_layout.slots.size());
          for (const size_t slot : jc.output_layout.slots) {
            if (slot >= next_cols.size()) {
              ok = false;
              break;
            }
            proj.push_back(next_cols[slot]);
          }
          if (!ok) break;
          next_cols = std::move(proj);
        }
        cur_cols = std::move(next_cols);
      }
    }
    if (!ok) continue;

    chain->out_cols = std::move(cur_cols);
    chain->pos_from_leaf = pos_from_leaf;
    chain->pos_dim_idx = pos_dim_idx;
    for (const auto& oc : chain->out_cols) {
      if (oc.from_leaf) {
        chain->need_leaf_phys = true;
        chain->required_leaf_cols =
            std::max(chain->required_leaf_cols, oc.col_idx + 1);
      } else {
        chain->steps[oc.dim_idx].need_build_rows = true;
      }
    }
    if (!chain->pos_from_leaf) {
      const auto& pjc = *chain->steps[chain->pos_dim_idx].jc;
      if (has_valid_build_tile(pjc)) {
        if (pjc.build_tile->HasPositions()) {
          chain->steps[chain->pos_dim_idx].need_build_rows = true;
        }
      } else if ((pjc.build_tile.has_value() &&
                  pjc.build_tile->HasPositions()) ||
                 !pjc.build_positions.empty()) {
        ok = false;
      }
    }
    if (HasIdEmission() && !chain->steps.back().is_semi &&
        !chain->steps.back().is_anti) {
      chain->steps.back().need_build_rows = true;
    }
    for (const auto& step : chain->steps) {
      if (step.need_build_rows && !has_valid_build_tile(*step.jc)) {
        ok = false;
        break;
      }
    }
    if (!ok) continue;
    star_chain_ = std::move(chain);
    return true;
  }
  return false;
}

StatusOr<bool> OocAdaptiveHashProbeSource::TryPullStarProbeForConsumer(
    PipelineContext* ctx, std::optional<size_t> worker, TileArena& arena,
    TileView* out, size_t max_rows, const StarLeafConsumer& consumer,
    bool* consumed_out, size_t* matched_rows_out) {
  *consumed_out = false;
  *matched_rows_out = 0;
  if (!Published()) {
    ClearSurrogateIds(worker);
    return Status::kInvalidArgument;
  }
  if (star_chain_ == nullptr || !opened_) {
    return PullTile(ctx, worker, arena, out, max_rows, nullptr);
  }
  if (worker.has_value() && *worker >= parallel_workers_.size()) {
    return StatusError(Sc::kInvalidArgument,
                       "hash probe worker_id out of range");
  }
  ClearSurrogateIds(worker);
  auto result = PullStarProbeTile(ctx, worker, arena, out, max_rows, &consumer,
                                  consumed_out, matched_rows_out);
  if (*consumed_out || !result.HasValue() || !result.Value() || out->Empty()) {
    ClearSurrogateIds(worker);
  }
  return *consumed_out ? std::move(result)
                       : FinishOutput(std::move(result), out);
}

StatusOr<bool> OocAdaptiveHashProbeSource::PullStarProbeTile(
    PipelineContext* ctx, std::optional<size_t> worker, TileArena& arena,
    TileView* out, size_t max_rows, const StarLeafConsumer* consumer,
    bool* consumed_out, size_t* matched_rows_out) {
  out->Reset();
  if (max_rows == 0) return false;
  auto& chain = *star_chain_;
  const size_t K = chain.steps.size();
  const bool parallel = worker.has_value();
  ParallelProbeWorkerState* pw =
      parallel ? parallel_workers_[*worker].get() : nullptr;

  TileArena& leaf_arena =
      parallel ? pw->active_probe_arena : active_probe_arena_;
  TileView& leaf_tile = parallel ? pw->active_probe_tile : active_probe_tile_;
  size_t& leaf_row = parallel ? pw->active_probe_row : active_probe_row_;
  bool& leaf_eof = parallel ? pw->probe_eof : probe_eof_;
  auto& leaf_ops = parallel ? pw->probe_ops : chain.leaf_ops;
  auto& leaf_kernel = parallel ? pw->probe_ops_kernel : probe_ops_kernel_;
  std::vector<uint32_t>& id_out =
      parallel ? pw->surrogate_ids : serial_surrogate_ids_;
  id_out.clear();

  auto& root_jc = *join_ctx_;
  BuildIdEmitter id_emitter;
  if (!chain.steps.back().is_semi && !chain.steps.back().is_anti) {
    if (emit_build_row_ids_ && root_jc.BuildRowCount() < UINT32_MAX) {
      id_emitter.out = &id_out;
      id_emitter.raw_ids = true;
      id_emitter.null_pad_id = static_cast<uint32_t>(root_jc.BuildRowCount());
      id_emitter.has_null_pad = false;
    } else if (emit_surrogate_ids_ && root_jc.surrogate_dim != nullptr) {
      id_emitter.sdim = root_jc.surrogate_dim.get();
      id_emitter.out = &id_out;
    }
  }

  constexpr size_t kStarChunk = kDefaultVectorSize;
  const size_t row_cap = std::min(max_rows, kStarChunk);
  std::array<std::optional<JitHtProbeStage>, 4> star_jits;
  std::array<bool, 4> star_jit_queried{};
  auto get_star_jit = [&](StageProgram::HtLayout layout)
      -> const std::optional<JitHtProbeStage>& {
    static const std::optional<JitHtProbeStage> kNone;
    const auto idx = static_cast<size_t>(layout);
    if (idx >= star_jits.size()) return kNone;
    if (!star_jit_queried[idx]) {
      star_jit_queried[idx] = true;
      if (const auto k = JitHtProbeStage::StarStepKernel(layout)) {
        star_jits[idx] = JitHtProbeStage::Acquire(*k);
      }
    }
    return star_jits[idx];
  };

  std::array<uint16_t, kStarChunk> active_fact;
  std::array<uint16_t, kStarChunk> surv_pos;
  std::array<uint16_t, kStarChunk> rf_keep;
  std::array<uint32_t, kStarChunk> slice_map;
  std::array<uint32_t, kStarChunk> leaf_phys;
  std::array<uint32_t, kStarChunk> leaf_log;
  std::array<int64_t, kStarChunk> dec_keys;
  std::array<int64_t, kStarChunk> rf_keys;
  std::array<uint64_t, (kStarChunk + 63) / 64> dec_nulls;
  std::vector<std::array<uint32_t, kStarChunk>> dim_rows(K);

  auto record_step_stats =
      [&](size_t k, size_t in_n, size_t out_n, bool used_llvm,
          uint64_t null_rej, uint64_t non_null_rej, uint64_t df_probe = 0,
          std::optional<size_t> probe_n_opt = std::nullopt) {
        const size_t probe_n = probe_n_opt.value_or(in_n);
        OocHashProbeStats& st =
            parallel ? (k + 1 == K ? pw->stats : pw->star_step_stats[k])
                     : chain.steps[k].jc->probe_stats;
        st.actual_probe_rows += in_n;
        st.join_matches += out_n;
        st.dynamic_filter_probe_rows += df_probe;
        st.dynamic_filter_null_rejected += null_rej;
        st.dynamic_filter_rejected += non_null_rej;
        if (used_llvm) st.ht_probe_llvm_rows += probe_n;
        if (chain.steps[k].layout == StageProgram::HtLayout::kFlatAoS16 &&
            probe_n > 0) {
          st.jit_probe_batches += (probe_n + 63U) / 64U;
        }
        if (K >= 2U) st.star_chain_fused_steps = K;
      };

  for (size_t iter = 0;; ++iter) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    TileView direct_tile;
    const TileArena::Watermark pull_mark = arena.Mark();
    bool direct_in_out_arena = false;
    while (leaf_row >= leaf_tile.Size() && !leaf_eof) {
      ResetWireTile(ctx, leaf_arena, leaf_tile);
      direct_tile.Reset();
      arena.Rewind(pull_mark);
      ASSIGN_OR_RETURN(
          bool, has,
          parallel
              ? chain.leaf_source->NextTileParallel(ctx, *worker, arena,
                                                    &direct_tile, row_cap)
              : chain.leaf_source->NextTile(ctx, arena, &direct_tile, row_cap));
      if (!has) {
        leaf_eof = true;
        arena.Rewind(pull_mark);
        ResetWireTile(ctx, leaf_arena, leaf_tile, /*release=*/true);
        break;
      }
      chain.leaf_source->RecordObservedRows(direct_tile.Size());
      if (!leaf_ops.empty()) {
        TileView scratch;
        auto ops_span = std::span(leaf_ops);
        // Keep trailing FilterOp selection uncompacted: ProbeStarStep resolves
        // `SelectionData()` directly inside the L1 u16[] ROF loop.
        RETURN_IF_FAIL(ApplyOperatorChainTile(
            ctx, ops_span, arena, &direct_tile, &scratch, &leaf_eof,
            /*materialize_selection=*/false, &leaf_kernel));
        if (leaf_eof && parallel) {
          parallel_probe_early_stop_.store(true, std::memory_order_release);
        }
      }
      if (direct_tile.Empty()) {
        direct_tile.Reset();
        arena.Rewind(pull_mark);
        continue;
      }
      if (direct_tile.Size() <= row_cap) {
        direct_in_out_arena = true;
        break;
      }
      RETURN_IF_FAIL(
          SaveTileSuffixToArena(direct_tile, 0, leaf_arena, &leaf_tile));
      direct_tile.Reset();
      arena.Rewind(pull_mark);
      leaf_row = 0;
    }
    if (!direct_in_out_arena && leaf_eof && leaf_row >= leaf_tile.Size()) {
      if (parallel) {
        if (!pw->probe_finished_signaled) {
          pw->probe_finished_signaled = true;
          {
            std::lock_guard lock(chain.stats_mu);
            for (size_t k = 0; k + 1 < K; ++k) {
              auto& dst = chain.steps[k].jc->probe_stats;
              const auto& src = pw->star_step_stats[k];
              dst.actual_probe_rows += src.actual_probe_rows;
              dst.join_matches += src.join_matches;
              dst.dynamic_filter_probe_rows += src.dynamic_filter_probe_rows;
              dst.dynamic_filter_null_rejected +=
                  src.dynamic_filter_null_rejected;
              dst.dynamic_filter_rejected += src.dynamic_filter_rejected;
              dst.ht_probe_llvm_rows += src.ht_probe_llvm_rows;
              dst.jit_probe_batches += src.jit_probe_batches;
              if (K >= 2U) dst.star_chain_fused_steps = K;
            }
          }
          const bool last = parallel_remaining_probe_workers_.fetch_sub(
                                1, std::memory_order_acq_rel) == 1;
          if (last &&
              !parallel_probe_early_stop_.load(std::memory_order_acquire)) {
            chain.leaf_source->MarkObservedComplete();
            for (const auto& op : chain.leaf_ops) {
              if (op) op->MarkObservedComplete();
            }
          }
        }
      } else {
        chain.leaf_source->MarkObservedComplete();
        for (const auto& op : chain.leaf_ops) {
          if (op) op->MarkObservedComplete();
        }
      }
      return false;
    }

    const TileView& cur_leaf = direct_in_out_arena ? direct_tile : leaf_tile;
    if (cur_leaf.ColumnCount() < chain.required_leaf_cols) {
      if (direct_in_out_arena) arena.Rewind(pull_mark);
      return StatusError(Sc::kCorrupt, "star probe leaf column count mismatch");
    }
    const size_t base = direct_in_out_arena ? 0U : leaf_row;
    const size_t slice_n =
        direct_in_out_arena
            ? cur_leaf.Size()
            : std::min({row_cap, cur_leaf.Size() - base, kStarChunk});
    if (!direct_in_out_arena) leaf_row += slice_n;

    const uint32_t* lsel = cur_leaf.SelectionData();
    const uint32_t* leaf_row_map = lsel;
    if (base > 0) {
      for (size_t i = 0; i < slice_n; ++i) {
        slice_map[i] =
            lsel != nullptr ? lsel[base + i] : static_cast<uint32_t>(base + i);
      }
      leaf_row_map = slice_map.data();
    }

    if (consumer != nullptr && K <= JitInt64Kernels::kMaxFusedStarSteps &&
        slice_n > 0 && slice_n <= kDefaultVectorSize) {
      std::array<OocGroupAggSink::StarProbeLeafView::StepView,
                 JitInt64Kernels::kMaxFusedStarSteps>
          step_views{};
      bool any_reject_all = false;
      for (size_t k = 0; k < K; ++k) {
        const auto& st = chain.steps[k];
        if (st.runtime_filter != nullptr && st.runtime_filter->RejectsAll()) {
          any_reject_all = true;
        }
        const TileView* step_bt =
            (st.jc->build_tile.has_value() && !st.jc->build_tile->Empty() &&
             !st.jc->build_tile->HasSelection())
                ? &*st.jc->build_tile
                : nullptr;
        step_views[k] = {
            .layout = st.layout,
            .key_from_leaf = st.key_origin.from_leaf,
            .key_dim_idx = st.key_origin.dim_idx,
            .key_col_idx = st.key_origin.col_idx,
            .table_ptr = st.table_ptr,
            .param0 = st.param0,
            .param1 = st.param1,
            .entries_ptr = st.entries_ptr,
            .build_tile = step_bt,
            .is_semi = st.is_semi,
            .is_anti = st.is_anti,
        };
      }
      if (!any_reject_all) {
        const OocGroupAggSink::StarProbeLeafView view{
            .steps =
                std::span<const OocGroupAggSink::StarProbeLeafView::StepView>(
                    step_views.data(), K),
            .out_cols = chain.out_cols,
            .leaf = &cur_leaf,
            .leaf_row_map = leaf_row_map,
            .slice_n = slice_n,
        };
        std::array<uint64_t, JitInt64Kernels::kMaxFusedStarSteps> step_hits{};
        std::array<uint64_t, JitInt64Kernels::kMaxFusedStarSteps> step_nrej{};
        ASSIGN_OR_RETURN(std::optional<size_t>, total_matched,
                         (*consumer)(view, std::span(step_hits.data(), K),
                                     std::span(step_nrej.data(), K)));
        if (total_matched.has_value()) {
          for (size_t k = 0; k < K; ++k) {
            const auto& st = chain.steps[k];
            const size_t in_n =
                (k == 0) ? slice_n : static_cast<size_t>(step_hits[k - 1U]);
            const size_t out_n = static_cast<size_t>(step_hits[k]);
            const bool count_small =
                !st.is_anti && ShouldCountSmallBuildRf(*st.jc);
            const uint64_t nr = count_small ? step_nrej[k] : 0ULL;
            const uint64_t tot_rej =
                in_n >= out_n ? static_cast<uint64_t>(in_n - out_n) : 0ULL;
            const uint64_t nnr =
                (count_small && tot_rej > nr) ? (tot_rej - nr) : 0ULL;
            if (ctx != nullptr &&
                st.layout == StageProgram::HtLayout::kSingleton && in_n > 0U) {
              ctx->r13_singleton_batches.fetch_add(1,
                                                   std::memory_order_relaxed);
            }
            record_step_stats(k, in_n, out_n, /*used_llvm=*/true, nr, nnr);
          }
          if (direct_in_out_arena) {
            direct_tile.Reset();
            arena.Rewind(pull_mark);
          }
          out->Reset();
          if (consumed_out != nullptr) *consumed_out = true;
          if (matched_rows_out != nullptr) *matched_rows_out = *total_matched;
          return true;
        }
      }
    }

    size_t active_n = slice_n;
    for (size_t k = 0; k < K && active_n > 0; ++k) {
      const auto& step = chain.steps[k];
      const int64_t* keys_ptr = nullptr;
      const uint64_t* nulls_ptr = nullptr;
      const uint32_t* row_map_ptr = nullptr;
      const uint16_t* active_in_ptr = nullptr;
      bool all_null = false;

      if (step.key_origin.from_leaf) {
        const TileColumnView& kcol = cur_leaf.Col(step.key_origin.col_idx);
        if (IsTileColAllNull(kcol)) {
          all_null = true;
        } else if (kcol.encoding == TileEncoding::kFlat &&
                   kcol.phys_type.kind == PhysTypeKind::kI64 &&
                   kcol.data != nullptr) {
          keys_ptr = kcol.As<int64_t>();
          nulls_ptr = kcol.HasNulls() ? kcol.null_bm : nullptr;
          row_map_ptr = leaf_row_map;
          active_in_ptr = (k == 0) ? nullptr : active_fact.data();
        } else {
          // Schedule-late decode only the `active_n` surviving lanes.
          const size_t words = (active_n + 63) / 64;
          std::fill_n(dec_nulls.data(), words, uint64_t{0});
          bool any_null = false;
          for (size_t p = 0; p < active_n; ++p) {
            const uint32_t logical =
                (k == 0) ? static_cast<uint32_t>(p) : active_fact[p];
            const uint32_t pr =
                leaf_row_map != nullptr ? leaf_row_map[logical] : logical;
            if (pr == kNullRowIndex ||
                (kcol.HasNulls() && kcol.IsNullPhysical(pr))) {
              dec_nulls[p >> 6] |= (uint64_t{1} << (p & 63U));
              dec_keys[p] = 0;
              any_null = true;
            } else {
              dec_keys[p] = tile_detail::ReadIntPhysical(kcol, pr);
            }
          }
          keys_ptr = dec_keys.data();
          nulls_ptr = any_null ? dec_nulls.data() : nullptr;
          row_map_ptr = nullptr;
          active_in_ptr = nullptr;
        }
      } else {
        const auto& dbt = *chain.steps[step.key_origin.dim_idx].jc->build_tile;
        const TileColumnView& kcol = dbt.Col(step.key_origin.col_idx);
        if (IsTileColAllNull(kcol)) {
          all_null = true;
        } else {
          keys_ptr = kcol.As<int64_t>();
          nulls_ptr = kcol.HasNulls() ? kcol.null_bm : nullptr;
          row_map_ptr = dim_rows[step.key_origin.dim_idx].data();
          active_in_ptr = nullptr;
        }
      }

      const size_t in_n = active_n;
      size_t new_n = 0;
      uint16_t* out_surv = (k == 0) ? active_fact.data() : surv_pos.data();
      uint32_t* out_build = step.need_build_rows ? dim_rows[k].data() : nullptr;
      const bool count_step_small =
          !step.is_anti && ShouldCountSmallBuildRf(*chain.steps[k].jc);
      if (all_null) {
        if (step.is_anti) {
          for (size_t p = 0; p < in_n; ++p) {
            out_surv[p] = static_cast<uint16_t>(p);
          }
          new_n = in_n;
        } else {
          new_n = 0;
        }
        const bool has_rf = step.runtime_filter != nullptr &&
                            !step.runtime_filter->IsDynamicallyBypassed();
        record_step_stats(
            k, in_n, new_n, /*used_llvm=*/false,
            (has_rf || count_step_small) ? static_cast<uint64_t>(in_n) : 0, 0,
            has_rf ? static_cast<uint64_t>(in_n) : 0, /*probe_n=*/0);
      } else {
        const RuntimeFilterGroup* rf = step.runtime_filter;
        const bool apply_rf = rf != nullptr && !rf->IsDynamicallyBypassed();
        uint64_t step_null_rej = 0;
        uint64_t step_non_null_rej = 0;
        uint64_t step_df_probe = 0;
        size_t probe_n = in_n;
        const int64_t* probe_keys = keys_ptr;
        const uint64_t* probe_nulls = nulls_ptr;
        const uint32_t* probe_row_map = row_map_ptr;
        const uint16_t* probe_active = active_in_ptr;
        if (apply_rf) {
          step_df_probe = static_cast<uint64_t>(in_n);
          size_t kept = 0;
          for (size_t p = 0; p < in_n; ++p) {
            const uint32_t logical = probe_active != nullptr
                                         ? probe_active[p]
                                         : static_cast<uint32_t>(p);
            const uint32_t pr =
                probe_row_map != nullptr ? probe_row_map[logical] : logical;
            if (pr == kNullRowIndex ||
                (probe_nulls != nullptr &&
                 ((probe_nulls[pr >> 6U] >> (pr & 63U)) & uint64_t{1}) != 0U)) {
              ++step_null_rej;
              continue;
            }
            const int64_t kv = probe_keys[pr];
            if (rf->Reject(kv)) {
              ++step_non_null_rej;
              continue;
            }
            rf_keys[kept] = kv;
            rf_keep[kept] = static_cast<uint16_t>(p);
            ++kept;
          }
          probe_n = kept;
          probe_keys = rf_keys.data();
          probe_nulls = nullptr;
          probe_row_map = nullptr;
          probe_active = nullptr;
        }
        if (probe_n == 0) {
          new_n = 0;
          record_step_stats(k, in_n, 0, /*used_llvm=*/false, step_null_rej,
                            step_non_null_rej, step_df_probe, /*probe_n=*/0);
        } else {
          const auto& step_jit = get_star_jit(step.layout);
          if (ctx != nullptr &&
              step.layout == StageProgram::HtLayout::kSingleton) {
            ctx->r13_singleton_batches.fetch_add(1, std::memory_order_relaxed);
          }
          new_n = step_jit ? step_jit->ProbeStarStep(
                                 step.layout, step.table_ptr, step.param0,
                                 step.param1, step.entries_ptr, probe_keys,
                                 probe_nulls, probe_row_map, probe_active,
                                 probe_n, step.is_anti, out_surv, out_build)
                           : ProbeStarStepTierC0(
                                 step.layout, step.table_ptr, step.param0,
                                 step.param1, step.entries_ptr, probe_keys,
                                 probe_nulls, probe_row_map, probe_active,
                                 probe_n, step.is_anti, out_surv, out_build);
          if (apply_rf) {
            for (size_t j = 0; j < new_n; ++j) {
              out_surv[j] = rf_keep[out_surv[j]];
            }
          } else if (count_step_small) {
            step_null_rej = CountNullProbeKeys(nulls_ptr, row_map_ptr,
                                               active_in_ptr, 0, in_n);
            const uint64_t tot_rej = static_cast<uint64_t>(in_n - new_n);
            step_non_null_rej =
                tot_rej > step_null_rej ? tot_rej - step_null_rej : 0;
          }
          record_step_stats(k, in_n, new_n, step_jit.has_value(), step_null_rej,
                            step_non_null_rej, step_df_probe, probe_n);
        }
      }
      if (new_n == 0) {
        active_n = 0;
        break;
      }
      if (k > 0 && new_n < in_n) {
        for (size_t j = 0; j < new_n; ++j) {
          active_fact[j] = active_fact[surv_pos[j]];
        }
        for (size_t d = 0; d < k; ++d) {
          if (!chain.steps[d].need_build_rows) continue;
          auto& dr = dim_rows[d];
          for (size_t j = 0; j < new_n; ++j) {
            dr[j] = dr[surv_pos[j]];
          }
        }
      }
      active_n = new_n;
    }

    if (active_n == 0) {
      if (direct_in_out_arena) {
        direct_tile.Reset();
        arena.Rewind(pull_mark);
      }
      continue;
    }

    // Single final materialization of surviving rows and output columns only.
    const auto out_n = static_cast<uint32_t>(active_n);
    const bool borrow_leaf_identity = direct_in_out_arena && base == 0 &&
                                      !cur_leaf.HasSelection() &&
                                      out_n == cur_leaf.Size();
    const bool copy_leaf_strings = !direct_in_out_arena;
    if (chain.need_leaf_phys && !borrow_leaf_identity) {
      if (leaf_row_map != nullptr) {
        for (uint32_t j = 0; j < out_n; ++j) {
          leaf_phys[j] = leaf_row_map[active_fact[j]];
        }
      } else {
        for (uint32_t j = 0; j < out_n; ++j) {
          leaf_phys[j] = active_fact[j];
        }
      }
    }
    const TileArena::Watermark out_mark =
        direct_in_out_arena ? pull_mark : arena.Mark();
    ScopeExit rollback_out([&]() { arena.Rewind(out_mark); });
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          std::vector<TileColumnView> cols;
          cols.reserve(chain.out_cols.size());
          std::vector<bool> pinned_dim(K, false);
          bool used_leaf = false;
          for (const auto& oc : chain.out_cols) {
            if (oc.from_leaf) {
              used_leaf = true;
              const TileColumnView& sc = cur_leaf.Col(oc.col_idx);
              if (borrow_leaf_identity && sc.phys_rows == out_n) {
                cols.push_back(sc);
              } else if (CanGatherFlat8(sc, cur_leaf)) {
                ASSIGN_OR_RETURN(
                    TileColumnView, flat,
                    GatherFlat8(sc, leaf_phys.data(), out_n, arena));
                cols.push_back(flat);
              } else {
                ASSIGN_OR_RETURN(TileColumnView, flat,
                                 TileView::FlattenColumn(
                                     sc, leaf_phys.data(), out_n, arena,
                                     copy_leaf_strings, sc.repr.alias_set));
                cols.push_back(flat);
              }
            } else {
              const TileView& bt = *chain.steps[oc.dim_idx].jc->build_tile;
              const TileColumnView& sc = bt.Col(oc.col_idx);
              const uint32_t* psel = dim_rows[oc.dim_idx].data();
              const bool copy_s = bt.Pins().empty();
              if (CanGatherFlat8(sc, bt)) {
                ASSIGN_OR_RETURN(TileColumnView, flat,
                                 GatherFlat8(sc, psel, out_n, arena));
                cols.push_back(flat);
              } else {
                ASSIGN_OR_RETURN(
                    TileColumnView, flat,
                    TileView::FlattenColumn(sc, psel, out_n, arena, copy_s,
                                            sc.repr.alias_set));
                cols.push_back(flat);
              }
              if (!copy_s) pinned_dim[oc.dim_idx] = true;
            }
          }
          const RowPosition* dst_pos = nullptr;
          if (chain.pos_from_leaf) {
            if (cur_leaf.HasPositions()) {
              if (borrow_leaf_identity) {
                dst_pos = cur_leaf.Positions();
              } else {
                for (uint32_t j = 0; j < out_n; ++j) {
                  leaf_log[j] = static_cast<uint32_t>(base + active_fact[j]);
                }
                RETURN_IF_FAIL(GatherPositionsInto(
                    cur_leaf, std::span<const uint32_t>(leaf_log.data(), out_n),
                    arena, &dst_pos));
              }
            }
          } else {
            const auto& pbt_opt = chain.steps[chain.pos_dim_idx].jc->build_tile;
            if (pbt_opt.has_value() && pbt_opt->HasPositions()) {
              RETURN_IF_FAIL(GatherPositionsInto(
                  *pbt_opt,
                  std::span<const uint32_t>(dim_rows[chain.pos_dim_idx].data(),
                                            out_n),
                  arena, &dst_pos));
            }
          }
          TileView res;
          res.SetColumns(out_n, std::move(cols));
          res.SetPositions(dst_pos);
          if ((used_leaf && (borrow_leaf_identity || !copy_leaf_strings)) ||
              (borrow_leaf_identity && chain.pos_from_leaf &&
               dst_pos != nullptr)) {
            for (const BufferPin& pin : cur_leaf.Pins()) {
              res.AddPin(pin);
            }
          }
          for (size_t d = 0; d < K; ++d) {
            if (!pinned_dim[d]) continue;
            for (const BufferPin& pin : chain.steps[d].jc->build_tile->Pins()) {
              res.AddPin(pin);
            }
          }
          if (id_emitter.Active()) {
            const auto& root_rows = dim_rows[K - 1];
            id_emitter.out->reserve(out_n);
            for (uint32_t j = 0; j < out_n; ++j) {
              id_emitter.out->push_back(id_emitter.Map(root_rows[j]));
            }
          }
          rollback_out.Release();
          *out = std::move(res);
          return Status::kSuccess;
        },
        "star probe gather out of memory", Sc::kTooBigData));
    return true;
  }
}

// --- Phase 5 (5-2a) Diamond Hardened Joins (DHJ) ---

namespace {

bool ReadDhjInt64Key(const TileColumnView& col, uint32_t phys_row,
                     int64_t* out) noexcept {
  if (col.IsNullPhysical(phys_row)) return false;
  if (col.encoding == TileEncoding::kFlat &&
      col.phys_type.kind == PhysTypeKind::kI64 && col.data != nullptr) {
    *out = col.As<int64_t>()[phys_row];
    return true;
  }
  const Value v = col.ValueAtPhysical(phys_row);
  if (v.IsNull()) return false;
  switch (v.type) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      *out = v.value.int_value;
      return true;
    default:
      return false;
  }
}

bool CanProbeDhjInt64Batch(const OocHashJoinContext& jc,
                           const TileColumnView& key_col,
                           const TileColumnView& bkey_col) noexcept {
  if (key_col.is_heterogeneous || bkey_col.is_heterogeneous ||
      key_col.encoding == TileEncoding::kRowRef ||
      bkey_col.encoding == TileEncoding::kRowRef) {
    return false;
  }
  if (key_col.logical_type == ValueType::kNull) {
    return true;
  }
  return key_col.logical_type == jc.int_key_type &&
         bkey_col.logical_type == jc.int_key_type &&
         key_col.IsUnsigned() == bkey_col.IsUnsigned() &&
         key_col.is_bool == bkey_col.is_bool &&
         (key_col.phys_type.kind == PhysTypeKind::kNull ||
          tile_detail::IsIntLikePhysKind(key_col.phys_type.kind));
}

const std::vector<slot_t>& EffectiveDhjProbeCols(
    const OocDhjState& state) noexcept {
  return state.probe_cols.empty() ? ProbeCols(state.join_ctx->spec)
                                  : state.probe_cols;
}

const std::vector<size_t>& EffectiveDhjTupleProbeKeys(
    const OocDhjState& state) noexcept {
  return state.tuple_probe_keys.empty() ? state.join_ctx->tuple_probe_keys
                                        : state.tuple_probe_keys;
}

const Schema& EffectiveDhjProbeSchema(const OocDhjState& state) noexcept {
  return state.probe_schema.ColumnCount() > 0
             ? state.probe_schema
             : state.join_ctx->spec.left_schema;
}

[[nodiscard]] std::optional<JitEncodedCodecStage> AcquireDhjRowRefGatherCodec(
    PipelineContext* ctx) noexcept {
  if (!StageEvalEnabled() || !JitInt64Kernels::Available() ||
      platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT")) {
    return std::nullopt;
  }
  std::optional<jit_detail::ScopedThreadJitCompileSink> compile_scope;
  if (ctx != nullptr &&
      !jit_detail::ScopedThreadJitCompileSink::HasActiveSink()) {
    compile_scope.emplace(&ctx->jit_compile_ns, &ctx->jit_compiles);
  }
  return JitEncodedCodecStage::Acquire(
      JitEncodedCodecStage::Kernel::kRowRefGather);
}

[[nodiscard]] bool CanGatherDhjFixed8(const TileColumnView& sc,
                                      const TileView& side) noexcept {
  return CanGatherFlat8(sc, side) && !sc.is_heterogeneous && !sc.is_json &&
         !sc.has_mixed_collation && !sc.is_bool &&
         sc.collation == Collation::kNone;
}

StatusOr<TileColumnView> GatherDhjFixed8WithCodec(
    const TileColumnView& sc, std::span<const uint32_t> build_sel,
    TileArena& arena, const std::optional<JitEncodedCodecStage>& codec) {
  const auto out_n = static_cast<uint32_t>(build_sel.size());
  const bool has_nulls = sc.HasNulls();
  const TileColumnWriter::Options wopts{
      .collation = sc.collation,
      .precision = sc.precision,
      .is_bool = sc.is_bool,
      .is_json = sc.is_json,
      .is_heterogeneous = sc.is_heterogeneous,
      .has_mixed_collation = sc.has_mixed_collation,
      .zero_null_bitmap = has_nulls,
      .alias_set = sc.repr.alias_set,
  };
  ASSIGN_OR_RETURN(
      TileColumnWriter, writer,
      TileColumnWriter::BeginFlat(arena, sc.logical_type, sc.phys_type, out_n,
                                  /*may_have_nulls=*/has_nulls, wopts));
  uint64_t* out_nulls = has_nulls ? writer.NullBitmap() : nullptr;
  if (codec) {
    codec->GatherRowRefFixed8(4, build_sel.data(), nullptr, nullptr,
                              static_cast<const uint64_t*>(sc.data), sc.null_bm,
                              sc.phys_rows, out_n, writer.DataAs<uint64_t>(),
                              out_nulls);
  } else {
    GatherRowRefFixed8TierC0(4, build_sel.data(), nullptr, nullptr,
                             static_cast<const uint64_t*>(sc.data), sc.null_bm,
                             sc.phys_rows, out_n, writer.DataAs<uint64_t>(),
                             out_nulls);
  }
  uint32_t null_cnt = 0;
  if (has_nulls) {
    const size_t words = (static_cast<size_t>(out_n) + 63U) / 64U;
    for (size_t wi = 0; wi < words; ++wi) {
      null_cnt += static_cast<uint32_t>(std::popcount(out_nulls[wi]));
    }
  }
  return writer.Commit(out_n, null_cnt);
}

int64_t ReadDhjRef(const TileColumnView& col, uint32_t phys_row) noexcept {
  if (col.IsNullPhysical(phys_row)) return kDhjFallbackRef;
  if (col.encoding == TileEncoding::kFlat &&
      col.phys_type.kind == PhysTypeKind::kI64 && col.data != nullptr) {
    return col.As<int64_t>()[phys_row];
  }
  const Value v = col.ValueAtPhysical(phys_row);
  return v.IsNull() ? kDhjFallbackRef : v.AsInt64();
}

}  // namespace

OocDhjState::OocDhjState(std::shared_ptr<OocHashJoinContext> ctx_in,
                         std::optional<LambValue> ready_in, size_t probe_w,
                         size_t build_w, size_t lookup_w)
    : join_ctx(std::move(ctx_in)),
      required_ready(ready_in),
      probe_width(probe_w),
      build_width(build_w),
      lookup_width(lookup_w) {}

OocDhjState::~OocDhjState() {
  resident_guard.reset();
  if (join_ctx != nullptr) {
    join_ctx->ReleaseResidentMemory();
  }
}

bool OocDhjState::Published() const noexcept {
  if (!join_ctx) return false;
  if (!join_ctx->publication) return !required_ready;
  return required_ready && join_ctx->finalized &&
         *required_ready == join_ctx->publication->build.Ready() &&
         join_ctx->published_ready == required_ready;
}

OocDhjLookupSource::OocDhjLookupSource(
    std::shared_ptr<OocDhjState> state,
    std::shared_ptr<PipelineSource> probe_source,
    std::vector<std::shared_ptr<PipelineOperator>> probe_ops, std::string label)
    : state_(std::move(state)),
      probe_source_(std::move(probe_source)),
      probe_ops_(std::move(probe_ops)),
      label_(std::move(label)) {
  if (state_ && state_->join_ctx && probe_source_ &&
      !state_->join_ctx->finalized) {
    RegisterProbeCollationSource(*state_->join_ctx, probe_source_, probe_ops_);
  }
}

bool OocAdaptiveHashProbeSource::TryBuildDhjChain(
    PipelineContext* ctx, OocAdaptiveHashProbeSource** innermost_out) {
  (void)ctx;
  if (innermost_out != nullptr) *innermost_out = nullptr;
  dhj_chain_.reset();
  dhj_output_slots_.clear();
  if (join_ctx_ == nullptr || join_ctx_->spilled || HasIdEmission() ||
      !probe_ops_.empty()) {
    return false;
  }
  auto is_dhj_step_eligible = [&](OocAdaptiveHashProbeSource* node,
                                  bool is_root) -> bool {
    if (node == nullptr || !node->Published() || !node->join_ctx_) return false;
    auto& jc = *node->join_ctx_;
    const auto& spec = jc.spec;
    if (jc.spilled || !jc.finalized || spec.kind != JoinKind::kInner ||
        spec.build_left || spec.preserve_probe_order || jc.any_null_safe ||
        spec.residual_predicate || jc.tuple_residual ||
        !spec.safe_key_guards.empty() || spec.repeat.has_value() ||
        spec.semi_reduction || jc.semi_intake_completed ||
        spec.surrogate_dim_spec.has_value() || !jc.match_counts.empty() ||
        IsEmptyBuildShortCircuit(jc) || IsNullAntiEmpty(jc) ||
        CanCheckRf(jc, ProbeCols(spec))) {
      return false;
    }
    if (!is_root && (node->HasIdEmission() || node->opened_ ||
                     node->probe_stream_opened_)) {
      return false;
    }
    const auto& pcols = ProbeCols(spec);
    const auto& bcols = BuildCols(spec);
    if (pcols.empty() || pcols.size() != bcols.size()) return false;
    const bool has_resident_tuple =
        jc.tuple_index_ready && jc.build_tuples.has_value() &&
        !jc.build_tuple_ptrs.empty() && !jc.tuple_table.Empty() &&
        !jc.tuple_build_keys.empty() &&
        jc.tuple_build_keys.size() == jc.tuple_probe_keys.size() &&
        jc.build_tuple_ptrs.size() == jc.tuple_table.rows &&
        !jc.probe_may_promote_ci;
    const bool has_resident_int64 =
        jc.key_mode == KeyMode::kInt64 &&
        (jc.int_key_type == ValueType::kInt64 ||
         jc.int_key_type == ValueType::kDate ||
         jc.int_key_type == ValueType::kTime) &&
        jc.build_tile.has_value() && !jc.build_tile->Empty() &&
        !jc.build_tile->HasSelection() &&
        jc.build_tile->ColumnCount() == spec.right_schema.ColumnCount() &&
        bcols.size() == 1 && pcols.size() == 1 &&
        jc.hash_index.ViewDirectInt64().mode !=
            PipelineJoinHashIndex::DirectMode::kBitset;
    return has_resident_tuple || has_resident_int64;
  };

  if (!is_dhj_step_eligible(this, /*is_root=*/true)) return false;
  std::vector<OocAdaptiveHashProbeSource*> rev_nodes;
  rev_nodes.push_back(this);
  OocAdaptiveHashProbeSource* cur = this;
  while (cur->probe_ops_.empty() && cur->probe_source_ != nullptr) {
    auto* next =
        dynamic_cast<OocAdaptiveHashProbeSource*>(cur->probe_source_.get());
    if (next == nullptr || !is_dhj_step_eligible(next, /*is_root=*/false)) {
      break;
    }
    rev_nodes.push_back(next);
    cur = next;
  }
  if (rev_nodes.size() < 2U) return false;

  std::vector<OocAdaptiveHashProbeSource*> nodes(rev_nodes.rbegin(),
                                                 rev_nodes.rend());
  struct ColOrigin {
    bool from_leaf{true};
    size_t dim_idx{0};
    size_t col_idx{0};
  };
  for (size_t start = 0; nodes.size() - start >= 2U; ++start) {
    OocAdaptiveHashProbeSource* inner = nodes[start];
    if (inner->probe_source_ == nullptr || inner->probe_stream_opened_) {
      continue;
    }
    const size_t k_count = nodes.size() - start;
    const Schema& leaf_schema = inner->join_ctx_->spec.left_schema;
    const size_t leaf_width = leaf_schema.ColumnCount();
    std::vector<ColOrigin> cur_cols(leaf_width);
    for (size_t c = 0; c < leaf_width; ++c) {
      cur_cols[c] = ColOrigin{.from_leaf = true, .dim_idx = 0, .col_idx = c};
    }
    std::vector<std::vector<slot_t>> step_probe_cols(k_count);
    std::vector<std::vector<size_t>> step_tuple_probe_keys(k_count);
    bool ok = true;
    for (size_t k = 0; k < k_count; ++k) {
      auto& njc = *nodes[start + k]->join_ctx_;
      const auto& nspec = njc.spec;
      const auto& pcols = ProbeCols(nspec);
      step_probe_cols[k].reserve(pcols.size());
      for (const slot_t pc : pcols) {
        if (pc >= cur_cols.size() || !cur_cols[pc].from_leaf) {
          ok = false;
          break;
        }
        step_probe_cols[k].push_back(static_cast<slot_t>(cur_cols[pc].col_idx));
      }
      if (!ok) break;
      if (njc.tuple_index_ready) {
        step_tuple_probe_keys[k].reserve(njc.tuple_probe_keys.size());
        for (const size_t tpc : njc.tuple_probe_keys) {
          if (tpc >= cur_cols.size() || !cur_cols[tpc].from_leaf) {
            ok = false;
            break;
          }
          step_tuple_probe_keys[k].push_back(cur_cols[tpc].col_idx);
        }
        if (!ok) break;
      }
      const size_t bw = nspec.right_schema.ColumnCount();
      std::vector<ColOrigin> next_cols;
      next_cols.reserve(cur_cols.size() + bw);
      next_cols.insert(next_cols.end(), cur_cols.begin(), cur_cols.end());
      for (size_t b = 0; b < bw; ++b) {
        next_cols.push_back(
            ColOrigin{.from_leaf = false, .dim_idx = k, .col_idx = b});
      }
      if (!njc.output_layout.slots.empty()) {
        std::vector<ColOrigin> proj;
        proj.reserve(njc.output_layout.slots.size());
        for (const size_t s : njc.output_layout.slots) {
          if (s >= next_cols.size()) {
            ok = false;
            break;
          }
          proj.push_back(next_cols[s]);
        }
        if (!ok) break;
        next_cols = std::move(proj);
      }
      cur_cols = std::move(next_cols);
    }
    if (!ok) continue;

    std::vector<std::vector<uint8_t>> build_used(k_count);
    for (size_t k = 0; k < k_count; ++k) {
      build_used[k].assign(
          nodes[start + k]->join_ctx_->spec.right_schema.ColumnCount(), 0);
    }
    bool any_deferred_build_col = false;
    for (const ColOrigin& oc : cur_cols) {
      if (!oc.from_leaf) {
        build_used[oc.dim_idx][oc.col_idx] = 1;
        if (oc.dim_idx + 1 < k_count) {
          any_deferred_build_col = true;
        }
      }
    }
    if (!any_deferred_build_col) continue;

    std::vector<std::vector<size_t>> needed_build(k_count);
    std::vector<std::vector<size_t>> build_out_pos(k_count);
    std::vector<Schema> kept_build_schemas(k_count);
    std::vector<size_t> dim_out_base(k_count, 0);
    size_t running_out = leaf_width;
    for (size_t k = 0; k < k_count; ++k) {
      dim_out_base[k] = running_out;
      const Schema& bschema = nodes[start + k]->join_ctx_->spec.right_schema;
      build_out_pos[k].assign(bschema.ColumnCount(), SIZE_MAX);
      std::vector<Column> kept_cols;
      for (size_t b = 0; b < bschema.ColumnCount(); ++b) {
        if (build_used[k][b] == 0) continue;
        build_out_pos[k][b] = needed_build[k].size();
        needed_build[k].push_back(b);
        kept_cols.push_back(bschema.GetColumn(static_cast<slot_t>(b)));
      }
      kept_build_schemas[k] = Schema(bschema.Name(), std::move(kept_cols));
      running_out += needed_build[k].size();
    }

    std::vector<size_t> out_slots;
    out_slots.reserve(cur_cols.size());
    bool is_identity = (cur_cols.size() == running_out);
    for (size_t i = 0; i < cur_cols.size(); ++i) {
      const ColOrigin& oc = cur_cols[i];
      const size_t src_slot = oc.from_leaf
                                  ? oc.col_idx
                                  : (dim_out_base[oc.dim_idx] +
                                     build_out_pos[oc.dim_idx][oc.col_idx]);
      out_slots.push_back(src_slot);
      if (src_slot != i) is_identity = false;
    }

    std::vector<Schema> lookup_schemas(k_count);
    for (size_t k = k_count; k-- > 0;) {
      if (k + 1 == k_count) {
        lookup_schemas[k] = Schema("__dhj_lk", {});
      } else {
        lookup_schemas[k] = kept_build_schemas[k + 1] + lookup_schemas[k + 1];
      }
    }

    try {
      std::vector<std::shared_ptr<OocDhjState>> states(k_count);
      std::vector<Schema> expand_probe_schemas(k_count);
      Schema cur_probe_schema = leaf_schema;
      for (size_t k = 0; k < k_count; ++k) {
        OocAdaptiveHashProbeSource* node = nodes[start + k];
        node->join_ctx_->spec.allow_build_side_flip = false;
        const size_t pw = leaf_width + k;
        const size_t bw = node->join_ctx_->spec.right_schema.ColumnCount();
        expand_probe_schemas[k] = cur_probe_schema;
        states[k] = std::make_shared<OocDhjState>(
            node->join_ctx_, node->required_ready_, pw, bw,
            lookup_schemas[k].ColumnCount());
        states[k]->probe_cols = step_probe_cols[k];
        states[k]->tuple_probe_keys = step_tuple_probe_keys[k];
        states[k]->probe_schema = leaf_schema;
        cur_probe_schema =
            cur_probe_schema +
            Schema("__dhj", {Column(kDhjRefColName, ValueType::kInt64)});
      }
      std::shared_ptr<PipelineSource> stream = inner->probe_source_;
      for (size_t k = 0; k < k_count; ++k) {
        stream = std::make_shared<OocDhjLookupSource>(
            states[k], std::move(stream),
            k == 0 ? inner->probe_ops_
                   : std::vector<std::shared_ptr<PipelineOperator>>{});
      }
      for (size_t k = k_count; k-- > 0;) {
        const size_t pw = leaf_width + k;
        std::vector<size_t> inner_out;
        inner_out.reserve(pw + needed_build[k].size());
        for (size_t i = 0; i < pw; ++i) inner_out.push_back(i);
        for (const size_t b : needed_build[k]) inner_out.push_back(pw + b);
        states[k]->inner_output_slots = inner_out;
        stream = std::make_shared<OocDhjExpandSource>(
            states[k], std::move(stream), expand_probe_schemas[k],
            nodes[start + k]->join_ctx_->spec.right_schema, lookup_schemas[k],
            "DhjExpand", std::move(inner_out));
      }
      dhj_chain_ = std::static_pointer_cast<OocDhjExpandSource>(stream);
      if (!is_identity) {
        dhj_output_slots_ = std::move(out_slots);
      }
      if (innermost_out != nullptr) *innermost_out = inner;
      return true;
    } catch (const std::bad_alloc&) {
      dhj_chain_.reset();
      dhj_output_slots_.clear();
      return false;
    }
  }
  return false;
}

Status OocDhjLookupSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(PollCancel(ctx, 0, 0));
  if (!state_ || !state_->Published()) return Status::kInvalidArgument;
  if (opened_) return Status::kSuccess;
  auto& jc = *state_->join_ctx;
  const auto& spec = jc.spec;
  if (spec.kind != JoinKind::kInner || spec.build_left || jc.any_null_safe ||
      spec.residual_predicate || jc.tuple_residual ||
      !spec.safe_key_guards.empty()) {
    return Status::kInvalidArgument;
  }
  AdoptConsumerGuard(ctx, jc.resident_guard, state_->resident_guard);
  if (IsEmptyBuildShortCircuit(jc) &&
      !HasPotentiallyThrowingProbeStream(jc, probe_source_.get(), probe_ops_)) {
    if (jc.spilled && ctx != nullptr) {
      DropBuckets(&ctx->spill_store, jc.build_buckets);
    }
    jc.probe_opened = false;
    jc.ReleaseResidentMemory();
    state_->resident_guard.reset();
    state_->short_circuit_empty = true;
    probe_eof_ = true;
    opened_ = true;
    if (ctx != nullptr) {
      ctx->r13_empty_bypasses.fetch_add(1, std::memory_order_relaxed);
    }
    return Status::kSuccess;
  }
  const auto& bcols = BuildCols(spec);
  const auto& pcols = EffectiveDhjProbeCols(*state_);
  const auto& tpcols = EffectiveDhjTupleProbeKeys(*state_);
  const Schema& pschema = EffectiveDhjProbeSchema(*state_);
  if (probe_source_ != nullptr && jc.probe_may_promote_ci &&
      jc.probe_source_weak.lock() == probe_source_) {
    RefreshProbeMayPromoteCollation(jc);
  }
  state_->use_resident_tuple =
      !jc.spilled && jc.tuple_index_ready && jc.build_tuples.has_value() &&
      !jc.build_tuple_ptrs.empty() && !jc.tuple_table.Empty() &&
      !jc.tuple_build_keys.empty() &&
      jc.tuple_build_keys.size() == tpcols.size() &&
      jc.build_tuple_ptrs.size() == jc.tuple_table.rows &&
      !jc.probe_may_promote_ci;
  state_->use_resident_int64 =
      !state_->use_resident_tuple && !jc.spilled &&
      jc.key_mode == KeyMode::kInt64 &&
      (jc.int_key_type == ValueType::kInt64 ||
       jc.int_key_type == ValueType::kDate ||
       jc.int_key_type == ValueType::kTime) &&
      jc.build_tile.has_value() && !jc.build_tile->Empty() &&
      !jc.build_tile->HasSelection() &&
      jc.build_tile->ColumnCount() == state_->build_width &&
      bcols.size() == 1 && pcols.size() == 1 &&
      jc.hash_index.ViewDirectInt64().mode !=
          PipelineJoinHashIndex::DirectMode::kBitset &&
      pcols[0] < state_->probe_width && pcols[0] < pschema.ColumnCount() &&
      bcols[0] < jc.build_tile->ColumnCount() &&
      bcols[0] < spec.right_schema.ColumnCount() &&
      pschema.GetColumn(pcols[0]).Type() == jc.int_key_type &&
      spec.right_schema.GetColumn(bcols[0]).Type() == jc.int_key_type &&
      pschema.GetColumn(pcols[0]).IsUnsigned() ==
          spec.right_schema.GetColumn(bcols[0]).IsUnsigned() &&
      pschema.GetColumn(pcols[0]).IsBool() ==
          spec.right_schema.GetColumn(bcols[0]).IsBool();
  if (state_->use_resident_tuple || state_->use_resident_int64 ||
      IsEmptyBuildShortCircuit(jc)) {
    jc.probe_opened = true;
  }
  flat_heads_jit_.reset();
  if (state_->use_resident_int64 && JitInt64Kernels::Available() &&
      !platform::EnvTruthy("TINYLAMB_DISABLE_STAGE_JIT") &&
      StageEvalEnabled()) {
    const auto direct = jc.hash_index.ViewDirectInt64();
    const auto singleton = jc.hash_index.ViewSingletonInt64();
    const auto slots = jc.hash_index.ViewInt64Slots();
    if (direct.mode == PipelineJoinHashIndex::DirectMode::kNone &&
        !singleton.has_value() && slots.slots != nullptr &&
        slots.ctrl == nullptr) {
      flat_heads_jit_ =
          JitHtProbeStage::Acquire(JitHtProbeStage::Kernel::kFlatHeads);
    }
  }
  if (probe_source_ != nullptr) {
    probe_source_open_attempted_ = true;
    RETURN_IF_FAIL(probe_source_->Open(ctx));
    probe_source_->MarkObservedStarted();
    if (jc.probe_may_promote_ci &&
        jc.probe_source_weak.lock() == probe_source_) {
      RefreshProbeMayPromoteCollation(jc);
    }
  }
  for (const auto& op : probe_ops_) {
    RETURN_IF_FAIL(op->Open(ctx));
    op->MarkObservedStarted();
  }
  opened_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocDhjLookupSource::NextTile(PipelineContext* ctx,
                                            TileArena& arena, TileView* out,
                                            size_t max_rows) {
  if (!opened_) RETURN_IF_FAIL(Open(ctx));
  if (max_rows == 0 || probe_eof_ || state_->short_circuit_empty ||
      !probe_source_) {
    return false;
  }
  auto& jc = *state_->join_ctx;
  const size_t limit = std::min(max_rows, kDefaultVectorSize);
  if (IsEmptyBuildShortCircuit(jc)) {
    ScopeExit release_wire([&]() noexcept {
      op_scratch_.Reset();
      probe_arena_.ReleaseAll();
    });
    while (!probe_eof_) {
      RETURN_IF_FAIL(PollCancel(ctx, 0, 0));
      op_scratch_.Reset();
      probe_arena_.Reset();
      TileView probe_tile;
      ASSIGN_OR_RETURN(
          bool, got,
          probe_source_->NextTile(ctx, probe_arena_, &probe_tile, limit));
      if (!got) {
        probe_eof_ = true;
        probe_source_->MarkObservedComplete();
        for (const auto& op : probe_ops_) {
          if (op) op->MarkObservedComplete();
        }
        break;
      }
      probe_source_->RecordObservedRows(probe_tile.Size());
      if (!probe_ops_.empty()) {
        bool exhausted = false;
        RETURN_IF_FAIL(ApplyOperatorChainTile(
            ctx, probe_ops_, probe_arena_, &probe_tile, &op_scratch_,
            &exhausted, /*materialize_selection=*/true, &probe_ops_kernel_));
        if (exhausted) probe_eof_ = true;
      }
      if (!probe_tile.Empty()) {
        RETURN_IF_FAIL(CheckSafeKeyGuardsOnProbeTile(ctx, jc, probe_tile));
      }
    }
    if (jc.spilled && ctx != nullptr) {
      DropBuckets(&ctx->spill_store, jc.build_buckets);
    }
    jc.ReleaseResidentMemory();
    state_->resident_guard.reset();
    state_->short_circuit_empty = true;
    return false;
  }
  while (true) {
    RETURN_IF_FAIL(PollCancel(ctx, 0, 0));
    probe_arena_.Reset();
    TileView probe_tile;
    ASSIGN_OR_RETURN(
        bool, got,
        probe_source_->NextTile(ctx, probe_arena_, &probe_tile, limit));
    if (!got) {
      probe_eof_ = true;
      return false;
    }
    if (!probe_ops_.empty()) {
      bool exhausted = false;
      RETURN_IF_FAIL(ApplyOperatorChainTile(
          ctx, probe_ops_, probe_arena_, &probe_tile, &op_scratch_, &exhausted,
          /*materialize_selection=*/true, &probe_ops_kernel_));
      if (exhausted) probe_eof_ = true;
    }
    if (probe_tile.Empty()) {
      if (probe_eof_) return false;
      continue;
    }
    RETURN_IF_FAIL(CheckSafeKeyGuardsOnProbeTile(ctx, jc, probe_tile));
    if (probe_tile.HasSelection()) {
      TileView dense;
      RETURN_IF_FAIL(probe_tile.CompactInto(probe_arena_, &dense,
                                            /*copy_strings=*/false,
                                            /*preserve_dict=*/true));
      probe_tile = std::move(dense);
    }
    if (probe_tile.ColumnCount() != state_->probe_width) {
      return StatusError(Sc::kCorrupt, "DHJLookup probe width mismatch");
    }
    const size_t n = probe_tile.Size();
    keep_sel_.clear();
    refs_.clear();
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      keep_sel_.reserve(n);
      refs_.reserve(n);
      const auto& tpcols = EffectiveDhjTupleProbeKeys(*state_);
      const auto& pcols = EffectiveDhjProbeCols(*state_);
      if (state_->use_resident_tuple &&
          CanProbeTupleBatchWithKeys(jc, probe_tile, tpcols)) {
        hashes_.resize(n);
        has_null_.resize(n);
        ooc::HashTupleKeys(probe_tile, tpcols, hashes_.data(),
                           has_null_.data());
        const auto& bl = jc.build_tuples->Layout();
        const auto& tt = jc.tuple_table;
        for (size_t r = 0; r < n; ++r) {
          if (has_null_[r] != 0) continue;
          const uint64_t h = hashes_[r];
          const uint16_t salt = HashSpec::Salt16(h);
          uint32_t entry = tt.Head(h);
          while (entry != kTupleNil) {
            if (tt.Salt(entry) == salt &&
                ooc::TupleRowKeysEqual(bl, jc.build_tuple_ptrs[entry],
                                       probe_tile, static_cast<uint32_t>(r),
                                       jc.tuple_build_keys, tpcols)) {
              keep_sel_.push_back(static_cast<uint32_t>(r));
              refs_.push_back(static_cast<int64_t>(entry));
              break;
            }
            entry = tt.Next(entry);
          }
        }
      } else if (state_->use_resident_int64 &&
                 CanProbeDhjInt64Batch(
                     jc, probe_tile.Col(pcols[0]),
                     jc.build_tile->Col(BuildCols(jc.spec)[0]))) {
        const slot_t pcol = pcols[0];
        const TileColumnView& key_col = probe_tile.Col(pcol);
        const auto slots = jc.hash_index.ViewInt64Slots();
        const auto direct = jc.hash_index.ViewDirectInt64();
        const auto singleton = jc.hash_index.ViewSingletonInt64();
        const bool flat_non_null =
            key_col.encoding == TileEncoding::kFlat &&
            key_col.phys_type.kind == PhysTypeKind::kI64 &&
            key_col.data != nullptr && !key_col.HasNulls() &&
            n <= kDefaultVectorSize;
        if (flat_non_null && flat_heads_jit_ &&
            direct.mode == PipelineJoinHashIndex::DirectMode::kNone &&
            !singleton.has_value() && slots.slots != nullptr &&
            slots.ctrl == nullptr) {
          std::array<size_t, kDefaultVectorSize> heads;
          flat_heads_jit_->ProbeHeads(slots.slots, slots.mask,
                                      key_col.As<int64_t>(), n, heads.data());
          jc.probe_stats.ht_probe_llvm_rows += n;
          for (size_t r = 0; r < n; ++r) {
            const size_t entry = heads[r];
            if (entry != kNil) {
              keep_sel_.push_back(static_cast<uint32_t>(r));
              refs_.push_back(entry <= static_cast<size_t>(
                                           std::numeric_limits<int64_t>::max())
                                  ? static_cast<int64_t>(entry)
                                  : kDhjFallbackRef);
            }
          }
        } else if (singleton.has_value()) {
          const int64_t sk = singleton->key;
          const int64_t sref =
              singleton->entry <=
                      static_cast<size_t>(std::numeric_limits<int64_t>::max())
                  ? static_cast<int64_t>(singleton->entry)
                  : kDhjFallbackRef;
          for (size_t r = 0; r < n; ++r) {
            int64_t k = 0;
            if (ReadDhjInt64Key(key_col, static_cast<uint32_t>(r), &k) &&
                k == sk) {
              keep_sel_.push_back(static_cast<uint32_t>(r));
              refs_.push_back(sref);
            }
          }
          if (ctx != nullptr && n > 0U) {
            ctx->r13_singleton_batches.fetch_add(1, std::memory_order_relaxed);
          }
        } else {
          for (size_t r = 0; r < n; ++r) {
            int64_t k = 0;
            if (!ReadDhjInt64Key(key_col, static_cast<uint32_t>(r), &k)) {
              continue;
            }
            const size_t entry = jc.hash_index.Find(
                PipelineJoinHashIndex::HashInt64(k), k, std::string_view{});
            if (entry != kNil) {
              keep_sel_.push_back(static_cast<uint32_t>(r));
              refs_.push_back(entry <= static_cast<size_t>(
                                           std::numeric_limits<int64_t>::max())
                                  ? static_cast<int64_t>(entry)
                                  : kDhjFallbackRef);
            }
          }
        }
      } else {
        for (size_t r = 0; r < n; ++r) {
          keep_sel_.push_back(static_cast<uint32_t>(r));
          refs_.push_back(kDhjFallbackRef);
        }
      }
      return Status::kSuccess;
    }));
    if (keep_sel_.empty()) {
      if (probe_eof_) return false;
      continue;
    }
    TileView gathered;
    RETURN_IF_FAIL(TileView::GatherInto(probe_tile, keep_sel_, arena, &gathered,
                                        {}, /*copy_strings=*/true,
                                        /*preserve_dict=*/true));
    const uint32_t out_n = static_cast<uint32_t>(keep_sel_.size());
    ASSIGN_OR_RETURN(
        TileColumnWriter, ref_writer,
        TileColumnWriter::BeginFlat(arena, ValueType::kInt64,
                                    PhysType{.kind = PhysTypeKind::kI64}, out_n,
                                    /*may_have_nulls=*/false));
    std::memcpy(ref_writer.Data(), refs_.data(), out_n * sizeof(int64_t));
    ASSIGN_OR_RETURN(TileColumnView, ref_col, ref_writer.Commit(out_n));
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      std::vector<TileColumnView> out_cols;
      out_cols.reserve(state_->probe_width + 1);
      for (size_t c = 0; c < state_->probe_width; ++c) {
        out_cols.push_back(gathered.Col(c));
      }
      out_cols.push_back(ref_col);
      out->Reset();
      out->SetColumns(out_n, std::move(out_cols));
      return Status::kSuccess;
    }));
    state_->rows_after_lookup.fetch_add(out_n, std::memory_order_relaxed);
    return true;
  }
}

void OocDhjLookupSource::RenderTree(std::ostream& out, int indent,
                                    bool is_dump) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << label_ << " (DHJ domain.lookup)";
  if (state_) {
    out << " rows_after_lookup="
        << state_->rows_after_lookup.load(std::memory_order_relaxed);
  }
  out << "\n";
  RenderStreamTreeDirect(out, indent + 2, is_dump, probe_ops_, {}, {},
                         probe_source_);
  if (state_ && state_->join_ctx) {
    RenderStreamTree(out, indent + 2, is_dump,
                     state_->join_ctx->build_ops_explain,
                     state_->join_ctx->build_source_weak,
                     state_->join_ctx->build_explain_snapshot, nullptr);
  }
}

void OocDhjLookupSource::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocDhjLookupSource::DumpExplain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

OocDhjExpandSource::OocDhjExpandSource(std::shared_ptr<OocDhjState> state,
                                       std::shared_ptr<PipelineSource> upstream,
                                       Schema probe_schema, Schema build_schema,
                                       Schema lookup_schema, std::string label,
                                       std::vector<size_t> inner_output_slots)
    : state_(std::move(state)),
      upstream_(std::move(upstream)),
      probe_schema_(std::move(probe_schema)),
      build_schema_(std::move(build_schema)),
      lookup_schema_(std::move(lookup_schema)),
      label_(std::move(label)),
      inner_output_slots_(std::move(inner_output_slots)) {
  if (inner_output_slots_.empty() && state_ != nullptr &&
      !state_->inner_output_slots.empty()) {
    inner_output_slots_ = state_->inner_output_slots;
  }
  RebuildSlotMaps();
}

void OocDhjExpandSource::RebuildSlotMaps() {
  const size_t pw = probe_schema_.ColumnCount();
  const size_t bw = build_schema_.ColumnCount();
  const size_t lw = lookup_schema_.ColumnCount();
  probe_slot_ids_.resize(pw);
  for (size_t i = 0; i < pw; ++i) probe_slot_ids_[i] = i;
  lookup_slot_ids_.resize(lw);
  for (size_t i = 0; i < lw; ++i) lookup_slot_ids_[i] = pw + 1 + i;
  needed_build_cols_.clear();
  build_col_remap_.clear();
  fallback_reorder_slots_.clear();
  inner_output_slots_valid_ = true;
  if (inner_output_slots_.empty()) {
    needed_build_cols_.resize(bw);
    build_col_remap_.resize(bw);
    for (size_t i = 0; i < bw; ++i) {
      needed_build_cols_[i] = i;
      build_col_remap_[i] = i;
    }
    fallback_reorder_slots_.reserve(pw + bw + lw);
    for (size_t i = 0; i < pw; ++i) fallback_reorder_slots_.push_back(i);
    for (size_t i = 0; i < bw; ++i)
      fallback_reorder_slots_.push_back(pw + lw + i);
    for (size_t i = 0; i < lw; ++i) fallback_reorder_slots_.push_back(pw + i);
    return;
  }
  build_col_remap_.assign(bw, SIZE_MAX);
  std::vector<uint8_t> used(bw, 0);
  for (const size_t s : inner_output_slots_) {
    if (s >= pw + bw) {
      inner_output_slots_valid_ = false;
      return;
    }
    if (s >= pw) used[s - pw] = 1;
  }
  for (size_t i = 0; i < bw; ++i) {
    if (used[i] == 0) continue;
    build_col_remap_[i] = needed_build_cols_.size();
    needed_build_cols_.push_back(i);
  }
  fallback_reorder_slots_.reserve(inner_output_slots_.size() + lw);
  for (const size_t s : inner_output_slots_) {
    fallback_reorder_slots_.push_back(s < pw ? s : (pw + lw + (s - pw)));
  }
  for (size_t i = 0; i < lw; ++i) fallback_reorder_slots_.push_back(pw + i);
}

size_t OocDhjExpandSource::InnerOutputWidth() const noexcept {
  return inner_output_slots_.empty()
             ? (probe_schema_.ColumnCount() + build_schema_.ColumnCount())
             : inner_output_slots_.size();
}

std::optional<slot_t> OocDhjExpandSource::MapOutputSlotToUpstream(
    size_t out_slot) const noexcept {
  const size_t pw = probe_schema_.ColumnCount();
  const size_t inner_w = InnerOutputWidth();
  if (out_slot >= inner_w) {
    const size_t lk_off = out_slot - inner_w;
    if (lk_off >= lookup_schema_.ColumnCount()) return std::nullopt;
    return static_cast<slot_t>(pw + 1 + lk_off);
  }
  const size_t raw =
      inner_output_slots_.empty() ? out_slot : inner_output_slots_[out_slot];
  if (raw >= pw) return std::nullopt;
  return static_cast<slot_t>(raw);
}

void OocDhjExpandSource::ReplaceUpstream(
    std::shared_ptr<PipelineSource> new_upstream, Schema new_lookup_schema) {
  upstream_ = std::move(new_upstream);
  lookup_schema_ = std::move(new_lookup_schema);
  if (state_ != nullptr) {
    state_->lookup_width = lookup_schema_.ColumnCount();
  }
  RebuildSlotMaps();
}

bool OocDhjExpandSource::InnermostProbeOpenAttempted() const noexcept {
  const PipelineSource* cur = upstream_.get();
  while (cur != nullptr) {
    if (const auto* exp = dynamic_cast<const OocDhjExpandSource*>(cur)) {
      cur = exp->upstream_.get();
    } else if (const auto* lk = dynamic_cast<const OocDhjLookupSource*>(cur)) {
      if (const auto* inner_lk = dynamic_cast<const OocDhjLookupSource*>(
              lk->ProbeSource().get())) {
        cur = inner_lk;
      } else {
        return lk->ProbeSourceOpenAttempted();
      }
    } else {
      return false;
    }
  }
  return false;
}

OocDhjExpandSource::~OocDhjExpandSource() {
  fallback_probe_.reset();
  fallback_store_.reset();
}

Status OocDhjExpandSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(PollCancel(ctx, 0, 0));
  if (opened_) return Status::kSuccess;
  if (!state_ || !upstream_ || !inner_output_slots_valid_) {
    return Status::kInvalidArgument;
  }
  row_ref_gather_codec_ = AcquireDhjRowRefGatherCodec(ctx);
  RETURN_IF_FAIL(upstream_->Open(ctx));
  upstream_->MarkObservedStarted();
  opened_ = true;
  return Status::kSuccess;
}

Status OocDhjExpandSource::AppendFallbackRow(PipelineContext* ctx,
                                             const TileView& up_tile,
                                             uint32_t row_idx) {
  return RunAllocSafe([&]() -> Status {
    if (!fallback_store_) {
      if (ctx == nullptr) {
        return StatusError(Sc::kInvalidArgument, kErrNoCtx);
      }
      SpillableStore::Options opts;
      opts.spill_store = &ctx->spill_store;
      opts.memory_budget_bytes = ctx->OperatorBudgetBytes();
      opts.grant = &ctx->grant;
      opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
      opts.register_consumer_guard = false;
      fallback_store_ = std::make_unique<SpillableStore>(opts);
    }
    const size_t pw = state_->probe_width;
    const size_t lw = state_->lookup_width;
    std::vector<Value> vals;
    vals.reserve(pw + lw);
    for (size_t c = 0; c < pw; ++c) {
      vals.push_back(up_tile.Col(c).ValueAtPhysical(row_idx));
    }
    for (size_t c = 0; c < lw; ++c) {
      vals.push_back(up_tile.Col(pw + 1 + c).ValueAtPhysical(row_idx));
    }
    return fallback_store_->AppendRow(Row(std::move(vals)), {});
  });
}

StatusOr<bool> OocDhjExpandSource::NextFallbackTile(PipelineContext* ctx,
                                                    TileArena& arena,
                                                    TileView* out,
                                                    size_t max_rows) {
  if (!fallback_probe_) return false;
  TileView tmp;
  ASSIGN_OR_RETURN(bool, got,
                   fallback_probe_->NextTile(ctx, arena, &tmp, max_rows));
  if (!got) {
    fallback_probe_.reset();
    return false;
  }
  tmp.ProjectSlotsInPlace(fallback_reorder_slots_);
  *out = std::move(tmp);
  state_->rows_expanded.fetch_add(out->Size(), std::memory_order_relaxed);
  return true;
}

StatusOr<bool> OocDhjExpandSource::NextTile(PipelineContext* ctx,
                                            TileArena& arena, TileView* out,
                                            size_t max_rows) {
  if (!opened_) RETURN_IF_FAIL(Open(ctx));
  if (max_rows == 0 || state_->short_circuit_empty) return false;
  if (draining_fallback_) {
    return NextFallbackTile(ctx, arena, out, max_rows);
  }
  auto& jc = *state_->join_ctx;
  const size_t pw = state_->probe_width;
  const size_t bw = state_->build_width;
  const size_t lw = state_->lookup_width;
  const size_t cap = std::min(max_rows, kDefaultVectorSize);
  while (true) {
    RETURN_IF_FAIL(PollCancel(ctx, 0, 0));
    if (!have_up_tile_) {
      if (upstream_eof_) {
        if (fallback_store_ != nullptr) {
          RETURN_IF_FAIL(fallback_store_->Seal());
          if (fallback_store_->RowCount() > 0) {
            RETURN_IF_FAIL(fallback_store_->ResetCursor());
            RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
              jc.output_layout = {};
              jc.spec.left_schema = probe_schema_ + lookup_schema_;
              if (!state_->probe_cols.empty()) {
                jc.spec.left_cols = state_->probe_cols;
              }
              if (jc.tuple_index_ready && !state_->tuple_probe_keys.empty()) {
                jc.tuple_probe_keys = state_->tuple_probe_keys;
              }
              auto fb_src = std::make_shared<SpillableStoreSource>(
                  std::move(fallback_store_), "DhjFallbackInput");
              fallback_probe_ = std::make_shared<OocAdaptiveHashProbeSource>(
                  state_->join_ctx, std::move(fb_src),
                  std::vector<std::shared_ptr<PipelineOperator>>{},
                  "DhjFallbackProbe", state_->required_ready);
              return Status::kSuccess;
            }));
            if (!jc.resident_guard.has_value() &&
                state_->resident_guard.has_value()) {
              jc.resident_guard = std::move(state_->resident_guard);
              state_->resident_guard.reset();
            }
            RETURN_IF_FAIL(fallback_probe_->Open(ctx));
            draining_fallback_ = true;
            return NextFallbackTile(ctx, arena, out, max_rows);
          }
          fallback_store_.reset();
        }
        jc.ReleaseResidentMemory();
        state_->resident_guard.reset();
        return false;
      }
      up_arena_.Reset();
      ASSIGN_OR_RETURN(
          bool, got,
          upstream_->NextTile(ctx, up_arena_, &up_tile_, kDefaultVectorSize));
      if (!got) {
        upstream_eof_ = true;
        continue;
      }
      if (up_tile_.Empty()) continue;
      if (up_tile_.HasSelection()) {
        TileView dense;
        RETURN_IF_FAIL(up_tile_.CompactInto(up_arena_, &dense,
                                            /*copy_strings=*/false,
                                            /*preserve_dict=*/true));
        up_tile_ = std::move(dense);
      }
      if (up_tile_.ColumnCount() != pw + 1 + lw) {
        return StatusError(Sc::kCorrupt, "DHJExpand upstream width mismatch");
      }
      state_->rows_before_expand.fetch_add(up_tile_.Size(),
                                           std::memory_order_relaxed);
      const auto& tpcols = EffectiveDhjTupleProbeKeys(*state_);
      const auto& pcols = EffectiveDhjProbeCols(*state_);
      up_use_tuple_ = state_->use_resident_tuple &&
                      CanProbeTupleBatchWithKeys(jc, up_tile_, tpcols);
      up_use_int64_ =
          !up_use_tuple_ && state_->use_resident_int64 &&
          CanProbeDhjInt64Batch(jc, up_tile_.Col(pcols[0]),
                                jc.build_tile->Col(BuildCols(jc.spec)[0]));
      if (up_use_tuple_) {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          hashes_.resize(up_tile_.Size());
          has_null_.resize(up_tile_.Size());
          ooc::HashTupleKeys(up_tile_, tpcols, hashes_.data(),
                             has_null_.data());
          return Status::kSuccess;
        }));
      }
      cur_row_ = 0;
      cur_entry_ = kNil;
      have_up_tile_ = true;
    }

    const TileColumnView& ref_col = up_tile_.Col(pw);
    up_sel_.clear();
    build_sel_.clear();
    build_ptrs_.clear();
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      up_sel_.reserve(cap);
      if (up_use_tuple_) {
        const auto& tpcols = EffectiveDhjTupleProbeKeys(*state_);
        build_ptrs_.reserve(cap);
        const auto& bl = jc.build_tuples->Layout();
        while (cur_row_ < up_tile_.Size() && up_sel_.size() < cap) {
          const int64_t ref =
              ReadDhjRef(ref_col, static_cast<uint32_t>(cur_row_));
          if (ref == kDhjFallbackRef) {
            RETURN_IF_FAIL(AppendFallbackRow(ctx, up_tile_,
                                             static_cast<uint32_t>(cur_row_)));
            ++cur_row_;
            cur_entry_ = kNil;
            continue;
          }
          if (ref < 0 || static_cast<uint64_t>(ref) >= jc.tuple_table.rows ||
              has_null_[cur_row_] != 0) {
            return StatusError(Sc::kCorrupt, "DHJExpand invalid tuple ref");
          }
          uint32_t entry = cur_entry_ == kNil
                               ? static_cast<uint32_t>(ref)
                               : static_cast<uint32_t>(cur_entry_);
          const uint16_t salt = HashSpec::Salt16(hashes_[cur_row_]);
          while (entry != kTupleNil && up_sel_.size() < cap) {
            if (jc.tuple_table.Salt(entry) == salt &&
                ooc::TupleRowKeysEqual(bl, jc.build_tuple_ptrs[entry], up_tile_,
                                       static_cast<uint32_t>(cur_row_),
                                       jc.tuple_build_keys, tpcols)) {
              up_sel_.push_back(static_cast<uint32_t>(cur_row_));
              build_ptrs_.push_back(jc.build_tuple_ptrs[entry]);
            }
            entry = jc.tuple_table.Next(entry);
          }
          if (entry == kTupleNil) {
            ++cur_row_;
            cur_entry_ = kNil;
          } else {
            cur_entry_ = entry;
          }
        }
      } else if (up_use_int64_) {
        build_sel_.reserve(cap);
        const slot_t pcol = EffectiveDhjProbeCols(*state_)[0];
        const slot_t bcol = BuildCols(jc.spec)[0];
        const TileColumnView& pkey_col = up_tile_.Col(pcol);
        const TileColumnView& bkey_col = jc.build_tile->Col(bcol);
        while (cur_row_ < up_tile_.Size() && up_sel_.size() < cap) {
          const int64_t ref =
              ReadDhjRef(ref_col, static_cast<uint32_t>(cur_row_));
          if (ref == kDhjFallbackRef) {
            RETURN_IF_FAIL(AppendFallbackRow(ctx, up_tile_,
                                             static_cast<uint32_t>(cur_row_)));
            ++cur_row_;
            cur_entry_ = kNil;
            continue;
          }
          if (ref < 0) {
            return StatusError(Sc::kCorrupt, "DHJExpand invalid int64 ref");
          }
          int64_t pk = 0;
          if (!ReadDhjInt64Key(pkey_col, static_cast<uint32_t>(cur_row_),
                               &pk)) {
            ++cur_row_;
            cur_entry_ = kNil;
            continue;
          }
          size_t entry =
              cur_entry_ == kNil ? static_cast<size_t>(ref) : cur_entry_;
          while (entry != kNil && up_sel_.size() < cap) {
            const size_t brow = jc.hash_index.RowIndex(entry);
            int64_t bk = 0;
            if (brow < jc.build_tile->Size() &&
                ReadDhjInt64Key(bkey_col, static_cast<uint32_t>(brow), &bk) &&
                bk == pk) {
              up_sel_.push_back(static_cast<uint32_t>(cur_row_));
              build_sel_.push_back(static_cast<uint32_t>(brow));
            }
            entry = jc.hash_index.ChainNext(entry);
          }
          if (entry == kNil) {
            ++cur_row_;
            cur_entry_ = kNil;
          } else {
            cur_entry_ = entry;
          }
        }
      } else {
        while (cur_row_ < up_tile_.Size()) {
          RETURN_IF_FAIL(AppendFallbackRow(ctx, up_tile_,
                                           static_cast<uint32_t>(cur_row_)));
          ++cur_row_;
        }
      }
      return Status::kSuccess;
    }));
    if (cur_row_ >= up_tile_.Size()) {
      have_up_tile_ = false;
    }
    if (up_sel_.empty()) continue;

    TileView p_out;
    TileView l_out;
    TileView b_out;
    std::vector<TileColumnView> b_cols;
    if (pw > 0) {
      RETURN_IF_FAIL(TileView::GatherInto(up_tile_, up_sel_, arena, &p_out,
                                          probe_slot_ids_,
                                          /*copy_strings=*/true,
                                          /*preserve_dict=*/true));
    }
    if (lw > 0) {
      RETURN_IF_FAIL(TileView::GatherInto(up_tile_, up_sel_, arena, &l_out,
                                          lookup_slot_ids_,
                                          /*copy_strings=*/true,
                                          /*preserve_dict=*/true));
    }
    if (!needed_build_cols_.empty()) {
      if (up_use_tuple_) {
        const std::optional<std::span<const size_t>> proj =
            inner_output_slots_.empty()
                ? std::nullopt
                : std::optional<std::span<const size_t>>(needed_build_cols_);
        RETURN_IF_FAIL(jc.build_tuples->GatherRowsToTile(
            build_ptrs_, arena, &b_out, proj, /*copy_strings=*/true));
      } else {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          b_cols.reserve(needed_build_cols_.size());
          for (const size_t bcol : needed_build_cols_) {
            const TileColumnView& sc = jc.build_tile->Col(bcol);
            if (CanGatherDhjFixed8(sc, *jc.build_tile)) {
              ASSIGN_OR_RETURN(TileColumnView, col,
                               GatherDhjFixed8WithCodec(sc, build_sel_, arena,
                                                        row_ref_gather_codec_));
              b_cols.push_back(col);
            } else {
              ASSIGN_OR_RETURN(
                  TileColumnView, col,
                  TileView::GatherColumnPreservingDict(
                      sc, build_sel_.data(),
                      static_cast<uint32_t>(build_sel_.size()), arena,
                      /*copy_strings=*/true));
              b_cols.push_back(col);
            }
          }
          return Status::kSuccess;
        }));
      }
    }
    auto build_col_at = [&](size_t idx) -> const TileColumnView& {
      return up_use_tuple_ ? b_out.Col(idx) : b_cols[idx];
    };
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      std::vector<TileColumnView> out_cols;
      if (inner_output_slots_.empty()) {
        out_cols.reserve(pw + bw + lw);
        for (size_t c = 0; c < pw; ++c) out_cols.push_back(p_out.Col(c));
        for (size_t c = 0; c < bw; ++c) out_cols.push_back(build_col_at(c));
      } else {
        out_cols.reserve(inner_output_slots_.size() + lw);
        for (const size_t s : inner_output_slots_) {
          if (s < pw) {
            out_cols.push_back(p_out.Col(s));
          } else {
            out_cols.push_back(build_col_at(build_col_remap_[s - pw]));
          }
        }
      }
      for (size_t c = 0; c < lw; ++c) out_cols.push_back(l_out.Col(c));
      out->Reset();
      out->SetColumns(static_cast<uint32_t>(up_sel_.size()),
                      std::move(out_cols));
      return Status::kSuccess;
    }));
    state_->rows_expanded.fetch_add(out->Size(), std::memory_order_relaxed);
    return true;
  }
}

void OocDhjExpandSource::RenderTree(std::ostream& out, int indent,
                                    bool is_dump) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << label_ << " (DHJ) domain.expand";
  if (state_) {
    out << " rows_before_expand="
        << state_->rows_before_expand.load(std::memory_order_relaxed)
        << " rows_expanded="
        << state_->rows_expanded.load(std::memory_order_relaxed);
  }
  out << "\n";
  if (upstream_) {
    if (is_dump) {
      upstream_->DumpExplain(out, indent + 2);
    } else {
      upstream_->Explain(out, indent + 2);
    }
  }
}

void OocDhjExpandSource::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocDhjExpandSource::DumpExplain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

}  // namespace tinylamb
