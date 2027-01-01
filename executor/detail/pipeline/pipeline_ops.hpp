/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_OPS_HPP
#define TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_OPS_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include "common/query_grant.hpp"
#include "common/runtime_filter.hpp"
#include "executor/detail/batch_expression.hpp"
#include "executor/detail/high_program.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/pipeline_ir.hpp"
#include "executor/detail/scan_filter.hpp"
#include "executor/projection.hpp"
#include "executor/selection.hpp"
#include "expression/expression.hpp"
#include "expression/jit.hpp"
#include "expression/named_expression.hpp"
#include "expression/phys_type.hpp"
#include "table/full_scan_iterator.hpp"
#include "table/iterator.hpp"
#include "table/lstable_bridge.hpp"
#include "table/parachute.hpp"
#include "table/pax_chunk/pax_chunk.hpp"
#include "table/table.hpp"
#include "table/tlcs_file.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/row_block_codec.hpp"
#include "type/schema.hpp"

namespace tinylamb {

struct ExecutorChunkScratch;
class SharedTopKFence;

class EmptyPipelineSource final : public PipelineSource {
 public:
  StatusOr<bool> NextTile(PipelineContext* /*ctx*/, TileArena& /*arena*/,
                          TileView* out, size_t /*max_rows*/) override {
    out->Reset();
    return false;
  }
  [[nodiscard]] std::string Describe() const override { return "Empty"; }
};

// Streams a vector of self-contained (BufferPin-owned) TileViews with
// zero-copy whole-tile handoff and SliceInPlace sub-batch slicing.
// Single-owner rule: pass `grant_cache` when the tiles were allocated with
// `TileArenaBilling::kExternallyAccounted`; omit it when each tile's
// `BufferPin` already carries its own `TileArena::FreezeToPin()` charge.
class TileVectorSource final : public PipelineSource {
 public:
  explicit TileVectorSource(
      std::vector<TileView> tiles, std::string label = "TileVector",
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache =
          std::nullopt);

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return true;
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return total_rows_;
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    uint64_t bytes = 0;
    for (const auto& t : tiles_) {
      bytes += t.EstimateBytes();
    }
    return bytes;
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) override {
    return total_rows_ == 0 ? size_t{1} : std::max<size_t>(1, tiles_.size());
  }
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct alignas(64) WorkerCursor {
    size_t next_tile{0};
    size_t tile_idx{std::numeric_limits<size_t>::max()};
    uint32_t row_in_tile{0};
    bool finished{false};
  };

  void ReleaseResources();

  std::vector<TileView> tiles_;
  uint64_t total_rows_{0};
  size_t idx_{0};
  uint32_t row_in_tile_{0};
  size_t parallel_worker_count_{1};
  std::atomic<size_t> finished_workers_{0};
  std::vector<WorkerCursor> worker_cursors_;
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
};

class RowVectorSource final : public PipelineSource {
 public:
  explicit RowVectorSource(
      std::vector<Row> rows, std::string label = "RowVector",
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache =
          std::nullopt)
      : rows_(std::move(rows)),
        label_(std::move(label)),
        guard_(std::move(guard)),
        grant_cache_(std::move(grant_cache)) {}

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return true;
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return static_cast<uint64_t>(rows_.size());
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    if (rows_.empty()) return uint64_t{0};
    const size_t n = rows_.size();
    const size_t stride = n <= 4096 ? 1 : (n / 64);
    uint64_t sum = 0;
    size_t sampled = 0;
    for (size_t i = 0; i < n; i += stride) {
      sum += EstimateRowMemoryBytes(rows_[i]);
      ++sampled;
    }
    return stride == 1 ? sum
                       : static_cast<uint64_t>(
                             (static_cast<__uint128_t>(sum) * n) / sampled);
  }
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct alignas(64) WorkerCursor {
    size_t next_row{0};
    size_t end_row{0};
    bool finished{false};
  };

  void ReleaseResources();

  std::vector<Row> rows_;
  size_t idx_{0};
  size_t parallel_worker_count_{1};
  std::atomic<size_t> finished_workers_{0};
  std::vector<WorkerCursor> worker_cursors_;
  std::string label_;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache_;
};

class FilterOp;

// Immutable input blocks and optional window results share the same original
// row ordinals. Only the per-reader cursor changes during a pull.
class TupleCollectionSource final : public PipelineSource {
 public:
  struct WindowColumns {
    struct Column {
      ValueType type{};
      DecimalLayout decimal_layout{DecimalLayout::kNone};
      uint8_t decimal_scale{kUnspecifiedDecimalScale};
      std::vector<int64_t> ints;
      std::vector<double> dbls;
      std::vector<Decimal128Bits> decs128;
      std::vector<Numeric128> nums;
      std::vector<uint64_t> nulls;
    };
    QueryMemoryGrant::LocalBatchCache charge;
    std::vector<Column> columns;
  };

  explicit TupleCollectionSource(
      std::shared_ptr<const ooc::TupleDataCollection> collection,
      std::string label = "TupleCollection",
      std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard = std::nullopt,
      std::optional<QueryMemoryGrant::LocalBatchCache> charge = std::nullopt,
      std::optional<WindowColumns> window = std::nullopt);
  ~TupleCollectionSource() override;

  [[nodiscard]] size_t TotalColumnCount() const noexcept {
    return (collection_ ? collection_->Layout().ColumnCount() : size_t{0}) +
           (window_ ? window_->columns.size() : size_t{0});
  }
  [[nodiscard]] bool HasWindowColumns() const noexcept {
    return window_.has_value();
  }
  // F5: Fuses a downstream post-window/post-sort `FilterOp` (e.g. QUALIFY)
  // directly into `Pull`, evaluating the predicate on ONLY its referenced
  // columns before gathering surviving rows from `collection_` and `window_`.
  [[nodiscard]] bool TryAttachFusedQualifyFilter(
      std::shared_ptr<FilterOp> filter,
      PipelineSource* observed_source = nullptr);
  // F5: Prunes unreferenced columns when a downstream `ProjectOp` reads only a
  // strict subset of `[0, TotalColumnCount())`, filling dead slots with
  // zero-cost `kConst` NULL placeholders so downstream slot ordinals stay
  // exact.
  void SetLiveOutputColumns(std::vector<size_t> live_cols);
  [[nodiscard]] uint64_t FusedQualifySkippedRows() const noexcept {
    return fused_skipped_rows_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] bool HasFusedQualifyFilter() const noexcept {
    return fused_filter_ != nullptr;
  }

  [[nodiscard]] bool CanReset() const noexcept override { return true; }
  Status Open(PipelineContext* ctx) override;
  Status Reset(PipelineContext* ctx) override { return Open(ctx); }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return true;
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return collection_ != nullptr
               ? std::optional<uint64_t>(collection_->RowCount())
               : std::optional<uint64_t>(0);
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) override {
    if (collection_ == nullptr || collection_->BlockCount() == 0) {
      return size_t{1};
    }
    return collection_->BlockCount();
  }
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  struct alignas(64) WorkerCursor {
    size_t block_next{0};
    size_t block_end{0};
    size_t row_in_block{0};
    size_t ordinal{0};
  };
  StatusOr<bool> Pull(PipelineContext* ctx, WorkerCursor& cursor,
                      FilterOp* active_filter, TileArena& arena, TileView* out,
                      size_t max_rows) const;
  Status EmitLiveColumns(std::span<const uint8_t* const> emit_rows, size_t base,
                         std::span<const uint32_t> rel_sel, bool all_rows,
                         uint32_t out_rows, TileArena& arena,
                         TileView* out) const;

  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard_;
  std::optional<QueryMemoryGrant::LocalBatchCache> charge_;
  std::shared_ptr<const ooc::TupleDataCollection> collection_;
  std::optional<WindowColumns> window_;
  std::shared_ptr<FilterOp> fused_filter_;
  PipelineSource* observed_source_{nullptr};
  std::vector<size_t> filter_tuple_cols_;
  std::vector<size_t> filter_win_cols_;
  bool has_live_cols_{false};
  std::vector<size_t> live_tuple_cols_;
  std::vector<size_t> live_win_cols_;
  mutable std::atomic<uint64_t> fused_skipped_rows_{0};
  std::unique_ptr<FilterOp> serial_filter_;
  std::vector<std::unique_ptr<FilterOp>> worker_filters_;
  WorkerCursor serial_;
  std::vector<WorkerCursor> worker_cursors_;
  std::string label_;
};

struct GuardedStageKernel {
  struct SlotBound {
    ValueType type{ValueType::kNull};
    int64_t lo{0};
    int64_t hi{0};
    double dlo{0.0};
    double dhi{0.0};
    bool no_null{false};
    bool active{false};
  };
  struct FrameGuardSpec {
    std::vector<SlotBound> bounds;
    std::vector<int64_t> frame_literals;
    // Per-slot `Proven<bool>(true)` NOT NULL requirements supplied via
    // `StageInputGuards::not_null` (1 = required non-null; 0 = unconstrained).
    std::vector<uint8_t> not_null;
  };
  std::vector<SlotBound> bounds;
  std::vector<int64_t> frame_literals;
  std::vector<uint8_t> not_null;
  JitInt64Kernels kernel;
};

enum class StageGuardCapability : uint8_t {
  kNone = 0,
  kFlatNarrowOnly = 1,
  kGeneral = 2,
};

[[nodiscard]] StageGuardCapability ComputeStageGuardCapability(
    const LambScalar& program, bool is_selection) noexcept;

struct EncodedStageCache {
  static constexpr size_t kMaxEncodedInputs = 32;
  static constexpr size_t kMaxEncodedRfs = StageProgram::kMaxEncodedRfs;
  static constexpr size_t kMaxSlots = 8;
  struct Slot {
    std::once_flag claim;
    std::array<StageProgram::EncodedReadSpec, kMaxEncodedInputs> specs{};
    std::array<StageProgram::EncodedRfSpec, kMaxEncodedRfs> rf_specs{};
    size_t spec_count{0};
    uint8_t rf_count{0};
    bool has_active_mask{false};
    std::atomic<size_t> rows{0};
    std::atomic<bool> lookup_done{false};
    std::atomic<bool> promoted{false};
    std::once_flag promote;
    std::optional<JitEncodedStage> kernel;
    std::atomic<bool> guarded_lookup_done{false};
    std::atomic<bool> guarded_promoted{false};
    std::once_flag promote_guarded;
    GuardedStageKernel::FrameGuardSpec guard_spec;
    std::optional<JitEncodedStage> guarded_kernel;
  };
  StageGuardCapability guard_cap{StageGuardCapability::kGeneral};
  mutable std::array<Slot, kMaxSlots> slots;
  [[nodiscard]] Slot* FindOrClaim(
      std::span<const StageProgram::EncodedReadSpec> specs,
      std::span<const StageProgram::EncodedRfSpec> rf_specs = {},
      bool has_active_mask = false) const;
};

// One promotion per activation and input layout. Only immutable generated
// code is shared. Input pointers and output rows belong to the caller.
struct LambSelectionKernel {
  std::atomic<size_t> rows{};
  std::atomic<bool> lookup_done{false};
  std::atomic<bool> promoted{false};
  std::once_flag promote;
  std::optional<JitInt64Kernels> kernel;
  // Lazily allocated only when a packed kDec64/kDec128 chunk is observed;
  // variants share `rows` so warmup progress carries across layout changes.
  std::once_flag init_decimal;
  std::unique_ptr<LambDecimalKernelCache> decimal_kernels;
  // Lazily allocated when encoded-domain JIT is probed (SelectStageRows /
  // TryFilterRunAligned); shares `rows` with flat selection warmup.
  std::once_flag init_encoded;
  std::unique_ptr<EncodedStageCache> encoded_kernels;
};

struct MultiFrameGuardedKernel {
  std::vector<GuardedStageKernel::FrameGuardSpec> frames;
  JitInt64Kernels kernel;
};

[[nodiscard]] inline bool TileHasZoneMaps(const TileView& tile) noexcept {
  for (size_t c = 0; c < tile.ColumnCount(); ++c) {
    if (tile.ZoneMapAt(c) != nullptr) return true;
  }
  return false;
}

[[nodiscard]] inline bool TileSelectionHasNullRowIndex(
    const TileView& input) noexcept {
  if (!input.HasSelection()) return false;
  const uint32_t* sel = input.SelectionData();
  const uint32_t n = input.Size();
  for (uint32_t i = 0; i < n; ++i) {
    if (sel[i] == kNullRowIndex) return true;
  }
  return false;
}

[[nodiscard]] inline bool TileColumnIsGuaranteedNonNull(
    const TileView& input, size_t col_slot, bool sel_has_null_row) noexcept {
  if (sel_has_null_row || input.PhysicalSize() == 0 ||
      col_slot >= input.ColumnCount()) {
    return false;
  }
  const TileColumnView& col = input.Col(col_slot);
  if (col.phys_rows != input.PhysicalSize() ||
      col.logical_type == ValueType::kNull ||
      col.encoding == TileEncoding::kRowRef ||
      (col.encoding == TileEncoding::kConst &&
       (col.const_is_null || col.data == nullptr))) {
    return false;
  }
  if (col.null_count != 0 || col.null_bm != nullptr) {
    return false;
  }
  if (col.encoding == TileEncoding::kRle &&
      col.meta.rle.run_null_bm != nullptr) {
    return false;
  }
  return true;
}

[[nodiscard]] bool BatchSatisfiesGuardedStage(
    const TileView& input, std::span<const size_t> slot_inputs,
    std::span<const int64_t> literals, const GuardedStageKernel& gs);

[[nodiscard]] bool BatchSatisfiesFrameGuards(
    const TileView& input,
    std::span<const std::span<const size_t>> frame_inputs,
    std::span<const std::span<const int64_t>> frame_literals,
    std::span<const GuardedStageKernel::FrameGuardSpec> specs);

void TryBuildGuardedStage(const TileView& input,
                          const LambProjectionStage::Bound& stage,
                          const StageProgram* sp, bool is_selection,
                          bool compile_on_miss, const JitCompileSink& sink,
                          std::optional<GuardedStageKernel>* out);

[[nodiscard]] bool GuardsSatisfyFrameGuardSpec(
    const StageInputGuards& guards,
    const GuardedStageKernel::FrameGuardSpec& spec);

[[nodiscard]] bool BuildFrameGuardSpecFromGuards(
    const StageInputGuards& guards, GuardedStageKernel::FrameGuardSpec* out);

[[nodiscard]] bool CollectFrameInputGuards(
    const TileView& input, const LambProjectionStage::Bound& bound,
    bool is_selection, std::vector<ZoneMap>* zm_storage,
    std::vector<Guard<const ZoneMap*>>* g_zms,
    GuardedStageKernel::FrameGuardSpec* spec, StageInputGuards* guard_out,
    bool* unlocks_fact_out);

// Success returns whether the stage kernel ran (native LLVM or Tier C0). Both
// modes produce logical positions; `*ran_native_out` is set true only when
// native LLVM actually executed.
StatusOr<bool> SelectStageRows(
    PipelineContext* ctx, const TileView& input, const Schema& schema,
    const LambProjectionStage::Bound& filter, LambSelectionKernel& binding,
    size_t threshold, std::vector<uint32_t>& rows,
    const StageProgram* stage_program = nullptr,
    const JitInt64Kernels* precompiled_kernel = nullptr,
    bool* ran_native_out = nullptr);

// Estimates cache-footprint bytes per logical row for L5a tile sizing (min 16).
[[nodiscard]] size_t EstimateSchemaRowBytes(const Schema& schema) noexcept;

// Lock-free morsel-driven parallel table scan source (`PIPE-02`).
class ParallelTableScanSource final : public PipelineSource {
 public:
  struct DictCodeOkEntry {
    uint64_t dict_id{0};
    uint64_t gen{0};
    uint32_t clause_idx{0};
    uint32_t pred_idx{0};
    uint8_t kind{0};  // 0=compare, 1=in_set, 2=like
    std::array<uint8_t, 256> code_ok{};
  };
  struct PaxPackedCacheEntry {
    const uint8_t* data{nullptr};
    size_t size{0};
    size_t cursor{0};
    bool all_for_bp{false};
    PaxPackedIndex index;
  };
  struct PaxNumericScratch {
    static constexpr size_t kMaxCachedCols = 4;
    static constexpr size_t kMaxTotalCachedBytes = size_t{2} << 20;  // 2 MiB

    struct Entry {
      const LSTablePageBlock* block_ptr{nullptr};
      const PaxNativeBlock* pax_native{nullptr};
      const uint8_t* bytes_data{nullptr};
      size_t bytes_size{0};
      uint32_t row_count{0};
      slot_t col_slot{0};
      ValueType type{ValueType::kNull};
      bool is_unsigned{false};
      bool valid{false};
      uint64_t last_use{0};
      size_t charged_bytes{0};
      std::vector<int64_t> data;
    };

    PaxNumericScratch() noexcept = default;
    PaxNumericScratch(const PaxNumericScratch&) = delete;
    PaxNumericScratch& operator=(const PaxNumericScratch&) = delete;
    PaxNumericScratch(PaxNumericScratch&& other) noexcept
        : entries(std::move(other.entries)),
          grant_cache(std::move(other.grant_cache)),
          bound_grant(std::exchange(other.bound_grant, nullptr)),
          store_ptr(std::exchange(other.store_ptr, nullptr)),
          active_block_idx(std::exchange(other.active_block_idx,
                                         std::numeric_limits<size_t>::max())),
          clock(std::exchange(other.clock, 0)) {
      other.grant_cache.reset();
      for (size_t i = 0; i < kMaxCachedCols; ++i) {
        other.InvalidateEntry(i);
        other.entries[i].charged_bytes = 0;
      }
    }
    PaxNumericScratch& operator=(PaxNumericScratch&& other) noexcept {
      if (this != &other) {
        ReleaseAll();
        entries = std::move(other.entries);
        grant_cache = std::move(other.grant_cache);
        bound_grant = std::exchange(other.bound_grant, nullptr);
        store_ptr = std::exchange(other.store_ptr, nullptr);
        active_block_idx = std::exchange(other.active_block_idx,
                                         std::numeric_limits<size_t>::max());
        clock = std::exchange(other.clock, 0);
        other.grant_cache.reset();
        for (size_t i = 0; i < kMaxCachedCols; ++i) {
          other.InvalidateEntry(i);
          other.entries[i].charged_bytes = 0;
        }
      }
      return *this;
    }
    ~PaxNumericScratch() { ReleaseAll(); }

    void BindGrant(QueryMemoryGrant* grant) noexcept {
      if (grant == bound_grant) {
        return;
      }
      ReleaseAll();
      bound_grant = grant;
      if (grant != nullptr) {
        grant_cache.emplace(grant, /*refill_bytes=*/0);
      }
    }

    void InvalidateEntry(size_t slot) noexcept {
      Entry& e = entries[slot];
      e.valid = false;
      e.block_ptr = nullptr;
      e.pax_native = nullptr;
      e.bytes_data = nullptr;
      e.bytes_size = 0;
      e.row_count = 0;
      e.col_slot = 0;
      e.type = ValueType::kNull;
      e.is_unsigned = false;
    }

    void ResetForBlock(const LSTableStore* store, size_t block_idx) noexcept {
      if (store == store_ptr && block_idx == active_block_idx) {
        return;
      }
      for (size_t i = 0; i < kMaxCachedCols; ++i) {
        InvalidateEntry(i);
      }
      store_ptr = store;
      active_block_idx = block_idx;
    }

    [[nodiscard]] size_t SlotCapBytes(size_t slot) const noexcept {
      return entries[slot].data.capacity() * sizeof(int64_t);
    }

    [[nodiscard]] size_t TotalCapBytes() const noexcept {
      size_t total = 0;
      for (size_t i = 0; i < kMaxCachedCols; ++i) {
        total += SlotCapBytes(i);
      }
      return total;
    }

    void ReleaseSlot(size_t slot) noexcept {
      InvalidateEntry(slot);
      Entry& e = entries[slot];
      std::vector<int64_t>().swap(e.data);
      if (e.charged_bytes > 0) {
        if (grant_cache.has_value()) {
          grant_cache->Release(e.charged_bytes);
        }
        e.charged_bytes = 0;
      }
    }

    void ReleaseAll() noexcept {
      for (size_t i = 0; i < kMaxCachedCols; ++i) {
        ReleaseSlot(i);
      }
      grant_cache.reset();
      bound_grant = nullptr;
      store_ptr = nullptr;
      active_block_idx = std::numeric_limits<size_t>::max();
    }

    [[nodiscard]] const int64_t* FindCached(
        const LSTablePageBlock& block, slot_t col_slot,
        const LSTableColumnBlock& cb) const noexcept;
    [[nodiscard]] StatusOr<const int64_t*> GetOrDecode(
        const LSTablePageBlock& block, slot_t col_slot,
        const LSTableColumnBlock& cb);

    std::array<Entry, kMaxCachedCols> entries{};
    std::optional<QueryMemoryGrant::LocalBatchCache> grant_cache;
    QueryMemoryGrant* bound_grant{nullptr};
    const LSTableStore* store_ptr{nullptr};
    size_t active_block_idx{std::numeric_limits<size_t>::max()};
    uint64_t clock{0};
  };

  ParallelTableScanSource(
      const Table* table, Schema output_schema,
      std::optional<std::vector<slot_t>> projection = std::nullopt,
      std::vector<IntegerPeekCompare> peek_compares = {},
      size_t pages_per_morsel = 8, bool explain_as_parallel = true,
      std::optional<uint64_t> estimated_rows = std::nullopt,
      std::string label = "FullScan");
  ParallelTableScanSource(const ParallelTableScanSource&) = delete;
  ParallelTableScanSource& operator=(const ParallelTableScanSource&) = delete;
  ParallelTableScanSource(ParallelTableScanSource&&) = delete;
  ParallelTableScanSource& operator=(ParallelTableScanSource&&) = delete;
  ~ParallelTableScanSource() override = default;
  StatusOr<bool> PrepareMultiplicity(PipelineContext*) override;
  StatusOr<bool> PullTile(PipelineContext* ctx, std::optional<size_t> worker,
                          TileArena& arena, TileView* out, size_t limit,
                          PipelineWeights* weights) override;
  [[nodiscard]] bool EmitsUncollatedVarchar(
      slot_t slot) const noexcept override {
    if (!table_ || slot >= EmitColumnCount()) return false;
    const auto physical = TableColumnSlot(EmitToReadSlot(slot));
    const auto& schema = table_->GetSchema();
    if (physical >= schema.ColumnCount()) return false;
    const auto& col = schema.GetColumn(physical);
    return col.Type() == ValueType::kVarChar && col.GetCollation() == 0;
  }
  bool BindOutputColumns(const std::vector<size_t>& slots,
                         size_t input_width) override;

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return true;
  }
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return true;
  }
  Status Open(PipelineContext* ctx) override;
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override;
  [[nodiscard]] bool CanReset() const noexcept override { return true; }
  Status Reset(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override;
  void ReleaseParallelWorker(size_t worker_id) noexcept override;

  [[nodiscard]] bool HasRuntimeFilterDependency() const noexcept override {
    return !runtime_filters_.empty() || !varchar_runtime_filters_.empty() ||
           !composite_runtime_filters_.empty();
  }
  bool AttachRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
      ValueType type) override;
  bool AttachCompositeRuntimeFilter(
      const std::shared_ptr<const RuntimeFilterGroup>& group,
      const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
      const std::vector<bool>& case_insensitive) override;
  [[nodiscard]] std::optional<uint64_t> TryExactUnfilteredRowCount(
      PipelineContext* ctx) const override;
  [[nodiscard]] std::optional<ExactColumnAggSummary>
  TryExactUnfilteredColumnSummary(PipelineContext* ctx, slot_t output_col,
                                  CodecAggKind kind) const override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return estimated_rows_;
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override;
  [[nodiscard]] std::string Describe() const override { return label_; }
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;

  // Attaches a compiled worker-safe row filter (same contract as
  // ParallelScan::SetRowFilter). Must be called before Open/OpenParallel.
  void SetRowFilter(std::vector<Expression> conjuncts,
                    relational_detail::CompiledScanFilter filter,
                    relational_detail::WorkerScanFilterPrograms programs);
  void ClearRowFilter() noexcept;
  [[nodiscard]] bool HasRowFilter() const noexcept {
    return row_filter_ != nullptr;
  }
  [[nodiscard]] static Status BuildPinnedVarcharSlicesForTest(
      const TlcsFile::DecodedColumnChunk& chunk,
      const LSTableColumnDictionary* fallback_dict, uint32_t r0, uint32_t take,
      const uint64_t* null_bm, TileArena& arena, StringSlice** slices_out);
  [[nodiscard]] bool ExplainAsParallel() const noexcept {
    return explain_as_parallel_;
  }
  void SetCapturePositions(bool capture) noexcept {
    capture_positions_ = capture;
  }
  void SetSearchIndexHint(size_t search_index_pos, std::string query,
                          bool exact) {
    if (!emit_slots_.empty()) return;
    search_hint_ = SearchHint{.index_pos = search_index_pos,
                              .query = std::move(query),
                              .exact = exact};
  }
  void SetTopKFence(std::shared_ptr<SharedTopKFence> fence, slot_t output_col,
                    bool ascending, bool nulls_first, ValueType type) noexcept {
    if (!table_ || output_col >= EmitColumnCount()) return;
    top_k_fence_ = std::move(fence);
    top_k_fence_output_col_ = static_cast<slot_t>(EmitToReadSlot(output_col));
    top_k_fence_ascending_ = ascending;
    top_k_fence_nulls_first_ = nulls_first;
    top_k_fence_type_ = type;
    if (top_k_fence_ != nullptr) NoteRuntimeFilterAttached();
  }
  struct ParachuteScanSpec {
    slot_t child_fk_col{0};
    const Table* parent_table{nullptr};
    page_id_t parent_first_pid{0};
    slot_t parent_pk_col{0};
    slot_t parent_attr_col{0};
    bool fk_is_unsigned{false};
    bool pk_is_unsigned{false};
    bool attr_is_unsigned{false};
    std::vector<ParachutePredicate> predicates;
  };
  void AddParachuteFilterSpec(ParachuteScanSpec spec);
  [[nodiscard]] const std::vector<IntegerPeekCompare>& PeekCompares()
      const noexcept {
    return peek_compares_;
  }
  [[nodiscard]] const std::vector<Expression>& RowFilterConjuncts()
      const noexcept {
    return row_filter_conjuncts_;
  }
  [[nodiscard]] const Schema& OutputSchema() const noexcept {
    return output_schema_;
  }
  [[nodiscard]] slot_t OutputToTableSlot(size_t output_col) const noexcept {
    return TableColumnSlot(output_col);
  }
  [[nodiscard]] const Table* TablePtr() const noexcept { return table_; }
  [[nodiscard]] const std::optional<std::vector<slot_t>>& ProjectionSlots()
      const noexcept {
    return projection_;
  }
  [[nodiscard]] bool CanCoExecuteBaseScan() const noexcept {
    return table_ != nullptr && !opened_ && !HasRuntimeFilterDependency() &&
           !search_hint_.has_value() && top_k_fence_ == nullptr &&
           parachute_specs_.empty();
  }
  [[nodiscard]] const std::vector<size_t>& EmitSlots() const noexcept {
    return emit_slots_;
  }
  [[nodiscard]] bool CapturesPositions() const noexcept {
    return capture_positions_;
  }
  // S10: strictly worker-local L0 adaptive ordering for G4-commutable Total
  // scan predicates and runtime filters, plus Bitmask <-> RowList switching.
  // Never written back to shared catalog or cached IR.
  struct AdaptiveClusterState {
    static constexpr size_t kMaxSimple = 16;
    static constexpr size_t kMaxRf = 8;
    static constexpr size_t kMaxVarcharRf = 7;
    static constexpr size_t kMaxCompositeRf = 7;
    static constexpr uint64_t kReevalStride = 16;
    static constexpr uint64_t kDecayThreshold = 65536;
    struct Entry {
      uint8_t idx{0};
      uint8_t cost{1};
      uint64_t seen{0};
      uint64_t rejected{0};
    };
    std::array<Entry, kMaxSimple> simple{};
    size_t simple_count{0};
    uint64_t simple_batches{0};
    std::array<Entry, kMaxRf> rf{};
    size_t rf_count{0};
    uint64_t rf_batches{0};
    std::array<uint8_t, kMaxRf> rf_order{};
    size_t rf_order_count{0};
    uint64_t rf_order_batches{0};
    std::array<uint8_t, kMaxVarcharRf> vf_order{};
    size_t vf_order_count{0};
    uint64_t vf_order_batches{0};
    std::array<uint8_t, kMaxCompositeRf> cf_order{};
    size_t cf_order_count{0};
    uint64_t cf_order_batches{0};
    bool prefer_bitmask{false};
    bool repr_initialized{false};
    uint64_t sel_seen{0};
    uint64_t sel_kept{0};
    uint64_t sel_batches{0};
  };
  [[nodiscard]] bool TryFilterLSTableBlockSimpleForTest(
      const LSTablePageBlock& block, uint32_t r0, size_t take,
      std::vector<uint32_t>* out_sel) const {
    return TryFilterLSTableBlockSimple(block, r0, take, out_sel);
  }
  [[nodiscard]] static Status GatherTileThroughScanWriterForTest(
      const Schema& schema, const TileView& src, std::span<const uint32_t> sel,
      TileArena& arena, TileView* out);
  [[nodiscard]] Status FilterTileRowsForTest(
      PipelineContext* ctx, const TileView& tile,
      std::vector<uint32_t>* out_sel,
      AdaptiveClusterState* adaptive = nullptr) const;
  [[nodiscard]] std::vector<slot_t> RuntimeFilterColumnsForTest() const;
  [[nodiscard]] std::vector<slot_t> VarcharRuntimeFilterColumnsForTest() const;
  [[nodiscard]] std::vector<std::vector<slot_t>>
  CompositeRuntimeFilterColumnsForTest() const;
  [[nodiscard]] size_t WorkerTlcsPinCountForTest(
      size_t worker_id) const noexcept;
  [[nodiscard]] uint64_t EncodedRfFusedBatchesForTest() const noexcept {
    return encoded_rf_fused_batches_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t EncodedActiveMaskBatchesForTest() const noexcept {
    return encoded_active_mask_batches_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] StatusOr<bool> TryFilterPackedColumnsForTest(
      PipelineContext* ctx, std::span<const LSTableColumnBlock* const> columns,
      uint32_t r0, size_t& take, std::vector<uint32_t>* out_sel,
      const LSTablePageBlock* rf_block, const uint64_t* active_mask,
      uint64_t* fused_rf_mask_out) const {
    return TryFilterPackedColumns(ctx, columns, r0, take, out_sel, nullptr,
                                  rf_block, active_mask, fused_rf_mask_out);
  }

 private:
  struct IntRuntimeFilterEntry {
    std::shared_ptr<const RuntimeFilterGroup> group;
    slot_t table_col{0};
    slot_t output_col{0};
    ValueType type{ValueType::kNull};
  };
  struct LSTableSlice {
    size_t block_idx{0};
    uint32_t row_begin{0};
    uint32_t row_end{0};
  };
  struct alignas(64) WorkerState {
    size_t next_morsel{0};
    size_t lstable_block_idx{0};
    size_t lstable_block_next{0};
    size_t lstable_block_end{0};
    uint32_t lstable_row_cursor{0};
    uint32_t lstable_row_end{0};
    bool has_lstable_block{false};
    bool lstable_started{false};
    bool lstable_mvcc_fallback{false};
    std::optional<Iterator> iter;
    TypedCellBatch typed_batch;
    // Single transient 1-batch pre-filter decode scratch (ADR-0004 §3/§5).
    TileArena typed_arena{nullptr, TileArenaBilling::kExternallyAccounted};
    TileView typed_tile;
    std::vector<uint32_t> filter_sel;
    std::vector<DictCodeOkEntry> dict_code_ok_cache;
    std::vector<PaxPackedCacheEntry> pax_packed_cache;
    PaxNumericScratch pax_num_scratch;
    size_t pax_packed_block_idx{std::numeric_limits<size_t>::max()};
    const LSTableStore* pax_packed_store{nullptr};
    uint64_t pax_rf_skip_mask{0};
    void ResetPaxPackedCache() noexcept {
      pax_packed_cache.clear();
      pax_packed_block_idx = std::numeric_limits<size_t>::max();
      pax_packed_store = nullptr;
      pax_rf_skip_mask = 0;
    }
    size_t lazy_block_idx{std::numeric_limits<size_t>::max()};
    const LSTableStore* lazy_store{nullptr};
    LSTablePageBlock lazy_block;
    std::vector<uint8_t> lazy_col_resolved;
    std::vector<BufferPin> lazy_transient_pins;
    bool has_lazy_transient_pins{false};
    void ResetLazyBlockCache() noexcept {
      if (lazy_store == nullptr && !has_lazy_transient_pins &&
          lazy_col_resolved.empty()) {
        return;
      }
      for (LSTableColumnBlock& cb : lazy_block.columns.Stored()) {
        cb = {};
      }
      lazy_block.slots.clear();
      lazy_col_resolved.clear();
      lazy_transient_pins.clear();
      has_lazy_transient_pins = false;
      lazy_block_idx = std::numeric_limits<size_t>::max();
      lazy_store = nullptr;
    }
    std::optional<relational_detail::WorkerScanFilterPrograms::Cursor>
        filter_cursor;
    std::string tuple_buf;
    uint64_t top_k_fence_version{0};
    bool top_k_fence_has{false};
    std::vector<Value> top_k_fence_values;
    struct LSTableSlice {
      size_t block_idx{0};
      uint32_t begin{0};
      uint32_t end{0};
    };
    std::vector<LSTableSlice> replay_lstable_slices;
    // Columnar staging buffer for selective typed scan batches (< 512 rows) so
    // rows stay columnar (zero RowAt) and survive a failed caller-arena pull.
    TileArena pending_tile_arena{nullptr,
                                 TileArenaBilling::kExternallyAccounted};
    TileView pending_tile;
    TileBuilder pending_tile_builder;
    uint32_t pending_tile_cursor{0};
    StagedRowTileBuffer pending_rows;
    size_t pending_typed_count{0};
    bool pending_typed_project{false};
    TlcsFile::MmapReadContext tlcs_read_ctx;
    uint32_t tlcs_block_idx{0};
    uint32_t tlcs_block_next{0};
    uint32_t tlcs_block_end{0};
    uint32_t tlcs_row_cursor{0};
    uint32_t tlcs_row_count{0};
    uint32_t tlcs_row_end{0};
    bool has_tlcs_block{false};
    bool tlcs_started{false};
    std::vector<std::shared_ptr<TlcsFile::BufferPin>> tlcs_pins;
    std::vector<std::shared_ptr<TlcsFile::PinnedForBpBlock>> tlcs_forbp_pins;
    void ResetTlcsState(bool release_context = false) noexcept {
      if (release_context) {
        std::vector<std::shared_ptr<TlcsFile::BufferPin>>().swap(tlcs_pins);
        std::vector<std::shared_ptr<TlcsFile::PinnedForBpBlock>>().swap(
            tlcs_forbp_pins);
        tlcs_block_next = 0;
        tlcs_block_end = 0;
        tlcs_started = false;
        tlcs_read_ctx = {};
      } else {
        tlcs_pins.clear();
        tlcs_forbp_pins.clear();
      }
      tlcs_block_idx = 0;
      tlcs_row_cursor = 0;
      tlcs_row_count = 0;
      tlcs_row_end = 0;
      has_tlcs_block = false;
    }
    std::vector<uint32_t> parachute_sel;
    std::vector<uint32_t> parachute_intersect;
    size_t last_packed_kept{0};
    size_t last_packed_taken{0};
    AdaptiveClusterState pred_order;
    bool eof{false};
  };

  [[nodiscard]] size_t OutputColumnCount() const noexcept {
    return projection_.has_value() ? projection_->size()
                                   : table_->GetSchema().ColumnCount();
  }
  [[nodiscard]] slot_t TableColumnSlot(size_t output_col) const noexcept {
    return projection_.has_value() ? (*projection_)[output_col]
                                   : static_cast<slot_t>(output_col);
  }
  [[nodiscard]] size_t EmitColumnCount() const noexcept {
    return emit_slots_.empty() ? OutputColumnCount() : emit_slots_.size();
  }
  [[nodiscard]] size_t EmitToReadSlot(size_t emit_col) const noexcept {
    return emit_slots_.empty() ? emit_col : emit_slots_[emit_col];
  }
  [[nodiscard]] const Schema& EmitSchema() const noexcept {
    return emit_slots_.empty() ? output_schema_ : emit_schema_;
  }
  [[nodiscard]] bool HasRuntimeFilters() const noexcept {
    return !runtime_filters_.empty() || !varchar_runtime_filters_.empty() ||
           !composite_runtime_filters_.empty();
  }
  [[nodiscard]] bool RejectedByIntegerMembership(
      const Transaction& txn) const noexcept;
  [[nodiscard]] Status PrepareMorsels(PipelineContext* ctx);
  void PrepareLSTableStore(Transaction& txn);
  [[nodiscard]] bool CanUseLSTableFastPath(
      const Transaction& txn) const noexcept;
  [[nodiscard]] bool CanUseTlcsPinFastPath(
      const TlcsFile& file, const Transaction& txn) const noexcept;
  struct ScanTileWriter;
  [[nodiscard]] Status FilterTileRows(PipelineContext* ctx,
                                      const TileView& tile,
                                      WorkerState* w) const;
  [[nodiscard]] Status AppendLSTableBlockSlice(
      const LSTablePageBlock& block, uint32_t r0, size_t take,
      ScanTileWriter* dst, bool emit_only = false,
      std::vector<PaxPackedCacheEntry>* pax_cache = nullptr,
      std::span<const BufferPin> col_pins = {}) const;
  [[nodiscard]] Status AppendLSTableBlockGather(
      const LSTablePageBlock& block, uint32_t r0,
      const std::vector<uint32_t>& rel_sel, ScanTileWriter* dst,
      bool emit_only = false,
      std::vector<PaxPackedCacheEntry>* pax_cache = nullptr,
      std::span<const BufferPin> col_pins = {}) const;
  template <bool IsGather>
  [[nodiscard]] Status AppendLSTableBlockRows(
      const LSTablePageBlock& block, uint32_t r0, size_t count,
      const uint32_t* rel_sel, ScanTileWriter* dst, bool emit_only = false,
      std::vector<PaxPackedCacheEntry>* pax_cache = nullptr,
      std::span<const BufferPin> col_pins = {}) const;
  [[nodiscard]] Status ResolveWorkerLSTableColumn(
      PipelineContext* ctx, WorkerState* w, size_t bi, slot_t tc,
      std::optional<ValueType> expected_type = std::nullopt) const;
  [[nodiscard]] std::span<const slot_t> CompressedFilterColumns() const;
  [[nodiscard]] StatusOr<bool> TryFilterPackedColumns(
      PipelineContext* ctx, std::span<const LSTableColumnBlock* const> columns,
      uint32_t r0, size_t& take, std::vector<uint32_t>* out_sel,
      std::vector<PaxPackedCacheEntry>* pax_cache = nullptr,
      const LSTablePageBlock* rf_block = nullptr,
      const uint64_t* active_mask = nullptr,
      uint64_t* fused_rf_mask_out = nullptr) const;
  [[nodiscard]] StatusOr<bool> TryApplyEncodedRuntimeFilters(
      PipelineContext* ctx, const LSTablePageBlock& rf_block, uint32_t r0,
      size_t take, std::span<uint32_t> in_sel, uint32_t* out_sel_buf,
      size_t* out_sel_n, std::vector<PaxPackedCacheEntry>* pax_cache,
      const PaxNumericScratch* pax_num_scratch, uint64_t* fused_rf_mask_out,
      uint64_t* skip_block_mask_io = nullptr) const;
  [[nodiscard]] bool TryFilterLSTableBlockSimple(
      const LSTablePageBlock& block, uint32_t r0, size_t take,
      std::vector<uint32_t>* out_sel, PipelineContext* ctx = nullptr,
      AdaptiveClusterState* adaptive = nullptr) const;
  [[nodiscard]] std::optional<size_t> NextLSTableBlockForWorker(
      WorkerState* w, size_t total_blocks) const noexcept;
  enum class BlockState { kReady, kEnd, kUnsafe };
  [[nodiscard]] BlockState EnsureLSTableBlock(WorkerState* w,
                                              const Transaction* check_pages,
                                              bool use_parachute = false) const;
  void ClearActiveParachuteState() noexcept;
  [[nodiscard]] Status PrepareParachute(Transaction& txn);
  [[nodiscard]] bool ParachuteParentsStillVisible(
      const Transaction& txn) const noexcept;
  [[nodiscard]] bool ParachuteRejectsBlock(uint32_t block_idx) const noexcept;
  [[nodiscard]] bool ValidateParachuteForLSTable() const noexcept;
  [[nodiscard]] bool ValidateParachuteForTlcs(
      const TlcsFile& file) const noexcept;
  [[nodiscard]] bool ResolveFilterSlot(slot_t out_col,
                                       slot_t* tcol) const noexcept;
  void AttachFiltersToIterator(Iterator* iter) const;
  [[nodiscard]] Status OpenNextMorselIter(Transaction& txn,
                                          QueryMemoryGrant* grant,
                                          WorkerState* w);
  [[nodiscard]] bool CanReadRuns() const noexcept;
  [[nodiscard]] StatusOr<bool> NextTileLSTableFast(
      PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
      size_t max_rows, PipelineWeights* weights);
  [[nodiscard]] StatusOr<bool> NextTileTlcsPinFast(PipelineContext* ctx,
                                                   size_t worker_id,
                                                   TileArena& arena,
                                                   TileView* out,
                                                   size_t max_rows);
  [[nodiscard]] StatusOr<bool> NextTileWorker(
      PipelineContext* ctx, size_t worker_id, TileArena& arena, TileView* out,
      size_t max_rows, PipelineWeights* weights = nullptr);
  [[nodiscard]] Status PackTypedBatchToTile(TypedCellBatch* batch, size_t count,
                                            TileArena& arena,
                                            TileView* out) const;

  struct SearchHint {
    size_t index_pos{0};
    std::string query;
    bool exact{false};
  };

  const Table* table_{nullptr};
  Schema output_schema_;
  std::optional<std::vector<slot_t>> projection_;
  // Optional read_set / emit_set split when BindOutputColumns narrows a scan
  // that already has a bound row_filter_. Indices are strictly ascending
  // ordinals into output_schema_ (the read/filter layout).
  std::vector<size_t> emit_slots_;
  Schema emit_schema_{Schema("", {})};
  std::vector<IntegerPeekCompare> peek_compares_;
  std::vector<VarcharPeekCompare> varchar_peek_compares_;
  size_t base_peek_compare_count_{0};
  size_t pages_per_morsel_{8};
  bool explain_as_parallel_{true};
  bool typed_decode_ok_{false};
  bool capture_positions_{true};
  std::optional<uint64_t> estimated_rows_;
  std::string label_;

  std::mutex runtime_filter_mu_;
  std::vector<IntRuntimeFilterEntry> runtime_filters_;
  std::vector<VarcharRuntimeFilterEntry> varchar_runtime_filters_;
  std::vector<CompositeRuntimeFilterEntry> composite_runtime_filters_;

  std::vector<Expression> row_filter_conjuncts_;
  struct ScanPredicate {
    ScanPredicate(LambProjectionStage::Bound bound,
                  const ParallelTableScanSource& scan);
    LambProjectionStage::Bound cold;
    StageProgram stage_program{};
    size_t threshold{JitDefaultThresholdRows()};
    static constexpr size_t kMaxEncodedInputs =
        EncodedStageCache::kMaxEncodedInputs;
    StageGuardCapability guard_cap{StageGuardCapability::kGeneral};
    bool stage_jit_enabled{true};
    mutable LambSelectionKernel flat;
    mutable std::once_flag init_guarded;
    mutable std::atomic<bool> guarded_lookup_done{false};
    mutable std::atomic<bool> guarded_ready{false};
    mutable std::optional<GuardedStageKernel> guarded_stage;
    // Input ordinals are independent of projected and physical column slots.
    std::array<slot_t, kMaxJitCols> slots{};
    size_t slot_count{};
    std::vector<uint8_t> input_columns;
    // Only specialize observed layouts, with a fixed budget per predicate.
    mutable EncodedStageCache encoded;
    struct EncodedLookupResult {
      const JitEncodedStage* kernel{nullptr};
      bool below_threshold{false};
    };
    EncodedLookupResult BindEncoded(
        std::span<const StageProgram::EncodedReadSpec> specs, size_t rows,
        PipelineContext* ctx = nullptr,
        const StageInputGuards* guards = nullptr,
        const GuardedStageKernel::FrameGuardSpec* guard_spec = nullptr) const;
    struct PackedBinding {
      std::once_flag claim;
      std::array<JitPackedLayout, kMaxJitCols> layouts;
      LambSelectionKernel selection;
    };
    mutable std::array<PackedBinding, 4> compressed;
    const JitInt64Kernels* BindPacked(std::span<const JitPackedLayout> layouts,
                                      size_t rows,
                                      JitCompileSink jit_sink = {}) const;
  };
  std::optional<ScanPredicate> row_filter_batch_;
  std::unique_ptr<relational_detail::CompiledScanFilter> row_filter_;
  std::unique_ptr<relational_detail::WorkerScanFilterPrograms>
      row_filter_programs_;

  std::optional<TableLease> table_lease_;
  std::shared_ptr<const LSTableStore> lstable_store_;
  std::vector<uint64_t> lstable_dict_ids_;
  // Pin the page directory used for scheduling even when Open refreshes the
  // projected scan store. Only the row-chain fallback needs explicit lists.
  std::shared_ptr<const LSTableStore> morsel_store_;
  std::shared_ptr<const TlcsFile> morsel_tlcs_;
  [[nodiscard]] size_t MorselCount() const noexcept;
  [[nodiscard]] Status ResolveMorsel(size_t index,
                                     Table::ScanMorsel* out) const;
  std::vector<Table::ScanMorsel> morsels_;
  Status morsel_status_{Status::kSuccess};
  bool morsels_built_{false};
  bool rejected_by_membership_{false};
  bool use_full_scan_tlcs_{false};
  bool lstable_fast_path_{false};
  bool tlcs_pin_fast_path_{false};
  std::vector<uint64_t> tlcs_dict_ids_;
  size_t effective_morsel_pages_{8};
  std::vector<LSTableSlice> lstable_slices_;
  mutable std::atomic<size_t> next_lstable_block_{0};
  mutable std::atomic<size_t> next_tlcs_morsel_{0};
  uint32_t tlcs_slices_per_block_{1};
  relational_detail::ColumnarSnapshotGuard lstable_snapshot_{};
  txn_id_t lease_owner_{TableLease::kInvalidOwner};
  uint64_t lstable_snapshot_ts_{};
  std::optional<SearchHint> search_hint_;
  bool used_search_index_{false};
  std::vector<RowPosition> search_positions_;
  std::optional<QueryMemoryGrant::LocalBatchCache> search_positions_charge_;
  std::shared_ptr<SharedTopKFence> top_k_fence_;
  slot_t top_k_fence_output_col_{0};
  bool top_k_fence_ascending_{true};
  bool top_k_fence_nulls_first_{true};
  ValueType top_k_fence_type_{ValueType::kNull};
  struct ActiveParachuteFilter {
    size_t entry_idx{0};
    const Table* parent_table{nullptr};
    page_id_t parent_first_pid{0};
    uint64_t parent_layout_generation{0};
    ParachuteCompiledFilter filter;
  };
  std::vector<ParachuteScanSpec> parachute_specs_;
  // Declared before `parachute_index_` / vectors so destruction frees memory
  // before releasing the kColumnar charge.
  ProcessMemoryCharge parachute_charge_{MemoryPoolKind::kColumnar};
  std::shared_ptr<const ParachuteIndex> parachute_index_;
  std::vector<uint64_t> parachute_block_row_offsets_;
  std::vector<ActiveParachuteFilter> active_parachute_filters_;
  std::vector<std::pair<const ParachuteEntry*, const ParachuteCompiledFilter*>>
      parachute_filter_ptrs_;
  page_id_t parachute_tlcs_pid_{0};
  uint64_t parachute_tlcs_gen_{0};
  uint64_t parachute_total_rows_{0};
  bool parachute_has_row_codes_{false};
  bool parachute_active_{false};
  mutable std::atomic<uint64_t> parachute_blocks_skipped_{0};
  mutable std::atomic<uint64_t> parachute_rows_skipped_{0};
  EncodedStageCache encoded_rf_cache_{StageGuardCapability::kNone, {}};
  mutable std::atomic<uint64_t> encoded_rf_fused_batches_{0};
  mutable std::atomic<uint64_t> encoded_active_mask_batches_{0};
  bool opened_{false};
  bool stage_jit_enabled_{true};
  size_t active_workers_{1};
  std::vector<WorkerState> workers_;
};

class SpillableStoreSource final : public PipelineSource {
 public:
  explicit SpillableStoreSource(std::unique_ptr<SpillableStore> store,
                                std::string label = "SpillableStore")
      : store_(std::move(store)), label_(std::move(label)) {}

  Status Open(PipelineContext* ctx) override;
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override;
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return store_ ? std::optional<uint64_t>(store_->RowCount()) : std::nullopt;
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    return store_ ? std::optional<uint64_t>(store_->InMemoryBytes() +
                                            store_->SpilledBytes())
                  : std::nullopt;
  }
  [[nodiscard]] std::string Describe() const override { return label_; }

 private:
  std::unique_ptr<SpillableStore> store_;
  // Self-contained (BufferPin-owned) leftover tile when a stored chunk exceeds
  // a caller's `max_rows`.
  TileView active_tile_;
  uint32_t active_row_{0};
  bool eof_{false};
  std::string label_;
};

// Call-scoped LambIR numeric bindings shared by projection and reduction.
// Reserve the combined input count before taking pointers into views.
// When `decimals` is non-null, appends one DecimalInput per kInput slot and
// binds packed kDec64/kDec128 columns directly (int64_t[] / Decimal128Bits[]).
// When `decimals` is null, packed kDec64/kDec128 columns are rejected so a
// caller running a default all-kNone kernel cannot misread packed storage.
// Rolls back appended entries on failure.
bool BindStageInputs(const TileView& input,
                     const LambProjectionStage::Item& stage,
                     std::vector<LambScalar::Input>& views,
                     std::vector<LambScalar::DecimalInput>* decimals = nullptr);
// The caller binds the merged numeric inputs and reserves one Value per
// definition. NUMERIC roots borrow the caller's arena until consumption.
// Outputs remain private until the entire chunk succeeds.
Status InterpretNumericRoots(const TileView& input,
                             const LambProjectionStage::Bound& dag,
                             std::span<const LambScalar::Output> results,
                             LambStageArena* arena = nullptr);
ColumnVector StageResult(ValueType type, const int64_t* bits,
                         const uint64_t* nulls, size_t count);

class ProjectOp;

// Reuses tinylamb's SIMD/JIT/Tier-C0/AST Selection evaluator on pipeline tiles
// as a pull-pushed per-chunk adapter without buffering across chunks.
class FilterOp final : public PipelineOperator {
 public:
  struct Estimate {
    LambOrigin origin;
    std::optional<size_t> input, output;
  };
  // Only committed logical rows. Early exits, LIMIT and cancellation mean
  // even a finished operator may have seen just a prefix of its input.
  struct Observation {
    Estimate estimate;
    uint64_t input, output;
    bool complete;
  };
  void OnInputDrained() noexcept override {
    if (!worker_)
      compiled_->input_drained.store(true, std::memory_order_release);
  }
  [[nodiscard]] std::optional<Observation> ObservedRows() const;
  FilterOp(Expression predicate, Schema input_schema,
           std::optional<LambFilterStage> stage = std::nullopt,
           std::optional<Estimate> estimate = std::nullopt);
  ~FilterOp() override;
  void ReleaseScratch() noexcept override;
  [[nodiscard]] size_t DirectJitBatches() const {
    return compiled_->direct_batches.load(std::memory_order_relaxed);
  }

  [[nodiscard]] size_t FusedJitBatches() const {
    return compiled_->fused_batches.load(std::memory_order_relaxed);
  }
  // P1-2(a): records a batch whose predicate a downstream consumer evaluated
  // inside its own fused kernel (`OocGroupAggSink::TryConsumeFilteredTile`),
  // keeping observations / CE feedback identical to an unfused batch.
  void RecordFusedBatch(size_t input, size_t output) {
    compiled_->fused_batches.fetch_add(1, std::memory_order_relaxed);
    RecordBatch(input, output);
  }

  Status ProcessTile(PipelineContext* ctx, const TileView& input,
                     TileArena& arena, TileView* output,
                     bool* exhausted) override;
  Status ProcessTilePassThrough(PipelineContext* ctx, const TileView& input,
                                TileArena& arena, TileView* output,
                                bool* exhausted, bool* passed_through) override;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  Status ProcessTileInPlaceSelection(PipelineContext* ctx, TileArena& arena,
                                     TileView* tile, bool* exhausted,
                                     bool* handled) override;
  [[nodiscard]] std::string Describe() const override { return "Selection"; }
  [[nodiscard]] const Expression& Predicate() const noexcept {
    return predicate_;
  }
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  [[nodiscard]] bool IsPassThrough() const noexcept override {
    return compiled_ != nullptr && compiled_->always_true;
  }
  [[nodiscard]] bool IsRowPreserving() const noexcept override {
    return compiled_ != nullptr && compiled_->always_true;
  }
  [[nodiscard]] bool IsParallelSafe() const noexcept override {
    return compiled_ == nullptr || !compiled_->has_query;
  }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return false;
  }
  [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
      const override;
  [[nodiscard]] size_t AllPassBatches() const noexcept {
    return all_pass_batches_;
  }
  [[nodiscard]] size_t EmptyBatches() const noexcept { return empty_batches_; }
  [[nodiscard]] bool HasCompiledStage() const noexcept {
    return compiled_ != nullptr && compiled_->stage.has_value() &&
           !compiled_->has_query && !compiled_->always_true &&
           !compiled_->always_false;
  }
  [[nodiscard]] std::span<const size_t> CompiledStageInputs() const noexcept {
    return HasCompiledStage()
               ? std::span<const size_t>(compiled_->stage->stage.inputs)
               : std::span<const size_t>{};
  }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  friend class ProjectOp;
  friend class TupleCollectionSource;
  struct SharedCompiledFilter {
    std::optional<LambProjectionStage::Bound> stage;
    StageProgram stage_program;
    // The prototype and all its workers belong to one graph activation.
    mutable LambSelectionKernel flat;
    mutable std::once_flag init_guarded;
    mutable std::atomic<bool> guarded_lookup_done{false};
    mutable std::atomic<bool> guarded_ready{false};
    mutable std::optional<GuardedStageKernel> guarded_stage;
    StageGuardCapability guard_cap{StageGuardCapability::kGeneral};
    bool stage_jit_enabled{true};
    std::optional<Estimate> estimate;
    mutable std::atomic<uint64_t> input_rows{}, output_rows{};
    mutable std::atomic<size_t> direct_batches{}, fused_batches{};
    mutable std::atomic<bool> input_drained{};
    size_t threshold{};
    bool always_true{false};
    bool always_false{false};
    bool has_query{false};
    mutable std::atomic<size_t> skipped_batches{}, fallback_jit_batches{};
    // S9: two-level Word64 short-circuit LHS guard for binary AND/OR when the
    // full predicate (e.g. heavy RHS or subquery) did not compile into `stage`.
    std::optional<LambProjectionStage::Bound> s9_lhs_stage;
    mutable LambSelectionKernel s9_lhs_jit;
    BinaryOperation s9_op{BinaryOperation::kAnd};
    bool s9_enabled{false};
  };

  FilterOp(Expression predicate, Schema input_schema,
           std::shared_ptr<const SharedCompiledFilter> compiled);
  void RecordBatch(size_t input, size_t output);
  StatusOr<std::span<const uint32_t>> SelectBatch(PipelineContext* ctx,
                                                  const TileView& input,
                                                  bool* all_pass);
  Status EvaluateSelection(PipelineContext* ctx, const TileView& input);
  bool worker_{};
  std::optional<JitInt64Kernels> fused_;
  std::optional<MultiFrameGuardedKernel> fused_guarded_;
  std::weak_ptr<const void> fused_project_;
  std::vector<LambScalar::DecimalInput> fused_decimals_;
  std::weak_ptr<const void> fused_lookup_project_;
  std::vector<LambScalar::DecimalInput> fused_lookup_decimals_;

  Expression predicate_;
  Schema input_schema_;
  std::shared_ptr<const SharedCompiledFilter> compiled_;
  std::unique_ptr<Selection> selection_;
  std::unique_ptr<ExecutorChunkScratch> fallback_scratch_;
  std::vector<uint32_t> selection_vector_;
  size_t all_pass_batches_{0};
  size_t empty_batches_{0};
};

// Reuses tinylamb's SIMD/JIT/Tier-C0/CSE Projection evaluator on pipeline tiles
// as a single-chunk adapter without materializing upstream or downstream
// batches.
class ProjectOp final : public PipelineOperator {
 public:
  ProjectOp(std::vector<NamedExpression> expressions, Schema input_schema,
            std::shared_ptr<const LambProjectionStage> stage = {});
  ~ProjectOp() override;
  Status Open(PipelineContext* ctx) override;
  void ReleaseScratch() noexcept override;
  bool PreservesMultiplicity() const noexcept override {
    return compiled_->is_direct;
  }

  Status ProcessTile(PipelineContext* ctx, const TileView& input,
                     TileArena& arena, TileView* output,
                     bool* exhausted) override;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return compiled_->is_direct || !compiled_->outputs.empty();
  }
  Status ProcessTileInPlaceSelection(PipelineContext* ctx, TileArena& arena,
                                     TileView* tile, bool* exhausted,
                                     bool* handled) override;
  [[nodiscard]] std::string Describe() const override { return "Projection"; }
  [[nodiscard]] const std::vector<NamedExpression>& Expressions()
      const noexcept {
    return expressions_;
  }
  [[nodiscard]] const Schema& InputSchema() const noexcept {
    return input_schema_;
  }
  void DumpExplain(std::ostream& out, int indent) const override;
  [[nodiscard]] bool IsRowPreserving() const noexcept override { return true; }
  [[nodiscard]] bool IsParallelSafe() const noexcept override {
    return compiled_ == nullptr || !compiled_->has_query;
  }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }
  [[nodiscard]] bool CanFuseFilter(const FilterOp& filter) const;
  // Executes a fused FilterOp + ProjectOp StageProgram. Returns false without
  // mutating `output` or `filter`'s row observations so ordinary replay runs.
  [[nodiscard]] StatusOr<bool> TryRunFusedStage(PipelineContext* ctx,
                                                const TileView& input,
                                                FilterOp& filter,
                                                TileArena& out_arena,
                                                TileView* output);
  [[nodiscard]] bool CollectReferencedInputColumns(
      std::vector<size_t>* out) const;
  [[nodiscard]] std::unique_ptr<PipelineOperator> CloneForWorker()
      const override;

 private:
  friend class FilterOp;
  struct SharedCompiledProject {
    BatchExpression::Binding call_guard;
    bool HasCallGuard() const {
      return !std::holds_alternative<std::monostate>(call_guard);
    }
    mutable std::atomic<size_t> masked_batches{};
    bool is_direct{false};
    bool has_query{false};
    std::vector<size_t> direct_cols;
    struct Root {
      uint32_t id;
    };
    struct TileCall {
      size_t index;
      bool owned{false};
    };
    struct ConstSlot {};
    std::optional<LambProjectionStage::Bound> dag;
    std::shared_ptr<const LambProjectionStage> tile_stage;
    std::vector<LambTileCall> owned_tile_calls;
    StageProgram stage_program;
    using Output = std::variant<size_t, Root, TileCall, ConstSlot,
                                LambProjectionStage::Bound>;
    std::vector<Output> outputs;
    size_t bound_count{};
    bool wide{};
    size_t threshold{SIZE_MAX};
    mutable std::atomic<size_t> rows_seen{0};
    mutable LambSelectionKernel call_guard_jit;
    std::unique_ptr<LambSelectionKernel[]> output_jit;
    std::unique_ptr<EncodedStageCache[]> output_encoded_jit;
    mutable R4bSlot<JitInt64Kernels> wide_slot;
    mutable std::once_flag init_guarded;
    mutable std::optional<GuardedStageKernel> guarded_stage;
    mutable std::once_flag init_wide_decimal;
    mutable std::unique_ptr<LambDecimalKernelCache> wide_decimal_kernels;
    bool fused_stage{false};
    std::shared_ptr<const Projection> explain_projection;
  };

  ProjectOp(std::vector<NamedExpression> expressions, Schema input_schema,
            std::shared_ptr<const SharedCompiledProject> compiled);
  Projection* EnsureProjection();
  StatusOr<bool> TryRunStageTierC0(PipelineContext* ctx, const TileView& input,
                                   TileArena& out_arena, TileView* output,
                                   FilterOp* filter,
                                   bool* stop_fallback = nullptr);
  StatusOr<bool> TryRunStage(PipelineContext* ctx, const TileView& input,
                             TileArena& out_arena, TileView* output,
                             FilterOp* filter, bool native = true,
                             bool* ran_native = nullptr);
  Status EvaluateColumns(PipelineContext* ctx, const TileView& input,
                         TileArena& out_arena, TileView* output);

  struct StageScratch;

  std::vector<NamedExpression> expressions_;
  Schema input_schema_;
  std::shared_ptr<const SharedCompiledProject> compiled_;
  std::unique_ptr<Projection> projection_;
  std::unique_ptr<ExecutorChunkScratch> fallback_scratch_;
  std::unique_ptr<StageScratch> stage_scratch_;
  bool opened_{false};
};

class RenameOp final : public PipelineOperator {
 public:
  RenameOp(std::string physical, std::string relation)
      : physical_(std::move(physical)), relation_(std::move(relation)) {}

  Status ProcessTile(PipelineContext* /*ctx*/, const TileView& input,
                     TileArena& /*arena*/, TileView* output,
                     bool* /*exhausted*/) override {
    *output = input;
    return Status::kSuccess;
  }
  Status ProcessTilePassThrough(PipelineContext* /*ctx*/,
                                const TileView& /*input*/, TileArena& /*arena*/,
                                TileView* /*output*/, bool* /*exhausted*/,
                                bool* passed_through) override {
    *passed_through = true;
    return Status::kSuccess;
  }
  [[nodiscard]] std::string Describe() const override { return "Rename"; }
  [[nodiscard]] bool IsRowPreserving() const noexcept override { return true; }
  [[nodiscard]] bool IsPassThrough() const noexcept override { return true; }
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  [[nodiscard]] bool IsParallelSafe() const noexcept override { return true; }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return false;
  }
  void DumpExplain(std::ostream& out, int indent) const override;

 private:
  std::string physical_;
  std::string relation_;
};

// Stateless pass-through LIMIT + OFFSET tracker that signals `*exhausted =
// true` as soon as the limit is satisfied so scans short-circuit cleanly.
class LimitOp final : public PipelineOperator {
 public:
  LimitOp(size_t limit, size_t offset = 0, bool has_limit = true)
      : limit_(limit), offset_(offset), has_limit_(has_limit) {}

  Status Open(PipelineContext* ctx) override;
  Status ProcessTile(PipelineContext* ctx, const TileView& input,
                     TileArena& arena, TileView* output,
                     bool* exhausted) override;
  Status ProcessTilePassThrough(PipelineContext* ctx, const TileView& input,
                                TileArena& arena, TileView* output,
                                bool* exhausted, bool* passed_through) override;
  [[nodiscard]] bool SupportsSelectionInput() const noexcept override {
    return true;
  }
  Status ProcessTileInPlaceSelection(PipelineContext* ctx, TileArena& arena,
                                     TileView* tile, bool* exhausted,
                                     bool* handled) override;
  [[nodiscard]] std::string Describe() const override;
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }
  [[nodiscard]] std::optional<size_t> MaxInputDemand() const noexcept override;
  void DumpExplain(std::ostream& out, int indent) const override;
  void Explain(std::ostream& out, int indent) const override;

 private:
  bool ComputeSliceWindow(size_t in_rows, size_t* start, size_t* take,
                          bool* exhausted);

  size_t limit_{0};
  size_t offset_{0};
  bool has_limit_{true};
  size_t skipped_{0};
  size_t emitted_{0};
  size_t consumed_rows_{0};
  bool early_stop_{false};
};

// Streaming adjacent duplicate suppressor for `SortDistinctPlan`.
class AdjacentDistinctOp final : public PipelineOperator {
 public:
  AdjacentDistinctOp() = default;
  explicit AdjacentDistinctOp(const std::vector<slot_t>& keys) : keys_(keys) {}
  Status Open(PipelineContext* ctx) override;
  Status ProcessTile(PipelineContext* ctx, const TileView& input,
                     TileArena& arena, TileView* output,
                     bool* exhausted) override;
  [[nodiscard]] std::string Describe() const override {
    return keys_.empty() ? "SortDistinct" : "SortDistinctOn";
  }
  [[nodiscard]] bool BlocksRuntimeFilterPushdown() const noexcept override {
    return true;
  }

 private:
  std::vector<slot_t> keys_;
  bool have_prev_{false};
  Row prev_;
};

// D3 (L20): Bounded per-worker sparse-filter tile refill buffer. Coalesces
// sparse post-filter tiles (`0 < size < threshold`) into dense full-width
// tiles (`<= kDefaultVectorSize`) in strict FIFO row order before downstream
// SIMD projection / blocking sink stages.
class TileRefillBuffer {
 public:
  static constexpr uint32_t kDefaultRefillThreshold =
      static_cast<uint32_t>(kDefaultVectorSize / 2);
  static constexpr uint32_t kSparseSelectionThreshold =
      static_cast<uint32_t>(kDefaultVectorSize / 4);
  static constexpr uint32_t kMaxTileRows =
      static_cast<uint32_t>(kDefaultVectorSize);

  TileRefillBuffer() noexcept;
  TileRefillBuffer(const TileRefillBuffer&) = delete;
  TileRefillBuffer& operator=(const TileRefillBuffer&) = delete;
  TileRefillBuffer(TileRefillBuffer&&) noexcept = default;
  TileRefillBuffer& operator=(TileRefillBuffer&&) noexcept = default;
  ~TileRefillBuffer() = default;

  [[nodiscard]] bool Empty() const noexcept { return buffered_rows_ == 0; }
  [[nodiscard]] uint32_t BufferedRows() const noexcept {
    return buffered_rows_;
  }
  [[nodiscard]] size_t StagedTileCount() const noexcept {
    return staged_.size();
  }

  void Reset() noexcept;
  void ReleaseAll() noexcept;

  // Returns true iff `tile` uses trivially-copyable flat-compatible column
  // types eligible for zero-overhead columnar refill coalescing.
  [[nodiscard]] static bool CanBufferTile(const TileView& tile) noexcept;

  // Attempts to compact and stage `in` into this buffer. Returns `true` if
  // `in` was absorbed (or empty); returns `false` if the caller should flush
  // currently buffered rows first (capacity exceeded, schema/type mismatch,
  // non-bufferable tile, or staging OOM fallback).
  [[nodiscard]] StatusOr<bool> AppendOrNeedsFlush(const TileView& in);

  // Materializes all buffered tiles into a single dense `out` backed by
  // `out_arena` (zero-copy pin handoff when exactly 1 tile is buffered).
  // Resets the buffer upon success. If `coalesced_tiles_out` is non-null and
  // >= 2 tiles were coalesced, adds the number of coalesced input tiles.
  [[nodiscard]] Status Flush(TileArena& out_arena, TileView* out,
                             uint64_t* coalesced_tiles_out = nullptr);

 private:
  [[nodiscard]] bool CompatibleWithStaged(
      const TileView& flat_tile) const noexcept;

  TileArena staging_arena_;
  std::vector<TileView> staged_;
  uint32_t buffered_rows_{0};
  bool has_indirect_strings_{false};
};

}  // namespace tinylamb

#endif  // TINYLAMB_EXECUTOR_DETAIL_PIPELINE_PIPELINE_OPS_HPP
