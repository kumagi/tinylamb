/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "common/scope_exit.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "expression/phys_type.hpp"
#include "expression/tile_view.hpp"
#include "type/numeric.hpp"

namespace tinylamb {

namespace {

constexpr uint32_t kFjNil = UINT32_MAX;
constexpr size_t kFjLinearThreshold = 8;
constexpr size_t kFjWorkerShardRollBytes = size_t{16} << 20;
constexpr size_t kFjSingleWorkerShardRollBytes = size_t{4} << 20;

template <typename C>
void FreeContainer(C& c) noexcept {
  C tmp;
  tmp.swap(c);
}

bool IsSingleInt64Like(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDate ||
         t == ValueType::kTime;
}

uint64_t MixHash(uint64_t h, uint64_t v) noexcept {
  return h ^ (v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2));
}

uint64_t HashRowCol(const ooc::TupleRowLayout& layout, const uint8_t* row,
                    size_t col) noexcept {
  const size_t off = layout.OffsetAt(col);
  switch (layout.TypeAt(col)) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime: {
      int64_t v = 0;
      std::memcpy(&v, row + off, sizeof(v));
      return HashInt64(v);
    }
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      TimestampValue ts{};
      std::memcpy(&ts, row + off, sizeof(ts));
      return MixHash(HashInt64(ts.seconds), HashInt64(ts.nanos));
    }
    case ValueType::kNumeric: {
      const DecimalLayout dl = layout.DecimalLayoutAt(col);
      if (dl == DecimalLayout::kDec64) {
        int64_t v = 0;
        std::memcpy(&v, row + off, sizeof(v));
        return HashInt64(v);
      }
      if (dl == DecimalLayout::kDec128) {
        Decimal128Bits b{};
        std::memcpy(&b, row + off, sizeof(b));
        return MixHash(HashInt64(static_cast<int64_t>(b.lo)),
                       HashInt64(static_cast<int64_t>(b.hi)));
      }
      Numeric128 n{};
      std::memcpy(&n, row + off, sizeof(n));
      return n.Hash();
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      StringSlice s{};
      std::memcpy(&s, row + off, sizeof(s));
      return HashBytes64(s.View());
    }
    default:
      return 0;
  }
}

bool RowColEqual(const ooc::TupleRowLayout& la, const uint8_t* ra, size_t ca,
                 const ooc::TupleRowLayout& lb, const uint8_t* rb,
                 size_t cb) noexcept {
  if (ooc::TupleRowLayout::IsNullBit(ra, ca) ||
      ooc::TupleRowLayout::IsNullBit(rb, cb)) {
    return false;
  }
  const ValueType t = la.TypeAt(ca);
  if (t != lb.TypeAt(cb) || la.IsUnsignedAt(ca) != lb.IsUnsignedAt(cb)) {
    return false;
  }
  const size_t oa = la.OffsetAt(ca);
  const size_t ob = lb.OffsetAt(cb);
  switch (t) {
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      return std::memcmp(ra + oa, rb + ob, sizeof(int64_t)) == 0;
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      TimestampValue a{}, b{};
      std::memcpy(&a, ra + oa, sizeof(a));
      std::memcpy(&b, rb + ob, sizeof(b));
      return a == b;
    }
    case ValueType::kNumeric: {
      const DecimalLayout dla = la.DecimalLayoutAt(ca);
      if (dla != lb.DecimalLayoutAt(cb) ||
          la.DecimalScaleAt(ca) != lb.DecimalScaleAt(cb)) {
        return false;
      }
      if (dla == DecimalLayout::kDec64) {
        return std::memcmp(ra + oa, rb + ob, sizeof(int64_t)) == 0;
      }
      if (dla == DecimalLayout::kDec128) {
        return std::memcmp(ra + oa, rb + ob, sizeof(Decimal128Bits)) == 0;
      }
      Numeric128 a{}, b{};
      std::memcpy(&a, ra + oa, sizeof(a));
      std::memcpy(&b, rb + ob, sizeof(b));
      return a == b;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      StringSlice a{}, b{};
      std::memcpy(&a, ra + oa, sizeof(a));
      std::memcpy(&b, rb + ob, sizeof(b));
      return a.Equals(b);
    }
    default:
      return false;
  }
}

uint64_t HashGroupKey(const ooc::TupleRowLayout& layout, const uint8_t* row,
                      std::span<const slot_t> cols, bool single_i64) noexcept {
  if (single_i64) {
    int64_t v = 0;
    std::memcpy(&v, row + layout.OffsetAt(cols[0]), sizeof(v));
    return HashInt64(v);
  }
  uint64_t h = 0xcbf29ce484222325ULL;
  for (slot_t c : cols) {
    h = MixHash(h, HashRowCol(layout, row, c));
  }
  return h;
}

bool GroupKeyEqual(const ooc::TupleRowLayout& la, const uint8_t* ra,
                   std::span<const slot_t> cols_a,
                   const ooc::TupleRowLayout& lb, const uint8_t* rb,
                   std::span<const slot_t> cols_b, bool single_i64) noexcept {
  if (single_i64) {
    return std::memcmp(ra + la.OffsetAt(cols_a[0]), rb + lb.OffsetAt(cols_b[0]),
                       sizeof(int64_t)) == 0;
  }
  for (size_t i = 0; i < cols_a.size(); ++i) {
    if (!RowColEqual(la, ra, cols_a[i], lb, rb, cols_b[i])) return false;
  }
  return true;
}

bool CanUseTrieForTile(const ooc::TupleRowLayout& layout, const Schema& schema,
                       const std::vector<slot_t>& key_slots,
                       const TileView& tile) noexcept {
  if (!ooc::TupleRowLayout::CanRepresent(tile) ||
      tile.ColumnCount() != layout.ColumnCount()) {
    return false;
  }
  for (slot_t ks : key_slots) {
    if (ks >= tile.ColumnCount()) return false;
    const TileColumnView& col = tile.Col(ks);
    if (col.is_heterogeneous || col.has_mixed_collation || col.is_json ||
        (col.collation != Collation::kNone &&
         col.collation != Collation::kBinary) ||
        col.encoding == TileEncoding::kRowRef ||
        col.phys_type.kind == PhysTypeKind::kBoxedValue ||
        col.logical_type == ValueType::kDouble) {
      return false;
    }
    if (col.logical_type != ValueType::kNull &&
        (col.logical_type != layout.TypeAt(ks) ||
         col.IsUnsigned() != layout.IsUnsignedAt(ks) ||
         col.is_bool != schema.GetColumn(ks).IsBool())) {
      return false;
    }
  }
  return true;
}

Status ValidateFreeJoinSpec(const OocFreeJoinSpec& spec) {
  return RunAllocSafe([&]() -> Status {
    const size_t num_atoms = spec.atoms.size();
    if (num_atoms == 0 || spec.levels.empty()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoin spec requires atoms and levels");
    }
    for (const auto& ref : spec.output_map) {
      if (ref.atom >= num_atoms ||
          ref.col >= spec.atoms[ref.atom].schema.ColumnCount()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FreeJoin output_map reference out of range");
      }
    }
    for (size_t a = 0; a < num_atoms; ++a) {
      const auto& aspec = spec.atoms[a];
      if (aspec.key_vars.size() != aspec.key_slots.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FreeJoin atom key_vars/key_slots mismatch");
      }
      std::vector<uint8_t> atom_vars(spec.num_vars, 0);
      for (size_t k = 0; k < aspec.key_vars.size(); ++k) {
        const size_t v = aspec.key_vars[k];
        if (v >= spec.num_vars ||
            aspec.key_slots[k] >= aspec.schema.ColumnCount()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FreeJoin atom key var or slot out of range");
        }
        if (atom_vars[v] != 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FreeJoin atom has duplicate key_var");
        }
        atom_vars[v] = 1;
      }
    }
    std::vector<uint8_t> level_vars_seen(spec.num_vars, 0);
    std::vector<size_t> bound_count(num_atoms, 0);
    for (const auto& lvl : spec.levels) {
      if (lvl.vars.empty() || lvl.cover_atom >= num_atoms) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FreeJoin level is invalid");
      }
      for (size_t v : lvl.vars) {
        if (v >= spec.num_vars || level_vars_seen[v] != 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FreeJoin level has invalid or duplicate var");
        }
        level_vars_seen[v] = 1;
      }
      std::vector<uint8_t> level_atoms_seen(num_atoms, 0);
      auto mark_atom = [&](size_t a) -> Status {
        if (a >= num_atoms || level_atoms_seen[a] != 0) {
          return StatusError(StatusCode::kInvalidArgument,
                             "FreeJoin level has invalid or duplicate atom");
        }
        level_atoms_seen[a] = 1;
        const auto& aspec = spec.atoms[a];
        for (size_t v : lvl.vars) {
          bool found = false;
          for (size_t av : aspec.key_vars) {
            if (av == v) {
              found = true;
              break;
            }
          }
          if (!found) {
            return StatusError(StatusCode::kInvalidArgument,
                               "FreeJoin level var missing from atom");
          }
          ++bound_count[a];
        }
        return Status::kSuccess;
      };
      RETURN_IF_FAIL(mark_atom(lvl.cover_atom));
      for (size_t pa : lvl.probe_atoms) {
        RETURN_IF_FAIL(mark_atom(pa));
      }
    }
    for (size_t a = 0; a < num_atoms; ++a) {
      if (bound_count[a] != spec.atoms[a].key_vars.size()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FreeJoin atom has uncovered key_var");
      }
    }
    return Status::kSuccess;
  });
}

bool IsHashableLayoutType(ValueType t) noexcept {
  return t == ValueType::kInt64 || t == ValueType::kDate ||
         t == ValueType::kTime || t == ValueType::kTimestamp ||
         t == ValueType::kDatetime || t == ValueType::kNumeric ||
         t == ValueType::kVarChar || t == ValueType::kBytes;
}

size_t NextPow2(size_t n) noexcept {
  if (n <= 8) return 8;
  return std::bit_ceil(n);
}

Status PollFjCancel(const PipelineContext* ctx, uint64_t iter) {
  if ((iter & 1023U) == 0) {
    return CheckOocCancel(ctx);
  }
  return Status::kSuccess;
}

size_t AtomWorkerBudgetBytes(const PipelineContext* ctx,
                             size_t workers) noexcept {
  const size_t op_budget = ctx != nullptr ? ctx->OperatorBudgetBytes() : 0;
  if (op_budget == 0) return 0;
  return PipelineContext::WorkerBudgetBytes(op_budget,
                                            std::max<size_t>(1, workers));
}

SpillableStore::Options MakeAtomSpillOptions(PipelineContext* ctx,
                                             size_t workers, bool force_spill) {
  const size_t wc = std::max<size_t>(1, workers);
  const size_t op_budget = ctx->OperatorBudgetBytes();
  const size_t worker_budget = AtomWorkerBudgetBytes(ctx, wc);
  SpillableStore::Options opts;
  opts.spill_store = &ctx->spill_store;
  opts.memory_budget_bytes = worker_budget;
  opts.grant = &ctx->grant;
  if (wc > 1 && op_budget > 0 && wc > op_budget / (size_t{256} << 10)) {
    opts.io_buffer_bytes =
        std::min<size_t>(SpillStore::kBlockSize,
                         std::max<size_t>(size_t{4} << 10, worker_budget / 4));
  }
  opts.force_spill = force_spill;
  opts.register_consumer_guard = false;
  return opts;
}

bool ShouldSpillResidentForFallback(const PipelineContext* ctx,
                                    bool force_spill) noexcept {
  if (force_spill || ctx == nullptr) return force_spill;
  if (ctx->grant.SpillRequested()) return true;
  const size_t granted = ctx->grant.GrantedBytes();
  return granted > 0 && ctx->grant.UsedBytes() > granted / 2;
}

Status SpillTupleRangeToStore(const PipelineContext* ctx,
                              const ooc::TupleDataCollection& tuples,
                              size_t begin_block, size_t end_block,
                              SpillableStore* store) {
  TileArena spill_arena = MakePipelineWireArena();
  TileView bt;
  ScopeExit release_arena([&]() noexcept {
    bt.Reset();
    spill_arena.ReleaseAll();
  });
  for (size_t b = begin_block; b < end_block; ++b) {
    RETURN_IF_FAIL(PollFjCancel(ctx, b - begin_block));
    ResetWireTile(ctx, spill_arena, bt);
    RETURN_IF_FAIL(
        tuples.ScatterBlockToTile(b, spill_arena, &bt, /*copy_strings=*/true));
    if (!bt.Empty()) {
      RETURN_IF_FAIL(store->AppendTile(bt));
    }
  }
  return Status::kSuccess;
}

// Parallel-pull, lock-free source over one materialized FreeJoin atom's
// resident TupleDataCollection blocks and/or sealed SpillableStore shards.
// Lanes claim disjoint work units via an atomic cursor; each unit is either
// one read-only TupleDataCollection block or one SpillableStore shard.
class FreeJoinAtomSource final : public PipelineSource {
 public:
  FreeJoinAtomSource(
      std::optional<ooc::TupleDataCollection> tuples,
      std::optional<QueryMemoryGrant::LocalBatchCache> tuple_cache,
      std::vector<std::unique_ptr<SpillableStore>> stores, uint64_t row_count,
      std::string label)
      : tuples_(std::move(tuples)),
        tuple_cache_(std::move(tuple_cache)),
        stores_(std::move(stores)),
        block_count_(tuples_.has_value() ? tuples_->BlockCount() : 0),
        row_count_(row_count),
        label_(std::move(label)) {
    uint64_t bytes = tuples_.has_value() ? tuples_->MemoryBytes() : 0;
    for (const auto& s : stores_) {
      if (s != nullptr) {
        bytes += s->InMemoryBytes() + s->SpilledBytes();
      }
    }
    state_bytes_ = bytes;
  }

  ~FreeJoinAtomSource() override {
    if (parallel_ != nullptr) {
      for (size_t w = 0; w < parallel_->lane_count; ++w) {
        ReleaseParallelWorker(w);
      }
      parallel_.reset();
    }
    ReleaseLane(serial_lane_);
    ReleaseShared();
  }

  [[nodiscard]] bool CanReset() const noexcept override { return false; }

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return !opened_.load(std::memory_order_acquire) && TotalUnits() > 1;
  }

  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return !opened_.load(std::memory_order_acquire) && TotalUnits() > 1;
  }

  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) override {
    return SupportsParallelPull() ? std::optional<size_t>(TotalUnits())
                                  : std::optional<size_t>(size_t{1});
  }

  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    return row_count_;
  }

  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    return state_bytes_;
  }

  [[nodiscard]] std::string Describe() const override { return label_; }

  Status Open(PipelineContext* ctx) override {
    if (opened_.exchange(true, std::memory_order_acq_rel)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource is already open and cannot reset");
    }
    return CheckOocCancel(ctx);
  }

  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    if (opened_.load(std::memory_order_acquire)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource is already open and cannot reset");
    }
    if (TotalUnits() <= 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource cannot pull in parallel");
    }
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    const size_t n = std::max<size_t>(1, worker_count);
    std::unique_ptr<ParallelPull> pull;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          pull = std::make_unique<ParallelPull>();
          pull->lanes = std::make_unique<Lane[]>(n);
          pull->lane_count = n;
          return Status::kSuccess;
        },
        "FreeJoinAtomSource parallel pull alloc failed"));
    if (opened_.exchange(true, std::memory_order_acq_rel)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource is already open and cannot reset");
    }
    parallel_ = std::move(pull);
    return Status::kSuccess;
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (parallel_ != nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource is open for parallel pull");
    }
    if (!opened_.load(std::memory_order_acquire)) {
      RETURN_IF_FAIL(Open(ctx));
    }
    if (serial_eof_ || max_rows == 0) return false;
    StatusOr<bool> got = PullFromLane(ctx, serial_lane_, arena, out, max_rows);
    if (!got.HasValue()) {
      if (got.GetStatus().GetCode() != StatusCode::kMemoryLimitExceeded) {
        ReleaseLane(serial_lane_);
        ReleaseShared();
        serial_eof_ = true;
      }
      return got;
    }
    if (!got.Value()) {
      ReleaseLane(serial_lane_);
      ReleaseShared();
      serial_eof_ = true;
    }
    return got;
  }

  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) return false;
    if (parallel_ == nullptr) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource parallel pull is not open");
    }
    if (worker_id >= parallel_->lane_count) {
      return StatusError(StatusCode::kInvalidArgument,
                         "FreeJoinAtomSource worker_id out of range");
    }
    Lane& lane = parallel_->lanes[worker_id];
    if (lane.released.load(std::memory_order_acquire) != 0) {
      return false;
    }
    if (parallel_->failed.load(std::memory_order_acquire)) {
      ReleaseParallelWorker(worker_id);
      return false;
    }
    StatusOr<bool> got = PullFromLane(ctx, lane, arena, out, max_rows);
    if (!got.HasValue()) {
      if (got.GetStatus().GetCode() != StatusCode::kMemoryLimitExceeded) {
        parallel_->failed.store(true, std::memory_order_release);
        ReleaseParallelWorker(worker_id);
      }
      return got;
    }
    if (!got.Value()) {
      ReleaseParallelWorker(worker_id);
    }
    return got;
  }

  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (parallel_ == nullptr || worker_id >= parallel_->lane_count) return;
    Lane& lane = parallel_->lanes[worker_id];
    if (lane.released.exchange(1, std::memory_order_acq_rel) != 0) {
      return;
    }
    ReleaseLane(lane);
    if (parallel_->finished.fetch_add(1, std::memory_order_acq_rel) + 1 ==
        parallel_->lane_count) {
      ReleaseShared();
    }
  }

 private:
  struct alignas(64) Lane {
    TileView active_tile;
    uint32_t active_row{0};
    std::optional<size_t> retry_block;
    std::optional<size_t> active_store_idx;
    std::atomic<uint8_t> released{0};
  };

  struct ParallelPull {
    std::unique_ptr<Lane[]> lanes;
    size_t lane_count{0};
    std::atomic<size_t> finished{0};
    std::atomic<bool> failed{false};
  };

  [[nodiscard]] size_t TotalUnits() const noexcept {
    return block_count_ + stores_.size();
  }

  void ReleaseLane(Lane& lane) noexcept {
    lane.active_tile.Reset();
    lane.active_row = 0;
    lane.retry_block.reset();
    if (lane.active_store_idx.has_value()) {
      const size_t si = *lane.active_store_idx;
      if (si < stores_.size()) {
        stores_[si].reset();
      }
      lane.active_store_idx.reset();
    }
  }

  void ReleaseShared() noexcept {
    // Free-before-release: drop stores and tuples before tuple_cache_.
    for (auto& s : stores_) {
      s.reset();
    }
    FreeContainer(stores_);
    tuples_.reset();
    tuple_cache_.reset();
  }

  Status LoadTupleBlock(size_t bi, Lane& lane, TileArena& arena, TileView* out,
                        size_t max_rows) const {
    const size_t cnt = tuples_->RowsInBlock(bi);
    if (cnt == 0) {
      out->Reset();
      return Status::kSuccess;
    }
    if (cnt <= max_rows) {
      const TileArena::Watermark mark = arena.Mark();
      const Status st = tuples_->ScatterBlockToTile(bi, arena, out,
                                                    /*copy_strings=*/true);
      if (!st.ok()) {
        out->Reset();
        arena.Rewind(mark);
      }
      return st;
    }
    TileArena pull_arena = MakePipelineWireArena();
    TileView pulled;
    RETURN_IF_FAIL(tuples_->ScatterBlockToTile(bi, pull_arena, &pulled,
                                               /*copy_strings=*/true));
    ASSIGN_OR_RETURN(BufferPin, pin, pull_arena.FreezeToPin());
    if (pin) pulled.AddPin(std::move(pin));
    lane.active_tile = std::move(pulled);
    lane.active_row = 0;
    return Status::kSuccess;
  }

  StatusOr<bool> LoadStoreTile(SpillableStore& store, Lane& lane,
                               TileArena& arena, TileView* out,
                               size_t max_rows) const {
    if (max_rows >= kDefaultVectorSize) {
      const TileArena::Watermark mark = arena.Mark();
      TileView direct;
      StatusOr<bool> has_or = store.NextTile(arena, &direct);
      if (!has_or.HasValue()) {
        direct.Reset();
        arena.Rewind(mark);
        return has_or.GetStatus();
      }
      if (!has_or.Value()) {
        arena.Rewind(mark);
        return false;
      }
      if (direct.Empty()) {
        arena.Rewind(mark);
        return true;
      }
      if (direct.Size() <= max_rows) {
        *out = std::move(direct);
        return true;
      }
      const Status pin_st = CloneTileToPinned(direct, &lane.active_tile);
      direct.Reset();
      arena.Rewind(mark);
      RETURN_IF_FAIL(pin_st);
      lane.active_row = 0;
      return true;
    }
    TileArena pull_arena = MakePipelineWireArena();
    TileView pulled;
    ASSIGN_OR_RETURN(bool, has, store.NextTile(pull_arena, &pulled));
    if (!has) return false;
    if (pulled.Empty()) return true;
    ASSIGN_OR_RETURN(BufferPin, pin, pull_arena.FreezeToPin());
    if (pin) pulled.AddPin(std::move(pin));
    lane.active_tile = std::move(pulled);
    lane.active_row = 0;
    return true;
  }

  StatusOr<bool> PullFromLane(PipelineContext* ctx, Lane& lane,
                              TileArena& arena, TileView* out,
                              size_t max_rows) {
    while (lane.active_tile.Empty() ||
           lane.active_row >= lane.active_tile.Size()) {
      lane.active_tile.Reset();
      lane.active_row = 0;
      if (lane.retry_block.has_value()) {
        RETURN_IF_FAIL(CheckOocCancel(ctx));
        const size_t bi = *lane.retry_block;
        RETURN_IF_FAIL(LoadTupleBlock(bi, lane, arena, out, max_rows));
        lane.retry_block.reset();
        if (!out->Empty()) return true;
        continue;
      }
      if (lane.active_store_idx.has_value()) {
        const size_t si = *lane.active_store_idx;
        SpillableStore* store =
            si < stores_.size() ? stores_[si].get() : nullptr;
        if (store == nullptr) {
          lane.active_store_idx.reset();
          continue;
        }
        RETURN_IF_FAIL(CheckOocCancel(ctx));
        ASSIGN_OR_RETURN(bool, got,
                         LoadStoreTile(*store, lane, arena, out, max_rows));
        if (got) {
          if (!out->Empty()) return true;
          continue;
        }
        stores_[si].reset();
        lane.active_store_idx.reset();
        continue;
      }
      RETURN_IF_FAIL(CheckOocCancel(ctx));
      const size_t unit = next_unit_.fetch_add(1, std::memory_order_relaxed);
      if (unit >= TotalUnits()) {
        return false;
      }
      if (unit < block_count_) {
        const Status st = LoadTupleBlock(unit, lane, arena, out, max_rows);
        if (!st.ok()) {
          if (st.GetCode() == StatusCode::kMemoryLimitExceeded) {
            lane.retry_block = unit;
          }
          return st;
        }
        if (!out->Empty()) return true;
      } else {
        lane.active_store_idx = unit - block_count_;
      }
    }
    if (lane.active_row == 0 && lane.active_tile.Size() <= max_rows) {
      *out = std::move(lane.active_tile);
      lane.active_tile.Reset();
      return true;
    }
    const auto take = static_cast<uint32_t>(
        std::min<size_t>(lane.active_tile.Size() - lane.active_row, max_rows));
    TileView slice = lane.active_tile;
    RETURN_IF_FAIL(slice.SliceInPlace(lane.active_row, take, arena));
    *out = std::move(slice);
    lane.active_row += take;
    if (lane.active_row >= lane.active_tile.Size()) {
      lane.active_tile.Reset();
      lane.active_row = 0;
    }
    return true;
  }

  std::optional<ooc::TupleDataCollection> tuples_;
  std::optional<QueryMemoryGrant::LocalBatchCache> tuple_cache_;
  std::vector<std::unique_ptr<SpillableStore>> stores_;
  size_t block_count_{0};
  uint64_t row_count_{0};
  uint64_t state_bytes_{0};
  std::string label_;
  std::atomic<bool> opened_{false};
  std::atomic<size_t> next_unit_{0};
  bool serial_eof_{false};
  Lane serial_lane_;
  std::unique_ptr<ParallelPull> parallel_;
};

}  // namespace

struct OocFreeJoinState::AtomTrieGroup {
  std::vector<slot_t> key_slots;
  bool single_i64{false};
};

struct OocFreeJoinState::AtomTrieTable {
  struct Entry {
    uint64_t hash{0};
    const uint8_t* key_ptr{nullptr};
    uint32_t begin{0};
    uint32_t end{0};
    uint32_t next{kFjNil};
    uint32_t child_table{kFjNil};
  };
  std::vector<uint32_t> heads;
  std::vector<Entry> entries;
  size_t mask{0};
};

struct OocFreeJoinState::AtomData {
  ooc::TupleRowLayout layout;
  std::optional<ooc::TupleDataCollection> tuples;
  std::vector<const uint8_t*> ptrs;
  std::vector<std::unique_ptr<SpillableStore>> spill_stores;
  std::vector<AtomTrieGroup> groups;
  std::vector<uint32_t> level_to_group;
  std::vector<AtomTrieTable> tables;
  uint32_t root_table{kFjNil};
  bool can_use_trie{true};
  bool spilled{false};
  bool finalized{false};
  uint64_t row_count{0};
  std::optional<QueryMemoryGrant::LocalBatchCache> cache;
  std::optional<QueryMemoryGrant::LocalBatchCache> trie_cache;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard;

  void Release() noexcept {
    // Free-before-release: drop trie arrays, tuple blocks, and spill stores
    // before resetting their grant caches and active consumer guard.
    FreeContainer(tables);
    FreeContainer(ptrs);
    trie_cache.reset();
    tuples.reset();
    FreeContainer(spill_stores);
    cache.reset();
    guard.reset();
  }
};

struct alignas(64) OocFreeJoinAtomSink::WorkerState {
  std::vector<uint32_t> keep_sel;
  TileArena filter_arena{MakePipelineWireArena()};
  std::optional<ooc::TupleDataCollection> tuples;
  size_t spilled_blocks{0};
  std::unique_ptr<SpillableStore> spill_store;
  std::vector<std::unique_ptr<SpillableStore>> sealed_stores;
  std::optional<QueryMemoryGrant::LocalBatchCache> cache;
  bool spilled{false};
  uint64_t row_count{0};

  ~WorkerState() { Release(); }

  void Release() noexcept {
    FreeContainer(keep_sel);
    filter_arena.ReleaseAll();
    tuples.reset();
    spilled_blocks = 0;
    spill_store.reset();
    FreeContainer(sealed_stores);
    cache.reset();
    row_count = 0;
  }
};

OocFreeJoinState::OocFreeJoinState(OocFreeJoinSpec spec_in)
    : spec(std::move(spec_in)) {
  atoms.reserve(spec.atoms.size());
  for (size_t i = 0; i < spec.atoms.size(); ++i) {
    atoms.push_back(std::make_unique<AtomData>());
  }
}

OocFreeJoinState::~OocFreeJoinState() { ReleaseAll(); }

void OocFreeJoinState::ReleaseAll() noexcept {
  if (released.exchange(true, std::memory_order_acq_rel)) return;
  for (auto& atom : atoms) {
    if (atom != nullptr) atom->Release();
  }
}

OocFreeJoinAtomSink::OocFreeJoinAtomSink(
    std::shared_ptr<OocFreeJoinState> state, size_t atom_idx, std::string label)
    : state_(std::move(state)), atom_idx_(atom_idx), label_(std::move(label)) {}

OocFreeJoinAtomSink::~OocFreeJoinAtomSink() {
  workers_.reset();
  worker_count_ = 0;
}

Status OocFreeJoinAtomSink::EnsureWorkerSpillStore(PipelineContext* ctx,
                                                   WorkerState& w,
                                                   bool force_spill) const {
  if (w.spill_store != nullptr) return Status::kSuccess;
  return RunAllocSafe([&]() -> Status {
    w.spill_store = std::make_unique<SpillableStore>(
        MakeAtomSpillOptions(ctx, worker_count_, force_spill));
    return Status::kSuccess;
  });
}

Status OocFreeJoinAtomSink::SpillWorkerTuples(const PipelineContext* ctx,
                                              WorkerState& w) const {
  if (w.tuples.has_value() && !w.tuples->Empty()) {
    TileArena spill_arena = MakePipelineWireArena();
    TileView bt;
    ScopeExit release_arena([&]() noexcept {
      bt.Reset();
      spill_arena.ReleaseAll();
    });
    const size_t block_count = w.tuples->BlockCount();
    while (w.spilled_blocks < block_count) {
      RETURN_IF_FAIL(PollFjCancel(ctx, w.spilled_blocks));
      ResetWireTile(ctx, spill_arena, bt);
      RETURN_IF_FAIL(w.tuples->ScatterBlockToTile(w.spilled_blocks, spill_arena,
                                                  &bt, /*copy_strings=*/true));
      if (!bt.Empty()) {
        RETURN_IF_FAIL(w.spill_store->AppendTile(bt));
      }
      ++w.spilled_blocks;
    }
  }
  w.tuples.reset();
  w.spilled_blocks = 0;
  w.cache.reset();
  return Status::kSuccess;
}

Status OocFreeJoinAtomSink::Init(PipelineContext* ctx, size_t worker_count) {
  if (ctx == nullptr || !state_ || atom_idx_ >= state_->atoms.size()) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (initialized_) return Status::kSuccess;
  const size_t wc = std::max<size_t>(1, worker_count);
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    workers_ = std::make_unique<WorkerState[]>(wc);
    worker_count_ = wc;
    return Status::kSuccess;
  }));
  auto& atom = *state_->atoms[atom_idx_];
  const auto& aspec = state_->spec.atoms[atom_idx_];
  const size_t refill =
      ComputeOocGrantRefillBytes(ctx->OperatorBudgetBytes(), 4096);
  atom.cache.emplace(&ctx->grant, refill);
  atom.guard.emplace(&ctx->grant);
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  atom.can_use_trie = !force_spill &&
                      ooc::TupleRowLayout::CanRepresent(aspec.schema) &&
                      atom.layout.Initialize(aspec.schema);
  if (atom.can_use_trie) {
    for (slot_t ks : aspec.key_slots) {
      if (ks >= atom.layout.ColumnCount() ||
          !IsHashableLayoutType(atom.layout.TypeAt(ks))) {
        atom.can_use_trie = false;
        break;
      }
      const Collation coll =
          static_cast<Collation>(aspec.schema.GetColumn(ks).GetCollation());
      if (coll != Collation::kNone && coll != Collation::kBinary) {
        atom.can_use_trie = false;
        break;
      }
    }
  }
  if (atom.can_use_trie) {
    atom.tuples.emplace(atom.layout);
  } else {
    state_->force_fallback.store(true, std::memory_order_release);
  }
  initialized_ = true;
  return Status::kSuccess;
}

Status OocFreeJoinAtomSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                        const TileView& input) {
  if (ctx == nullptr || !state_ || !initialized_ || combined_) {
    return Status::kInvalidArgument;
  }
  if (!workers_ || worker_id >= worker_count_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin sink worker_id out of range");
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (input.Empty()) return Status::kSuccess;
  const auto& atom = *state_->atoms[atom_idx_];
  const auto& aspec = state_->spec.atoms[atom_idx_];
  if (input.ColumnCount() != aspec.schema.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin input tile width mismatch");
  }
  WorkerState& w = workers_[worker_id];
  const uint32_t n = input.Size();
  bool any_null = false;
  const bool has_sel = input.HasSelection();
  const std::span<const uint32_t> in_sel = input.Selection();
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    w.keep_sel.clear();
    w.keep_sel.reserve(n);
    for (uint32_t r = 0; r < n; ++r) {
      const uint32_t pr = has_sel ? in_sel[r] : r;
      bool null_key = (pr == kNullRowIndex);
      if (!null_key) {
        for (slot_t ks : aspec.key_slots) {
          if (ks >= input.ColumnCount() || input.Col(ks).IsNullPhysical(pr)) {
            null_key = true;
            break;
          }
        }
      }
      if (null_key) {
        any_null = true;
      } else {
        w.keep_sel.push_back(r);
      }
    }
    return Status::kSuccess;
  }));
  if (w.keep_sel.empty()) return Status::kSuccess;

  TileView filtered = input;
  ScopeExit reset_filter(
      [&]() noexcept { ResetWireTile(ctx, w.filter_arena, filtered); });
  if (any_null) {
    RETURN_IF_FAIL(TileView::GatherInto(input, w.keep_sel, w.filter_arena,
                                        &filtered, {}, /*copy_strings=*/false,
                                        /*preserve_dict=*/true));
  }
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const bool spill_req = ctx->grant.SpillRequested();
  if (atom.can_use_trie && !w.spilled && !spill_req &&
      !state_->force_fallback.load(std::memory_order_acquire) && !force_spill &&
      CanUseTrieForTile(atom.layout, aspec.schema, aspec.key_slots, filtered)) {
    if (!w.tuples.has_value()) {
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        w.tuples.emplace(atom.layout);
        return Status::kSuccess;
      }));
    }
    if (!w.cache.has_value()) {
      const size_t w_budget = AtomWorkerBudgetBytes(ctx, worker_count_);
      w.cache.emplace(&ctx->grant, ComputeOocGrantRefillBytes(w_budget, 4096));
    }
    const size_t need = w.tuples->AppendAllocationBytes(filtered);
    if (w.cache->Reserve(need)) {
      bool appended = false;
      const Status ast = RunAllocSafe([&]() -> Status {
        appended = w.tuples->AppendTile(filtered);
        return Status::kSuccess;
      });
      if (!ast.ok()) {
        w.cache->Release(need);
        return ast;
      }
      if (appended) {
        w.row_count += filtered.Size();
        return Status::kSuccess;
      }
      w.cache->Release(need);
    }
  }

  // Worker-local spill / fallback path (no cross-worker lock).
  w.spilled = true;
  state_->force_fallback.store(true, std::memory_order_release);
  RETURN_IF_FAIL(EnsureWorkerSpillStore(ctx, w, force_spill));
  RETURN_IF_FAIL(SpillWorkerTuples(ctx, w));
  if (spill_req) {
    RETURN_IF_FAIL(w.spill_store->ForceSpill());
  }
  RETURN_IF_FAIL(w.spill_store->AppendTile(filtered));
  w.row_count += filtered.Size();
  const size_t roll_bytes = worker_count_ == 1 ? kFjSingleWorkerShardRollBytes
                                               : kFjWorkerShardRollBytes;
  if (w.spill_store->Spilled() && w.spill_store->SpilledBytes() >= roll_bytes) {
    RETURN_IF_FAIL(w.spill_store->Seal());
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      w.sealed_stores.push_back(std::move(w.spill_store));
      return Status::kSuccess;
    }));
  }
  return Status::kSuccess;
}

Status OocFreeJoinAtomSink::OnSpillRequested(PipelineContext* ctx,
                                             size_t worker_id) {
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kSuccess;
  }
  if (combined_) {
    return worker_id == 0 ? OnSpillRequested(ctx) : Status::kSuccess;
  }
  if (!workers_ || worker_id >= worker_count_) {
    return Status::kSuccess;
  }
  WorkerState& w = workers_[worker_id];
  w.filter_arena.ReleaseAll();
  w.spilled = true;
  state_->force_fallback.store(true, std::memory_order_release);
  if (w.tuples.has_value() && !w.tuples->Empty()) {
    RETURN_IF_FAIL(EnsureWorkerSpillStore(ctx, w, /*force_spill=*/true));
    RETURN_IF_FAIL(SpillWorkerTuples(ctx, w));
    return w.spill_store->ForceSpill();
  }
  w.tuples.reset();
  w.spilled_blocks = 0;
  w.cache.reset();
  if (w.spill_store != nullptr) {
    return w.spill_store->ForceSpill();
  }
  return Status::kSuccess;
}

Status OocFreeJoinAtomSink::OnSpillRequested(PipelineContext* ctx) {
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kSuccess;
  }
  auto& atom = *state_->atoms[atom_idx_];
  if (atom.finalized) {
    return Status::kSuccess;
  }
  if (!combined_) {
    for (size_t wi = 0; wi < worker_count_; ++wi) {
      RETURN_IF_FAIL(OnSpillRequested(ctx, wi));
    }
    return Status::kSuccess;
  }
  atom.spilled = true;
  state_->force_fallback.store(true, std::memory_order_release);
  if (atom.tuples.has_value() && !atom.tuples->Empty()) {
    std::unique_ptr<SpillableStore> store;
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      store = std::make_unique<SpillableStore>(
          MakeAtomSpillOptions(ctx, 1, /*force_spill=*/true));
      return Status::kSuccess;
    }));
    RETURN_IF_FAIL(SpillTupleRangeToStore(
        ctx, *atom.tuples, 0, atom.tuples->BlockCount(), store.get()));
    RETURN_IF_FAIL(store->ForceSpill());
    RETURN_IF_FAIL(store->Seal());
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      atom.spill_stores.push_back(std::move(store));
      return Status::kSuccess;
    }));
  }
  atom.tuples.reset();
  atom.cache.reset();
  for (auto& s : atom.spill_stores) {
    if (s != nullptr) {
      RETURN_IF_FAIL(s->ForceSpill());
    }
  }
  return Status::kSuccess;
}

Status OocFreeJoinAtomSink::Combine(PipelineContext* ctx) {
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kInvalidArgument;
  }
  if (combined_) return Status::kSuccess;
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  auto& atom = *state_->atoms[atom_idx_];
  bool any_spilled = atom.spilled || !atom.can_use_trie;
  for (size_t wi = 0; wi < worker_count_; ++wi) {
    WorkerState& w = workers_[wi];
    w.filter_arena.ReleaseAll();
    FreeContainer(w.keep_sel);
    if (w.cache.has_value()) {
      w.cache->FlushUnusedCache();
    }
    if (w.spilled || w.spill_store != nullptr || !w.sealed_stores.empty()) {
      any_spilled = true;
    }
  }

  if (!any_spilled && atom.can_use_trie) {
    for (size_t wi = 0; wi < worker_count_; ++wi) {
      WorkerState& w = workers_[wi];
      if (w.tuples.has_value() && !w.tuples->Empty()) {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          atom.tuples->AdoptFrom(std::move(*w.tuples));
          return Status::kSuccess;
        }));
        if (w.cache.has_value() && atom.cache.has_value()) {
          atom.cache->Absorb(std::move(*w.cache));
        }
      }
      w.tuples.reset();
      w.cache.reset();
    }
    if (!atom.tuples.has_value() || atom.tuples->Empty()) {
      atom.cache.reset();
    }
  } else {
    atom.spilled = true;
    state_->force_fallback.store(true, std::memory_order_release);
    const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
    const bool spill_req = ctx->grant.SpillRequested();
    const bool spill_resident =
        ShouldSpillResidentForFallback(ctx, force_spill) || spill_req;
    std::vector<size_t> spill_indices;
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      spill_indices.reserve(worker_count_);
      for (size_t wi = 0; wi < worker_count_; ++wi) {
        const WorkerState& w = workers_[wi];
        const bool has_tuples = w.tuples.has_value() && !w.tuples->Empty();
        if (w.spill_store != nullptr || (spill_resident && has_tuples)) {
          spill_indices.push_back(wi);
        }
      }
      return Status::kSuccess;
    }));
    if (!spill_indices.empty()) {
      std::vector<Status> statuses(spill_indices.size(), Status::kSuccess);
      std::atomic<bool> stop{false};
      auto run_one = [&](size_t idx) {
        if (stop.load(std::memory_order_acquire)) return;
        Status st = CheckOocCancel(ctx);
        if (st.ok()) {
          st = RunExceptionSafe(
              [&]() -> Status {
                WorkerState& w = workers_[spill_indices[idx]];
                const bool has_tuples =
                    w.tuples.has_value() && !w.tuples->Empty();
                if (spill_resident && has_tuples) {
                  RETURN_IF_FAIL(
                      EnsureWorkerSpillStore(ctx, w, force_spill || spill_req));
                  RETURN_IF_FAIL(SpillWorkerTuples(ctx, w));
                  if (force_spill || spill_req) {
                    RETURN_IF_FAIL(w.spill_store->ForceSpill());
                  }
                } else if (w.spill_store != nullptr && has_tuples) {
                  RETURN_IF_FAIL(SpillWorkerTuples(ctx, w));
                }
                if (w.spill_store != nullptr) {
                  RETURN_IF_FAIL(w.spill_store->Seal());
                }
                return Status::kSuccess;
              },
              "FreeJoin combine spill failed");
        }
        if (!st.ok()) {
          statuses[idx] = std::move(st);
          stop.store(true, std::memory_order_release);
        }
      };
      if (ParallelWorkerCount(spill_indices.size()) > 1) {
        RETURN_IF_FAIL(RunParallelTasks(spill_indices.size(), run_one));
      } else {
        for (size_t i = 0; i < spill_indices.size(); ++i) run_one(i);
      }
      for (const Status& st : statuses) {
        RETURN_IF_FAIL(st);
      }
    }
    size_t extra_stores = 0;
    for (size_t wi = 0; wi < worker_count_; ++wi) {
      const WorkerState& w = workers_[wi];
      for (const auto& s : w.sealed_stores) {
        if (s != nullptr && !s->Empty()) ++extra_stores;
      }
      if (w.spill_store != nullptr && !w.spill_store->Empty()) ++extra_stores;
    }
    if (extra_stores > 0) {
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        ReserveGeometric(atom.spill_stores, extra_stores);
        return Status::kSuccess;
      }));
    }
    for (size_t wi = 0; wi < worker_count_; ++wi) {
      WorkerState& w = workers_[wi];
      for (auto& s : w.sealed_stores) {
        if (s != nullptr && !s->Empty()) {
          atom.spill_stores.push_back(std::move(s));
        }
      }
      FreeContainer(w.sealed_stores);
      if (w.spill_store != nullptr && !w.spill_store->Empty()) {
        atom.spill_stores.push_back(std::move(w.spill_store));
      } else {
        w.spill_store.reset();
      }
      if (!spill_resident && atom.tuples.has_value() && w.tuples.has_value() &&
          !w.tuples->Empty()) {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          atom.tuples->AdoptFrom(std::move(*w.tuples));
          return Status::kSuccess;
        }));
        if (w.cache.has_value() && atom.cache.has_value()) {
          atom.cache->Absorb(std::move(*w.cache));
        }
      }
      w.tuples.reset();
      w.cache.reset();
    }
    if (!atom.tuples.has_value() || atom.tuples->Empty()) {
      atom.tuples.reset();
      atom.cache.reset();
    }
  }

  workers_.reset();
  worker_count_ = 0;
  uint64_t total_rows = atom.tuples.has_value() ? atom.tuples->RowCount() : 0;
  for (const auto& s : atom.spill_stores) {
    if (s != nullptr) total_rows += s->RowCount();
  }
  atom.row_count = total_rows;
  combined_ = true;
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocFreeJoinAtomSink::Finalize(
    PipelineContext* ctx) {
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (!combined_) {
    RETURN_IF_FAIL(Combine(ctx));
  }
  auto& atom = *state_->atoms[atom_idx_];
  uint64_t total_rows = atom.tuples.has_value() ? atom.tuples->RowCount() : 0;
  for (const auto& s : atom.spill_stores) {
    if (s != nullptr) total_rows += s->RowCount();
  }
  atom.row_count = total_rows;
  atom.finalized = true;
  return std::shared_ptr<PipelineSource>{};
}

void OocFreeJoinAtomSink::Explain(std::ostream& out, int indent) const {
  out << std::string(static_cast<size_t>(std::max(0, indent)), ' ') << label_
      << " atom=" << atom_idx_;
  if (state_ && atom_idx_ < state_->atoms.size() && state_->atoms[atom_idx_]) {
    out << " rows=" << state_->atoms[atom_idx_]->row_count;
  }
  out << "\n";
}

void OocFreeJoinAtomSink::DumpExplain(std::ostream& out, int indent) const {
  Explain(out, indent);
}

OocFreeJoinSource::OocFreeJoinSource(std::shared_ptr<OocFreeJoinState> state,
                                     std::string label)
    : state_(std::move(state)), label_(std::move(label)) {
  if (!state_) return;
  const size_t num_atoms = state_->spec.atoms.size();
  atom_referenced_.assign(num_atoms, false);
  atom_proj_slots_.resize(num_atoms);
  output_atom_col_.reserve(state_->spec.output_map.size());
  std::vector<std::unordered_map<size_t, size_t>> seen(num_atoms);
  for (const auto& ref : state_->spec.output_map) {
    if (ref.atom >= num_atoms) continue;
    atom_referenced_[ref.atom] = true;
    auto [it, inserted] =
        seen[ref.atom].emplace(ref.col, atom_proj_slots_[ref.atom].size());
    if (inserted) {
      atom_proj_slots_[ref.atom].push_back(ref.col);
    }
    output_atom_col_.emplace_back(ref.atom, it->second);
  }
}

OocFreeJoinSource::~OocFreeJoinSource() {
  for (size_t w = 0; w < worker_count_; ++w) {
    ReleaseParallelWorker(w);
  }
  workers_.reset();
  worker_count_ = 0;
  ReleaseShared();
}

void OocFreeJoinSource::ReleaseShared() noexcept {
  {
    std::lock_guard<std::mutex> lk(fallback_mu_);
    fallback_root_.reset();
  }
  if (state_ != nullptr) {
    state_->ReleaseAll();
  }
}

Status OocFreeJoinSource::BuildResidentTries(PipelineContext* ctx,
                                             size_t worker_count, bool* ok) {
  *ok = false;
  return RunAllocSafe([&]() -> Status {
    const auto& spec = state_->spec;
    const size_t num_atoms = spec.atoms.size();
    if (spec.levels.empty() || num_atoms == 0) return Status::kSuccess;

    // Validate all atoms are resident, finalized, and cross-atom key
    // compatible.
    std::vector<std::optional<std::pair<size_t, slot_t>>> var_canon(
        spec.num_vars);
    for (size_t a = 0; a < num_atoms; ++a) {
      auto& atom = *state_->atoms[a];
      if (!atom.finalized || atom.spilled || !atom.can_use_trie ||
          !atom.tuples.has_value() || !atom.cache.has_value() ||
          !atom.spill_stores.empty()) {
        return Status::kSuccess;
      }
      const auto& aspec = spec.atoms[a];
      if (aspec.key_vars.size() != aspec.key_slots.size()) {
        return Status::kSuccess;
      }
      for (size_t k = 0; k < aspec.key_vars.size(); ++k) {
        const size_t v = aspec.key_vars[k];
        const slot_t s = aspec.key_slots[k];
        if (v >= spec.num_vars || s >= atom.layout.ColumnCount() ||
            !IsHashableLayoutType(atom.layout.TypeAt(s))) {
          return Status::kSuccess;
        }
        if (!var_canon[v].has_value()) {
          var_canon[v] = {a, s};
        } else {
          const auto [ca, cs] = *var_canon[v];
          const auto& cl = state_->atoms[ca]->layout;
          if (cl.TypeAt(cs) != atom.layout.TypeAt(s) ||
              cl.IsUnsignedAt(cs) != atom.layout.IsUnsignedAt(s) ||
              spec.atoms[ca].schema.GetColumn(cs).IsBool() !=
                  aspec.schema.GetColumn(s).IsBool() ||
              (cl.TypeAt(cs) == ValueType::kNumeric &&
               (cl.DecimalLayoutAt(cs) != atom.layout.DecimalLayoutAt(s) ||
                cl.DecimalScaleAt(cs) != atom.layout.DecimalScaleAt(s)))) {
            return Status::kSuccess;
          }
        }
      }
    }

    // Build per-atom level -> key-group schedule.
    for (size_t a = 0; a < num_atoms; ++a) {
      auto& atom = *state_->atoms[a];
      atom.groups.clear();
      atom.level_to_group.assign(spec.levels.size(), kFjNil);
    }
    for (size_t t = 0; t < spec.levels.size(); ++t) {
      const auto& lvl = spec.levels[t];
      if (lvl.vars.empty() || lvl.cover_atom >= num_atoms) {
        return Status::kSuccess;
      }
      auto register_atom = [&](size_t a) -> bool {
        if (a >= num_atoms) return false;
        auto& atom = *state_->atoms[a];
        if (atom.level_to_group[t] != kFjNil) return false;
        const auto& aspec = spec.atoms[a];
        OocFreeJoinState::AtomTrieGroup g;
        g.key_slots.reserve(lvl.vars.size());
        for (size_t v : lvl.vars) {
          bool found = false;
          for (size_t k = 0; k < aspec.key_vars.size(); ++k) {
            if (aspec.key_vars[k] == v) {
              g.key_slots.push_back(aspec.key_slots[k]);
              found = true;
              break;
            }
          }
          if (!found) return false;
        }
        g.single_i64 = g.key_slots.size() == 1 &&
                       IsSingleInt64Like(atom.layout.TypeAt(g.key_slots[0]));
        atom.level_to_group[t] = static_cast<uint32_t>(atom.groups.size());
        atom.groups.push_back(std::move(g));
        return true;
      };
      if (!register_atom(lvl.cover_atom)) return Status::kSuccess;
      for (size_t p : lvl.probe_atoms) {
        if (!register_atom(p)) return Status::kSuccess;
      }
    }

    auto build_table = [&](OocFreeJoinState::AtomData& atom, size_t group_idx,
                           uint32_t begin, uint32_t end,
                           uint32_t* out_table_id) -> StatusOr<bool> {
      const uint32_t len = end - begin;
      if (len == 0) return false;
      const auto& grp = atom.groups[group_idx];
      constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();
      if (static_cast<size_t>(len) > (kMaxSize >> 2)) return false;
      const size_t nbuckets =
          NextPow2(std::max<size_t>(8, static_cast<size_t>(len) * 2));
      constexpr size_t kPerRowBytes =
          sizeof(OocFreeJoinState::AtomTrieTable::Entry) + sizeof(uint32_t) +
          sizeof(const uint8_t*);
      if (nbuckets > kMaxSize / sizeof(uint32_t) ||
          static_cast<size_t>(len) > kMaxSize / kPerRowBytes) {
        return false;
      }
      const size_t bucket_bytes = nbuckets * sizeof(uint32_t);
      const size_t row_bytes = static_cast<size_t>(len) * kPerRowBytes;
      if (bucket_bytes > kMaxSize - row_bytes) return false;
      const size_t est_bytes = bucket_bytes + row_bytes;
      if (!atom.trie_cache->Reserve(est_bytes)) {
        return false;
      }
      OocFreeJoinState::AtomTrieTable tbl;
      std::vector<uint32_t> counts;
      std::vector<uint32_t> row_entry;
      std::vector<const uint8_t*> reordered;
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        tbl.heads.assign(nbuckets, kFjNil);
        tbl.mask = nbuckets - 1;
        tbl.entries.reserve(std::min<size_t>(len, 1024));
        row_entry.resize(len);
        counts.reserve(std::min<size_t>(len, 1024));
        reordered.resize(len);
        return Status::kSuccess;
      }));
      for (uint32_t i = 0; i < len; ++i) {
        RETURN_IF_FAIL(PollFjCancel(ctx, i));
        const uint8_t* rptr = atom.ptrs[begin + i];
        const uint64_t h =
            HashGroupKey(atom.layout, rptr, grp.key_slots, grp.single_i64);
        const size_t b = h & tbl.mask;
        uint32_t e = tbl.heads[b];
        while (e != kFjNil) {
          if (tbl.entries[e].hash == h &&
              GroupKeyEqual(atom.layout, tbl.entries[e].key_ptr, grp.key_slots,
                            atom.layout, rptr, grp.key_slots, grp.single_i64)) {
            break;
          }
          e = tbl.entries[e].next;
        }
        if (e == kFjNil) {
          if (tbl.entries.size() >= static_cast<size_t>(kFjNil)) {
            atom.trie_cache->Release(est_bytes);
            return false;
          }
          e = static_cast<uint32_t>(tbl.entries.size());
          RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
            tbl.entries.push_back(
                OocFreeJoinState::AtomTrieTable::Entry{.hash = h,
                                                       .key_ptr = rptr,
                                                       .begin = 0,
                                                       .end = 0,
                                                       .next = tbl.heads[b],
                                                       .child_table = kFjNil});
            counts.push_back(0);
            return Status::kSuccess;
          }));
          tbl.heads[b] = e;
        }
        row_entry[i] = e;
        ++counts[e];
      }
      uint32_t cursor = begin;
      std::vector<uint32_t> write_pos(tbl.entries.size());
      for (size_t e = 0; e < tbl.entries.size(); ++e) {
        tbl.entries[e].begin = cursor;
        write_pos[e] = cursor - begin;
        cursor += counts[e];
        tbl.entries[e].end = cursor;
      }
      for (uint32_t i = 0; i < len; ++i) {
        RETURN_IF_FAIL(PollFjCancel(ctx, i));
        const uint32_t e = row_entry[i];
        reordered[write_pos[e]++] = atom.ptrs[begin + i];
      }
      std::memcpy(atom.ptrs.data() + begin, reordered.data(),
                  len * sizeof(const uint8_t*));
      if (atom.tables.size() >= static_cast<size_t>(kFjNil)) {
        atom.trie_cache->Release(est_bytes);
        return false;
      }
      *out_table_id = static_cast<uint32_t>(atom.tables.size());
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        atom.tables.push_back(std::move(tbl));
        return Status::kSuccess;
      }));
      return true;
    };

    for (size_t a = 0; a < num_atoms; ++a) {
      auto& atom = *state_->atoms[a];
      if (atom.groups.empty()) return Status::kSuccess;
      const size_t n = atom.tuples->RowCount();
      if (n == 0 || n >= static_cast<size_t>(kFjNil) ||
          n > std::numeric_limits<size_t>::max() / sizeof(const uint8_t*)) {
        return Status::kSuccess;
      }
      const size_t ptr_bytes = n * sizeof(const uint8_t*);
      if (!atom.trie_cache.has_value()) {
        atom.trie_cache.emplace(
            &ctx->grant,
            ComputeOocGrantRefillBytes(ctx->OperatorBudgetBytes(), 4096));
      }
      if (!atom.trie_cache->Reserve(ptr_bytes)) return Status::kSuccess;
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        atom.tuples->BuildRowIndex(&atom.ptrs);
        return Status::kSuccess;
      }));
      ASSIGN_OR_RETURN(
          bool, root_ok,
          build_table(atom, 0, 0, static_cast<uint32_t>(n), &atom.root_table));
      if (!root_ok) return Status::kSuccess;
      // Build sub-level hash tables only for buckets larger than
      // kFjLinearThreshold (core Free Join optimization).
      std::vector<uint32_t> cur_tables = {atom.root_table};
      for (size_t g = 1; g < atom.groups.size(); ++g) {
        std::vector<uint32_t> next_tables;
        for (uint32_t tid : cur_tables) {
          const size_t entry_count = atom.tables[tid].entries.size();
          for (size_t e = 0; e < entry_count; ++e) {
            RETURN_IF_FAIL(PollFjCancel(ctx, e));
            const uint32_t eb = atom.tables[tid].entries[e].begin;
            const uint32_t ee = atom.tables[tid].entries[e].end;
            if (ee - eb <= kFjLinearThreshold) continue;
            uint32_t child_id = kFjNil;
            ASSIGN_OR_RETURN(bool, child_ok,
                             build_table(atom, g, eb, ee, &child_id));
            if (!child_ok) return Status::kSuccess;
            atom.tables[tid].entries[e].child_table = child_id;
            next_tables.push_back(child_id);
          }
        }
        cur_tables = std::move(next_tables);
      }
    }

    root_init_ranges_.resize(num_atoms);
    for (size_t a = 0; a < num_atoms; ++a) {
      const auto& atom = *state_->atoms[a];
      root_init_ranges_[a] = ActiveSlice{
          .is_contiguous = true,
          .begin = 0,
          .end = static_cast<uint32_t>(atom.ptrs.size()),
          .node_id = atom.root_table,
          .small_len = 0,
      };
    }
    // Choose the root-level iteration atom once (runtime min-cover) so
    // parallel workers dynamically claim disjoint root ranges with zero locks.
    const auto& lvl0 = spec.levels[0];
    size_t best_atom = lvl0.cover_atom;
    size_t best_count = SIZE_MAX;
    auto consider = [&](size_t a) {
      const auto& sl = root_init_ranges_[a];
      const size_t est =
          sl.node_id != ActiveSlice::kNoTable
              ? state_->atoms[a]->tables[sl.node_id].entries.size()
              : sl.Count();
      if (est < best_count) {
        best_count = est;
        best_atom = a;
      }
    };
    consider(lvl0.cover_atom);
    for (size_t p : lvl0.probe_atoms) consider(p);
    root_iter_atom_ = best_atom;
    const auto& isl0 = root_init_ranges_[best_atom];
    if (isl0.node_id != ActiveSlice::kNoTable) {
      root_use_table_ = true;
      root_iter_table_ = isl0.node_id;
      root_end_pos_ = static_cast<uint32_t>(
          state_->atoms[best_atom]->tables[isl0.node_id].entries.size());
    } else {
      root_use_table_ = false;
      root_iter_table_ = ActiveSlice::kNoTable;
      root_end_pos_ = isl0.Count();
    }
    const size_t wc = std::max<size_t>(1, worker_count);
    root_chunk_size_ = std::max<uint32_t>(
        1U, std::min<uint32_t>(
                16U, root_end_pos_ /
                         std::max<uint32_t>(
                             1U, static_cast<uint32_t>(
                                     std::min<size_t>(wc, 1024U) * 4U))));
    next_root_pos_.store(0, std::memory_order_release);
    workers_ = std::make_unique<PullCursor[]>(wc);
    worker_count_ = wc;
    for (size_t w = 0; w < wc; ++w) {
      PullCursor& cursor = workers_[w];
      cursor.frames.resize(spec.levels.size());
      for (auto& f : cursor.frames) {
        f.initialized = false;
        f.saved_ranges.resize(num_atoms);
      }
      cursor.cur_ranges = root_init_ranges_;
      cursor.leaf_pos.assign(num_atoms, 0);
      cursor.atom_out_ptrs.resize(num_atoms);
    }
    *ok = true;
    return Status::kSuccess;
  });
}

Status OocFreeJoinSource::OpenFallbackChain(PipelineContext* ctx,
                                            size_t worker_count) {
  return RunAllocSafe([&]() -> Status {
    use_fallback_ = true;
    state_->used_fallback.store(true, std::memory_order_release);
    const auto& spec = state_->spec;
    const size_t num_atoms = spec.atoms.size();
    const size_t team = std::max<size_t>(
        1, ParallelWorkerCount(std::max<size_t>(1, worker_count)));
    const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();

    // Drop any partial resident tries first (free-before-release), then spill
    // remaining resident TupleDataCollections into sharded SpillableStores in
    // parallel when under memory pressure or force_spill. Otherwise move them
    // directly into parallel-pull FreeJoinAtomSources (zero copy) and release
    // atom guards so the fallback OocHashBuildSink chain never double-counts
    // ActiveConsumerGuard.
    std::vector<std::shared_ptr<FreeJoinAtomSource>> atom_sources(num_atoms);
    for (size_t a = 0; a < num_atoms; ++a) {
      auto& atom = *state_->atoms[a];
      FreeContainer(atom.tables);
      FreeContainer(atom.ptrs);
      atom.trie_cache.reset();
      if (atom.tuples.has_value() && !atom.tuples->Empty() &&
          ShouldSpillResidentForFallback(ctx, force_spill)) {
        const size_t blocks = atom.tuples->BlockCount();
        const size_t op_budget = ctx->OperatorBudgetBytes();
        const size_t budget_cap =
            (ctx->grant.GrantedBytes() > 0 && op_budget < (size_t{1} << 20))
                ? std::max<size_t>(1, op_budget / (size_t{128} << 10))
                : team;
        const size_t shards =
            std::max<size_t>(1, std::min({team, blocks, budget_cap}));
        std::vector<std::unique_ptr<SpillableStore>> new_stores(shards);
        std::vector<Status> statuses(shards, Status::kSuccess);
        std::atomic<bool> stop{false};
        auto spill_shard = [&](size_t s) {
          if (stop.load(std::memory_order_acquire)) return;
          const size_t b0 = (blocks * s) / shards;
          const size_t b1 = (blocks * (s + 1)) / shards;
          if (b0 >= b1) return;
          Status st = CheckOocCancel(ctx);
          if (st.ok()) {
            st = RunExceptionSafe(
                [&]() -> Status {
                  auto store = std::make_unique<SpillableStore>(
                      MakeAtomSpillOptions(ctx, shards, /*force_spill=*/true));
                  RETURN_IF_FAIL(SpillTupleRangeToStore(ctx, *atom.tuples, b0,
                                                        b1, store.get()));
                  RETURN_IF_FAIL(store->ForceSpill());
                  RETURN_IF_FAIL(store->Seal());
                  if (!store->Empty()) {
                    new_stores[s] = std::move(store);
                  }
                  return Status::kSuccess;
                },
                "FreeJoin fallback atom spill failed");
          }
          if (!st.ok()) {
            statuses[s] = std::move(st);
            stop.store(true, std::memory_order_release);
          }
        };
        if (shards > 1) {
          RETURN_IF_FAIL(RunParallelTasks(shards, spill_shard));
        } else {
          spill_shard(0);
        }
        for (const Status& st : statuses) {
          RETURN_IF_FAIL(st);
        }
        ReserveGeometric(atom.spill_stores, shards);
        for (auto& ns : new_stores) {
          if (ns != nullptr && !ns->Empty()) {
            atom.spill_stores.push_back(std::move(ns));
          }
        }
        atom.tuples.reset();
        atom.cache.reset();
      } else if (!atom.tuples.has_value() || atom.tuples->Empty()) {
        atom.tuples.reset();
        atom.cache.reset();
      }
      atom.guard.reset();
      std::vector<std::unique_ptr<SpillableStore>> stores =
          std::move(atom.spill_stores);
      FreeContainer(atom.spill_stores);
      std::erase_if(stores, [](const std::unique_ptr<SpillableStore>& s) {
        return s == nullptr || s->Empty();
      });
      atom_sources[a] = std::make_shared<FreeJoinAtomSource>(
          std::move(atom.tuples), std::move(atom.cache), std::move(stores),
          atom.row_count, "FreeJoinFallbackAtom" + std::to_string(a));
      atom.tuples.reset();
      atom.cache.reset();
    }

    // Pick a connected atom join order minimizing atom row_count at each step
    // and building the strictly smaller exact side on the first join.
    size_t start_atom = 0;
    uint64_t start_rows = state_->atoms[0]->row_count;
    for (size_t a = 1; a < num_atoms; ++a) {
      if (state_->atoms[a]->row_count < start_rows) {
        start_rows = state_->atoms[a]->row_count;
        start_atom = a;
      }
    }
    std::vector<bool> joined(num_atoms, false);
    std::vector<size_t> atom_offset(num_atoms, 0);
    std::unordered_map<size_t, size_t> var_to_slot;
    auto register_vars = [&](size_t a, size_t base_col) {
      const auto& aspec = spec.atoms[a];
      for (size_t k = 0; k < aspec.key_vars.size(); ++k) {
        var_to_slot.emplace(aspec.key_vars[k], base_col + aspec.key_slots[k]);
      }
    };
    joined[start_atom] = true;
    Schema cur_schema = spec.atoms[start_atom].schema;
    register_vars(start_atom, 0);
    std::shared_ptr<PipelineSource> cur_src =
        std::move(atom_sources[start_atom]);
    for (size_t step = 1; step < num_atoms; ++step) {
      size_t next_atom = kFjNil;
      uint64_t best_rows = std::numeric_limits<uint64_t>::max();
      std::vector<slot_t> lcols;
      std::vector<slot_t> rcols;
      for (size_t a = 0; a < num_atoms; ++a) {
        if (joined[a]) continue;
        std::vector<slot_t> lc;
        std::vector<slot_t> rc;
        const auto& aspec = spec.atoms[a];
        for (size_t k = 0; k < aspec.key_vars.size(); ++k) {
          const auto it = var_to_slot.find(aspec.key_vars[k]);
          if (it != var_to_slot.end()) {
            lc.push_back(it->second);
            rc.push_back(aspec.key_slots[k]);
          }
        }
        if (!lc.empty() && state_->atoms[a]->row_count < best_rows) {
          best_rows = state_->atoms[a]->row_count;
          next_atom = a;
          lcols = std::move(lc);
          rcols = std::move(rc);
        }
      }
      if (next_atom == kFjNil) {
        return StatusError(StatusCode::kInvalidArgument,
                           "FreeJoin fallback graph is disconnected");
      }
      const Schema& rschema = spec.atoms[next_atom].schema;
      const bool build_left = (step == 1 && start_rows < best_rows);
      OocHashJoinSpec jspec;
      jspec.left_schema = cur_schema;
      jspec.right_schema = rschema;
      jspec.left_cols = std::move(lcols);
      jspec.right_cols = std::move(rcols);
      jspec.kind = JoinKind::kInner;
      jspec.build_left = build_left;
      auto jctx = std::make_shared<OocHashJoinContext>(std::move(jspec));
      auto build_sink = std::make_shared<OocHashBuildSink>(
          jctx,
          build_left ? "FreeJoinFallbackBuildLeft" : "FreeJoinFallbackBuild");
      std::shared_ptr<PipelineSource> right_src =
          std::move(atom_sources[next_atom]);
      std::shared_ptr<PipelineSource> build_src =
          build_left ? cur_src : right_src;
      std::shared_ptr<PipelineSource> probe_src =
          build_left ? right_src : cur_src;

      size_t build_workers = 1;
      if (team > 1 && build_src->SupportsParallelPull() &&
          build_sink->SupportsParallelConsume()) {
        size_t cap = team;
        if (auto mw = build_src->MaxParallelWorkers(ctx); mw.has_value()) {
          cap = std::min(cap, *mw);
        }
        if (ctx->grant.GrantedBytes() > 0) {
          cap = std::min(cap, QueryMemoryGrant::ComputeEffectiveDop(
                                  cap, ctx->OperatorBudgetBytes(),
                                  build_sink->MinWorkerBudgetBytes()));
        }
        build_workers = std::max<size_t>(1, cap);
      }
      RETURN_IF_FAIL(build_sink->Init(ctx, build_workers));
      if (build_workers > 1) {
        RETURN_IF_FAIL(build_src->OpenParallel(ctx, build_workers));
        std::vector<Status> statuses(build_workers, Status::kSuccess);
        std::atomic<bool> stop{false};
        auto pump_worker = [&](size_t wid) {
          ScopeExit release_lane(
              [&]() noexcept { build_src->ReleaseParallelWorker(wid); });
          TileArena wire_arena = MakePipelineWireArena();
          TileView tile;
          ScopeExit release_arena([&]() noexcept {
            tile.Reset();
            wire_arena.ReleaseAll();
          });
          const Status st = RunExceptionSafe(
              [&]() -> Status {
                bool retried = false;
                while (!stop.load(std::memory_order_acquire)) {
                  RETURN_IF_FAIL(CheckOocCancel(ctx));
                  ResetWireTile(ctx, wire_arena, tile);
                  StatusOr<bool> got_or = build_src->NextTileParallel(
                      ctx, wid, wire_arena, &tile, kDefaultVectorSize);
                  if (!got_or.HasValue()) {
                    if (got_or.GetStatus().GetCode() ==
                            StatusCode::kMemoryLimitExceeded &&
                        !retried) {
                      retried = true;
                      ResetWireTile(ctx, wire_arena, tile, /*release=*/true);
                      RETURN_IF_FAIL(ctx->Reclaim(
                          *build_sink, wid,
                          PipelineContext::ReclaimCause::kFailedPull));
                      continue;
                    }
                    return got_or.GetStatus();
                  }
                  retried = false;
                  if (!got_or.Value()) break;
                  RETURN_IF_FAIL(build_sink->ConsumeTile(ctx, wid, tile));
                  if (ctx->grant.SpillRequested()) {
                    ResetWireTile(ctx, wire_arena, tile, /*release=*/true);
                    RETURN_IF_FAIL(ctx->Reclaim(*build_sink, wid));
                  }
                }
                return Status::kSuccess;
              },
              "FreeJoin fallback parallel hash build failed");
          if (!st.ok()) {
            statuses[wid] = st;
            stop.store(true, std::memory_order_release);
          }
        };
        RETURN_IF_FAIL(RunParallelTasks(build_workers, pump_worker));
        for (const Status& st : statuses) {
          RETURN_IF_FAIL(st);
        }
      } else {
        RETURN_IF_FAIL(build_src->Open(ctx));
        TileArena wire_arena = MakePipelineWireArena();
        TileView tile;
        ScopeExit release_arena([&]() noexcept {
          tile.Reset();
          wire_arena.ReleaseAll();
        });
        bool retried = false;
        while (true) {
          RETURN_IF_FAIL(CheckOocCancel(ctx));
          ResetWireTile(ctx, wire_arena, tile);
          StatusOr<bool> got_or =
              build_src->NextTile(ctx, wire_arena, &tile, kDefaultVectorSize);
          if (!got_or.HasValue()) {
            if (got_or.GetStatus().GetCode() ==
                    StatusCode::kMemoryLimitExceeded &&
                !retried) {
              retried = true;
              ResetWireTile(ctx, wire_arena, tile, /*release=*/true);
              RETURN_IF_FAIL(
                  ctx->Reclaim(*build_sink, std::nullopt,
                               PipelineContext::ReclaimCause::kFailedPull));
              continue;
            }
            return got_or.GetStatus();
          }
          retried = false;
          if (!got_or.Value()) break;
          RETURN_IF_FAIL(build_sink->ConsumeTile(ctx, 0, tile));
          if (ctx->grant.SpillRequested()) {
            ResetWireTile(ctx, wire_arena, tile, /*release=*/true);
            RETURN_IF_FAIL(ctx->Reclaim(*build_sink));
          }
        }
      }
      RETURN_IF_FAIL(build_sink->Combine(ctx));
      // Release the consumed build source (and its stores/tuples) before
      // Finalize constructs the hash index.
      build_src.reset();
      if (build_left) {
        cur_src.reset();
      } else {
        right_src.reset();
      }
      RETURN_IF_FAIL(build_sink->Finalize(ctx).GetStatus());
      cur_src = std::make_shared<OocAdaptiveHashProbeSource>(
          std::move(jctx), std::move(probe_src),
          std::vector<std::shared_ptr<PipelineOperator>>{},
          "FreeJoinFallbackHash");
      atom_offset[next_atom] = cur_schema.ColumnCount();
      register_vars(next_atom, cur_schema.ColumnCount());
      cur_schema = cur_schema + rschema;
      joined[next_atom] = true;
    }
    fallback_output_slots_.clear();
    fallback_output_slots_.reserve(spec.output_map.size());
    for (const auto& ref : spec.output_map) {
      fallback_output_slots_.push_back(atom_offset[ref.atom] + ref.col);
    }
    size_t fb_workers = 1;
    if (worker_count > 1 && cur_src->SupportsParallelPull()) {
      size_t cap = worker_count;
      if (auto mw = cur_src->MaxParallelWorkers(ctx); mw.has_value()) {
        cap = std::min(cap, *mw);
      }
      fb_workers = std::max<size_t>(1, cap);
    }
    fallback_parallel_ = fb_workers > 1;
    fallback_workers_ = fb_workers;
    fallback_root_ = std::move(cur_src);
    if (fallback_parallel_) {
      return fallback_root_->OpenParallel(ctx, fb_workers);
    }
    return fallback_root_->Open(ctx);
  });
}

Status OocFreeJoinSource::Open(PipelineContext* ctx) {
  return OpenParallel(ctx, 1);
}

Status OocFreeJoinSource::OpenParallel(PipelineContext* ctx,
                                       size_t worker_count) {
  RETURN_IF_FAIL(PollFjCancel(ctx, 0));
  if (ctx == nullptr || !state_) return Status::kInvalidArgument;
  std::lock_guard<std::mutex> lk(state_->mu);
  if (open_failed_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin source already failed to open");
  }
  if (opened_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin source is already open and cannot be reset");
  }
  if (state_->released.load(std::memory_order_acquire)) {
    open_failed_ = true;
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin state already released");
  }
  auto fail_open = [&](const Status& st) -> Status {
    open_failed_ = true;
    workers_.reset();
    worker_count_ = 0;
    ReleaseShared();
    return st;
  };
  const Status vst = ValidateFreeJoinSpec(state_->spec);
  if (!vst.ok()) return fail_open(vst);
  if (output_atom_col_.size() != state_->spec.output_map.size()) {
    return fail_open(StatusError(StatusCode::kInvalidArgument,
                                 "FreeJoin output_map width mismatch"));
  }
  for (size_t a = 0; a < state_->atoms.size(); ++a) {
    if (!state_->atoms[a] || !state_->atoms[a]->finalized) {
      return fail_open(StatusError(StatusCode::kInvalidArgument,
                                   "FreeJoin atom build not finalized"));
    }
    if (state_->atoms[a]->row_count == 0) {
      state_->ReleaseAll();
      empty_short_circuit_ = true;
      opened_.store(true, std::memory_order_release);
      return Status::kSuccess;
    }
  }
  const size_t wc = std::max<size_t>(1, worker_count);
  failed_.store(false, std::memory_order_relaxed);
  if (!state_->force_fallback.load(std::memory_order_acquire) &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    bool ok = false;
    const Status bst = BuildResidentTries(ctx, wc, &ok);
    if (!bst.ok()) return fail_open(bst);
    if (ok) {
      active_workers_.store(wc, std::memory_order_release);
      opened_.store(true, std::memory_order_release);
      return Status::kSuccess;
    }
  }
  const Status wst = RunAllocSafe([&]() -> Status {
    workers_ = std::make_unique<PullCursor[]>(wc);
    worker_count_ = wc;
    return Status::kSuccess;
  });
  if (!wst.ok()) return fail_open(wst);
  const Status fst = OpenFallbackChain(ctx, wc);
  if (!fst.ok()) return fail_open(fst);
  active_workers_.store(wc, std::memory_order_release);
  opened_.store(true, std::memory_order_release);
  return Status::kSuccess;
}

bool OocFreeJoinSource::AdvanceToNextLeaf(PipelineContext* ctx,
                                          PullCursor& cursor, Status* err) {
  const auto& levels = state_->spec.levels;
  const size_t num_levels = levels.size();
  size_t t = num_levels - 1;
  if (!cursor.frames[0].initialized) {
    t = 0;
  }
  auto claim_root_chunk = [&](LevelFrame& f) -> bool {
    const uint64_t pos =
        next_root_pos_.fetch_add(root_chunk_size_, std::memory_order_relaxed);
    if (pos >= static_cast<uint64_t>(root_end_pos_)) {
      return false;
    }
    const uint64_t end =
        std::min<uint64_t>(pos + root_chunk_size_, root_end_pos_);
    f.iter_atom = root_iter_atom_;
    f.use_table = root_use_table_;
    f.iter_table = root_iter_table_;
    f.cur_pos = static_cast<uint32_t>(pos);
    f.end_pos = static_cast<uint32_t>(end);
    f.saved_ranges = root_init_ranges_;
    f.initialized = true;
    return true;
  };
  uint64_t iter = 0;
  while (true) {
    const Status cst = PollFjCancel(ctx, iter++);
    if (cst != Status::kSuccess) {
      *err = cst;
      return false;
    }
    LevelFrame& frame = cursor.frames[t];
    const auto& lvl = levels[t];
    if (!frame.initialized) {
      if (t == 0) {
        if (!claim_root_chunk(frame)) {
          cursor.exhausted = true;
          return false;
        }
      } else {
        // Pick the participant with the fewest active entries (runtime
        // min-cover for strict AGM worst-case optimality under skew).
        size_t best_atom = lvl.cover_atom;
        size_t best_count = SIZE_MAX;
        auto consider = [&](size_t a) {
          const auto& sl = cursor.cur_ranges[a];
          const size_t est =
              sl.node_id != ActiveSlice::kNoTable
                  ? state_->atoms[a]->tables[sl.node_id].entries.size()
                  : sl.Count();
          if (est < best_count) {
            best_count = est;
            best_atom = a;
          }
        };
        consider(lvl.cover_atom);
        for (size_t p : lvl.probe_atoms) consider(p);
        frame.iter_atom = best_atom;
        const auto& isl = cursor.cur_ranges[best_atom];
        if (isl.node_id != ActiveSlice::kNoTable) {
          frame.use_table = true;
          frame.iter_table = isl.node_id;
          frame.cur_pos = 0;
          frame.end_pos = static_cast<uint32_t>(
              state_->atoms[best_atom]->tables[isl.node_id].entries.size());
        } else {
          frame.use_table = false;
          frame.iter_table = ActiveSlice::kNoTable;
          frame.cur_pos = 0;
          frame.end_pos = isl.Count();
        }
        frame.saved_ranges = cursor.cur_ranges;
        frame.initialized = true;
      }
    }

    bool descended = false;
    while (frame.cur_pos < frame.end_pos) {
      const Status lcst = PollFjCancel(ctx, iter++);
      if (lcst != Status::kSuccess) {
        *err = lcst;
        return false;
      }
      cursor.cur_ranges = frame.saved_ranges;
      const uint32_t pos = frame.cur_pos++;
      const size_t ia = frame.iter_atom;
      const auto& iatom = *state_->atoms[ia];
      const uint32_t igrp_idx = iatom.level_to_group[t];
      const auto& igrp = iatom.groups[igrp_idx];
      const uint8_t* sample_ptr = nullptr;
      uint64_t sample_hash = 0;
      if (frame.use_table) {
        const auto& entry = iatom.tables[frame.iter_table].entries[pos];
        sample_ptr = entry.key_ptr;
        sample_hash = entry.hash;
        cursor.cur_ranges[ia] = ActiveSlice{
            .is_contiguous = true,
            .begin = entry.begin,
            .end = entry.end,
            .node_id = entry.child_table,
            .small_len = 0,
        };
      } else {
        const uint32_t row_idx = frame.saved_ranges[ia].RowAt(pos);
        sample_ptr = iatom.ptrs[row_idx];
        sample_hash = HashGroupKey(iatom.layout, sample_ptr, igrp.key_slots,
                                   igrp.single_i64);
        cursor.cur_ranges[ia] = ActiveSlice{
            .is_contiguous = true,
            .begin = row_idx,
            .end = row_idx + 1,
            .node_id = ActiveSlice::kNoTable,
            .small_len = 0,
        };
      }

      bool all_matched = true;
      auto probe_one = [&](size_t pa) -> bool {
        if (pa == ia) return true;
        const auto& patom = *state_->atoms[pa];
        const uint32_t pgrp_idx = patom.level_to_group[t];
        const auto& pgrp = patom.groups[pgrp_idx];
        const ActiveSlice& psl = frame.saved_ranges[pa];
        if (psl.node_id != ActiveSlice::kNoTable) {
          const auto& ptbl = patom.tables[psl.node_id];
          uint32_t e = ptbl.heads[sample_hash & ptbl.mask];
          while (e != kFjNil) {
            if (ptbl.entries[e].hash == sample_hash &&
                GroupKeyEqual(patom.layout, ptbl.entries[e].key_ptr,
                              pgrp.key_slots, iatom.layout, sample_ptr,
                              igrp.key_slots, igrp.single_i64)) {
              cursor.cur_ranges[pa] = ActiveSlice{
                  .is_contiguous = true,
                  .begin = ptbl.entries[e].begin,
                  .end = ptbl.entries[e].end,
                  .node_id = ptbl.entries[e].child_table,
                  .small_len = 0,
              };
              return true;
            }
            e = ptbl.entries[e].next;
          }
          return false;
        }
        ActiveSlice matched_slice;
        matched_slice.is_contiguous = false;
        matched_slice.node_id = ActiveSlice::kNoTable;
        matched_slice.small_len = 0;
        const uint32_t pc = psl.Count();
        for (uint32_t i = 0; i < pc; ++i) {
          const uint32_t row_idx = psl.RowAt(i);
          if (GroupKeyEqual(patom.layout, patom.ptrs[row_idx], pgrp.key_slots,
                            iatom.layout, sample_ptr, igrp.key_slots,
                            igrp.single_i64)) {
            if (matched_slice.small_len < ActiveSlice::kLinearThreshold) {
              matched_slice.small_rows[matched_slice.small_len++] = row_idx;
            }
          }
        }
        if (matched_slice.small_len == 0) return false;
        cursor.cur_ranges[pa] = matched_slice;
        return true;
      };

      if (!probe_one(lvl.cover_atom)) {
        all_matched = false;
      } else {
        for (size_t pa : lvl.probe_atoms) {
          if (!probe_one(pa)) {
            all_matched = false;
            break;
          }
        }
      }
      if (!all_matched) continue;
      if (t + 1 == num_levels) {
        cursor.leaf_pos.assign(state_->atoms.size(), 0);
        cursor.have_leaf = true;
        return true;
      }
      ++t;
      cursor.frames[t].initialized = false;
      descended = true;
      break;
    }
    if (descended) continue;
    frame.initialized = false;
    if (t == 0) {
      if (claim_root_chunk(frame)) {
        continue;
      }
      cursor.exhausted = true;
      return false;
    }
    --t;
  }
}

Status OocFreeJoinSource::EmitBufferedBatch(PullCursor& cursor,
                                            TileArena& arena, TileView* out,
                                            uint32_t count) {
  return RunAllocSafe([&]() -> Status {
    const size_t num_atoms = state_->atoms.size();
    std::vector<TileView> gathered(num_atoms);
    for (size_t a = 0; a < num_atoms; ++a) {
      if (!atom_referenced_[a]) continue;
      RETURN_IF_FAIL(state_->atoms[a]->tuples->GatherRowsToTile(
          std::span<const uint8_t* const>(cursor.atom_out_ptrs[a]).first(count),
          arena, &gathered[a], atom_proj_slots_[a], /*copy_strings=*/true));
    }
    std::vector<TileColumnView> out_cols;
    out_cols.reserve(output_atom_col_.size());
    for (const auto& [atom_idx, proj_col] : output_atom_col_) {
      out_cols.push_back(gathered[atom_idx].Col(proj_col));
    }
    out->Reset();
    out->SetColumns(count, std::move(out_cols));
    state_->output_rows.fetch_add(count, std::memory_order_relaxed);
    return Status::kSuccess;
  });
}

StatusOr<bool> OocFreeJoinSource::NextResidentTile(PipelineContext* ctx,
                                                   PullCursor& cursor,
                                                   TileArena& arena,
                                                   TileView* out,
                                                   size_t max_rows) {
  const size_t num_atoms = state_->atoms.size();
  const uint32_t cap =
      static_cast<uint32_t>(std::min<size_t>(max_rows, kDefaultVectorSize));
  if (cursor.pending_emit_count > 0) {
    const uint32_t emit_n = std::min(cursor.pending_emit_count, cap);
    RETURN_IF_FAIL(EmitBufferedBatch(cursor, arena, out, emit_n));
    const uint32_t rem = cursor.pending_emit_count - emit_n;
    if (rem > 0) {
      for (size_t a = 0; a < num_atoms; ++a) {
        if (!atom_referenced_[a]) continue;
        std::memmove(cursor.atom_out_ptrs[a].data(),
                     cursor.atom_out_ptrs[a].data() + emit_n,
                     static_cast<size_t>(rem) * sizeof(const uint8_t*));
        cursor.atom_out_ptrs[a].resize(rem);
      }
    }
    cursor.pending_emit_count = rem;
    return true;
  }
  for (size_t a = 0; a < num_atoms; ++a) {
    cursor.atom_out_ptrs[a].clear();
    if (atom_referenced_[a]) {
      RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
        cursor.atom_out_ptrs[a].reserve(cap);
        return Status::kSuccess;
      }));
    }
  }
  uint32_t count = 0;
  while (count < cap) {
    RETURN_IF_FAIL(PollFjCancel(ctx, count));
    if (!cursor.have_leaf) {
      if (cursor.exhausted) break;
      Status err = Status::kSuccess;
      if (!AdvanceToNextLeaf(ctx, cursor, &err)) {
        RETURN_IF_FAIL(err);
        break;
      }
    }
    for (size_t a = 0; a < num_atoms; ++a) {
      if (!atom_referenced_[a]) continue;
      const uint32_t row_idx = cursor.cur_ranges[a].RowAt(cursor.leaf_pos[a]);
      cursor.atom_out_ptrs[a].push_back(state_->atoms[a]->ptrs[row_idx]);
    }
    ++count;
    // Advance Cartesian product odometer across atoms.
    size_t idx = num_atoms;
    while (idx > 0) {
      --idx;
      ++cursor.leaf_pos[idx];
      if (cursor.leaf_pos[idx] < cursor.cur_ranges[idx].Count()) break;
      cursor.leaf_pos[idx] = 0;
      if (idx == 0) {
        cursor.have_leaf = false;
      }
    }
  }
  if (count == 0) {
    return false;
  }
  cursor.pending_emit_count = count;
  RETURN_IF_FAIL(EmitBufferedBatch(cursor, arena, out, count));
  cursor.pending_emit_count = 0;
  return true;
}

void OocFreeJoinSource::ReleaseParallelWorker(size_t worker_id) noexcept {
  if (!workers_ || worker_id >= worker_count_) return;
  PullCursor& cursor = workers_[worker_id];
  if (cursor.released.exchange(1, std::memory_order_acq_rel) != 0) {
    return;
  }
  FreeContainer(cursor.frames);
  FreeContainer(cursor.cur_ranges);
  FreeContainer(cursor.leaf_pos);
  FreeContainer(cursor.atom_out_ptrs);
  cursor.pending_emit_count = 0;
  if (use_fallback_ && fallback_parallel_ && worker_id < fallback_workers_ &&
      fallback_root_ != nullptr) {
    fallback_root_->ReleaseParallelWorker(worker_id);
  }
  if (active_workers_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    ReleaseShared();
  }
}

StatusOr<bool> OocFreeJoinSource::NextTile(PipelineContext* ctx,
                                           TileArena& arena, TileView* out,
                                           size_t max_rows) {
  if (!opened_.load(std::memory_order_acquire)) {
    RETURN_IF_FAIL(Open(ctx));
  }
  return NextTileParallel(ctx, 0, arena, out, max_rows);
}

StatusOr<bool> OocFreeJoinSource::NextTileParallel(PipelineContext* ctx,
                                                   size_t worker_id,
                                                   TileArena& arena,
                                                   TileView* out,
                                                   size_t max_rows) {
  out->Reset();
  if (!opened_.load(std::memory_order_acquire)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin source parallel pull is not open");
  }
  if (max_rows == 0 || empty_short_circuit_) return false;
  if (!workers_ || worker_id >= worker_count_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin pull worker_id out of range");
  }
  if (workers_[worker_id].released.load(std::memory_order_acquire) != 0) {
    return false;
  }
  if (failed_.load(std::memory_order_acquire)) {
    ReleaseParallelWorker(worker_id);
    return false;
  }
  if (use_fallback_) {
    if (fallback_parallel_ && worker_id >= fallback_workers_) {
      ReleaseParallelWorker(worker_id);
      return false;
    }
    TileView tmp;
    StatusOr<bool> got_or(false);
    if (fallback_parallel_) {
      if (!fallback_root_) {
        ReleaseParallelWorker(worker_id);
        return false;
      }
      got_or = fallback_root_->NextTileParallel(ctx, worker_id, arena, &tmp,
                                                max_rows);
    } else {
      std::lock_guard<std::mutex> lk(fallback_mu_);
      if (fallback_root_ && !fallback_serial_eof_) {
        got_or = fallback_root_->NextTile(ctx, arena, &tmp, max_rows);
        if (got_or.HasValue() && !got_or.Value()) {
          fallback_serial_eof_ = true;
        }
      }
    }
    if (!got_or.HasValue()) {
      if (got_or.GetStatus().GetCode() != StatusCode::kMemoryLimitExceeded) {
        failed_.store(true, std::memory_order_release);
        ReleaseParallelWorker(worker_id);
      }
      return got_or;
    }
    if (!got_or.Value()) {
      ReleaseParallelWorker(worker_id);
      return false;
    }
    tmp.ProjectSlotsInPlace(fallback_output_slots_);
    *out = std::move(tmp);
    state_->output_rows.fetch_add(out->Size(), std::memory_order_relaxed);
    return true;
  }
  StatusOr<bool> got_or =
      NextResidentTile(ctx, workers_[worker_id], arena, out, max_rows);
  if (!got_or.HasValue()) {
    if (got_or.GetStatus().GetCode() != StatusCode::kMemoryLimitExceeded) {
      failed_.store(true, std::memory_order_release);
      ReleaseParallelWorker(worker_id);
    }
    return got_or;
  }
  if (!got_or.Value()) {
    ReleaseParallelWorker(worker_id);
  }
  return got_or;
}

void OocFreeJoinSource::RenderTree(std::ostream& out, int indent,
                                   bool /*is_dump*/) const {
  const std::string pad(static_cast<size_t>(std::max(0, indent)), ' ');
  out << pad << label_;
  if (state_) {
    out << " (atoms=" << state_->spec.atoms.size()
        << ", levels=" << state_->spec.levels.size() << ", mode="
        << (state_->used_fallback.load(std::memory_order_relaxed)
                ? "spill_fallback"
                : "trie")
        << ", output_rows="
        << state_->output_rows.load(std::memory_order_relaxed) << ")";
  }
  out << "\n";
}

void OocFreeJoinSource::Explain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/false);
}

void OocFreeJoinSource::DumpExplain(std::ostream& out, int indent) const {
  RenderTree(out, indent, /*is_dump=*/true);
}

}  // namespace tinylamb
