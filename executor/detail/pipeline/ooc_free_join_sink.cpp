/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <algorithm>
#include <array>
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

#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/spillable_store.hpp"
#include "executor/detail/ooc/tuple_row_layout.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "expression/phys_type.hpp"
#include "expression/tile_view.hpp"
#include "type/numeric.hpp"

namespace tinylamb {

namespace {

constexpr uint32_t kFjNil = UINT32_MAX;
constexpr size_t kFjLinearThreshold = 8;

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
  if ((iter & 1023U) == 0 && ctx != nullptr) {
    return ctx->CheckCancelled();
  }
  return Status::kSuccess;
}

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
  std::mutex atom_mu;
  ooc::TupleRowLayout layout;
  std::optional<ooc::TupleDataCollection> tuples;
  size_t spilled_blocks{0};
  std::vector<const uint8_t*> ptrs;
  std::unique_ptr<SpillableStore> spill_store;
  std::vector<AtomTrieGroup> groups;
  std::vector<uint32_t> level_to_group;
  std::vector<AtomTrieTable> tables;
  uint32_t root_table{kFjNil};
  bool can_use_trie{true};
  bool spilled{false};
  bool finalized{false};
  uint64_t row_count{0};
  std::optional<QueryMemoryGrant::LocalBatchCache> cache;
  std::optional<QueryMemoryGrant::ActiveConsumerGuard> guard;

  void Release() noexcept {
    FreeContainer(tables);
    FreeContainer(ptrs);
    tuples.reset();
    spilled_blocks = 0;
    spill_store.reset();
    cache.reset();
    guard.reset();
  }
};

Status SpillAtomTuplesLocked(PipelineContext* ctx,
                             OocFreeJoinState::AtomData& atom) {
  if (atom.tuples.has_value() && !atom.tuples->Empty()) {
    TileArena spill_arena(nullptr, TileArenaBilling::kExternallyAccounted);
    const size_t block_count = atom.tuples->BlockCount();
    while (atom.spilled_blocks < block_count) {
      RETURN_IF_FAIL(PollFjCancel(ctx, atom.spilled_blocks));
      spill_arena.Reset();
      TileView bt;
      RETURN_IF_FAIL(atom.tuples->ScatterBlockToTile(
          atom.spilled_blocks, spill_arena, &bt, /*copy_strings=*/true));
      RETURN_IF_FAIL(atom.spill_store->AppendTile(bt));
      ++atom.spilled_blocks;
    }
  }
  atom.tuples.reset();
  atom.spilled_blocks = 0;
  atom.cache.reset();
  atom.guard.reset();
  return Status::kSuccess;
}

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

Status OocFreeJoinAtomSink::Init(PipelineContext* ctx, size_t worker_count) {
  if (ctx == nullptr || !state_ || atom_idx_ >= state_->atoms.size()) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(ctx->CheckCancelled());
  std::lock_guard<std::mutex> lk(state_->atoms[atom_idx_]->atom_mu);
  if (initialized_) return Status::kSuccess;
  const size_t wc = std::max<size_t>(1, worker_count);
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    worker_keep_sel_.assign(wc, {});
    return Status::kSuccess;
  }));
  auto& atom = *state_->atoms[atom_idx_];
  const auto& aspec = state_->spec.atoms[atom_idx_];
  atom.cache.emplace(&ctx->grant);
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
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(ctx->CheckCancelled());
  if (input.Empty()) return Status::kSuccess;
  const auto& aspec = state_->spec.atoms[atom_idx_];
  if (input.ColumnCount() != aspec.schema.ColumnCount()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin input tile width mismatch");
  }
  const uint32_t n = input.Size();
  bool any_null = false;
  const bool has_sel = input.HasSelection();
  const std::span<const uint32_t> in_sel = input.Selection();
  std::vector<uint32_t> local_keep_sel;
  std::vector<uint32_t>& keep_sel = worker_id < worker_keep_sel_.size()
                                        ? worker_keep_sel_[worker_id]
                                        : local_keep_sel;
  RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
    keep_sel.clear();
    keep_sel.reserve(n);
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
        keep_sel.push_back(r);
      }
    }
    return Status::kSuccess;
  }));
  if (keep_sel.empty()) return Status::kSuccess;

  TileView filtered = input;
  TileArena tmp_arena(nullptr, TileArenaBilling::kExternallyAccounted);
  if (any_null) {
    RETURN_IF_FAIL(TileView::GatherInto(input, keep_sel, tmp_arena, &filtered,
                                        {}, /*copy_strings=*/false,
                                        /*preserve_dict=*/true));
  }
  std::lock_guard<std::mutex> lk(state_->atoms[atom_idx_]->atom_mu);
  auto& atom = *state_->atoms[atom_idx_];
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  const bool spill_req = ctx->grant.SpillRequested();
  if (atom.can_use_trie && !atom.spilled && !spill_req &&
      !state_->force_fallback.load(std::memory_order_acquire) && !force_spill &&
      CanUseTrieForTile(atom.layout, aspec.schema, aspec.key_slots, filtered)) {
    const size_t need = atom.tuples->AppendAllocationBytes(filtered);
    if (atom.cache.has_value() && atom.cache->Reserve(need)) {
      bool appended = false;
      const Status ast = RunAllocSafe([&]() -> Status {
        appended = atom.tuples->AppendTile(filtered);
        return Status::kSuccess;
      });
      if (!ast.ok()) {
        atom.cache->Release(need);
        return ast;
      }
      if (appended) {
        atom.row_count += filtered.Size();
        return Status::kSuccess;
      }
      atom.cache->Release(need);
    }
  }

  // Spill / fallback path.
  atom.spilled = true;
  state_->force_fallback.store(true, std::memory_order_release);
  if (!atom.spill_store) {
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      SpillableStore::Options opts;
      opts.spill_store = &ctx->spill_store;
      opts.memory_budget_bytes = ctx->OperatorBudgetBytes();
      opts.grant = &ctx->grant;
      opts.force_spill = force_spill;
      atom.spill_store = std::make_unique<SpillableStore>(opts);
      return Status::kSuccess;
    }));
  }
  RETURN_IF_FAIL(SpillAtomTuplesLocked(ctx, atom));
  if (spill_req) {
    RETURN_IF_FAIL(atom.spill_store->ForceSpill());
  }
  RETURN_IF_FAIL(atom.spill_store->AppendTile(filtered));
  atom.row_count += filtered.Size();
  return Status::kSuccess;
}

Status OocFreeJoinAtomSink::OnSpillRequested(PipelineContext* ctx) {
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kSuccess;
  }
  std::lock_guard<std::mutex> lk(state_->atoms[atom_idx_]->atom_mu);
  auto& atom = *state_->atoms[atom_idx_];
  if (atom.finalized) {
    return Status::kSuccess;
  }
  atom.spilled = true;
  state_->force_fallback.store(true, std::memory_order_release);
  const bool force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
  if (!atom.spill_store) {
    RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
      SpillableStore::Options opts;
      opts.spill_store = &ctx->spill_store;
      opts.memory_budget_bytes = ctx->OperatorBudgetBytes();
      opts.grant = &ctx->grant;
      opts.force_spill = force_spill;
      atom.spill_store = std::make_unique<SpillableStore>(opts);
      return Status::kSuccess;
    }));
  }
  RETURN_IF_FAIL(SpillAtomTuplesLocked(ctx, atom));
  return atom.spill_store->ForceSpill();
}

Status OocFreeJoinAtomSink::OnSpillRequested(PipelineContext* ctx,
                                             size_t /*worker_id*/) {
  return OnSpillRequested(ctx);
}

StatusOr<std::shared_ptr<PipelineSource>> OocFreeJoinAtomSink::Finalize(
    PipelineContext* ctx) {
  if (ctx == nullptr || !state_ || !initialized_) {
    return Status::kInvalidArgument;
  }
  RETURN_IF_FAIL(ctx->CheckCancelled());
  std::lock_guard<std::mutex> lk(state_->atoms[atom_idx_]->atom_mu);
  auto& atom = *state_->atoms[atom_idx_];
  if (atom.spill_store != nullptr) {
    RETURN_IF_FAIL(SpillAtomTuplesLocked(ctx, atom));
    RETURN_IF_FAIL(atom.spill_store->Seal());
  }
  atom.row_count = (atom.spill_store ? atom.spill_store->RowCount() : 0) +
                   (atom.tuples ? atom.tuples->RowCount() : 0);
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
  fallback_root_.reset();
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
          !atom.tuples.has_value() || !atom.cache.has_value()) {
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
      if (!atom.cache->Reserve(est_bytes)) {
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
            atom.cache->Release(est_bytes);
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
        atom.cache->Release(est_bytes);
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
      if (!atom.cache->Reserve(ptr_bytes)) return Status::kSuccess;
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
    workers_.assign(wc, {});
    for (auto& cursor : workers_) {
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
    // Drop resident tries and convert any still-resident TupleDataCollections
    // into grant-tracked SpillableStores, releasing atom guards so the fallback
    // OocHashBuildSink chain never double-counts ActiveConsumerGuard.
    for (size_t a = 0; a < num_atoms; ++a) {
      auto& atom = *state_->atoms[a];
      FreeContainer(atom.tables);
      FreeContainer(atom.ptrs);
      if (!atom.spill_store) {
        RETURN_IF_FAIL(RunAllocSafe([&]() -> Status {
          SpillableStore::Options opts;
          opts.spill_store = &ctx->spill_store;
          opts.memory_budget_bytes = ctx->OperatorBudgetBytes();
          opts.grant = &ctx->grant;
          opts.force_spill = ProcessMemoryBudget::Global().AlwaysSpillEnabled();
          atom.spill_store = std::make_unique<SpillableStore>(opts);
          return Status::kSuccess;
        }));
        if (atom.tuples.has_value() && !atom.tuples->Empty()) {
          TileArena wire_arena(nullptr, TileArenaBilling::kExternallyAccounted);
          for (size_t b = 0; b < atom.tuples->BlockCount(); ++b) {
            RETURN_IF_FAIL(PollFjCancel(ctx, b));
            wire_arena.Reset();
            TileView bt;
            RETURN_IF_FAIL(atom.tuples->ScatterBlockToTile(
                b, wire_arena, &bt, /*copy_strings=*/true));
            RETURN_IF_FAIL(atom.spill_store->AppendTile(bt));
          }
        }
        RETURN_IF_FAIL(atom.spill_store->Seal());
      }
      atom.tuples.reset();
      atom.cache.reset();
      atom.guard.reset();
      RETURN_IF_FAIL(atom.spill_store->ResetCursor());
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
        std::make_shared<SpillableStoreSource>(
            std::move(state_->atoms[start_atom]->spill_store),
            "FreeJoinFallbackAtom" + std::to_string(start_atom));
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
      RETURN_IF_FAIL(build_sink->Init(ctx, 1));
      auto right_src = std::make_shared<SpillableStoreSource>(
          std::move(state_->atoms[next_atom]->spill_store),
          "FreeJoinFallbackAtom" + std::to_string(next_atom));
      std::shared_ptr<PipelineSource> build_src =
          build_left ? cur_src : right_src;
      std::shared_ptr<PipelineSource> probe_src =
          build_left ? right_src : cur_src;
      RETURN_IF_FAIL(build_src->Open(ctx));
      TileArena wire_arena(nullptr, TileArenaBilling::kExternallyAccounted);
      TileView tile;
      while (true) {
        RETURN_IF_FAIL(PollFjCancel(ctx, 0));
        wire_arena.Reset();
        ASSIGN_OR_RETURN(
            bool, got,
            build_src->NextTile(ctx, wire_arena, &tile, kDefaultVectorSize));
        if (!got) break;
        RETURN_IF_FAIL(build_sink->ConsumeTile(ctx, 0, tile));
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
    fallback_parallel_ = worker_count > 1 && cur_src->SupportsParallelPull();
    fallback_root_ = std::move(cur_src);
    if (fallback_parallel_) {
      return fallback_root_->OpenParallel(ctx, worker_count);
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
  if (open_failed_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin source already failed to open");
  }
  if (opened_) return Status::kSuccess;
  if (ctx == nullptr || !state_) return Status::kInvalidArgument;
  std::lock_guard<std::mutex> lk(state_->mu);
  if (opened_) return Status::kSuccess;
  if (state_->released.load(std::memory_order_acquire)) {
    open_failed_ = true;
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin state already released");
  }
  auto fail_open = [&](const Status& st) -> Status {
    open_failed_ = true;
    state_->ReleaseAll();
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
      opened_ = true;
      return Status::kSuccess;
    }
  }
  const size_t wc = std::max<size_t>(1, worker_count);
  if (!state_->force_fallback.load(std::memory_order_acquire) &&
      !ProcessMemoryBudget::Global().AlwaysSpillEnabled()) {
    bool ok = false;
    const Status bst = BuildResidentTries(ctx, wc, &ok);
    if (!bst.ok()) return fail_open(bst);
    if (ok) {
      active_workers_.store(wc, std::memory_order_release);
      opened_ = true;
      return Status::kSuccess;
    }
  }
  const Status fst = OpenFallbackChain(ctx, wc);
  if (!fst.ok()) return fail_open(fst);
  const Status wst = RunAllocSafe([&]() -> Status {
    workers_.assign(wc, {});
    return Status::kSuccess;
  });
  if (!wst.ok()) return fail_open(wst);
  active_workers_.store(wc, std::memory_order_release);
  opened_ = true;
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
          cursor.atom_out_ptrs[a], arena, &gathered[a], atom_proj_slots_[a],
          /*copy_strings=*/true));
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
  RETURN_IF_FAIL(EmitBufferedBatch(cursor, arena, out, count));
  return true;
}

StatusOr<bool> OocFreeJoinSource::NextTile(PipelineContext* ctx,
                                           TileArena& arena, TileView* out,
                                           size_t max_rows) {
  return NextTileParallel(ctx, 0, arena, out, max_rows);
}

StatusOr<bool> OocFreeJoinSource::NextTileParallel(PipelineContext* ctx,
                                                   size_t worker_id,
                                                   TileArena& arena,
                                                   TileView* out,
                                                   size_t max_rows) {
  if (!opened_) RETURN_IF_FAIL(Open(ctx));
  if (max_rows == 0 || empty_short_circuit_) return false;
  if (worker_id >= workers_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "FreeJoin pull worker_id out of range");
  }
  if (workers_[worker_id].eof_reported) {
    return false;
  }
  auto mark_worker_eof = [&](size_t wid) noexcept {
    if (wid >= workers_.size() || workers_[wid].eof_reported) {
      return;
    }
    workers_[wid].eof_reported = true;
    if (active_workers_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
      {
        std::lock_guard<std::mutex> lk(fallback_mu_);
        fallback_root_.reset();
      }
      if (state_) {
        state_->ReleaseAll();
      }
    }
  };
  if (use_fallback_) {
    if (!fallback_root_) return false;
    TileView tmp;
    StatusOr<bool> got_or(false);
    if (fallback_parallel_) {
      got_or = fallback_root_->NextTileParallel(ctx, worker_id, arena, &tmp,
                                                max_rows);
    } else {
      std::lock_guard<std::mutex> lk(fallback_mu_);
      if (!fallback_root_) return false;
      got_or = fallback_root_->NextTile(ctx, arena, &tmp, max_rows);
    }
    ASSIGN_OR_RETURN(bool, got, std::move(got_or));
    if (!got) {
      mark_worker_eof(worker_id);
      return false;
    }
    tmp.ProjectSlotsInPlace(fallback_output_slots_);
    out->Reset();
    *out = std::move(tmp);
    state_->output_rows.fetch_add(out->Size(), std::memory_order_relaxed);
    return true;
  }
  ASSIGN_OR_RETURN(
      bool, got,
      NextResidentTile(ctx, workers_[worker_id], arena, out, max_rows));
  if (!got) {
    mark_worker_eof(worker_id);
  }
  return got;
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
