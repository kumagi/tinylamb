/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/tuple_row_layout.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <cmath>
#include <cstring>
#include <functional>
#include <mutex>
#include <numeric>
#include <type_traits>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/memory_budget.hpp"
#include "common/parallel_work.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "page/row_position.hpp"
#include "type/numeric.hpp"

namespace tinylamb::ooc {

namespace {

inline size_t AlignUp8(size_t n) noexcept { return (n + 7U) & ~size_t{7}; }

struct TupleHookState {
  std::mutex mu;
  std::function<void()> before_retain_arenas_reserve;
  std::function<void()> before_append_tile;
};

TupleHookState& GetTupleHookState() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory): immortal singleton.
  static auto* state = new TupleHookState();
  return *state;
}

std::atomic<bool> g_has_before_retain_arenas_hook{false};
std::atomic<bool> g_has_before_append_tile_hook{false};

void InvokeTupleHook(const std::atomic<bool>& flag,
                     std::function<void()> TupleHookState::* member) {
  if (!flag.load(std::memory_order_acquire)) {
    return;
  }
  std::function<void()> hook;
  {
    auto& state = GetTupleHookState();
    std::scoped_lock lk(state.mu);
    hook = state.*member;
  }
  if (hook) {
    hook();
  }
}

// These slots are process-local. Spill still goes through the chunk codec.
static_assert(std::is_trivially_copyable_v<Numeric128>);
static_assert(sizeof(TimestampValue) == 16 &&
              std::is_trivially_copyable_v<TimestampValue>);
static_assert(sizeof(IntervalValue) == 24 &&
              std::is_trivially_copyable_v<IntervalValue>);
Numeric128 ReadNumeric(const uint8_t* slot) noexcept {
  Numeric128 n;
  std::memcpy(&n, slot, sizeof(n));
  return n;
}

TimestampValue ReadTimestamp(const uint8_t* slot) noexcept {
  TimestampValue ts;
  std::memcpy(&ts, slot, sizeof(ts));
  ts.reserved = 0;
  return ts;
}

IntervalValue ReadInterval(const uint8_t* slot) noexcept {
  IntervalValue iv;
  std::memcpy(&iv, slot, sizeof(iv));
  return iv;
}

uint64_t HashTimestamp(TimestampValue ts) noexcept {
  return HashCombine64(
      HashInt64(ts.seconds),
      HashUint64(static_cast<uint64_t>(static_cast<uint32_t>(ts.nanos))));
}

uint64_t HashInterval(const IntervalValue& iv) noexcept {
  uint64_t h = HashUint64(static_cast<uint64_t>(iv.months));
  h = HashCombine64(h, HashUint64(static_cast<uint64_t>(iv.days)));
  return HashCombine64(h, HashUint64(static_cast<uint64_t>(iv.nanos)));
}

Numeric128 ReadNumericSlot(const uint8_t* slot, DecimalLayout layout,
                           uint8_t scale) noexcept {
  if (layout == DecimalLayout::kDec64) {
    int64_t v = 0;
    std::memcpy(&v, slot, sizeof(v));
    return Decimal64ToNumeric(v, scale);
  }
  if (layout == DecimalLayout::kDec128) {
    Decimal128Bits b;
    std::memcpy(&b, slot, sizeof(b));
    return b.ToNumeric(scale);
  }
  return ReadNumeric(slot);
}

}  // namespace

bool TupleRowLayout::CanRepresent(const Schema& schema) noexcept {
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    if (!IsSupportedType(col.Type()) || col.GetCollation() != 0) {
      return false;
    }
  }
  return true;
}

bool TupleRowLayout::CanRepresent(const DataChunk& chunk) noexcept {
  for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
    const ColumnVector& cv = chunk.ColumnAt(c);
    if (cv.IsHeterogeneous() || !IsSupportedType(cv.Type()) ||
        cv.HasMixedCollation() || cv.ColumnCollation() != Collation::kNone) {
      return false;
    }
  }
  return true;
}

bool TupleRowLayout::CanRepresent(const TileView& tile) noexcept {
  for (const TileColumnView& col : tile.Columns()) {
    if (col.is_heterogeneous || col.has_mixed_collation || col.is_json ||
        col.collation != Collation::kNone ||
        col.encoding == TileEncoding::kRowRef ||
        !IsSupportedType(col.logical_type)) {
      return false;
    }
    const PhysTypeKind pk = col.phys_type.kind;
    if (pk == PhysTypeKind::kRowRef || pk == PhysTypeKind::kToken ||
        pk == PhysTypeKind::kDictCode) {
      return false;
    }
    if (col.logical_type == ValueType::kNull ||
        (col.encoding == TileEncoding::kConst && col.const_is_null)) {
      continue;
    }
    switch (col.logical_type) {
      case ValueType::kInt64:
        if (!tile_detail::IsIntLikePhysKind(pk)) return false;
        break;
      case ValueType::kDate:
      case ValueType::kTime:
        if (pk != PhysTypeKind::kI8 && pk != PhysTypeKind::kI16 &&
            pk != PhysTypeKind::kI32 && pk != PhysTypeKind::kI64) {
          return false;
        }
        break;
      case ValueType::kDouble:
        if (pk != PhysTypeKind::kF64) return false;
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        if (pk != PhysTypeKind::kTs128) return false;
        break;
      case ValueType::kInterval:
        if (pk != PhysTypeKind::kInterval24) return false;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        if (pk != PhysTypeKind::kSlice16) return false;
        break;
      case ValueType::kNumeric:
        if (pk == PhysTypeKind::kDec64 || pk == PhysTypeKind::kDec128) {
          if (col.phys_type.scale > Numeric128::kMaxNumericScale) return false;
        } else if (pk != PhysTypeKind::kBoxedValue) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  return true;
}

bool TupleRowLayout::Initialize(const Schema& schema) {
  return Initialize(schema, false);
}

bool TupleRowLayout::Initialize(const Schema& schema, bool keep_positions) {
  std::vector<ValueType> types;
  std::vector<uint8_t> uns;
  std::vector<DecimalLayout> dec_layouts;
  std::vector<uint8_t> dec_scales;
  types.reserve(schema.ColumnCount());
  uns.reserve(schema.ColumnCount());
  dec_layouts.reserve(schema.ColumnCount());
  dec_scales.reserve(schema.ColumnCount());
  for (size_t i = 0; i < schema.ColumnCount(); ++i) {
    const Column& col = schema.GetColumn(i);
    if (col.GetCollation() != 0) {
      return false;
    }
    types.push_back(col.Type());
    uns.push_back(col.IsUnsigned() ? 1 : 0);
    uint8_t scale = kUnspecifiedDecimalScale;
    const DecimalLayout dl = DeclaredDecimalLayout(col, &scale);
    dec_layouts.push_back(dl);
    dec_scales.push_back(scale);
  }
  if (!Initialize(types, uns, dec_layouts, dec_scales)) return false;
  keep_positions_ = keep_positions;
  if (keep_positions_) row_width_ += AlignUp8(sizeof(RowPosition));
  return true;
}

bool TupleRowLayout::Initialize(std::span<const ValueType> types,
                                std::span<const uint8_t> is_unsigned,
                                std::span<const DecimalLayout> decimal_layouts,
                                std::span<const uint8_t> decimal_scales) {
  types_.assign(types.begin(), types.end());
  is_unsigned_.assign(types.size(), 0);
  for (size_t i = 0; i < std::min(types.size(), is_unsigned.size()); ++i) {
    is_unsigned_[i] = is_unsigned[i];
  }
  decimal_layouts_.assign(types.size(), DecimalLayout::kNone);
  decimal_scales_.assign(types.size(), kUnspecifiedDecimalScale);
  for (size_t i = 0; i < std::min(types.size(), decimal_layouts.size()); ++i) {
    if (types[i] != ValueType::kNumeric ||
        decimal_layouts[i] == DecimalLayout::kNone) {
      continue;
    }
    const DecimalLayout dl = decimal_layouts[i];
    const uint8_t scale = i < decimal_scales.size() ? decimal_scales[i]
                                                    : kUnspecifiedDecimalScale;
    if ((dl != DecimalLayout::kDec64 && dl != DecimalLayout::kDec128) ||
        scale > Numeric128::kMaxNumericScale) {
      return false;
    }
    decimal_layouts_[i] = dl;
    decimal_scales_[i] = scale;
  }
  offsets_.assign(types.size(), 0);
  has_varlen_ = false;
  keep_positions_ = false;
  validity_bytes_ = AlignUp8((types.size() + 7U) / 8U);
  size_t off = validity_bytes_;
  for (size_t i = 0; i < types.size(); ++i) {
    if (!IsSupportedType(types[i])) {
      return false;
    }
    offsets_[i] = off;
    switch (types[i]) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
      case ValueType::kDouble:
        off += 8;
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        off += sizeof(TimestampValue);
        break;
      case ValueType::kInterval:
        off += sizeof(IntervalValue);
        break;
      case ValueType::kNumeric:
        if (decimal_layouts_[i] == DecimalLayout::kDec64) {
          off += sizeof(int64_t);
        } else if (decimal_layouts_[i] == DecimalLayout::kDec128) {
          // 8-byte aligned slot; always read/written via std::memcpy.
          off += sizeof(Decimal128Bits);
        } else {
          off += AlignUp8(sizeof(Numeric128));
        }
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        off += sizeof(StringSlice);
        has_varlen_ = true;
        break;
      case ValueType::kNull:
        break;
      default:
        return false;
    }
  }
  row_width_ = std::max<size_t>(8, AlignUp8(off));
  return true;
}

void TupleDataCollection::SetBeforeRetainArenasReserveHookForTest(
    std::function<void()> hook) {
  std::function<void()> old;
  {
    auto& state = GetTupleHookState();
    std::scoped_lock lk(state.mu);
    old = std::move(state.before_retain_arenas_reserve);
    state.before_retain_arenas_reserve = std::move(hook);
    g_has_before_retain_arenas_hook.store(
        static_cast<bool>(state.before_retain_arenas_reserve),
        std::memory_order_release);
  }
}

void TupleDataCollection::SetBeforeAppendTileHookForTest(
    std::function<void()> hook) {
  std::function<void()> old;
  {
    auto& state = GetTupleHookState();
    std::scoped_lock lk(state.mu);
    old = std::move(state.before_append_tile);
    state.before_append_tile = std::move(hook);
    g_has_before_append_tile_hook.store(
        static_cast<bool>(state.before_append_tile), std::memory_order_release);
  }
}

TupleDataCollection::TupleDataCollection(TupleRowLayout layout) {
  Reset(std::move(layout));
}

void TupleDataCollection::Reset(TupleRowLayout layout) {
  Clear();
  layout_ = std::move(layout);
  const size_t w = std::max<size_t>(8, layout_.RowWidth());
  rows_per_block_ = std::max<size_t>(1, kBlockBytes / w);
}

void TupleDataCollection::Clear() {
  blocks_.clear();
  block_row_counts_.clear();
  total_rows_ = 0;
  memory_bytes_ = 0;
  arena_.reset();
  retained_arenas_.clear();
}

void TupleDataCollection::RetainArena(
    const std::shared_ptr<const StringArena>& arena) {
  if (!arena || arena.get() == arena_.get()) {
    return;
  }
  for (const auto& existing : retained_arenas_) {
    if (existing.get() == arena.get()) {
      return;
    }
  }
  retained_arenas_.push_back(arena);
}

uint8_t* TupleDataCollection::AllocateRows(size_t count, size_t* out_block_idx,
                                           size_t* out_start_in_block) {
  const size_t w = layout_.RowWidth();
  if (!blocks_.empty()) {
    const size_t bi = blocks_.size() - 1;
    const size_t used = block_row_counts_[bi];
    if (used + count <= rows_per_block_) {
      *out_block_idx = bi;
      *out_start_in_block = used;
      block_row_counts_[bi] = used + count;
      total_rows_ += count;
      uint8_t* ptr = blocks_[bi].data() + used * w;
      std::memset(ptr, 0, count * w);
      return ptr;
    }
  }
  const size_t cap_rows = std::max(rows_per_block_, count);
  const size_t bytes = cap_rows * w;
  blocks_.emplace_back(bytes, uint8_t{0});
  block_row_counts_.push_back(count);
  memory_bytes_ += bytes;
  total_rows_ += count;
  *out_block_idx = blocks_.size() - 1;
  *out_start_in_block = 0;
  return blocks_.back().data();
}

size_t TupleDataCollection::AppendAllocationBytes(
    const DataChunk& chunk) const {
  size_t bytes = 0;
  size_t free_rows =
      blocks_.empty() ? 0 : rows_per_block_ - block_row_counts_.back();
  auto cursor = arena_ ? arena_->Cursor() : StringArena::AppendCursor{};
  for (size_t done = 0; done < chunk.Size();) {
    const size_t take = std::min(chunk.Size() - done, rows_per_block_);
    if (take > free_rows) {
      bytes += rows_per_block_ * layout_.RowWidth();
      free_rows = rows_per_block_;
    }
    free_rows -= take;
    for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
      const auto& col = chunk.ColumnAt(c);
      if (col.IsHeterogeneous() || (col.Type() != ValueType::kVarChar &&
                                    col.Type() != ValueType::kBytes))
        continue;
      const auto view = col.ToUnifiedFormat(&chunk);
      for (size_t i = done; i < done + take; ++i) {
        if (view.IsNull(i)) continue;
        const size_t n = view.StringViewAt(i).size();
        if (n > StringSlice::kInlineLimit) bytes += cursor.Consume(n);
      }
    }
    done += take;
  }
  return bytes;
}

bool TupleDataCollection::AppendChunk(const DataChunk& chunk) {
  const size_t n = chunk.Size();
  if (n == 0) {
    return true;
  }
  if (chunk.ColumnCount() != layout_.ColumnCount() ||
      !TupleRowLayout::CanRepresent(chunk)) {
    return false;
  }
  for (size_t c = 0; c < layout_.ColumnCount(); ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.Type() != ValueType::kNull &&
        (col.Type() != layout_.TypeAt(c) ||
         (col.Type() == ValueType::kInt64 &&
          col.IsUnsigned() != layout_.IsUnsignedAt(c)))) {
      return false;
    }
    // Validate uniform-scale packed decimal columns before AllocateRows so a
    // mismatch returns false atomically without mutating the collection.
    if (col.Type() == ValueType::kNumeric) {
      const DecimalLayout want = layout_.DecimalLayoutAt(c);
      if (want != DecimalLayout::kNone) {
        const uint8_t want_scale = layout_.DecimalScaleAt(c);
        const DecimalLayout have = col.GetDecimalLayout();
        const bool fast_ok = col.DecimalScale() == want_scale &&
                             (have == want || (want == DecimalLayout::kDec128 &&
                                               have == DecimalLayout::kDec64));
        if (!fast_ok) {
          const UnifiedVectorFormat uvf = col.ToUnifiedFormat(&chunk);
          for (size_t i = 0; i < n; ++i) {
            if (uvf.IsNull(i)) continue;
            const Numeric128 v = uvf.NumericAt(i);
            if (v.Scale() != want_scale ||
                (want == DecimalLayout::kDec64 && !FitsDecimal64(v))) {
              return false;
            }
          }
        }
      }
    }
  }
  const size_t w = layout_.RowWidth();
  const size_t ncols = layout_.ColumnCount();

  size_t done = 0;
  while (done < n) {
    const size_t take = std::min(n - done, rows_per_block_);
    size_t bi = 0, start = 0;
    uint8_t* base = AllocateRows(take, &bi, &start);
    if (layout_.KeepsPositions()) {
      static_assert(std::is_trivially_copyable_v<RowPosition>);
      for (size_t i = 0; i < take; ++i) {
        const auto& pos = chunk.PositionAt(done + i);
        std::memcpy(base + (i + 1) * w - sizeof(pos), &pos, sizeof(pos));
      }
    }

    for (size_t c = 0; c < ncols; ++c) {
      const ColumnVector& col = chunk.ColumnAt(c);
      const ValueType expected = layout_.TypeAt(c);
      const size_t off = layout_.OffsetAt(c);
      if (col.Type() == ValueType::kNull || expected == ValueType::kNull) {
        for (size_t i = 0; i < take; ++i) {
          TupleRowLayout::SetNullBit(base + i * w, c);
        }
        continue;
      }
      if (col.Type() != expected) {
        return false;
      }
      const UnifiedVectorFormat uvf = col.ToUnifiedFormat(&chunk);
      const bool has_nulls = uvf.format == VectorFormat::kConstant
                                 ? uvf.const_is_null
                                 : (uvf.null_bitmap != nullptr);
      switch (expected) {
        case ValueType::kNumeric: {
          const DecimalLayout want = layout_.DecimalLayoutAt(c);
          const uint8_t want_scale = layout_.DecimalScaleAt(c);
          if (want == DecimalLayout::kDec64) {
            const bool direct = uvf.decimal_layout == DecimalLayout::kDec64 &&
                                uvf.decimal_scale == want_scale;
            for (size_t i = 0; i < take; ++i) {
              const size_t lr = done + i;
              uint8_t* row = base + i * w;
              if (has_nulls && uvf.IsNull(lr)) {
                TupleRowLayout::SetNullBit(row, c);
              } else if (direct) {
                const int64_t v = uvf.IntAt(lr);
                std::memcpy(row + off, &v, sizeof(v));
              } else {
                int64_t v = 0;
                const bool ok = FitsDecimal64(uvf.NumericAt(lr), &v);
                assert(ok);
                (void)ok;
                std::memcpy(row + off, &v, sizeof(v));
              }
            }
          } else if (want == DecimalLayout::kDec128) {
            const bool direct128 =
                uvf.decimal_layout == DecimalLayout::kDec128 &&
                uvf.decimal_scale == want_scale;
            const bool direct64 = uvf.decimal_layout == DecimalLayout::kDec64 &&
                                  uvf.decimal_scale == want_scale;
            for (size_t i = 0; i < take; ++i) {
              const size_t lr = done + i;
              uint8_t* row = base + i * w;
              if (has_nulls && uvf.IsNull(lr)) {
                TupleRowLayout::SetNullBit(row, c);
              } else if (direct128) {
                const Decimal128Bits b = uvf.decimals128[uvf.RowIndex(lr)];
                std::memcpy(row + off, &b, sizeof(b));
              } else if (direct64) {
                const Decimal128Bits b =
                    Decimal128Bits::FromInt64(uvf.IntAt(lr));
                std::memcpy(row + off, &b, sizeof(b));
              } else {
                const Decimal128Bits b =
                    Decimal128Bits::FromNumeric(uvf.NumericAt(lr));
                std::memcpy(row + off, &b, sizeof(b));
              }
            }
          } else {
            for (size_t i = 0; i < take; ++i) {
              const size_t lr = done + i;
              uint8_t* row = base + i * w;
              if (has_nulls && uvf.IsNull(lr)) {
                TupleRowLayout::SetNullBit(row, c);
              } else {
                const Numeric128 v = uvf.NumericAt(lr);
                std::memcpy(row + off, &v, sizeof(v));
              }
            }
          }
          break;
        }
        case ValueType::kInt64:
        case ValueType::kDate:
        case ValueType::kTime: {
          for (size_t i = 0; i < take; ++i) {
            const size_t lr = done + i;
            uint8_t* row = base + i * w;
            if (has_nulls && uvf.IsNull(lr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const int64_t v = uvf.IntAt(lr);
              std::memcpy(row + off, &v, sizeof(int64_t));
            }
          }
          break;
        }
        case ValueType::kTimestamp:
        case ValueType::kDatetime: {
          for (size_t i = 0; i < take; ++i) {
            const size_t lr = done + i;
            uint8_t* row = base + i * w;
            if (has_nulls && uvf.IsNull(lr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              TimestampValue v = uvf.TimestampAt(lr);
              v.reserved = 0;
              std::memcpy(row + off, &v, sizeof(TimestampValue));
            }
          }
          break;
        }
        case ValueType::kInterval: {
          const auto& nested = col.NestedData();
          for (size_t i = 0; i < take; ++i) {
            const size_t lr = done + i;
            uint8_t* row = base + i * w;
            if (has_nulls && uvf.IsNull(lr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const IntervalValue& iv = nested[uvf.RowIndex(lr)].AsInterval();
              std::memcpy(row + off, &iv, sizeof(IntervalValue));
            }
          }
          break;
        }
        case ValueType::kDouble: {
          for (size_t i = 0; i < take; ++i) {
            const size_t lr = done + i;
            uint8_t* row = base + i * w;
            if (has_nulls && uvf.IsNull(lr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const double v = uvf.DoubleAt(lr);
              std::memcpy(row + off, &v, sizeof(double));
            }
          }
          break;
        }
        case ValueType::kVarChar:
        case ValueType::kBytes: {
          for (size_t i = 0; i < take; ++i) {
            const size_t lr = done + i;
            uint8_t* row = base + i * w;
            if (has_nulls && uvf.IsNull(lr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const std::string_view sv = uvf.StringViewAt(lr);
              StringSlice sl;
              if (sv.size() <= StringSlice::kInlineLimit) {
                sl = StringSlice::MakeInline(sv);
              } else {
                if (!arena_) {
                  arena_ = std::make_shared<StringArena>();
                }
                memory_bytes_ += arena_->Cursor().Consume(sv.size());
                const char* ptr = arena_->Store(sv);
                sl = StringSlice::MakePointer(ptr,
                                              static_cast<uint32_t>(sv.size()));
              }
              std::memcpy(row + off, &sl, sizeof(StringSlice));
            }
          }
          break;
        }
        default:
          return false;
      }
    }
    done += take;
  }
  return true;
}

size_t TupleDataCollection::AppendAllocationBytes(const TileView& tile) const {
  size_t bytes = 0;
  size_t free_rows =
      blocks_.empty() ? 0 : rows_per_block_ - block_row_counts_.back();
  auto cursor = arena_ ? arena_->Cursor() : StringArena::AppendCursor{};
  const size_t total = tile.Size();
  for (size_t done = 0; done < total;) {
    const size_t take = std::min(total - done, rows_per_block_);
    if (take > free_rows) {
      bytes += rows_per_block_ * layout_.RowWidth();
      free_rows = rows_per_block_;
    }
    free_rows -= take;
    for (const TileColumnView& col : tile.Columns()) {
      if (col.is_heterogeneous || col.is_json ||
          col.encoding == TileEncoding::kRowRef ||
          col.phys_type.kind != PhysTypeKind::kSlice16 ||
          (col.logical_type != ValueType::kVarChar &&
           col.logical_type != ValueType::kBytes)) {
        continue;
      }
      if (col.encoding == TileEncoding::kConst && col.const_is_null) continue;
      for (size_t i = done; i < done + take; ++i) {
        const uint32_t pr = tile.MapRow(static_cast<uint32_t>(i));
        if (pr == kNullRowIndex || col.IsNullPhysical(pr)) continue;
        const size_t len = tile_detail::ReadSlicePhysical(col, pr).length;
        if (len > StringSlice::kInlineLimit) bytes += cursor.Consume(len);
      }
    }
    done += take;
  }
  return bytes;
}

bool TupleDataCollection::AppendTile(const TileView& tile) {
  const size_t n = tile.Size();
  if (n == 0) {
    return true;
  }
  if (tile.ColumnCount() != layout_.ColumnCount() ||
      !TupleRowLayout::CanRepresent(tile)) {
    return false;
  }
  for (size_t c = 0; c < layout_.ColumnCount(); ++c) {
    const TileColumnView& col = tile.Col(c);
    const bool all_null_col =
        col.logical_type == ValueType::kNull ||
        col.phys_type.kind == PhysTypeKind::kNull ||
        (col.encoding == TileEncoding::kConst && col.const_is_null);
    if (col.logical_type != ValueType::kNull &&
        (col.logical_type != layout_.TypeAt(c) ||
         (col.logical_type == ValueType::kInt64 &&
          col.IsUnsigned() != layout_.IsUnsignedAt(c)))) {
      return false;
    }
    if (col.logical_type == ValueType::kNumeric && !all_null_col) {
      const bool boxed = col.phys_type.kind == PhysTypeKind::kBoxedValue;
      const DecimalLayout want = layout_.DecimalLayoutAt(c);
      const uint8_t want_scale = layout_.DecimalScaleAt(c);
      const DecimalLayout have = col.GetDecimalLayout();
      const bool fast_ok =
          !boxed && (want == DecimalLayout::kNone ||
                     (col.Scale() == want_scale &&
                      (have == want || (want == DecimalLayout::kDec128 &&
                                        have == DecimalLayout::kDec64))));
      if (!fast_ok) {
        for (size_t i = 0; i < n; ++i) {
          const uint32_t pr = tile.MapRow(static_cast<uint32_t>(i));
          if (pr == kNullRowIndex || col.IsNullPhysical(pr)) continue;
          if (boxed && tile_detail::ReadBoxedPhysical(col, pr).type !=
                           ValueType::kNumeric) {
            return false;
          }
          if (want != DecimalLayout::kNone) {
            const Numeric128 v = tile_detail::ReadNumericPhysical(col, pr);
            if (v.Scale() != want_scale ||
                (want == DecimalLayout::kDec64 && !FitsDecimal64(v)) ||
                (want == DecimalLayout::kDec128 &&
                 !IsValidDecimal128Bits(Decimal128Bits::FromNumeric(v)))) {
              return false;
            }
          }
        }
      }
    }
  }

  InvokeTupleHook(g_has_before_append_tile_hook,
                  &TupleHookState::before_append_tile);

  const size_t w = layout_.RowWidth();
  const size_t ncols = layout_.ColumnCount();
  size_t done = 0;
  while (done < n) {
    const size_t take = std::min(n - done, rows_per_block_);
    size_t bi = 0, start = 0;
    uint8_t* base = AllocateRows(take, &bi, &start);
    if (layout_.KeepsPositions()) {
      static_assert(std::is_trivially_copyable_v<RowPosition>);
      for (size_t i = 0; i < take; ++i) {
        const RowPosition& pos =
            tile.PositionAt(static_cast<uint32_t>(done + i));
        std::memcpy(base + (i + 1) * w - sizeof(pos), &pos, sizeof(pos));
      }
    }

    for (size_t c = 0; c < ncols; ++c) {
      const TileColumnView& col = tile.Col(c);
      const ValueType expected = layout_.TypeAt(c);
      const size_t off = layout_.OffsetAt(c);
      if (col.logical_type == ValueType::kNull ||
          expected == ValueType::kNull ||
          col.phys_type.kind == PhysTypeKind::kNull ||
          (col.encoding == TileEncoding::kConst && col.const_is_null)) {
        for (size_t i = 0; i < take; ++i) {
          TupleRowLayout::SetNullBit(base + i * w, c);
        }
        continue;
      }
      const bool has_nulls = col.HasNulls();
      auto is_null_pr = [&](uint32_t pr) noexcept {
        return pr == kNullRowIndex || (has_nulls && col.IsNullPhysical(pr));
      };
      switch (expected) {
        case ValueType::kNumeric: {
          const DecimalLayout want = layout_.DecimalLayoutAt(c);
          const uint8_t want_scale = layout_.DecimalScaleAt(c);
          const DecimalLayout have = col.GetDecimalLayout();
          if (want == DecimalLayout::kDec64) {
            const bool direct =
                have == DecimalLayout::kDec64 && col.Scale() == want_scale;
            for (size_t i = 0; i < take; ++i) {
              const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
              uint8_t* row = base + i * w;
              if (is_null_pr(pr)) {
                TupleRowLayout::SetNullBit(row, c);
              } else if (direct) {
                const int64_t v = tile_detail::ReadIntPhysical(col, pr);
                std::memcpy(row + off, &v, sizeof(v));
              } else {
                int64_t v = 0;
                const bool ok = FitsDecimal64(
                    tile_detail::ReadNumericPhysical(col, pr), &v);
                assert(ok);
                (void)ok;
                std::memcpy(row + off, &v, sizeof(v));
              }
            }
          } else if (want == DecimalLayout::kDec128) {
            const bool direct128 =
                have == DecimalLayout::kDec128 && col.Scale() == want_scale;
            const bool direct64 =
                have == DecimalLayout::kDec64 && col.Scale() == want_scale;
            for (size_t i = 0; i < take; ++i) {
              const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
              uint8_t* row = base + i * w;
              if (is_null_pr(pr)) {
                TupleRowLayout::SetNullBit(row, c);
              } else if (direct128) {
                const Decimal128Bits b =
                    tile_detail::ReadDec128Physical(col, pr);
                std::memcpy(row + off, &b, sizeof(b));
              } else if (direct64) {
                const Decimal128Bits b = Decimal128Bits::FromInt64(
                    tile_detail::ReadIntPhysical(col, pr));
                std::memcpy(row + off, &b, sizeof(b));
              } else {
                const Decimal128Bits b = Decimal128Bits::FromNumeric(
                    tile_detail::ReadNumericPhysical(col, pr));
                std::memcpy(row + off, &b, sizeof(b));
              }
            }
          } else {
            for (size_t i = 0; i < take; ++i) {
              const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
              uint8_t* row = base + i * w;
              if (is_null_pr(pr)) {
                TupleRowLayout::SetNullBit(row, c);
              } else {
                const Numeric128 v = tile_detail::ReadNumericPhysical(col, pr);
                std::memcpy(row + off, &v, sizeof(v));
              }
            }
          }
          break;
        }
        case ValueType::kInt64:
        case ValueType::kDate:
        case ValueType::kTime: {
          for (size_t i = 0; i < take; ++i) {
            const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
            uint8_t* row = base + i * w;
            if (is_null_pr(pr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const int64_t v = tile_detail::ReadIntPhysical(col, pr);
              std::memcpy(row + off, &v, sizeof(int64_t));
            }
          }
          break;
        }
        case ValueType::kTimestamp:
        case ValueType::kDatetime: {
          for (size_t i = 0; i < take; ++i) {
            const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
            uint8_t* row = base + i * w;
            if (is_null_pr(pr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              TimestampValue v = tile_detail::ReadTimestampPhysical(col, pr);
              v.reserved = 0;
              std::memcpy(row + off, &v, sizeof(TimestampValue));
            }
          }
          break;
        }
        case ValueType::kInterval: {
          for (size_t i = 0; i < take; ++i) {
            const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
            uint8_t* row = base + i * w;
            if (is_null_pr(pr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const IntervalValue iv =
                  tile_detail::ReadIntervalPhysical(col, pr);
              std::memcpy(row + off, &iv, sizeof(IntervalValue));
            }
          }
          break;
        }
        case ValueType::kDouble: {
          for (size_t i = 0; i < take; ++i) {
            const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
            uint8_t* row = base + i * w;
            if (is_null_pr(pr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const double v = tile_detail::ReadDoublePhysical(col, pr);
              std::memcpy(row + off, &v, sizeof(double));
            }
          }
          break;
        }
        case ValueType::kVarChar:
        case ValueType::kBytes: {
          for (size_t i = 0; i < take; ++i) {
            const uint32_t pr = tile.MapRow(static_cast<uint32_t>(done + i));
            uint8_t* row = base + i * w;
            if (is_null_pr(pr)) {
              TupleRowLayout::SetNullBit(row, c);
            } else {
              const std::string_view sv =
                  tile_detail::ReadSlicePhysical(col, pr).View();
              StringSlice sl;
              if (sv.size() <= StringSlice::kInlineLimit) {
                sl = StringSlice::MakeInline(sv);
              } else {
                if (!arena_) {
                  arena_ = std::make_shared<StringArena>();
                }
                memory_bytes_ += arena_->Cursor().Consume(sv.size());
                const char* ptr = arena_->Store(sv);
                sl = StringSlice::MakePointer(ptr,
                                              static_cast<uint32_t>(sv.size()));
              }
              std::memcpy(row + off, &sl, sizeof(StringSlice));
            }
          }
          break;
        }
        default:
          return false;
      }
    }
    done += take;
  }
  return true;
}

void TupleDataCollection::AdoptFrom(TupleDataCollection&& other) {
  if (this == &other || other.Empty()) {
    return;
  }
  assert(layout_.RowWidth() == other.layout_.RowWidth() &&
         layout_.ColumnCount() == other.layout_.ColumnCount());
#ifndef NDEBUG
  for (size_t c = 0; c < layout_.ColumnCount(); ++c) {
    assert(layout_.DecimalLayoutAt(c) == other.layout_.DecimalLayoutAt(c) &&
           layout_.DecimalScaleAt(c) == other.layout_.DecimalScaleAt(c));
  }
#endif
  if (blocks_.empty()) {
    blocks_ = std::move(other.blocks_);
    block_row_counts_ = std::move(other.block_row_counts_);
    total_rows_ = other.total_rows_;
    memory_bytes_ = other.memory_bytes_;
    arena_ = std::move(other.arena_);
    retained_arenas_ = std::move(other.retained_arenas_);
    other.Clear();
    return;
  }
  // Reserve all destination vectors before moving any block so the commit
  // phase below cannot throw and leave `blocks_` pointing at unretained arenas.
  const size_t extra_arenas =
      other.retained_arenas_.size() + (other.arena_ != nullptr ? 1U : 0U);
  ReserveGeometric(blocks_, other.blocks_.size());
  ReserveGeometric(block_row_counts_, other.block_row_counts_.size());
  if (extra_arenas > 0U) {
    InvokeTupleHook(g_has_before_retain_arenas_hook,
                    &TupleHookState::before_retain_arenas_reserve);
    ReserveGeometric(retained_arenas_, extra_arenas);
  }
  for (size_t i = 0; i < other.blocks_.size(); ++i) {
    blocks_.push_back(std::move(other.blocks_[i]));
    block_row_counts_.push_back(other.block_row_counts_[i]);
  }
  total_rows_ += other.total_rows_;
  memory_bytes_ += other.memory_bytes_;
  if (other.arena_) {
    RetainArena(other.arena_);
  }
  for (const auto& a : other.retained_arenas_) {
    RetainArena(a);
  }
  other.Clear();
}

void TupleDataCollection::BuildRowIndex(
    std::vector<const uint8_t*>* out_ptrs) const {
  out_ptrs->clear();
  out_ptrs->reserve(total_rows_);
  const size_t w = layout_.RowWidth();
  for (size_t b = 0; b < blocks_.size(); ++b) {
    const uint8_t* base = blocks_[b].data();
    const size_t cnt = block_row_counts_[b];
    for (size_t i = 0; i < cnt; ++i) {
      out_ptrs->push_back(base + i * w);
    }
  }
}

void TupleDataCollection::ScatterBlockToChunk(size_t block_idx,
                                              DataChunk* out) const {
  const size_t cnt = block_row_counts_[block_idx];
  if (cnt == 0) {
    out->Reset();
    return;
  }
  const size_t w = layout_.RowWidth();
  const uint8_t* base = blocks_[block_idx].data();
  std::vector<const uint8_t*> ptrs(cnt);
  for (size_t i = 0; i < cnt; ++i) {
    ptrs[i] = base + i * w;
  }
  GatherRowsToChunk(ptrs, out);
}

void TupleDataCollection::GatherRowsToChunk(
    std::span<const uint8_t* const> row_ptrs, DataChunk* out,
    std::optional<std::span<const size_t>> projection) const {
  const size_t n = row_ptrs.size();
  if (n == 0) {
    out->Reset();
    return;
  }
  const size_t ncols = projection ? projection->size() : layout_.ColumnCount();
  std::vector<ColumnVector> cols;
  cols.reserve(ncols);
  std::vector<uint8_t> nulls(n);

  for (size_t dst = 0; dst < ncols; ++dst) {
    const size_t c = projection ? (*projection)[dst] : dst;
    const ValueType vt = layout_.TypeAt(c);
    const size_t off = layout_.OffsetAt(c);
    ColumnVector col(vt, n);
    if (vt == ValueType::kNull) {
      col.AppendNullBatch(n);
      cols.push_back(std::move(col));
      continue;
    }
    bool any_null = false;
    for (size_t i = 0; i < n; ++i) {
      const bool is_null =
          row_ptrs[i] == nullptr || TupleRowLayout::IsNullBit(row_ptrs[i], c);
      nulls[i] = is_null ? 1 : 0;
      any_null |= is_null;
    }
    const uint8_t* null_ptr = any_null ? nulls.data() : nullptr;
    switch (vt) {
      case ValueType::kNumeric: {
        const DecimalLayout dl = layout_.DecimalLayoutAt(c);
        const uint8_t scale = layout_.DecimalScaleAt(c);
        if (dl == DecimalLayout::kDec64) {
          std::vector<int64_t> vals(n);
          for (size_t i = 0; i < n; ++i) {
            if (!any_null || nulls[i] == 0) {
              std::memcpy(&vals[i], row_ptrs[i] + off, sizeof(int64_t));
            }
          }
          col.AppendDecimal64Batch(scale, vals.data(), null_ptr, n);
        } else if (dl == DecimalLayout::kDec128) {
          std::vector<Decimal128Bits> vals(n);
          for (size_t i = 0; i < n; ++i) {
            if (!any_null || nulls[i] == 0) {
              std::memcpy(&vals[i], row_ptrs[i] + off, sizeof(Decimal128Bits));
            }
          }
          col.AppendDecimal128Batch(scale, vals.data(), null_ptr, n);
        } else {
          for (size_t i = 0; i < n; ++i) {
            col.Append(nulls[i]
                           ? Value{}
                           : Value::Numeric(ReadNumeric(row_ptrs[i] + off)));
          }
        }
        break;
      }
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        std::vector<int64_t> vals(n);
        for (size_t i = 0; i < n; ++i) {
          if (!any_null || nulls[i] == 0) {
            std::memcpy(&vals[i], row_ptrs[i] + off, sizeof(int64_t));
          }
        }
        col.AppendIntBatch(vt, layout_.IsUnsignedAt(c), vals.data(), null_ptr,
                           n);
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        std::vector<TimestampValue> vals(n);
        for (size_t i = 0; i < n; ++i) {
          if (!any_null || nulls[i] == 0) {
            vals[i] = ReadTimestamp(row_ptrs[i] + off);
          }
        }
        col.AppendTimestampBatch(vt, vals.data(), null_ptr, n);
        break;
      }
      case ValueType::kInterval: {
        for (size_t i = 0; i < n; ++i) {
          col.Append((any_null && nulls[i] != 0)
                         ? Value{}
                         : Value::Interval(ReadInterval(row_ptrs[i] + off)));
        }
        break;
      }
      case ValueType::kDouble: {
        std::vector<double> vals(n);
        for (size_t i = 0; i < n; ++i) {
          if (!any_null || nulls[i] == 0) {
            std::memcpy(&vals[i], row_ptrs[i] + off, sizeof(double));
          }
        }
        col.AppendDoubleBatch(vals.data(), null_ptr, n);
        break;
      }
      case ValueType::kVarChar: {
        std::vector<std::string_view> views(n);
        for (size_t i = 0; i < n; ++i) {
          if (!any_null || nulls[i] == 0) {
            const auto* sl =
                reinterpret_cast<const StringSlice*>(row_ptrs[i] + off);
            views[i] = sl->View();
          }
        }
        col.AppendStringViewBatch(views.data(), null_ptr, n);
        break;
      }
      case ValueType::kBytes: {
        for (size_t i = 0; i < n; ++i) {
          if (any_null && nulls[i] != 0) {
            col.Append(Value());
          } else {
            StringSlice sl;
            std::memcpy(&sl, row_ptrs[i] + off, sizeof(StringSlice));
            const std::string_view sv = sl.View();
            col.Append(Value::Bytes(std::string(sv.data(), sv.size())));
          }
        }
        break;
      }
      default:
        break;
    }
    cols.push_back(std::move(col));
  }
  out->AdoptColumns(std::move(cols), n, /*pos_source=*/nullptr,
                    /*populate_zone_maps=*/false);
  if (layout_.KeepsPositions()) {
    const size_t offset = layout_.RowWidth() - sizeof(RowPosition);
    for (size_t i = 0; i < n; ++i) {
      RowPosition pos;
      if (row_ptrs[i]) std::memcpy(&pos, row_ptrs[i] + offset, sizeof(pos));
      out->SetPositionAt(i, pos);
    }
  }
}

Status TupleDataCollection::ScatterBlockToTile(size_t block_idx,
                                               TileArena& arena, TileView* out,
                                               bool copy_strings) const {
  if (out == nullptr || block_idx >= block_row_counts_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid argument in ScatterBlockToTile");
  }
  const size_t cnt = block_row_counts_[block_idx];
  if (cnt == 0) {
    out->Reset();
    return Status::kSuccess;
  }
  return RunAllocSafe(
      [&]() -> Status {
        const size_t w = layout_.RowWidth();
        const uint8_t* base = blocks_[block_idx].data();
        std::vector<const uint8_t*> ptrs(cnt);
        for (size_t i = 0; i < cnt; ++i) {
          ptrs[i] = base + i * w;
        }
        return GatherRowsToTile(ptrs, arena, out, std::nullopt, copy_strings);
      },
      "ScatterBlockToTile out of memory", StatusCode::kTooBigData);
}

Status TupleDataCollection::GatherRowsToTile(
    std::span<const uint8_t* const> row_ptrs, TileArena& arena, TileView* out,
    std::optional<std::span<const size_t>> projection,
    bool copy_strings) const {
  if (out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null output in GatherRowsToTile");
  }
  if (row_ptrs.size() > TileBuilder::kMaxRows) {
    return StatusError(StatusCode::kTooBigData,
                       "GatherRowsToTile exceeds TileView row limit");
  }
  const size_t ncols = projection ? projection->size() : layout_.ColumnCount();
  if (projection) {
    for (const size_t c : *projection) {
      if (c >= layout_.ColumnCount()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "GatherRowsToTile projection slot out of range");
      }
    }
  }
  const auto n = static_cast<uint32_t>(row_ptrs.size());
  if (n == 0) {
    out->Reset();
    return Status::kSuccess;
  }

  const TileArena::Watermark mark = arena.Mark();
  const Status st = RunAllocSafe(
      [&]() -> Status {
        std::vector<TileColumnView> cols;
        cols.reserve(ncols);
        bool need_arena_pins = false;
        TileColumnWriter::Options wopts;
        wopts.zero_null_bitmap = true;

        for (size_t dst_idx = 0; dst_idx < ncols; ++dst_idx) {
          const size_t c = projection ? (*projection)[dst_idx] : dst_idx;
          const ValueType vt = layout_.TypeAt(c);
          const size_t off = layout_.OffsetAt(c);
          if (vt == ValueType::kNull) {
            ASSIGN_OR_RETURN(
                TileColumnView, null_col,
                TileColumnView::MakeConstNull(
                    ValueType::kNull, PhysType{.kind = PhysTypeKind::kNull}, n,
                    arena));
            cols.push_back(null_col);
            continue;
          }
          const PhysType pt = PhysType::FromLogical(
              vt, vt == ValueType::kInt64 && layout_.IsUnsignedAt(c),
              layout_.DecimalLayoutAt(c), layout_.DecimalScaleAt(c));
          ASSIGN_OR_RETURN(
              TileColumnWriter, writer,
              TileColumnWriter::BeginFlat(arena, vt, pt, n,
                                          /*may_have_nulls=*/true, wopts));
          uint64_t* null_bm = writer.NullBitmap();
          uint32_t null_count = 0;
          auto gather_pod = [&]<typename T>() {
            T* dst = writer.DataAs<T>();
            for (uint32_t i = 0; i < n; ++i) {
              const uint8_t* row = row_ptrs[i];
              if (row == nullptr || TupleRowLayout::IsNullBit(row, c)) {
                tile_detail::SetNullBit(null_bm, i);
                ++null_count;
              } else {
                std::memcpy(&dst[i], row + off, sizeof(T));
              }
            }
          };

          switch (pt.kind) {
            case PhysTypeKind::kI64:
            case PhysTypeKind::kDec64:
              gather_pod.template operator()<int64_t>();
              break;
            case PhysTypeKind::kDec128:
              gather_pod.template operator()<Decimal128Bits>();
              break;
            case PhysTypeKind::kF64:
              gather_pod.template operator()<double>();
              break;
            case PhysTypeKind::kTs128: {
              TimestampValue* dst = writer.DataAs<TimestampValue>();
              for (uint32_t i = 0; i < n; ++i) {
                const uint8_t* row = row_ptrs[i];
                if (row == nullptr || TupleRowLayout::IsNullBit(row, c)) {
                  tile_detail::SetNullBit(null_bm, i);
                  ++null_count;
                } else {
                  dst[i] = ReadTimestamp(row + off);
                }
              }
              break;
            }
            case PhysTypeKind::kInterval24:
              gather_pod.template operator()<IntervalValue>();
              break;
            case PhysTypeKind::kBoxedValue: {
              Value* dst = writer.DataAs<Value>();
              for (uint32_t i = 0; i < n; ++i) {
                const uint8_t* row = row_ptrs[i];
                if (row == nullptr || TupleRowLayout::IsNullBit(row, c)) {
                  tile_detail::SetNullBit(null_bm, i);
                  ++null_count;
                } else {
                  dst[i] = Value::Numeric(ReadNumeric(row + off));
                }
              }
              break;
            }
            case PhysTypeKind::kSlice16: {
              StringSlice* dst = writer.DataAs<StringSlice>();
              for (uint32_t i = 0; i < n; ++i) {
                const uint8_t* row = row_ptrs[i];
                if (row == nullptr || TupleRowLayout::IsNullBit(row, c)) {
                  tile_detail::SetNullBit(null_bm, i);
                  ++null_count;
                  continue;
                }
                StringSlice sl;
                std::memcpy(&sl, row + off, sizeof(StringSlice));
                if (sl.IsInlined()) {
                  dst[i] = sl;
                } else if (copy_strings) {
                  ASSIGN_OR_RETURN(StringSlice, copied,
                                   arena.StoreSlice(sl.View()));
                  dst[i] = copied;
                } else {
                  dst[i] = sl;
                  need_arena_pins = true;
                }
              }
              break;
            }
            default:
              return StatusError(StatusCode::kInvalidArgument,
                                 "unsupported TupleRowLayout column type");
          }
          cols.push_back(writer.Commit(n, null_count));
        }

        RowPosition* pos_out = nullptr;
        if (layout_.KeepsPositions()) {
          ASSIGN_OR_RETURN(RowPosition*, pos_buf,
                           arena.AllocTypedPadded<RowPosition>(n, false));
          const size_t pos_off = layout_.RowWidth() - sizeof(RowPosition);
          for (uint32_t i = 0; i < n; ++i) {
            RowPosition pos;
            if (row_ptrs[i] != nullptr) {
              std::memcpy(&pos, row_ptrs[i] + pos_off, sizeof(pos));
            }
            pos_buf[i] = pos;
          }
          pos_out = pos_buf;
        }

        TileView result;
        result.SetColumns(n, std::move(cols));
        result.SetPositions(pos_out);
        if (need_arena_pins) {
          if (arena_) result.AddPin(BufferPin::Wrap(arena_));
          for (const auto& ra : retained_arenas_) {
            if (ra) result.AddPin(BufferPin::Wrap(ra));
          }
        }
        *out = std::move(result);
        return Status::kSuccess;
      },
      "GatherRowsToTile out of memory", StatusCode::kTooBigData);
  if (!st.ok()) {
    arena.Rewind(mark);
  }
  return st;
}

void HashTupleKeys(const DataChunk& chunk, std::span<const size_t> key_cols,
                   uint64_t* out_hashes, uint8_t* out_has_null) {
  const size_t n = chunk.Size();
  std::fill_n(out_hashes, n, uint64_t{0});
  if (out_has_null) std::fill_n(out_has_null, n, uint8_t{0});
  for (size_t ki = 0; ki < key_cols.size(); ++ki) {
    const auto view = chunk.ColumnAt(key_cols[ki]).ToUnifiedFormat(&chunk);
    auto hash_column = [&](auto hash) {
      for (size_t i = 0; i < n; ++i) {
        const bool missing = view.type == ValueType::kNull || view.IsNull(i);
        if (missing && out_has_null) out_has_null[i] = 1;
        const uint64_t h = missing ? HashNull64() : hash(i);
        out_hashes[i] = ki == 0 ? h : HashCombine64(out_hashes[i], h);
      }
    };
    switch (view.type) {
      case ValueType::kNumeric:
        // Numeric128::Hash() is scale-independent so cross-scale joins agree.
        hash_column([&](size_t i) { return view.NumericAt(i).Hash(); });
        break;
      case ValueType::kNull:
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        hash_column([&](size_t i) { return HashInt64(view.IntAt(i)); });
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        hash_column(
            [&](size_t i) { return HashTimestamp(view.TimestampAt(i)); });
        break;
      case ValueType::kInterval: {
        const auto& nested = chunk.ColumnAt(key_cols[ki]).NestedData();
        hash_column([&](size_t i) {
          return HashInterval(nested[view.RowIndex(i)].AsInterval());
        });
        break;
      }
      case ValueType::kDouble:
        hash_column([&](size_t i) { return HashDouble64(view.DoubleAt(i)); });
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        hash_column(
            [&](size_t i) { return HashBytes64(view.StringViewAt(i)); });
        break;
      default:
        break;
    }
  }
}

void HashTupleKeys(const TileView& tile, std::span<const size_t> key_cols,
                   uint64_t* out_hashes, uint8_t* out_has_null) {
  const uint32_t n = tile.Size();
  std::fill_n(out_hashes, n, uint64_t{0});
  if (out_has_null) std::fill_n(out_has_null, n, uint8_t{0});
  for (size_t ki = 0; ki < key_cols.size(); ++ki) {
    const TileColumnView& col = tile.Col(key_cols[ki]);
    const bool all_null =
        col.logical_type == ValueType::kNull ||
        col.phys_type.kind == PhysTypeKind::kNull ||
        (col.encoding == TileEncoding::kConst && col.const_is_null);
    const bool has_nulls = col.HasNulls();
    auto hash_column = [&](auto hash) {
      for (uint32_t i = 0; i < n; ++i) {
        const uint32_t pr = tile.MapRow(i);
        const bool missing = all_null || pr == kNullRowIndex ||
                             (has_nulls && col.IsNullPhysical(pr));
        if (missing && out_has_null) out_has_null[i] = 1;
        const uint64_t h = missing ? HashNull64() : hash(pr);
        out_hashes[i] = ki == 0 ? h : HashCombine64(out_hashes[i], h);
      }
    };
    switch (col.logical_type) {
      case ValueType::kNumeric:
        // Numeric128::Hash() is scale-independent so cross-scale joins agree.
        hash_column([&](uint32_t pr) {
          return tile_detail::ReadNumericPhysical(col, pr).Hash();
        });
        break;
      case ValueType::kNull:
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        if (ki == 0 && !all_null && !has_nulls && !tile.HasSelection() &&
            col.encoding == TileEncoding::kFlat &&
            col.phys_type.kind == PhysTypeKind::kI64 && col.data != nullptr) {
          HashInt64Batch(col.As<int64_t>(), n, out_hashes);
        } else {
          hash_column([&](uint32_t pr) {
            return HashInt64(tile_detail::ReadIntPhysical(col, pr));
          });
        }
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        hash_column([&](uint32_t pr) {
          return HashTimestamp(tile_detail::ReadTimestampPhysical(col, pr));
        });
        break;
      case ValueType::kInterval:
        hash_column([&](uint32_t pr) {
          return HashInterval(tile_detail::ReadIntervalPhysical(col, pr));
        });
        break;
      case ValueType::kDouble:
        hash_column([&](uint32_t pr) {
          return HashDouble64(tile_detail::ReadDoublePhysical(col, pr));
        });
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes:
        hash_column([&](uint32_t pr) {
          return HashBytes64(tile_detail::ReadSlicePhysical(col, pr).View());
        });
        break;
      default:
        break;
    }
  }
}

bool TupleRowLayout::IdenticalKeys(
    const uint8_t* a, const uint8_t* b,
    std::span<const size_t> columns) const noexcept {
  for (auto col : columns) {
    if (IsNullBit(a, col) || IsNullBit(b, col)) return false;
    const auto off = OffsetAt(col);
    switch (TypeAt(col)) {
      case ValueType::kNumeric: {
        const DecimalLayout dl = DecimalLayoutAt(col);
        if (dl == DecimalLayout::kDec64) {
          if (std::memcmp(a + off, b + off, sizeof(int64_t)) != 0) return false;
        } else if (dl == DecimalLayout::kDec128) {
          if (std::memcmp(a + off, b + off, sizeof(Decimal128Bits)) != 0)
            return false;
        } else if (ReadNumeric(a + off) != ReadNumeric(b + off)) {
          return false;
        }
        break;
      }
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
      case ValueType::kDouble:
        if (std::memcmp(a + off, b + off, sizeof(uint64_t))) return false;
        break;
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        if (ReadTimestamp(a + off) != ReadTimestamp(b + off)) return false;
        break;
      case ValueType::kInterval:
        if (ReadInterval(a + off) != ReadInterval(b + off)) return false;
        break;
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        StringSlice lhs, rhs;
        std::memcpy(&lhs, a + off, sizeof(lhs));
        std::memcpy(&rhs, b + off, sizeof(rhs));
        if (!lhs.Equals(rhs)) return false;
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

bool TupleRowKeysEqual(const TupleRowLayout& build_layout,
                       const uint8_t* build_row, const DataChunk& probe,
                       size_t probe_logical_row,
                       std::span<const size_t> build_key_cols,
                       std::span<const size_t> probe_key_cols,
                       bool null_safe) noexcept {
  const size_t pr = probe.MapRowIndex(probe_logical_row);
  for (size_t k = 0; k < build_key_cols.size(); ++k) {
    const size_t bc = build_key_cols[k];
    const size_t pc = probe_key_cols[k];
    const ColumnVector& pcol = probe.ColumnAt(pc);
    const bool b_null = TupleRowLayout::IsNullBit(build_row, bc);
    const bool p_null = (pcol.Type() == ValueType::kNull) ||
                        (!pcol.NullBitmap().empty() && pcol.IsNull(pr));
    if (b_null || p_null) {
      if (!null_safe || b_null != p_null) {
        return false;
      }
      continue;
    }
    const ValueType vt = build_layout.TypeAt(bc);
    const size_t off = build_layout.OffsetAt(bc);
    switch (vt) {
      case ValueType::kNumeric: {
        if (pcol.Type() != vt) return false;
        const DecimalLayout bdl = build_layout.DecimalLayoutAt(bc);
        const uint8_t bs = build_layout.DecimalScaleAt(bc);
        if (bdl != DecimalLayout::kNone && !pcol.IsConstant() &&
            pcol.GetDecimalLayout() == bdl && pcol.DecimalScale() == bs) {
          if (bdl == DecimalLayout::kDec64) {
            int64_t bv = 0;
            std::memcpy(&bv, build_row + off, sizeof(bv));
            if (bv != pcol.IntegerData()[pr]) return false;
          } else {
            Decimal128Bits bv;
            std::memcpy(&bv, build_row + off, sizeof(bv));
            if (bv != pcol.Decimal128Data()[pr]) return false;
          }
        } else if (ReadNumericSlot(build_row + off, bdl, bs) !=
                   pcol.NumericAt(pr)) {
          return false;
        }
        break;
      }
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        if (pcol.Type() != vt) return false;
        int64_t bv = 0;
        std::memcpy(&bv, build_row + off, sizeof(int64_t));
        if (bv != pcol.IntegerData()[pr]) {
          return false;
        }
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime: {
        if (pcol.Type() != vt) return false;
        if (ReadTimestamp(build_row + off) != pcol.TimestampAt(pr)) {
          return false;
        }
        break;
      }
      case ValueType::kInterval: {
        if (pcol.Type() != vt) return false;
        const size_t pidx = pcol.IsConstant() ? 0 : pr;
        if (ReadInterval(build_row + off) !=
            pcol.NestedData()[pidx].AsInterval()) {
          return false;
        }
        break;
      }
      case ValueType::kDouble: {
        double bv = 0.0;
        std::memcpy(&bv, build_row + off, sizeof(double));
        const double pv = pcol.DoubleData()[pr];
        if (std::isnan(bv) || std::isnan(pv)) {
          if (!null_safe || !std::isnan(bv) || !std::isnan(pv)) {
            return false;
          }
        } else if (bv != pv) {
          return false;
        }
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        StringSlice bs;
        std::memcpy(&bs, build_row + off, sizeof(StringSlice));
        if (pcol.HasDictCodes()) {
          if (bs.View() != pcol.StringViewAt(pr)) {
            return false;
          }
        } else {
          if (!bs.Equals(pcol.StringSlices()[pr])) {
            return false;
          }
        }
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

bool TupleRowKeysEqual(const TupleRowLayout& build_layout,
                       const uint8_t* build_row, const TileView& probe,
                       uint32_t probe_logical_row,
                       std::span<const size_t> build_key_cols,
                       std::span<const size_t> probe_key_cols,
                       bool null_safe) noexcept {
  const uint32_t pr = probe.MapRow(probe_logical_row);
  for (size_t k = 0; k < build_key_cols.size(); ++k) {
    const size_t bc = build_key_cols[k];
    const size_t pc = probe_key_cols[k];
    const TileColumnView& pcol = probe.Col(pc);
    if (pcol.encoding == TileEncoding::kRowRef) {
      return false;
    }
    const bool b_null = TupleRowLayout::IsNullBit(build_row, bc);
    const bool p_null =
        pr == kNullRowIndex || pcol.logical_type == ValueType::kNull ||
        pcol.phys_type.kind == PhysTypeKind::kNull || pcol.IsNullPhysical(pr);
    if (b_null || p_null) {
      if (!null_safe || b_null != p_null) {
        return false;
      }
      continue;
    }
    const ValueType vt = build_layout.TypeAt(bc);
    if (pcol.logical_type != vt) {
      return false;
    }
    const size_t off = build_layout.OffsetAt(bc);
    switch (vt) {
      case ValueType::kNumeric: {
        const DecimalLayout bdl = build_layout.DecimalLayoutAt(bc);
        const uint8_t bs = build_layout.DecimalScaleAt(bc);
        if (bdl != DecimalLayout::kNone && pcol.GetDecimalLayout() == bdl &&
            pcol.Scale() == bs) {
          if (bdl == DecimalLayout::kDec64) {
            int64_t bv = 0;
            std::memcpy(&bv, build_row + off, sizeof(bv));
            if (bv != tile_detail::ReadIntPhysical(pcol, pr)) return false;
          } else {
            Decimal128Bits bv;
            std::memcpy(&bv, build_row + off, sizeof(bv));
            if (bv != tile_detail::ReadDec128Physical(pcol, pr)) return false;
          }
        } else if (ReadNumericSlot(build_row + off, bdl, bs) !=
                   tile_detail::ReadNumericPhysical(pcol, pr)) {
          return false;
        }
        break;
      }
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime: {
        int64_t bv = 0;
        std::memcpy(&bv, build_row + off, sizeof(int64_t));
        if (bv != tile_detail::ReadIntPhysical(pcol, pr)) return false;
        break;
      }
      case ValueType::kTimestamp:
      case ValueType::kDatetime:
        if (ReadTimestamp(build_row + off) !=
            tile_detail::ReadTimestampPhysical(pcol, pr)) {
          return false;
        }
        break;
      case ValueType::kInterval:
        if (ReadInterval(build_row + off) !=
            tile_detail::ReadIntervalPhysical(pcol, pr)) {
          return false;
        }
        break;
      case ValueType::kDouble: {
        double bv = 0.0;
        std::memcpy(&bv, build_row + off, sizeof(double));
        const double pv = tile_detail::ReadDoublePhysical(pcol, pr);
        if (std::isnan(bv) || std::isnan(pv)) {
          if (!null_safe || !std::isnan(bv) || !std::isnan(pv)) {
            return false;
          }
        } else if (bv != pv) {
          return false;
        }
        break;
      }
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        StringSlice bs;
        std::memcpy(&bs, build_row + off, sizeof(StringSlice));
        const StringSlice& ps = tile_detail::ReadSlicePhysical(pcol, pr);
        if (pcol.repr.slice_zero_padded) {
          if (!bs.Equals(ps)) return false;
        } else if (bs.View() != ps.View()) {
          return false;
        }
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

bool BuildJitSortKeySpecs(const TupleRowLayout& layout,
                          std::span<const RadixSortKeySpec> keys,
                          std::vector<JitSortKeySpec>* out,
                          size_t str_prefix_len) noexcept {
  if (out == nullptr || keys.empty() || keys.size() > kMaxSortStageKeys ||
      str_prefix_len > kMaxSortStrPrefixLen) {
    return false;
  }
  std::vector<JitSortKeySpec> specs;
  try {
    specs.reserve(keys.size());
  } catch (const std::bad_alloc&) {
    return false;
  }
  for (const auto& k : keys) {
    if (k.col_idx >= layout.ColumnCount() || k.col_idx > UINT16_MAX) {
      return false;
    }
    const ValueType vt = layout.TypeAt(k.col_idx);
    JitSortKeyKind kind = JitSortKeyKind::kNull;
    switch (vt) {
      case ValueType::kNull:
        kind = JitSortKeyKind::kNull;
        break;
      case ValueType::kInt64:
        kind = layout.IsUnsignedAt(k.col_idx) ? JitSortKeyKind::kUint64
                                              : JitSortKeyKind::kInt64;
        break;
      case ValueType::kDate:
        kind = JitSortKeyKind::kDate;
        break;
      case ValueType::kTime:
        kind = JitSortKeyKind::kTime;
        break;
      case ValueType::kDouble:
        kind = JitSortKeyKind::kDouble;
        break;
      case ValueType::kNumeric:
        if (layout.DecimalLayoutAt(k.col_idx) != DecimalLayout::kDec64) {
          return false;
        }
        kind = JitSortKeyKind::kDec64;
        break;
      case ValueType::kTimestamp:
        kind = JitSortKeyKind::kTimestamp;
        break;
      case ValueType::kDatetime:
        kind = JitSortKeyKind::kDatetime;
        break;
      case ValueType::kInterval:
        kind = JitSortKeyKind::kInterval;
        break;
      case ValueType::kVarChar:
        kind = JitSortKeyKind::kVarChar;
        break;
      case ValueType::kBytes:
        kind = JitSortKeyKind::kBytes;
        break;
      default:
        return false;
    }
    const size_t off = layout.OffsetAt(k.col_idx);
    if (off > UINT32_MAX) {
      return false;
    }
    specs.push_back(JitSortKeySpec{
        .kind = kind,
        .ascending = k.ascending,
        .nulls_first = k.nulls_first,
        .nullable = true,
        .str_prefix_len = static_cast<uint8_t>(str_prefix_len),
        .null_bit_index = static_cast<uint16_t>(k.col_idx),
        .row_byte_offset = static_cast<uint32_t>(off),
    });
  }
  if (!SortKeyLayout::Build(specs).Valid()) {
    return false;
  }
  *out = std::move(specs);
  return true;
}

namespace {

constexpr size_t kRadixInsCutoff = 16;

struct MsdFrame {
  size_t lo;
  size_t hi;
  size_t pass_idx;
  bool in_tmp;
};

void InsertionSortRowIndices(const uint8_t* norm_keys, size_t key_width,
                             size_t start_pass, size_t end_pass, uint32_t* arr,
                             size_t n) noexcept {
  for (size_t i = 1; i < n; ++i) {
    const uint32_t val = arr[i];
    const uint8_t* vk = norm_keys + static_cast<size_t>(val) * key_width;
    size_t j = i;
    while (j > 0) {
      const uint32_t prev = arr[j - 1];
      const uint8_t* pk = norm_keys + static_cast<size_t>(prev) * key_width;
      bool gt = false;
      for (size_t p = start_pass; p < end_pass; ++p) {
        if (pk[p] != vk[p]) {
          gt = pk[p] > vk[p];
          break;
        }
      }
      if (!gt) break;
      arr[j] = prev;
      --j;
    }
    arr[j] = val;
  }
}

void RadixLsdSubRange(const uint8_t* norm_keys, size_t count, size_t key_width,
                      const size_t* active, size_t num_active,
                      uint32_t* out_base, uint32_t* tmp_base,
                      bool in_tmp) noexcept {
  uint32_t* src = in_tmp ? tmp_base : out_base;
  uint32_t* dst = in_tmp ? out_base : tmp_base;
  std::array<size_t, 256> counts{};
  for (size_t ai = num_active; ai-- > 0;) {
    const size_t pass = active[ai];
    counts.fill(0);
    for (size_t i = 0; i < count; ++i) {
      ++counts[norm_keys[static_cast<size_t>(src[i]) * key_width + pass]];
    }
    size_t non_zero_buckets = 0;
    size_t sum = 0;
    for (size_t b = 0; b < 256; ++b) {
      const size_t c = counts[b];
      if (c > 0) {
        ++non_zero_buckets;
      }
      counts[b] = sum;
      sum += c;
    }
    if (non_zero_buckets <= 1) {
      continue;
    }
    for (size_t i = 0; i < count; ++i) {
      const uint32_t idx = src[i];
      const uint8_t byte =
          norm_keys[static_cast<size_t>(idx) * key_width + pass];
      dst[counts[byte]++] = idx;
    }
    std::swap(src, dst);
  }
  if (src != out_base) {
    std::memcpy(out_base, src, count * sizeof(uint32_t));
  }
}

void EmitSplitChildren(const MsdFrame& f, size_t next_pi, size_t num_active,
                       bool dst_in_tmp, const std::array<size_t, 256>& counts,
                       const std::array<size_t, 256>& end_offsets,
                       uint32_t* out_base, uint32_t* tmp_base,
                       std::vector<MsdFrame>& out_frames) {
  const size_t push_base = out_frames.size();
  size_t max_len = 0;
  size_t max_idx = push_base;
  for (size_t b = 256; b-- > 0;) {
    const size_t c = counts[b];
    if (c == 0) continue;
    const size_t chi = f.lo + end_offsets[b];
    const size_t clo = chi - c;
    if (c == 1 || next_pi >= num_active) {
      if (dst_in_tmp) {
        std::memcpy(out_base + clo, tmp_base + clo, c * sizeof(uint32_t));
      }
    } else {
      if (c > max_len) {
        max_len = c;
        max_idx = out_frames.size();
      }
      out_frames.push_back(MsdFrame{clo, chi, next_pi, dst_in_tmp});
    }
  }
  // Keep the largest child deepest so stack size stays small under skew.
  if (out_frames.size() > push_base + 1 && max_idx != push_base) {
    std::swap(out_frames[push_base], out_frames[max_idx]);
  }
}

void RadixMsdSubRange(const uint8_t* norm_keys, size_t key_width,
                      const size_t* active, size_t num_active,
                      uint32_t* out_base, uint32_t* tmp_base,
                      const MsdFrame& init,
                      std::vector<MsdFrame>& stack) noexcept {
  stack.clear();
  try {
    ReserveGeometric(stack, std::max<size_t>(256, size_t{1}));
    stack.push_back(init);
  } catch (const std::bad_alloc&) {
    RadixLsdSubRange(norm_keys, init.hi - init.lo, key_width,
                     active + init.pass_idx, num_active - init.pass_idx,
                     out_base + init.lo, tmp_base + init.lo, init.in_tmp);
    return;
  } catch (const std::length_error&) {
    RadixLsdSubRange(norm_keys, init.hi - init.lo, key_width,
                     active + init.pass_idx, num_active - init.pass_idx,
                     out_base + init.lo, tmp_base + init.lo, init.in_tmp);
    return;
  }
  std::array<size_t, 256> counts{};
  std::array<size_t, 256> offsets{};
  const size_t end_pass = active[num_active - 1] + 1;
  while (!stack.empty()) {
    const MsdFrame f = stack.back();
    stack.pop_back();
    const size_t len = f.hi - f.lo;
    if (len <= 1 || f.pass_idx >= num_active) {
      if (f.in_tmp && len > 0) {
        std::memcpy(out_base + f.lo, tmp_base + f.lo, len * sizeof(uint32_t));
      }
      continue;
    }
    if (len <= kRadixInsCutoff) {
      uint32_t* target = (f.in_tmp ? tmp_base : out_base) + f.lo;
      InsertionSortRowIndices(norm_keys, key_width, active[f.pass_idx],
                              end_pass, target, len);
      if (f.in_tmp) {
        std::memcpy(out_base + f.lo, target, len * sizeof(uint32_t));
      }
      continue;
    }
    const size_t rem_active = num_active - f.pass_idx;
    if (rem_active <= 2) {
      RadixLsdSubRange(norm_keys, len, key_width, active + f.pass_idx,
                       rem_active, out_base + f.lo, tmp_base + f.lo, f.in_tmp);
      continue;
    }
    size_t pi = f.pass_idx;
    const uint32_t* src = (f.in_tmp ? tmp_base : out_base) + f.lo;
    size_t non_zero = 0;
    size_t pass = 0;
    while (pi < num_active) {
      pass = active[pi];
      counts.fill(0);
      for (size_t i = 0; i < len; ++i) {
        ++counts[norm_keys[static_cast<size_t>(src[i]) * key_width + pass]];
      }
      non_zero = 0;
      size_t sum = 0;
      for (size_t b = 0; b < 256; ++b) {
        const size_t c = counts[b];
        if (c > 0) ++non_zero;
        offsets[b] = sum;
        sum += c;
      }
      if (non_zero > 1) break;
      ++pi;
    }
    if (non_zero <= 1) {
      if (f.in_tmp) {
        std::memcpy(out_base + f.lo, tmp_base + f.lo, len * sizeof(uint32_t));
      }
      continue;
    }
    // Reserve capacity for child frames before mutating dst so a bad_alloc
    // falls back cleanly to zero-alloc LSD on untouched src.
    bool reserved_ok = true;
    try {
      ReserveGeometric(stack, non_zero);
    } catch (const std::bad_alloc&) {
      reserved_ok = false;
    } catch (const std::length_error&) {
      reserved_ok = false;
    }
    if (!reserved_ok) {
      RadixLsdSubRange(norm_keys, len, key_width, active + pi, num_active - pi,
                       out_base + f.lo, tmp_base + f.lo, f.in_tmp);
      continue;
    }
    const bool dst_in_tmp = !f.in_tmp;
    uint32_t* dst = (dst_in_tmp ? tmp_base : out_base) + f.lo;
    for (size_t i = 0; i < len; ++i) {
      const uint32_t idx = src[i];
      dst[offsets[norm_keys[static_cast<size_t>(idx) * key_width + pass]]++] =
          idx;
    }
    EmitSplitChildren(f, pi + 1, num_active, dst_in_tmp, counts, offsets,
                      out_base, tmp_base, stack);
  }
}

bool SplitFrameParallel(const uint8_t* norm_keys, size_t key_width,
                        const size_t* active, size_t num_active,
                        const MsdFrame& f, size_t workers, uint32_t* out_base,
                        uint32_t* tmp_base,
                        std::vector<std::array<size_t, 256>>& worker_counts,
                        std::vector<MsdFrame>& out_frames) {
  const size_t len = f.hi - f.lo;
  const uint32_t* src = (f.in_tmp ? tmp_base : out_base) + f.lo;
  std::array<size_t, 256> totals{};
  std::array<size_t, 256> end_offsets{};
  size_t pi = f.pass_idx;
  size_t pass = 0;
  size_t non_zero = 0;
  while (pi < num_active) {
    pass = active[pi];
    const Status hist_st = RunParallelTasks(workers, [&](size_t t) {
      auto& local = worker_counts[t];
      local.fill(0);
      const size_t start = (t * len) / workers;
      const size_t end = ((t + 1) * len) / workers;
      for (size_t i = start; i < end; ++i) {
        ++local[norm_keys[static_cast<size_t>(src[i]) * key_width + pass]];
      }
    });
    if (!hist_st.ok()) return false;
    non_zero = 0;
    size_t sum = 0;
    for (size_t b = 0; b < 256; ++b) {
      size_t bucket_total = 0;
      for (size_t t = 0; t < workers; ++t) {
        const size_t c = worker_counts[t][b];
        worker_counts[t][b] = sum;
        sum += c;
        bucket_total += c;
      }
      totals[b] = bucket_total;
      end_offsets[b] = sum;
      if (bucket_total > 0) ++non_zero;
    }
    if (non_zero > 1) break;
    ++pi;
  }
  if (non_zero <= 1) {
    if (f.in_tmp) {
      std::memcpy(out_base + f.lo, tmp_base + f.lo, len * sizeof(uint32_t));
    }
    return true;
  }
  const bool dst_in_tmp = !f.in_tmp;
  uint32_t* dst = (dst_in_tmp ? tmp_base : out_base) + f.lo;
  const Status scat_st = RunParallelTasks(workers, [&](size_t t) {
    auto& offsets = worker_counts[t];
    const size_t start = (t * len) / workers;
    const size_t end = ((t + 1) * len) / workers;
    for (size_t i = start; i < end; ++i) {
      const uint32_t idx = src[i];
      dst[offsets[norm_keys[static_cast<size_t>(idx) * key_width + pass]]++] =
          idx;
    }
  });
  if (!scat_st.ok()) {
    // Restore original order in src? src is untouched, only dst was written.
    return false;
  }
  EmitSplitChildren(f, pi + 1, num_active, dst_in_tmp, totals, end_offsets,
                    out_base, tmp_base, out_frames);
  return true;
}

}  // namespace

void RadixSortRowIndices(const uint8_t* norm_keys, size_t count,
                         size_t key_width, std::vector<uint32_t>* out_order,
                         const uint8_t* diff_mask) {
  out_order->resize(count);
  std::iota(out_order->begin(), out_order->end(), uint32_t{0});
  if (count <= 1 || key_width == 0) {
    return;
  }
  std::vector<size_t> active;
  active.reserve(key_width);
  for (size_t p = 0; p < key_width; ++p) {
    if (diff_mask == nullptr || diff_mask[p] != 0) {
      active.push_back(p);
    }
  }
  if (active.empty()) {
    return;
  }
  if (count <= kRadixInsCutoff) {
    InsertionSortRowIndices(norm_keys, key_width, active.front(),
                            active.back() + 1, out_order->data(), count);
    return;
  }

  std::vector<uint32_t> tmp(count);
  uint32_t* out_base = out_order->data();
  uint32_t* tmp_base = tmp.data();

  // Gate parallelism on total byte-pass work so tiny sorts stay serial while
  // medium/large multi-byte sorts (e.g. 8k-32k+ rows) run across workers.
  constexpr size_t kMinParallelRows = 4096;
  constexpr size_t kMinParallelWork = 65536;
  const bool want_parallel =
      count >= kMinParallelRows && active.size() >= 2 &&
      active.size() >= (kMinParallelWork + count - 1) / count;
  const size_t workers =
      want_parallel ? ParallelWorkerCount(std::max<size_t>(1, count / 1024))
                    : size_t{1};
  if (workers <= 1) {
    if (active.size() <= 3 && count >= 256) {
      RadixLsdSubRange(norm_keys, count, key_width, active.data(),
                       active.size(), out_base, tmp_base, /*in_tmp=*/false);
      return;
    }
    std::vector<MsdFrame> stack;
    stack.reserve(256);
    RadixMsdSubRange(norm_keys, key_width, active.data(), active.size(),
                     out_base, tmp_base,
                     MsdFrame{0, count, 0, /*in_tmp=*/false}, stack);
    return;
  }

  constexpr size_t kParallelSplitMinRows = 65536;
  constexpr size_t kMaxInitialSplits = 16;
  std::vector<MsdFrame> work;
  work.reserve(512);
  work.push_back(MsdFrame{0, count, 0, /*in_tmp=*/false});
  const size_t target_buckets = workers * 4;
  std::array<size_t, 256> counts{};
  std::array<size_t, 256> offsets{};
  std::vector<std::array<size_t, 256>> worker_counts;
  for (size_t sp = 0; sp < kMaxInitialSplits && work.size() < target_buckets;
       ++sp) {
    size_t best = work.size();
    size_t best_len = 0;
    for (size_t i = 0; i < work.size(); ++i) {
      const size_t len = work[i].hi - work[i].lo;
      if (len > 512 && work[i].pass_idx < active.size() && len > best_len) {
        best = i;
        best_len = len;
      }
    }
    if (best == work.size() ||
        best_len <= std::max<size_t>(512, count / (workers * 2))) {
      break;
    }
    const MsdFrame f = work[best];
    work[best] = work.back();
    work.pop_back();
    if (best_len >= kParallelSplitMinRows) {
      if (worker_counts.empty()) {
        worker_counts.resize(workers);
      }
      if (SplitFrameParallel(norm_keys, key_width, active.data(), active.size(),
                             f, workers, out_base, tmp_base, worker_counts,
                             work)) {
        continue;
      }
    }
    const size_t len = f.hi - f.lo;
    const uint32_t* src = (f.in_tmp ? tmp_base : out_base) + f.lo;
    size_t pi = f.pass_idx;
    size_t non_zero = 0;
    size_t pass = 0;
    while (pi < active.size()) {
      pass = active[pi];
      counts.fill(0);
      for (size_t i = 0; i < len; ++i) {
        ++counts[norm_keys[static_cast<size_t>(src[i]) * key_width + pass]];
      }
      non_zero = 0;
      size_t sum = 0;
      for (size_t b = 0; b < 256; ++b) {
        const size_t c = counts[b];
        if (c > 0) ++non_zero;
        offsets[b] = sum;
        sum += c;
      }
      if (non_zero > 1) break;
      ++pi;
    }
    if (non_zero <= 1) {
      if (f.in_tmp) {
        std::memcpy(out_base + f.lo, tmp_base + f.lo, len * sizeof(uint32_t));
      }
      continue;
    }
    const bool dst_in_tmp = !f.in_tmp;
    uint32_t* dst = (dst_in_tmp ? tmp_base : out_base) + f.lo;
    for (size_t i = 0; i < len; ++i) {
      const uint32_t idx = src[i];
      dst[offsets[norm_keys[static_cast<size_t>(idx) * key_width + pass]]++] =
          idx;
    }
    EmitSplitChildren(f, pi + 1, active.size(), dst_in_tmp, counts, offsets,
                      out_base, tmp_base, work);
  }
  if (work.empty()) {
    return;
  }
  if (work.size() == 1) {
    std::vector<MsdFrame> stack;
    stack.reserve(256);
    RadixMsdSubRange(norm_keys, key_width, active.data(), active.size(),
                     out_base, tmp_base, work[0], stack);
    return;
  }
  std::sort(work.begin(), work.end(), [](const MsdFrame& a, const MsdFrame& b) {
    return (a.hi - a.lo) > (b.hi - b.lo);
  });
  std::vector<uint8_t> started(work.size(), 0);
  std::atomic<size_t> next{0};
  const size_t run_workers = std::min(workers, work.size());
  const Status par_st = RunParallelTasks(run_workers, [&](size_t) {
    std::vector<MsdFrame> stack;
    for (;;) {
      const size_t wi = next.fetch_add(1, std::memory_order_relaxed);
      if (wi >= work.size()) break;
      started[wi] = 1;
      RadixMsdSubRange(norm_keys, key_width, active.data(), active.size(),
                       out_base, tmp_base, work[wi], stack);
    }
  });
  if (!par_st.ok()) {
    std::vector<MsdFrame> stack;
    for (size_t wi = 0; wi < work.size(); ++wi) {
      if (started[wi] == 0) {
        started[wi] = 1;
        RadixMsdSubRange(norm_keys, key_width, active.data(), active.size(),
                         out_base, tmp_base, work[wi], stack);
      }
    }
  }
}

}  // namespace tinylamb::ooc
