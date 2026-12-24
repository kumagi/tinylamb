/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_TILE_VIEW_HPP
#define TINYLAMB_EXPRESSION_TILE_VIEW_HPP

#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/log_message.hpp"
#include "common/memory_budget.hpp"
#include "common/query_grant.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/lamb_facts.hpp"
#include "expression/phys_type.hpp"
#include "expression/selection_vector.hpp"
#include "expression/zone_map.hpp"
#include "page/row_position.hpp"
#include "type/collation.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {

// Forward-declared only so pipeline files never transitively include
// `expression/data_chunk.hpp` (Q10=B).
class DataChunk;
class Schema;
class TileArena;

// Number of 64-bit bitmap words covering `rows` bits (overflow-safe).
[[nodiscard]] constexpr size_t TileNullWords(uint32_t rows) noexcept {
  return (static_cast<size_t>(rows) + 63U) >> 6U;
}

// Type-erased, refcounted lifetime handle keeping borrowed buffers (frozen
// TileArena slabs, dictionaries, StringArenas, or TLCS block pins) alive for
// as long as any TileView referencing them survives.
class BufferPin {
 public:
  BufferPin() noexcept = default;
  explicit BufferPin(std::shared_ptr<const void> owner) noexcept
      : owner_(std::move(owner)) {}

  template <typename T>
  [[nodiscard]] static BufferPin Wrap(std::shared_ptr<T> owner) noexcept {
    return BufferPin(std::shared_ptr<const void>(std::move(owner)));
  }

  [[nodiscard]] explicit operator bool() const noexcept {
    return owner_ != nullptr;
  }
  [[nodiscard]] const void* Identity() const noexcept { return owner_.get(); }
  void Reset() noexcept { owner_.reset(); }

 private:
  std::shared_ptr<const void> owner_;
};

// Memory-accounting mode for TileArena (ADR-0003 / ADR-0004).
enum class TileArenaBilling : uint8_t {
  // Default: bill `grant` when non-null and limited, otherwise bill
  // `ProcessMemoryBudget::Global()` (`kQuery` pool). Matches LambStageArena.
  kGrantOrGlobal = 0,
  // Use ONLY when the owning container (e.g. a sink holding a GrantGuard) has
  // already reserved the exact memory and must not be double-charged.
  kExternallyAccounted = 1,
  // Transient 1-batch pipeline wire buffer (ADR-0004 §5, MB-5): slabs
  // <= kMaxRetainedSlabBytes stay unbilled; oversized wide-row slabs are
  // force-billed to kQuery so TotalUsed()/pressure see them until Reset().
  kWire = 2,
};

// L22: 64-byte-aligned, grant-billed slab allocator with 64-byte zeroed tail
// padding, uninitialized DPS (zero-initialized under MSan), rollback
// watermarks, destructor tracking for non-trivial arrays (Value[], ZoneMap[]),
// and `FreezeToPin()` to detach owned buffers into a `BufferPin`.
class TileArena {
 public:
  static constexpr size_t kDefaultInitialSlabBytes = size_t{16} << 10;
  static constexpr size_t kMaxRetainedSlabBytes = size_t{256} << 10;
  static constexpr size_t kMaxGrowthSlabBytes = size_t{1} << 20;

  struct Watermark {
    size_t slab_count{0};
    size_t active_slab{0};
    size_t offset{0};
    size_t dtor_count{0};
    constexpr bool operator==(const Watermark&) const noexcept = default;
  };

  // Binds to `OocQueryScope::CurrentScope()->Grant()` when active.
  TileArena();
  explicit TileArena(
      QueryMemoryGrant* grant,
      TileArenaBilling billing = TileArenaBilling::kGrantOrGlobal,
      size_t initial_slab_bytes = kDefaultInitialSlabBytes);
  TileArena(const TileArena&) = delete;
  TileArena& operator=(const TileArena&) = delete;
  TileArena(TileArena&& other) noexcept;
  TileArena& operator=(TileArena&& other) noexcept;
  ~TileArena() { ReleaseAll(); }

  // Allocates a 64B-aligned buffer of `payload_bytes` followed by at least
  // `kTileTailPadBytes` (64B) of zero-initialized tail padding. Returns
  // `nullptr` when `payload_bytes == 0`. `[0, payload_bytes)` is left
  // uninitialized unless `zero_payload` is true or MSan is enabled.
  [[nodiscard]] StatusOr<void*> AllocPadded(size_t payload_bytes,
                                            bool zero_payload = false) noexcept;

  template <typename T>
  [[nodiscard]] StatusOr<T*> AllocTypedPadded(
      size_t count, bool zero_payload = false) noexcept {
    static_assert(std::is_trivially_copyable_v<T>);
    static_assert(alignof(T) <= kTileAlignBytes);
    if (count == 0) return static_cast<T*>(nullptr);
    if (count > SIZE_MAX / sizeof(T)) {
      return Status(StatusCode::kTooBigData);
    }
    ASSIGN_OR_RETURN(void*, raw, AllocPadded(count * sizeof(T), zero_payload));
    return static_cast<T*>(raw);
  }

  // Allocates a 64B-aligned + 64B zero-padded null bitmap covering `rows` bits
  // (returns `nullptr` when `rows == 0`).
  [[nodiscard]] StatusOr<uint64_t*> AllocNullBitmap(
      uint32_t rows, bool zero_init = false) noexcept;

  // Returns a 64B-aligned + 64B zero-padded bitmap with bits `[0, rows)` set to
  // 1 and trailing bits `>= rows` set to 0 (`nullptr` when `rows == 0`).
  // Reuses a static constant buffer with zero allocation when
  // `rows == kDefaultVectorSize`.
  [[nodiscard]] StatusOr<const uint64_t*> AllocAllOnesBitmap(
      uint32_t rows) noexcept;

  // Copies `sv` into the arena without 64B per-string padding waste (returns
  // `""` for empty `sv`).
  [[nodiscard]] StatusOr<const char*> StoreBytes(std::string_view sv) noexcept;

  // Builds a zero-padded `StringSlice`, copying payloads > 12B into the arena.
  [[nodiscard]] StatusOr<StringSlice> StoreSlice(std::string_view sv) noexcept;

  // Allocates and default-constructs `count` `Value`s (or `ZoneMap`s),
  // registered for destruction on `Rewind`/`Reset`/`ReleaseAll`/pin drop.
  [[nodiscard]] StatusOr<Value*> AllocValues(uint32_t count) noexcept;
  [[nodiscard]] StatusOr<ZoneMap*> AllocZoneMaps(uint32_t count) noexcept;

  [[nodiscard]] Watermark Mark() const noexcept {
    return {slabs_.size(), active_slab_, offset_, dtors_.size()};
  }
  void Rewind(Watermark mark) noexcept;

  // Destroys tracked non-trivial objects, retains at most 1 slab (<= 256 KiB)
  // for zero-malloc per-tile reuse, and releases excess slabs back to the
  // grant/budget.
  void Reset() noexcept;

  // Releases every slab and all tracked charges.
  void ReleaseAll() noexcept;

  // Transfers ownership of all currently allocated slabs, tracked destructors,
  // and their exact grant/budget charge into a refcounted `BufferPin`, leaving
  // this arena empty and ready for reuse. Safe even if the pin is dropped after
  // `QueryMemoryGrant` is destroyed (via `LocalBatchCache::LifetimeAnchor`).
  // Strong guarantee: on `bad_alloc`, returns `kMemoryLimitExceeded` without
  // modifying this arena.
  [[nodiscard]] StatusOr<BufferPin> FreezeToPin() noexcept;

  [[nodiscard]] size_t ChargedBytes() const noexcept {
    return use_grant_ ? charge_.HeldBytes() : global_reserved_;
  }
  [[nodiscard]] size_t CapacityBytes() const noexcept;
  [[nodiscard]] size_t UsedBytes() const noexcept;
  [[nodiscard]] size_t SlabAllocCountForTest() const noexcept {
    return slab_alloc_count_;
  }
  void RecordWireBatch(uint32_t rows, size_t bytes) noexcept {
    last_wire_rows_ = rows;
    last_wire_bytes_ = bytes;
  }
  [[nodiscard]] size_t SuggestedWireRowCap(size_t max_rows,
                                           size_t cap_bytes) const noexcept {
    if (max_rows <= 1 || cap_bytes == 0 || last_wire_rows_ == 0 ||
        last_wire_bytes_ == 0) {
      return max_rows;
    }
    const size_t bytes_per_row =
        std::max<size_t>(1, last_wire_bytes_ / last_wire_rows_);
    return std::clamp<size_t>(cap_bytes / bytes_per_row, 1, max_rows);
  }
  [[nodiscard]] TileArenaBilling Billing() const noexcept { return billing_; }

 private:
  struct Slab {
    std::byte* data{nullptr};
    size_t capacity{0};
  };
  struct DtorRecord {
    void* ptr{nullptr};
    size_t count{0};
    void (*destroy)(void*, size_t) noexcept {nullptr};
  };
  struct FrozenOwner;

  [[nodiscard]] StatusOr<std::byte*> AllocRaw(size_t bytes,
                                              size_t align) noexcept;
  [[nodiscard]] bool TryCharge(size_t bytes) noexcept;
  void ReleaseCharge(size_t bytes) noexcept;
  void DestroyDtorsFrom(size_t keep) noexcept;
  void FreeSlabsFrom(size_t keep) noexcept;
  static void FreeSlabMemory(Slab slab) noexcept;
  static QueryMemoryGrant* CurrentGrant() noexcept;

  template <typename T>
  [[nodiscard]] StatusOr<T*> AllocNonTrivial(uint32_t count) noexcept;

  QueryMemoryGrant* grant_{nullptr};
  TileArenaBilling billing_{TileArenaBilling::kGrantOrGlobal};
  bool use_grant_{false};
  size_t initial_slab_bytes_{kDefaultInitialSlabBytes};
  QueryMemoryGrant::LocalBatchCache charge_;
  size_t global_reserved_{0};
  std::vector<Slab> slabs_;
  std::vector<DtorRecord> dtors_;
  size_t active_slab_{0};
  size_t offset_{0};
  size_t slab_alloc_count_{0};
  uint32_t last_wire_rows_{0};
  size_t last_wire_bytes_{0};
};

// Q10=B / U4b: the 6 canonical TileView column encodings.
enum class TileEncoding : uint8_t {
  kFlat = 0,   // data: T[phys_rows]
  kConst = 1,  // data: T[1] (nullptr when const_is_null)
  kDict = 2,   // data: codes[phys_rows] (u8/u16/u32); meta.dict.values: T[D]
  kRle = 3,    // data: run_values T[R]; meta.rle.run_ends: u32[R]
  kForBp = 4,  // data: packed unsigned deltas; val = base + unpack(first + i) *
               // stride
  kRowRef = 5,  // data: u32[phys_rows] or u64[phys_rows] into owner_id
};

struct TileDictMeta {
  const void* values{nullptr};  // Flat T[dict_size] matching `phys_type`.
  uint32_t dict_size{0};
  uint8_t code_bytes{1};   // 1 (u8), 2 (u16), or 4 (u32).
  bool ordered{false};     // True iff code order matches logical value order.
  bool ascii_only{false};  // True iff all string entries are 7-bit ASCII.
  uint64_t dict_id{0};
  uint64_t gen{0};
};

struct TileRleMeta {
  const uint32_t* run_ends{nullptr};  // Strictly increasing; last==phys_rows.
  const uint64_t* run_null_bm{
      nullptr};  // 1 bit/run (nullptr iff null_count==0).
  uint32_t run_count{0};
  uint64_t run_id{0};
};

struct TileForBpMeta {
  int64_t base{0};
  uint32_t first_row{0};
  uint32_t packed_bytes{0};
  uint8_t bit_width{0};   // 0..64 (0 => constant `base`, data may be nullptr).
  bool msb_first{false};  // false = LE; true = legacy MSB-first.
  bool fastlanes{false};  // VLDB'25 1024-value transposed LE (128 * bw bytes).
  uint64_t stride{1};     // Non-zero FOR stride: val = base + delta * stride.
};

struct TileRowRefMeta {
  uint32_t owner_id{0};
  uint8_t ref_bytes{4};  // 4 (u32) or 8 (u64).
};

// Trivially copyable, integer-slot column descriptor (no column names).
//
// Invariant (ALL 6 encodings, C9/L22):
//   - `null_bm` polarity is `1 = SQL NULL` (LSB-first, matching ColumnVector).
//   - `null_bm == nullptr <=> null_count == 0`.
//   - Trailing bits `>= phys_rows` in the final `uint64_t` word are 0.
//   - When `phys_rows == 0`, `null_count == 0` and `null_bm == nullptr`.
struct TileColumnView {
  const void* data{nullptr};
  const uint64_t* null_bm{nullptr};
  uint32_t phys_rows{0};
  uint32_t null_count{0};
  ValueType logical_type{ValueType::kNull};
  PhysType phys_type{};
  TileEncoding encoding{TileEncoding::kFlat};
  Collation collation{Collation::kNone};
  uint8_t precision{0};
  bool is_bool{false};
  bool is_json{false};
  bool is_heterogeneous{false};
  bool has_mixed_collation{false};
  bool const_is_null{false};
  ReprFacts repr{};
  union Meta {
    TileDictMeta dict;
    TileRleMeta rle;
    TileForBpMeta for_bp;
    TileRowRefMeta row_ref;
    constexpr Meta() noexcept : dict{} {}
  } meta{};

  [[nodiscard]] bool HasNulls() const noexcept { return null_bm != nullptr; }
  [[nodiscard]] bool IsAllNull() const noexcept {
    return phys_rows > 0 && null_count == phys_rows;
  }
  [[nodiscard]] bool IsUnsigned() const noexcept {
    return phys_type.is_unsigned;
  }
  [[nodiscard]] uint8_t Scale() const noexcept { return phys_type.scale; }
  [[nodiscard]] DecimalLayout GetDecimalLayout() const noexcept {
    return phys_type.ToDecimalLayout();
  }

  [[nodiscard]] bool IsNullPhysical(uint32_t phys_row) const noexcept {
    assert(phys_row < phys_rows);
    if (null_bm == nullptr) return false;
    return ((null_bm[phys_row >> 6U] >> (phys_row & 63U)) & 1ULL) != 0ULL;
  }

  template <typename T>
  [[nodiscard]] const T* As() const noexcept {
    return static_cast<const T*>(data);
  }

  [[nodiscard]] uint32_t DictCodeAt(uint32_t phys_row) const noexcept;
  [[nodiscard]] uint32_t RleRunIndex(uint32_t phys_row) const noexcept;
  [[nodiscard]] int64_t ForBpValueAt(uint32_t phys_row) const noexcept;

  // Cold/boundary cell materialization (not valid for unresolved kRowRef).
  [[nodiscard]] Value ValueAtPhysical(uint32_t phys_row) const;

  // Structural & L22 invariant check (verifies null_bm <=> null_count,
  // trailing bitmap bits, declared alignment, and encoding metadata bounds).
  [[nodiscard]] bool Valid() const noexcept;

  // Approximate payload + bitmap byte footprint (excludes shared external
  // string heap beyond inline/16B descriptors).
  [[nodiscard]] size_t EstimateBytes() const noexcept;

  // Canonical constructors preserving `null_bm == nullptr <=> null_count == 0`.
  [[nodiscard]] static StatusOr<TileColumnView> MakeConstNull(
      ValueType logical_type, PhysType phys_type, uint32_t phys_rows,
      TileArena& arena, AliasSetId alias_set = ReprFacts::kUnknownAliasSet);
  [[nodiscard]] static StatusOr<TileColumnView> MakeConstValue(
      const Value& value, uint32_t phys_rows, TileArena& arena,
      AliasSetId alias_set = ReprFacts::kUnknownAliasSet);
};
static_assert(std::is_trivially_copyable_v<TileColumnView>);

// L22: destination-passing-style (DPS) flat column writer over `TileArena`.
// Callers write `data[0..actual_rows)` (and `null_bm` if `may_have_nulls`),
// then call `Commit` (or `Abort` to rewind the arena watermark).
class TileColumnWriter {
 public:
  struct Options {
    Collation collation{Collation::kNone};
    uint8_t precision{0};
    bool is_bool{false};
    bool is_json{false};
    bool is_heterogeneous{false};
    bool has_mixed_collation{false};
    bool zero_null_bitmap{false};
    AliasSetId alias_set{ReprFacts::kUnknownAliasSet};
  };

  TileColumnWriter() noexcept = default;
  TileColumnWriter(const TileColumnWriter&) = delete;
  TileColumnWriter& operator=(const TileColumnWriter&) = delete;
  TileColumnWriter(TileColumnWriter&& other) noexcept;
  TileColumnWriter& operator=(TileColumnWriter&& other) noexcept;
  ~TileColumnWriter() = default;

  [[nodiscard]] static StatusOr<TileColumnWriter> BeginFlat(
      TileArena& arena, ValueType logical_type, PhysType phys_type,
      uint32_t max_rows, bool may_have_nulls) noexcept {
    return BeginFlat(arena, logical_type, phys_type, max_rows, may_have_nulls,
                     Options{});
  }
  [[nodiscard]] static StatusOr<TileColumnWriter> BeginFlat(
      TileArena& arena, ValueType logical_type, PhysType phys_type,
      uint32_t max_rows, bool may_have_nulls, const Options& opts) noexcept;

  [[nodiscard]] void* Data() const noexcept { return data_; }
  template <typename T>
  [[nodiscard]] T* DataAs() const noexcept {
    return static_cast<T*>(data_);
  }
  [[nodiscard]] uint64_t* NullBitmap() const noexcept { return null_bm_; }
  [[nodiscard]] bool Active() const noexcept { return active_; }

  // Publishes `actual_rows <= max_rows`. Masks trailing bits in the final
  // null-bitmap word, computes `null_count` via `std::popcount` when
  // `known_null_count` is omitted, clears `null_bm` to `nullptr` when
  // `null_count == 0`, zeroes NULL `StringSlice` lanes (so `slice_zero_padded`
  // holds), and populates `ReprFacts{alias_set, 64, 64, true}`.
  [[nodiscard]] TileColumnView Commit(
      uint32_t actual_rows,
      std::optional<uint32_t> known_null_count = std::nullopt) noexcept;

  // Idempotent rollback to the `BeginFlat` arena watermark.
  void Abort() noexcept;

 private:
  TileArena* arena_{nullptr};
  TileArena::Watermark mark_{};
  void* data_{nullptr};
  uint64_t* null_bm_{nullptr};
  uint32_t max_rows_{0};
  ValueType logical_type_{ValueType::kNull};
  PhysType phys_type_{};
  Options opts_{};
  bool active_{false};
};

// Q10=B: independent, integer-slot-bound columnar batch used inside the
// canonical pipeline runtime. Supports zero-column tiles (`ColumnCount() == 0`
// with `Size() > 0`), lazy `selection` vectors, optional `RowPosition`
// sideband, optional per-slot `ZoneMap*`, and shared `BufferPin` ownership.
class TileView {
 public:
  TileView() = default;

  // Clears columns, selection, positions, zone maps, and pins while retaining
  // small vector capacities.
  void Reset() noexcept;

  [[nodiscard]] uint32_t PhysicalSize() const noexcept { return phys_rows_; }
  [[nodiscard]] uint32_t Size() const noexcept {
    return selection_ != nullptr ? sel_count_ : phys_rows_;
  }
  [[nodiscard]] bool Empty() const noexcept { return Size() == 0; }
  [[nodiscard]] bool HasSelection() const noexcept {
    return selection_ != nullptr;
  }
  [[nodiscard]] const uint32_t* SelectionData() const noexcept {
    return selection_;
  }
  [[nodiscard]] std::span<const uint32_t> Selection() const noexcept {
    return selection_ != nullptr
               ? std::span<const uint32_t>(selection_, sel_count_)
               : std::span<const uint32_t>{};
  }
  [[nodiscard]] uint32_t MapRow(uint32_t logical_row) const noexcept {
    assert(logical_row < Size());
    return selection_ != nullptr ? selection_[logical_row] : logical_row;
  }
  [[nodiscard]] RowMapping Rows() const noexcept { return {0, selection_}; }

  // Integer-slot column access (no runtime column-name lookup).
  [[nodiscard]] size_t ColumnCount() const noexcept { return cols_.size(); }
  [[nodiscard]] const TileColumnView& Col(size_t slot) const noexcept {
    CHECK_MSG(slot < cols_.size(), "TileView::Col out of range");
    return cols_[slot];
  }
  [[nodiscard]] std::span<const TileColumnView> Columns() const noexcept {
    return cols_;
  }

  // Replaces `cols_` and `phys_rows_`, clearing `zone_maps_`, `selection_`, and
  // `positions_` while retaining existing `pins_` (call `Reset()` first when
  // reusing a `TileView` for unrelated backing buffers).
  void SetColumns(uint32_t phys_rows, std::vector<TileColumnView> cols);
  void SetColumn(size_t slot, TileColumnView col);
  // Zero-copy subset/reorder of columns (and aligned zone maps).
  void ProjectSlotsInPlace(std::span<const size_t> slots);
  [[nodiscard]] TileView Project(std::span<const size_t> slots) const;

  // Attaches physical row indices in `[0, PhysicalSize())` (or `kNullRowIndex`
  // for NULL-extended rows; `nullptr` clears the selection). Use
  // `SetEmptySelection()` (or `count == 0` with a non-null pointer) to
  // represent a 0-row filtered view without clearing `cols_`.
  void SetSelection(const uint32_t* phys_indices, uint32_t count) noexcept;
  void SetEmptySelection() noexcept {
    static constexpr uint32_t kEmptySel = 0;
    selection_ = &kEmptySel;
    sel_count_ = 0;
  }
  void ClearSelection() noexcept {
    selection_ = nullptr;
    sel_count_ = 0;
  }

  // Slices logical rows to `[offset, offset + count)`. Zero-copy when already
  // selected (or `offset == 0 && count == Size()`); otherwise allocates a
  // 64B-aligned selection vector in `arena`.
  [[nodiscard]] Status SliceInPlace(uint32_t offset, uint32_t count,
                                    TileArena& arena);

  // Optional tuple-identity sideband (indexed by physical row).
  [[nodiscard]] bool HasPositions() const noexcept {
    return positions_ != nullptr;
  }
  [[nodiscard]] const RowPosition* Positions() const noexcept {
    return positions_;
  }
  [[nodiscard]] const RowPosition& PositionAt(
      uint32_t logical_row) const noexcept;
  void SetPositions(const RowPosition* positions) noexcept {
    positions_ = positions;
  }

  // Optional per-slot ZoneMap (returns nullptr if absent or partial). When
  // `HasSelection()` is true, returned bounds/counts cover the underlying
  // physical rows (a sound superset for min/max); returns nullptr when
  // `zm->NullCount() == 0` and `selection_` contains `kNullRowIndex` so
  // outer-join NULL extension can never be treated as proven non-NULL.
  [[nodiscard]] const ZoneMap* ZoneMapAt(size_t slot) const noexcept;
  void SetZoneMaps(std::vector<const ZoneMap*> maps);

  // Lifetime pins (deduplicated by `Identity()` when non-empty).
  void AddPin(BufferPin pin);
  [[nodiscard]] std::span<const BufferPin> Pins() const noexcept {
    return pins_;
  }

  // Cold/boundary accessors (indexed by logical row).
  [[nodiscard]] bool IsNull(size_t slot, uint32_t logical_row) const noexcept;
  [[nodiscard]] Value ValueAt(size_t slot, uint32_t logical_row) const;
  [[nodiscard]] Row RowAt(uint32_t logical_row) const;

  // Flattens `col` (any encoding except unresolved `kRowRef`) for `count`
  // physical indices in `phys_selection` (`nullptr` = dense `0..count-1`;
  // `kNullRowIndex` emits SQL NULL for outer-join padding) into `arena`,
  // preserving L22 alignment/padding and `null_bm == nullptr <=>
  // null_count==0`. When `copy_strings` is true, >12B `StringSlice` payloads
  // are copied into `arena`; otherwise the caller must retain `col`'s backing
  // `BufferPin`s.
  [[nodiscard]] static StatusOr<TileColumnView> FlattenColumn(
      const TileColumnView& col, const uint32_t* phys_selection, uint32_t count,
      TileArena& arena, bool copy_strings = true,
      AliasSetId alias_set = ReprFacts::kUnknownAliasSet);

  // Like `FlattenColumn`, but preserves `TileEncoding::kDict` (`kSlice16`,
  // `dict_size > 0`, `code_bytes` in {1, 2, 4}) when `count > 0`, copying only
  // the `count`-row code array (and optional null bitmap). When `copy_strings`
  // is true, copies the `O(D)` dictionary entries into `arena` so the result
  // does not depend on `col`'s backing buffers; otherwise borrows
  // `col.meta.dict.values` and the caller must retain `col`'s `BufferPin`s.
  [[nodiscard]] static StatusOr<TileColumnView> GatherColumnPreservingDict(
      const TileColumnView& col, const uint32_t* phys_selection, uint32_t count,
      TileArena& arena, bool copy_strings = false);

  // Gathers `logical_rows` (indexed into `src`'s logical row space; supports
  // `kNullRowIndex` for NULL-extended outer-join rows) and optional column
  // subset `slots` (empty = all columns of `src`) into a dense `out` backed by
  // `arena`. Preserves `RowPosition`s when `src.HasPositions()` (invalid
  // `RowPosition{}` for `kNullRowIndex`). When `preserve_dict` is true,
  // `kDict` columns stay dictionary-encoded (`O(D)` copy when `copy_strings`
  // is true, zero-copy borrow + `src.Pins()` retention when false).
  [[nodiscard]] static Status GatherInto(const TileView& src,
                                         std::span<const uint32_t> logical_rows,
                                         TileArena& arena, TileView* out,
                                         std::span<const size_t> slots = {},
                                         bool copy_strings = true,
                                         bool preserve_dict = false);

  // Materializes `this` into a dense, flat (or dict-preserving when
  // `preserve_dict` is true) `out` backed by `arena`.
  [[nodiscard]] Status CompactInto(TileArena& arena, TileView* out,
                                   bool copy_strings = true,
                                   bool preserve_dict = false) const;

  [[nodiscard]] bool Valid() const noexcept;
  [[nodiscard]] size_t EstimateBytes() const noexcept;

 private:
  std::vector<TileColumnView> cols_;
  std::vector<const ZoneMap*> zone_maps_;
  std::vector<BufferPin> pins_;
  const uint32_t* selection_{nullptr};
  const RowPosition* positions_{nullptr};
  uint32_t phys_rows_{0};
  uint32_t sel_count_{0};
};

// Options for `TileViewFromDataChunk` (boundary adapter 1 of 2, Q10=B).
struct TileFromChunkOptions {
  // When true (default), copies >12B string payloads, boxed Values, and
  // ZoneMaps into `arena` so `out` does not depend on `src` staying alive or
  // unmutated (kDict8 string tables are retained via BufferPin without copying
  // string bytes). When false, `src` must outlive `out` unmutated; column
  // buffers are still copied into `arena` to guarantee L22 64B align + pad.
  bool copy_indirect_payloads{true};
  bool preserve_positions{true};
  bool preserve_zone_maps{true};
  bool preserve_selection{true};
  AliasSetId alias_set{ReprFacts::kUnknownAliasSet};
};

// Boundary adapter 1/2: converts a `DataChunk` into an L22-compliant `TileView`
// (64B-aligned + 64B zero-padded buffers, `null_bm == nullptr <=>
// null_count==0`, lossless across all `ValueType`s including zero-column
// chunks, `kConstant`, `kDict8`, `kInterval`, `kDec64`/`kDec128`,
// `ARRAY`/`STRUCT`/`JSON`/`VECTOR`, mixed-scale `NUMERIC`, mixed-collation, and
// heterogeneous columns).
[[nodiscard]] Status TileViewFromDataChunk(
    const DataChunk& src, TileArena& arena, TileView* out,
    const TileFromChunkOptions& opts = {});

// Boundary adapter 2/2: materializes a `TileView` (any of `kFlat`, `kConst`,
// `kDict`, `kRle`, `kForBp`, plus optional `selection` and `RowPosition`s)
// into `out`. When `schema != nullptr`, initializes `out`'s column names from
// `schema`. Returns `kInvalidArgument` on unresolved `kRowRef` or invalid tile.
[[nodiscard]] Status MaterializeTileToDataChunk(
    const TileView& tile, DataChunk* out, const Schema* schema = nullptr,
    bool populate_zone_maps = false);

// Returns a monotonically increasing non-zero process-wide dictionary ID for
// transiently materialized `TileEncoding::kDict` columns.
[[nodiscard]] uint64_t NextTileDictId() noexcept;

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_TILE_VIEW_HPP
