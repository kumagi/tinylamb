/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tier_c0.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#elif defined(__ARM_NEON) || defined(__ARM_NEON__)
#include <arm_neon.h>
#endif

#include "common/platform/endian.hpp"
#include "common/runtime_filter.hpp"
#include "common/string_util.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/lamb_numeric.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/numeric_cast.hpp"
#include "expression/op_traits.hpp"
#include "expression/phys_type.hpp"
#include "expression/selection_vector.hpp"
#include "expression/stage_opt.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr uint32_t kWordLanes = 64;
constexpr size_t kInlineScratchBytes = size_t{16} << 10;
constexpr uint64_t kF64SignMask = 0x8000000000000000ULL;
constexpr uint64_t kF64MagMask = 0x7fffffffffffffffULL;
constexpr uint64_t kF64InfBits = 0x7ff0000000000000ULL;

// CAST(INT64 AS DATE) validates via TryFormatDateDays, rejecting year <= 0
// (days < 0001-01-01 == -719162), strictly tighter than kDateMinDays.
constexpr int64_t kCastDateMinDays = -719162;
static_assert(std::chrono::sys_days{std::chrono::year{1} /
                                    std::chrono::January / 1}
                  .time_since_epoch()
                  .count() == kCastDateMinDays);

[[nodiscard]] constexpr uint64_t LowBits(uint32_t n) noexcept {
  return n >= kWordLanes ? ~uint64_t{0} : ((uint64_t{1} << n) - 1ULL);
}

[[nodiscard]] constexpr size_t AlignUp(size_t v, size_t align) noexcept {
  return (v + (align - 1U)) & ~(align - 1U);
}

[[nodiscard]] constexpr bool IsFiniteF64Bits(uint64_t bits) noexcept {
  return (bits & kF64InfBits) != kF64InfBits;
}

[[nodiscard]] constexpr bool IsInfF64Bits(uint64_t bits) noexcept {
  return (bits & kF64MagMask) == kF64InfBits;
}

[[nodiscard]] constexpr bool IsNanF64Bits(uint64_t bits) noexcept {
  return (bits & kF64MagMask) > kF64InfBits;
}

[[nodiscard]] inline bool IsFatalStatus(const Status& status) noexcept {
  return MustAbortEvaluation(status) ||
         status.GetCode() == StatusCode::kCorrupt;
}

[[nodiscard]] inline bool IsFatalCode(StatusCode code) noexcept {
  return code == StatusCode::kQueryCanceled ||
         code == StatusCode::kMemoryLimitExceeded ||
         code == StatusCode::kTooBigData || code == StatusCode::kNoSpace ||
         code == StatusCode::kCorrupt;
}

[[nodiscard]] inline bool BitmapBit(const uint64_t* bm, uint64_t idx) noexcept {
  return bm != nullptr && ((bm[idx >> 6U] >> (idx & 63U)) & 1ULL) != 0ULL;
}

[[nodiscard]] inline uint64_t LoadBitmapSlice(const uint64_t* bm,
                                              uint64_t start,
                                              uint32_t len) noexcept {
  if (bm == nullptr || len == 0U) return 0ULL;
  const uint64_t wi = start >> 6U;
  const auto bo = static_cast<uint32_t>(start & 63U);
  uint64_t bits = bm[wi] >> bo;
  if (bo != 0U && bo + len > kWordLanes) {
    bits |= bm[wi + 1U] << (kWordLanes - bo);
  }
  return bits & LowBits(len);
}

// Appends `len` (1..64) null bits (already masked to LowBits(len)) at `pos`,
// flushing completed 64-bit words directly to `dst` without reading it.
inline void AppendNullBits(uint64_t* dst, uint64_t& pending, uint64_t pos,
                           uint64_t null_bits, uint32_t len) noexcept {
  if (len == 0U) return;
  const auto bo = static_cast<uint32_t>(pos & 63U);
  if (bo == 0U) {
    if (len == kWordLanes) {
      dst[pos >> 6U] = null_bits;
      pending = 0ULL;
    } else {
      pending = null_bits;
    }
    return;
  }
  const uint64_t merged = pending | (null_bits << bo);
  if (bo + len >= kWordLanes) {
    dst[pos >> 6U] = merged;
    pending = null_bits >> (kWordLanes - bo);
  } else {
    pending = merged;
  }
}

inline void AppendNullBit(uint64_t* dst, uint64_t& pending, uint64_t pos,
                          bool is_null) noexcept {
  const auto bo = static_cast<uint32_t>(pos & 63U);
  if (is_null) pending |= (uint64_t{1} << bo);
  if (bo == 63U) {
    dst[pos >> 6U] = pending;
    pending = 0ULL;
  }
}

template <class Fn>
inline void ForEachBit(uint64_t mask,
                       Fn&& fn) noexcept(noexcept(fn(uint32_t{0}))) {
  while (mask != 0ULL) {
    const auto lane = static_cast<uint32_t>(std::countr_zero(mask));
    fn(lane);
    mask &= mask - 1ULL;
  }
}

struct SliceLane {
  std::string_view view{};
  // Non-null when `view` is backed by a live StringSlice descriptor in an
  // input column or LambStageArena (lets RunStageTierC0 avoid extra Borrow()).
  const StringSlice* desc{nullptr};
};
static_assert(std::is_trivially_copyable_v<SliceLane>);
static_assert(std::is_trivially_copyable_v<Numeric128>);
static_assert(alignof(SliceLane) <= kTileAlignBytes);
static_assert(alignof(Numeric128) <= kTileAlignBytes);

struct DerivedEntry {
  uint64_t key{0};
  uint32_t slot{0};
};
static_assert(std::is_trivially_copyable_v<DerivedEntry>);

// 3-plane SSA slot for up to `lane_cap` (1 or 64) lanes.
struct Slot {
  uint64_t null_mask{0};
  uint64_t err_mask{0};
  uint64_t mask_bits{0};  // Used when inst.kind == kMask.
  void* data{nullptr};

  [[nodiscard]] int64_t* I64() const noexcept {
    return static_cast<int64_t*>(data);
  }
  [[nodiscard]] SliceLane* Slice() const noexcept {
    return static_cast<SliceLane*>(data);
  }
  [[nodiscard]] Numeric128* Num() const noexcept {
    return static_cast<Numeric128*>(data);
  }
};
static_assert(std::is_trivially_copyable_v<Slot>);

// Precomputed layout & metadata for one LambScalar frame inside a shared,
// grant-accounted scratch buffer (re-bound per frame, zero per-tile alloc).
struct FrameLayout {
  size_t total_bytes{0};
  size_t derived_count{0};
  bool has_sc{false};
  bool has_explicit_roots{false};
};

[[nodiscard]] size_t PayloadElemBytes(const LambScalar::Inst& inst) noexcept {
  if (!LambScalar::IsValueKind(inst.kind) ||
      inst.kind == LambScalar::Kind::kNull) {
    return 0;
  }
  if (LambScalar::FixedWidth(inst.type)) return sizeof(int64_t);
  if (LambScalar::SliceInput(inst.type)) return sizeof(SliceLane);
  if (inst.type == ValueType::kNumeric) return sizeof(Numeric128);
  return 0;
}

constexpr size_t kScalarPayloadAlign =
    std::max({alignof(int64_t), alignof(SliceLane), alignof(Numeric128)});
static_assert(kScalarPayloadAlign <= kTileAlignBytes);

[[nodiscard]] bool ComputeFrameLayout(const LambScalar& program,
                                      uint32_t lane_cap,
                                      FrameLayout* out) noexcept {
  const size_t n = program.code.size();
  const size_t payload_align =
      lane_cap == kWordLanes ? kTileAlignBytes : kScalarPayloadAlign;
  size_t off = 0;
  auto add = [&](size_t bytes, size_t align) noexcept -> bool {
    if (bytes == 0) return true;
    if (off > SIZE_MAX - (align - 1U)) return false;
    const size_t aligned = AlignUp(off, align);
    if (bytes > SIZE_MAX - aligned) return false;
    off = aligned + bytes;
    return true;
  };
  if (n > SIZE_MAX / sizeof(Slot) || !add(n * sizeof(Slot), alignof(Slot))) {
    return false;
  }
  const bool has_sc = program.HasShortCircuit();
  const bool track_roots = has_sc && !program.outputs.empty();
  if (track_roots && !add(n, 1U)) return false;
  size_t derived_count = 0;
  if (program.num_derived > 0) {
    for (const auto& inst : program.code) {
      if (inst.kind == LambScalar::Kind::kDerivedFrame) ++derived_count;
    }
    if (derived_count > SIZE_MAX / sizeof(DerivedEntry) ||
        !add(derived_count * sizeof(DerivedEntry), alignof(DerivedEntry))) {
      return false;
    }
  }
  for (const auto& inst : program.code) {
    const size_t elem = PayloadElemBytes(inst);
    if (elem == 0) continue;
    if (elem > SIZE_MAX / lane_cap || !add(elem * lane_cap, payload_align)) {
      return false;
    }
  }
  *out = FrameLayout{off, derived_count, has_sc, track_roots};
  return true;
}

struct BoundScratch {
  Slot* slots{nullptr};
  const uint8_t* is_root{nullptr};
  const DerivedEntry* derived{nullptr};
  size_t derived_count{0};
  bool has_sc{false};

  [[nodiscard]] std::optional<uint32_t> FindDerived(
      LambScalar::DerivedKind dk, uint32_t src_slot) const noexcept {
    if (derived_count == 0) return std::nullopt;
    const uint64_t key = LambScalar::DerivedUseKey(dk, src_slot);
    for (size_t i = 0; i < derived_count; ++i) {
      if (derived[i].key == key) return derived[i].slot;
    }
    return std::nullopt;
  }
};

[[nodiscard]] BoundScratch BindFrameScratch(const LambScalar& program,
                                            uint32_t lane_cap,
                                            std::byte* base) noexcept {
  const size_t n = program.code.size();
  const size_t payload_align =
      lane_cap == kWordLanes ? kTileAlignBytes : kScalarPayloadAlign;
  size_t off = 0;
  auto take = [&](size_t bytes, size_t align) noexcept -> void* {
    if (bytes == 0) return nullptr;
    off = AlignUp(off, align);
    void* p = base + off;
    off += bytes;
    return p;
  };
  BoundScratch bs;
  bs.slots = static_cast<Slot*>(take(n * sizeof(Slot), alignof(Slot)));
  bs.has_sc = program.HasShortCircuit();
  if (bs.has_sc && !program.outputs.empty()) {
    auto* roots = static_cast<uint8_t*>(take(n, 1U));
    std::memset(roots, 0, n);
    for (const uint32_t r : program.outputs) roots[r] = 1U;
    bs.is_root = roots;
  }
  if (program.num_derived > 0) {
    size_t dc = 0;
    for (const auto& inst : program.code) {
      if (inst.kind == LambScalar::Kind::kDerivedFrame) ++dc;
    }
    if (dc > 0) {
      auto* entries = static_cast<DerivedEntry*>(
          take(dc * sizeof(DerivedEntry), alignof(DerivedEntry)));
      size_t k = 0;
      for (const auto& inst : program.code) {
        if (inst.kind == LambScalar::Kind::kDerivedFrame) {
          entries[k++] = DerivedEntry{
              LambScalar::DerivedUseKey(inst.GetDerivedKind(), inst.rhs),
              inst.lhs};
        }
      }
      bs.derived = entries;
      bs.derived_count = dc;
    }
  }
  for (size_t i = 0; i < n; ++i) {
    const size_t elem = PayloadElemBytes(program.code[i]);
    bs.slots[i] =
        Slot{0ULL, 0ULL, 0ULL,
             elem == 0 ? nullptr : take(elem * lane_cap, payload_align)};
  }
  return bs;
}

// Small stack-first, TileArena-backed (QueryMemoryGrant-accounted) scratch.
class ScratchBuffer {
 public:
  [[nodiscard]] StatusOr<std::byte*> Acquire(size_t bytes) noexcept {
    if (bytes <= sizeof(inline_buf_)) return inline_buf_;
    if (!arena_.has_value()) {
      try {
        arena_.emplace();
      } catch (...) {
        return Status(StatusCode::kMemoryLimitExceeded);
      }
    }
    ASSIGN_OR_RETURN(void*, raw, arena_->AllocPadded(bytes, false));
    return static_cast<std::byte*>(raw);
  }

 private:
  alignas(kTileAlignBytes) std::byte inline_buf_[kInlineScratchBytes];
  std::optional<TileArena> arena_;
};

class ArenaRollbackGuard {
 public:
  explicit ArenaRollbackGuard(TileArena& arena) noexcept
      : arena_(&arena), mark_(arena.Mark()) {}
  ArenaRollbackGuard(const ArenaRollbackGuard&) = delete;
  ArenaRollbackGuard& operator=(const ArenaRollbackGuard&) = delete;
  ~ArenaRollbackGuard() noexcept {
    if (arena_ != nullptr) arena_->Rewind(mark_);
  }
  void Commit() noexcept { arena_ = nullptr; }

 private:
  TileArena* arena_;
  TileArena::Watermark mark_;
};

struct FrameInputSource {
  // Exactly one mode is active: `tile != nullptr` for ExecuteStageTierC0,
  // otherwise `raw_inputs` for RunStageTierC0.
  const TileView* tile{nullptr};
  std::span<const size_t> tile_slots{};
  const LambScalar::Input* raw_inputs{nullptr};
  std::span<const LambScalar::DecimalInput> decimals{};
  const int64_t* literals{nullptr};
  const uint32_t* selection{nullptr};
};

struct EvalOutcome {
  // Uncatchable abort (fatal error or deferred replay request).
  bool abort{false};
  bool is_fatal{false};  // True => `abort_code` is a fatal StatusCode.
  StatusCode abort_code{StatusCode::kSuccess};
  uint32_t abort_lane{kWordLanes};
  // Side-effect-free replay lanes (e.g. kDivMagicI64 kDerivedErrReplay).
  uint64_t replay_mask{0};
  // Earliest catchable-turned-uncaught SQL error code observed in this frame.
  StatusCode sql_err_code{StatusCode::kInvalidArgument};
  bool arena_dirty{false};
};

inline void RecordFatal(EvalOutcome& out, LambStageArena* arena,
                        StatusCode code, uint32_t lane) noexcept {
  if (arena != nullptr && IsFatalCode(code)) {
    arena->RecordFailure(code);
  }
  out.abort = true;
  out.is_fatal = true;
  out.abort_code = code;
  out.abort_lane = lane;
}

inline void RecordReplay(EvalOutcome& out, uint32_t lane) noexcept {
  out.abort = true;
  out.is_fatal = false;
  out.abort_code = StatusCode::kRuntimeError;
  out.abort_lane = lane;
}

[[nodiscard]] int64_t ReadIntElement(const void* base, size_t idx,
                                     PhysType pt) noexcept {
  using enum PhysTypeKind;
  switch (pt.kind) {
    case kI1:
      return static_cast<const uint8_t*>(base)[idx] != 0 ? 1 : 0;
    case kI8:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint8_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int8_t*>(base)[idx]);
    case kI16:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint16_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int16_t*>(base)[idx]);
    case kI32:
      return pt.is_unsigned
                 ? static_cast<int64_t>(static_cast<const uint32_t*>(base)[idx])
                 : static_cast<int64_t>(static_cast<const int32_t*>(base)[idx]);
    case kI64:
    case kDec64:
      return static_cast<const int64_t*>(base)[idx];
    default:
      return 0;
  }
}

[[nodiscard]] bool IsTileColumnCompatible(const TileColumnView& col,
                                          ValueType expected) noexcept {
  if (col.encoding == TileEncoding::kRowRef ||
      col.phys_type.kind == PhysTypeKind::kRowRef ||
      col.phys_type.kind == PhysTypeKind::kToken ||
      col.phys_type.kind == PhysTypeKind::kDictCode) {
    return false;
  }
  if (col.is_heterogeneous || col.has_mixed_collation || col.is_json) {
    return false;
  }
  if (col.logical_type == ValueType::kVarChar &&
      col.collation != Collation::kNone) {
    return false;
  }
  const bool all_null_repr =
      col.phys_type.kind == PhysTypeKind::kNull ||
      (col.encoding == TileEncoding::kConst && col.const_is_null);
  if (all_null_repr) {
    return col.logical_type == ValueType::kNull || col.logical_type == expected;
  }
  if (col.logical_type != expected) return false;
  using enum PhysTypeKind;
  const PhysTypeKind pk = col.phys_type.kind;
  if (pk == kBoxedValue) return true;
  switch (expected) {
    case ValueType::kInt64:
      if (pk == kI64) return !col.phys_type.is_unsigned;
      return pk == kI1 || pk == kI8 || pk == kI16 || pk == kI32;
    case ValueType::kDate:
    case ValueType::kTime:
      if (pk == kI64) return !col.phys_type.is_unsigned;
      return pk == kI8 || pk == kI16 || pk == kI32;
    case ValueType::kDouble:
      return pk == kF64;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return pk == kSlice16;
    case ValueType::kNumeric:
      if (pk == kDec64 || pk == kDec128) {
        return col.phys_type.scale <= Numeric128::kMaxNumericScale;
      }
      if (pk == kI128) {
        return col.phys_type.scale == kUnspecifiedDecimalScale ||
               col.phys_type.scale <= Numeric128::kMaxScale;
      }
      return false;
    default:
      return false;
  }
}

[[nodiscard]] bool ReadBoxedCell(const Value& cell, ValueType expected,
                                 Slot& dst, uint32_t lane,
                                 uint64_t& null_mask) noexcept {
  if (cell.IsNull()) {
    null_mask |= (uint64_t{1} << lane);
    return true;
  }
  if (cell.type != expected) return false;
  switch (expected) {
    case ValueType::kInt64:
      if (cell.IsUnsigned() || cell.Collation() == 4) return false;
      dst.I64()[lane] = cell.value.int_value;
      return true;
    case ValueType::kDate:
      dst.I64()[lane] = cell.DateDays();
      return true;
    case ValueType::kTime:
      dst.I64()[lane] = cell.AsTimeNanos();
      return true;
    case ValueType::kDouble:
      dst.I64()[lane] = std::bit_cast<int64_t>(cell.value.double_value);
      return true;
    case ValueType::kVarChar:
      if (cell.IsJson() || CollationOf(cell) != Collation::kNone) return false;
      dst.Slice()[lane] = SliceLane{cell.value.varchar_value, nullptr};
      return true;
    case ValueType::kBytes:
      if (cell.IsVector()) return false;
      dst.Slice()[lane] = SliceLane{cell.value.varchar_value, nullptr};
      return true;
    case ValueType::kNumeric:
      if (!cell.IsNumeric()) return false;
      dst.Num()[lane] = cell.AsNumeric();
      return true;
    default:
      return false;
  }
}

// S5: selects contiguous bulk memcpy vs per-lane indexed load for dense flat
// 8-byte inputs. Bulk copy is restricted to micro-tiles with zero NULL slots
// (`raw_nm == 0`) because TileView permits uninitialized bytes in NULL slots.
void LoadFlatI64Slice(const void* data, const uint64_t* null_bm,
                      uint64_t mt_begin, uint32_t mt_len, uint64_t active,
                      Slot& dst) noexcept {
  const uint64_t raw_nm = LoadBitmapSlice(null_bm, mt_begin, mt_len);
  const uint64_t nm = raw_nm & active;
  dst.null_mask = nm;
  const uint64_t nn = active & ~nm;
  if (nn == 0ULL) return;
  const auto* src =
      static_cast<const std::byte*>(data) + mt_begin * sizeof(int64_t);
  int64_t* out = dst.I64();
  const double density =
      static_cast<double>(std::popcount(nn)) / static_cast<double>(mt_len);
  if (ChooseLoadStrategy(/*is_flat_initialized_inbounds=*/raw_nm == 0ULL,
                         sizeof(int64_t),
                         density) == LoadStrategy::kContiguousBulk) {
    std::memcpy(out, src, static_cast<size_t>(mt_len) * sizeof(int64_t));
  } else {
    ForEachBit(nn, [&](uint32_t l) noexcept {
      std::memcpy(&out[l], src + static_cast<size_t>(l) * sizeof(int64_t),
                  sizeof(int64_t));
    });
  }
}

[[nodiscard]] bool LoadTileInput(const TileColumnView& col, ValueType expected,
                                 const uint32_t* sel, uint64_t mt_begin,
                                 uint32_t mt_len, uint64_t active,
                                 uint64_t uncaught_err, Slot& dst,
                                 LambStageArena* arena,
                                 EvalOutcome& outcome) noexcept {
  dst.err_mask = 0ULL;
  if (col.phys_type.kind == PhysTypeKind::kNull ||
      (col.encoding == TileEncoding::kConst && col.const_is_null) ||
      col.IsAllNull()) {
    dst.null_mask = active;
    return true;
  }

  // Dense flat 8-byte fast path (INT64/DATE/TIME/DOUBLE).
  if (sel == nullptr && col.encoding == TileEncoding::kFlat &&
      (col.phys_type.kind == PhysTypeKind::kI64 ||
       col.phys_type.kind == PhysTypeKind::kF64)) {
    LoadFlatI64Slice(col.data, col.null_bm, mt_begin, mt_len, active, dst);
    return true;
  }

  // Guard boxed/numeric cells against uncaught prior SQL errors on the same
  // lane so a corrupt cell cannot shadow an earlier SQL error.
  const bool may_corrupt = col.phys_type.kind == PhysTypeKind::kBoxedValue;
  const uint64_t read_mask = may_corrupt ? (active & ~uncaught_err) : active;
  uint64_t nm = active & ~read_mask;

  auto read_elem = [&](const void* base, size_t idx,
                       uint32_t lane) noexcept -> bool {
    const PhysTypeKind pk = col.phys_type.kind;
    if (pk == PhysTypeKind::kBoxedValue) {
      if (!ReadBoxedCell(static_cast<const Value*>(base)[idx], expected, dst,
                         lane, nm)) {
        RecordFatal(outcome, arena, StatusCode::kCorrupt, lane);
        return false;
      }
      return true;
    }
    switch (expected) {
      case ValueType::kInt64:
      case ValueType::kDate:
      case ValueType::kTime:
        dst.I64()[lane] = ReadIntElement(base, idx, col.phys_type);
        return true;
      case ValueType::kDouble:
        dst.I64()[lane] =
            std::bit_cast<int64_t>(static_cast<const double*>(base)[idx]);
        return true;
      case ValueType::kVarChar:
      case ValueType::kBytes: {
        const StringSlice& s = static_cast<const StringSlice*>(base)[idx];
        dst.Slice()[lane] = SliceLane{s.View(), &s};
        return true;
      }
      case ValueType::kNumeric:
        if (pk == PhysTypeKind::kDec64) {
          dst.Num()[lane] = Decimal64ToNumeric(
              static_cast<const int64_t*>(base)[idx], col.phys_type.scale);
        } else if (pk == PhysTypeKind::kDec128) {
          dst.Num()[lane] =
              static_cast<const Decimal128Bits*>(base)[idx].ToNumeric(
                  col.phys_type.scale);
        } else {
          const uint8_t sc = col.phys_type.scale == kUnspecifiedDecimalScale
                                 ? uint8_t{0}
                                 : col.phys_type.scale;
          dst.Num()[lane] =
              static_cast<const Decimal128Bits*>(base)[idx].ToNumeric(sc);
        }
        return true;
      default:
        RecordFatal(outcome, arena, StatusCode::kCorrupt, lane);
        return false;
    }
  };

  if (col.encoding == TileEncoding::kConst) {
    uint64_t m = read_mask;
    while (m != 0ULL) {
      const auto l = static_cast<uint32_t>(std::countr_zero(m));
      m &= m - 1ULL;
      if (sel != nullptr && sel[mt_begin + l] == kNullRowIndex) {
        nm |= (uint64_t{1} << l);
        continue;
      }
      if (!read_elem(col.data, 0U, l)) return false;
    }
    dst.null_mask = nm;
    return true;
  }

  uint32_t rle_cursor = UINT32_MAX;
  uint64_t m = read_mask;
  while (m != 0ULL) {
    const auto l = static_cast<uint32_t>(std::countr_zero(m));
    m &= m - 1ULL;
    const uint32_t pr = sel != nullptr ? sel[mt_begin + l]
                                       : static_cast<uint32_t>(mt_begin + l);
    if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
      nm |= (uint64_t{1} << l);
      continue;
    }
    switch (col.encoding) {
      case TileEncoding::kFlat:
        if (!read_elem(col.data, pr, l)) return false;
        break;
      case TileEncoding::kDict:
        if (!read_elem(col.meta.dict.values, col.DictCodeAt(pr), l)) {
          return false;
        }
        break;
      case TileEncoding::kRle: {
        uint32_t run = 0;
        if (sel == nullptr) {
          if (rle_cursor == UINT32_MAX) {
            rle_cursor = col.RleRunIndex(pr);
          } else {
            while (pr >= col.meta.rle.run_ends[rle_cursor]) ++rle_cursor;
          }
          run = rle_cursor;
        } else {
          run = col.RleRunIndex(pr);
        }
        if (!read_elem(col.data, run, l)) return false;
        break;
      }
      case TileEncoding::kForBp: {
        const int64_t v = col.ForBpValueAt(pr);
        if (expected == ValueType::kNumeric) {
          dst.Num()[l] = Decimal64ToNumeric(v, col.phys_type.scale);
        } else {
          dst.I64()[l] = v;
        }
        break;
      }
      case TileEncoding::kConst:
      case TileEncoding::kRowRef:
        RecordFatal(outcome, arena, StatusCode::kCorrupt, l);
        return false;
    }
  }
  dst.null_mask = nm;
  return true;
}

[[nodiscard]] bool LoadRawInput(const LambScalar::Input& in,
                                LambScalar::DecimalInput dec,
                                ValueType expected, const uint32_t* sel,
                                uint64_t mt_begin, uint32_t mt_len,
                                uint64_t active, uint64_t uncaught_err,
                                Slot& dst, LambStageArena* arena,
                                EvalOutcome& outcome) noexcept {
  dst.err_mask = 0ULL;
  if (sel == nullptr && in.values != nullptr &&
      LambScalar::FixedWidth(expected)) {
    LoadFlatI64Slice(in.values, in.nulls, mt_begin, mt_len, active, dst);
    return true;
  }

  const bool guard_uncaught =
      expected == ValueType::kNumeric || in.values == nullptr;
  const uint64_t read_mask = guard_uncaught ? (active & ~uncaught_err) : active;
  uint64_t nm = active & ~read_mask;
  uint64_t m = read_mask;
  while (m != 0ULL) {
    const auto l = static_cast<uint32_t>(std::countr_zero(m));
    m &= m - 1ULL;
    uint64_t pr = mt_begin + l;
    if (sel != nullptr) {
      const uint32_t mapped = sel[pr];
      if (mapped == kNullRowIndex) {
        nm |= (uint64_t{1} << l);
        continue;
      }
      pr = mapped;
    }
    if (BitmapBit(in.nulls, pr)) {
      nm |= (uint64_t{1} << l);
      continue;
    }
    if (in.values == nullptr) {
      RecordFatal(outcome, arena, StatusCode::kCorrupt, l);
      return false;
    }
    if (LambScalar::FixedWidth(expected)) {
      std::memcpy(
          &dst.I64()[l],
          static_cast<const std::byte*>(in.values) + pr * sizeof(int64_t),
          sizeof(int64_t));
    } else if (LambScalar::SliceInput(expected)) {
      const StringSlice* s = &static_cast<const StringSlice*>(in.values)[pr];
      dst.Slice()[l] = SliceLane{s->View(), s};
    } else {
      if (dec.layout == DecimalLayout::kDec64) {
        dst.Num()[l] = Decimal64ToNumeric(
            static_cast<const int64_t*>(in.values)[pr], dec.scale);
      } else if (dec.layout == DecimalLayout::kDec128) {
        dst.Num()[l] =
            static_cast<const Decimal128Bits*>(in.values)[pr].ToNumeric(
                dec.scale);
      } else {
        const Value& cell = static_cast<const Value*>(in.values)[pr];
        if (!cell.IsNumeric()) {
          RecordFatal(outcome, arena, StatusCode::kCorrupt, l);
          return false;
        }
        dst.Num()[l] = cell.AsNumeric();
      }
    }
  }
  dst.null_mask = nm;
  return true;
}

[[nodiscard]] inline double LaneAsDouble(const Slot& s, ValueType type,
                                         uint32_t lane) noexcept {
  const int64_t bits = s.I64()[lane];
  return type == ValueType::kDouble ? std::bit_cast<double>(bits)
                                    : static_cast<double>(bits);
}

inline void CopySlotLanes(Slot& dst, ValueType dst_type, const Slot& src,
                          ValueType src_type, uint64_t mask) noexcept {
  if (mask == 0ULL) return;
  if (LambScalar::FixedWidth(dst_type)) {
    int64_t* d = dst.I64();
    const int64_t* s = src.I64();
    if (dst_type == ValueType::kDouble && src_type != ValueType::kDouble) {
      ForEachBit(mask, [&](uint32_t l) noexcept {
        d[l] = std::bit_cast<int64_t>(static_cast<double>(s[l]));
      });
    } else {
      ForEachBit(mask, [&](uint32_t l) noexcept { d[l] = s[l]; });
    }
  } else if (LambScalar::SliceInput(dst_type)) {
    SliceLane* d = dst.Slice();
    const SliceLane* s = src.Slice();
    ForEachBit(mask, [&](uint32_t l) noexcept { d[l] = s[l]; });
  } else {
    Numeric128* d = dst.Num();
    const Numeric128* s = src.Num();
    ForEachBit(mask, [&](uint32_t l) noexcept { d[l] = s[l]; });
  }
}

[[nodiscard]] inline int64_t ExtractDatePart(ScalarFunctionId part,
                                             int64_t safe_days) noexcept {
  using enum ScalarFunctionId;
  if (LambScalar::IsTimeClockPart(part)) {
    return 0;
  }
  constexpr uint32_t kWeekShift =
      static_cast<uint32_t>(((-kDateMinDays + 6) / 7) * 7);
  auto weekday = [safe_days](uint32_t epoch) noexcept -> uint32_t {
    const uint32_t x = static_cast<uint32_t>(safe_days) + kWeekShift + epoch;
    const uint32_t q =
        static_cast<uint32_t>((uint64_t{x} * 613566757ULL) >> 32U);
    return x - q * 7U;
  };
  if (part == kExtractDayofweek || part == kExtractWeekday) {
    return static_cast<int64_t>(weekday(part == kExtractDayofweek ? 4U : 3U) +
                                1U);
  }
  const bool iso = part == kExtractIsoyear || part == kExtractIsoweek;
  const int64_t days =
      iso ? (safe_days + 3 - static_cast<int64_t>(weekday(3U))) : safe_days;
  // Neri-Schneider (2022) u32 mulhi civil_from_days: zero divisions across
  // [kDateMinDays - 3, kDateMaxDays + 3].
  const uint32_t r0 = static_cast<uint32_t>(days) + 11238452U;
  const uint32_t n1 = (r0 << 2U) + 3U;
  const uint32_t q1 =
      static_cast<uint32_t>((uint64_t{n1} * 963315389ULL) >> 47U);
  const uint32_t r1 = n1 - q1 * 146097U;
  const uint32_t n2 = r1 | 3U;
  const uint32_t q2 = static_cast<uint32_t>((uint64_t{n2} * 2939745ULL) >> 32U);
  const uint32_t r2 = n2 - q2 * 1461U;
  const uint32_t doy_mar = r2 >> 2U;
  const uint32_t n3 = doy_mar * 2141U + 197913U;
  const uint32_t m_mar = n3 >> 16U;
  const uint32_t d = (((n3 & 0xFFFFU) * 31345U) >> 26U) + 1U;
  const bool jan_feb = doy_mar >= 306U;
  const uint32_t m = jan_feb ? (m_mar - 12U) : m_mar;
  if (part == kExtractMonth) return static_cast<int64_t>(m);
  if (part == kExtractDay) return static_cast<int64_t>(d);
  if (part == kExtractQuarter) {
    return static_cast<int64_t>(((m + 2U) * 11U) >> 5U);
  }
  const int64_t year =
      static_cast<int64_t>(q1 * 100U + q2 + (jan_feb ? 1U : 0U)) - 28800;
  if (part == kExtractYear || part == kExtractIsoyear) return year;
  const bool leap = ((q2 & 3U) == 0U) && ((q2 != 0U) || ((q1 & 3U) == 0U));
  const uint32_t ordinal =
      jan_feb ? (doy_mar - 306U) : (doy_mar + 59U + (leap ? 1U : 0U));
  if (part == kExtractDayofyear) return static_cast<int64_t>(ordinal + 1U);
  if (part == kExtractIsoweek) {
    return static_cast<int64_t>(((ordinal * 9363U) >> 16U) + 1U);
  }
  return static_cast<int64_t>((((ordinal + 7U - weekday(4U)) * 9363U) >> 16U));
}

[[nodiscard]] inline int64_t ExtractTimePart(ScalarFunctionId part,
                                             int64_t safe_ns) noexcept {
  using enum ScalarFunctionId;
  const uint64_t ns = static_cast<uint64_t>(safe_ns);
  const uint64_t x = ns >> 9U;
  const uint64_t q0 = ((x >> 16U) * 144115188ULL) >> 32U;
  const uint64_t rem = x - q0 * 1953125ULL;
  const uint32_t sec =
      static_cast<uint32_t>(q0 + (rem >= 1953125ULL ? 1ULL : 0ULL));
  if (part == kExtractHour || part == kExtractMinute ||
      part == kExtractSecond) {
    const uint32_t hr =
        static_cast<uint32_t>((uint64_t{sec} * 1193047ULL) >> 32U);
    if (part == kExtractHour) return static_cast<int64_t>(hr);
    const uint32_t rem_s = sec - hr * 3600U;
    const uint32_t mn =
        static_cast<uint32_t>((uint64_t{rem_s} * 71582789ULL) >> 32U);
    if (part == kExtractMinute) return static_cast<int64_t>(mn);
    return static_cast<int64_t>(rem_s - mn * 60U);
  }
  const uint32_t sub_ns =
      static_cast<uint32_t>(ns - uint64_t{sec} * 1000000000ULL);
  if (part == kExtractNanosecond) return static_cast<int64_t>(sub_ns);
  if (part == kExtractMillisecond) {
    return static_cast<int64_t>((uint64_t{sub_ns >> 6U} * 17592187ULL) >> 38U);
  }
  return static_cast<int64_t>((uint64_t{sub_ns >> 3U} * 137438954ULL) >> 34U);
}

// Writes a StatusOr<Value> produced by a scalar helper into `dst[lane]`,
// matching `FixedResult` in expression/jit.cpp. Returns false on abort.
template <class Invoke>
[[nodiscard]] bool StoreHelperValue(ValueType expected, bool safe_to_null,
                                    uint32_t lane, Slot& dst,
                                    uint64_t& null_mask, uint64_t& err_mask,
                                    LambStageArena* arena, EvalOutcome& outcome,
                                    Invoke&& invoke) noexcept {
  const uint64_t bit = uint64_t{1} << lane;
  try {
    StatusOr<Value> res = invoke();
    if (!res.HasValue()) {
      const Status& st = res.GetStatus();
      if (IsFatalStatus(st)) {
        RecordFatal(outcome, arena, st.GetCode(), lane);
        return false;
      }
      if (safe_to_null) {
        null_mask |= bit;
      } else {
        err_mask |= bit;
        outcome.sql_err_code = st.GetCode();
      }
      return true;
    }
    const Value& v = res.Value();
    if (v.IsNull()) {
      null_mask |= bit;
      return true;
    }
    if (v.type != expected) {
      RecordFatal(outcome, arena, StatusCode::kCorrupt, lane);
      return false;
    }
    switch (expected) {
      case ValueType::kNumeric:
        dst.Num()[lane] = v.AsNumeric();
        return true;
      case ValueType::kDouble:
        dst.I64()[lane] = std::bit_cast<int64_t>(v.value.double_value);
        return true;
      case ValueType::kDate:
        dst.I64()[lane] = v.DateDays();
        return true;
      case ValueType::kTime:
        dst.I64()[lane] = v.AsTimeNanos();
        return true;
      case ValueType::kInt64:
        dst.I64()[lane] = v.value.int_value;
        return true;
      default:
        RecordFatal(outcome, arena, StatusCode::kCorrupt, lane);
        return false;
    }
  } catch (const std::bad_alloc&) {
    RecordFatal(outcome, arena, StatusCode::kMemoryLimitExceeded, lane);
    return false;
  } catch (...) {
    RecordReplay(outcome, lane);
    return false;
  }
}

[[nodiscard]] inline bool CompareSliceOrdered(BinaryOperation op,
                                              std::string_view l,
                                              std::string_view r) noexcept {
  using enum BinaryOperation;
  switch (op) {
    case kEquals:
      return l == r;
    case kNotEquals:
      return l != r;
    case kLessThan:
      return l < r;
    case kLessThanEquals:
      return l <= r;
    case kGreaterThan:
      return l > r;
    case kGreaterThanEquals:
      return l >= r;
    default:
      return false;
  }
}

[[nodiscard]] inline bool CompareI64Ordered(BinaryOperation op, int64_t l,
                                            int64_t r) noexcept {
  using enum BinaryOperation;
  switch (op) {
    case kEquals:
      return l == r;
    case kNotEquals:
      return l != r;
    case kLessThan:
      return l < r;
    case kLessThanEquals:
      return l <= r;
    case kGreaterThan:
      return l > r;
    case kGreaterThanEquals:
      return l >= r;
    default:
      return false;
  }
}

[[nodiscard]] inline bool CompareF64Ordered(BinaryOperation op, double l,
                                            double r) noexcept {
  using enum BinaryOperation;
  switch (op) {
    case kEquals:
      return l == r;
    case kNotEquals:
      return l != r;  // UNE: NaN != x is true.
    case kLessThan:
      return l < r;
    case kLessThanEquals:
      return l <= r;
    case kGreaterThan:
      return l > r;
    case kGreaterThanEquals:
      return l >= r;
    default:
      return false;
  }
}

inline void EvalIntDivMod(bool is_mod, const Slot& lhs, const Slot& rhs,
                          uint64_t nn, const LambScalar& program,
                          uint32_t rhs_id, const BoundScratch& scratch,
                          const int64_t* literals, int64_t* dst,
                          uint64_t& err_mask, uint64_t& replay_mask) noexcept {
  if (nn == 0ULL) return;
  if (program.code[rhs_id].kind == LambScalar::Kind::kFrameSlot &&
      literals != nullptr) {
    if (const auto dslot = scratch.FindDerived(
            LambScalar::DerivedKind::kDivMagicI64, program.code[rhs_id].lhs)) {
      const size_t off = program.DerivedWordOffset(*dslot);
      const uint64_t w1 = std::bit_cast<uint64_t>(literals[off + 1U]);
      const auto tag = static_cast<int64_t>(
          (w1 & LambScalar::kDivMagicErrMask) >> LambScalar::kDivMagicErrShift);
      if (tag == LambScalar::kDerivedErrSql) {
        err_mask |= nn;
        return;
      }
      if (tag != LambScalar::kDerivedErrOk) {
        replay_mask |= nn;
        ForEachBit(nn, [&](uint32_t l) noexcept { dst[l] = 0; });
        return;
      }
    }
  }
  const int64_t* lv = lhs.I64();
  const int64_t* rv = rhs.I64();
  ForEachBit(nn, [&](uint32_t l) noexcept {
    const int64_t a = lv[l];
    const int64_t b = rv[l];
    if (b == 0 || (a == INT64_MIN && b == -1)) {
      err_mask |= (uint64_t{1} << l);
      return;
    }
    dst[l] = is_mod ? (a % b) : (a / b);
  });
}

inline void EvalIntShift(bool left, const Slot& lhs, const Slot& rhs,
                         uint64_t nn, int64_t* dst,
                         uint64_t& err_mask) noexcept {
  const int64_t* lv = lhs.I64();
  const int64_t* rv = rhs.I64();
  ForEachBit(nn, [&](uint32_t l) noexcept {
    const int64_t sh = rv[l];
    if (sh < 0) {
      err_mask |= (uint64_t{1} << l);
      return;
    }
    if (sh >= 64) {
      dst[l] = 0;
      return;
    }
    const uint64_t u = std::bit_cast<uint64_t>(lv[l]);
    const auto amt = static_cast<uint32_t>(sh);
    dst[l] = std::bit_cast<int64_t>(left ? (u << amt) : (u >> amt));
  });
}

inline void EvalDoubleArith(BinaryOperation op, const Slot& lhs,
                            ValueType lhs_type, const Slot& rhs,
                            ValueType rhs_type, uint64_t nn, int64_t* dst,
                            uint64_t& fail_mask) noexcept {
  ForEachBit(nn, [&](uint32_t l) noexcept {
    const double lf = LaneAsDouble(lhs, lhs_type, l);
    const double rf = LaneAsDouble(rhs, rhs_type, l);
    double d = 0.0;
    switch (op) {
      case BinaryOperation::kAdd:
        d = lf + rf;
        break;
      case BinaryOperation::kSubtract:
        d = lf - rf;
        break;
      case BinaryOperation::kMultiply:
        d = lf * rf;
        break;
      case BinaryOperation::kDivide:
        if (rf == 0.0) {
          fail_mask |= (uint64_t{1} << l);
          return;
        }
        d = lf / rf;
        break;
      default:
        fail_mask |= (uint64_t{1} << l);
        return;
    }
    const uint64_t lfb = std::bit_cast<uint64_t>(lf);
    const uint64_t rfb = std::bit_cast<uint64_t>(rf);
    const uint64_t db = std::bit_cast<uint64_t>(d);
    if (IsFiniteF64Bits(lfb) && IsFiniteF64Bits(rfb) && IsInfF64Bits(db)) {
      fail_mask |= (uint64_t{1} << l);
      return;
    }
    dst[l] = std::bit_cast<int64_t>(db);
  });
}

inline void EvalIntArith(BinaryOperation op, const Slot& lhs, const Slot& rhs,
                         uint64_t nn, bool check_date, int64_t* dst,
                         uint64_t& fail_mask) noexcept {
  const int64_t* lv = lhs.I64();
  const int64_t* rv = rhs.I64();
  ForEachBit(nn, [&](uint32_t l) noexcept {
    int64_t res = 0;
    bool ovf = false;
    if (op == BinaryOperation::kAdd) {
      ovf = __builtin_add_overflow(lv[l], rv[l], &res);
    } else if (op == BinaryOperation::kSubtract) {
      ovf = __builtin_sub_overflow(lv[l], rv[l], &res);
    } else {
      ovf = __builtin_mul_overflow(lv[l], rv[l], &res);
    }
    if (ovf || (check_date && (res < kDateMinDays || res > kDateMaxDays))) {
      fail_mask |= (uint64_t{1} << l);
      return;
    }
    dst[l] = res;
  });
}

[[nodiscard]] bool EvalConcatN(const LambScalar& program, size_t id,
                               const Slot* slots, uint64_t call_act, Slot& dst,
                               uint64_t& err_mask, LambStageArena* arena,
                               EvalOutcome& outcome) noexcept {
  const uint8_t arity = program.code[id].arity;
  std::array<std::string_view, UINT8_MAX> parts;
  uint64_t m = call_act;
  while (m != 0ULL) {
    const auto l = static_cast<uint32_t>(std::countr_zero(m));
    m &= m - 1ULL;
    size_t non_empty = 0;
    const SliceLane* sole = nullptr;
    const SliceLane* first_desc = nullptr;
    for (uint8_t k = 0; k < arity; ++k) {
      const SliceLane& sl = slots[program.CallArg(id, k)].Slice()[l];
      parts[k] = sl.view;
      if (first_desc == nullptr && sl.desc != nullptr) first_desc = &sl;
      if (!sl.view.empty()) {
        ++non_empty;
        sole = &sl;
      }
    }
    if (non_empty == 0U && first_desc != nullptr) {
      dst.Slice()[l] = *first_desc;
      continue;
    }
    if (non_empty == 1U && sole != nullptr && sole->desc != nullptr &&
        sole->view.size() <= UINT32_MAX) {
      dst.Slice()[l] = *sole;
      continue;
    }
    if (arena == nullptr) {
      RecordFatal(outcome, nullptr, StatusCode::kCorrupt, l);
      return false;
    }
    outcome.arena_dirty = true;
    const StringSlice* out = arena->ConcatMany({parts.data(), arity});
    if (out == nullptr) {
      const Status st = arena->GetStatus();
      if (IsFatalStatus(st)) {
        RecordFatal(outcome, arena, st.GetCode(), l);
        return false;
      }
      err_mask |= (uint64_t{1} << l);
      outcome.sql_err_code = st.GetCode();
      continue;
    }
    dst.Slice()[l] = SliceLane{out->View(), out};
  }
  return true;
}

inline void EvalGreatestLeastN(const LambScalar& program, size_t id,
                               const Slot* slots, uint64_t nn,
                               Slot& dst) noexcept {
  const auto& inst = program.code[id];
  const bool find_max = inst.builtin == ScalarFunctionId::kGreatest;
  const uint8_t arity = inst.arity;
  int64_t* out = dst.I64();
  if (inst.type == ValueType::kInt64) {
    ForEachBit(nn, [&](uint32_t l) noexcept {
      int64_t best = slots[inst.lhs].I64()[l];
      for (uint8_t k = 1; k < arity; ++k) {
        const int64_t v = slots[program.CallArg(id, k)].I64()[l];
        if (find_max ? (v > best) : (v < best)) best = v;
      }
      out[l] = best;
    });
    return;
  }
  const int64_t qnan_bits =
      std::bit_cast<int64_t>(std::numeric_limits<double>::quiet_NaN());
  ForEachBit(nn, [&](uint32_t l) noexcept {
    double best = LaneAsDouble(slots[inst.lhs], program.code[inst.lhs].type, l);
    if (std::isnan(best)) {
      out[l] = qnan_bits;
      return;
    }
    for (uint8_t k = 1; k < arity; ++k) {
      const uint32_t aid = program.CallArg(id, k);
      const double v = LaneAsDouble(slots[aid], program.code[aid].type, l);
      if (std::isnan(v)) {
        out[l] = qnan_bits;
        return;
      }
      if (find_max ? (v > best) : (v < best)) best = v;
    }
    out[l] = std::bit_cast<int64_t>(best);
  });
}

[[nodiscard]] Value ReadNumericOrFixedValue(const Slot& s, ValueType type,
                                            uint32_t lane, bool is_null) {
  if (is_null || type == ValueType::kNull) return Value();
  if (type == ValueType::kNumeric) return Value::Numeric(s.Num()[lane]);
  return LambScalar::FixedValue(type, s.I64()[lane]);
}

[[nodiscard]] bool EvalFrame(
    const LambScalar& program, const FrameInputSource& src,
    const BoundScratch& scratch, uint64_t mt_begin, uint32_t mt_len,
    uint64_t root_active, LambStageArena* arena, EvalOutcome& outcome,
    std::span<const uint32_t> inst_order = {}) noexcept {
  using enum LambScalar::Kind;
  Slot* const slots = scratch.slots;
  const bool use_order = !inst_order.empty();
  const size_t n = use_order ? inst_order.size() : program.code.size();
  uint64_t uncaught_err = 0ULL;
  auto note_uncaught = [&](size_t id, uint64_t err) noexcept {
    if (!scratch.has_sc ||
        (scratch.is_root != nullptr && scratch.is_root[id] != 0U)) {
      uncaught_err |= err;
    }
  };
  auto clamp_date = [](Slot& s, uint64_t active) noexcept {
    const uint64_t live = active & ~s.null_mask & ~s.err_mask;
    int64_t* d = s.I64();
    ForEachBit(live, [&](uint32_t l) noexcept {
      d[l] = std::clamp(d[l], kDateMinDays, kDateMaxDays);
    });
  };

  for (size_t step_i = 0; step_i < n; ++step_i) {
    const size_t id = use_order ? inst_order[step_i] : step_i;
    const LambScalar::Inst& inst = program.code[id];
    Slot& dst = slots[id];
    if (inst.kind == kDerivedFrame) {
      dst.null_mask = 0ULL;
      dst.err_mask = 0ULL;
      continue;
    }
    const uint32_t mid = program.MaskOf(id);
    const uint64_t active =
        mid == LambScalar::kRootMask ? root_active : slots[mid - 1U].mask_bits;
    if (active == 0ULL) {
      dst.null_mask = 0ULL;
      dst.err_mask = 0ULL;
      dst.mask_bits = 0ULL;
      continue;
    }

    // Shared NUMERIC path (mirrors expression/jit.cpp EmitStage).
    const bool two_args = inst.kind == kBinary || inst.kind == kNullIf ||
                          (inst.kind == kCallBuiltin && inst.arity == 2);
    if ((two_args || inst.kind == kUnary || LambScalar::IsCast(inst.kind) ||
         inst.kind == kCallBuiltin) &&
        !(inst.kind == kUnary && (inst.unary == UnaryOperation::kIsNull ||
                                  inst.unary == UnaryOperation::kIsNotNull)) &&
        program.code[inst.lhs].type != ValueType::kVarChar &&
        (inst.type == ValueType::kNumeric ||
         program.code[inst.lhs].type == ValueType::kNumeric ||
         (two_args && program.code[inst.rhs].type == ValueType::kNumeric))) {
      const Slot& lhs = slots[inst.lhs];
      const ValueType lt = program.code[inst.lhs].type;
      const uint64_t l_err = lhs.err_mask & active;
      const uint64_t r_err =
          two_args ? (slots[inst.rhs].err_mask & (active & ~l_err)) : 0ULL;
      uint64_t err = l_err | r_err;
      const uint64_t ok = active & ~err;
      const uint64_t call_act = ok & ~uncaught_err;
      const ValueType rt =
          two_args ? program.code[inst.rhs].type : ValueType::kNull;
      const Slot& rhs = two_args ? slots[inst.rhs] : lhs;
      const bool is_nullif = inst.kind == kNullIf;
      LambScalar::Inst eval_inst = inst;
      if (is_nullif) {
        eval_inst.kind = kBinary;
        eval_inst.type = ValueType::kInt64;
      }
      if (is_nullif) {
        uint64_t eq_true = 0ULL;
        const uint64_t nn = call_act & ~lhs.null_mask & ~rhs.null_mask;
        uint64_t m = nn;
        while (m != 0ULL) {
          const auto l = static_cast<uint32_t>(std::countr_zero(m));
          m &= m - 1ULL;
          int64_t eq_word = 0;
          Slot tmp{0ULL, 0ULL, 0ULL, &eq_word};
          uint64_t tmp_null = 0ULL;
          uint64_t tmp_err = 0ULL;
          if (!StoreHelperValue(
                  ValueType::kInt64, false, 0U, tmp, tmp_null, tmp_err, arena,
                  outcome, [&] {
                    return EvaluateLambNumeric(
                        eval_inst, ReadNumericOrFixedValue(lhs, lt, l, false),
                        ReadNumericOrFixedValue(rhs, rt, l, false));
                  })) {
            outcome.abort_lane = l;
            return false;
          }
          if (tmp_err != 0ULL) {
            err |= (uint64_t{1} << l);
          } else if (tmp_null == 0ULL && eq_word != 0) {
            eq_true |= (uint64_t{1} << l);
          }
        }
        const uint64_t live_ok = active & ~err;
        dst.err_mask = err;
        dst.null_mask =
            ((lhs.null_mask & live_ok) | eq_true | (live_ok & uncaught_err)) &
            ~err;
        CopySlotLanes(dst, inst.type, lhs, lt, live_ok & ~dst.null_mask);
      } else {
        uint64_t nm = ok & uncaught_err;
        uint64_t m = call_act;
        while (m != 0ULL) {
          const auto l = static_cast<uint32_t>(std::countr_zero(m));
          m &= m - 1ULL;
          const bool ln = ((lhs.null_mask >> l) & 1ULL) != 0ULL;
          const bool rn = two_args && (((rhs.null_mask >> l) & 1ULL) != 0ULL);
          if (!StoreHelperValue(
                  inst.type, false, l, dst, nm, err, arena, outcome, [&] {
                    return EvaluateLambNumeric(
                        eval_inst, ReadNumericOrFixedValue(lhs, lt, l, ln),
                        two_args ? ReadNumericOrFixedValue(rhs, rt, l, rn)
                                 : Value());
                  })) {
            return false;
          }
        }
        dst.err_mask = err;
        dst.null_mask = nm & ~err;
      }
      if (inst.type == ValueType::kDate) clamp_date(dst, active);
      note_uncaught(id, dst.err_mask);
      continue;
    }

    switch (inst.kind) {
      case kInput: {
        if (src.tile != nullptr) {
          const TileColumnView& col = src.tile->Col(src.tile_slots[inst.lhs]);
          if (!LoadTileInput(col, inst.type, src.selection, mt_begin, mt_len,
                             active, uncaught_err, dst, arena, outcome)) {
            return false;
          }
        } else {
          const LambScalar::DecimalInput dec = inst.lhs < src.decimals.size()
                                                   ? src.decimals[inst.lhs]
                                                   : LambScalar::DecimalInput{};
          if (!LoadRawInput(src.raw_inputs[inst.lhs], dec, inst.type,
                            src.selection, mt_begin, mt_len, active,
                            uncaught_err, dst, arena, outcome)) {
            return false;
          }
        }
        break;
      }
      case kFrameSlot:
      case kImm: {
        const bool is_imm = inst.kind == kImm;
        dst.err_mask = 0ULL;
        if (LambScalar::FixedWidth(inst.type)) {
          const int64_t bits =
              is_imm ? program.imm_words[inst.lhs] : src.literals[inst.lhs];
          int64_t* out = dst.I64();
          ForEachBit(active, [&](uint32_t l) noexcept { out[l] = bits; });
          dst.null_mask = 0ULL;
        } else if (LambScalar::SliceInput(inst.type)) {
          std::string_view sv;
          if (is_imm) {
            sv = program.ImmText(inst);
          } else {
            const int64_t off = src.literals[inst.lhs];
            const int64_t* body = off >= 0 ? (src.literals + off) : nullptr;
            if (body == nullptr || *body < 0) {
              const uint64_t call_act = active & ~uncaught_err;
              if (call_act != 0ULL) {
                RecordFatal(outcome, arena, StatusCode::kCorrupt,
                            static_cast<uint32_t>(std::countr_zero(call_act)));
                return false;
              }
              dst.null_mask = active;
              break;
            }
            sv = LambScalar::LiteralText(body);
          }
          SliceLane* out = dst.Slice();
          const SliceLane sl{sv, nullptr};
          ForEachBit(active, [&](uint32_t l) noexcept { out[l] = sl; });
          dst.null_mask = 0ULL;
        } else {
          // kNumeric: {hi, lo, scale}.
          if (is_imm) {
            const int64_t* body = program.imm_words.data() + inst.lhs;
            const Numeric128 val =
                Numeric128::FromRaw(body[0], std::bit_cast<uint64_t>(body[1]),
                                    static_cast<uint8_t>(body[2]));
            Numeric128* out = dst.Num();
            ForEachBit(active, [&](uint32_t l) noexcept { out[l] = val; });
            dst.null_mask = 0ULL;
          } else {
            const uint64_t call_act = active & ~uncaught_err;
            dst.null_mask = active & uncaught_err;
            if (call_act != 0ULL) {
              const int64_t off = src.literals[inst.lhs];
              if (off < 0) {
                RecordFatal(outcome, arena, StatusCode::kCorrupt,
                            static_cast<uint32_t>(std::countr_zero(call_act)));
                return false;
              }
              const int64_t* body = src.literals + off;
              const uint64_t sc = std::bit_cast<uint64_t>(body[2]);
              if (sc > Numeric128::kMaxScale) {
                RecordFatal(outcome, arena, StatusCode::kCorrupt,
                            static_cast<uint32_t>(std::countr_zero(call_act)));
                return false;
              }
              const Numeric128 val =
                  Numeric128::FromRaw(body[0], std::bit_cast<uint64_t>(body[1]),
                                      static_cast<uint8_t>(sc));
              Numeric128* out = dst.Num();
              ForEachBit(call_act, [&](uint32_t l) noexcept { out[l] = val; });
            }
          }
        }
        break;
      }
      case kDerivedFrame:
        break;
      case kMask: {
        using MO = LambScalar::MaskOp;
        const Slot& s = slots[inst.lhs];
        const uint64_t ok = active & ~s.err_mask;
        const MO mop = inst.GetMaskOp();
        uint64_t res = 0ULL;
        if (mop == MO::kOnOk) {
          res = ok;
        } else if (mop == MO::kOnError) {
          res = active & s.err_mask;
        } else if (mop == MO::kIsNull) {
          res = ok & s.null_mask;
        } else {
          const uint64_t sn = ok & s.null_mask;
          const uint64_t snn = ok & ~sn;
          uint64_t nz = 0ULL;
          if (snn != 0ULL) {
            const int64_t* v = s.I64();
            ForEachBit(snn, [&](uint32_t l) noexcept {
              if (v[l] != 0) nz |= (uint64_t{1} << l);
            });
          }
          switch (mop) {
            case MO::kIsTrue:
              res = nz;
              break;
            case MO::kIsNotTrue:
            case MO::kOrRight:
              res = sn | (snn & ~nz);
              break;
            case MO::kAndRight:
              res = sn | nz;
              break;
            default:
              break;
          }
        }
        dst.mask_bits = res;
        dst.null_mask = 0ULL;
        dst.err_mask = 0ULL;
        continue;
      }
      case kNull:
        dst.null_mask = active;
        dst.err_mask = 0ULL;
        continue;
      case kInRange: {
        const Slot& xs = slots[inst.lhs];
        const Slot& ls = slots[program.InRangeLo(id)];
        const Slot& hs = slots[program.InRangeHi(id)];
        const uint64_t err = xs.err_mask & active;
        const uint64_t ok = active & ~err;
        const uint64_t sn = xs.null_mask & ok;
        const uint64_t snn = ok & ~sn;
        const uint8_t flags = inst.InRangeFlags();
        const bool lo_inc = (flags & LambScalar::kInRangeLoInclusive) != 0;
        const bool hi_inc = (flags & LambScalar::kInRangeHiInclusive) != 0;
        const int64_t* xv = xs.I64();
        const int64_t* lv = ls.I64();
        const int64_t* hv = hs.I64();
        int64_t* out = dst.I64();
        ForEachBit(snn, [&](uint32_t l) noexcept {
          const int64_t x = xv[l];
          const int64_t lo = lv[l];
          const int64_t hi = hv[l];
          const bool ok_lo = lo_inc ? (x >= lo) : (x > lo);
          const bool ok_hi = hi_inc ? (x <= hi) : (x < hi);
          out[l] = (ok_lo && ok_hi) ? 1 : 0;
        });
        dst.null_mask = sn;
        dst.err_mask = err;
        break;
      }
      case kCaseLut: {
        const Slot& ks = slots[inst.lhs];
        const auto lut = program.DecodeCaseLut(inst);
        const uint64_t err = ks.err_mask & active;
        const uint64_t ok = active & ~err;
        const uint64_t kn = ks.null_mask & ok;
        const uint64_t knn = ok & ~kn;
        const int64_t* kv = ks.I64();
        int64_t* out = dst.I64();
        uint64_t nm = lut.else_is_null ? kn : 0ULL;
        if (!lut.else_is_null) {
          ForEachBit(kn, [&](uint32_t l) noexcept { out[l] = lut.else_val; });
        }
        const uint64_t base_u = std::bit_cast<uint64_t>(lut.base);
        ForEachBit(knn, [&](uint32_t l) noexcept {
          const uint64_t rel = std::bit_cast<uint64_t>(kv[l]) - base_u;
          if (rel < lut.span) {
            if ((lut.null_mask & (uint16_t{1} << rel)) != 0) {
              nm |= (uint64_t{1} << l);
              out[l] = 0;
            } else {
              out[l] = lut.values[rel];
            }
          } else if (lut.else_is_null) {
            nm |= (uint64_t{1} << l);
            out[l] = 0;
          } else {
            out[l] = lut.else_val;
          }
        });
        dst.null_mask = nm;
        dst.err_mask = err;
        break;
      }
      case kCheckBool: {
        const Slot& s = slots[inst.lhs];
        uint64_t err = s.err_mask & active;
        const uint64_t ok = active & ~err;
        const uint64_t sn = s.null_mask & ok;
        const uint64_t snn = ok & ~sn;
        const int64_t* sv = s.I64();
        int64_t* out = dst.I64();
        ForEachBit(snn, [&](uint32_t l) noexcept {
          const int64_t v = sv[l];
          if (std::bit_cast<uint64_t>(v) > 1ULL) {
            err |= (uint64_t{1} << l);
          }
          out[l] = v & 1;
        });
        dst.null_mask = sn;
        dst.err_mask = err;
        break;
      }
      case kEmptyIn: {
        const uint64_t err = slots[inst.lhs].err_mask & active;
        int64_t* out = dst.I64();
        ForEachBit(active & ~err, [&](uint32_t l) noexcept { out[l] = 0; });
        dst.null_mask = 0ULL;
        dst.err_mask = err;
        break;
      }
      case kInSet: {
        const Slot& s = slots[inst.lhs];
        const uint64_t err = s.err_mask & active;
        const uint64_t ok = active & ~err;
        const uint64_t sn = s.null_mask & ok;
        const uint64_t call_act = ok & ~sn & ~uncaught_err;
        uint64_t nm = sn | (ok & ~sn & uncaught_err);
        if (call_act != 0ULL) {
          const auto dslot = scratch.FindDerived(
              LambScalar::DerivedKind::kInSetDesc, inst.rhs);
          if (!dslot.has_value()) {
            RecordReplay(outcome,
                         static_cast<uint32_t>(std::countr_zero(call_act)));
            return false;
          }
          const size_t off = program.DerivedWordOffset(*dslot);
          const auto* set =
              std::bit_cast<const CompiledInConstantSet*>(src.literals[off]);
          const int64_t err_tag = src.literals[off + 1U];
          // Matches jit.cpp: any non-zero err_tag or null set on kInSet
          // requests uncatchable sequential replay (InstMayError == false).
          if (err_tag != LambScalar::kDerivedErrOk || set == nullptr) {
            RecordReplay(outcome,
                         static_cast<uint32_t>(std::countr_zero(call_act)));
            return false;
          }
          const bool is_str =
              program.code[inst.lhs].type == ValueType::kVarChar;
          int64_t* out = dst.I64();
          ForEachBit(call_act, [&](uint32_t l) noexcept {
            const int8_t hit = is_str ? set->ProbeString(s.Slice()[l].view)
                                      : set->ProbeInt64(s.I64()[l]);
            if (hit < 0) {
              nm |= (uint64_t{1} << l);
              out[l] = 0;
            } else {
              out[l] = hit == 1 ? 1 : 0;
            }
          });
        }
        dst.null_mask = nm;
        dst.err_mask = err;
        break;
      }
      case kIsError: {
        const uint64_t se = slots[inst.lhs].err_mask & active;
        int64_t* out = dst.I64();
        ForEachBit(active, [&](uint32_t l) noexcept {
          out[l] = ((se >> l) & 1ULL) != 0ULL ? 1 : 0;
        });
        dst.null_mask = 0ULL;
        dst.err_mask = 0ULL;
        break;
      }
      case kNullIfError: {
        const Slot& s = slots[inst.lhs];
        const uint64_t nm = (s.null_mask | s.err_mask) & active;
        dst.null_mask = nm;
        dst.err_mask = 0ULL;
        CopySlotLanes(dst, inst.type, s, program.code[inst.lhs].type,
                      active & ~nm);
        break;
      }
      case kIfError:
      case kSelect:
      case kCoalesce: {
        const Slot& lhs = slots[inst.lhs];
        uint32_t yes_id = inst.lhs;
        uint32_t no_id = inst.rhs;
        uint64_t take_yes = 0ULL;
        uint64_t take_no = 0ULL;
        uint64_t err = 0ULL;
        if (inst.kind == kIfError) {
          take_yes = active & ~lhs.err_mask;
          take_no = active & lhs.err_mask;
          err = take_no & slots[no_id].err_mask;
        } else if (inst.kind == kCoalesce) {
          const uint64_t l_err = active & lhs.err_mask;
          const uint64_t l_ok = active & ~l_err;
          take_yes = l_ok & ~lhs.null_mask;
          take_no = l_ok & lhs.null_mask;
          err = l_err | (take_no & slots[no_id].err_mask);
        } else {
          yes_id = program.SelectThen(id);
          no_id = program.SelectElse(id);
          const uint64_t l_err = active & lhs.err_mask;
          const uint64_t l_ok = active & ~l_err;
          const uint64_t l_nn = l_ok & ~lhs.null_mask;
          if (l_nn != 0ULL) {
            const int64_t* cv = lhs.I64();
            ForEachBit(l_nn, [&](uint32_t l) noexcept {
              if (cv[l] != 0) take_yes |= (uint64_t{1} << l);
            });
          }
          take_no = l_ok & ~take_yes;
          err = l_err | (take_yes & slots[yes_id].err_mask) |
                (take_no & slots[no_id].err_mask);
        }
        const Slot& yes = slots[yes_id];
        const Slot& no = slots[no_id];
        const uint64_t nm =
            ((take_yes & yes.null_mask) | (take_no & no.null_mask)) & ~err;
        dst.null_mask = nm;
        dst.err_mask = err;
        const uint64_t live = ~nm & ~err;
        const uint64_t yes_live = take_yes & live;
        const uint64_t no_live = take_no & live;
        const uint64_t live_any = yes_live | no_live;
        const uint64_t full = LowBits(mt_len);
        // Require identical ValueType (not merely FixedWidth): BranchResult
        // allows mixed INT64/DOUBLE arms without an explicit kCast, which
        // CopySlotLanes converts via static_cast<double>.
        const bool same_fixed8 = LambScalar::FixedWidth(inst.type) &&
                                 program.code[yes_id].type == inst.type &&
                                 program.code[no_id].type == inst.type;
        // S4: branchless select is MSan-safe iff both arms were evaluated on
        // the full micro-tile without null/error lanes (every slot written).
        const bool arms_dense_init =
            same_fixed8 && uncaught_err == 0ULL && active == full &&
            live_any == full && program.MaskOf(yes_id) == mid &&
            program.MaskOf(no_id) == mid &&
            ((yes.null_mask | no.null_mask | yes.err_mask | no.err_mask) &
             full) == 0ULL;
        const double density = static_cast<double>(std::popcount(live_any)) /
                               static_cast<double>(mt_len);
        if (ChooseBranchStrategy(/*has_volatile_or_corr=*/false,
                                 /*pure_and_light=*/arms_dense_init,
                                 density) == BranchStrategy::kTrapFreeSelect) {
          int64_t* d = dst.I64();
          const int64_t* y = yes.I64();
          const int64_t* nv = no.I64();
          for (uint32_t l = 0; l < mt_len; ++l) {
            d[l] = ((yes_live >> l) & 1ULL) != 0ULL ? y[l] : nv[l];
          }
        } else {
          CopySlotLanes(dst, inst.type, yes, program.code[yes_id].type,
                        yes_live);
          CopySlotLanes(dst, inst.type, no, program.code[no_id].type, no_live);
        }
        break;
      }
      case kPromoteNumeric:
      case kCast:
      case kSafeCast: {
        const Slot& s = slots[inst.lhs];
        const LambScalar::Inst& src_inst = program.code[inst.lhs];
        const bool safe = inst.kind == kSafeCast;
        uint64_t err = s.err_mask & active;
        const uint64_t ok = active & ~err;
        uint64_t nm = s.null_mask & ok;
        const uint64_t snn = ok & ~nm;
        if (src_inst.type == ValueType::kVarChar) {
          const uint64_t call_act = snn & ~uncaught_err;
          nm |= snn & uncaught_err;
          const NumericCastSpec spec = NumericCastSpec::Decode(inst.rhs);
          uint64_t m = call_act;
          while (m != 0ULL) {
            const auto l = static_cast<uint32_t>(std::countr_zero(m));
            m &= m - 1ULL;
            const std::string_view text = s.Slice()[l].view;
            if (!StoreHelperValue(
                    inst.type, safe, l, dst, nm, err, arena, outcome, [&] {
                      return TryCastScalarText(text, inst.type, spec,
                                               inst.predicate_result);
                    })) {
              return false;
            }
          }
        } else if (inst.type == ValueType::kVarChar) {
          const uint64_t call_act = snn & ~uncaught_err;
          nm |= snn & uncaught_err;
          const int64_t* sv = s.I64();
          uint64_t m = call_act;
          while (m != 0ULL) {
            const auto l = static_cast<uint32_t>(std::countr_zero(m));
            m &= m - 1ULL;
            if (arena == nullptr) {
              RecordFatal(outcome, nullptr, StatusCode::kCorrupt, l);
              return false;
            }
            try {
              char stack_buf[64];
              std::string owned;
              std::string_view text;
              if (src_inst.type == ValueType::kInt64) {
                const auto [ptr, ec] = std::to_chars(
                    stack_buf, stack_buf + sizeof(stack_buf), sv[l]);
                if (ec == std::errc{}) {
                  text = {stack_buf, static_cast<size_t>(ptr - stack_buf)};
                } else {
                  owned = IntegerToString(sv[l]);
                  text = owned;
                }
              } else if (src_inst.type == ValueType::kDouble) {
                const double d = std::bit_cast<double>(sv[l]);
                if (std::isnan(d)) {
                  text = "nan";
                } else if (std::isinf(d)) {
                  text = d > 0.0 ? "inf" : "-inf";
                } else {
                  const double norm = d == 0.0 ? 0.0 : d;
                  const auto [ptr, ec] = std::to_chars(
                      stack_buf, stack_buf + sizeof(stack_buf), norm);
                  if (ec == std::errc{}) {
                    text = {stack_buf, static_cast<size_t>(ptr - stack_buf)};
                  } else {
                    owned = FormatDoubleShortest(norm);
                    text = owned;
                  }
                }
              } else if (src_inst.type == ValueType::kDate) {
                StatusOr<std::string> formatted = TryFormatDateDays(sv[l]);
                if (!formatted.HasValue()) {
                  const Status& st = formatted.GetStatus();
                  if (IsFatalStatus(st)) {
                    RecordFatal(outcome, arena, st.GetCode(), l);
                    return false;
                  }
                  if (safe) {
                    nm |= (uint64_t{1} << l);
                  } else {
                    err |= (uint64_t{1} << l);
                    outcome.sql_err_code = st.GetCode();
                  }
                  continue;
                }
                owned = formatted.MoveValue();
                text = owned;
              } else {
                RecordFatal(outcome, arena, StatusCode::kCorrupt, l);
                return false;
              }
              outcome.arena_dirty = true;
              const StringSlice* out = arena->ConcatMany(
                  std::span<const std::string_view>(&text, 1));
              if (out == nullptr) {
                const Status st = arena->GetStatus();
                if (IsFatalStatus(st)) {
                  RecordFatal(outcome, arena, st.GetCode(), l);
                  return false;
                }
                if (safe) {
                  nm |= (uint64_t{1} << l);
                } else {
                  err |= (uint64_t{1} << l);
                  outcome.sql_err_code = st.GetCode();
                }
                continue;
              }
              dst.Slice()[l] = SliceLane{out->View(), out};
            } catch (const std::bad_alloc&) {
              RecordFatal(outcome, arena, StatusCode::kMemoryLimitExceeded, l);
              return false;
            } catch (...) {
              RecordReplay(outcome, l);
              return false;
            }
          }
        } else if (inst.predicate_result) {
          int64_t* out = dst.I64();
          const int64_t* sv = s.I64();
          if (src_inst.type == ValueType::kDouble) {
            ForEachBit(snn, [&](uint32_t l) noexcept {
              const double d = std::bit_cast<double>(sv[l]);
              // NaN is true; both +0.0 and -0.0 are false.
              out[l] = (d != 0.0) ? 1 : 0;
            });
          } else {
            ForEachBit(
                snn, [&](uint32_t l) noexcept { out[l] = sv[l] != 0 ? 1 : 0; });
          }
        } else if (LambScalar::Predicate(src_inst) &&
                   inst.type == ValueType::kInt64) {
          CopySlotLanes(dst, inst.type, s, src_inst.type, snn);
        } else if (src_inst.type == ValueType::kDate ||
                   inst.type == ValueType::kDate) {
          int64_t* out = dst.I64();
          const int64_t* sv = s.I64();
          if (inst.type == ValueType::kDate) {
            ForEachBit(snn, [&](uint32_t l) noexcept {
              const int64_t v = sv[l];
              if (v < kCastDateMinDays || v > kDateMaxDays) {
                if (safe)
                  nm |= (uint64_t{1} << l);
                else
                  err |= (uint64_t{1} << l);
              } else {
                out[l] = v;
              }
            });
          } else {
            ForEachBit(snn, [&](uint32_t l) noexcept { out[l] = sv[l]; });
          }
        } else if (inst.type == ValueType::kDouble) {
          int64_t* out = dst.I64();
          const int64_t* sv = s.I64();
          ForEachBit(snn, [&](uint32_t l) noexcept {
            out[l] = std::bit_cast<int64_t>(static_cast<double>(sv[l]));
          });
        } else {
          // DOUBLE -> INT64: round ties away from zero; reject NaN/+-Inf/OOR.
          int64_t* out = dst.I64();
          const int64_t* sv = s.I64();
          ForEachBit(snn, [&](uint32_t l) noexcept {
            const double r = std::round(std::bit_cast<double>(sv[l]));
            if (r >= -0x1p63 && r < 0x1p63) {
              out[l] = static_cast<int64_t>(r);
            } else if (safe) {
              nm |= (uint64_t{1} << l);
            } else {
              err |= (uint64_t{1} << l);
            }
          });
        }
        dst.null_mask = nm & ~err;
        dst.err_mask = err;
        break;
      }
      case kUnary: {
        using enum UnaryOperation;
        const Slot& s = slots[inst.lhs];
        const ValueType st = program.code[inst.lhs].type;
        uint64_t err = s.err_mask & active;
        const uint64_t ok = active & ~err;
        const uint64_t sn = s.null_mask & ok;
        const uint64_t snn = ok & ~sn;
        int64_t* out = dst.I64();
        if (inst.unary == kIsNull || inst.unary == kIsNotNull) {
          const uint64_t hit = inst.unary == kIsNull ? sn : snn;
          ForEachBit(ok, [&](uint32_t l) noexcept {
            out[l] = ((hit >> l) & 1ULL) != 0ULL ? 1 : 0;
          });
          dst.null_mask = 0ULL;
          dst.err_mask = err;
        } else if (st == ValueType::kDouble) {
          const int64_t* sv = s.I64();
          ForEachBit(snn, [&](uint32_t l) noexcept {
            out[l] = std::bit_cast<int64_t>(std::bit_cast<uint64_t>(sv[l]) ^
                                            kF64SignMask);
          });
          dst.null_mask = sn;
          dst.err_mask = err;
        } else if (inst.unary == kBitwiseNot) {
          const int64_t* sv = s.I64();
          ForEachBit(snn, [&](uint32_t l) noexcept { out[l] = ~sv[l]; });
          dst.null_mask = sn;
          dst.err_mask = err;
        } else if (inst.unary == kMinus) {
          const int64_t* sv = s.I64();
          ForEachBit(snn, [&](uint32_t l) noexcept {
            int64_t r = 0;
            if (__builtin_sub_overflow(int64_t{0}, sv[l], &r)) {
              err |= (uint64_t{1} << l);
            } else {
              out[l] = r;
            }
          });
          dst.null_mask = sn;
          dst.err_mask = err;
        } else {
          const int64_t* sv = s.I64();
          ForEachBit(snn, [&](uint32_t l) noexcept {
            if (std::bit_cast<uint64_t>(sv[l]) > 1ULL) {
              err |= (uint64_t{1} << l);
            }
          });
          if (inst.unary == kNot) {
            ForEachBit(snn & ~err, [&](uint32_t l) noexcept {
              out[l] = sv[l] == 0 ? 1 : 0;
            });
            dst.null_mask = sn;
          } else {
            const bool want_true =
                inst.unary == kIsTrue || inst.unary == kIsNotTrue;
            const bool negate =
                inst.unary == kIsNotTrue || inst.unary == kIsNotFalse;
            ForEachBit(ok & ~err, [&](uint32_t l) noexcept {
              const bool is_null = ((sn >> l) & 1ULL) != 0ULL;
              const bool bt = !is_null && (sv[l] == 1);
              const bool hit = !is_null && (want_true ? bt : !bt);
              out[l] = (negate ? !hit : hit) ? 1 : 0;
            });
            dst.null_mask = 0ULL;
          }
          dst.err_mask = err;
        }
        break;
      }
      case kNullIf:
      case kBinary: {
        const Slot& lhs = slots[inst.lhs];
        const Slot& rhs = slots[inst.rhs];
        const ValueType lt = program.code[inst.lhs].type;
        const ValueType rt = program.code[inst.rhs].type;
        const bool is_nullif = inst.kind == kNullIf;

        if (!is_nullif && LambScalar::IsLogical(inst.op)) {
          const bool is_and = inst.op == BinaryOperation::kAnd;
          const uint64_t l_err = lhs.err_mask & active;
          const uint64_t l_ok = active & ~l_err;
          const uint64_t l_null = lhs.null_mask & l_ok;
          const uint64_t l_nn = l_ok & ~l_null;
          uint64_t l_nz = 0ULL;
          uint64_t l_bad = 0ULL;
          if (l_nn != 0ULL) {
            const int64_t* lv = lhs.I64();
            ForEachBit(l_nn, [&](uint32_t l) noexcept {
              const uint64_t u = std::bit_cast<uint64_t>(lv[l]);
              if (u != 0ULL) l_nz |= (uint64_t{1} << l);
              if (u > 1ULL) l_bad |= (uint64_t{1} << l);
            });
          }
          const uint64_t rhs_active =
              l_ok & (l_null | (is_and ? l_nz : (l_nn & ~l_nz)));
          const uint64_t r_err = rhs.err_mask & rhs_active;
          const uint64_t r_ok = rhs_active & ~r_err;
          const uint64_t r_null = rhs.null_mask & r_ok;
          const uint64_t r_nn = r_ok & ~r_null;
          uint64_t r_nz = 0ULL;
          uint64_t r_bad = 0ULL;
          if (r_nn != 0ULL) {
            const int64_t* rv = rhs.I64();
            ForEachBit(r_nn, [&](uint32_t l) noexcept {
              const uint64_t u = std::bit_cast<uint64_t>(rv[l]);
              if (u != 0ULL) r_nz |= (uint64_t{1} << l);
              if (u > 1ULL) r_bad |= (uint64_t{1} << l);
            });
          }
          const uint64_t err = l_err | l_bad | r_err | r_bad;
          const uint64_t out_true = is_and ? (l_nz & r_nz) : (l_nz | r_nz);
          const uint64_t nm =
              (is_and ? ((l_null & (r_null | r_nz)) | (l_nz & r_null))
                      : (~out_true & (l_null | r_null))) &
              active & ~err;
          int64_t* out = dst.I64();
          ForEachBit(active & ~err & ~nm, [&](uint32_t l) noexcept {
            out[l] = ((out_true >> l) & 1ULL) != 0ULL ? 1 : 0;
          });
          dst.null_mask = nm;
          dst.err_mask = err;
          break;
        }

        const uint64_t l_err = lhs.err_mask & active;
        const uint64_t r_err = rhs.err_mask & (active & ~l_err);
        uint64_t err = l_err | r_err;
        const uint64_t ok = active & ~err;
        const uint64_t l_null = lhs.null_mask & ok;
        const uint64_t r_null = rhs.null_mask & ok;
        const uint64_t en = l_null | r_null;
        const uint64_t nn = ok & ~en;

        if (LambScalar::SliceInput(lt)) {
          if (LambScalar::IsLike(inst.op)) {
            const uint64_t call_act = nn & ~uncaught_err;
            uint64_t nm = en | (nn & uncaught_err);
            if (call_act != 0ULL) {
              int64_t like_tag = LambScalar::kDerivedErrOk;
              if (program.code[inst.rhs].kind == kFrameSlot &&
                  src.literals != nullptr) {
                if (const auto dslot =
                        scratch.FindDerived(LambScalar::DerivedKind::kLikeDesc,
                                            program.code[inst.rhs].lhs)) {
                  const size_t off = program.DerivedWordOffset(*dslot);
                  const uint64_t w1 =
                      std::bit_cast<uint64_t>(src.literals[off + 1U]);
                  like_tag = static_cast<int64_t>(w1 & 3ULL);
                }
              }
              if (like_tag == LambScalar::kDerivedErrSql) {
                err |= call_act;
              } else if (like_tag != LambScalar::kDerivedErrOk) {
                RecordReplay(outcome,
                             static_cast<uint32_t>(std::countr_zero(call_act)));
                return false;
              } else {
                const SliceLane* ls = lhs.Slice();
                const SliceLane* rs = rhs.Slice();
                int64_t* out = dst.I64();
                uint64_t m = call_act;
                while (m != 0ULL) {
                  const auto l = static_cast<uint32_t>(std::countr_zero(m));
                  m &= m - 1ULL;
                  try {
                    StatusOr<Value> res = CompareUncollatedSlice(
                        inst.op, false, ls[l].view, rs[l].view);
                    if (!res.HasValue()) {
                      const Status& st = res.GetStatus();
                      if (IsFatalStatus(st)) {
                        RecordFatal(outcome, arena, st.GetCode(), l);
                        return false;
                      }
                      err |= (uint64_t{1} << l);
                      outcome.sql_err_code = st.GetCode();
                    } else if (res.Value().IsNull()) {
                      RecordReplay(outcome, l);
                      return false;
                    } else {
                      out[l] = res.Value().Truthy() ? 1 : 0;
                    }
                  } catch (const std::bad_alloc&) {
                    RecordFatal(outcome, arena,
                                StatusCode::kMemoryLimitExceeded, l);
                    return false;
                  } catch (...) {
                    RecordReplay(outcome, l);
                    return false;
                  }
                }
              }
            }
            dst.null_mask = nm & ~err;
            dst.err_mask = err;
            break;
          }
          const bool distinct = LambScalar::IsDistinct(inst.op);
          const BinaryOperation cmp_op =
              distinct ? BinaryOperation::kEquals : inst.op;
          const SliceLane* ls = lhs.Slice();
          const SliceLane* rs = rhs.Slice();
          if (is_nullif) {
            uint64_t eq = 0ULL;
            ForEachBit(nn, [&](uint32_t l) noexcept {
              if (ls[l].view == rs[l].view) eq |= (uint64_t{1} << l);
            });
            dst.null_mask = l_null | eq;
            dst.err_mask = err;
            CopySlotLanes(dst, inst.type, lhs, lt, ok & ~dst.null_mask);
          } else if (distinct) {
            uint64_t same = l_null & r_null;
            ForEachBit(nn, [&](uint32_t l) noexcept {
              if (ls[l].view == rs[l].view) same |= (uint64_t{1} << l);
            });
            const bool want_same =
                inst.op == BinaryOperation::kIsNotDistinctFrom;
            int64_t* out = dst.I64();
            ForEachBit(ok, [&](uint32_t l) noexcept {
              const bool s = ((same >> l) & 1ULL) != 0ULL;
              out[l] = (want_same ? s : !s) ? 1 : 0;
            });
            dst.null_mask = 0ULL;
            dst.err_mask = err;
          } else {
            int64_t* out = dst.I64();
            ForEachBit(nn, [&](uint32_t l) noexcept {
              out[l] =
                  CompareSliceOrdered(cmp_op, ls[l].view, rs[l].view) ? 1 : 0;
            });
            dst.null_mask = en;
            dst.err_mask = err;
          }
          break;
        }

        const bool floating = inst.type == ValueType::kDouble ||
                              lt == ValueType::kDouble ||
                              rt == ValueType::kDouble;
        if (floating) {
          if (is_nullif) {
            uint64_t eq = 0ULL;
            ForEachBit(nn, [&](uint32_t l) noexcept {
              if (LaneAsDouble(lhs, lt, l) == LaneAsDouble(rhs, rt, l)) {
                eq |= (uint64_t{1} << l);
              }
            });
            dst.null_mask = l_null | eq;
            dst.err_mask = err;
            CopySlotLanes(dst, inst.type, lhs, lt, ok & ~dst.null_mask);
          } else if (LambScalar::IsDistinct(inst.op)) {
            uint64_t same = l_null & r_null;
            ForEachBit(nn, [&](uint32_t l) noexcept {
              const double lf = LaneAsDouble(lhs, lt, l);
              const double rf = LaneAsDouble(rhs, rt, l);
              if (lf == rf || (std::isnan(lf) && std::isnan(rf))) {
                same |= (uint64_t{1} << l);
              }
            });
            const bool want_same =
                inst.op == BinaryOperation::kIsNotDistinctFrom;
            int64_t* out = dst.I64();
            ForEachBit(ok, [&](uint32_t l) noexcept {
              const bool s = ((same >> l) & 1ULL) != 0ULL;
              out[l] = (want_same ? s : !s) ? 1 : 0;
            });
            dst.null_mask = 0ULL;
            dst.err_mask = err;
          } else if (IsComparison(inst.op)) {
            int64_t* out = dst.I64();
            ForEachBit(nn, [&](uint32_t l) noexcept {
              out[l] = CompareF64Ordered(inst.op, LaneAsDouble(lhs, lt, l),
                                         LaneAsDouble(rhs, rt, l))
                           ? 1
                           : 0;
            });
            dst.null_mask = en;
            dst.err_mask = err;
          } else {
            EvalDoubleArith(inst.op, lhs, lt, rhs, rt, nn, dst.I64(), err);
            dst.null_mask = en;
            dst.err_mask = err;
          }
          break;
        }

        // Integer / DATE / TIME binary operations.
        int64_t* out = dst.I64();
        if (inst.op == BinaryOperation::kXor) {
          const int64_t* lv = lhs.I64();
          const int64_t* rv = rhs.I64();
          ForEachBit(ok & ~l_null, [&](uint32_t l) noexcept {
            if (std::bit_cast<uint64_t>(lv[l]) > 1ULL) {
              err |= (uint64_t{1} << l);
            }
          });
          ForEachBit(ok & ~r_null, [&](uint32_t l) noexcept {
            if (std::bit_cast<uint64_t>(rv[l]) > 1ULL) {
              err |= (uint64_t{1} << l);
            }
          });
          ForEachBit(nn & ~err, [&](uint32_t l) noexcept {
            out[l] = ((lv[l] != 0) != (rv[l] != 0)) ? 1 : 0;
          });
          dst.null_mask = en & ~err;
          dst.err_mask = err;
        } else if (is_nullif) {
          const int64_t* lv = lhs.I64();
          const int64_t* rv = rhs.I64();
          uint64_t eq = 0ULL;
          ForEachBit(nn, [&](uint32_t l) noexcept {
            if (lv[l] == rv[l]) eq |= (uint64_t{1} << l);
          });
          dst.null_mask = l_null | eq;
          dst.err_mask = err;
          CopySlotLanes(dst, inst.type, lhs, lt, ok & ~dst.null_mask);
        } else if (LambScalar::IsDistinct(inst.op)) {
          const int64_t* lv = lhs.I64();
          const int64_t* rv = rhs.I64();
          uint64_t same = l_null & r_null;
          ForEachBit(nn, [&](uint32_t l) noexcept {
            if (lv[l] == rv[l]) same |= (uint64_t{1} << l);
          });
          const bool want_same = inst.op == BinaryOperation::kIsNotDistinctFrom;
          ForEachBit(ok, [&](uint32_t l) noexcept {
            const bool s = ((same >> l) & 1ULL) != 0ULL;
            out[l] = (want_same ? s : !s) ? 1 : 0;
          });
          dst.null_mask = 0ULL;
          dst.err_mask = err;
        } else if (IsComparison(inst.op)) {
          const int64_t* lv = lhs.I64();
          const int64_t* rv = rhs.I64();
          ForEachBit(nn, [&](uint32_t l) noexcept {
            out[l] = CompareI64Ordered(inst.op, lv[l], rv[l]) ? 1 : 0;
          });
          dst.null_mask = en;
          dst.err_mask = err;
        } else if (inst.op == BinaryOperation::kAdd ||
                   inst.op == BinaryOperation::kSubtract ||
                   inst.op == BinaryOperation::kMultiply) {
          EvalIntArith(inst.op, lhs, rhs, nn, inst.type == ValueType::kDate,
                       out, err);
          dst.null_mask = en;
          dst.err_mask = err;
        } else if (inst.op == BinaryOperation::kShiftLeft ||
                   inst.op == BinaryOperation::kShiftRight) {
          EvalIntShift(inst.op == BinaryOperation::kShiftLeft, lhs, rhs, nn,
                       out, err);
          dst.null_mask = en;
          dst.err_mask = err;
        } else if (inst.op == BinaryOperation::kModulo) {
          EvalIntDivMod(/*is_mod=*/true, lhs, rhs, nn, program, inst.rhs,
                        scratch, src.literals, out, err, outcome.replay_mask);
          dst.null_mask = en;
          dst.err_mask = err;
        } else {
          dst.null_mask = 0ULL;
          dst.err_mask = active;
        }
        break;
      }
      case kCallBuiltin: {
        using enum ScalarFunctionId;
        uint64_t err = 0ULL;
        uint64_t ok = active;
        for (uint8_t k = 0; k < inst.arity; ++k) {
          const Slot& ak = slots[program.CallArg(id, k)];
          const uint64_t ke = ak.err_mask & ok;
          err |= ke;
          ok &= ~ke;
        }
        uint64_t missing = 0ULL;
        for (uint8_t k = 0; k < inst.arity; ++k) {
          if (k == 1 && inst.builtin == kDateTrunc) continue;
          if (k == 2 && inst.builtin == kDateDiff) continue;
          missing |= slots[program.CallArg(id, k)].null_mask & ok;
        }
        const uint64_t nn = ok & ~missing;
        const Slot& a0 = slots[inst.lhs];
        const ValueType t0 = program.code[inst.lhs].type;

        if (IsIntegerDatePart(inst.builtin)) {
          const int64_t* sv = a0.I64();
          int64_t* out = dst.I64();
          if (t0 == ValueType::kTime) {
            ForEachBit(nn, [&](uint32_t l) noexcept {
              const int64_t ns = sv[l];
              if (!IsValidTimeNanos(ns)) {
                err |= (uint64_t{1} << l);
                return;
              }
              out[l] = ExtractTimePart(inst.builtin, ns);
            });
          } else {
            ForEachBit(nn, [&](uint32_t l) noexcept {
              const int64_t days = sv[l];
              if (days < kDateMinDays || days > kDateMaxDays) {
                err |= (uint64_t{1} << l);
                return;
              }
              out[l] = ExtractDatePart(inst.builtin, days);
            });
          }
          dst.null_mask = missing;
          dst.err_mask = err;
          break;
        }

        if (inst.builtin == kUnixDate && t0 == ValueType::kDate) {
          const int64_t* sv = a0.I64();
          int64_t* out = dst.I64();
          ForEachBit(nn, [&](uint32_t l) noexcept { out[l] = sv[l]; });
          dst.null_mask = missing;
          dst.err_mask = 0ULL;
          break;
        }

        if (inst.builtin == kDateFromUnixDate && t0 == ValueType::kInt64) {
          const int64_t* sv = a0.I64();
          int64_t* out = dst.I64();
          ForEachBit(nn, [&](uint32_t l) noexcept {
            const int64_t days = sv[l];
            if (days < kDateMinDays || days > kDateMaxDays) {
              err |= (uint64_t{1} << l);
              return;
            }
            out[l] = days;
          });
          dst.null_mask = missing;
          dst.err_mask = err;
          break;
        }

        if (inst.builtin == kConcat) {
          const uint64_t call_act = nn & ~uncaught_err;
          const uint64_t nm = missing | (nn & uncaught_err);
          if (call_act != 0ULL && !EvalConcatN(program, id, slots, call_act,
                                               dst, err, arena, outcome)) {
            return false;
          }
          dst.null_mask = nm & ~err;
          dst.err_mask = err;
          break;
        }

        if (inst.builtin == kGreatest || inst.builtin == kLeast) {
          if (nn != 0ULL) EvalGreatestLeastN(program, id, slots, nn, dst);
          dst.null_mask = missing;
          dst.err_mask = err;
          break;
        }

        if (LambScalar::SliceInput(t0)) {
          if (LambScalar::SliceInput(inst.type)) {
            const uint64_t call_act = nn & ~uncaught_err;
            uint64_t nm = missing | (nn & uncaught_err);
            if (call_act != 0ULL) {
              if (arena == nullptr) {
                RecordFatal(outcome, nullptr, StatusCode::kCorrupt,
                            static_cast<uint32_t>(std::countr_zero(call_act)));
                return false;
              }
              const uint32_t a1_id =
                  inst.arity >= 2 ? program.CallArg(id, 1) : 0U;
              const uint32_t a2_id =
                  inst.arity == 3 ? program.CallArg(id, 2) : 0U;
              const bool text_rhs =
                  inst.arity >= 2 &&
                  LambScalar::SliceInput(program.code[a1_id].type);
              const bool text_third =
                  inst.arity == 3 &&
                  LambScalar::SliceInput(program.code[a2_id].type);
              const bool bytes = t0 == ValueType::kBytes;
              uint64_t m = call_act;
              while (m != 0ULL) {
                const auto l = static_cast<uint32_t>(std::countr_zero(m));
                m &= m - 1ULL;
                const std::optional<std::string_view> second =
                    text_rhs ? std::optional{slots[a1_id].Slice()[l].view}
                             : std::nullopt;
                const int64_t arg_i =
                    (inst.arity >= 2 && !text_rhs) ? slots[a1_id].I64()[l] : 0;
                const std::optional<int64_t> len_i =
                    (inst.arity == 3 && !text_third)
                        ? std::optional{slots[a2_id].I64()[l]}
                        : std::nullopt;
                const std::optional<std::string_view> repl =
                    text_third ? std::optional{slots[a2_id].Slice()[l].view}
                               : std::nullopt;
                outcome.arena_dirty = true;
                try {
                  StatusOr<const StringSlice*> res =
                      arena->TextResult(inst.builtin, bytes, a0.Slice()[l].view,
                                        second, arg_i, len_i, repl);
                  if (!res.HasValue()) {
                    const Status& st = res.GetStatus();
                    if (IsFatalStatus(st)) {
                      RecordFatal(outcome, arena, st.GetCode(), l);
                      return false;
                    }
                    err |= (uint64_t{1} << l);
                    outcome.sql_err_code = st.GetCode();
                  } else if (res.Value() == nullptr) {
                    nm |= (uint64_t{1} << l);
                  } else {
                    dst.Slice()[l] =
                        SliceLane{res.Value()->View(), res.Value()};
                  }
                } catch (const std::bad_alloc&) {
                  RecordFatal(outcome, arena, StatusCode::kMemoryLimitExceeded,
                              l);
                  return false;
                } catch (...) {
                  RecordReplay(outcome, l);
                  return false;
                }
              }
            }
            dst.null_mask = nm & ~err;
            dst.err_mask = err;
            break;
          }

          const bool byte_len = LambScalar::ByteLength(inst.builtin, t0);
          const bool char_len = inst.builtin == kLength ||
                                inst.builtin == kCharLength ||
                                inst.builtin == kCharacterLength;
          const bool affix =
              inst.builtin == kStartsWith || inst.builtin == kEndsWith;
          if (byte_len || char_len || affix || inst.builtin == kAscii) {
            const SliceLane* s0 = a0.Slice();
            int64_t* out = dst.I64();
            if (byte_len) {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                out[l] = static_cast<int64_t>(s0[l].view.size());
              });
            } else if (char_len) {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                out[l] = Utf8CodePointCountSwar(s0[l].view);
              });
            } else if (affix) {
              const SliceLane* s1 = slots[inst.rhs].Slice();
              const bool ends = inst.builtin == kEndsWith;
              ForEachBit(nn, [&](uint32_t l) noexcept {
                out[l] = (ends ? s0[l].view.ends_with(s1[l].view)
                               : s0[l].view.starts_with(s1[l].view))
                             ? 1
                             : 0;
              });
            } else {
              const bool check_ascii = t0 != ValueType::kBytes;
              ForEachBit(nn, [&](uint32_t l) noexcept {
                const std::string_view sv = s0[l].view;
                if (sv.empty()) {
                  out[l] = 0;
                  return;
                }
                const auto b = static_cast<uint8_t>(sv[0]);
                if (check_ascii && b > 127U) {
                  err |= (uint64_t{1} << l);
                } else {
                  out[l] = static_cast<int64_t>(b);
                }
              });
            }
            dst.null_mask = missing;
            dst.err_mask = err;
            break;
          }

          const uint64_t call_act = nn & ~uncaught_err;
          uint64_t nm = missing | (nn & uncaught_err);
          const uint32_t a1_id = inst.arity >= 2 ? program.CallArg(id, 1) : 0U;
          const uint32_t a2_id = inst.arity == 3 ? program.CallArg(id, 2) : 0U;
          const bool bytes = t0 == ValueType::kBytes;
          uint64_t m = call_act;
          while (m != 0ULL) {
            const auto l = static_cast<uint32_t>(std::countr_zero(m));
            m &= m - 1ULL;
            const std::string_view sv1 = inst.arity >= 2
                                             ? slots[a1_id].Slice()[l].view
                                             : std::string_view{};
            const int64_t pos = inst.arity == 3 ? slots[a2_id].I64()[l] : 1;
            if (!StoreHelperValue(
                    inst.type, false, l, dst, nm, err, arena, outcome, [&] {
                      return ExecuteSliceBuiltin(inst.builtin, bytes,
                                                 a0.Slice()[l].view, sv1, pos);
                    })) {
              return false;
            }
          }
          dst.null_mask = nm & ~err;
          dst.err_mask = err;
          break;
        }

        // Inline fixed-width numeric builtins (matches EmitNumericBuiltin).
        bool handled = true;
        uint64_t nm = missing;
        int64_t* out = dst.I64();
        const bool floating = inst.type == ValueType::kDouble;
        switch (inst.builtin) {
          case kSafeAdd:
          case kSafeSubtract:
          case kSafeMultiply:
          case kSafeDivide: {
            const BinaryOperation bop =
                inst.builtin == kSafeAdd        ? BinaryOperation::kAdd
                : inst.builtin == kSafeSubtract ? BinaryOperation::kSubtract
                : inst.builtin == kSafeMultiply ? BinaryOperation::kMultiply
                                                : BinaryOperation::kDivide;
            const Slot& a1 = slots[inst.rhs];
            const ValueType t1 = program.code[inst.rhs].type;
            uint64_t invalid = 0ULL;
            if (floating) {
              EvalDoubleArith(bop, a0, t0, a1, t1, nn, out, invalid);
            } else {
              EvalIntArith(bop, a0, a1, nn, false, out, invalid);
            }
            nm |= invalid;
            break;
          }
          case kSafeNegate: {
            const int64_t* sv = a0.I64();
            if (t0 == ValueType::kDouble) {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                out[l] = std::bit_cast<int64_t>(std::bit_cast<uint64_t>(sv[l]) ^
                                                kF64SignMask);
              });
            } else {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                int64_t r = 0;
                if (__builtin_sub_overflow(int64_t{0}, sv[l], &r)) {
                  nm |= (uint64_t{1} << l);
                } else {
                  out[l] = r;
                }
              });
            }
            break;
          }
          case kAbs: {
            const int64_t* sv = a0.I64();
            if (t0 == ValueType::kDouble) {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                out[l] = std::bit_cast<int64_t>(std::bit_cast<uint64_t>(sv[l]) &
                                                kF64MagMask);
              });
            } else {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                const int64_t v = sv[l];
                if (v == INT64_MIN) {
                  err |= (uint64_t{1} << l);
                } else {
                  out[l] = v < 0 ? -v : v;
                }
              });
            }
            break;
          }
          case kSign: {
            const int64_t* sv = a0.I64();
            if (t0 == ValueType::kDouble) {
              const int64_t pos1 = std::bit_cast<int64_t>(1.0);
              const int64_t neg1 = std::bit_cast<int64_t>(-1.0);
              ForEachBit(nn, [&](uint32_t l) noexcept {
                const double x = std::bit_cast<double>(sv[l]);
                if (std::isnan(x)) {
                  out[l] = sv[l];
                } else {
                  out[l] = x > 0.0 ? pos1 : (x < 0.0 ? neg1 : 0);
                }
              });
            } else {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                const int64_t v = sv[l];
                out[l] = (v > 0 ? 1 : 0) - (v < 0 ? 1 : 0);
              });
            }
            break;
          }
          case kIsInf:
          case kIsNan: {
            if (t0 != ValueType::kDouble) {
              ForEachBit(nn, [&](uint32_t l) noexcept { out[l] = 0; });
            } else {
              const int64_t* sv = a0.I64();
              const bool want_inf = inst.builtin == kIsInf;
              ForEachBit(nn, [&](uint32_t l) noexcept {
                const uint64_t u = std::bit_cast<uint64_t>(sv[l]);
                out[l] = (want_inf ? IsInfF64Bits(u) : IsNanF64Bits(u)) ? 1 : 0;
              });
            }
            break;
          }
          case kRound:
          case kTrunc:
          case kTruncate:
          case kCeil:
          case kCeiling:
          case kFloor: {
            if (inst.arity >= 2) {
              handled = false;
              break;
            }
            const int64_t* sv = a0.I64();
            if (t0 != ValueType::kDouble) {
              ForEachBit(nn, [&](uint32_t l) noexcept { out[l] = sv[l]; });
            } else {
              ForEachBit(nn, [&](uint32_t l) noexcept {
                const double x = std::bit_cast<double>(sv[l]);
                if (inst.builtin == kFloor) {
                  out[l] = std::bit_cast<int64_t>(std::floor(x));
                } else if (inst.builtin == kCeil || inst.builtin == kCeiling) {
                  out[l] = std::bit_cast<int64_t>(std::ceil(x));
                } else if (std::isnan(x)) {
                  out[l] = sv[l];
                } else if (inst.builtin == kRound) {
                  out[l] = std::bit_cast<int64_t>(std::round(x));
                } else {
                  out[l] = std::bit_cast<int64_t>(std::trunc(x));
                }
              });
            }
            break;
          }
          case kInternalBitAnd: {
            const int64_t* lv = a0.I64();
            const int64_t* rv = slots[inst.rhs].I64();
            ForEachBit(nn,
                       [&](uint32_t l) noexcept { out[l] = lv[l] & rv[l]; });
            break;
          }
          case kInternalBitOr: {
            const int64_t* lv = a0.I64();
            const int64_t* rv = slots[inst.rhs].I64();
            ForEachBit(nn,
                       [&](uint32_t l) noexcept { out[l] = lv[l] | rv[l]; });
            break;
          }
          case kInternalBitXor: {
            const int64_t* lv = a0.I64();
            const int64_t* rv = slots[inst.rhs].I64();
            ForEachBit(nn,
                       [&](uint32_t l) noexcept { out[l] = lv[l] ^ rv[l]; });
            break;
          }
          case kInternalShiftLeft:
          case kInternalShiftRight:
            EvalIntShift(inst.builtin == kInternalShiftLeft, a0,
                         slots[inst.rhs], nn, out, err);
            break;
          case kDiv:
          case kMod:
            EvalIntDivMod(inst.builtin == kMod, a0, slots[inst.rhs], nn,
                          program, inst.rhs, scratch, src.literals, out, err,
                          outcome.replay_mask);
            break;
          case kBitCount: {
            const int64_t* sv = a0.I64();
            ForEachBit(nn, [&](uint32_t l) noexcept {
              out[l] = std::popcount(std::bit_cast<uint64_t>(sv[l]));
            });
            break;
          }
          case kSqrt: {
            ForEachBit(nn, [&](uint32_t l) noexcept {
              const double x = LaneAsDouble(a0, t0, l);
              if (x < 0.0) {
                err |= (uint64_t{1} << l);
              } else {
                out[l] = std::bit_cast<int64_t>(std::sqrt(x));
              }
            });
            break;
          }
          case kIeeeDivide: {
            const Slot& a1 = slots[inst.rhs];
            const ValueType t1 = program.code[inst.rhs].type;
            ForEachBit(nn, [&](uint32_t l) noexcept {
              out[l] = std::bit_cast<int64_t>(LaneAsDouble(a0, t0, l) /
                                              LaneAsDouble(a1, t1, l));
            });
            break;
          }
          default:
            handled = false;
            break;
        }
        if (!handled) {
          const uint64_t call_act = nn & ~uncaught_err;
          nm |= nn & uncaught_err;
          uint64_t m = call_act;
          while (m != 0ULL) {
            const auto l = static_cast<uint32_t>(std::countr_zero(m));
            m &= m - 1ULL;
            if (!StoreHelperValue(
                    inst.type, false, l, dst, nm, err, arena, outcome, [&] {
                      std::array<Value, 3> args;
                      for (uint8_t k = 0; k < inst.arity; ++k) {
                        const uint32_t aid = program.CallArg(id, k);
                        const Slot& ak = slots[aid];
                        if (((ak.null_mask >> l) & 1ULL) != 0ULL) {
                          args[k] = Value();
                          continue;
                        }
                        const ValueType tk = program.code[aid].type;
                        if (LambScalar::SliceInput(tk)) {
                          const std::string_view sv = ak.Slice()[l].view;
                          args[k] = tk == ValueType::kBytes
                                        ? Value::Bytes(sv)
                                        : Value(std::string(sv));
                        } else {
                          args[k] = LambScalar::FixedValue(tk, ak.I64()[l]);
                        }
                      }
                      return ExecuteFixedBuiltin(
                          inst.builtin,
                          std::span<const Value>(args.data(), inst.arity));
                    })) {
              return false;
            }
          }
        }
        dst.null_mask = nm & ~err;
        dst.err_mask = err;
        break;
      }
    }

    if (inst.type == ValueType::kDate) {
      clamp_date(dst, active);
    }
    note_uncaught(id, dst.err_mask);
    uncaught_err |= outcome.replay_mask;
  }
  return true;
}

[[nodiscard]] size_t RootCount(const LambScalar& p) noexcept {
  return p.outputs.empty() ? 1U : p.outputs.size();
}

[[nodiscard]] uint32_t RootId(const LambScalar& p, size_t idx) noexcept {
  return p.outputs.empty() ? static_cast<uint32_t>(p.code.size() - 1U)
                           : p.outputs[idx];
}

[[nodiscard]] size_t TotalOutputCount(
    std::span<const LambScalar* const> projections) noexcept {
  if (projections.size() == 1U && !projections[0]->outputs.empty()) {
    return projections[0]->outputs.size();
  }
  return projections.size();
}

[[nodiscard]] size_t EstimateStageBytesPerRow(
    const LambScalar* filter,
    std::span<const LambScalar* const> projections) noexcept {
  size_t bpr = 0;
  auto add_type = [&](ValueType t) noexcept {
    if (LambScalar::FixedWidth(t)) {
      bpr += sizeof(int64_t);
    } else if (LambScalar::SliceInput(t)) {
      bpr += sizeof(StringSlice);
    } else if (t == ValueType::kNumeric) {
      bpr += sizeof(Value);
    }
  };
  auto add_frame = [&](const LambScalar& p, bool is_proj) noexcept {
    for (const auto& inst : p.code) {
      if (inst.kind == LambScalar::Kind::kInput) add_type(inst.type);
    }
    if (is_proj) {
      const size_t rc = RootCount(p);
      for (size_t r = 0; r < rc; ++r) add_type(p.code[RootId(p, r)].type);
    }
  };
  if (filter != nullptr) {
    add_frame(*filter, false);
    bpr += sizeof(uint32_t);
  }
  for (const LambScalar* p : projections) add_frame(*p, true);
  return std::max<size_t>(bpr, 16U);
}

// Validates `stage.regions` (rejecting CutReason::kExpand on scalar stages and
// verifying contiguous op slices and domain progression) and resolves the
// outer cache-aware tile row count.
[[nodiscard]] Status ResolveStageRegions(
    const StageProgram& stage, const TileSizingOptions& base_sizing,
    StageProgram::KernelRegion* fallback_region,
    std::span<const StageProgram::KernelRegion>* out_regions,
    uint32_t* out_tile_rows) noexcept {
  if (stage.regions.empty()) {
    const uint32_t tile_rows = ComputeCacheAwareTileRows(base_sizing);
    *fallback_region = StageProgram::KernelRegion{
        .op_begin = 0U,
        .op_end = static_cast<uint32_t>(stage.ops.size()),
        .domain_in = stage.ops.front().domain_in,
        .domain_out = stage.ops.back().domain_out,
        .tile_rows = tile_rows,
        .entry_cut = StageProgram::CutReason::kNone,
        .uses_k5b_window = false,
    };
    *out_regions =
        std::span<const StageProgram::KernelRegion>(fallback_region, 1U);
    *out_tile_rows = tile_rows;
    return Status::kSuccess;
  }

  uint32_t expected_op = 0U;
  uint32_t expected_domain = 0U;
  uint32_t outer_tile = UINT32_MAX;
  for (const StageProgram::KernelRegion& region : stage.regions) {
    if (region.op_begin != expected_op || region.op_end <= region.op_begin ||
        region.op_end > stage.ops.size()) {
      return Status(StatusCode::kInvalidArgument);
    }
    if (region.entry_cut == StageProgram::CutReason::kExpand) {
      return Status(StatusCode::kInvalidArgument);
    }
    if (region.domain_in != expected_domain ||
        region.domain_out < region.domain_in ||
        region.domain_out >= stage.domains.size() ||
        region.domain_in != stage.ops[region.op_begin].domain_in ||
        region.domain_out != stage.ops[region.op_end - 1U].domain_out) {
      return Status(StatusCode::kInvalidArgument);
    }
    uint32_t r_tile = region.tile_rows;
    if (r_tile == 0U) {
      TileSizingOptions t_opts = base_sizing;
      t_opts.has_k5b_window = region.uses_k5b_window;
      r_tile = ComputeCacheAwareTileRows(t_opts);
    }
    if (region.uses_k5b_window &&
        r_tile > TileSizingOptions::kMaxNarrowTileRows) {
      r_tile = TileSizingOptions::kMaxNarrowTileRows;
    }
    outer_tile = std::min(outer_tile, r_tile);
    expected_op = region.op_end;
    expected_domain = region.domain_out;
  }
  if (expected_op != stage.ops.size() || outer_tile == 0U) {
    return Status(StatusCode::kInvalidArgument);
  }
  *out_regions = stage.regions;
  *out_tile_rows = outer_tile;
  return Status::kSuccess;
}

[[nodiscard]] bool ValidateDecimalFrame(
    const LambScalar& program,
    std::span<const LambScalar::DecimalInput> specs) noexcept {
  if (specs.empty()) return true;
  if (specs.size() != program.num_inputs) return false;
  for (size_t s = 0; s < specs.size(); ++s) {
    const auto& spec = specs[s];
    if (spec.layout == DecimalLayout::kNone) {
      if (spec.scale != kUnspecifiedDecimalScale) return false;
    } else if (spec.layout == DecimalLayout::kDec64 ||
               spec.layout == DecimalLayout::kDec128) {
      if (spec.scale > Numeric128::kMaxNumericScale) return false;
      bool is_numeric = false;
      for (const auto& inst : program.code) {
        if (inst.kind == LambScalar::Kind::kInput && inst.lhs == s &&
            inst.type == ValueType::kNumeric) {
          is_numeric = true;
          break;
        }
      }
      if (!is_numeric) return false;
    } else {
      return false;
    }
  }
  return true;
}

[[nodiscard]] bool ComputeMaxFrameScratch(
    const LambScalar* filter, std::span<const LambScalar* const> projections,
    uint32_t lane_cap, size_t* out_max) noexcept {
  size_t max_bytes = 0;
  FrameLayout layout;
  if (filter != nullptr) {
    if (!ComputeFrameLayout(*filter, lane_cap, &layout)) return false;
    max_bytes = std::max(max_bytes, layout.total_bytes);
  }
  for (const LambScalar* p : projections) {
    if (!ComputeFrameLayout(*p, lane_cap, &layout)) return false;
    max_bytes = std::max(max_bytes, layout.total_bytes);
  }
  *out_max = max_bytes;
  return true;
}

[[nodiscard]] uint64_t ComputeFrameRootErrors(const LambScalar& program,
                                              const Slot* slots,
                                              uint64_t active,
                                              uint64_t replay_mask) noexcept {
  uint64_t err = replay_mask & active;
  if (program.outputs.empty()) {
    err |= slots[program.code.size() - 1U].err_mask & active;
  } else {
    for (const uint32_t r : program.outputs) {
      err |= slots[r].err_mask & active;
    }
  }
  return err;
}

[[nodiscard]] uint64_t ComputeFilterPassMask(const Slot& root, uint64_t active,
                                             uint64_t err) noexcept {
  const uint64_t cand = active & ~err & ~root.null_mask;
  if (cand == 0ULL) return 0ULL;
  const int64_t* v = root.I64();
  uint64_t pass = 0ULL;
  ForEachBit(cand, [&](uint32_t l) noexcept {
    if (v[l] != 0) pass |= (uint64_t{1} << l);
  });
  return pass;
}

// S1/S2/S9: precomputed two-cluster (cheap fixed-width -> gated heavy)
// topological evaluation schedule for pure, error-free, fatal-free AND filters
// at `kRootMask`. Each instruction appears in the first conjunct cone that
// needs it; because `cur_mask` shrinks monotonically across steps, every
// shared operand is already valid on all surviving lanes.
struct FilterClusterSchedule {
  struct Step {
    uint32_t root_id{};
    uint32_t begin{};
    uint32_t end{};
  };
  std::vector<Step> steps;
  std::vector<uint32_t> insts;
  size_t cheap_count{0};
  bool emit_empty_mask_check{false};

  [[nodiscard]] bool Active() const noexcept { return steps.size() > 1U; }
};

[[nodiscard]] FilterClusterSchedule BuildFilterClusterSchedule(
    const LambScalar& filter) noexcept {
  if (!filter.outputs.empty() || filter.code.size() < 3U ||
      filter.NeedsArena()) {
    return {};
  }
  const auto root = static_cast<uint32_t>(filter.code.size() - 1U);
  const auto& rinst = filter.code[root];
  if (rinst.kind != LambScalar::Kind::kBinary ||
      rinst.op != BinaryOperation::kAnd ||
      filter.MaskOf(root) != LambScalar::kRootMask) {
    return {};
  }
  try {
    const std::vector<uint32_t> ordered = PlanConjunctOrder(filter, root);
    if (ordered.size() <= 1U) return {};
    const StageOptResult analysis =
        AnalyzeLambScalar(filter, {.root_true_only = true});
    const PredicateClusterPlan clusters =
        PlanPredicateClusters(filter, analysis);
    auto in_list = [](const std::vector<uint32_t>& v, uint32_t id) noexcept {
      return std::ranges::find(v, id) != v.end();
    };
    std::vector<uint32_t> seq;
    seq.reserve(ordered.size());
    for (const uint32_t id : ordered) {
      if (in_list(clusters.cheap_simd_ids, id)) seq.push_back(id);
    }
    const size_t cheap_count = seq.size();
    for (const uint32_t id : ordered) {
      if (in_list(clusters.gated_heavy_ids, id)) seq.push_back(id);
    }
    if (seq.size() != ordered.size() || seq.size() <= 1U) return {};

    FilterClusterSchedule sched;
    sched.cheap_count = cheap_count;
    sched.emit_empty_mask_check = clusters.emit_empty_mask_check;
    sched.steps.reserve(seq.size());
    sched.insts.reserve(filter.code.size());
    std::vector<uint8_t> emitted(filter.code.size(), 0U);
    std::vector<uint32_t> stack;
    for (const uint32_t cid : seq) {
      if (filter.code[cid].type != ValueType::kInt64) return {};
      const auto begin = static_cast<uint32_t>(sched.insts.size());
      if (emitted[cid] == 0U) {
        stack.clear();
        stack.push_back(cid);
        while (!stack.empty()) {
          const uint32_t cur = stack.back();
          stack.pop_back();
          if (emitted[cur] != 0U) continue;
          if (filter.MaskOf(cur) != LambScalar::kRootMask) return {};
          if (filter.code[cur].kind == LambScalar::Kind::kInput &&
              filter.code[cur].type == ValueType::kNumeric) {
            return {};
          }
          emitted[cur] = 1U;
          sched.insts.push_back(cur);
          filter.ForEachOperand(cur, [&](uint32_t child, LambScalar::Mask) {
            if (emitted[child] == 0U) stack.push_back(child);
          });
        }
        std::sort(sched.insts.begin() + begin, sched.insts.end());
      }
      sched.steps.push_back(
          {cid, begin, static_cast<uint32_t>(sched.insts.size())});
    }
    return sched;
  } catch (const std::bad_alloc&) {
    return {};
  }
}

[[nodiscard]] bool EvalFilterFrame(
    const LambScalar& filter, const FilterClusterSchedule& sched,
    const FrameInputSource& fsrc, const BoundScratch& bs, uint64_t mt_begin,
    uint32_t mt_len, uint64_t active_mask, LambStageArena* arena,
    EvalOutcome& outcome, uint64_t* out_pass, uint64_t* out_err) noexcept {
  if (!sched.Active()) {
    if (!EvalFrame(filter, fsrc, bs, mt_begin, mt_len, active_mask, arena,
                   outcome)) {
      return false;
    }
    const uint64_t f_err = ComputeFrameRootErrors(filter, bs.slots, active_mask,
                                                  outcome.replay_mask);
    *out_err = f_err;
    *out_pass = ComputeFilterPassMask(bs.slots[filter.code.size() - 1U],
                                      active_mask, f_err);
    return true;
  }
  uint64_t cur = active_mask;
  uint64_t err = 0ULL;
  auto run_step = [&](const FilterClusterSchedule::Step& step) noexcept {
    if (step.end > step.begin) {
      const std::span<const uint32_t> slice(sched.insts.data() + step.begin,
                                            step.end - step.begin);
      if (!EvalFrame(filter, fsrc, bs, mt_begin, mt_len, cur, arena, outcome,
                     slice)) {
        return false;
      }
    }
    const uint64_t s_err =
        (bs.slots[step.root_id].err_mask | outcome.replay_mask) & cur;
    err |= s_err;
    cur = ComputeFilterPassMask(bs.slots[step.root_id], cur, s_err);
    return true;
  };
  for (size_t i = 0; i < sched.cheap_count && cur != 0ULL; ++i) {
    if (!run_step(sched.steps[i])) return false;
  }
  if (sched.emit_empty_mask_check && cur == 0ULL) {
    *out_err = err;
    *out_pass = 0ULL;
    return true;
  }
  for (size_t i = sched.cheap_count; i < sched.steps.size() && cur != 0ULL;
       ++i) {
    if (!run_step(sched.steps[i])) return false;
  }
  *out_err = err;
  *out_pass = cur;
  return true;
}

// S3: emits matching logical row ordinals using the chosen mask representation
// (skip on empty, dense iota on all/contiguous range, cttz on sparse/bitmask).
[[nodiscard]] uint64_t EmitSelectedRows(uint32_t* dst, uint64_t out_count,
                                        uint64_t mt_begin, uint32_t mt_len,
                                        uint64_t pass_mask) noexcept {
  const auto pass_cnt = static_cast<uint32_t>(std::popcount(pass_mask));
  const double sel =
      static_cast<double>(pass_cnt) / static_cast<double>(mt_len);
  const uint32_t first =
      pass_cnt == 0U ? 0U : static_cast<uint32_t>(std::countr_zero(pass_mask));
  const bool contiguous =
      pass_cnt > 0U && ((pass_mask >> first) == LowBits(pass_cnt));
  switch (ChooseMaskRepr(mt_len, sel, contiguous)) {
    case MaskRepr::kEmpty:
      return out_count;
    case MaskRepr::kAll: {
      const auto base = static_cast<uint32_t>(mt_begin);
      for (uint32_t l = 0; l < mt_len; ++l) dst[out_count + l] = base + l;
      return out_count + mt_len;
    }
    case MaskRepr::kRange: {
      const auto base = static_cast<uint32_t>(mt_begin + first);
      for (uint32_t l = 0; l < pass_cnt; ++l) dst[out_count + l] = base + l;
      return out_count + pass_cnt;
    }
    case MaskRepr::kRowListU16:
    case MaskRepr::kRowListU32:
    case MaskRepr::kBitmask:
    case MaskRepr::kRunWeighted: {
      uint64_t pos = out_count;
      ForEachBit(pass_mask, [&](uint32_t l) noexcept {
        dst[pos++] = static_cast<uint32_t>(mt_begin + l);
      });
      return pos;
    }
  }
  return out_count;
}

// Writes one root Slot's active lanes into a TileColumnWriter (DPS).
[[nodiscard]] Status StoreRootToTileWriter(
    const Slot& root, ValueType type, uint64_t pass_mask, uint32_t mt_len,
    uint32_t out_pos, TileColumnWriter& writer, uint64_t& pending_nw,
    uint32_t& null_count, TileArena& out_arena, uint32_t* fail_lane,
    bool copy_slices = true) noexcept {
  if (pass_mask == 0ULL) return Status::kSuccess;
  uint64_t* null_bm = writer.NullBitmap();
  if (pass_mask == LowBits(mt_len) && LambScalar::FixedWidth(type)) {
    const uint64_t nm = root.null_mask & pass_mask;
    auto* dst = static_cast<std::byte*>(writer.Data()) +
                static_cast<size_t>(out_pos) * sizeof(int64_t);
    if (nm == 0ULL) {
      std::memcpy(dst, root.I64(),
                  static_cast<size_t>(mt_len) * sizeof(int64_t));
    } else if (nm == pass_mask) {
      std::memset(dst, 0, static_cast<size_t>(mt_len) * sizeof(int64_t));
    } else {
      const int64_t* src = root.I64();
      constexpr int64_t kZero = 0;
      for (uint32_t l = 0; l < mt_len; ++l) {
        const int64_t* p = ((nm >> l) & 1ULL) != 0ULL ? &kZero : &src[l];
        std::memcpy(dst + static_cast<size_t>(l) * sizeof(int64_t), p,
                    sizeof(int64_t));
      }
    }
    AppendNullBits(null_bm, pending_nw, out_pos, nm, mt_len);
    null_count += static_cast<uint32_t>(std::popcount(nm));
    return Status::kSuccess;
  }

  uint32_t pos = out_pos;
  uint64_t m = pass_mask;
  while (m != 0ULL) {
    const auto l = static_cast<uint32_t>(std::countr_zero(m));
    m &= m - 1ULL;
    const bool is_null = ((root.null_mask >> l) & 1ULL) != 0ULL;
    if (is_null) {
      if (LambScalar::FixedWidth(type)) {
        std::memset(static_cast<std::byte*>(writer.Data()) +
                        static_cast<size_t>(pos) * sizeof(int64_t),
                    0, sizeof(int64_t));
      } else if (LambScalar::SliceInput(type)) {
        std::memset(&writer.DataAs<StringSlice>()[pos], 0, sizeof(StringSlice));
      }
      // kBoxedValue slots are already default-constructed to SQL NULL Value{}.
      ++null_count;
    } else if (LambScalar::FixedWidth(type)) {
      std::memcpy(static_cast<std::byte*>(writer.Data()) +
                      static_cast<size_t>(pos) * sizeof(int64_t),
                  &root.I64()[l], sizeof(int64_t));
    } else if (LambScalar::SliceInput(type)) {
      const SliceLane& sl = root.Slice()[l];
      if (!copy_slices && sl.desc != nullptr) {
        writer.DataAs<StringSlice>()[pos] = *sl.desc;
      } else {
        StatusOr<StringSlice> stored = out_arena.StoreSlice(sl.view);
        if (!stored.HasValue()) {
          *fail_lane = l;
          return stored.GetStatus();
        }
        writer.DataAs<StringSlice>()[pos] = stored.Value();
      }
    } else {
      try {
        writer.DataAs<Value>()[pos] = Value::Numeric(root.Num()[l]);
      } catch (const std::bad_alloc&) {
        *fail_lane = l;
        return Status(StatusCode::kMemoryLimitExceeded);
      }
    }
    AppendNullBit(null_bm, pending_nw, pos, is_null);
    ++pos;
  }
  return Status::kSuccess;
}

// ============================================================================
// C1/C2/C4/C6: Codec-aware Tier C0 execution state
// ============================================================================

[[nodiscard]] bool IsImmutableSingleRootProgram(
    const LambScalar& program) noexcept {
  if (!program.outputs.empty() || program.code.empty()) return false;
  for (const auto& inst : program.code) {
    if (inst.kind == LambScalar::Kind::kInSet) return false;
    if (inst.kind == LambScalar::Kind::kCallBuiltin &&
        GetScalarFunctionTraits(inst.builtin).volatility !=
            Volatility::kImmutable) {
      return false;
    }
  }
  return true;
}

[[nodiscard]] bool IsCodecHoistableProgram(const LambScalar& program) noexcept {
  if (!IsImmutableSingleRootProgram(program)) return false;
  const auto meta = program.Analyze();
  for (size_t i = 0; i < program.code.size(); ++i) {
    if (meta[i].HasFatal()) return false;
  }
  return true;
}

[[nodiscard]] CodecDesc BuildTileCodecDesc(const TileColumnView& col,
                                           bool has_pins) noexcept {
  CodecDesc d;
  d.value_type = col.logical_type;
  d.visibility = BlockVisibility::kAllVisible;
  d.is_unsigned = col.IsUnsigned();
  d.has_null = col.HasNulls();
  const size_t elem_bits = col.phys_type.ElementBytes() * 8U;
  d.width_bits = static_cast<uint8_t>(
      elem_bits == 0U ? 8U : std::min<size_t>(elem_bits, 64U));
  const auto ctag = static_cast<uint8_t>(col.collation);
  d.collation = ctag <= 2U ? ctag : 0U;
  d.source_kind =
      (has_pins && col.phys_type.kind != PhysTypeKind::kBoxedValue &&
       (LambScalar::SliceInput(col.logical_type) ||
        col.encoding == TileEncoding::kDict))
          ? CodecSourceKind::kTlcs
          : CodecSourceKind::kPax;
  switch (col.encoding) {
    case TileEncoding::kConst:
      d.canonical_repr = CanonicalRepr::kConst;
      d.pax_scheme = PaxChunk::Scheme::kConst;
      d.tlcs_encoding = TlcsColumnEncoding::kConstNull;
      break;
    case TileEncoding::kRle:
      d.canonical_repr = CanonicalRepr::kRle;
      d.pax_scheme = PaxChunk::Scheme::kRle;
      d.rle_run_id = col.meta.rle.run_id;
      break;
    case TileEncoding::kDict:
      d.canonical_repr = CanonicalRepr::kDictCodes;
      d.pax_scheme = col.meta.dict.ordered ? PaxChunk::Scheme::kOpDict
                                           : PaxChunk::Scheme::kDict;
      d.tlcs_encoding = TlcsColumnEncoding::kNarrowDict;
      d.dict_kind = TlcsDictKind::kCompleteNarrow;
      d.dict_id = col.meta.dict.dict_id;
      d.dict_gen = col.meta.dict.gen;
      d.dict_size = col.meta.dict.dict_size;
      if (col.meta.dict.code_bytes > 0U) {
        d.width_bits = static_cast<uint8_t>(
            std::min<uint32_t>(col.meta.dict.code_bytes * 8U, 64U));
      }
      break;
    case TileEncoding::kForBp:
      d.canonical_repr = CanonicalRepr::kForBitPack;
      d.pax_scheme = PaxChunk::Scheme::kForBp;
      d.tlcs_encoding = TlcsColumnEncoding::kBitPackedFor;
      d.for_base = col.meta.for_bp.base;
      d.for_step =
          (col.meta.for_bp.stride > 0ULL &&
           col.meta.for_bp.stride <=
               static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
              ? static_cast<int64_t>(col.meta.for_bp.stride)
              : 1;
      if (col.meta.for_bp.bit_width > 0U) {
        d.width_bits = std::min<uint8_t>(col.meta.for_bp.bit_width, 64U);
      }
      break;
    case TileEncoding::kFlat:
    case TileEncoding::kRowRef:
      d.canonical_repr = CanonicalRepr::kFlat;
      d.pax_scheme = PaxChunk::Scheme::kPlain;
      d.tlcs_encoding = TlcsColumnEncoding::kVarChar;
      break;
  }
  return d;
}

struct SingleLaneResult {
  int64_t bits{0};
  bool is_null{false};
  StatusCode err_code{StatusCode::kSuccess};
  bool fatal{false};
};

// Evaluates a single-root fixed-width LambScalar on one physical/logical lane
// `row_idx` of `src`, capturing SQL errors without aborting non-fatal lanes.
[[nodiscard]] SingleLaneResult EvalSingleLaneFixed(
    const LambScalar& program, const FrameInputSource& src, uint64_t row_idx,
    std::byte* scratch_mem, LambStageArena* arena_ptr) noexcept {
  SingleLaneResult res;
  const BoundScratch bs = BindFrameScratch(program, 1U, scratch_mem);
  EvalOutcome outcome;
  if (!EvalFrame(program, src, bs, row_idx, 1U, 1ULL, arena_ptr, outcome)) {
    res.fatal = true;
    res.err_code = outcome.abort_code;
    if (outcome.arena_dirty && arena_ptr != nullptr) arena_ptr->FinishLane();
    return res;
  }
  const uint64_t err =
      ComputeFrameRootErrors(program, bs.slots, 1ULL, outcome.replay_mask);
  const uint32_t rid = RootId(program, 0);
  const Slot& root = bs.slots[rid];
  if (err != 0ULL) {
    res.err_code = (outcome.replay_mask & 1ULL) != 0ULL
                       ? StatusCode::kRuntimeError
                       : outcome.sql_err_code;
    res.is_null = true;
  } else {
    res.is_null = (root.null_mask & 1ULL) != 0ULL;
    res.bits = res.is_null ? 0 : root.I64()[0];
  }
  if (outcome.arena_dirty && arena_ptr != nullptr) arena_ptr->FinishLane();
  return res;
}

[[nodiscard]] constexpr bool DictBitGet(const std::array<uint64_t, 4>& w,
                                        uint32_t c) noexcept {
  return ((w[c >> 6U] >> (c & 63U)) & 1ULL) != 0ULL;
}

constexpr void DictBitSet(std::array<uint64_t, 4>* w, uint32_t c) noexcept {
  (*w)[c >> 6U] |= (1ULL << (c & 63U));
}

[[nodiscard]] constexpr bool DictAnySet(
    const std::array<uint64_t, 4>& w) noexcept {
  return (w[0] | w[1] | w[2] | w[3]) != 0ULL;
}

[[nodiscard]] constexpr bool DictAllSet(const std::array<uint64_t, 4>& w,
                                        uint32_t dsz) noexcept {
  for (uint32_t c = 0; c < dsz; c += 64U) {
    const uint32_t rem = std::min<uint32_t>(64U, dsz - c);
    if ((w[c >> 6U] & LowBits(rem)) != LowBits(rem)) return false;
  }
  return true;
}

constexpr void DictSetRange(std::array<uint64_t, 4>* w, uint32_t lo,
                            uint32_t hi) noexcept {
  for (uint32_t c = lo; c < hi; ++c) {
    DictBitSet(w, c);
  }
}

[[nodiscard]] constexpr BinaryOperation FlipOrdCompareOp(
    BinaryOperation op) noexcept {
  switch (op) {
    case BinaryOperation::kLessThan:
      return BinaryOperation::kGreaterThan;
    case BinaryOperation::kLessThanEquals:
      return BinaryOperation::kGreaterThanEquals;
    case BinaryOperation::kGreaterThan:
      return BinaryOperation::kLessThan;
    case BinaryOperation::kGreaterThanEquals:
      return BinaryOperation::kLessThanEquals;
    default:
      return op;
  }
}

[[nodiscard]] bool TryFillOrderedDictCompare(
    const LambScalar& program, const TileColumnView& col,
    const int64_t* literals, uint32_t dsz, std::array<uint64_t, 4>* eval_bits,
    std::array<uint64_t, 4>* pass_bits) noexcept {
  using K = LambScalar::Kind;
  if (!col.meta.dict.ordered || col.collation != Collation::kNone ||
      col.is_json || col.is_heterogeneous || col.phys_type.is_unsigned ||
      col.meta.dict.values == nullptr || program.code.size() != 3U) {
    return false;
  }
  const auto& root = program.code[2];
  if (root.kind != K::kBinary) return false;
  BinaryOperation op = root.op;
  if (op != BinaryOperation::kEquals && op != BinaryOperation::kNotEquals &&
      op != BinaryOperation::kLessThan &&
      op != BinaryOperation::kLessThanEquals &&
      op != BinaryOperation::kGreaterThan &&
      op != BinaryOperation::kGreaterThanEquals) {
    return false;
  }
  const auto& lhs = program.code[root.lhs];
  const auto& rhs = program.code[root.rhs];
  auto is_const = [](const LambScalar::Inst& inst) noexcept {
    return inst.kind == K::kImm || inst.kind == K::kFrameSlot;
  };
  const LambScalar::Inst* cin = nullptr;
  if (lhs.kind == K::kInput && lhs.lhs == 0U && is_const(rhs)) {
    cin = &rhs;
  } else if (rhs.kind == K::kInput && rhs.lhs == 0U && is_const(lhs)) {
    cin = &lhs;
    op = FlipOrdCompareOp(op);
  } else {
    return false;
  }
  if (cin->type != col.logical_type) return false;
  uint32_t lo = dsz;
  uint32_t hi = dsz;
  if (col.logical_type == ValueType::kInt64 ||
      col.logical_type == ValueType::kDate ||
      col.logical_type == ValueType::kTime) {
    if (col.phys_type.kind != PhysTypeKind::kI64) return false;
    if (cin->kind == K::kFrameSlot && literals == nullptr) return false;
    const int64_t target =
        cin->kind == K::kImm ? program.imm_words[cin->lhs] : literals[cin->lhs];
    const auto* raw = static_cast<const uint8_t*>(col.meta.dict.values);
    auto read_i64 = [raw](uint32_t i) noexcept {
      int64_t v = 0;
      std::memcpy(&v, raw + static_cast<size_t>(i) * sizeof(int64_t),
                  sizeof(int64_t));
      return v;
    };
    uint32_t l = 0U;
    uint32_t r = dsz;
    while (l < r) {
      const uint32_t mid = l + ((r - l) >> 1U);
      if (read_i64(mid) < target) {
        l = mid + 1U;
      } else {
        r = mid;
      }
    }
    lo = l;
    r = dsz;
    while (l < r) {
      const uint32_t mid = l + ((r - l) >> 1U);
      if (!(target < read_i64(mid))) {
        l = mid + 1U;
      } else {
        r = mid;
      }
    }
    hi = l;
  } else if (col.logical_type == ValueType::kVarChar ||
             col.logical_type == ValueType::kBytes) {
    if (col.phys_type.kind != PhysTypeKind::kSlice16) return false;
    if (col.logical_type == ValueType::kVarChar && HasComplianceEnumRanks()) {
      return false;
    }
    std::string_view target;
    if (cin->kind == K::kImm) {
      target = program.ImmText(*cin);
    } else {
      if (literals == nullptr) return false;
      const int64_t off = literals[cin->lhs];
      const int64_t* body = off >= 0 ? (literals + off) : nullptr;
      if (body == nullptr || *body < 0) return false;
      target = LambScalar::LiteralText(body);
    }
    const auto* raw = static_cast<const uint8_t*>(col.meta.dict.values);
    auto read_slice = [raw](uint32_t i) noexcept {
      StringSlice s;
      std::memcpy(&s, raw + static_cast<size_t>(i) * sizeof(StringSlice),
                  sizeof(StringSlice));
      return s;
    };
    uint32_t l = 0U;
    uint32_t r = dsz;
    while (l < r) {
      const uint32_t mid = l + ((r - l) >> 1U);
      if (read_slice(mid).View() < target) {
        l = mid + 1U;
      } else {
        r = mid;
      }
    }
    lo = l;
    r = dsz;
    while (l < r) {
      const uint32_t mid = l + ((r - l) >> 1U);
      if (!(target < read_slice(mid).View())) {
        l = mid + 1U;
      } else {
        r = mid;
      }
    }
    hi = l;
  } else {
    return false;
  }
  DictSetRange(eval_bits, 0U, dsz);
  switch (op) {
    case BinaryOperation::kEquals:
      DictSetRange(pass_bits, lo, hi);
      break;
    case BinaryOperation::kNotEquals:
      DictSetRange(pass_bits, 0U, lo);
      DictSetRange(pass_bits, hi, dsz);
      break;
    case BinaryOperation::kLessThan:
      DictSetRange(pass_bits, 0U, lo);
      break;
    case BinaryOperation::kLessThanEquals:
      DictSetRange(pass_bits, 0U, hi);
      break;
    case BinaryOperation::kGreaterThan:
      DictSetRange(pass_bits, hi, dsz);
      break;
    case BinaryOperation::kGreaterThanEquals:
      DictSetRange(pass_bits, lo, dsz);
      break;
    default:
      return false;
  }
  return true;
}

struct FrameCodecExec {
  enum class Mode : uint8_t {
    kDirect = 0,
    kDictLut = 1,
    kUniform = 2,
    kRle = 3,
  };

  Mode mode{Mode::kDirect};
  size_t tile_col_idx{0};
  uint64_t run_id{0};

  // C4 Dict Functor / Filter LUT (entries 0..dict_size-1 + entry
  // dict_size=NULL), populated lazily on active references (or eagerly only for
  // arena-free unfiltered kDict output emission with fallback to lazy on
  // error).
  uint32_t dict_size{0};
  DictFunctorPlan functor_plan{};
  TileView dict_tile;
  TileView dict_null_tile;
  std::array<int64_t, 257> dict_vals{};
  std::array<StatusCode, 257> dict_errs{};
  std::vector<StringSlice> dict_slices;
  std::array<uint64_t, 4> dict_eval_bits{};
  std::array<uint64_t, 4> dict_null_bits{};
  std::array<uint64_t, 4> dict_pass_bits{};
  std::array<uint64_t, 4> dict_err_bits{};
  bool dict_null_eval{false};
  bool dict_null_in_null_out{true};
  bool dict_null_pass{false};
  bool dict_output_is_slice{false};
  bool emit_dict_output{false};
  bool is_identity{false};

  // C2 Uniform / RLE per-tile cache.
  bool cache_valid{false};
  uint32_t cached_run{UINT32_MAX};
  SingleLaneResult cached{};

  // C6 Sink BufferPin / zero-copy slice forwarding policy.
  bool copy_slices_before_spill{true};
  bool forward_input_pins{false};
};

// Plans C1/C2/C4/C6 codec acceleration for one filter or projection frame.
// Never speculatively poisons caller arenas or aborts on unreferenced entries.
[[nodiscard]] Status InitFrameCodecExec(
    const LambScalar& program, const TileView& input,
    const TierC0FrameBinding& binding, bool is_filter, bool has_filter_stage,
    uint32_t row_count, const uint32_t* in_sel, uint32_t lane_cap,
    std::byte* scratch_mem, LambStageArena* temp_arena, TileArena* out_arena,
    FrameCodecExec* out) {
  *out = FrameCodecExec{};
  const bool has_pins = !input.Pins().empty();
  bool any_encoded_or_pinned = false;
  for (size_t i = 0; i < program.num_inputs; ++i) {
    const TileColumnView& col = input.Col(binding.input_slots[i]);
    if (col.encoding != TileEncoding::kFlat ||
        (has_pins && col.phys_type.kind != PhysTypeKind::kBoxedValue &&
         LambScalar::SliceInput(col.logical_type))) {
      any_encoded_or_pinned = true;
      break;
    }
  }
  if (!any_encoded_or_pinned &&
      (program.num_inputs > 0U || !program.outputs.empty())) {
    return Status::kSuccess;
  }

  std::vector<CodecDesc> codecs;
  try {
    codecs.reserve(program.num_inputs);
    for (size_t i = 0; i < program.num_inputs; ++i) {
      codecs.push_back(
          BuildTileCodecDesc(input.Col(binding.input_slots[i]), has_pins));
    }
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }

  CodecStagePlan stage_plan;
  try {
    stage_plan = PlanCodecStage(program, codecs, /*sink_spills=*/false);
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }

  // C6: Forward input BufferPins zero-copy iff PlanCodecStage authorized it
  // (direct pinned TLCS slice kInput passthrough, non-spilling, arena-free).
  const SinkPinPlan& pin_plan = stage_plan.pin_plan;
  out->forward_input_pins = !is_filter && pin_plan.requires_buffer_pin &&
                            !pin_plan.owns_copy_before_spill && has_pins &&
                            !program.NeedsArena();
  out->copy_slices_before_spill = !out->forward_input_pins;

  if (!stage_plan.boundary_ok) {
    return Status::kSuccess;
  }
  const uint32_t root_id = RootId(program, 0);
  const ValueType root_type = program.code[root_id].type;
  const bool is_fixed_root = LambScalar::FixedWidth(root_type);
  const bool is_str_root =
      root_type == ValueType::kVarChar || root_type == ValueType::kBytes;
  const bool str_lut_candidate =
      is_str_root && !is_filter && !has_filter_stage && in_sel == nullptr &&
      program.num_inputs == 1U && IsImmutableSingleRootProgram(program);
  if (!IsCodecHoistableProgram(program) && !str_lut_candidate) {
    return Status::kSuccess;
  }
  if (!is_fixed_root && !str_lut_candidate) {
    return Status::kSuccess;
  }

  // Verify C3 codec predicate safety on filter inputs.
  if (is_filter) {
    for (const CodecPredPlan& pp : stage_plan.pred_plans) {
      if (pp.empty_only || pp.requires_exception_patches) {
        return Status::kSuccess;
      }
    }
  }

  // C4: Single-dictionary LUT for <= 256-entry kDict columns.
  if (program.num_inputs == 1U) {
    const size_t col_idx = binding.input_slots[0];
    const TileColumnView& col = input.Col(col_idx);
    if (col.encoding == TileEncoding::kDict &&
        col.phys_type.kind != PhysTypeKind::kBoxedValue &&
        col.meta.dict.dict_size > 0U && col.meta.dict.dict_size <= 256U &&
        !stage_plan.dict_functors.empty()) {
      const DictFunctorPlan& df = stage_plan.dict_functors[0];
      const bool worth_lut =
          !stage_plan.remat_recommended || row_count > col.meta.dict.dict_size;
      const bool can_str_lut =
          is_str_root && !is_filter && !has_filter_stage && in_sel == nullptr &&
          col.meta.dict.code_bytes == 1U &&
          row_count > col.meta.dict.dict_size && out_arena != nullptr;
      if ((is_fixed_root || can_str_lut) && df.eligible &&
          df.observe_err_on_referenced_only &&
          (!is_filter || df.u256_bitset_pred) && worth_lut) {
        const uint32_t dsz = col.meta.dict.dict_size;
        TileColumnView dict_flat;
        dict_flat.data = col.meta.dict.values;
        dict_flat.phys_rows = dsz;
        dict_flat.logical_type = col.logical_type;
        dict_flat.phys_type = col.phys_type;
        dict_flat.encoding = TileEncoding::kFlat;
        dict_flat.collation = col.collation;
        dict_flat.precision = col.precision;
        dict_flat.is_bool = col.is_bool;
        dict_flat.is_json = col.is_json;
        dict_flat.is_heterogeneous = col.is_heterogeneous;
        dict_flat.has_mixed_collation = col.has_mixed_collation;
        dict_flat.repr = {.alignment = 1U, .tail_padding_bytes = 0U};

        static constexpr uint64_t kConstOneNullWord = 1ULL;
        TileColumnView null_col;
        null_col.null_bm = &kConstOneNullWord;
        null_col.phys_rows = 1U;
        null_col.null_count = 1U;
        null_col.logical_type = col.logical_type;
        null_col.phys_type = col.phys_type;
        null_col.encoding = TileEncoding::kConst;
        null_col.collation = col.collation;
        null_col.const_is_null = true;
        null_col.repr = {.alignment = alignof(uint64_t),
                         .tail_padding_bytes = 0U};
        try {
          out->dict_tile.SetColumns(dsz, {dict_flat});
          out->dict_null_tile.SetColumns(1U, {null_col});
        } catch (const std::bad_alloc&) {
          return Status(StatusCode::kMemoryLimitExceeded);
        }

        out->mode = FrameCodecExec::Mode::kDictLut;
        out->tile_col_idx = col_idx;
        out->dict_size = dsz;
        out->functor_plan = df;
        out->dict_errs.fill(StatusCode::kSuccess);
        out->is_identity = program.code.size() == 1U &&
                           program.code[0].kind == LambScalar::Kind::kInput &&
                           program.code[0].lhs == 0U;

        // String-returning kDictLut: pre-evaluate each dict entry once and
        // emit compact TileEncoding::kDict StringSlice[dsz] only when every
        // entry (and NULL if present) succeeds cleanly. Otherwise fall back
        // to exact row-order direct evaluation.
        if (is_str_root) {
          const size_t slot0 = 0U;
          const FrameInputSource dsrc{
              .tile = &out->dict_tile,
              .tile_slots = std::span<const size_t>(&slot0, 1U),
              .literals = binding.literals,
              .selection = nullptr,
          };
          const BoundScratch bs1 = BindFrameScratch(program, 1U, scratch_mem);
          const TileArena::Watermark out_mark = out_arena->Mark();
          bool all_clean = true;
          try {
            out->dict_slices.resize(dsz);
          } catch (const std::bad_alloc&) {
            return Status(StatusCode::kMemoryLimitExceeded);
          }
          for (uint32_t c = 0; c < dsz; ++c) {
            EvalOutcome outcome;
            const bool ok =
                EvalFrame(program, dsrc, bs1, c, 1U, 1ULL, temp_arena, outcome);
            if (!ok) {
              if (outcome.arena_dirty && temp_arena != nullptr) {
                temp_arena->FinishLane();
              }
              if (outcome.abort_code == StatusCode::kQueryCanceled) {
                out_arena->Rewind(out_mark);
                return Status(StatusCode::kQueryCanceled);
              }
              all_clean = false;
              break;
            }
            const uint64_t errs = ComputeFrameRootErrors(
                program, bs1.slots, 1ULL, outcome.replay_mask);
            const Slot& root = bs1.slots[root_id];
            if (errs != 0ULL || (root.null_mask & 1ULL) != 0ULL) {
              if (outcome.arena_dirty && temp_arena != nullptr) {
                temp_arena->FinishLane();
              }
              all_clean = false;
              break;
            }
            const SliceLane& sl = root.Slice()[0];
            StatusOr<StringSlice> stored = out_arena->StoreSlice(sl.view);
            if (outcome.arena_dirty && temp_arena != nullptr) {
              temp_arena->FinishLane();
            }
            if (!stored.HasValue()) {
              if (stored.GetStatus() == StatusCode::kQueryCanceled) {
                out_arena->Rewind(out_mark);
                return stored.GetStatus();
              }
              all_clean = false;
              break;
            }
            out->dict_slices[c] = stored.Value();
          }
          if (all_clean && col.null_count > 0U) {
            const FrameInputSource nsrc{
                .tile = &out->dict_null_tile,
                .tile_slots = std::span<const size_t>(&slot0, 1U),
                .literals = binding.literals,
                .selection = nullptr,
            };
            EvalOutcome outcome;
            const bool ok = EvalFrame(program, nsrc, bs1, 0U, 1U, 1ULL,
                                      temp_arena, outcome);
            if (outcome.arena_dirty && temp_arena != nullptr) {
              temp_arena->FinishLane();
            }
            if (!ok) {
              if (outcome.abort_code == StatusCode::kQueryCanceled) {
                out_arena->Rewind(out_mark);
                return Status(StatusCode::kQueryCanceled);
              }
              all_clean = false;
            } else {
              const uint64_t errs = ComputeFrameRootErrors(
                  program, bs1.slots, 1ULL, outcome.replay_mask);
              const Slot& root = bs1.slots[root_id];
              if (errs != 0ULL || (root.null_mask & 1ULL) == 0ULL) {
                all_clean = false;
              } else {
                out->dict_null_eval = true;
                out->dict_null_in_null_out = true;
              }
            }
          }
          if (all_clean) {
            DictSetRange(&out->dict_eval_bits, 0U, dsz);
            out->dict_output_is_slice = true;
            out->emit_dict_output = true;
          } else {
            out_arena->Rewind(out_mark);
            out->dict_slices.clear();
            out->dict_eval_bits = {};
            out->dict_null_eval = false;
            out->mode = FrameCodecExec::Mode::kDirect;
          }
          return Status::kSuccess;
        }

        // Ordered dictionary binary-search filter (O(log D)).
        if (is_filter && dsz > 1U &&
            TryFillOrderedDictCompare(program, col, binding.literals, dsz,
                                      &out->dict_eval_bits,
                                      &out->dict_pass_bits)) {
          return Status::kSuccess;
        }

        // Attempt eager pre-eval ONLY for arena-free unfiltered unselected
        // 1-byte code projections that can emit a compact TileEncoding::kDict
        // output. Never poison caller arenas; on any non-cancel entry error,
        // reset and fall back cleanly to row-order lazy kDictLut evaluation.
        const bool try_emit_dict = !is_filter && !has_filter_stage &&
                                   in_sel == nullptr && !program.NeedsArena() &&
                                   col.meta.dict.code_bytes == 1U &&
                                   row_count > dsz;
        if (try_emit_dict) {
          const size_t slot0 = 0U;
          const FrameInputSource dsrc{
              .tile = &out->dict_tile,
              .tile_slots = std::span<const size_t>(&slot0, 1U),
              .literals = binding.literals,
              .selection = nullptr,
          };
          bool all_clean = true;
          if (lane_cap > 1U) {
            const BoundScratch bs =
                BindFrameScratch(program, lane_cap, scratch_mem);
            for (uint32_t base = 0U; base < dsz; base += lane_cap) {
              const uint32_t chunk = std::min<uint32_t>(lane_cap, dsz - base);
              const uint64_t all_m = LowBits(chunk);
              EvalOutcome outcome;
              if (!EvalFrame(program, dsrc, bs, base, chunk, all_m,
                             /*arena=*/nullptr, outcome)) {
                if (outcome.abort_code == StatusCode::kQueryCanceled) {
                  return Status(StatusCode::kQueryCanceled);
                }
                all_clean = false;
                break;
              }
              const uint64_t errs = ComputeFrameRootErrors(
                  program, bs.slots, all_m, outcome.replay_mask);
              const Slot& root = bs.slots[root_id];
              if (errs != 0ULL || (root.null_mask & all_m) != 0ULL) {
                all_clean = false;
                break;
              }
              for (uint32_t c = 0U; c < chunk; ++c) {
                out->dict_vals[base + c] = root.I64()[c];
              }
            }
            if (all_clean) DictSetRange(&out->dict_eval_bits, 0U, dsz);
          } else {
            for (uint32_t c = 0; c < dsz; ++c) {
              const SingleLaneResult r = EvalSingleLaneFixed(
                  program, dsrc, c, scratch_mem, /*arena_ptr=*/nullptr);
              if (r.fatal) {
                if (r.err_code == StatusCode::kQueryCanceled) {
                  return Status(StatusCode::kQueryCanceled);
                }
                all_clean = false;
                break;
              }
              if (r.err_code != StatusCode::kSuccess || r.is_null) {
                all_clean = false;
                break;
              }
              out->dict_vals[c] = r.bits;
            }
            if (all_clean) DictSetRange(&out->dict_eval_bits, 0U, dsz);
          }

          if (all_clean && col.null_count > 0U) {
            const FrameInputSource nsrc{
                .tile = &out->dict_null_tile,
                .tile_slots = std::span<const size_t>(&slot0, 1U),
                .literals = binding.literals,
                .selection = nullptr,
            };
            const SingleLaneResult nr = EvalSingleLaneFixed(
                program, nsrc, 0U, scratch_mem, /*arena_ptr=*/nullptr);
            if (nr.fatal) {
              if (nr.err_code == StatusCode::kQueryCanceled) {
                return Status(StatusCode::kQueryCanceled);
              }
              all_clean = false;
            } else if (nr.err_code != StatusCode::kSuccess || !nr.is_null) {
              all_clean = false;
            } else {
              out->dict_null_eval = true;
              out->dict_null_in_null_out = true;
            }
          }

          if (all_clean) {
            out->emit_dict_output = true;
          } else {
            // Reset eager scratch state so EvalCachedFrame observes only
            // actively referenced entries in exact ascending row order.
            out->dict_eval_bits = {};
            out->dict_null_eval = false;
            out->dict_null_bits = {};
            out->dict_pass_bits = {};
            out->dict_err_bits = {};
            out->dict_errs.fill(StatusCode::kSuccess);
          }
        }
        return Status::kSuccess;
      }
    }
  }
  if (!is_fixed_root) {
    return Status::kSuccess;
  }

  // C2: Uniform (kConst / literal) and RLE run-level hoisting from
  // `stage_plan.hoist` (honoring `observe_err_on_active_only`).
  const ScopeHoistPlan& hoist = stage_plan.hoist;
  if (root_id < hoist.scopes.size() &&
      root_id < hoist.observe_err_on_active_only.size()) {
    const FreqScope root_sc = hoist.scopes[root_id];
    const bool lazy_err = hoist.observe_err_on_active_only[root_id] != 0U;
    const bool is_uniform = root_sc.rank != TemporalRank::kRow &&
                            root_sc.fiber.kind == IndexFiberKind::kUniform;
    if (is_uniform && (!stage_plan.remat_recommended || row_count >= 16U)) {
      out->mode = FrameCodecExec::Mode::kUniform;
      if (!lazy_err && !has_filter_stage && in_sel == nullptr &&
          row_count > 0U && !program.NeedsArena()) {
        const FrameInputSource usrc{
            .tile = &input,
            .tile_slots = binding.input_slots,
            .literals = binding.literals,
            .selection = nullptr,
        };
        const SingleLaneResult r = EvalSingleLaneFixed(
            program, usrc, 0U, scratch_mem, /*arena_ptr=*/nullptr);
        if (!r.fatal) {
          out->cached = r;
          out->cache_valid = true;
        } else if (r.err_code == StatusCode::kQueryCanceled) {
          return Status(StatusCode::kQueryCanceled);
        }
      }
      return Status::kSuccess;
    }
    if (root_sc.rank != TemporalRank::kRow &&
        root_sc.fiber.kind == IndexFiberKind::kRun &&
        root_sc.fiber.col_id < program.num_inputs) {
      const size_t col_idx = binding.input_slots[root_sc.fiber.col_id];
      const TileColumnView& rcol = input.Col(col_idx);
      if (rcol.encoding == TileEncoding::kRle &&
          rcol.meta.rle.run_count < row_count) {
        out->mode = FrameCodecExec::Mode::kRle;
        out->tile_col_idx = col_idx;
        out->run_id = rcol.meta.rle.run_id;
        return Status::kSuccess;
      }
    }
  }
  return Status::kSuccess;
}

// Evaluates a C2/C4 cached frame over `active_mask`, writing either filter
// (`pass_mask_out` + `f_err_out`) or projection (`dst_slot`) outputs.
[[nodiscard]] Status EvalCachedFrame(
    const LambScalar& program, const TileView& input,
    const FrameInputSource& src, FrameCodecExec& exec, uint32_t mt_begin,
    uint32_t mt_len, uint64_t active_mask, std::byte* scratch_mem,
    LambStageArena* arena_ptr, bool is_filter, Slot* dst_slot,
    uint64_t* pass_mask_out, uint64_t* err_mask_out,
    StatusCode* first_sql_err_out, uint32_t* abort_lane_out) noexcept {
  uint64_t pass_m = 0ULL;
  uint64_t err_m = 0ULL;
  uint64_t null_m = 0ULL;
  uint32_t earliest_err = kWordLanes;
  StatusCode earliest_code = StatusCode::kSuccess;
  int64_t* dst_i64 = dst_slot != nullptr ? dst_slot->I64() : nullptr;
  const uint32_t* in_sel = src.selection;

  auto record_lane_err = [&](uint32_t l, StatusCode code) noexcept {
    err_m |= (1ULL << l);
    null_m |= (1ULL << l);
    if (l < earliest_err) {
      earliest_err = l;
      earliest_code = code;
    }
  };

  if (exec.mode == FrameCodecExec::Mode::kDictLut) {
    const TileColumnView& col = input.Col(exec.tile_col_idx);
    const uint32_t dsz = exec.dict_size;
    // Fast dense 1-byte code path once all <= 16 entries are populated and
    // proven null-free & error-free.
    if (!is_filter && exec.functor_plan.simd_shuffle_16 &&
        DictAllSet(exec.dict_eval_bits, dsz) &&
        col.meta.dict.code_bytes == 1U && in_sel == nullptr &&
        col.null_bm == nullptr && !DictAnySet(exec.dict_err_bits) &&
        !DictAnySet(exec.dict_null_bits) && active_mask == LowBits(mt_len)) {
      const auto* codes = static_cast<const uint8_t*>(col.data) + mt_begin;
      for (uint32_t l = 0; l < mt_len; ++l) {
        assert(codes[l] < dsz);
        dst_i64[l] = exec.dict_vals[codes[l]];
      }
      dst_slot->null_mask = 0ULL;
      dst_slot->err_mask = 0ULL;
      *err_mask_out = 0ULL;
      return Status::kSuccess;
    }

    const size_t slot0 = 0U;
    const FrameInputSource dsrc{
        .tile = &exec.dict_tile,
        .tile_slots = std::span<const size_t>(&slot0, 1U),
        .literals = src.literals,
        .selection = nullptr,
    };
    const FrameInputSource nsrc{
        .tile = &exec.dict_null_tile,
        .tile_slots = std::span<const size_t>(&slot0, 1U),
        .literals = src.literals,
        .selection = nullptr,
    };

    uint64_t m = active_mask;
    while (m != 0ULL) {
      const auto l = static_cast<uint32_t>(std::countr_zero(m));
      m &= m - 1ULL;
      const uint32_t pr =
          in_sel != nullptr ? in_sel[mt_begin + l] : (mt_begin + l);
      if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
        if (!exec.dict_null_eval) {
          const SingleLaneResult nr =
              EvalSingleLaneFixed(program, nsrc, 0U, scratch_mem, arena_ptr);
          if (nr.fatal) {
            *abort_lane_out = l;
            return Status(nr.err_code);
          }
          exec.dict_errs[dsz] = nr.err_code;
          exec.dict_vals[dsz] = nr.is_null ? 0 : nr.bits;
          exec.dict_null_in_null_out = nr.is_null;
          exec.dict_null_pass = nr.err_code == StatusCode::kSuccess &&
                                !nr.is_null && nr.bits != 0;
          exec.dict_null_eval = true;
        }
        if (exec.dict_errs[dsz] != StatusCode::kSuccess) {
          record_lane_err(l, exec.dict_errs[dsz]);
        } else if (is_filter) {
          if (exec.dict_null_pass) pass_m |= (1ULL << l);
        } else if (exec.dict_null_in_null_out) {
          null_m |= (1ULL << l);
          dst_i64[l] = 0;
        } else {
          dst_i64[l] = exec.dict_vals[dsz];
        }
        continue;
      }
      const uint32_t code = col.DictCodeAt(pr);
      assert(code < dsz);
      if (!DictBitGet(exec.dict_eval_bits, code)) {
        const SingleLaneResult r =
            EvalSingleLaneFixed(program, dsrc, code, scratch_mem, arena_ptr);
        if (r.fatal) {
          *abort_lane_out = l;
          return Status(r.err_code);
        }
        exec.dict_errs[code] = r.err_code;
        if (r.err_code != StatusCode::kSuccess) {
          DictBitSet(&exec.dict_err_bits, code);
        } else if (r.is_null) {
          DictBitSet(&exec.dict_null_bits, code);
        } else {
          exec.dict_vals[code] = r.bits;
          if (r.bits != 0) DictBitSet(&exec.dict_pass_bits, code);
        }
        DictBitSet(&exec.dict_eval_bits, code);
      }
      if (DictAnySet(exec.dict_err_bits) &&
          DictBitGet(exec.dict_err_bits, code)) {
        record_lane_err(l, exec.dict_errs[code]);
      } else if (is_filter) {
        if (DictBitGet(exec.dict_pass_bits, code)) {
          pass_m |= (1ULL << l);
        }
      } else if (DictBitGet(exec.dict_null_bits, code)) {
        null_m |= (1ULL << l);
        dst_i64[l] = 0;
      } else {
        dst_i64[l] = exec.dict_vals[code];
      }
    }
  } else if (exec.mode == FrameCodecExec::Mode::kUniform) {
    uint64_t m = active_mask;
    while (m != 0ULL) {
      const auto l = static_cast<uint32_t>(std::countr_zero(m));
      m &= m - 1ULL;
      const uint32_t pr =
          in_sel != nullptr ? in_sel[mt_begin + l] : (mt_begin + l);
      SingleLaneResult r;
      if (pr == kNullRowIndex) {
        r = EvalSingleLaneFixed(program, src, mt_begin + l, scratch_mem,
                                arena_ptr);
        if (r.fatal) {
          *abort_lane_out = l;
          return Status(r.err_code);
        }
      } else {
        if (!exec.cache_valid) {
          exec.cached = EvalSingleLaneFixed(program, src, mt_begin + l,
                                            scratch_mem, arena_ptr);
          if (exec.cached.fatal) {
            *abort_lane_out = l;
            return Status(exec.cached.err_code);
          }
          exec.cache_valid = true;
        }
        r = exec.cached;
      }
      if (r.err_code != StatusCode::kSuccess) {
        record_lane_err(l, r.err_code);
      } else if (is_filter) {
        if (!r.is_null && r.bits != 0) pass_m |= (1ULL << l);
      } else if (r.is_null) {
        null_m |= (1ULL << l);
        dst_i64[l] = 0;
      } else {
        dst_i64[l] = r.bits;
      }
    }
  } else {
    // kRle: evaluate once per distinct active RLE run (matching run_id).
    const TileColumnView& rcol = input.Col(exec.tile_col_idx);
    uint64_t m = active_mask;
    while (m != 0ULL) {
      const auto l = static_cast<uint32_t>(std::countr_zero(m));
      m &= m - 1ULL;
      const uint32_t pr =
          in_sel != nullptr ? in_sel[mt_begin + l] : (mt_begin + l);
      SingleLaneResult r;
      if (pr == kNullRowIndex) {
        r = EvalSingleLaneFixed(program, src, mt_begin + l, scratch_mem,
                                arena_ptr);
        if (r.fatal) {
          *abort_lane_out = l;
          return Status(r.err_code);
        }
      } else {
        const uint32_t run_idx = rcol.RleRunIndex(pr);
        if (!exec.cache_valid || exec.cached_run != run_idx ||
            exec.run_id != rcol.meta.rle.run_id) {
          exec.cached = EvalSingleLaneFixed(program, src, mt_begin + l,
                                            scratch_mem, arena_ptr);
          if (exec.cached.fatal) {
            *abort_lane_out = l;
            return Status(exec.cached.err_code);
          }
          exec.cache_valid = true;
          exec.cached_run = run_idx;
          exec.run_id = rcol.meta.rle.run_id;
        }
        r = exec.cached;
      }
      if (r.err_code != StatusCode::kSuccess) {
        record_lane_err(l, r.err_code);
      } else if (is_filter) {
        if (!r.is_null && r.bits != 0) pass_m |= (1ULL << l);
      } else if (r.is_null) {
        null_m |= (1ULL << l);
        dst_i64[l] = 0;
      } else {
        dst_i64[l] = r.bits;
      }
    }
  }

  if (is_filter) {
    *pass_mask_out = pass_m;
  } else if (dst_slot != nullptr) {
    dst_slot->null_mask = null_m;
    dst_slot->err_mask = err_m;
  }
  *err_mask_out = err_m;
  if (err_m != 0ULL && first_sql_err_out != nullptr) {
    *first_sql_err_out = earliest_code;
  }
  return Status::kSuccess;
}

// Writes one root Slot's active lanes into a LambScalar::Output (RunStage ABI).
[[nodiscard]] bool StoreRootToRawOutput(
    const Slot& root, ValueType type, uint64_t pass_mask, uint32_t mt_len,
    uint64_t out_pos, const LambScalar::Output& dest, uint64_t& pending_nw,
    LambStageArena* arena, uint32_t* fail_lane) noexcept {
  if (pass_mask == 0ULL) return true;
  if (pass_mask == LowBits(mt_len) && LambScalar::FixedWidth(type)) {
    const uint64_t nm = root.null_mask & pass_mask;
    int64_t* dst = dest.values + out_pos;
    if (nm == 0ULL) {
      std::memcpy(dst, root.I64(),
                  static_cast<size_t>(mt_len) * sizeof(int64_t));
    } else if (nm == pass_mask) {
      std::memset(dst, 0, static_cast<size_t>(mt_len) * sizeof(int64_t));
    } else {
      const int64_t* src = root.I64();
      for (uint32_t l = 0; l < mt_len; ++l) {
        dst[l] = ((nm >> l) & 1ULL) != 0ULL ? 0 : src[l];
      }
    }
    AppendNullBits(dest.nulls, pending_nw, out_pos, nm, mt_len);
    return true;
  }

  uint64_t pos = out_pos;
  uint64_t m = pass_mask;
  while (m != 0ULL) {
    const auto l = static_cast<uint32_t>(std::countr_zero(m));
    m &= m - 1ULL;
    const bool is_null = ((root.null_mask >> l) & 1ULL) != 0ULL;
    if (is_null) {
      dest.values[pos] = 0;
    } else if (LambScalar::FixedWidth(type)) {
      dest.values[pos] = root.I64()[l];
    } else if (LambScalar::SliceInput(type)) {
      const SliceLane& sl = root.Slice()[l];
      const StringSlice* desc = sl.desc;
      if (desc == nullptr) {
        if (arena == nullptr) {
          *fail_lane = l;
          return false;
        }
        desc = arena->Borrow(sl.view);
        if (desc == nullptr) {
          *fail_lane = l;
          return false;
        }
      }
      dest.values[pos] = std::bit_cast<int64_t>(desc);
    } else {
      if (arena == nullptr) {
        *fail_lane = l;
        return false;
      }
      const Numeric128* stored = arena->StoreNumeric(root.Num()[l]);
      if (stored == nullptr) {
        *fail_lane = l;
        return false;
      }
      dest.values[pos] = std::bit_cast<int64_t>(stored);
    }
    AppendNullBit(dest.nulls, pending_nw, pos, is_null);
    ++pos;
  }
  return true;
}

}  // namespace

Status ExecuteStageTierC0(const StageProgram& stage, const LambScalar* filter,
                          std::span<const LambScalar* const> projections,
                          const TileView& input,
                          std::span<const TierC0FrameBinding> frames,
                          TileArena& out_arena, TierC0Result* out,
                          const TierC0Options& opts) {
  if (out == nullptr) return Status(StatusCode::kInvalidArgument);
  out->tile.Reset();
  out->selected_rows = nullptr;
  out->selected_count = 0;
  out->error_row = UINT64_MAX;

  if (!input.Valid() || !stage.ValidFor(filter, projections)) {
    return Status(StatusCode::kInvalidArgument);
  }
  const size_t frame_base = filter != nullptr ? 1U : 0U;
  const size_t expected_frames = frame_base + projections.size();
  if (frames.size() != expected_frames) {
    return Status(StatusCode::kInvalidArgument);
  }

  bool any_boxed_input = false;
  auto validate_frame = [&](const LambScalar& program,
                            const TierC0FrameBinding& binding) noexcept {
    if (binding.input_slots.size() < program.num_inputs) return false;
    const LambScalar::Bindings req = program.RequiredBindings();
    if (req.query && binding.literals == nullptr) return false;
    for (const size_t slot : binding.input_slots) {
      if (slot >= input.ColumnCount()) return false;
      const TileColumnView& col = input.Col(slot);
      if (col.encoding == TileEncoding::kRowRef ||
          col.phys_type.kind == PhysTypeKind::kRowRef) {
        return false;
      }
    }
    for (const auto& inst : program.code) {
      if (inst.kind != LambScalar::Kind::kInput) continue;
      const TileColumnView& col = input.Col(binding.input_slots[inst.lhs]);
      if (!IsTileColumnCompatible(col, inst.type)) return false;
      if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
        any_boxed_input = true;
      }
    }
    return true;
  };
  if (filter != nullptr && !validate_frame(*filter, frames[0])) {
    return Status(StatusCode::kInvalidArgument);
  }
  for (size_t i = 0; i < projections.size(); ++i) {
    if (!validate_frame(*projections[i], frames[frame_base + i])) {
      return Status(StatusCode::kInvalidArgument);
    }
  }

  const TileSizingOptions base_sizing{
      .bytes_per_row = EstimateStageBytesPerRow(filter, projections),
      .state_bytes = 0,
      .l2_per_core_bytes = opts.l2_per_core_bytes,
      .dop = opts.dop,
      .grant_bytes = opts.grant_bytes,
      .has_k5b_window = false,
      .allow_wide_tiles = false,
  };
  StageProgram::KernelRegion fallback_region{};
  std::span<const StageProgram::KernelRegion> regions;
  uint32_t outer_tile_rows = 0;
  RETURN_IF_FAIL(ResolveStageRegions(stage, base_sizing, &fallback_region,
                                     &regions, &outer_tile_rows));

  const uint32_t row_count = input.Size();
  const size_t total_outputs = TotalOutputCount(projections);
  ArenaRollbackGuard rollback(out_arena);

  std::optional<ScopedThreadEvaluationContext> scoped_ctx;
  if (opts.eval_ctx != nullptr) {
    scoped_ctx.emplace(opts.eval_ctx);
  }

  uint32_t* sel_out = nullptr;
  if (filter != nullptr && row_count > 0U) {
    ASSIGN_OR_RETURN(uint32_t*, buf,
                     out_arena.AllocTypedPadded<uint32_t>(row_count, false));
    sel_out = buf;
  }

  std::vector<std::optional<TileColumnWriter>> writers;
  std::vector<uint64_t> pending_nw;
  std::vector<uint32_t> null_counts;
  std::vector<FrameCodecExec> codec_execs;
  std::vector<int64_t> dict_col_for_out;
  try {
    writers.resize(total_outputs);
    pending_nw.assign(total_outputs, 0ULL);
    null_counts.assign(total_outputs, 0U);
    codec_execs.resize(expected_frames);
    dict_col_for_out.assign(total_outputs, -1);
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  }

  bool any_slice_output = false;
  for (const LambScalar* proj : projections) {
    const size_t rc = RootCount(*proj);
    for (size_t r = 0; r < rc; ++r) {
      any_slice_output |=
          LambScalar::SliceInput(proj->code[RootId(*proj, r)].type);
    }
  }

  uint32_t out_count = 0U;
  bool any_forward_pins = false;
  if (row_count > 0U) {
    // Avoid copying a later lane's slice into out_arena (which can OOM)
    // before a subsequent projection frame checks an earlier lane for SQL
    // errors.
    const bool can_sink = stage.CanSinkErrors() && !any_boxed_input &&
                          !(projections.size() > 1U && any_slice_output);
    const uint32_t lane_cap = can_sink ? kWordLanes : 1U;
    size_t max_scratch = 0;
    if (!ComputeMaxFrameScratch(filter, projections, lane_cap, &max_scratch)) {
      return Status(StatusCode::kTooBigData);
    }
    ScratchBuffer scratch_buf;
    ASSIGN_OR_RETURN(std::byte*, scratch_mem, scratch_buf.Acquire(max_scratch));

    const bool needs_arena =
        (filter != nullptr && filter->NeedsArena()) ||
        std::ranges::any_of(
            projections, [](const LambScalar* p) { return p->NeedsArena(); });
    // Outputs are copied into `out_arena`, so `temp_arena` never escapes a
    // micro-tile/lane and can always be rewound via FinishLane().
    std::optional<LambStageArena> temp_arena;
    if (needs_arena) {
      try {
        temp_arena.emplace();
      } catch (...) {
        return Status(StatusCode::kMemoryLimitExceeded);
      }
    }
    LambStageArena* arena_ptr = temp_arena.has_value() ? &*temp_arena : nullptr;
    const uint32_t* in_sel = input.SelectionData();

    // C1/C2/C4/C6: plan codec-aware filter/projection execution before
    // allocating flat output writers (allowing kDict functor outputs to skip
    // flat row_count*8 buffers).
    if (filter != nullptr) {
      RETURN_IF_FAIL(InitFrameCodecExec(
          *filter, input, frames[0],
          /*is_filter=*/true,
          /*has_filter_stage=*/true, row_count, in_sel, lane_cap, scratch_mem,
          arena_ptr, &out_arena, &codec_execs[0]));
    }
    size_t out_init_idx = 0U;
    for (size_t i = 0; i < projections.size(); ++i) {
      const size_t fid = frame_base + i;
      RETURN_IF_FAIL(InitFrameCodecExec(
          *projections[i], input, frames[fid],
          /*is_filter=*/false,
          /*has_filter_stage=*/filter != nullptr, row_count, in_sel, lane_cap,
          scratch_mem, arena_ptr, &out_arena, &codec_execs[fid]));
      any_forward_pins |= codec_execs[fid].forward_input_pins;
      const size_t rc = RootCount(*projections[i]);
      if (codec_execs[fid].emit_dict_output && rc == 1U) {
        dict_col_for_out[out_init_idx] = static_cast<int64_t>(fid);
      }
      out_init_idx += rc;
    }

    size_t w_idx = 0U;
    for (const LambScalar* proj : projections) {
      const size_t rc = RootCount(*proj);
      for (size_t r = 0; r < rc; ++r, ++w_idx) {
        if (dict_col_for_out[w_idx] >= 0) continue;
        const LambScalar::Inst& root_inst = proj->code[RootId(*proj, r)];
        const PhysType pt = PhysType::FromLogical(root_inst.type);
        TileColumnWriter::Options wopts;
        wopts.is_bool = LambScalar::Predicate(root_inst);
        wopts.zero_null_bitmap = false;
        ASSIGN_OR_RETURN(TileColumnWriter, w,
                         TileColumnWriter::BeginFlat(
                             out_arena, root_inst.type, pt, row_count,
                             /*may_have_nulls=*/true, wopts));
        writers[w_idx].emplace(std::move(w));
      }
    }

    // Gate on >= kWordLanes (64) so tiny OLTP/subquery tiles skip the
    // per-call AnalyzeLambScalar / PlanPredicateClusters overhead.
    const FilterClusterSchedule filter_sched =
        (filter != nullptr && lane_cap > 1U && !any_boxed_input &&
         row_count >= kWordLanes &&
         codec_execs[0].mode == FrameCodecExec::Mode::kDirect)
            ? BuildFilterClusterSchedule(*filter)
            : FilterClusterSchedule{};

    for (uint32_t tile_begin = 0U; tile_begin < row_count;) {
      const uint32_t tile_end =
          tile_begin + std::min(outer_tile_rows, row_count - tile_begin);
      for (uint32_t mt_begin = tile_begin; mt_begin < tile_end;) {
        const uint32_t mt_len = std::min(lane_cap, tile_end - mt_begin);
        uint64_t active_mask = LowBits(mt_len);
        uint64_t pass_mask = active_mask;
        uint32_t first_err_lane = kWordLanes;
        StatusCode first_err_code = StatusCode::kSuccess;
        bool lane_dirty = false;
        uint32_t cur_domain = 0U;
        size_t out_col_cursor = 0U;

        for (const StageProgram::KernelRegion& region : regions) {
          if (cur_domain != region.domain_in) {
            return Status(StatusCode::kInvalidArgument);
          }
          for (uint32_t oi = region.op_begin; oi < region.op_end; ++oi) {
            const StageProgram::Op& op = stage.ops[oi];
            switch (op.kind) {
              case StageProgram::OpKind::kScanCol:
              case StageProgram::OpKind::kCallTile:
                // kCallTile is a metadata marker paired with kFilter/kProject.
                break;
              case StageProgram::OpKind::kFilter: {
                const FrameInputSource fsrc{
                    .tile = &input,
                    .tile_slots = frames[0].input_slots,
                    .literals = frames[0].literals,
                    .selection = in_sel,
                };
                uint64_t f_err = 0ULL;
                StatusCode f_err_code = StatusCode::kSuccess;
                if (codec_execs[0].mode != FrameCodecExec::Mode::kDirect) {
                  uint32_t abort_lane = 0U;
                  const Status cs = EvalCachedFrame(
                      *filter, input, fsrc, codec_execs[0], mt_begin, mt_len,
                      active_mask, scratch_mem, arena_ptr, /*is_filter=*/true,
                      nullptr, &pass_mask, &f_err, &f_err_code, &abort_lane);
                  if (!cs.ok()) {
                    out->error_row = mt_begin + abort_lane;
                    return cs;
                  }
                } else {
                  const BoundScratch bs =
                      BindFrameScratch(*filter, lane_cap, scratch_mem);
                  EvalOutcome outcome;
                  if (!EvalFilterFrame(*filter, filter_sched, fsrc, bs,
                                       mt_begin, mt_len, active_mask, arena_ptr,
                                       outcome, &pass_mask, &f_err)) {
                    out->error_row = mt_begin + outcome.abort_lane;
                    return Status(outcome.abort_code);
                  }
                  lane_dirty |= outcome.arena_dirty;
                  if (f_err != 0ULL) {
                    const auto fl =
                        static_cast<uint32_t>(std::countr_zero(f_err));
                    f_err_code = ((outcome.replay_mask >> fl) & 1ULL) != 0ULL
                                     ? StatusCode::kRuntimeError
                                     : outcome.sql_err_code;
                  }
                }
                if (f_err != 0ULL) {
                  const auto fl =
                      static_cast<uint32_t>(std::countr_zero(f_err));
                  if (fl < first_err_lane) {
                    first_err_lane = fl;
                    first_err_code = f_err_code;
                  }
                }
                // Keep only passing lanes strictly before any observed error so
                // an earlier row's projection error still wins error_row.
                active_mask = pass_mask & LowBits(first_err_lane);
                cur_domain = op.domain_out;
                break;
              }
              case StageProgram::OpKind::kProject: {
                const size_t proj_idx = op.scalar_id - frame_base;
                const LambScalar& proj = *projections[proj_idx];
                const size_t rc = RootCount(proj);
                FrameCodecExec& pexec = codec_execs[op.scalar_id];
                if (pexec.emit_dict_output) {
                  // Proven error-free across all dict entries + NULL; emitted
                  // as a compact TileEncoding::kDict column after commit.
                  out_col_cursor += rc;
                  break;
                }
                if (active_mask != 0ULL) {
                  const FrameInputSource psrc{
                      .tile = &input,
                      .tile_slots = frames[op.scalar_id].input_slots,
                      .literals = frames[op.scalar_id].literals,
                      .selection = in_sel,
                  };
                  uint64_t p_err = 0ULL;
                  StatusCode p_err_code = StatusCode::kSuccess;
                  if (pexec.mode != FrameCodecExec::Mode::kDirect) {
                    alignas(64) int64_t cached_i64[kWordLanes];
                    Slot cached_slot;
                    cached_slot.data = cached_i64;
                    uint32_t abort_lane = 0U;
                    const Status cs = EvalCachedFrame(
                        proj, input, psrc, pexec, mt_begin, mt_len, active_mask,
                        scratch_mem, arena_ptr, /*is_filter=*/false,
                        &cached_slot, nullptr, &p_err, &p_err_code,
                        &abort_lane);
                    if (!cs.ok()) {
                      out->error_row = mt_begin + abort_lane;
                      return cs;
                    }
                    if (p_err != 0ULL) {
                      const auto pl =
                          static_cast<uint32_t>(std::countr_zero(p_err));
                      if (pl < first_err_lane) {
                        first_err_lane = pl;
                        first_err_code = p_err_code;
                      }
                      active_mask &= LowBits(first_err_lane);
                    }
                    if (first_err_lane == kWordLanes) {
                      uint32_t fail_lane = 0U;
                      const Status st = StoreRootToTileWriter(
                          cached_slot, proj.code[RootId(proj, 0)].type,
                          pass_mask, mt_len, out_count,
                          *writers[out_col_cursor], pending_nw[out_col_cursor],
                          null_counts[out_col_cursor], out_arena, &fail_lane,
                          pexec.copy_slices_before_spill);
                      if (!st.ok()) {
                        out->error_row = mt_begin + fail_lane;
                        return st;
                      }
                    }
                  } else {
                    const BoundScratch bs =
                        BindFrameScratch(proj, lane_cap, scratch_mem);
                    EvalOutcome outcome;
                    if (!EvalFrame(proj, psrc, bs, mt_begin, mt_len,
                                   active_mask, arena_ptr, outcome)) {
                      out->error_row = mt_begin + outcome.abort_lane;
                      return Status(outcome.abort_code);
                    }
                    lane_dirty |= outcome.arena_dirty;
                    p_err = ComputeFrameRootErrors(proj, bs.slots, active_mask,
                                                   outcome.replay_mask);
                    if (p_err != 0ULL) {
                      const auto pl =
                          static_cast<uint32_t>(std::countr_zero(p_err));
                      if (pl < first_err_lane) {
                        first_err_lane = pl;
                        first_err_code =
                            ((outcome.replay_mask >> pl) & 1ULL) != 0ULL
                                ? StatusCode::kRuntimeError
                                : outcome.sql_err_code;
                      }
                      active_mask &= LowBits(first_err_lane);
                    }
                    if (first_err_lane == kWordLanes) {
                      for (size_t r = 0; r < rc; ++r) {
                        const uint32_t rid = RootId(proj, r);
                        const size_t col_idx = out_col_cursor + r;
                        uint32_t fail_lane = 0U;
                        const Status st = StoreRootToTileWriter(
                            bs.slots[rid], proj.code[rid].type, pass_mask,
                            mt_len, out_count, *writers[col_idx],
                            pending_nw[col_idx], null_counts[col_idx],
                            out_arena, &fail_lane,
                            pexec.copy_slices_before_spill);
                        if (!st.ok()) {
                          out->error_row = mt_begin + fail_lane;
                          return st;
                        }
                      }
                    }
                  }
                }
                out_col_cursor += rc;
                break;
              }
              case StageProgram::OpKind::kErrorBarrier:
                if (first_err_lane < kWordLanes) {
                  out->error_row = mt_begin + first_err_lane;
                  return Status(first_err_code);
                }
                break;
              default:
                return Status(StatusCode::kInvalidArgument);
            }
          }
          if (cur_domain != region.domain_out) {
            return Status(StatusCode::kInvalidArgument);
          }
        }

        if (filter != nullptr) {
          out_count = static_cast<uint32_t>(EmitSelectedRows(
              sel_out, out_count, mt_begin, mt_len, pass_mask));
        } else {
          out_count += mt_len;
        }
        if (lane_dirty && arena_ptr != nullptr) {
          arena_ptr->FinishLane();
        }
        mt_begin += mt_len;
      }
      tile_begin = tile_end;
    }
  } else {
    size_t w_idx = 0U;
    for (const LambScalar* proj : projections) {
      const size_t rc = RootCount(*proj);
      for (size_t r = 0; r < rc; ++r, ++w_idx) {
        const LambScalar::Inst& root_inst = proj->code[RootId(*proj, r)];
        const PhysType pt = PhysType::FromLogical(root_inst.type);
        TileColumnWriter::Options wopts;
        wopts.is_bool = LambScalar::Predicate(root_inst);
        wopts.zero_null_bitmap = false;
        ASSIGN_OR_RETURN(
            TileColumnWriter, w,
            TileColumnWriter::BeginFlat(out_arena, root_inst.type, pt, 0U,
                                        /*may_have_nulls=*/true, wopts));
        writers[w_idx].emplace(std::move(w));
      }
    }
  }

  if ((out_count & 63U) != 0U) {
    const size_t wi = out_count >> 6U;
    const uint64_t tail = LowBits(out_count & 63U);
    for (size_t k = 0; k < total_outputs; ++k) {
      if (writers[k].has_value()) {
        writers[k]->NullBitmap()[wi] = pending_nw[k] & tail;
      }
    }
  }

  std::vector<TileColumnView> cols;
  try {
    cols.reserve(total_outputs);
    for (size_t k = 0; k < total_outputs; ++k) {
      if (dict_col_for_out[k] >= 0) {
        const auto fid = static_cast<size_t>(dict_col_for_out[k]);
        const FrameCodecExec& pexec = codec_execs[fid];
        const LambScalar& proj = *projections[fid - frame_base];
        const LambScalar::Inst& root_inst = proj.code[RootId(proj, 0)];
        const TileColumnView& in_col = input.Col(pexec.tile_col_idx);
        const uint32_t dsz = pexec.dict_size;
        const void* dict_vals_dst = nullptr;
        if (pexec.dict_output_is_slice) {
          ASSIGN_OR_RETURN(StringSlice*, dst_sl,
                           out_arena.AllocTypedPadded<StringSlice>(dsz, false));
          std::memcpy(dst_sl, pexec.dict_slices.data(),
                      static_cast<size_t>(dsz) * sizeof(StringSlice));
          dict_vals_dst = dst_sl;
        } else {
          ASSIGN_OR_RETURN(int64_t*, dst_i64,
                           out_arena.AllocTypedPadded<int64_t>(dsz, false));
          std::memcpy(dst_i64, pexec.dict_vals.data(),
                      static_cast<size_t>(dsz) * sizeof(int64_t));
          dict_vals_dst = dst_i64;
        }
        ASSIGN_OR_RETURN(uint8_t*, codes_dst,
                         out_arena.AllocTypedPadded<uint8_t>(out_count, false));
        std::memcpy(codes_dst, in_col.data, out_count);
        const uint64_t* out_null_bm = nullptr;
        if (in_col.null_count > 0U && in_col.null_bm != nullptr) {
          ASSIGN_OR_RETURN(uint64_t*, nbm,
                           out_arena.AllocNullBitmap(out_count, false));
          const size_t nwords = TileNullWords(out_count);
          std::memcpy(nbm, in_col.null_bm, nwords * sizeof(uint64_t));
          if ((out_count & 63U) != 0U) {
            nbm[nwords - 1U] &= LowBits(out_count & 63U);
          }
          for (uint32_t r = 0; r < out_count; ++r) {
            if (in_col.IsNullPhysical(r)) codes_dst[r] = 0U;
          }
          out_null_bm = nbm;
        }
        const DictFunctorPlan& df = pexec.functor_plan;
        const bool reuse_id = pexec.is_identity && !df.invalidates_uniqueness &&
                              in_col.meta.dict.dict_id != 0ULL &&
                              in_col.meta.dict.gen != 0ULL;
        TileColumnView dcol;
        dcol.data = codes_dst;
        dcol.null_bm = out_null_bm;
        dcol.phys_rows = out_count;
        dcol.null_count = in_col.null_count;
        dcol.logical_type = root_inst.type;
        dcol.phys_type = PhysType::FromLogical(
            root_inst.type, pexec.is_identity && in_col.phys_type.is_unsigned);
        dcol.collation =
            pexec.is_identity ? in_col.collation : Collation::kNone;
        dcol.encoding = TileEncoding::kDict;
        dcol.is_bool = LambScalar::Predicate(root_inst);
        dcol.repr = {.alignment = kTileAlignBytes,
                     .tail_padding_bytes = kTileTailPadBytes,
                     .slice_zero_padded = true};
        dcol.meta.dict = TileDictMeta{
            .values = dict_vals_dst,
            .dict_size = dsz,
            .code_bytes = 1U,
            .ordered = in_col.meta.dict.ordered && !df.invalidates_order &&
                       !df.invalidates_uniqueness &&
                       df.monotonicity == Monotonicity::kAsc,
            .ascii_only =
                pexec.is_identity ? in_col.meta.dict.ascii_only : false,
            .dict_id = reuse_id ? in_col.meta.dict.dict_id : NextTileDictId(),
            .gen = reuse_id ? in_col.meta.dict.gen : 1ULL,
        };
        cols.push_back(dcol);
      } else {
        cols.push_back(writers[k]->Commit(out_count, null_counts[k]));
      }
    }
    out->tile.SetColumns(out_count, std::move(cols));
    if (any_forward_pins) {
      for (const BufferPin& pin : input.Pins()) {
        out->tile.AddPin(pin);
      }
    }
  } catch (const std::bad_alloc&) {
    out->tile.Reset();
    return Status(StatusCode::kMemoryLimitExceeded);
  }

  if (sel_out != nullptr && out_count > 0U && out_count < row_count) {
    const size_t gap =
        static_cast<size_t>(row_count - out_count) * sizeof(uint32_t);
    std::memset(sel_out + out_count, 0, std::min(kTileTailPadBytes, gap));
  }
  out->selected_rows =
      (filter != nullptr && out_count > 0U) ? sel_out : nullptr;
  out->selected_count = out_count;
  out->error_row = UINT64_MAX;
  rollback.Commit();
  return Status::kSuccess;
}

uint64_t RunStageTierC0(std::span<const LambScalar* const> projections,
                        const LambScalar* filter,
                        std::span<const LambScalar::Output> outputs,
                        const uint32_t* selection, uint64_t start_row,
                        uint64_t count, const LambScalar::Input* filter_inputs,
                        const int64_t* filter_literals, uint32_t* logical_rows,
                        LambStageArena* arena,
                        LambScalar::DecimalInputs decimal_inputs,
                        const StageProgram* stage, uint64_t initial_out_count,
                        uint64_t* out_error_row) noexcept {
  if (out_error_row != nullptr) *out_error_row = UINT64_MAX;
  if ((filter == nullptr && projections.empty()) || start_row > count ||
      initial_out_count > start_row) {
    return UINT64_MAX;
  }

  bool can_sink = true;
  if (stage != nullptr) {
    if (!stage->ValidFor(filter, projections)) return UINT64_MAX;
    can_sink = stage->CanSinkErrors();
  } else {
    if (filter != nullptr) {
      if (!filter->outputs.empty() || !filter->Valid() ||
          !filter->IsPredicate()) {
        return UINT64_MAX;
      }
      can_sink = can_sink && filter->CanSinkErrors();
    }
    for (const LambScalar* proj : projections) {
      if (proj == nullptr || !proj->Valid() ||
          (!proj->outputs.empty() && projections.size() != 1U)) {
        return UINT64_MAX;
      }
      can_sink = can_sink && proj->CanSinkErrors();
    }
  }

  const size_t total_outputs = TotalOutputCount(projections);
  const bool needs_arena =
      (filter != nullptr && filter->NeedsArena()) ||
      std::ranges::any_of(projections,
                          [](const LambScalar* p) { return p->NeedsArena(); });
  if (outputs.size() != total_outputs || (needs_arena && arena == nullptr)) {
    return UINT64_MAX;
  }
  if (filter != nullptr &&
      (count > UINT32_MAX || (start_row < count && logical_rows == nullptr))) {
    return UINT64_MAX;
  }

  const size_t frame_base = filter != nullptr ? 1U : 0U;
  if (!decimal_inputs.empty()) {
    if (decimal_inputs.size() != frame_base + projections.size()) {
      return UINT64_MAX;
    }
    if (filter != nullptr &&
        !ValidateDecimalFrame(*filter, decimal_inputs[0])) {
      return UINT64_MAX;
    }
    for (size_t i = 0; i < projections.size(); ++i) {
      if (!ValidateDecimalFrame(*projections[i],
                                decimal_inputs[frame_base + i])) {
        return UINT64_MAX;
      }
    }
  }

  const TileSizingOptions base_sizing{
      .bytes_per_row = EstimateStageBytesPerRow(filter, projections),
  };
  StageProgram::KernelRegion fallback_region{};
  std::span<const StageProgram::KernelRegion> regions;
  uint32_t outer_tile_rows = 0;
  if (stage != nullptr) {
    if (!ResolveStageRegions(*stage, base_sizing, &fallback_region, &regions,
                             &outer_tile_rows)
             .ok()) {
      return UINT64_MAX;
    }
  } else {
    outer_tile_rows = ComputeCacheAwareTileRows(base_sizing);
  }

  if (start_row == count) {
    if ((initial_out_count & 63U) != 0U) {
      const uint64_t wi = initial_out_count >> 6U;
      const uint64_t keep =
          LowBits(static_cast<uint32_t>(initial_out_count & 63U));
      for (size_t k = 0; k < total_outputs; ++k) {
        if (outputs[k].nulls != nullptr) outputs[k].nulls[wi] &= keep;
      }
    }
    return initial_out_count;
  }

  if (filter != nullptr &&
      !filter->RequiredBindings().Accepts(filter_inputs, filter_literals)) {
    return UINT64_MAX;
  }
  for (size_t k = 0; k < total_outputs; ++k) {
    if (outputs[k].values == nullptr || outputs[k].nulls == nullptr) {
      return UINT64_MAX;
    }
  }
  for (size_t i = 0; i < projections.size(); ++i) {
    // A single explicit-output (multi-root or outputs.size()==1) program reads
    // its inputs and literals solely from outputs[0].
    if (!projections[i]->RequiredBindings().Accepts(outputs[i].inputs,
                                                    outputs[i].literals)) {
      return UINT64_MAX;
    }
  }

  // If any referenced input has values == nullptr (valid only when all-NULL),
  // force per-lane evaluation so a corrupt non-NULL null-pointer cannot shadow
  // an earlier lane's SQL error.
  auto has_null_values_ptr = [](const LambScalar& p,
                                const LambScalar::Input* ins) noexcept {
    if (ins == nullptr) return false;
    for (const auto& inst : p.code) {
      if (inst.kind == LambScalar::Kind::kInput &&
          ins[inst.lhs].values == nullptr) {
        return true;
      }
    }
    return false;
  };
  if (can_sink) {
    if (filter != nullptr && has_null_values_ptr(*filter, filter_inputs)) {
      can_sink = false;
    }
    for (size_t i = 0; i < projections.size() && can_sink; ++i) {
      if (has_null_values_ptr(*projections[i], outputs[i].inputs)) {
        can_sink = false;
      }
    }
  }

  const uint32_t lane_cap = can_sink ? kWordLanes : 1U;
  size_t max_frame_scratch = 0;
  if (!ComputeMaxFrameScratch(filter, projections, lane_cap,
                              &max_frame_scratch)) {
    if (arena != nullptr) arena->RecordFailure(StatusCode::kTooBigData);
    return UINT64_MAX;
  }
  if (total_outputs > SIZE_MAX / sizeof(uint64_t)) {
    if (arena != nullptr) arena->RecordFailure(StatusCode::kTooBigData);
    return UINT64_MAX;
  }
  const size_t nw_bytes = total_outputs * sizeof(uint64_t);
  if (max_frame_scratch > SIZE_MAX - (alignof(uint64_t) - 1U)) {
    if (arena != nullptr) arena->RecordFailure(StatusCode::kTooBigData);
    return UINT64_MAX;
  }
  const size_t nw_off = AlignUp(max_frame_scratch, alignof(uint64_t));
  if (nw_bytes > SIZE_MAX - nw_off) {
    if (arena != nullptr) arena->RecordFailure(StatusCode::kTooBigData);
    return UINT64_MAX;
  }

  ScratchBuffer scratch_buf;
  StatusOr<std::byte*> mem_or = scratch_buf.Acquire(nw_off + nw_bytes);
  if (!mem_or.HasValue()) {
    if (arena != nullptr && IsFatalStatus(mem_or.GetStatus())) {
      arena->RecordFailure(mem_or.GetStatus().GetCode());
    }
    return UINT64_MAX;
  }
  std::byte* scratch_mem = mem_or.Value();
  auto* pending_nw = total_outputs > 0
                         ? reinterpret_cast<uint64_t*>(scratch_mem + nw_off)
                         : nullptr;

  const auto init_bo = static_cast<uint32_t>(initial_out_count & 63U);
  if (init_bo != 0U) {
    const uint64_t wi = initial_out_count >> 6U;
    const uint64_t keep = LowBits(init_bo);
    for (size_t k = 0; k < total_outputs; ++k) {
      pending_nw[k] = outputs[k].nulls[wi] & keep;
    }
  } else {
    for (size_t k = 0; k < total_outputs; ++k) pending_nw[k] = 0ULL;
  }

  // Matches jit.cpp: rewind arena per lane only when no projection output can
  // borrow an arena-allocated descriptor or Numeric128.
  const bool reuse_arena =
      needs_arena && arena != nullptr &&
      std::ranges::none_of(
          projections, [](const LambScalar* p) { return p->BorrowsOutput(); });

  auto frame_decimals =
      [&](size_t f) noexcept -> std::span<const LambScalar::DecimalInput> {
    return decimal_inputs.empty() ? std::span<const LambScalar::DecimalInput>{}
                                  : decimal_inputs[f];
  };
  auto fail_at = [&](uint64_t row) noexcept -> uint64_t {
    if (out_error_row != nullptr) *out_error_row = row;
    return UINT64_MAX;
  };

  // Gate on >= kWordLanes (64) so <64-row SIMD RunStage tails skip planning.
  const FilterClusterSchedule filter_sched =
      (filter != nullptr && lane_cap > 1U && (count - start_row) >= kWordLanes)
          ? BuildFilterClusterSchedule(*filter)
          : FilterClusterSchedule{};
  uint64_t out_count = initial_out_count;
  for (uint64_t tile_begin = start_row; tile_begin < count;) {
    const uint64_t tile_end =
        tile_begin + std::min<uint64_t>(outer_tile_rows, count - tile_begin);
    for (uint64_t mt_begin = tile_begin; mt_begin < tile_end;) {
      const auto mt_len = static_cast<uint32_t>(
          std::min<uint64_t>(lane_cap, tile_end - mt_begin));
      uint64_t active_mask = LowBits(mt_len);
      uint64_t pass_mask = active_mask;
      uint32_t first_err_lane = kWordLanes;
      bool lane_dirty = false;

      auto run_filter = [&]() noexcept -> bool {
        const BoundScratch bs =
            BindFrameScratch(*filter, lane_cap, scratch_mem);
        const FrameInputSource fsrc{
            .raw_inputs = filter_inputs,
            .decimals = frame_decimals(0),
            .literals = filter_literals,
            .selection = selection,
        };
        EvalOutcome outcome;
        uint64_t f_err = 0ULL;
        if (!EvalFilterFrame(*filter, filter_sched, fsrc, bs, mt_begin, mt_len,
                             active_mask, arena, outcome, &pass_mask, &f_err)) {
          (void)fail_at(mt_begin + outcome.abort_lane);
          return false;
        }
        lane_dirty |= outcome.arena_dirty;
        if (f_err != 0ULL) {
          first_err_lane = std::min(
              first_err_lane, static_cast<uint32_t>(std::countr_zero(f_err)));
        }
        active_mask = pass_mask & LowBits(first_err_lane);
        return true;
      };

      auto run_project = [&](size_t proj_idx,
                             size_t out_col_base) noexcept -> bool {
        if (active_mask == 0ULL) return true;
        const LambScalar& proj = *projections[proj_idx];
        const BoundScratch bs = BindFrameScratch(proj, lane_cap, scratch_mem);
        const FrameInputSource psrc{
            .raw_inputs = outputs[proj_idx].inputs,
            .decimals = frame_decimals(frame_base + proj_idx),
            .literals = outputs[proj_idx].literals,
            .selection = selection,
        };
        EvalOutcome outcome;
        if (!EvalFrame(proj, psrc, bs, mt_begin, mt_len, active_mask, arena,
                       outcome)) {
          (void)fail_at(mt_begin + outcome.abort_lane);
          return false;
        }
        lane_dirty |= outcome.arena_dirty;
        const uint64_t p_err = ComputeFrameRootErrors(
            proj, bs.slots, active_mask, outcome.replay_mask);
        if (p_err != 0ULL) {
          first_err_lane = std::min(
              first_err_lane, static_cast<uint32_t>(std::countr_zero(p_err)));
          active_mask &= LowBits(first_err_lane);
        }
        if (first_err_lane == kWordLanes) {
          const size_t rc = RootCount(proj);
          for (size_t r = 0; r < rc; ++r) {
            const uint32_t rid = RootId(proj, r);
            const size_t col_idx = out_col_base + r;
            uint32_t fail_lane = 0U;
            if (!StoreRootToRawOutput(bs.slots[rid], proj.code[rid].type,
                                      pass_mask, mt_len, out_count,
                                      outputs[col_idx], pending_nw[col_idx],
                                      arena, &fail_lane)) {
              (void)fail_at(mt_begin + fail_lane);
              return false;
            }
          }
        }
        return true;
      };

      if (stage != nullptr) {
        uint32_t cur_domain = 0U;
        size_t out_col_cursor = 0U;
        for (const StageProgram::KernelRegion& region : regions) {
          if (cur_domain != region.domain_in) return UINT64_MAX;
          for (uint32_t oi = region.op_begin; oi < region.op_end; ++oi) {
            const StageProgram::Op& op = stage->ops[oi];
            switch (op.kind) {
              case StageProgram::OpKind::kScanCol:
              case StageProgram::OpKind::kCallTile:
                break;
              case StageProgram::OpKind::kFilter:
                if (!run_filter()) return UINT64_MAX;
                cur_domain = op.domain_out;
                break;
              case StageProgram::OpKind::kProject: {
                const size_t proj_idx = op.scalar_id - frame_base;
                if (!run_project(proj_idx, out_col_cursor)) return UINT64_MAX;
                out_col_cursor += RootCount(*projections[proj_idx]);
                break;
              }
              case StageProgram::OpKind::kErrorBarrier:
                if (first_err_lane < kWordLanes) {
                  return fail_at(mt_begin + first_err_lane);
                }
                break;
              default:
                return UINT64_MAX;
            }
          }
          if (cur_domain != region.domain_out) return UINT64_MAX;
        }
      } else {
        if (filter != nullptr && !run_filter()) return UINT64_MAX;
        size_t out_col_cursor = 0U;
        for (size_t i = 0; i < projections.size(); ++i) {
          if (!run_project(i, out_col_cursor)) return UINT64_MAX;
          out_col_cursor += RootCount(*projections[i]);
        }
        if (first_err_lane < kWordLanes) {
          return fail_at(mt_begin + first_err_lane);
        }
      }

      if (filter != nullptr) {
        out_count = EmitSelectedRows(logical_rows, out_count, mt_begin, mt_len,
                                     pass_mask);
      } else {
        out_count += mt_len;
      }
      if (reuse_arena && lane_dirty) {
        arena->FinishLane();
      }
      mt_begin += mt_len;
    }
    tile_begin = tile_end;
  }

  if ((out_count & 63U) != 0U) {
    const uint64_t wi = out_count >> 6U;
    const uint64_t tail = LowBits(static_cast<uint32_t>(out_count & 63U));
    for (size_t k = 0; k < total_outputs; ++k) {
      outputs[k].nulls[wi] = pending_nw[k] & tail;
    }
  }
  return out_count;
}

namespace {

inline void WriteSortBe32(uint8_t* dst, uint32_t v) noexcept {
  const uint32_t be = htobe32(v);
  std::memcpy(dst, &be, sizeof(be));
}

inline void WriteSortBe64(uint8_t* dst, uint64_t v) noexcept {
  const uint64_t be = htobe64(v);
  std::memcpy(dst, &be, sizeof(be));
}

inline size_t SortKeyStrideBytes(JitSortKeyKind kind) noexcept {
  switch (kind) {
    case JitSortKeyKind::kNull:
      return 0;
    case JitSortKeyKind::kInt64:
    case JitSortKeyKind::kUint64:
    case JitSortKeyKind::kDate:
    case JitSortKeyKind::kTime:
    case JitSortKeyKind::kDouble:
    case JitSortKeyKind::kDec64:
      return 8;
    case JitSortKeyKind::kTimestamp:
    case JitSortKeyKind::kDatetime:
      return sizeof(TimestampValue);
    case JitSortKeyKind::kInterval:
      return sizeof(IntervalValue);
    case JitSortKeyKind::kVarChar:
    case JitSortKeyKind::kBytes:
      return sizeof(StringSlice);
  }
  return 0;
}

inline void EncodeOneSortKey(const JitSortKeySpec& spec, const void* raw_ptr,
                             bool is_null, uint8_t* dst,
                             uint8_t* needs_tiebreak) noexcept {
  using enum JitSortKeyKind;
  if (spec.kind == kNull) {
    is_null = true;
  }
  if (spec.nullable) {
    *dst++ =
        is_null ? (spec.nulls_first ? uint8_t{0} : uint8_t{2}) : uint8_t{1};
  }
  const size_t payload = SortKeyPayloadBytes(spec.kind, spec.str_prefix_len);
  if (is_null) {
    if (payload > 0) {
      const bool is_var = spec.kind == kVarChar || spec.kind == kBytes;
      std::memset(dst, (is_var && !spec.ascending) ? 0xff : 0x00, payload);
    }
    return;
  }
  constexpr uint64_t kSign64 = uint64_t{1} << 63U;
  const uint64_t inv64 = spec.ascending ? uint64_t{0} : ~uint64_t{0};
  const uint32_t inv32 = spec.ascending ? uint32_t{0} : ~uint32_t{0};
  switch (spec.kind) {
    case kNull:
      break;
    case kInt64:
    case kDate:
    case kTime:
    case kDec64: {
      int64_t v = 0;
      std::memcpy(&v, raw_ptr, sizeof(v));
      WriteSortBe64(dst, (static_cast<uint64_t>(v) ^ kSign64) ^ inv64);
      break;
    }
    case kUint64: {
      uint64_t u = 0;
      std::memcpy(&u, raw_ptr, sizeof(u));
      WriteSortBe64(dst, u ^ inv64);
      break;
    }
    case kDouble: {
      double d = 0.0;
      std::memcpy(&d, raw_ptr, sizeof(d));
      WriteSortBe64(dst, DoubleToSortableU64(d) ^ inv64);
      break;
    }
    case kTimestamp:
    case kDatetime: {
      TimestampValue ts{};
      std::memcpy(&ts, raw_ptr, sizeof(ts));
      WriteSortBe64(dst, (static_cast<uint64_t>(ts.seconds) ^ kSign64) ^ inv64);
      WriteSortBe32(dst + 8, static_cast<uint32_t>(ts.nanos) ^ inv32);
      break;
    }
    case kInterval: {
      IntervalValue iv{};
      std::memcpy(&iv, raw_ptr, sizeof(iv));
      WriteSortBe64(dst, (static_cast<uint64_t>(iv.months) ^ kSign64) ^ inv64);
      WriteSortBe64(dst + 8,
                    (static_cast<uint64_t>(iv.days) ^ kSign64) ^ inv64);
      WriteSortBe64(dst + 16,
                    (static_cast<uint64_t>(iv.nanos) ^ kSign64) ^ inv64);
      break;
    }
    case kVarChar:
    case kBytes: {
      StringSlice sl{};
      std::memcpy(&sl, raw_ptr, sizeof(sl));
      const uint32_t len = sl.length;
      const char* src = sl.Data();
      const size_t copy_n = std::min<size_t>(len, spec.str_prefix_len);
      if (len > spec.str_prefix_len) {
        *needs_tiebreak = 1;
      }
      for (size_t b = 0; b < copy_n; ++b) {
        const uint8_t ch = static_cast<uint8_t>(src[b]);
        if (ch == 0) {
          *needs_tiebreak = 1;
        }
        dst[b] = spec.ascending ? ch : static_cast<uint8_t>(~ch);
      }
      if (copy_n < spec.str_prefix_len) {
        std::memset(dst + copy_n, spec.ascending ? 0x00 : 0xff,
                    spec.str_prefix_len - copy_n);
      }
      break;
    }
  }
}

inline bool ValidateSortColumnVals(std::span<const JitSortKeySpec> keys,
                                   const void* const* col_vals,
                                   uint32_t const_mask,
                                   uint32_t const_null_mask) noexcept {
  if (col_vals == nullptr) {
    return false;
  }
  for (size_t k = 0; k < keys.size(); ++k) {
    const uint32_t bit = uint32_t{1} << k;
    const bool is_const_null =
        ((const_mask & bit) != 0U) && ((const_null_mask & bit) != 0U);
    if (keys[k].kind != JitSortKeyKind::kNull && !is_const_null &&
        col_vals[k] == nullptr) {
      return false;
    }
  }
  return true;
}

inline bool ResolveColumnSortCell(const JitSortKeySpec& spec, size_t k,
                                  const void* const* col_vals,
                                  const uint64_t* const* col_nulls,
                                  uint32_t const_mask, uint32_t const_null_mask,
                                  uint32_t phys_idx, bool row_is_null,
                                  const void** out_ptr) noexcept {
  if (spec.kind == JitSortKeyKind::kNull || row_is_null) {
    *out_ptr = nullptr;
    return true;
  }
  const uint32_t bit = uint32_t{1} << k;
  if ((const_mask & bit) != 0U) {
    if ((const_null_mask & bit) != 0U) {
      *out_ptr = nullptr;
      return true;
    }
    *out_ptr = col_vals[k];
    return false;
  }
  if (spec.nullable && col_nulls != nullptr && col_nulls[k] != nullptr) {
    const uint64_t word = col_nulls[k][phys_idx >> 6U];
    if (((word >> (phys_idx & 63U)) & 1ULL) != 0ULL) {
      *out_ptr = nullptr;
      return true;
    }
  }
  *out_ptr = static_cast<const uint8_t*>(col_vals[k]) +
             static_cast<size_t>(phys_idx) * SortKeyStrideBytes(spec.kind);
  return false;
}

}  // namespace

bool EncodeSortKeysColumnsTierC0(std::span<const JitSortKeySpec> keys,
                                 const SortColumnArgs& args) noexcept {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return false;
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.out_diff_mask != nullptr) {
    std::memset(args.out_diff_mask, 0, layout.key_width);
  }
  if (args.count == 0) {
    return true;
  }
  if (args.out_keys == nullptr ||
      !ValidateSortColumnVals(keys, args.col_vals, args.const_mask,
                              args.const_null_mask)) {
    return false;
  }
  uint8_t any_tb = 0;
  for (size_t i = 0; i < args.count; ++i) {
    const uint32_t phys = args.selection != nullptr ? args.selection[i]
                                                    : static_cast<uint32_t>(i);
    const bool row_null = phys == kNullRowIndex;
    uint8_t* row_dst = args.out_keys + i * layout.key_width;
    for (size_t k = 0; k < keys.size(); ++k) {
      const void* cell = nullptr;
      const bool is_null = ResolveColumnSortCell(
          keys[k], k, args.col_vals, args.col_nulls, args.const_mask,
          args.const_null_mask, phys, row_null, &cell);
      EncodeOneSortKey(keys[k], cell, is_null, row_dst + layout.offsets[k],
                       &any_tb);
    }
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = any_tb;
  }
  ComputeSortDiffMask(args.out_keys, args.count, layout.key_width,
                      args.out_diff_mask);
  return true;
}

bool EncodeSortKeysRowsTierC0(std::span<const JitSortKeySpec> keys,
                              const SortRowArgs& args) noexcept {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return false;
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.out_diff_mask != nullptr) {
    std::memset(args.out_diff_mask, 0, layout.key_width);
  }
  if (args.count == 0) {
    return true;
  }
  if (args.row_ptrs == nullptr || args.out_keys == nullptr) {
    return false;
  }
  uint8_t any_tb = 0;
  for (size_t i = 0; i < args.count; ++i) {
    const uint8_t* row = args.row_ptrs[i];
    if (row == nullptr) {
      return false;
    }
    uint8_t* row_dst = args.out_keys + i * layout.key_width;
    for (size_t k = 0; k < keys.size(); ++k) {
      const JitSortKeySpec& spec = keys[k];
      const bool is_null =
          spec.kind == JitSortKeyKind::kNull ||
          (spec.nullable &&
           (row[spec.null_bit_index >> 3U] &
            static_cast<uint8_t>(1U << (spec.null_bit_index & 7U))) != 0U);
      EncodeOneSortKey(spec, is_null ? nullptr : (row + spec.row_byte_offset),
                       is_null, row_dst + layout.offsets[k], &any_tb);
    }
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = any_tb;
  }
  ComputeSortDiffMask(args.out_keys, args.count, layout.key_width,
                      args.out_diff_mask);
  return true;
}

size_t FilterTopNFenceColumnsTierC0(std::span<const JitSortKeySpec> keys,
                                    const SortFenceArgs& args) noexcept {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return SIZE_MAX;
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.count == 0) {
    return 0;
  }
  if (args.fence_key == nullptr || args.out_rows == nullptr ||
      !ValidateSortColumnVals(keys, args.col_vals, args.const_mask,
                              args.const_null_mask)) {
    return SIZE_MAX;
  }
  const bool strict_less = args.allow_equal_skip && layout.all_fixed_width;
  const bool need_rest_on_accept =
      args.out_keys != nullptr || args.out_needs_tiebreak != nullptr;
  std::array<uint8_t, 1 + 24> scratch{};
  size_t out_n = 0;
  uint8_t any_tb = 0;
  for (size_t i = 0; i < args.count; ++i) {
    const uint32_t phys = args.selection != nullptr ? args.selection[i]
                                                    : static_cast<uint32_t>(i);
    const bool row_null = phys == kNullRowIndex;
    uint8_t* row_dst = args.out_keys != nullptr
                           ? (args.out_keys + out_n * layout.key_width)
                           : nullptr;
    uint8_t row_tb = 0;
    bool definitely_less = false;
    bool rejected = false;
    for (size_t k = 0; k < keys.size(); ++k) {
      const JitSortKeySpec& spec = keys[k];
      const size_t off = layout.offsets[k];
      const size_t kw = (spec.nullable ? size_t{1} : size_t{0}) +
                        SortKeyPayloadBytes(spec.kind, spec.str_prefix_len);
      uint8_t* dst = row_dst != nullptr ? (row_dst + off) : scratch.data();
      const void* cell = nullptr;
      const bool is_null = ResolveColumnSortCell(
          spec, k, args.col_vals, args.col_nulls, args.const_mask,
          args.const_null_mask, phys, row_null, &cell);
      EncodeOneSortKey(spec, cell, is_null, dst, &row_tb);
      if (!definitely_less && kw > 0) {
        const int cmp = std::memcmp(dst, args.fence_key + off, kw);
        if (cmp > 0) {
          rejected = true;
          break;
        }
        if (cmp < 0) {
          definitely_less = true;
          if (!need_rest_on_accept) {
            break;
          }
        }
      }
    }
    if (!rejected && (definitely_less || !strict_less)) {
      args.out_rows[out_n++] = static_cast<uint32_t>(i);
      any_tb |= row_tb;
    }
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = any_tb;
  }
  return out_n;
}

int32_t CompareSortRowsTierC0(std::span<const JitSortKeySpec> keys,
                              const uint8_t* lhs, const uint8_t* rhs) noexcept {
  if (lhs == rhs) {
    return 0;
  }
  if (lhs == nullptr) {
    return -1;
  }
  if (rhs == nullptr) {
    return 1;
  }
  using enum JitSortKeyKind;
  for (const JitSortKeySpec& spec : keys) {
    if (spec.kind == kNull) {
      continue;
    }
    const bool nl =
        spec.nullable &&
        (lhs[spec.null_bit_index >> 3U] &
         static_cast<uint8_t>(1U << (spec.null_bit_index & 7U))) != 0U;
    const bool nr =
        spec.nullable &&
        (rhs[spec.null_bit_index >> 3U] &
         static_cast<uint8_t>(1U << (spec.null_bit_index & 7U))) != 0U;
    if (nl || nr) {
      if (nl == nr) {
        continue;
      }
      return (nl ? (spec.nulls_first ? -1 : 1) : (spec.nulls_first ? 1 : -1));
    }
    const uint8_t* lp = lhs + spec.row_byte_offset;
    const uint8_t* rp = rhs + spec.row_byte_offset;
    int32_t cmp = 0;
    switch (spec.kind) {
      case kNull:
        break;
      case kInt64:
      case kDate:
      case kTime:
      case kDec64: {
        int64_t a = 0;
        int64_t b = 0;
        std::memcpy(&a, lp, sizeof(a));
        std::memcpy(&b, rp, sizeof(b));
        cmp = (a < b) ? -1 : (a > b ? 1 : 0);
        break;
      }
      case kUint64: {
        uint64_t a = 0;
        uint64_t b = 0;
        std::memcpy(&a, lp, sizeof(a));
        std::memcpy(&b, rp, sizeof(b));
        cmp = (a < b) ? -1 : (a > b ? 1 : 0);
        break;
      }
      case kDouble: {
        double da = 0.0;
        double db = 0.0;
        std::memcpy(&da, lp, sizeof(da));
        std::memcpy(&db, rp, sizeof(db));
        const uint64_t a = DoubleToSortableU64(da);
        const uint64_t b = DoubleToSortableU64(db);
        cmp = (a < b) ? -1 : (a > b ? 1 : 0);
        break;
      }
      case kTimestamp:
      case kDatetime: {
        TimestampValue a{};
        TimestampValue b{};
        std::memcpy(&a, lp, sizeof(a));
        std::memcpy(&b, rp, sizeof(b));
        if (a.seconds != b.seconds) {
          cmp = a.seconds < b.seconds ? -1 : 1;
        } else if (a.nanos != b.nanos) {
          cmp = a.nanos < b.nanos ? -1 : 1;
        }
        break;
      }
      case kInterval: {
        IntervalValue a{};
        IntervalValue b{};
        std::memcpy(&a, lp, sizeof(a));
        std::memcpy(&b, rp, sizeof(b));
        if (a.months != b.months) {
          cmp = a.months < b.months ? -1 : 1;
        } else if (a.days != b.days) {
          cmp = a.days < b.days ? -1 : 1;
        } else if (a.nanos != b.nanos) {
          cmp = a.nanos < b.nanos ? -1 : 1;
        }
        break;
      }
      case kVarChar:
      case kBytes: {
        StringSlice a{};
        StringSlice b{};
        std::memcpy(&a, lp, sizeof(a));
        std::memcpy(&b, rp, sizeof(b));
        const std::string_view sa = a.View();
        const std::string_view sb = b.View();
        const size_t n = std::min(sa.size(), sb.size());
        const int mc = n == 0 ? 0 : std::memcmp(sa.data(), sb.data(), n);
        if (mc != 0) {
          cmp = mc < 0 ? -1 : 1;
        } else if (sa.size() != sb.size()) {
          cmp = sa.size() < sb.size() ? -1 : 1;
        }
        break;
      }
    }
    if (cmp != 0) {
      return spec.ascending ? cmp : -cmp;
    }
  }
  return 0;
}

namespace {

#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
#define TINYLAMB_K6_AVX2_TARGET __attribute__((target("avx2")))
[[nodiscard]] bool HasAvx2K6() noexcept {
#ifdef __AVX2__
  return true;
#else
  static const bool ok = __builtin_cpu_supports("avx2");
  return ok;
#endif
}

[[nodiscard]] TINYLAMB_K6_AVX2_TARGET bool KeysNotEqualAvx2(
    const uint8_t* a, const uint8_t* b, size_t len) noexcept {
  size_t off = 0;
  while (off + 32U <= len) {
    const __m256i va =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(a + off));
    const __m256i vb =
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(b + off));
    if (_mm256_movemask_epi8(_mm256_cmpeq_epi8(va, vb)) != -1) {
      return true;
    }
    off += 32U;
  }
  if (off + 16U <= len) {
    const __m128i va =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(a + off));
    const __m128i vb =
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(b + off));
    if (_mm_movemask_epi8(_mm_cmpeq_epi8(va, vb)) != 0xFFFF) {
      return true;
    }
    off += 16U;
  }
  if (off + 8U <= len) {
    uint64_t wa = 0;
    uint64_t wb = 0;
    std::memcpy(&wa, a + off, sizeof(wa));
    std::memcpy(&wb, b + off, sizeof(wb));
    if (wa != wb) return true;
    off += 8U;
  }
  if (off + 4U <= len) {
    uint32_t wa = 0;
    uint32_t wb = 0;
    std::memcpy(&wa, a + off, sizeof(wa));
    std::memcpy(&wb, b + off, sizeof(wb));
    if (wa != wb) return true;
    off += 4U;
  }
  for (; off < len; ++off) {
    if (a[off] != b[off]) return true;
  }
  return false;
}

TINYLAMB_K6_AVX2_TARGET void ComputeIndexedKeyBoundaryMaskAvx2(
    const uint8_t* keys, const uint32_t* order, size_t n, size_t stride,
    size_t cmp_width, uint8_t* out_mask) noexcept {
  out_mask[0] = 1U;
  const uint8_t* prev = keys + (order ? size_t{order[0]} : size_t{0}) * stride;
  for (size_t i = 1U; i < n; ++i) {
    const uint8_t* cur = keys + (order ? size_t{order[i]} : i) * stride;
    out_mask[i] = KeysNotEqualAvx2(prev, cur, cmp_width) ? 1U : 0U;
    prev = cur;
  }
}
#undef TINYLAMB_K6_AVX2_TARGET
#elif defined(__ARM_NEON) || defined(__ARM_NEON__)
[[nodiscard]] bool KeysNotEqualNeon(const uint8_t* a, const uint8_t* b,
                                    size_t len) noexcept {
  size_t off = 0;
  while (off + 16U <= len) {
    const uint8x16_t va = vld1q_u8(a + off);
    const uint8x16_t vb = vld1q_u8(b + off);
    if (vminvq_u8(vceqq_u8(va, vb)) == 0U) {
      return true;
    }
    off += 16U;
  }
  if (off + 8U <= len) {
    uint64_t wa = 0;
    uint64_t wb = 0;
    std::memcpy(&wa, a + off, sizeof(wa));
    std::memcpy(&wb, b + off, sizeof(wb));
    if (wa != wb) return true;
    off += 8U;
  }
  if (off + 4U <= len) {
    uint32_t wa = 0;
    uint32_t wb = 0;
    std::memcpy(&wa, a + off, sizeof(wa));
    std::memcpy(&wb, b + off, sizeof(wb));
    if (wa != wb) return true;
    off += 4U;
  }
  for (; off < len; ++off) {
    if (a[off] != b[off]) return true;
  }
  return false;
}
#endif

}  // namespace

void ComputeIndexedKeyBoundaryMask(const uint8_t* keys, const uint32_t* order,
                                   size_t n, size_t stride, size_t cmp_width,
                                   uint8_t* out_mask) noexcept {
  if (n == 0 || out_mask == nullptr) {
    return;
  }
  if (cmp_width == 0) {
    out_mask[0] = 1U;
    if (n > 1U) {
      std::memset(out_mask + 1, 0, n - 1U);
    }
    return;
  }
  if (keys == nullptr || stride < cmp_width) {
    return;
  }
#if (defined(__x86_64__) || defined(__i386__)) && \
    (defined(__GNUC__) || defined(__clang__))
  if (HasAvx2K6()) {
    ComputeIndexedKeyBoundaryMaskAvx2(keys, order, n, stride, cmp_width,
                                      out_mask);
    return;
  }
#endif
  out_mask[0] = 1U;
  const uint8_t* prev = keys + (order ? size_t{order[0]} : size_t{0}) * stride;
  for (size_t i = 1U; i < n; ++i) {
    const uint8_t* cur = keys + (order ? size_t{order[i]} : i) * stride;
#if defined(__ARM_NEON) || defined(__ARM_NEON__)
    out_mask[i] = KeysNotEqualNeon(prev, cur, cmp_width) ? 1U : 0U;
#else
    out_mask[i] = std::memcmp(prev, cur, cmp_width) != 0 ? 1U : 0U;
#endif
    prev = cur;
  }
}

size_t ProbeFlatAoS16PairsTierC0(const FlatAoS16Slot* slots, size_t mask,
                                 const int64_t* keys, size_t begin,
                                 size_t count, const LowProbe::Entry* entries,
                                 uint32_t* out_probe,
                                 uint32_t* out_build) noexcept {
  constexpr size_t kChunk = 64;
  std::array<size_t, kChunk> heads;
  size_t n = 0;
  for (size_t off = 0; off < count; off += kChunk) {
    const size_t cnt = std::min(kChunk, count - off);
    ProbeFlatAoS16Batch(slots, mask, keys, nullptr, 0, begin + off, cnt,
                        heads.data());
    for (size_t i = 0; i < cnt; ++i) {
      if (heads[i] == SIZE_MAX) continue;
      out_probe[n] = static_cast<uint32_t>(begin + off + i);
      out_build[n] = static_cast<uint32_t>(entries[heads[i]].row);
      ++n;
    }
  }
  return n;
}

size_t ProbeFlatAoS16FirstHitTierC0(
    const FlatAoS16Slot* slots, size_t mask, const int64_t* keys, size_t begin,
    size_t count, const LowProbe::Entry* entries, uint32_t* out_probe,
    uint32_t* out_build, uint32_t* out_cont_probe, uint64_t* out_cont_next,
    size_t* out_cont_count) noexcept {
  constexpr size_t kChunk = 64;
  std::array<size_t, kChunk> heads;
  size_t n = 0;
  size_t c = 0;
  for (size_t off = 0; off < count; off += kChunk) {
    const size_t cnt = std::min(kChunk, count - off);
    ProbeFlatAoS16Batch(slots, mask, keys, nullptr, 0, begin + off, cnt,
                        heads.data());
    for (size_t i = 0; i < cnt; ++i) {
      const size_t head = heads[i];
      if (head == SIZE_MAX) continue;
      const uint32_t pr = static_cast<uint32_t>(begin + off + i);
      out_probe[n] = pr;
      out_build[n] = static_cast<uint32_t>(entries[head].row);
      ++n;
      const size_t next = entries[head].next;
      if (next != SIZE_MAX) {
        out_cont_probe[c] = pr;
        out_cont_next[c] = static_cast<uint64_t>(next);
        ++c;
      }
    }
  }
  if (out_cont_count != nullptr) *out_cont_count = c;
  return n;
}

size_t ProbeDirectArrayPairsTierC0(const uint32_t* heads, int64_t min_key,
                                   uint64_t span_minus_1, const int64_t* keys,
                                   size_t begin, size_t count,
                                   const LowProbe::Entry* entries,
                                   uint32_t* out_probe, uint32_t* out_build,
                                   uint32_t* out_cont_probe,
                                   uint64_t* out_cont_next,
                                   size_t* out_cont_count) noexcept {
  const uint64_t min_u = static_cast<uint64_t>(min_key);
  size_t n = 0;
  size_t c = 0;
  for (size_t i = 0; i < count; ++i) {
    const uint64_t off = static_cast<uint64_t>(keys[begin + i]) - min_u;
    if (off > span_minus_1) continue;
    const uint32_t h = heads[off];
    if (h == UINT32_MAX) continue;
    const uint32_t pr = static_cast<uint32_t>(begin + i);
    out_probe[n] = pr;
    if (entries == nullptr) {
      out_build[n] = h;
    } else {
      out_build[n] = static_cast<uint32_t>(entries[h].row);
      const size_t next = entries[h].next;
      if (next != SIZE_MAX) {
        out_cont_probe[c] = pr;
        out_cont_next[c] = static_cast<uint64_t>(next);
        ++c;
      }
    }
    ++n;
  }
  if (out_cont_count != nullptr) *out_cont_count = c;
  return n;
}

size_t ProbeBitsetTierC0(const uint64_t* bits, int64_t min_key,
                         uint64_t span_minus_1, const int64_t* keys,
                         size_t begin, size_t count, bool invert_anti,
                         uint32_t* out_probe) noexcept {
  const uint64_t min_u = static_cast<uint64_t>(min_key);
  size_t n = 0;
  for (size_t i = 0; i < count; ++i) {
    const uint64_t off = static_cast<uint64_t>(keys[begin + i]) - min_u;
    const bool hit =
        off <= span_minus_1 && ((bits[off >> 6U] >> (off & 63U)) & 1ULL) != 0U;
    if (hit != invert_anti) {
      out_probe[n++] = static_cast<uint32_t>(begin + i);
    }
  }
  return n;
}

size_t ProbeSingletonPairsTierC0(int64_t skey, uint32_t srow,
                                 const int64_t* keys, size_t begin,
                                 size_t count, uint32_t* out_probe,
                                 uint32_t* out_build) noexcept {
  size_t n = 0;
  for (size_t i = 0; i < count; ++i) {
    if (keys[begin + i] == skey) {
      out_probe[n] = static_cast<uint32_t>(begin + i);
      out_build[n] = srow;
      ++n;
    }
  }
  return n;
}

size_t ProbeSwiss16OneTierC0(const uint8_t* ctrl, const FlatAoS16Slot* slots,
                             size_t mask, uint64_t hash,
                             int64_t needle) noexcept {
  constexpr size_t kGroupMask = ~(SwissGroup16::kWidth - 1U);
  const uint8_t tag = HashSpec::Tag7(hash);
  const size_t start = HashSpec::Bucket(hash, mask) & kGroupMask;
  size_t group = start;
  for (;;) {
    uint16_t hits = SwissGroup16::MatchTag(&ctrl[group], tag);
    while (hits != 0U) {
      const size_t idx = group + static_cast<size_t>(std::countr_zero(hits));
      if (slots[idx].key == needle) return static_cast<size_t>(slots[idx].head);
      hits &= static_cast<uint16_t>(hits - 1U);
    }
    if (SwissGroup16::MatchEmpty(&ctrl[group]) != 0U) return SIZE_MAX;
    group = (group + SwissGroup16::kWidth) & mask;
    if (group == start) return SIZE_MAX;
  }
}

void ProbeSwiss16HeadsTierC0(const uint8_t* ctrl, const FlatAoS16Slot* slots,
                             size_t mask, const int64_t* keys, size_t count,
                             size_t* out_heads) noexcept {
  for (size_t i = 0; i < count; ++i) {
    const int64_t k = keys[i];
    out_heads[i] = ProbeSwiss16OneTierC0(ctrl, slots, mask, HashInt64(k), k);
  }
}

void InsertBuildFlatAoS16TierC0(FlatAoS16Slot* slots, size_t mask,
                                LowProbe::Entry* entries,
                                const int64_t* flat_keys, size_t begin,
                                size_t end, size_t limit, bool dedup,
                                size_t* out_occupied, bool* out_duplicate,
                                size_t* out_deferred_head) noexcept {
  size_t occupied = 0;
  bool dup = false;
  size_t deferred_head = SIZE_MAX;
  size_t* deferred_tail = &deferred_head;
  for (size_t i = begin; i < end; ++i) {
    const size_t row = entries[i].row;
    const int64_t key = flat_keys[row];
    const size_t start = HashSpec::Bucket(HashInt64(key), mask);
    size_t pos = start;
    bool overflow = false;
    while (slots[pos].head != FlatAoS16Slot::kEmpty && slots[pos].key != key) {
      if (pos + 1U == limit) {
        overflow = true;
        break;
      }
      pos = (pos + 1U) & mask;
      if (pos == start) {
        overflow = true;
        break;
      }
    }
    if (overflow) {
      *deferred_tail = i;
      deferred_tail = &entries[i].next;
      continue;
    }
    const uint64_t head = slots[pos].head;
    if (dedup && head != FlatAoS16Slot::kEmpty) {
      continue;
    }
    slots[pos].key = key;
    entries[i] = {row, head == FlatAoS16Slot::kEmpty
                           ? SIZE_MAX
                           : static_cast<size_t>(head)};
    slots[pos].head = static_cast<uint64_t>(i);
    if (head == FlatAoS16Slot::kEmpty) {
      ++occupied;
    } else if (!dedup) {
      dup = true;
    }
  }
  *deferred_tail = SIZE_MAX;
  if (out_occupied != nullptr) *out_occupied = occupied;
  if (out_duplicate != nullptr) *out_duplicate = dup;
  if (out_deferred_head != nullptr) *out_deferred_head = deferred_head;
}

size_t ProbeStarStepTierC0(StageProgram::HtLayout layout, const void* table_ptr,
                           uint64_t param0, uint64_t param1,
                           const LowProbe::Entry* entries, const int64_t* keys,
                           const uint64_t* key_nulls,
                           const uint32_t* key_row_map,
                           const uint16_t* active_in, size_t count,
                           bool invert_anti, uint16_t* out_surv_pos,
                           uint32_t* out_build_row) noexcept {
  constexpr uint32_t kDirectNil = std::numeric_limits<uint32_t>::max();
  size_t out_n = 0;
  for (size_t p = 0; p < count; ++p) {
    const size_t logical_i = active_in != nullptr ? active_in[p] : p;
    const uint32_t phys_i = key_row_map != nullptr
                                ? key_row_map[logical_i]
                                : static_cast<uint32_t>(logical_i);
    const bool is_null =
        phys_i == kNullRowIndex ||
        (key_nulls != nullptr &&
         ((key_nulls[phys_i >> 6U] >> (phys_i & 63U)) & 1ULL) != 0ULL);
    if (is_null) {
      if (invert_anti) {
        out_surv_pos[out_n++] = static_cast<uint16_t>(p);
      }
      continue;
    }
    const int64_t k = keys[phys_i];
    bool hit = false;
    uint32_t brow = 0;
    switch (layout) {
      case StageProgram::HtLayout::kFlatAoS16: {
        const auto* slots = static_cast<const FlatAoS16Slot*>(table_ptr);
        const auto mask = static_cast<size_t>(param0);
        const size_t head = ProbeFlatAoS16One(slots, mask, HashInt64(k), k);
        if (head != SIZE_MAX) {
          hit = true;
          if (entries != nullptr)
            brow = static_cast<uint32_t>(entries[head].row);
        }
        break;
      }
      case StageProgram::HtLayout::kDirectArray: {
        const auto* heads = static_cast<const uint32_t*>(table_ptr);
        const uint64_t off = static_cast<uint64_t>(k) - param0;
        if (off <= param1) {
          const uint32_t h = heads[static_cast<size_t>(off)];
          if (h != kDirectNil) {
            hit = true;
            brow = h;
          }
        }
        break;
      }
      case StageProgram::HtLayout::kBitset: {
        const auto* bits = static_cast<const uint64_t*>(table_ptr);
        const uint64_t off = static_cast<uint64_t>(k) - param0;
        hit = off <= param1 &&
              ((bits[static_cast<size_t>(off >> 6U)] >> (off & 63U)) & 1ULL) !=
                  0ULL;
        break;
      }
      case StageProgram::HtLayout::kSingleton: {
        hit = (k == static_cast<int64_t>(param0));
        brow = static_cast<uint32_t>(param1);
        break;
      }
      case StageProgram::HtLayout::kSwiss16:
        break;
    }
    if (hit != invert_anti) {
      out_surv_pos[out_n] = static_cast<uint16_t>(p);
      if (out_build_row != nullptr) out_build_row[out_n] = brow;
      ++out_n;
    }
  }
  return out_n;
}

size_t FilterDictCodesTierC0(uint8_t code_bytes, const void* codes,
                             const uint64_t* null_bm, const uint32_t* sel,
                             const uint8_t* bitset, uint32_t dict_size,
                             size_t count, uint32_t* out_rows) noexcept {
  if (count == 0) return 0;
  if (codes == nullptr || bitset == nullptr || out_rows == nullptr ||
      (code_bytes != 1U && code_bytes != 2U && code_bytes != 4U)) {
    return SIZE_MAX;
  }
  const auto* c8 = static_cast<const uint8_t*>(codes);
  const auto* c16 = static_cast<const uint16_t*>(codes);
  const auto* c32 = static_cast<const uint32_t*>(codes);
  size_t out_n = 0;
  for (size_t i = 0; i < count; ++i) {
    const uint32_t pr = sel != nullptr ? sel[i] : static_cast<uint32_t>(i);
    if (pr == kNullRowIndex ||
        (null_bm != nullptr &&
         ((null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL)) {
      continue;
    }
    const uint32_t code =
        code_bytes == 1U
            ? static_cast<uint32_t>(c8[pr])
            : (code_bytes == 2U ? static_cast<uint32_t>(c16[pr]) : c32[pr]);
    if (code >= dict_size) return SIZE_MAX;
    if (((bitset[code >> 3U] >> (code & 7U)) & 1U) != 0U) {
      out_rows[out_n++] = static_cast<uint32_t>(i);
    }
  }
  return out_n;
}

size_t ProbeDictCodesTierC0(uint8_t code_bytes, const void* codes,
                            const uint64_t* null_bm, const uint32_t* sel,
                            const uint32_t* remap, uint32_t p_dict_size,
                            const uint32_t* heads, uint32_t heads_size,
                            size_t begin, size_t count, bool invert_anti,
                            uint32_t* out_probe, uint32_t* out_head) noexcept {
  if (count == 0) return 0;
  if (codes == nullptr || heads == nullptr || out_probe == nullptr ||
      (code_bytes != 1U && code_bytes != 2U && code_bytes != 4U)) {
    return SIZE_MAX;
  }
  constexpr uint32_t kNilHead = std::numeric_limits<uint32_t>::max();
  const auto* c8 = static_cast<const uint8_t*>(codes);
  const auto* c16 = static_cast<const uint16_t*>(codes);
  const auto* c32 = static_cast<const uint32_t*>(codes);
  size_t out_n = 0;
  for (size_t off = 0; off < count; ++off) {
    const size_t r = begin + off;
    const uint32_t pr = sel != nullptr ? sel[r] : static_cast<uint32_t>(r);
    if (pr == kNullRowIndex ||
        (null_bm != nullptr &&
         ((null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL)) {
      if (invert_anti) {
        out_probe[out_n++] = static_cast<uint32_t>(r);
      }
      continue;
    }
    const uint32_t pcode =
        code_bytes == 1U
            ? static_cast<uint32_t>(c8[pr])
            : (code_bytes == 2U ? static_cast<uint32_t>(c16[pr]) : c32[pr]);
    if (pcode >= p_dict_size) return SIZE_MAX;
    const uint32_t bcode = remap != nullptr ? remap[pcode] : pcode;
    const uint32_t head = bcode < heads_size ? heads[bcode] : kNilHead;
    const bool hit = (head != kNilHead);
    if (hit != invert_anti) {
      out_probe[out_n] = static_cast<uint32_t>(r);
      if (out_head != nullptr) out_head[out_n] = head;
      ++out_n;
    }
  }
  return out_n;
}

void GatherRowRefFixed8TierC0(
    uint8_t ref_bytes, const void* refs, const uint64_t* ref_null_bm,
    const uint32_t* active_rows, const uint64_t* target_data,
    const uint64_t* target_null_bm, uint64_t target_rows, size_t count,
    uint64_t* out_vals, uint64_t* out_nulls) noexcept {
  if (count == 0) return;
  const size_t words = (count + 63U) / 64U;
  if (out_nulls != nullptr) {
    std::fill_n(out_nulls, words, uint64_t{0});
  }
  const auto* r32 = static_cast<const uint32_t*>(refs);
  const auto* r64 = static_cast<const uint64_t*>(refs);
  for (size_t i = 0; i < count; ++i) {
    const uint32_t pr =
        active_rows != nullptr ? active_rows[i] : static_cast<uint32_t>(i);
    bool is_null = (pr == kNullRowIndex) ||
                   (ref_null_bm != nullptr &&
                    ((ref_null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL);
    uint64_t val = 0;
    if (!is_null) {
      const uint64_t ref =
          ref_bytes == 4U ? static_cast<uint64_t>(r32[pr]) : r64[pr];
      if (ref == uint64_t{kNullRowIndex} || ref >= target_rows) {
        is_null = true;
      } else if (target_null_bm != nullptr &&
                 ((target_null_bm[ref >> 6U] >> (ref & 63U)) & 1ULL) != 0ULL) {
        is_null = true;
      } else {
        val = target_data[ref];
      }
    }
    out_vals[i] = is_null ? uint64_t{0} : val;
    if (is_null && out_nulls != nullptr) {
      out_nulls[i >> 6U] |= (uint64_t{1} << (i & 63U));
    }
  }
}

namespace {

[[nodiscard]] bool ReadEncodedCell(const StageProgram::EncodedReadSpec& spec,
                                   const EncodedColRuntime& col, uint32_t pr,
                                   uint32_t* rle_cursor, uint64_t* val_out,
                                   bool* null_out) noexcept {
  using Kind = StageProgram::EncodedReadKind;
  if (pr == kNullRowIndex) {
    *val_out = 0;
    *null_out = true;
    return true;
  }
  switch (spec.kind) {
    case Kind::kConst:
      *null_out = spec.const_is_null;
      *val_out =
          spec.const_is_null ? uint64_t{0} : static_cast<uint64_t>(col.param0);
      return true;
    case Kind::kFlat: {
      if (col.null_bm != nullptr &&
          ((col.null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      if (col.data == nullptr) return false;
      *null_out = false;
      *val_out = static_cast<const uint64_t*>(col.data)[pr];
      return true;
    }
    case Kind::kDict: {
      if (col.null_bm != nullptr &&
          ((col.null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      if (col.data == nullptr || col.aux_ptr == nullptr) return false;
      uint32_t code = 0;
      if (spec.width_spec == 1U) {
        code = static_cast<const uint8_t*>(col.data)[pr];
      } else if (spec.width_spec == 2U) {
        code = static_cast<const uint16_t*>(col.data)[pr];
      } else if (spec.width_spec == 4U) {
        code = static_cast<const uint32_t*>(col.data)[pr];
      } else {
        return false;
      }
      if (code >= col.param1) return false;
      *null_out = false;
      *val_out = static_cast<const uint64_t*>(col.aux_ptr)[code];
      return true;
    }
    case Kind::kForBp: {
      if (col.null_bm != nullptr &&
          ((col.null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      const uint8_t bw = spec.width_spec;
      if (bw > 64U) return false;
      uint64_t delta = 0;
      if (bw > 0U) {
        if (col.data == nullptr) return false;
        const auto* bytes = static_cast<const uint8_t*>(col.data);
        const uint32_t idx = col.first_row + pr;
        if (spec.fastlanes) {
          if (idx >= fastlanes::kTileSize) return false;
          delta = fastlanes::UnpackOneFromTile1024(bytes, bw, idx);
        } else {
          const uint64_t bit_pos = static_cast<uint64_t>(idx) * bw;
          size_t bi = static_cast<size_t>(bit_pos >> 3U);
          uint32_t bo = static_cast<uint32_t>(bit_pos & 7U);
          uint32_t rem = bw;
          if (spec.msb_first) {
            while (rem > 0) {
              const uint32_t take = std::min<uint32_t>(rem, 8U - bo);
              const uint32_t sh = 8U - bo - take;
              const uint8_t m =
                  static_cast<uint8_t>((uint32_t{1} << take) - 1U);
              delta = (delta << take) | ((bytes[bi] >> sh) & m);
              rem -= take;
              ++bi;
              bo = 0;
            }
          } else {
            uint32_t dst_sh = 0;
            while (rem > 0) {
              const uint32_t take = std::min<uint32_t>(rem, 8U - bo);
              const uint8_t m =
                  static_cast<uint8_t>((uint32_t{1} << take) - 1U);
              delta |= static_cast<uint64_t>((bytes[bi] >> bo) & m) << dst_sh;
              dst_sh += take;
              rem -= take;
              ++bi;
              bo = 0;
            }
          }
        }
      }
      *null_out = false;
      *val_out = static_cast<uint64_t>(col.param0) + delta * col.param1;
      return true;
    }
    case Kind::kRle: {
      const uint32_t runs = static_cast<uint32_t>(col.param1);
      const auto* ends = static_cast<const uint32_t*>(col.aux_ptr);
      if (runs == 0 || ends == nullptr || col.data == nullptr) return false;
      uint32_t r = rle_cursor != nullptr ? *rle_cursor : 0U;
      if (r >= runs || (r > 0 && pr < ends[r - 1])) {
        r = static_cast<uint32_t>(std::upper_bound(ends, ends + runs, pr) -
                                  ends);
      } else {
        while (r < runs && pr >= ends[r]) ++r;
      }
      if (r >= runs) return false;
      if (rle_cursor != nullptr) *rle_cursor = r;
      if (col.null_bm != nullptr &&
          ((col.null_bm[r >> 6U] >> (r & 63U)) & 1ULL) != 0ULL) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      *null_out = false;
      *val_out = static_cast<const uint64_t*>(col.data)[r];
      return true;
    }
    case Kind::kRowRef: {
      if (col.null_bm != nullptr &&
          ((col.null_bm[pr >> 6U] >> (pr & 63U)) & 1ULL) != 0ULL) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      if (col.data == nullptr || col.aux_ptr == nullptr) return false;
      uint64_t ref = 0;
      if (spec.width_spec == 4U) {
        ref = static_cast<const uint32_t*>(col.data)[pr];
      } else if (spec.width_spec == 8U) {
        ref = static_cast<const uint64_t*>(col.data)[pr];
      } else {
        return false;
      }
      if (ref == uint64_t{kNullRowIndex} || ref >= col.param1) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      if (col.aux_null_bm != nullptr &&
          ((col.aux_null_bm[ref >> 6U] >> (ref & 63U)) & 1ULL) != 0ULL) {
        *val_out = 0;
        *null_out = true;
        return true;
      }
      *null_out = false;
      *val_out = static_cast<const uint64_t*>(col.aux_ptr)[ref];
      return true;
    }
  }
  return false;
}

}  // namespace

bool ExecuteEncodedStageTierC0(
    const LambScalar& program,
    std::span<const StageProgram::EncodedReadSpec> specs,
    std::span<const EncodedColRuntime> cols, const int64_t* literals,
    const uint32_t* sel, size_t count, bool is_filter, uint32_t* out_rows,
    uint64_t* out_vals, uint64_t* out_nulls, size_t* out_count) noexcept {
  if (out_count == nullptr || !program.Valid() || !program.outputs.empty() ||
      specs.size() != program.num_inputs || cols.size() != program.num_inputs ||
      program.code.size() > 128U || program.num_inputs > 32U ||
      program.num_frame_slots > 64U) {
    return false;
  }
  if (is_filter && count > 0 && out_rows == nullptr) return false;
  if (!is_filter && count > 0 && (out_vals == nullptr || out_nulls == nullptr))
    return false;
  if (!is_filter && count > 0) {
    std::fill_n(out_nulls, (count + 63U) / 64U, uint64_t{0});
  }
  if (count == 0) {
    *out_count = 0;
    return true;
  }
  // Pre-validate opcodes & literal types so unsupported ops fail closed.
  for (size_t i = 0; i < program.code.size(); ++i) {
    const auto& inst = program.code[i];
    using K = LambScalar::Kind;
    if (inst.kind == K::kMask) {
      if (inst.GetMaskOp() == LambScalar::MaskOp::kOnError) return false;
      continue;
    }
    if (inst.type != ValueType::kInt64 && inst.type != ValueType::kDate &&
        inst.type != ValueType::kTime && inst.type != ValueType::kDouble) {
      return false;
    }
    switch (inst.kind) {
      case K::kImm:
        if (inst.lhs >= program.imm_words.size()) return false;
        break;
      case K::kNull:
        break;
      case K::kFrameSlot:
        if (literals == nullptr || inst.lhs >= program.num_frame_slots) {
          return false;
        }
        break;
      case K::kInput:
        if (inst.lhs >= specs.size()) return false;
        break;
      case K::kUnary:
        if ((inst.unary == UnaryOperation::kBitwiseNot ||
             inst.unary == UnaryOperation::kNot) &&
            (inst.type == ValueType::kDouble ||
             program.code[inst.lhs].type == ValueType::kDouble)) {
          return false;
        }
        if (inst.type == ValueType::kDate &&
            inst.unary == UnaryOperation::kMinus) {
          return false;
        }
        break;
      case K::kBinary:
        if ((inst.op == BinaryOperation::kModulo ||
             inst.op == BinaryOperation::kXor) &&
            (inst.type == ValueType::kDouble ||
             program.code[inst.lhs].type == ValueType::kDouble ||
             program.code[inst.rhs].type == ValueType::kDouble)) {
          return false;
        }
        break;
      case K::kNullIf:
        if (inst.type != ValueType::kDouble &&
            program.code[inst.lhs].type == ValueType::kDouble) {
          return false;
        }
        break;
      case K::kCoalesce:
        if (inst.type != ValueType::kDouble &&
            (program.code[inst.lhs].type == ValueType::kDouble ||
             program.code[inst.rhs].type == ValueType::kDouble)) {
          return false;
        }
        break;
      case K::kCast:
        break;
      case K::kInRange:
        if (inst.rhs + 1U >= program.extra_operands.size()) return false;
        break;
      case K::kSelect:
        if (inst.rhs + 1U >= program.extra_operands.size()) return false;
        if (inst.type != ValueType::kDouble &&
            (program.code[program.SelectThen(i)].type == ValueType::kDouble ||
             program.code[program.SelectElse(i)].type == ValueType::kDouble)) {
          return false;
        }
        break;
      default:
        return false;
    }
  }

  std::array<uint32_t, 32> rle_cursors{};
  std::array<uint64_t, 128> vals{};
  std::array<uint8_t, 128> nulls{};
  const auto as_f64 = [](uint64_t b) noexcept {
    return std::bit_cast<double>(b);
  };
  const auto from_f64 = [](double d) noexcept {
    return std::bit_cast<uint64_t>(d);
  };
  const auto to_f64 = [&](uint64_t b, ValueType src_ty) noexcept {
    return src_ty == ValueType::kDouble
               ? as_f64(b)
               : static_cast<double>(static_cast<int64_t>(b));
  };
  const auto coerce_bits = [&](uint64_t b, ValueType src_ty,
                               ValueType dst_ty) noexcept {
    if (dst_ty == ValueType::kDouble && src_ty != ValueType::kDouble) {
      return from_f64(static_cast<double>(static_cast<int64_t>(b)));
    }
    return b;
  };
  size_t emitted = 0;
  for (size_t row = 0; row < count; ++row) {
    const uint32_t pr = sel != nullptr ? sel[row] : static_cast<uint32_t>(row);
    std::array<uint8_t, 128> mask_act;
    mask_act.fill(1U);
    for (size_t i = 0; i < program.code.size(); ++i) {
      const auto& inst = program.code[i];
      const uint32_t mid = program.MaskOf(i);
      const bool act =
          (mid == LambScalar::kRootMask) || (mask_act[mid - 1U] != 0U);
      const bool is_f64 = (inst.type == ValueType::kDouble);
      using K = LambScalar::Kind;
      if (inst.kind == K::kMask) {
        if (inst.GetMaskOp() == LambScalar::MaskOp::kOnError) return false;
        const bool ln = nulls[inst.lhs] != 0U;
        const uint64_t lv = vals[inst.lhs];
        bool cond = true;
        switch (inst.GetMaskOp()) {
          case LambScalar::MaskOp::kIsTrue:
            cond = !ln && lv != 0ULL;
            break;
          case LambScalar::MaskOp::kIsNotTrue:
            cond = ln || lv == 0ULL;
            break;
          case LambScalar::MaskOp::kIsNull:
            cond = ln;
            break;
          case LambScalar::MaskOp::kAndRight:
            cond = ln || lv != 0ULL;
            break;
          case LambScalar::MaskOp::kOrRight:
            cond = ln || lv == 0ULL;
            break;
          case LambScalar::MaskOp::kOnOk:
          case LambScalar::MaskOp::kOnError:
            cond = true;
            break;
        }
        mask_act[i] = (act && cond) ? 1U : 0U;
        continue;
      }
      if (!act) {
        vals[i] = 0ULL;
        nulls[i] = 1U;
        continue;
      }
      switch (inst.kind) {
        case K::kImm:
          vals[i] = static_cast<uint64_t>(program.imm_words[inst.lhs]);
          nulls[i] = 0U;
          break;
        case K::kNull:
          vals[i] = 0ULL;
          nulls[i] = 1U;
          break;
        case K::kFrameSlot:
          vals[i] = static_cast<uint64_t>(literals[inst.lhs]);
          nulls[i] = 0U;
          break;
        case K::kInput: {
          bool is_null = false;
          uint64_t v = 0;
          if (!ReadEncodedCell(specs[inst.lhs], cols[inst.lhs], pr,
                               &rle_cursors[inst.lhs], &v, &is_null)) {
            return false;
          }
          vals[i] = v;
          nulls[i] = is_null ? 1U : 0U;
          break;
        }
        case K::kUnary: {
          const bool ln = nulls[inst.lhs] != 0U;
          const uint64_t lv = vals[inst.lhs];
          switch (inst.unary) {
            case UnaryOperation::kIsNull:
              vals[i] = ln ? 1ULL : 0ULL;
              nulls[i] = 0U;
              break;
            case UnaryOperation::kIsNotNull:
              vals[i] = ln ? 0ULL : 1ULL;
              nulls[i] = 0U;
              break;
            case UnaryOperation::kIsTrue:
              vals[i] = (!ln && lv != 0ULL) ? 1ULL : 0ULL;
              nulls[i] = 0U;
              break;
            case UnaryOperation::kIsNotTrue:
              vals[i] = (ln || lv == 0ULL) ? 1ULL : 0ULL;
              nulls[i] = 0U;
              break;
            case UnaryOperation::kIsFalse:
              vals[i] = (!ln && lv == 0ULL) ? 1ULL : 0ULL;
              nulls[i] = 0U;
              break;
            case UnaryOperation::kIsNotFalse:
              vals[i] = (ln || lv != 0ULL) ? 1ULL : 0ULL;
              nulls[i] = 0U;
              break;
            case UnaryOperation::kNot:
              if (ln) {
                vals[i] = 0;
                nulls[i] = 1U;
              } else {
                vals[i] = lv == 0ULL ? 1ULL : 0ULL;
                nulls[i] = 0U;
              }
              break;
            case UnaryOperation::kMinus:
              if (ln) {
                vals[i] = 0;
                nulls[i] = 1U;
              } else if (is_f64) {
                vals[i] = from_f64(-to_f64(lv, program.code[inst.lhs].type));
                nulls[i] = 0U;
              } else {
                const auto x = static_cast<int64_t>(lv);
                if (x == std::numeric_limits<int64_t>::min()) return false;
                vals[i] = static_cast<uint64_t>(-x);
                nulls[i] = 0U;
              }
              break;
            case UnaryOperation::kBitwiseNot:
              if (is_f64) return false;
              if (ln) {
                vals[i] = 0;
                nulls[i] = 1U;
              } else {
                vals[i] = ~lv;
                nulls[i] = 0U;
              }
              break;
          }
          break;
        }
        case K::kCast: {
          if (nulls[inst.lhs]) {
            vals[i] = 0;
            nulls[i] = 1U;
            break;
          }
          const bool src_f64 =
              (program.code[inst.lhs].type == ValueType::kDouble);
          nulls[i] = 0U;
          if (!src_f64 && is_f64) {
            vals[i] = from_f64(
                static_cast<double>(static_cast<int64_t>(vals[inst.lhs])));
          } else if (src_f64 && !is_f64) {
            const double d = as_f64(vals[inst.lhs]);
            if (!std::isfinite(d)) return false;
            const double rd = std::round(d);
            if (rd < -9223372036854775808.0 || rd >= 9223372036854775808.0) {
              return false;
            }
            vals[i] = static_cast<uint64_t>(static_cast<int64_t>(rd));
          } else {
            vals[i] = vals[inst.lhs];
          }
          break;
        }
        case K::kInRange: {
          const uint32_t lo_id = program.InRangeLo(i);
          const uint32_t hi_id = program.InRangeHi(i);
          if (nulls[inst.lhs] || nulls[lo_id] || nulls[hi_id]) {
            vals[i] = 0;
            nulls[i] = 1U;
            break;
          }
          nulls[i] = 0U;
          const uint8_t flags = inst.InRangeFlags();
          const bool lo_inc = (flags & LambScalar::kInRangeLoInclusive) != 0U;
          const bool hi_inc = (flags & LambScalar::kInRangeHiInclusive) != 0U;
          const ValueType xt = program.code[inst.lhs].type;
          const ValueType lot = program.code[lo_id].type;
          const ValueType hit = program.code[hi_id].type;
          const bool op_f64 =
              (xt == ValueType::kDouble || lot == ValueType::kDouble ||
               hit == ValueType::kDouble);
          if (op_f64) {
            const double x = to_f64(vals[inst.lhs], xt);
            const double lo = to_f64(vals[lo_id], lot);
            const double hi = to_f64(vals[hi_id], hit);
            const bool lok = lo_inc ? (x >= lo) : (x > lo);
            const bool hok = hi_inc ? (x <= hi) : (x < hi);
            vals[i] = (lok && hok) ? 1ULL : 0ULL;
          } else {
            const auto x = static_cast<int64_t>(vals[inst.lhs]);
            const auto lo = static_cast<int64_t>(vals[lo_id]);
            const auto hi = static_cast<int64_t>(vals[hi_id]);
            const bool lok = lo_inc ? (x >= lo) : (x > lo);
            const bool hok = hi_inc ? (x <= hi) : (x < hi);
            vals[i] = (lok && hok) ? 1ULL : 0ULL;
          }
          break;
        }
        case K::kSelect: {
          const bool cond_true =
              (nulls[inst.lhs] == 0U && vals[inst.lhs] != 0ULL);
          const uint32_t pick =
              cond_true ? program.SelectThen(i) : program.SelectElse(i);
          nulls[i] = nulls[pick];
          vals[i] =
              nulls[pick] != 0U
                  ? 0ULL
                  : coerce_bits(vals[pick], program.code[pick].type, inst.type);
          break;
        }
        case K::kCoalesce: {
          const uint32_t pick = nulls[inst.lhs] == 0U ? inst.lhs : inst.rhs;
          nulls[i] = nulls[pick];
          vals[i] =
              nulls[pick] != 0U
                  ? 0ULL
                  : coerce_bits(vals[pick], program.code[pick].type, inst.type);
          break;
        }
        case K::kNullIf: {
          const ValueType lt = program.code[inst.lhs].type;
          const ValueType rt = program.code[inst.rhs].type;
          if (nulls[inst.lhs]) {
            vals[i] = 0;
            nulls[i] = 1U;
          } else if (nulls[inst.rhs]) {
            vals[i] = coerce_bits(vals[inst.lhs], lt, inst.type);
            nulls[i] = 0U;
          } else {
            const bool cmp_f64 = (is_f64 || lt == ValueType::kDouble ||
                                  rt == ValueType::kDouble);
            const bool eq =
                cmp_f64
                    ? (to_f64(vals[inst.lhs], lt) == to_f64(vals[inst.rhs], rt))
                    : (vals[inst.lhs] == vals[inst.rhs]);
            if (eq) {
              vals[i] = 0;
              nulls[i] = 1U;
            } else {
              vals[i] = coerce_bits(vals[inst.lhs], lt, inst.type);
              nulls[i] = 0U;
            }
          }
          break;
        }
        case K::kBinary: {
          using BO = BinaryOperation;
          const bool ln = nulls[inst.lhs] != 0U;
          const bool rn = nulls[inst.rhs] != 0U;
          if (inst.op == BO::kAnd) {
            const bool lt = !ln && vals[inst.lhs] != 0ULL;
            const bool lf = !ln && vals[inst.lhs] == 0ULL;
            const bool rt = !rn && vals[inst.rhs] != 0ULL;
            const bool rf = !rn && vals[inst.rhs] == 0ULL;
            if (lf || rf) {
              vals[i] = 0;
              nulls[i] = 0U;
            } else if (lt && rt) {
              vals[i] = 1;
              nulls[i] = 0U;
            } else {
              vals[i] = 0;
              nulls[i] = 1U;
            }
            break;
          }
          if (inst.op == BO::kOr) {
            const bool lt = !ln && vals[inst.lhs] != 0ULL;
            const bool lf = !ln && vals[inst.lhs] == 0ULL;
            const bool rt = !rn && vals[inst.rhs] != 0ULL;
            const bool rf = !rn && vals[inst.rhs] == 0ULL;
            if (lt || rt) {
              vals[i] = 1;
              nulls[i] = 0U;
            } else if (lf && rf) {
              vals[i] = 0;
              nulls[i] = 0U;
            } else {
              vals[i] = 0;
              nulls[i] = 1U;
            }
            break;
          }
          const ValueType lt = program.code[inst.lhs].type;
          const ValueType rt = program.code[inst.rhs].type;
          const bool op_f64 =
              (is_f64 || lt == ValueType::kDouble || rt == ValueType::kDouble);
          if (inst.op == BO::kIsDistinctFrom ||
              inst.op == BO::kIsNotDistinctFrom) {
            bool same = false;
            if (ln && rn) {
              same = true;
            } else if (!ln && !rn) {
              if (op_f64) {
                const double a = to_f64(vals[inst.lhs], lt);
                const double b = to_f64(vals[inst.rhs], rt);
                same = (std::isnan(a) && std::isnan(b)) || (a == b);
              } else {
                same = (vals[inst.lhs] == vals[inst.rhs]);
              }
            }
            vals[i] =
                (inst.op == BO::kIsDistinctFrom ? !same : same) ? 1ULL : 0ULL;
            nulls[i] = 0U;
            break;
          }
          if (ln || rn) {
            vals[i] = 0;
            nulls[i] = 1U;
            break;
          }
          nulls[i] = 0U;
          if (op_f64) {
            const double a = to_f64(vals[inst.lhs], lt);
            const double b = to_f64(vals[inst.rhs], rt);
            switch (inst.op) {
              case BO::kAdd: {
                const double r = a + b;
                if (std::isinf(r) && std::isfinite(a) && std::isfinite(b))
                  return false;
                vals[i] = from_f64(r);
                break;
              }
              case BO::kSubtract: {
                const double r = a - b;
                if (std::isinf(r) && std::isfinite(a) && std::isfinite(b))
                  return false;
                vals[i] = from_f64(r);
                break;
              }
              case BO::kMultiply: {
                const double r = a * b;
                if (std::isinf(r) && std::isfinite(a) && std::isfinite(b))
                  return false;
                vals[i] = from_f64(r);
                break;
              }
              case BO::kDivide: {
                if (b == 0.0) return false;
                const double r = a / b;
                if (std::isinf(r) && std::isfinite(a) && std::isfinite(b))
                  return false;
                vals[i] = from_f64(r);
                break;
              }
              case BO::kEquals:
                vals[i] = (a == b) ? 1ULL : 0ULL;
                break;
              case BO::kNotEquals:
                vals[i] = (a != b) ? 1ULL : 0ULL;
                break;
              case BO::kLessThan:
                vals[i] = (a < b) ? 1ULL : 0ULL;
                break;
              case BO::kLessThanEquals:
                vals[i] = (a <= b) ? 1ULL : 0ULL;
                break;
              case BO::kGreaterThan:
                vals[i] = (a > b) ? 1ULL : 0ULL;
                break;
              case BO::kGreaterThanEquals:
                vals[i] = (a >= b) ? 1ULL : 0ULL;
                break;
              default:
                return false;
            }
          } else {
            const auto a = static_cast<int64_t>(vals[inst.lhs]);
            const auto b = static_cast<int64_t>(vals[inst.rhs]);
            int64_t out = 0;
            switch (inst.op) {
              case BO::kAdd:
                if (__builtin_add_overflow(a, b, &out)) return false;
                if (inst.type == ValueType::kDate &&
                    (out < kDateMinDays || out > kDateMaxDays)) {
                  return false;
                }
                vals[i] = static_cast<uint64_t>(out);
                break;
              case BO::kSubtract:
                if (__builtin_sub_overflow(a, b, &out)) return false;
                if (inst.type == ValueType::kDate &&
                    (out < kDateMinDays || out > kDateMaxDays)) {
                  return false;
                }
                vals[i] = static_cast<uint64_t>(out);
                break;
              case BO::kMultiply:
                if (__builtin_mul_overflow(a, b, &out)) return false;
                if (inst.type == ValueType::kDate &&
                    (out < kDateMinDays || out > kDateMaxDays)) {
                  return false;
                }
                vals[i] = static_cast<uint64_t>(out);
                break;
              case BO::kDivide:
                if (b == 0 ||
                    (a == std::numeric_limits<int64_t>::min() && b == -1)) {
                  return false;
                }
                vals[i] = static_cast<uint64_t>(a / b);
                break;
              case BO::kModulo:
                if (b == 0) return false;
                vals[i] = static_cast<uint64_t>(
                    (a == std::numeric_limits<int64_t>::min() && b == -1)
                        ? int64_t{0}
                        : (a % b));
                break;
              case BO::kEquals:
                vals[i] = (a == b) ? 1ULL : 0ULL;
                break;
              case BO::kNotEquals:
                vals[i] = (a != b) ? 1ULL : 0ULL;
                break;
              case BO::kLessThan:
                vals[i] = (a < b) ? 1ULL : 0ULL;
                break;
              case BO::kLessThanEquals:
                vals[i] = (a <= b) ? 1ULL : 0ULL;
                break;
              case BO::kGreaterThan:
                vals[i] = (a > b) ? 1ULL : 0ULL;
                break;
              case BO::kGreaterThanEquals:
                vals[i] = (a >= b) ? 1ULL : 0ULL;
                break;
              case BO::kXor:
                vals[i] = ((a != 0) != (b != 0)) ? 1ULL : 0ULL;
                break;
              default:
                return false;
            }
          }
          break;
        }
        default:
          return false;
      }
    }
    const size_t root = program.code.size() - 1U;
    if (is_filter) {
      if (nulls[root] == 0U && vals[root] != 0ULL) {
        out_rows[emitted++] = static_cast<uint32_t>(row);
      }
    } else {
      out_vals[row] = nulls[root] ? uint64_t{0} : vals[root];
      if (nulls[root]) {
        out_nulls[row >> 6U] |= (uint64_t{1} << (row & 63U));
      }
      ++emitted;
    }
  }
  *out_count = emitted;
  return true;
}

void EvalWindowRankTierC0(WindowRankMode mode, const uint32_t* order,
                          const uint8_t* part_mask, const uint8_t* peer_mask,
                          size_t lo, size_t hi, bool first_preinit,
                          WindowRankState* state, int64_t* out_ints,
                          uint8_t* out_nulls) noexcept {
  if (lo >= hi || order == nullptr || state == nullptr || out_ints == nullptr ||
      out_nulls == nullptr) {
    return;
  }
  uint64_t base = state->base;
  uint64_t head = state->head;
  uint64_t dense = state->dense;
  const uint64_t whole_val = state->whole_val;
  auto emit_one = [&](size_t idx) noexcept {
    int64_t v = 0;
    switch (mode) {
      case WindowRankMode::kRowNumber:
        v = static_cast<int64_t>((static_cast<uint64_t>(idx) - base) + 1ULL);
        break;
      case WindowRankMode::kRank:
        v = static_cast<int64_t>((head - base) + 1ULL);
        break;
      case WindowRankMode::kDenseRank:
        v = static_cast<int64_t>(dense);
        break;
      case WindowRankMode::kWholeCountStar:
        v = static_cast<int64_t>(whole_val);
        break;
    }
    const uint32_t dst = order[idx];
    out_ints[dst] = v;
    out_nulls[dst] = 0U;
  };
  size_t i = lo;
  if (first_preinit) {
    emit_one(i);
    ++i;
  }
  for (; i < hi; ++i) {
    const bool is_part = part_mask != nullptr && part_mask[i] != 0U;
    const bool is_peer = peer_mask != nullptr && peer_mask[i] != 0U;
    base = is_part ? static_cast<uint64_t>(i) : base;
    head = (is_part || is_peer) ? static_cast<uint64_t>(i) : head;
    dense = is_part ? uint64_t{1} : (dense + (is_peer ? uint64_t{1} : 0ULL));
    emit_one(i);
  }
  state->base = base;
  state->head = head;
  state->dense = dense;
}

void EvalWindowNavTierC0(const uint8_t* const* row_ptrs, const uint32_t* order,
                         size_t col_off, size_t null_bit_idx, size_t base,
                         size_t part_end, size_t lo, size_t hi,
                         size_t nav_offset, bool is_lag, uint64_t default_bits,
                         bool default_null, uint64_t* out_bits,
                         uint8_t* out_nulls) noexcept {
  if (lo >= hi || row_ptrs == nullptr || order == nullptr ||
      out_bits == nullptr || out_nulls == nullptr) {
    return;
  }
  const size_t null_byte = null_bit_idx >> 3U;
  const uint8_t null_mask = static_cast<uint8_t>(1U << (null_bit_idx & 7U));
  const uint8_t def_null_u8 = default_null ? uint8_t{1} : uint8_t{0};
  const uint64_t def_val_u64 = default_null ? uint64_t{0} : default_bits;
  size_t def_lo = lo;
  size_t def_hi = lo;
  size_t in_lo = lo;
  size_t in_hi = lo;
  if (is_lag) {
    const size_t avail = hi - base;
    const size_t split =
        nav_offset >= avail ? hi : std::max(lo, base + nav_offset);
    def_lo = lo;
    def_hi = split;
    in_lo = split;
    in_hi = hi;
  } else {
    const size_t avail = part_end - lo;
    const size_t split =
        nav_offset >= avail ? lo : std::min(hi, part_end - nav_offset);
    in_lo = lo;
    in_hi = split;
    def_lo = split;
    def_hi = hi;
  }
  for (size_t i = def_lo; i < def_hi; ++i) {
    const uint32_t dst = order[i];
    out_bits[dst] = def_val_u64;
    out_nulls[dst] = def_null_u8;
  }
  for (size_t i = in_lo; i < in_hi; ++i) {
    const size_t src = is_lag ? (i - nav_offset) : (i + nav_offset);
    const uint32_t dst = order[i];
    const uint8_t* rp = row_ptrs[order[src]];
    const bool is_null = (rp[null_byte] & null_mask) != 0U;
    uint64_t bits = 0;
    std::memcpy(&bits, rp + col_off, sizeof(uint64_t));
    out_bits[dst] = is_null ? uint64_t{0} : bits;
    out_nulls[dst] = is_null ? uint8_t{1} : uint8_t{0};
  }
}

bool EvalWindowFixedRowsInvertibleTierC0(
    WindowFixedRowsKind kind, const uint8_t* const* row_ptrs,
    const uint32_t* order, size_t p_start, size_t m, size_t col_off,
    size_t null_bit_idx, int64_t start_delta, int64_t end_delta, size_t rel_lo,
    size_t rel_hi, WindowRingSlot* ring, size_t ring_mask,
    WindowFixedRowsState* state, uint64_t* out_bits,
    uint8_t* out_nulls) noexcept {
  if (rel_lo >= rel_hi || row_ptrs == nullptr || order == nullptr ||
      state == nullptr || out_bits == nullptr || out_nulls == nullptr) {
    return true;
  }
  const size_t null_byte = null_bit_idx >> 3U;
  const uint8_t null_mask = static_cast<uint8_t>(1U << (null_bit_idx & 7U));
  const bool need_val = kind != WindowFixedRowsKind::kCountCol;
  const bool use_ring = ring != nullptr;
  auto clamp_bound = [m](size_t rel, int64_t delta,
                         int64_t extra_hi) noexcept -> size_t {
    const platform::Int128 v =
        static_cast<platform::Int128>(rel) + delta + extra_hi;
    if (v <= 0) return 0U;
    if (v >= static_cast<platform::Int128>(m)) return m;
    return static_cast<size_t>(v);
  };
  uint64_t win_lo = state->win_lo;
  uint64_t win_hi = state->win_hi;
  int64_t cnt = state->cnt;
  platform::Int128 sum_i = static_cast<platform::Int128>(
      (static_cast<platform::UInt128>(static_cast<uint64_t>(state->sum_hi))
       << 64U) |
      state->sum_lo);
  constexpr platform::Int128 kI64Min =
      static_cast<platform::Int128>(std::numeric_limits<int64_t>::min());
  constexpr platform::Int128 kI64Max =
      static_cast<platform::Int128>(std::numeric_limits<int64_t>::max());
  constexpr platform::Int128 kAvgExactLim =
      static_cast<platform::Int128>(int64_t{1} << 53);

  for (size_t rel = rel_lo; rel < rel_hi; ++rel) {
    const uint64_t lo = clamp_bound(rel, start_delta, 0);
    const uint64_t hi = clamp_bound(rel, end_delta, 1);
    const uint32_t dst = order[p_start + rel];
    if (lo >= hi) {
      if (kind == WindowFixedRowsKind::kCountCol) {
        out_bits[dst] = 0ULL;
        out_nulls[dst] = 0U;
      } else {
        out_bits[dst] = 0ULL;
        out_nulls[dst] = 1U;
      }
      continue;
    }
    if (win_hi < lo) {
      win_lo = win_hi = lo;
      cnt = 0;
      sum_i = 0;
    }
    while (win_lo < lo) {
      uint64_t nn = 0;
      int64_t v = 0;
      if (use_ring) {
        const size_t slot = static_cast<size_t>(win_lo) & ring_mask;
        v = ring[slot].val;
        nn = ring[slot].nn;
      } else {
        const uint8_t* rp = row_ptrs[order[p_start + win_lo]];
        nn = (rp[null_byte] & null_mask) == 0U ? uint64_t{1} : uint64_t{0};
        if (nn != 0U && need_val) {
          std::memcpy(&v, rp + col_off, sizeof(int64_t));
        }
      }
      cnt -= static_cast<int64_t>(nn);
      if (nn != 0U) sum_i -= v;
      ++win_lo;
    }
    while (win_hi < hi) {
      const uint8_t* rp = row_ptrs[order[p_start + win_hi]];
      const uint64_t nn =
          (rp[null_byte] & null_mask) == 0U ? uint64_t{1} : uint64_t{0};
      int64_t v = 0;
      if (nn != 0U && need_val) {
        std::memcpy(&v, rp + col_off, sizeof(int64_t));
      }
      if (use_ring) {
        const size_t slot = static_cast<size_t>(win_hi) & ring_mask;
        ring[slot].val = v;
        ring[slot].nn = nn;
      }
      cnt += static_cast<int64_t>(nn);
      if (nn != 0U) sum_i += v;
      ++win_hi;
    }
    if (kind == WindowFixedRowsKind::kCountCol) {
      out_bits[dst] = static_cast<uint64_t>(cnt);
      out_nulls[dst] = 0U;
    } else if (cnt == 0) {
      out_bits[dst] = 0ULL;
      out_nulls[dst] = 1U;
    } else if (kind == WindowFixedRowsKind::kSumInt) {
      if (sum_i < kI64Min || sum_i > kI64Max) {
        return false;
      }
      out_bits[dst] = static_cast<uint64_t>(static_cast<int64_t>(sum_i));
      out_nulls[dst] = 0U;
    } else {
      if (sum_i < -kAvgExactLim || sum_i > kAvgExactLim) {
        return false;
      }
      const double avg = static_cast<double>(static_cast<int64_t>(sum_i)) /
                         static_cast<double>(cnt);
      out_bits[dst] = std::bit_cast<uint64_t>(avg);
      out_nulls[dst] = 0U;
    }
  }
  state->win_lo = win_lo;
  state->win_hi = win_hi;
  state->cnt = cnt;
  const platform::UInt128 su = static_cast<platform::UInt128>(sum_i);
  state->sum_lo = static_cast<uint64_t>(su);
  state->sum_hi = static_cast<int64_t>(su >> 64U);
  return true;
}

size_t ScatterRowIndicesTierC0(const SwcScatterDesc& desc) noexcept {
  if (desc.fanout_bits < SwcScatterDesc::kMinFanoutBits ||
      desc.fanout_bits > SwcScatterDesc::kMaxFanoutBits ||
      desc.bit_offset > 64U - desc.fanout_bits || desc.counts == nullptr ||
      desc.cursors == nullptr || desc.swc_lines == nullptr ||
      desc.swc_counts == nullptr) {
    return 0;
  }
  const uint32_t fanout = 1U << desc.fanout_bits;
  const uint32_t bucket_mask = fanout - 1U;
  std::fill_n(desc.counts, fanout + 1U, uint32_t{0});
  std::fill_n(desc.cursors, fanout, uint32_t{0});
  std::fill_n(desc.swc_counts, fanout, uint32_t{0});
  if (desc.count == 0U) {
    if (desc.out_rejected != nullptr) *desc.out_rejected = 0U;
    return 0;
  }
  if (desc.hashes == nullptr || desc.scattered_out == nullptr) {
    return 0;
  }

  const bool has_bloom = desc.bloom_words != nullptr;
  const bool has_phys = desc.phys_rows != nullptr;
  auto bloom_ok = [&desc](uint64_t h) noexcept {
    const uint64_t m = BlockedBloomRuntimeFilter::WordMask(h);
    return (desc.bloom_words[(h >> 32U) & desc.bloom_mask] & m) == m;
  };

  for (uint32_t i = 0; i < desc.count; ++i) {
    const uint64_t h = desc.hashes[i];
    if (has_bloom && !bloom_ok(h)) continue;
    const uint32_t b =
        static_cast<uint32_t>(h >> desc.bit_offset) & bucket_mask;
    ++desc.counts[b + 1U];
  }
  uint32_t running = 0U;
  for (uint32_t b = 0; b < fanout; ++b) {
    desc.cursors[b] = running;
    running += desc.counts[b + 1U];
    desc.counts[b + 1U] = running;
  }
  if (desc.out_rejected != nullptr) {
    *desc.out_rejected = desc.count - running;
  }
  if (running == 0U) {
    return 0;
  }

  constexpr uint32_t kSlots = SwcScatterDesc::kLineSlots;
  for (uint32_t i = 0; i < desc.count; ++i) {
    const uint64_t h = desc.hashes[i];
    if (has_bloom && !bloom_ok(h)) continue;
    const uint32_t b =
        static_cast<uint32_t>(h >> desc.bit_offset) & bucket_mask;
    const uint32_t row = has_phys ? desc.phys_rows[i] : i;
    uint32_t* line = desc.swc_lines + (static_cast<size_t>(b) * kSlots);
    uint32_t sc = desc.swc_counts[b];
    line[sc++] = row;
    if (sc == kSlots) {
      std::memcpy(desc.scattered_out + desc.cursors[b], line,
                  kSlots * sizeof(uint32_t));
      desc.cursors[b] += kSlots;
      sc = 0U;
    }
    desc.swc_counts[b] = sc;
  }
  for (uint32_t b = 0; b < fanout; ++b) {
    const uint32_t sc = desc.swc_counts[b];
    if (sc == 0U) continue;
    const uint32_t* line = desc.swc_lines + (static_cast<size_t>(b) * kSlots);
    std::memcpy(desc.scattered_out + desc.cursors[b], line,
                static_cast<size_t>(sc) * sizeof(uint32_t));
    desc.cursors[b] += sc;
    desc.swc_counts[b] = 0U;
  }
  return static_cast<size_t>(running);
}

}  // namespace tinylamb
