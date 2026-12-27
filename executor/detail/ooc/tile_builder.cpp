/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "executor/detail/ooc/tile_builder.hpp"

#include <algorithm>
#include <cstring>
#include <string>
#include <string_view>

#include "executor/detail/ooc/alloc_safe.hpp"

namespace tinylamb {
namespace {

constexpr uint32_t kInitialGrowRows = 64;

[[nodiscard]] bool RequiresBoxedValue(const Value& v) noexcept {
  return v.IsJson() || v.IsVector() || v.type == ValueType::kArray ||
         v.type == ValueType::kStruct ||
         (v.type == ValueType::kInt64 && v.Collation() == 4);
}

[[nodiscard]] bool IsGatherableColumn(const TileColumnView& col) noexcept {
  return col.encoding != TileEncoding::kRowRef &&
         col.phys_type.kind != PhysTypeKind::kRowRef &&
         col.phys_type.kind != PhysTypeKind::kToken &&
         col.phys_type.kind != PhysTypeKind::kDictCode;
}

[[nodiscard]] Status ValidateGatherSource(
    const TileView& src, std::span<const uint32_t> logical_rows,
    std::optional<std::span<const size_t>> slots) noexcept {
  const uint32_t src_size = src.Size();
  for (const uint32_t lr : logical_rows) {
    if (lr != kNullRowIndex && lr >= src_size) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TileBuilder gather row index out of range");
    }
  }
  const size_t ncols = slots.has_value() ? slots->size() : src.ColumnCount();
  for (size_t i = 0; i < ncols; ++i) {
    const size_t slot = slots.has_value() ? (*slots)[i] : i;
    if (slot >= src.ColumnCount()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TileBuilder gather column slot out of range");
    }
    if (!IsGatherableColumn(src.Col(slot))) {
      return StatusError(StatusCode::kInvalidArgument,
                         "TileBuilder cannot gather unresolved kRowRef column");
    }
  }
  return Status::kSuccess;
}

[[nodiscard]] PhysType InferPhysTypeForValue(const Value& v) noexcept {
  if (v.IsNull()) {
    return PhysType{.kind = PhysTypeKind::kNull};
  }
  if (RequiresBoxedValue(v)) {
    return PhysType{.kind = PhysTypeKind::kBoxedValue,
                    .is_unsigned = v.IsUnsigned()};
  }
  if (v.type == ValueType::kNumeric) {
    const Numeric128 n = v.value.numeric_value;
    if (n.Scale() <= Numeric128::kMaxNumericScale) {
      if (FitsDecimal64(n)) {
        return PhysType{.kind = PhysTypeKind::kDec64, .scale = n.Scale()};
      }
      if (IsValidDecimal128Bits(Decimal128Bits::FromNumeric(n))) {
        return PhysType{.kind = PhysTypeKind::kDec128, .scale = n.Scale()};
      }
    }
    return PhysType{.kind = PhysTypeKind::kBoxedValue};
  }
  return PhysType::FromLogical(v.type, v.IsUnsigned());
}

[[nodiscard]] Value MaterializeFlatElement(ValueType logical_type, PhysType pt,
                                           Collation collation, bool is_json,
                                           const void* data, uint32_t idx) {
  switch (pt.kind) {
    case PhysTypeKind::kNull:
      return {};
    case PhysTypeKind::kI1:
    case PhysTypeKind::kI8:
    case PhysTypeKind::kI16:
    case PhysTypeKind::kI32:
    case PhysTypeKind::kI64: {
      const int64_t v = tile_detail::ReadIntElement(data, idx, pt);
      if (logical_type == ValueType::kDate) return Value::DateFromDays(v);
      if (logical_type == ValueType::kTime) return Value::TimeFromNanos(v);
      return pt.is_unsigned ? Value(v).WithUnsigned() : Value(v);
    }
    case PhysTypeKind::kDec64:
      return Value::Numeric(
          Decimal64ToNumeric(static_cast<const int64_t*>(data)[idx], pt.scale));
    case PhysTypeKind::kDec128:
      return Value::Numeric(
          static_cast<const Decimal128Bits*>(data)[idx].ToNumeric(pt.scale));
    case PhysTypeKind::kF64:
      return Value(static_cast<const double*>(data)[idx]);
    case PhysTypeKind::kTs128: {
      const TimestampValue ts = static_cast<const TimestampValue*>(data)[idx];
      return logical_type == ValueType::kDatetime ? Value::Datetime(ts)
                                                  : Value::Timestamp(ts);
    }
    case PhysTypeKind::kInterval24:
      return Value::Interval(static_cast<const IntervalValue*>(data)[idx]);
    case PhysTypeKind::kSlice16: {
      const std::string_view sv =
          static_cast<const StringSlice*>(data)[idx].View();
      if (logical_type == ValueType::kBytes) {
        return Value::Bytes(sv);
      }
      Value v(std::string(sv.data(), sv.size()));
      if (is_json) {
        v.SetJson();
      } else if (collation != Collation::kNone) {
        v.SetCollation(static_cast<uint8_t>(collation));
      }
      return v;
    }
    case PhysTypeKind::kBoxedValue:
      return static_cast<const Value*>(data)[idx];
    default:
      return {};
  }
}

[[nodiscard]] inline uint32_t ResolveLogicalRow(const uint32_t* src_sel,
                                                uint32_t lr) noexcept {
  if (lr == kNullRowIndex) return kNullRowIndex;
  return src_sel != nullptr ? src_sel[lr] : lr;
}

[[nodiscard]] PhysType NormalizeProtoPhysType(
    const TileColumnView& col) noexcept {
  if (col.is_heterogeneous || col.has_mixed_collation || col.is_json ||
      col.phys_type.kind == PhysTypeKind::kBoxedValue) {
    return PhysType{.kind = PhysTypeKind::kBoxedValue,
                    .is_unsigned = col.phys_type.is_unsigned};
  }
  if (col.logical_type == ValueType::kNull) {
    return PhysType{.kind = PhysTypeKind::kNull};
  }
  if (col.phys_type.kind == PhysTypeKind::kNull) {
    return PhysType::FromLogical(col.logical_type, col.phys_type.is_unsigned);
  }
  if (tile_detail::IsIntLikePhysKind(col.phys_type.kind)) {
    return PhysType{
        .kind = PhysTypeKind::kI64,
        .is_unsigned =
            col.logical_type == ValueType::kInt64 && col.phys_type.is_unsigned,
    };
  }
  if (col.phys_type.kind == PhysTypeKind::kRowRef ||
      col.phys_type.kind == PhysTypeKind::kToken ||
      col.phys_type.kind == PhysTypeKind::kDictCode ||
      col.phys_type.kind == PhysTypeKind::kI128) {
    return PhysType::FromLogical(col.logical_type, col.phys_type.is_unsigned);
  }
  return col.phys_type;
}

}  // namespace

void TileBuilder::InitCommon(TileArena& arena, uint32_t max_rows,
                             bool keep_positions, bool exact_capacity,
                             AliasSetId alias_set) noexcept {
  arena_ = &arena;
  start_mark_ = arena.Mark();
  cols_.clear();
  pins_.clear();
  positions_ = nullptr;
  rows_ = 0;
  alloc_cap_ = 0;
  max_rows_ = std::min(max_rows, kMaxRows);
  alias_set_ = alias_set;
  keep_positions_ = keep_positions;
  exact_capacity_ = exact_capacity;
  active_ = true;
}

void TileBuilder::Reset(TileArena& arena, const Schema& schema,
                        uint32_t max_rows, bool keep_positions,
                        bool exact_capacity, AliasSetId alias_set) {
  InitCommon(arena, max_rows, keep_positions, exact_capacity, alias_set);
  const size_t ncols = schema.ColumnCount();
  cols_.resize(ncols);
  for (size_t i = 0; i < ncols; ++i) {
    const Column& sc = schema.GetColumn(i);
    ColState& cs = cols_[i];
    cs.logical_type = sc.Type();
    const bool is_u = sc.Type() == ValueType::kInt64 && sc.IsUnsigned();
    cs.is_bool = sc.IsBool();
    cs.collation = sc.Type() == ValueType::kVarChar
                       ? static_cast<Collation>(sc.GetCollation())
                       : Collation::kNone;
    cs.precision = sc.NumericPrecision();
    if (sc.IsVector()) {
      cs.phys_type = PhysType{.kind = PhysTypeKind::kBoxedValue};
      cs.is_heterogeneous = true;
    } else {
      uint8_t scale = kUnspecifiedDecimalScale;
      const DecimalLayout dl = DeclaredDecimalLayout(sc, &scale);
      cs.phys_type = PhysType::FromLogical(sc.Type(), is_u, dl, scale);
    }
  }
}

void TileBuilder::ResetUntyped(TileArena& arena, size_t col_count,
                               uint32_t max_rows, bool keep_positions,
                               bool exact_capacity, AliasSetId alias_set) {
  InitCommon(arena, max_rows, keep_positions, exact_capacity, alias_set);
  cols_.resize(col_count);
}

void TileBuilder::ResetFromColumns(TileArena& arena,
                                   std::span<const TileColumnView> proto,
                                   uint32_t max_rows, bool keep_positions,
                                   bool exact_capacity, AliasSetId alias_set) {
  InitCommon(arena, max_rows, keep_positions, exact_capacity, alias_set);
  cols_.resize(proto.size());
  for (size_t i = 0; i < proto.size(); ++i) {
    const TileColumnView& pc = proto[i];
    ColState& cs = cols_[i];
    cs.logical_type = pc.logical_type;
    cs.phys_type = NormalizeProtoPhysType(pc);
    cs.collation = pc.logical_type == ValueType::kVarChar ? pc.collation
                                                          : Collation::kNone;
    cs.precision = pc.precision;
    cs.is_bool = pc.is_bool;
    cs.is_json = pc.is_json;
    cs.is_heterogeneous = pc.is_heterogeneous || pc.is_json;
    cs.has_mixed_collation = pc.has_mixed_collation;
  }
}

Status TileBuilder::CheckCanAppend(size_t add_rows) const noexcept {
  if (!active_ || arena_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder is not active");
  }
  if (add_rows > static_cast<size_t>(max_rows_ - rows_)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder capacity exceeded");
  }
  return Status::kSuccess;
}

TileColumnWriter::Options TileBuilder::WriterOptions(
    const ColState& col) const noexcept {
  return TileColumnWriter::Options{
      .collation = col.collation,
      .precision = col.precision,
      .is_bool = col.is_bool,
      .is_json = col.is_json,
      .is_heterogeneous = col.is_heterogeneous,
      .has_mixed_collation = col.has_mixed_collation,
      .zero_null_bitmap = true,
      .alias_set = alias_set_,
  };
}

Status TileBuilder::EnsureCapacity(uint32_t need) {
  if (need <= alloc_cap_) {
    return Status::kSuccess;
  }
  if (need > max_rows_) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder capacity exceeded");
  }
  uint32_t new_cap = 0;
  if (exact_capacity_) {
    new_cap = max_rows_;
  } else if (alloc_cap_ == 0) {
    new_cap = std::min(max_rows_, std::max(need, kInitialGrowRows));
  } else {
    const uint64_t grown =
        std::max<uint64_t>(static_cast<uint64_t>(alloc_cap_) * 4ULL, need);
    new_cap = static_cast<uint32_t>(std::min<uint64_t>(grown, max_rows_));
  }

  for (ColState& col : cols_) {
    if (!col.writer.Active()) {
      continue;
    }
    ASSIGN_OR_RETURN(TileColumnWriter, next,
                     TileColumnWriter::BeginFlat(
                         *arena_, col.logical_type, col.phys_type, new_cap,
                         /*may_have_nulls=*/true, WriterOptions(col)));
    if (rows_ > 0) {
      if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
        Value* src = col.writer.DataAs<Value>();
        Value* dst = next.DataAs<Value>();
        for (uint32_t r = 0; r < rows_; ++r) {
          dst[r] = std::move(src[r]);
        }
      } else if (col.phys_type.kind != PhysTypeKind::kNull) {
        const size_t nbytes =
            static_cast<size_t>(rows_) * col.phys_type.ElementBytes();
        std::memcpy(next.Data(), col.writer.Data(), nbytes);
      }
      if (col.writer.NullBitmap() != nullptr && next.NullBitmap() != nullptr) {
        std::memcpy(next.NullBitmap(), col.writer.NullBitmap(),
                    TileNullWords(rows_) * sizeof(uint64_t));
      }
    }
    // Do not call Abort() on the superseded writer: sibling columns may have
    // allocated after it in `arena_`.
    col.writer = std::move(next);
  }

  if (positions_ != nullptr) {
    ASSIGN_OR_RETURN(RowPosition*, next_pos,
                     arena_->AllocTypedPadded<RowPosition>(new_cap, false));
    if (rows_ > 0) {
      std::memcpy(next_pos, positions_,
                  static_cast<size_t>(rows_) * sizeof(RowPosition));
    }
    positions_ = next_pos;
  }

  alloc_cap_ = new_cap;
  return Status::kSuccess;
}

Status TileBuilder::EnsurePositions(uint32_t existing_rows) {
  if (positions_ != nullptr) {
    return Status::kSuccess;
  }
  if (alloc_cap_ == 0) {
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(RowPosition*, pos,
                   arena_->AllocTypedPadded<RowPosition>(alloc_cap_, false));
  for (uint32_t r = 0; r < existing_rows; ++r) {
    pos[r] = RowPosition{};
  }
  positions_ = pos;
  return Status::kSuccess;
}

Status TileBuilder::EnsureWriter(ColState& col, uint32_t existing_rows) {
  if (col.writer.Active()) {
    return Status::kSuccess;
  }
  assert(alloc_cap_ > 0 && col.phys_type.kind != PhysTypeKind::kNull);
  ASSIGN_OR_RETURN(TileColumnWriter, w,
                   TileColumnWriter::BeginFlat(
                       *arena_, col.logical_type, col.phys_type, alloc_cap_,
                       /*may_have_nulls=*/true, WriterOptions(col)));
  if (existing_rows > 0) {
    // Every row prior to lazy writer creation was SQL NULL.
    assert(col.null_count == existing_rows);
    tile_detail::SetNullBitRange(w.NullBitmap(), 0, existing_rows);
  }
  col.writer = std::move(w);
  return Status::kSuccess;
}

Status TileBuilder::WidenDec64ToDec128(ColState& col, uint32_t existing_rows) {
  assert(col.phys_type.kind == PhysTypeKind::kDec64);
  const PhysType next_pt{.kind = PhysTypeKind::kDec128,
                         .scale = col.phys_type.scale};
  if (!col.writer.Active()) {
    col.phys_type = next_pt;
    return Status::kSuccess;
  }
  ASSIGN_OR_RETURN(TileColumnWriter, next,
                   TileColumnWriter::BeginFlat(
                       *arena_, col.logical_type, next_pt, alloc_cap_,
                       /*may_have_nulls=*/true, WriterOptions(col)));
  const int64_t* src = col.writer.DataAs<int64_t>();
  const uint64_t* src_bm = col.writer.NullBitmap();
  Decimal128Bits* dst = next.DataAs<Decimal128Bits>();
  for (uint32_t r = 0; r < existing_rows; ++r) {
    dst[r] = tile_detail::TestNullBit(src_bm, r)
                 ? Decimal128Bits{}
                 : Decimal128Bits::FromInt64(src[r]);
  }
  if (existing_rows > 0 && src_bm != nullptr) {
    std::memcpy(next.NullBitmap(), src_bm,
                TileNullWords(existing_rows) * sizeof(uint64_t));
  }
  col.phys_type = next_pt;
  col.writer = std::move(next);
  return Status::kSuccess;
}

Status TileBuilder::PromoteToBoxed(ColState& col, uint32_t existing_rows,
                                   bool mark_heterogeneous,
                                   bool mark_mixed_collation, bool mark_json) {
  const Collation prev_collation = col.collation;
  const bool prev_json = col.is_json;
  const PhysType prev_pt = col.phys_type;
  const bool was_boxed = prev_pt.kind == PhysTypeKind::kBoxedValue;

  if (mark_heterogeneous) col.is_heterogeneous = true;
  if (mark_mixed_collation) {
    col.has_mixed_collation = true;
    col.collation = Collation::kNone;
  }
  if (!col.has_non_null) {
    col.is_json = mark_json;
  } else if (!mark_json) {
    col.is_json = false;
  }

  if (was_boxed) {
    return Status::kSuccess;
  }

  const PhysType next_pt{.kind = PhysTypeKind::kBoxedValue,
                         .is_unsigned = prev_pt.is_unsigned};
  if (!col.writer.Active()) {
    col.phys_type = next_pt;
    return Status::kSuccess;
  }

  ASSIGN_OR_RETURN(TileColumnWriter, next,
                   TileColumnWriter::BeginFlat(
                       *arena_, col.logical_type, next_pt, alloc_cap_,
                       /*may_have_nulls=*/true, WriterOptions(col)));
  const void* src = col.writer.Data();
  const uint64_t* src_bm = col.writer.NullBitmap();
  Value* dst = next.DataAs<Value>();
  for (uint32_t r = 0; r < existing_rows; ++r) {
    if (!tile_detail::TestNullBit(src_bm, r)) {
      dst[r] = MaterializeFlatElement(col.logical_type, prev_pt, prev_collation,
                                      prev_json, src, r);
    }
  }
  if (existing_rows > 0 && src_bm != nullptr) {
    std::memcpy(next.NullBitmap(), src_bm,
                TileNullWords(existing_rows) * sizeof(uint64_t));
  }
  col.phys_type = next_pt;
  col.writer = std::move(next);
  return Status::kSuccess;
}

Status TileBuilder::AppendNull(ColState& col, uint32_t row_idx) noexcept {
  if (col.writer.Active()) {
    tile_detail::SetNullBit(col.writer.NullBitmap(), row_idx);
  }
  ++col.null_count;
  return Status::kSuccess;
}

Status TileBuilder::AppendValue(ColState& col, uint32_t row_idx,
                                const Value& value) {
  if (value.IsNull()) {
    return AppendNull(col, row_idx);
  }

  if (col.phys_type.kind == PhysTypeKind::kNull) {
    col.logical_type = value.type;
    col.phys_type = InferPhysTypeForValue(value);
    if (value.IsJson()) {
      col.is_json = true;
      col.is_heterogeneous = true;
    } else if (value.IsVector() ||
               (value.type == ValueType::kInt64 && value.Collation() == 4)) {
      col.is_heterogeneous = true;
    } else if (value.type == ValueType::kVarChar) {
      col.collation = CollationOf(value);
      col.observed_collation = true;
    }
  } else if (col.phys_type.kind == PhysTypeKind::kBoxedValue) {
    if (value.type != col.logical_type || value.IsVector() ||
        (value.type == ValueType::kInt64 &&
         (value.Collation() == 4 ||
          value.IsUnsigned() != col.phys_type.is_unsigned))) {
      col.is_heterogeneous = true;
      col.is_json = false;
    } else if (value.IsJson()) {
      col.is_heterogeneous = true;
      if (!col.has_non_null) col.is_json = true;
    } else {
      if (col.is_json) {
        col.is_json = false;
        col.is_heterogeneous = true;
      }
      if (value.type == ValueType::kVarChar && !col.has_mixed_collation) {
        const Collation vc = CollationOf(value);
        if (!col.observed_collation) {
          col.collation = vc;
          col.observed_collation = true;
        } else if (vc != col.collation) {
          col.has_mixed_collation = true;
          col.is_heterogeneous = true;
          col.collation = Collation::kNone;
        }
      }
    }
  } else {
    const bool needs_box = RequiresBoxedValue(value);
    const bool type_mismatch = value.type != col.logical_type;
    if (needs_box || type_mismatch) {
      const bool mark_json = !type_mismatch && value.IsJson();
      const bool mark_hetero =
          type_mismatch || value.IsJson() || value.IsVector() ||
          (value.type == ValueType::kInt64 && value.Collation() == 4);
      RETURN_IF_FAIL(PromoteToBoxed(col, row_idx, mark_hetero,
                                    /*mark_mixed_collation=*/false, mark_json));
    } else if (value.type == ValueType::kInt64 &&
               value.IsUnsigned() != col.phys_type.is_unsigned) {
      if (!col.has_non_null) {
        col.phys_type.is_unsigned = value.IsUnsigned();
        if (value.IsUnsigned()) col.is_bool = false;
      } else {
        RETURN_IF_FAIL(PromoteToBoxed(col, row_idx, /*mark_heterogeneous=*/true,
                                      /*mark_mixed_collation=*/false,
                                      /*mark_json=*/false));
      }
    } else if (value.type == ValueType::kVarChar) {
      const Collation vc = CollationOf(value);
      if (!col.observed_collation) {
        col.collation = vc;
        col.observed_collation = true;
      } else if (vc != col.collation) {
        RETURN_IF_FAIL(PromoteToBoxed(col, row_idx, /*mark_heterogeneous=*/true,
                                      /*mark_mixed_collation=*/true,
                                      /*mark_json=*/false));
      }
    } else if (value.type == ValueType::kNumeric) {
      const Numeric128 n = value.value.numeric_value;
      const Decimal128Bits b128 = Decimal128Bits::FromNumeric(n);
      if (col.phys_type.kind == PhysTypeKind::kDec64) {
        if (n.Scale() != col.phys_type.scale) {
          RETURN_IF_FAIL(PromoteToBoxed(col, row_idx, false, false, false));
        } else if (!FitsDecimal64(n)) {
          if (IsValidDecimal128Bits(b128)) {
            RETURN_IF_FAIL(WidenDec64ToDec128(col, row_idx));
          } else {
            RETURN_IF_FAIL(PromoteToBoxed(col, row_idx, false, false, false));
          }
        }
      } else if (col.phys_type.kind == PhysTypeKind::kDec128) {
        if (n.Scale() != col.phys_type.scale || !IsValidDecimal128Bits(b128)) {
          RETURN_IF_FAIL(PromoteToBoxed(col, row_idx, false, false, false));
        }
      }
    }
  }

  RETURN_IF_FAIL(EnsureWriter(col, row_idx));
  col.has_non_null = true;

  switch (col.phys_type.kind) {
    case PhysTypeKind::kBoxedValue:
      col.writer.DataAs<Value>()[row_idx] = value;
      return Status::kSuccess;
    case PhysTypeKind::kI64:
      col.writer.DataAs<int64_t>()[row_idx] = value.value.int_value;
      return Status::kSuccess;
    case PhysTypeKind::kF64:
      col.writer.DataAs<double>()[row_idx] = value.value.double_value;
      return Status::kSuccess;
    case PhysTypeKind::kTs128: {
      TimestampValue ts = value.value.timestamp_value;
      ts.reserved = 0;
      col.writer.DataAs<TimestampValue>()[row_idx] = ts;
      return Status::kSuccess;
    }
    case PhysTypeKind::kInterval24:
      col.writer.DataAs<IntervalValue>()[row_idx] = value.AsInterval();
      return Status::kSuccess;
    case PhysTypeKind::kDec64: {
      int64_t v64 = 0;
      const bool ok = FitsDecimal64(value.value.numeric_value, &v64);
      assert(ok);
      (void)ok;
      col.writer.DataAs<int64_t>()[row_idx] = v64;
      return Status::kSuccess;
    }
    case PhysTypeKind::kDec128:
      col.writer.DataAs<Decimal128Bits>()[row_idx] =
          Decimal128Bits::FromNumeric(value.value.numeric_value);
      return Status::kSuccess;
    case PhysTypeKind::kSlice16: {
      const std::string_view sv = value.RawBytesView();
      if (sv.size() <= StringSlice::kInlineLimit) {
        col.writer.DataAs<StringSlice>()[row_idx] = StringSlice::MakeInline(sv);
      } else {
        ASSIGN_OR_RETURN(StringSlice, sl, arena_->StoreSlice(sv));
        col.writer.DataAs<StringSlice>()[row_idx] = sl;
      }
      return Status::kSuccess;
    }
    default:
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported TileBuilder physical type");
  }
}

Status TileBuilder::RecordPosition(uint32_t row_idx, const RowPosition& pos) {
  if (keep_positions_ || positions_ != nullptr || pos.IsValid()) {
    RETURN_IF_FAIL(EnsurePositions(row_idx));
    positions_[row_idx] = pos;
  }
  return Status::kSuccess;
}

Status TileBuilder::FailAndAbort(Status st) noexcept {
  Abort();
  return st;
}

Status TileBuilder::AppendRow(const Row& row, RowPosition pos) {
  RETURN_IF_FAIL(CheckCanAppend(1));
  if (row.Count() != cols_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder::AppendRow column count mismatch");
  }
  const Status st = RunAllocSafe(
      [&]() -> Status {
        RETURN_IF_FAIL(EnsureCapacity(rows_ + 1));
        for (size_t c = 0; c < cols_.size(); ++c) {
          RETURN_IF_FAIL(AppendValue(cols_[c], rows_, row[c]));
        }
        RETURN_IF_FAIL(RecordPosition(rows_, pos));
        ++rows_;
        return Status::kSuccess;
      },
      "TileBuilder::AppendRow out of memory", StatusCode::kTooBigData);
  return st.ok() ? st : FailAndAbort(st);
}

Status TileBuilder::AppendCombinedRow(const Row& left, const Row& right,
                                      RowPosition pos) {
  RETURN_IF_FAIL(CheckCanAppend(1));
  if (left.Count() + right.Count() != cols_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder::AppendCombinedRow column count mismatch");
  }
  const Status st = RunAllocSafe(
      [&]() -> Status {
        RETURN_IF_FAIL(EnsureCapacity(rows_ + 1));
        const size_t ln = left.Count();
        for (size_t c = 0; c < ln; ++c) {
          RETURN_IF_FAIL(AppendValue(cols_[c], rows_, left[c]));
        }
        for (size_t c = 0; c < right.Count(); ++c) {
          RETURN_IF_FAIL(AppendValue(cols_[ln + c], rows_, right[c]));
        }
        RETURN_IF_FAIL(RecordPosition(rows_, pos));
        ++rows_;
        return Status::kSuccess;
      },
      "TileBuilder::AppendCombinedRow out of memory", StatusCode::kTooBigData);
  return st.ok() ? st : FailAndAbort(st);
}

Status TileBuilder::AppendNullPaddedRow(const Row& present, size_t null_width,
                                        bool null_on_left, RowPosition pos) {
  RETURN_IF_FAIL(CheckCanAppend(1));
  if (null_width > cols_.size() ||
      present.Count() != cols_.size() - null_width) {
    return StatusError(
        StatusCode::kInvalidArgument,
        "TileBuilder::AppendNullPaddedRow column count mismatch");
  }
  const Status st = RunAllocSafe(
      [&]() -> Status {
        RETURN_IF_FAIL(EnsureCapacity(rows_ + 1));
        const size_t null_off = null_on_left ? 0 : present.Count();
        const size_t val_off = null_on_left ? null_width : 0;
        for (size_t c = 0; c < null_width; ++c) {
          RETURN_IF_FAIL(AppendNull(cols_[null_off + c], rows_));
        }
        for (size_t c = 0; c < present.Count(); ++c) {
          RETURN_IF_FAIL(AppendValue(cols_[val_off + c], rows_, present[c]));
        }
        RETURN_IF_FAIL(RecordPosition(rows_, pos));
        ++rows_;
        return Status::kSuccess;
      },
      "TileBuilder::AppendNullPaddedRow out of memory",
      StatusCode::kTooBigData);
  return st.ok() ? st : FailAndAbort(st);
}

Status TileBuilder::AppendNullBatch(uint32_t count) {
  RETURN_IF_FAIL(CheckCanAppend(count));
  if (count == 0) {
    return Status::kSuccess;
  }
  const Status st = RunAllocSafe(
      [&]() -> Status {
        const uint32_t end = rows_ + count;
        RETURN_IF_FAIL(EnsureCapacity(end));
        for (ColState& col : cols_) {
          if (col.writer.Active()) {
            tile_detail::SetNullBitRange(col.writer.NullBitmap(), rows_, end);
          }
          col.null_count += count;
        }
        if (keep_positions_ || positions_ != nullptr) {
          RETURN_IF_FAIL(EnsurePositions(rows_));
          for (uint32_t r = rows_; r < end; ++r) {
            positions_[r] = RowPosition{};
          }
        }
        rows_ = end;
        return Status::kSuccess;
      },
      "TileBuilder::AppendNullBatch out of memory", StatusCode::kTooBigData);
  return st.ok() ? st : FailAndAbort(st);
}

Status TileBuilder::AppendGatherColumn(ColState& dst, const TileColumnView& src,
                                       const uint32_t* src_sel,
                                       std::span<const uint32_t> logical_rows,
                                       uint32_t base_row, bool copy_strings) {
  const auto count = static_cast<uint32_t>(logical_rows.size());
  if (count == 0) {
    return Status::kSuccess;
  }
  if ((src.logical_type == ValueType::kNull && !src.is_heterogeneous) ||
      src.phys_type.kind == PhysTypeKind::kNull ||
      (src.encoding == TileEncoding::kConst && src.const_is_null) ||
      src.IsAllNull()) {
    if (dst.writer.Active()) {
      tile_detail::SetNullBitRange(dst.writer.NullBitmap(), base_row,
                                   base_row + count);
    }
    dst.null_count += count;
    return Status::kSuccess;
  }

  const bool src_plain = !src.is_heterogeneous && !src.has_mixed_collation &&
                         !src.is_json &&
                         src.phys_type.kind != PhysTypeKind::kBoxedValue;
  if (src_plain && dst.logical_type == ValueType::kNull &&
      dst.phys_type.kind == PhysTypeKind::kNull) {
    dst.logical_type = src.logical_type;
    dst.phys_type = NormalizeProtoPhysType(src);
    dst.precision = src.precision;
    dst.is_bool = src.is_bool;
    if (src.logical_type == ValueType::kVarChar) {
      dst.collation = src.collation;
    }
  }

  bool can_fast = src_plain &&
                  dst.phys_type.kind != PhysTypeKind::kBoxedValue &&
                  dst.logical_type == src.logical_type;
  if (can_fast) {
    switch (dst.phys_type.kind) {
      case PhysTypeKind::kI64:
        can_fast =
            tile_detail::IsIntLikePhysKind(src.phys_type.kind) &&
            (dst.logical_type != ValueType::kInt64 || !dst.has_non_null ||
             dst.phys_type.is_unsigned == src.phys_type.is_unsigned);
        break;
      case PhysTypeKind::kF64:
      case PhysTypeKind::kTs128:
      case PhysTypeKind::kInterval24:
        can_fast = src.phys_type.kind == dst.phys_type.kind;
        break;
      case PhysTypeKind::kDec64:
        can_fast = src.phys_type.kind == PhysTypeKind::kDec64 &&
                   src.phys_type.scale == dst.phys_type.scale;
        break;
      case PhysTypeKind::kDec128:
        can_fast = (src.phys_type.kind == PhysTypeKind::kDec128 ||
                    src.phys_type.kind == PhysTypeKind::kDec64) &&
                   src.phys_type.scale == dst.phys_type.scale;
        break;
      case PhysTypeKind::kSlice16:
        can_fast = src.phys_type.kind == PhysTypeKind::kSlice16 &&
                   (dst.logical_type != ValueType::kVarChar ||
                    !dst.observed_collation || dst.collation == src.collation);
        break;
      default:
        can_fast = false;
        break;
    }
  }

  if (can_fast) {
    RETURN_IF_FAIL(EnsureWriter(dst, base_row));
    uint64_t* dst_bm = dst.writer.NullBitmap();
    const bool src_has_nulls = src.HasNulls();
    uint32_t added_nulls = 0;

    auto gather_loop = [&](auto&& write_elem) -> Status {
      for (uint32_t i = 0; i < count; ++i) {
        const uint32_t pr = ResolveLogicalRow(src_sel, logical_rows[i]);
        const uint32_t dr = base_row + i;
        if (pr == kNullRowIndex || (src_has_nulls && src.IsNullPhysical(pr))) {
          tile_detail::SetNullBit(dst_bm, dr);
          ++added_nulls;
          continue;
        }
        RETURN_IF_FAIL(write_elem(dr, pr));
      }
      return Status::kSuccess;
    };

    switch (dst.phys_type.kind) {
      case PhysTypeKind::kI64:
      case PhysTypeKind::kDec64: {
        int64_t* out = dst.writer.DataAs<int64_t>();
        RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) {
          out[dr] = tile_detail::ReadIntPhysical(src, pr);
          return Status::kSuccess;
        }));
        break;
      }
      case PhysTypeKind::kDec128: {
        Decimal128Bits* out = dst.writer.DataAs<Decimal128Bits>();
        if (src.phys_type.kind == PhysTypeKind::kDec64) {
          RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) {
            out[dr] = Decimal128Bits::FromInt64(
                tile_detail::ReadIntPhysical(src, pr));
            return Status::kSuccess;
          }));
        } else {
          RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) {
            out[dr] = tile_detail::ReadDec128Physical(src, pr);
            return Status::kSuccess;
          }));
        }
        break;
      }
      case PhysTypeKind::kF64: {
        double* out = dst.writer.DataAs<double>();
        RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) {
          out[dr] = tile_detail::ReadDoublePhysical(src, pr);
          return Status::kSuccess;
        }));
        break;
      }
      case PhysTypeKind::kTs128: {
        TimestampValue* out = dst.writer.DataAs<TimestampValue>();
        RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) {
          TimestampValue ts = tile_detail::ReadTimestampPhysical(src, pr);
          ts.reserved = 0;
          out[dr] = ts;
          return Status::kSuccess;
        }));
        break;
      }
      case PhysTypeKind::kInterval24: {
        IntervalValue* out = dst.writer.DataAs<IntervalValue>();
        RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) {
          out[dr] = tile_detail::ReadIntervalPhysical(src, pr);
          return Status::kSuccess;
        }));
        break;
      }
      case PhysTypeKind::kSlice16: {
        StringSlice* out = dst.writer.DataAs<StringSlice>();
        const bool padded = src.repr.slice_zero_padded;
        RETURN_IF_FAIL(gather_loop([&](uint32_t dr, uint32_t pr) -> Status {
          const StringSlice& sl = tile_detail::ReadSlicePhysical(src, pr);
          if (sl.IsInlined()) {
            out[dr] = padded ? sl : StringSlice::MakeInline(sl.View());
          } else if (copy_strings) {
            ASSIGN_OR_RETURN(StringSlice, copied,
                             arena_->StoreSlice(sl.View()));
            out[dr] = copied;
          } else {
            out[dr] = sl;
          }
          return Status::kSuccess;
        }));
        break;
      }
      default:
        break;
    }

    dst.null_count += added_nulls;
    if (added_nulls < count) {
      if (dst.logical_type == ValueType::kInt64 && !dst.has_non_null) {
        dst.phys_type.is_unsigned = src.phys_type.is_unsigned;
        if (dst.phys_type.is_unsigned) dst.is_bool = false;
      }
      if (dst.logical_type == ValueType::kVarChar && !dst.observed_collation) {
        dst.collation = src.collation;
        dst.observed_collation = true;
      }
      dst.has_non_null = true;
    }
    return Status::kSuccess;
  }

  for (uint32_t i = 0; i < count; ++i) {
    const uint32_t pr = ResolveLogicalRow(src_sel, logical_rows[i]);
    const uint32_t dr = base_row + i;
    if (pr == kNullRowIndex || src.IsNullPhysical(pr)) {
      RETURN_IF_FAIL(AppendNull(dst, dr));
    } else {
      RETURN_IF_FAIL(AppendValue(dst, dr, src.ValueAtPhysical(pr)));
    }
  }
  return Status::kSuccess;
}

Status TileBuilder::AppendGather(const TileView& src,
                                 std::span<const uint32_t> logical_rows,
                                 std::optional<std::span<const size_t>> slots,
                                 bool copy_strings) {
  RETURN_IF_FAIL(CheckCanAppend(logical_rows.size()));
  const size_t ncols = slots.has_value() ? slots->size() : src.ColumnCount();
  if (ncols != cols_.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder::AppendGather column count mismatch");
  }
  RETURN_IF_FAIL(ValidateGatherSource(src, logical_rows, slots));
  if (logical_rows.empty()) {
    return Status::kSuccess;
  }

  const auto count = static_cast<uint32_t>(logical_rows.size());
  const Status st = RunAllocSafe(
      [&]() -> Status {
        RETURN_IF_FAIL(EnsureCapacity(rows_ + count));
        const uint32_t* src_sel = src.SelectionData();
        for (size_t i = 0; i < ncols; ++i) {
          const size_t slot = slots.has_value() ? (*slots)[i] : i;
          RETURN_IF_FAIL(AppendGatherColumn(cols_[i], src.Col(slot), src_sel,
                                            logical_rows, rows_, copy_strings));
        }
        if (keep_positions_ || positions_ != nullptr || src.HasPositions()) {
          RETURN_IF_FAIL(EnsurePositions(rows_));
          const RowPosition* src_pos = src.Positions();
          for (uint32_t i = 0; i < count; ++i) {
            const uint32_t pr = ResolveLogicalRow(src_sel, logical_rows[i]);
            positions_[rows_ + i] = (src_pos == nullptr || pr == kNullRowIndex)
                                        ? RowPosition{}
                                        : src_pos[pr];
          }
        }
        if (!copy_strings) {
          for (const BufferPin& pin : src.Pins()) {
            pins_.push_back(pin);
          }
        }
        rows_ += count;
        return Status::kSuccess;
      },
      "TileBuilder::AppendGather out of memory", StatusCode::kTooBigData);
  return st.ok() ? st : FailAndAbort(st);
}

Status TileBuilder::AppendJoinedGather(
    const TileView& left, std::span<const uint32_t> left_rows,
    const TileView& right, std::span<const uint32_t> right_rows,
    std::optional<std::span<const size_t>> left_slots,
    std::optional<std::span<const size_t>> right_slots, bool copy_strings,
    TileJoinPositionSide pos_side) {
  if (left_rows.size() != right_rows.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder::AppendJoinedGather row count mismatch");
  }
  RETURN_IF_FAIL(CheckCanAppend(left_rows.size()));
  const size_t left_n =
      left_slots.has_value() ? left_slots->size() : left.ColumnCount();
  const size_t right_n =
      right_slots.has_value() ? right_slots->size() : right.ColumnCount();
  if (left_n > cols_.size() || right_n != cols_.size() - left_n) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder::AppendJoinedGather column count mismatch");
  }
  RETURN_IF_FAIL(ValidateGatherSource(left, left_rows, left_slots));
  RETURN_IF_FAIL(ValidateGatherSource(right, right_rows, right_slots));
  if (left_rows.empty()) {
    return Status::kSuccess;
  }

  const auto count = static_cast<uint32_t>(left_rows.size());
  const Status st = RunAllocSafe(
      [&]() -> Status {
        RETURN_IF_FAIL(EnsureCapacity(rows_ + count));
        const uint32_t* lsel = left.SelectionData();
        const uint32_t* rsel = right.SelectionData();
        for (size_t i = 0; i < left_n; ++i) {
          const size_t slot = left_slots.has_value() ? (*left_slots)[i] : i;
          RETURN_IF_FAIL(AppendGatherColumn(cols_[i], left.Col(slot), lsel,
                                            left_rows, rows_, copy_strings));
        }
        for (size_t i = 0; i < right_n; ++i) {
          const size_t slot = right_slots.has_value() ? (*right_slots)[i] : i;
          RETURN_IF_FAIL(AppendGatherColumn(cols_[left_n + i], right.Col(slot),
                                            rsel, right_rows, rows_,
                                            copy_strings));
        }
        const TileView* pos_src =
            pos_side == TileJoinPositionSide::kLeft
                ? &left
                : (pos_side == TileJoinPositionSide::kRight ? &right : nullptr);
        const bool src_has_pos = pos_src != nullptr && pos_src->HasPositions();
        if (keep_positions_ || positions_ != nullptr || src_has_pos) {
          RETURN_IF_FAIL(EnsurePositions(rows_));
          if (!src_has_pos) {
            for (uint32_t i = 0; i < count; ++i) {
              positions_[rows_ + i] = RowPosition{};
            }
          } else {
            const auto& pos_rows = pos_side == TileJoinPositionSide::kLeft
                                       ? left_rows
                                       : right_rows;
            const uint32_t* psel = pos_src->SelectionData();
            const RowPosition* pbuf = pos_src->Positions();
            for (uint32_t i = 0; i < count; ++i) {
              const uint32_t pr = ResolveLogicalRow(psel, pos_rows[i]);
              positions_[rows_ + i] =
                  pr == kNullRowIndex ? RowPosition{} : pbuf[pr];
            }
          }
        }
        if (!copy_strings) {
          for (const BufferPin& pin : left.Pins()) pins_.push_back(pin);
          for (const BufferPin& pin : right.Pins()) pins_.push_back(pin);
        }
        rows_ += count;
        return Status::kSuccess;
      },
      "TileBuilder::AppendJoinedGather out of memory", StatusCode::kTooBigData);
  return st.ok() ? st : FailAndAbort(st);
}

Status TileBuilder::Finish(TileView* out) {
  if (out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null output in TileBuilder::Finish");
  }
  if (!active_ || arena_ == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "TileBuilder::Finish called on inactive builder");
  }

  const Status st = RunAllocSafe(
      [&]() -> Status {
        std::vector<TileColumnView> result_cols;
        result_cols.reserve(cols_.size());
        for (ColState& col : cols_) {
          TileColumnView cv;
          if (rows_ == 0) {
            cv.logical_type = col.logical_type;
            cv.phys_type = col.phys_type;
            cv.encoding = col.phys_type.kind == PhysTypeKind::kNull
                              ? TileEncoding::kConst
                              : TileEncoding::kFlat;
            cv.const_is_null = col.phys_type.kind == PhysTypeKind::kNull;
            cv.repr = ReprFacts{
                .alias_set = alias_set_,
                .alignment = static_cast<uint32_t>(kTileAlignBytes),
                .tail_padding_bytes =
                    col.phys_type.IsTrivial()
                        ? static_cast<uint32_t>(kTileTailPadBytes)
                        : 0U,
                .slice_zero_padded = true,
            };
          } else if (!col.writer.Active() ||
                     col.phys_type.kind == PhysTypeKind::kNull) {
            assert(col.null_count == rows_);
            ASSIGN_OR_RETURN(
                TileColumnView, null_col,
                TileColumnView::MakeConstNull(col.logical_type, col.phys_type,
                                              rows_, *arena_, alias_set_));
            cv = null_col;
          } else {
            cv = col.writer.Commit(rows_, col.null_count);
          }
          cv.phys_type.is_unsigned = col.phys_type.is_unsigned;
          cv.collation = col.collation;
          cv.precision = col.precision;
          cv.is_bool = col.is_bool;
          cv.is_json = col.is_json;
          cv.is_heterogeneous = col.is_heterogeneous;
          cv.has_mixed_collation = col.has_mixed_collation;
          result_cols.push_back(cv);
        }

        const RowPosition* published_pos = nullptr;
        if (rows_ > 0 && positions_ != nullptr) {
          if (rows_ < alloc_cap_) {
            const size_t gap =
                static_cast<size_t>(alloc_cap_ - rows_) * sizeof(RowPosition);
            std::memset(positions_ + rows_, 0,
                        std::min(kTileTailPadBytes, gap));
          }
          published_pos = positions_;
        }

        TileView result;
        result.SetColumns(rows_, std::move(result_cols));
        result.SetPositions(published_pos);
        for (BufferPin& pin : pins_) {
          result.AddPin(std::move(pin));
        }
        *out = std::move(result);
        return Status::kSuccess;
      },
      "TileBuilder::Finish out of memory", StatusCode::kTooBigData);
  if (!st.ok()) {
    return FailAndAbort(st);
  }
  cols_.clear();
  pins_.clear();
  positions_ = nullptr;
  rows_ = 0;
  alloc_cap_ = 0;
  arena_ = nullptr;
  active_ = false;
  return Status::kSuccess;
}

void TileBuilder::Abort() noexcept {
  if (active_ && arena_ != nullptr) {
    arena_->Rewind(start_mark_);
  }
  cols_.clear();
  pins_.clear();
  positions_ = nullptr;
  rows_ = 0;
  alloc_cap_ = 0;
  arena_ = nullptr;
  active_ = false;
}

Status PackRowSpanToTile(const Schema& output_schema,
                         std::span<const Row> slice, TileArena& arena,
                         TileView* out,
                         std::span<const RowPosition> positions) {
  if (out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null output in PackRowSpanToTile");
  }
  if (slice.size() > TileBuilder::kMaxRows) {
    return StatusError(StatusCode::kTooBigData,
                       "row span exceeds TileView row limit");
  }
  if (!positions.empty() && positions.size() != slice.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "PackRowSpanToTile positions length mismatch");
  }
  TileBuilder builder;
  const Status init_st = RunAllocSafe(
      [&]() {
        builder.Reset(arena, output_schema, static_cast<uint32_t>(slice.size()),
                      /*keep_positions=*/!positions.empty(),
                      /*exact_capacity=*/true);
      },
      "PackRowSpanToTile out of memory");
  RETURN_IF_FAIL(init_st);
  for (size_t i = 0; i < slice.size(); ++i) {
    const RowPosition pos = positions.empty() ? RowPosition{} : positions[i];
    const Status st = builder.AppendRow(slice[i], pos);
    if (!st.ok()) {
      builder.Abort();
      return st;
    }
  }
  return builder.Finish(out);
}

void StagedRowTileBuffer::CompactIfNeeded() noexcept {
  if (cursor_ == 0) {
    return;
  }
  const size_t rem = rows_.size() - cursor_;
  for (size_t i = 0; i < rem; ++i) {
    rows_[i] = std::move(rows_[cursor_ + i]);
  }
  rows_.resize(rem);
  if (!positions_.empty()) {
    for (size_t i = 0; i < rem; ++i) {
      positions_[i] = positions_[cursor_ + i];
    }
    positions_.resize(rem);
  }
  cursor_ = 0;
}

Status StagedRowTileBuffer::Reserve(size_t cap, bool keep_positions) {
  CompactIfNeeded();
  const size_t clamped =
      std::min<size_t>(cap, static_cast<size_t>(TileBuilder::kMaxRows));
  const size_t target = std::max(clamped, rows_.size());
  return RunAllocSafe(
      [&]() -> Status {
        if (target > rows_.capacity()) {
          rows_.reserve(target);
        }
        if (keep_positions || keep_positions_) {
          if (target > positions_.capacity()) {
            positions_.reserve(target);
          }
          if (positions_.size() < rows_.size()) {
            positions_.resize(rows_.size());
          }
          keep_positions_ = true;
        }
        return Status::kSuccess;
      },
      "StagedRowTileBuffer reserve failed");
}

Status StagedRowTileBuffer::AppendRowWithPos(Row row, RowPosition pos) {
  const bool need_pos = keep_positions_ || pos.IsValid();
  return RunAllocSafe(
      [&]() -> Status {
        if (need_pos && !keep_positions_) {
          positions_.assign(rows_.size(), RowPosition{});
          keep_positions_ = true;
        }
        if (rows_.size() < rows_.capacity() &&
            (!keep_positions_ || positions_.size() < positions_.capacity())) {
          rows_.push_back(std::move(row));
          if (keep_positions_) {
            positions_.push_back(pos);
          }
          return Status::kSuccess;
        }
        rows_.push_back(std::move(row));
        if (keep_positions_) {
          try {
            positions_.push_back(pos);
          } catch (...) {
            rows_.pop_back();
            throw;
          }
        }
        return Status::kSuccess;
      },
      "StagedRowTileBuffer push failed");
}

Status StagedRowTileBuffer::Push(Row row, RowPosition pos) {
  return AppendRowWithPos(std::move(row), pos);
}

Status StagedRowTileBuffer::PushCombined(const Row& left, const Row& right,
                                         RowPosition pos) {
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<Value> vals;
        vals.reserve(left.Count() + right.Count());
        vals.insert(vals.end(), left.values_.begin(), left.values_.end());
        vals.insert(vals.end(), right.values_.begin(), right.values_.end());
        return AppendRowWithPos(Row(std::move(vals)), pos);
      },
      "StagedRowTileBuffer combined push failed");
}

Status StagedRowTileBuffer::PushNullPadded(const Row& present,
                                           size_t null_width, bool null_on_left,
                                           RowPosition pos) {
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<Value> vals;
        vals.reserve(present.Count() + null_width);
        if (null_on_left) {
          vals.resize(null_width);
        }
        vals.insert(vals.end(), present.values_.begin(), present.values_.end());
        if (!null_on_left) {
          vals.resize(present.Count() + null_width);
        }
        return AppendRowWithPos(Row(std::move(vals)), pos);
      },
      "StagedRowTileBuffer null-padded push failed");
}

StatusOr<size_t> StagedRowTileBuffer::Flush(TileArena& arena, TileView* out,
                                            size_t max_rows,
                                            const Schema* schema,
                                            bool keep_positions,
                                            const QueryMemoryGrant* grant) {
  if (out == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "null output in StagedRowTileBuffer::Flush");
  }
  out->Reset();
  if (Empty() || max_rows == 0) {
    return size_t{0};
  }
  const size_t avail = rows_.size() - cursor_;
  const auto take = static_cast<uint32_t>(
      std::min<size_t>({avail, max_rows, TileBuilder::kMaxRows}));
  const size_t width = rows_[cursor_].Count();
  const bool track_pos = keep_positions || keep_positions_;
  TileBuilder builder;
  const Status init_st = RunAllocSafe(
      [&]() -> Status {
        if (schema != nullptr && schema->ColumnCount() == width) {
          builder.Reset(arena, *schema, take, track_pos,
                        /*exact_capacity=*/true);
        } else {
          builder.ResetUntyped(arena, width, take, track_pos,
                               /*exact_capacity=*/true);
        }
        return Status::kSuccess;
      },
      "StagedRowTileBuffer flush init failed");
  RETURN_IF_FAIL(init_st);
  for (uint32_t i = 0; i < take; ++i) {
    const size_t idx = cursor_ + i;
    const RowPosition pos = keep_positions_ ? positions_[idx] : RowPosition{};
    const Status st = builder.AppendRow(rows_[idx], pos);
    if (!st.ok()) {
      builder.Abort();
      out->Reset();
      return st;
    }
  }
  const Status fin_st = builder.Finish(out);
  if (!fin_st.ok()) {
    builder.Abort();
    out->Reset();
    return fin_st;
  }
  for (uint32_t i = 0; i < take; ++i) {
    rows_[cursor_ + i] = Row{};
  }
  cursor_ += take;
  if (cursor_ >= rows_.size()) {
    if (rows_.capacity() > kDefaultVectorSize ||
        (grant != nullptr && grant->SpillRequested())) {
      Release();
    } else {
      rows_.clear();
      positions_.clear();
      cursor_ = 0;
      keep_positions_ = false;
    }
  }
  return static_cast<size_t>(take);
}

void StagedRowTileBuffer::Release() noexcept {
  std::vector<Row>().swap(rows_);
  std::vector<RowPosition>().swap(positions_);
  cursor_ = 0;
  keep_positions_ = false;
}

}  // namespace tinylamb
