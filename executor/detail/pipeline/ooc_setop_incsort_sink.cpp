/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include <array>
#include <atomic>
#include <limits>
#include <mutex>
#include <numeric>
#include <span>
#include <unordered_map>

#include "common/container_util.hpp"
#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/runtime_filter.hpp"
#include "common/scope_exit.hpp"
#include "database/transaction_context.hpp"
#include "executor/detail/expression_eval.hpp"
#include "executor/detail/high_utils.hpp"
#include "executor/detail/ooc/alloc_safe.hpp"
#include "executor/detail/ooc/tile_builder.hpp"
#include "executor/detail/pipeline/ooc_common.hpp"
#include "executor/detail/pipeline/ooc_sinks.hpp"
#include "executor/detail/pipeline/pipeline_ops.hpp"
#include "executor/detail/scan_filter.hpp"
#include "expression/binary_expression.hpp"
#include "expression/cast_expression.hpp"
#include "expression/constant_value.hpp"
#include "expression/rewrite.hpp"
#include "index/index.hpp"
#include "index/index_scan_iterator.hpp"
#include "table/table.hpp"
#include "transaction/transaction_manager.hpp"

namespace tinylamb {
namespace {

using BatchCache = QueryMemoryGrant::LocalBatchCache;
using OptCache = std::optional<BatchCache>;
using ConsumerGuard = QueryMemoryGrant::ActiveConsumerGuard;
using SorterPtr = std::unique_ptr<ExternalSorter>;
using StorePtr = std::unique_ptr<SpillableStore>;
using KeySpecs = std::vector<OocSortSink::KeySpec>;
using TypeVec = std::vector<ValueType>;
using OpVec = std::vector<std::shared_ptr<PipelineOperator>>;

constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();
constexpr size_t kMaxSlot = std::numeric_limits<slot_t>::max();
constexpr size_t kMinBudget = 16384;
constexpr const char* kColCountErr =
    "set operation inputs must have the same column count";

bool AlwaysSpill() noexcept {
  return ProcessMemoryBudget::Global().AlwaysSpillEnabled();
}

template <typename T>
void FreeVec(std::vector<T>& v) noexcept {
  std::vector<T>().swap(v);
}

void ReleaseCache(OptCache& c, bool reset = false) noexcept {
  if (c.has_value()) {
    c->ReleaseAll();
    if (reset) {
      c.reset();
    }
  }
}

Status PollCancel(const PipelineContext* ctx, size_t& iter) noexcept {
  return (iter++ & 4095U) == 0 ? CheckOocCancel(ctx) : Status::kSuccess;
}

std::string Pad(int indent) {
  std::string s(static_cast<size_t>(std::max(0, indent)), ' ');
  return s;
}

Status InvalidArg(const char* m) {
  return StatusError(StatusCode::kInvalidArgument, m);
}
Status Corrupt(const char* m) { return StatusError(StatusCode::kCorrupt, m); }

std::vector<SortKeyOrder> BuildKeyOrders(const KeySpecs& keys) {
  std::vector<SortKeyOrder> out;
  out.reserve(keys.size());
  for (const auto& k : keys) {
    out.push_back(MakeSortKeyOrder(k));
  }
  return out;
}

Status PushRowWithRollback(std::vector<Row>& dst, Row&& row, OptCache& cache,
                           size_t bytes, const char* oom, const char* big) {
  return RunAllocSafeWithRollback(
      [&]() {
        ReserveGeometric(dst, 1);
        dst.push_back(std::move(row));
      },
      [&]() {
        if (cache.has_value()) {
          cache->Release(bytes);
        }
      },
      oom, StatusCode::kMemoryLimitExceeded, big);
}

Status EvalAndObserveKeys(const Row& row, const Schema& schema,
                          const KeySpecs& keys,
                          std::vector<SortKeyOrder>& orders,
                          std::vector<Value>* out) {
  out->clear();
  out->reserve(keys.size());
  for (const auto& k : keys) {
    if (k.column_slot.has_value() && *k.column_slot < row.Count()) {
      out->push_back(row[*k.column_slot]);
    } else {
      ASSIGN_OR_RETURN(Value, kv, EvalRowExpression(k.expression, schema, row));
      out->push_back(std::move(kv));
    }
  }
  return ObserveSortKeys(orders, *out);
}

StatusOr<ValueType> CommonSetValueType(ValueType a, ValueType b) {
  if (a == ValueType::kNull) {
    return b;
  }
  if (b == ValueType::kNull || a == b) {
    return a;
  }
  if ((a == ValueType::kInt64 && b == ValueType::kDouble) ||
      (a == ValueType::kDouble && b == ValueType::kInt64)) {
    return ValueType::kDouble;
  }
  if ((a == ValueType::kInt64 && b == ValueType::kNumeric) ||
      (a == ValueType::kNumeric && b == ValueType::kInt64)) {
    return ValueType::kNumeric;
  }
  if ((a == ValueType::kNumeric && b == ValueType::kDouble) ||
      (a == ValueType::kDouble && b == ValueType::kNumeric)) {
    return ValueType::kDouble;
  }
  for (const ValueType tv :
       {ValueType::kDate, ValueType::kTimestamp, ValueType::kDatetime,
        ValueType::kTime, ValueType::kInterval}) {
    if ((a == tv && b == ValueType::kVarChar) ||
        (b == tv && a == ValueType::kVarChar)) {
      return tv;
    }
  }
  if ((a == ValueType::kStruct && b == ValueType::kVarChar) ||
      (b == ValueType::kStruct && a == ValueType::kVarChar)) {
    return ValueType::kStruct;
  }
  return InvalidArg("set operation inputs have incompatible types");
}

Status CoerceValuesToTypes(std::span<Value> vals, const TypeVec& types) {
  if (vals.size() != types.size()) {
    return InvalidArg(kColCountErr);
  }
  for (size_t c = 0; c < types.size(); ++c) {
    Value& v = vals[c];
    const ValueType t = types[c];
    if (v.IsNull() || t == ValueType::kNull || v.type == t) {
      continue;
    }
    if (t == ValueType::kDouble && v.type == ValueType::kInt64) {
      v = Value(v.IsUnsigned() ? static_cast<double>(
                                     static_cast<uint64_t>(v.value.int_value))
                               : static_cast<double>(v.value.int_value));
    } else if (t == ValueType::kDouble && v.type == ValueType::kNumeric) {
      v = Value(v.AsNumeric().ToDouble());
    } else if (t == ValueType::kNumeric && v.type == ValueType::kInt64) {
      v.SetNumeric(
          v.IsUnsigned()
              ? Numeric128::FromUint64(static_cast<uint64_t>(v.value.int_value))
              : Numeric128::FromInt64(v.value.int_value));
    } else if (t == ValueType::kDate && v.type == ValueType::kVarChar) {
      ASSIGN_OR_RETURN(Value, d, Value::TryDate(v.value.varchar_value));
      v = std::move(d);
    } else if ((t == ValueType::kTimestamp || t == ValueType::kDatetime ||
                t == ValueType::kTime || t == ValueType::kInterval) &&
               v.type == ValueType::kVarChar && !v.IsJson()) {
      ASSIGN_OR_RETURN(Value, tv, TryCastScalarText(v.value.varchar_value, t));
      v = std::move(tv);
    } else if (t == ValueType::kVarChar && v.type == ValueType::kStruct) {
      // `TypeTag` has no `kStruct`, so expressions such as conditionals over
      // `STRUCT(...)` may declare `kVarChar` in a plan schema while yielding a
      // `Value::Struct`. Preserve the struct instead of overwriting its tag
      // (which drops the payload and produces an empty string "").
    } else {
      return InvalidArg("set operation value cannot be coerced");
    }
  }
  return Status::kSuccess;
}

Status CoerceTaggedPrefix(Row* tagged, size_t width, const TypeVec& types) {
  if (!types.empty() && tagged->Count() >= width) {
    return CoerceValuesToTypes(std::span<Value>(tagged->values_.data(), width),
                               types);
  }
  return Status::kSuccess;
}

template <typename Sink>
Status ReadCoercedLeafInto(PipelineContext* ctx, SpillStore* store,
                           const PartitionLeaf& leaf, size_t width,
                           const TypeVec& types, Sink* sink, size_t& iter) {
  return RecursivePartitioner::ReadLeafRows(
      store, leaf, [&](Row&& tagged) -> Status {
        RETURN_IF_FAIL(PollCancel(ctx, iter));
        RETURN_IF_FAIL(CoerceTaggedPrefix(&tagged, width, types));
        return sink->AddRow(std::move(tagged));
      });
}

uint32_t ClampTileRows(size_t max_rows) noexcept {
  return static_cast<uint32_t>(
      std::min<size_t>(max_rows, TileBuilder::kMaxRows));
}

void ResetTileBuilderForRow(TileBuilder& builder, TileArena& arena,
                            const Schema& schema, size_t row_cols,
                            uint32_t max_rows, bool keep_positions = false,
                            bool exact_capacity = false) {
  if (schema.ColumnCount() == row_cols) {
    builder.Reset(arena, schema, max_rows, keep_positions, exact_capacity);
  } else {
    builder.ResetUntyped(arena, row_cols, max_rows, keep_positions,
                         exact_capacity);
  }
}

Status TryCoerceColumnInPlace(TileView* tile, size_t c, TileArena& arena,
                              const Schema& output_schema,
                              ValueType target_type) {
  const TileColumnView& col = tile->Col(c);
  const uint32_t phys_rows = tile->PhysicalSize();

  // 1. Untyped NULL column adopts its resolved target type in O(1).
  if (col.logical_type == ValueType::kNull && !col.is_heterogeneous &&
      target_type != ValueType::kNull) {
    bool is_unsigned = false;
    bool is_bool = false;
    bool is_vector = false;
    uint8_t precision = 0;
    uint8_t scale = kUnspecifiedDecimalScale;
    DecimalLayout dl = DecimalLayout::kNone;
    Collation coll = Collation::kNone;
    if (c < output_schema.ColumnCount()) {
      const Column& sc = output_schema.GetColumn(c);
      is_unsigned = target_type == ValueType::kInt64 && sc.IsUnsigned();
      if (sc.Type() == target_type) {
        is_bool = sc.IsBool();
        is_vector = sc.IsVector();
        precision = sc.NumericPrecision();
        dl = DeclaredDecimalLayout(sc, &scale);
        if (target_type == ValueType::kVarChar) {
          coll = static_cast<Collation>(sc.GetCollation());
        }
      }
    }
    const PhysType pt =
        is_vector ? PhysType{.kind = PhysTypeKind::kBoxedValue}
                  : PhysType::FromLogical(target_type, is_unsigned, dl, scale);
    ASSIGN_OR_RETURN(TileColumnView, typed,
                     TileColumnView::MakeConstNull(target_type, pt, phys_rows,
                                                   arena, col.repr.alias_set));
    typed.collation = coll;
    typed.precision = precision;
    typed.is_bool = is_bool;
    typed.is_heterogeneous = is_vector;
    tile->SetColumn(c, typed);
    return Status::kSuccess;
  }

  if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef) {
    return Status::kSuccess;
  }

  // 2. INT64 -> DOUBLE widening (zero-boxing; O(1) for kConst / all-NULL).
  if (col.logical_type == ValueType::kInt64 &&
      target_type == ValueType::kDouble) {
    const PhysType pt = PhysType::FromLogical(ValueType::kDouble);
    if (col.IsAllNull()) {
      ASSIGN_OR_RETURN(
          TileColumnView, widened,
          TileColumnView::MakeConstNull(ValueType::kDouble, pt, phys_rows,
                                        arena, col.repr.alias_set));
      tile->SetColumn(c, widened);
      return Status::kSuccess;
    }
    if (col.encoding == TileEncoding::kConst) {
      const Value v = col.ValueAtPhysical(0);
      const double d =
          v.IsUnsigned()
              ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
              : static_cast<double>(v.value.int_value);
      ASSIGN_OR_RETURN(TileColumnView, widened,
                       TileColumnView::MakeConstValue(
                           Value(d), phys_rows, arena, col.repr.alias_set));
      tile->SetColumn(c, widened);
      return Status::kSuccess;
    }
    TileColumnWriter::Options opts;
    opts.alias_set = col.repr.alias_set;
    ASSIGN_OR_RETURN(
        TileColumnWriter, w,
        TileColumnWriter::BeginFlat(arena, ValueType::kDouble, pt, phys_rows,
                                    col.HasNulls(), opts));
    ScopeExit abort_w([&]() noexcept { w.Abort(); });
    if (col.HasNulls()) {
      std::memcpy(w.NullBitmap(), col.null_bm,
                  TileNullWords(phys_rows) * sizeof(uint64_t));
    }
    auto* dst = w.DataAs<double>();
    if (col.encoding == TileEncoding::kFlat &&
        col.phys_type.kind == PhysTypeKind::kI64) {
      const auto* src = col.As<int64_t>();
      if (col.IsUnsigned()) {
        for (uint32_t r = 0; r < phys_rows; ++r) {
          dst[r] = static_cast<double>(static_cast<uint64_t>(src[r]));
        }
      } else {
        for (uint32_t r = 0; r < phys_rows; ++r) {
          dst[r] = static_cast<double>(src[r]);
        }
      }
    } else {
      for (uint32_t r = 0; r < phys_rows; ++r) {
        if (col.IsNullPhysical(r)) {
          dst[r] = 0.0;
          continue;
        }
        const Value v = col.ValueAtPhysical(r);
        dst[r] =
            v.IsUnsigned()
                ? static_cast<double>(static_cast<uint64_t>(v.value.int_value))
                : static_cast<double>(v.value.int_value);
      }
    }
    abort_w.Release();
    tile->SetColumn(c, w.Commit(phys_rows, col.null_count));
    return Status::kSuccess;
  }

  // 3. NUMERIC -> DOUBLE widening (zero-boxing; O(1) for kConst / all-NULL).
  if (col.logical_type == ValueType::kNumeric &&
      target_type == ValueType::kDouble) {
    const PhysType pt = PhysType::FromLogical(ValueType::kDouble);
    if (col.IsAllNull()) {
      ASSIGN_OR_RETURN(
          TileColumnView, widened,
          TileColumnView::MakeConstNull(ValueType::kDouble, pt, phys_rows,
                                        arena, col.repr.alias_set));
      tile->SetColumn(c, widened);
      return Status::kSuccess;
    }
    if (col.encoding == TileEncoding::kConst) {
      const Value v = col.ValueAtPhysical(0);
      ASSIGN_OR_RETURN(
          TileColumnView, widened,
          TileColumnView::MakeConstValue(Value(v.AsNumeric().ToDouble()),
                                         phys_rows, arena, col.repr.alias_set));
      tile->SetColumn(c, widened);
      return Status::kSuccess;
    }
    TileColumnWriter::Options opts;
    opts.alias_set = col.repr.alias_set;
    ASSIGN_OR_RETURN(
        TileColumnWriter, w,
        TileColumnWriter::BeginFlat(arena, ValueType::kDouble, pt, phys_rows,
                                    col.HasNulls(), opts));
    ScopeExit abort_w([&]() noexcept { w.Abort(); });
    if (col.HasNulls()) {
      std::memcpy(w.NullBitmap(), col.null_bm,
                  TileNullWords(phys_rows) * sizeof(uint64_t));
    }
    auto* dst = w.DataAs<double>();
    if (col.encoding == TileEncoding::kFlat &&
        col.phys_type.kind == PhysTypeKind::kDec64) {
      const auto* src = col.As<int64_t>();
      const uint8_t scale = col.Scale();
      for (uint32_t r = 0; r < phys_rows; ++r) {
        dst[r] = col.IsNullPhysical(r)
                     ? 0.0
                     : Decimal64ToNumeric(src[r], scale).ToDouble();
      }
    } else if (col.encoding == TileEncoding::kFlat &&
               col.phys_type.kind == PhysTypeKind::kDec128) {
      const auto* src = col.As<Decimal128Bits>();
      const uint8_t scale = col.Scale();
      for (uint32_t r = 0; r < phys_rows; ++r) {
        dst[r] =
            col.IsNullPhysical(r) ? 0.0 : src[r].ToNumeric(scale).ToDouble();
      }
    } else {
      for (uint32_t r = 0; r < phys_rows; ++r) {
        dst[r] = col.IsNullPhysical(r)
                     ? 0.0
                     : col.ValueAtPhysical(r).AsNumeric().ToDouble();
      }
    }
    abort_w.Release();
    tile->SetColumn(c, w.Commit(phys_rows, col.null_count));
    return Status::kSuccess;
  }

  // 4. INT64 -> NUMERIC widening (Dec128 scale 0 holds all INT64 & UINT64).
  if (col.logical_type == ValueType::kInt64 &&
      target_type == ValueType::kNumeric) {
    uint8_t precision = 0;
    if (c < output_schema.ColumnCount() &&
        output_schema.GetColumn(c).Type() == ValueType::kNumeric) {
      precision = output_schema.GetColumn(c).NumericPrecision();
    }
    const PhysType pt = PhysType::FromLogical(ValueType::kNumeric, false,
                                              DecimalLayout::kDec128, 0);
    if (col.IsAllNull()) {
      ASSIGN_OR_RETURN(
          TileColumnView, widened,
          TileColumnView::MakeConstNull(ValueType::kNumeric, pt, phys_rows,
                                        arena, col.repr.alias_set));
      widened.precision = precision;
      tile->SetColumn(c, widened);
      return Status::kSuccess;
    }
    if (col.encoding == TileEncoding::kConst) {
      const Value v = col.ValueAtPhysical(0);
      const Numeric128 n =
          v.IsUnsigned()
              ? Numeric128::FromUint64(static_cast<uint64_t>(v.value.int_value))
              : Numeric128::FromInt64(v.value.int_value);
      ASSIGN_OR_RETURN(
          TileColumnView, widened,
          TileColumnView::MakeConstValue(Value::Numeric(n), phys_rows, arena,
                                         col.repr.alias_set));
      widened.precision = precision;
      tile->SetColumn(c, widened);
      return Status::kSuccess;
    }
    TileColumnWriter::Options opts;
    opts.precision = precision;
    opts.alias_set = col.repr.alias_set;
    ASSIGN_OR_RETURN(
        TileColumnWriter, w,
        TileColumnWriter::BeginFlat(arena, ValueType::kNumeric, pt, phys_rows,
                                    col.HasNulls(), opts));
    ScopeExit abort_w([&]() noexcept { w.Abort(); });
    if (col.HasNulls()) {
      std::memcpy(w.NullBitmap(), col.null_bm,
                  TileNullWords(phys_rows) * sizeof(uint64_t));
    }
    auto* dst = w.DataAs<Decimal128Bits>();
    if (col.encoding == TileEncoding::kFlat &&
        col.phys_type.kind == PhysTypeKind::kI64) {
      const auto* src = col.As<int64_t>();
      if (col.IsUnsigned()) {
        for (uint32_t r = 0; r < phys_rows; ++r) {
          dst[r] = Decimal128Bits{static_cast<uint64_t>(src[r]), int64_t{0}};
        }
      } else {
        for (uint32_t r = 0; r < phys_rows; ++r) {
          dst[r] = Decimal128Bits::FromInt64(src[r]);
        }
      }
    } else {
      for (uint32_t r = 0; r < phys_rows; ++r) {
        if (col.IsNullPhysical(r)) {
          dst[r] = Decimal128Bits{};
          continue;
        }
        const Value v = col.ValueAtPhysical(r);
        dst[r] = v.IsUnsigned()
                     ? Decimal128Bits{static_cast<uint64_t>(v.value.int_value),
                                      int64_t{0}}
                     : Decimal128Bits::FromInt64(v.value.int_value);
      }
    }
    abort_w.Release();
    tile->SetColumn(c, w.Commit(phys_rows, col.null_count));
    return Status::kSuccess;
  }

  // 5. VARCHAR collation adoption on non-boxed string columns in O(1).
  if (col.logical_type == ValueType::kVarChar &&
      (target_type == ValueType::kNull || target_type == ValueType::kVarChar) &&
      !col.is_json && !col.has_mixed_collation &&
      col.collation == Collation::kNone &&
      col.phys_type.kind == PhysTypeKind::kSlice16 &&
      c < output_schema.ColumnCount() &&
      output_schema.GetColumn(c).GetCollation() != 0) {
    TileColumnView tagged = col;
    tagged.collation =
        static_cast<Collation>(output_schema.GetColumn(c).GetCollation());
    if (tagged.encoding == TileEncoding::kDict &&
        tagged.collation == Collation::kCaseInsensitive) {
      tagged.meta.dict.ordered = false;
    }
    tile->SetColumn(c, tagged);
  }
  return Status::kSuccess;
}

Status CoerceTileToSchema(TileView* tile, TileArena& arena,
                          const Schema& output_schema, const TypeVec& types) {
  if (tile->Empty()) {
    return Status::kSuccess;
  }
  if (tile->ColumnCount() != types.size()) {
    return InvalidArg(kColCountErr);
  }
  // Widen compatible scalar columns (NULL, INT64->DOUBLE/NUMERIC,
  // NUMERIC->DOUBLE) and adopt VARCHAR collation in-place without boxing
  // sibling columns or changing physical row indices and selections.
  bool needs_values = false;
  for (size_t c = 0; c < types.size(); ++c) {
    RETURN_IF_FAIL(
        TryCoerceColumnInPlace(tile, c, arena, output_schema, types[c]));
    const TileColumnView& cur = tile->Col(c);
    const bool struct_as_varchar = cur.logical_type == ValueType::kStruct &&
                                   types[c] == ValueType::kVarChar &&
                                   !cur.is_heterogeneous;
    if ((types[c] != ValueType::kNull && !struct_as_varchar &&
         (cur.logical_type != types[c] ||
          (cur.is_heterogeneous && !cur.is_json && !cur.IsAllNull()))) ||
        (cur.logical_type == ValueType::kVarChar && !cur.is_json &&
         c < output_schema.ColumnCount() &&
         output_schema.GetColumn(c).GetCollation() != 0 &&
         (cur.has_mixed_collation || cur.collation == Collation::kNone))) {
      needs_values = true;
      break;
    }
  }
  if (!needs_values) return Status::kSuccess;
  Schema coerced_schema = output_schema;
  if (coerced_schema.ColumnCount() == types.size()) {
    std::vector<Column> cols;
    cols.reserve(types.size());
    for (size_t i = 0; i < types.size(); ++i) {
      Column col = coerced_schema.GetColumn(static_cast<slot_t>(i));
      const TileColumnView& cur = tile->Col(i);
      const ValueType desired =
          (cur.logical_type == ValueType::kStruct &&
           types[i] == ValueType::kVarChar && !cur.is_heterogeneous)
              ? ValueType::kStruct
              : types[i];
      if (desired != ValueType::kNull && col.Type() != desired) {
        col.SetType(desired);
      }
      cols.push_back(std::move(col));
    }
    coerced_schema = Schema(coerced_schema.Name(), std::move(cols));
  }
  TileBuilder builder;
  ResetTileBuilderForRow(builder, arena, coerced_schema, types.size(),
                         tile->Size(), /*keep_positions=*/tile->HasPositions(),
                         /*exact_capacity=*/true);
  ScopeExit abort_builder([&]() noexcept { builder.Abort(); });
  for (uint32_t r = 0; r < tile->Size(); ++r) {
    Row row = tile->RowAt(r);
    RETURN_IF_FAIL(CoerceValuesToTypes(row.values_, types));
    for (size_t col = 0;
         col < row.values_.size() && col < output_schema.ColumnCount(); ++col) {
      const uint8_t target_coll = output_schema.GetColumn(col).GetCollation();
      if (target_coll != 0 && !row.values_[col].IsNull() &&
          row.values_[col].type == ValueType::kVarChar &&
          !row.values_[col].IsJson() && row.values_[col].Collation() == 0) {
        row.values_[col].SetCollation(target_coll);
      }
    }
    RETURN_IF_FAIL(builder.AppendRow(row, tile->PositionAt(r)));
  }
  TileView coerced;
  RETURN_IF_FAIL(builder.Finish(&coerced));
  abort_builder.Release();
  *tile = std::move(coerced);
  return Status::kSuccess;
}

// The collation of each text part of a value, in order.
void AppendTextTags(const Value& v,  // NOLINT(misc-no-recursion)
                    std::string* out) {
  if (v.type == ValueType::kVarChar) {
    out->push_back(static_cast<char>(v.Collation()));
  } else if (v.type == ValueType::kArray) {
    for (const Value& elem : v.ArrayElements()) {
      AppendTextTags(elem, out);
    }
  } else if (v.type == ValueType::kStruct) {
    for (const auto& field : v.StructFields()) {
      AppendTextTags(field.second, out);
    }
  }
}

// Folds all text of a value, whatever its collation. Values that `=` can call
// equal have equal images; the reverse needs SetRowsMatch.
Value FoldAllText(const Value& v,  // NOLINT(misc-no-recursion)
                  size_t depth = 0) {
  if (v.type == ValueType::kVarChar && !v.IsJson()) {
    return Value(FoldCaseForCollation(v.value.varchar_value));
  }
  if (depth >= Value::kMaxArrayNestingDepth) {
    return v;
  }
  if (v.type == ValueType::kStruct) {
    std::vector<std::pair<std::string, Value>> fields = v.StructFields();
    for (auto& field : fields) {
      field.second = FoldAllText(field.second, depth + 1);
    }
    return Value::Struct(std::move(fields));
  }
  if (v.type == ValueType::kArray) {
    std::vector<Value> elems = v.ArrayElements();
    for (Value& elem : elems) {
      elem = FoldAllText(elem, depth + 1);
    }
    return Value::Array(std::move(elems), v.ArrayElementSqlType());
  }
  return relational_detail::CanonicalDistinctValue(v);
}

// The peers of one group entry: equal DISTINCT images and equal collations.
// Such rows match, and conflict with, the same rows of any other input.
bool SameSetRow(const Row& l, const Row& r, size_t cols) {
  if (l.Count() < cols || r.Count() < cols) {
    return false;
  }
  for (size_t i = 0; i < cols; ++i) {
    const Value& a = l[i];
    const Value& b = r[i];
    if (a.type != b.type) {
      return false;
    }
    bool eq = false;
    if (a.type == ValueType::kDouble) {
      eq = CompareForOrderBy(a, b) == 0;
    } else if (a.type == ValueType::kStruct || a.type == ValueType::kArray) {
      std::string a_tags, b_tags;
      AppendTextTags(a, &a_tags);
      AppendTextTags(b, &b_tags);
      eq = a_tags == b_tags && relational_detail::CanonicalDistinctValue(a) ==
                                   relational_detail::CanonicalDistinctValue(b);
    } else if (a.type == ValueType::kVarChar) {
      eq = a.Collation() == b.Collation() && EqualUnderCollation(a, b);
    } else {
      eq = (a == b);
    }
    if (!eq) {
      return false;
    }
  }
  return true;
}

// DISTINCT and GROUP BY peers, whatever their collations.
bool SameDistinctRow(const Row& l, const Row& r, size_t cols) {
  for (size_t i = 0; i < cols; ++i) {
    if (!relational_detail::DistinctValueEqual{}(
            relational_detail::CanonicalDistinctValue(l[i]),
            relational_detail::CanonicalDistinctValue(r[i]))) {
      return false;
    }
  }
  return true;
}

// Whether a row of the first input equals one of a later input, as IN and
// EXISTS decide it: text folds per pair, and und:ci against explicit binary is
// an error unless another column already differs.
StatusOr<bool> SetRowsMatch(const Row& l, const Row& r, size_t cols) {
  Status failure = Status::kSuccess;
  for (size_t i = 0; i < cols; ++i) {
    const StatusOr<Value> same =
        TryEvaluateBinary(BinaryOperation::kIsNotDistinctFrom, l[i], r[i]);
    if (!same.HasValue()) {
      if (failure.ok()) {
        failure = same.GetStatus();
      }
    } else if (!same.Value().Truthy()) {
      return false;
    }
  }
  RETURN_IF_FAIL(failure);
  return true;
}

// Rows that can match under some collation share a hash, so neither a hash
// chain nor a spill partition ever separates them.
struct SetRowPrefixHash {
  size_t cols{0};
  static uint64_t Integer(int64_t value) {
    return SplitMix64(static_cast<uint64_t>(value));
  }

  // The group index can use a lossless integer tuple in its existing hash
  // word. Column types are fixed within the table (widening drains it).
  // Leave negative bit patterns, NULL and oversized fields to full equality.
  static constexpr uint64_t kExact = uint64_t{1} << 63;
  template <typename Read>
  static uint64_t Pack(size_t width, Read read) {
    if (!width || width > 63) return 0;
    const unsigned bits = 63 / width;
    uint64_t packed = 0;
    for (size_t i = 0; i < width; ++i) {
      const uint64_t value = read(i);
      if (value >> bits) return 0;
      packed = (packed << bits) | value;
    }
    return kExact | packed;
  }

  uint64_t GroupKey(const Row& row) const {
    const auto packed = Pack(cols, [&](size_t i) -> int64_t {
      const auto& v = row[i];
      return v.type == ValueType::kInt64 || v.type == ValueType::kDate ||
                     v.type == ValueType::kTime
                 ? v.value.int_value
                 : -1;
    });
    return packed ? packed : ((*this)(row) & ~kExact);
  }

  static uint64_t HashIntegers(std::span<const TileColumnView> keys,
                               uint32_t phys_row) {
    const auto is_null = [phys_row](const TileColumnView& k) noexcept {
      return phys_row == kNullRowIndex || k.IsNullPhysical(phys_row);
    };
    const auto packed = Pack(keys.size(), [&](size_t i) {
      return is_null(keys[i]) ? int64_t{-1}
                              : tile_detail::ReadIntPhysical(keys[i], phys_row);
    });
    if (packed) return packed;
    uint64_t seed = keys.size();
    for (const auto& key : keys) {
      seed = HashCombine64(
          seed, is_null(key)
                    ? std::hash<Value>{}(Value())
                    : Integer(tile_detail::ReadIntPhysical(key, phys_row)));
    }
    return seed & ~kExact;
  }

  size_t operator()(const Row& row) const {
    uint64_t seed = cols;
    for (size_t i = 0; i < cols && i < row.Count(); ++i) {
      const Value& v = row[i];
      if (v.type == ValueType::kInt64 || v.type == ValueType::kDate ||
          v.type == ValueType::kTime) {
        seed = HashCombine64(seed, Integer(v.value.int_value));
        continue;
      }
      if (v.type == ValueType::kStruct || v.type == ValueType::kArray) {
        seed = HashCombine64(seed, std::hash<Value>{}(FoldAllText(v)));
        continue;
      }
      const bool text = v.type == ValueType::kVarChar && !v.IsJson();
      seed = HashCombine64(seed,
                           text ? HashFoldedForCollation(v.value.varchar_value)
                                : std::hash<Value>{}(v));
    }
    return static_cast<size_t>(seed);
  }
};

std::unique_ptr<RecursivePartitioner> MakeSetOpPartitioner(PipelineContext* ctx,
                                                           size_t budget,
                                                           size_t width) {
  SetRowPrefixHash hasher{.cols = width};
  return std::make_unique<RecursivePartitioner>(
      RecursivePartitioner::Options{.spill_store = &ctx->spill_store,
                                    .memory_budget_bytes = budget,
                                    .grant = &ctx->grant},
      [hasher](const Row& r) -> uint64_t { return hasher(r); });
}

void DumpSetOpExplainRefs(std::ostream& out, int indent,
                          const std::vector<OocSetOpExplainRef>& refs,
                          bool r17_group_agg = false) {
  out << Pad(indent) << "SetOperation";
  if (r17_group_agg) out << " [r17_group_agg=true]";
  out << "\n";
  for (const auto& ref : refs) {
    if (auto locked = ref.source.lock()) {
      locked->DumpExplain(out, indent + 2);
    } else {
      WriteIndentedLines(out, indent + 2, ref.fallback_explain);
    }
  }
}

// DISTINCT union needs one presence bit per key. DISTINCT difference
// distinguishes the first input from the union of all later inputs. Keep
// this same tag domain in memory, in spill records and in skew handling.
size_t SetCountSlots(SetOperationKind op, size_t sources) {
  if (op == SetOperationKind::kUnion) return std::min(sources, size_t{1});
  if (op == SetOperationKind::kExcept) return std::min(sources, size_t{2});
  return sources;
}

uint64_t ComputeSetOpEmitCount(SetOperationKind op,
                               std::span<const uint64_t> counts) {
  if (op == SetOperationKind::kUnion) {
    return std::ranges::any_of(counts, [](uint64_t c) { return c > 0; }) ? 1
                                                                         : 0;
  }
  const uint64_t first = counts.empty() ? 0 : counts[0];
  if (op == SetOperationKind::kIntersect ||
      op == SetOperationKind::kIntersectAll) {
    uint64_t m = first;
    for (size_t s = 1; s < counts.size(); ++s) {
      m = std::min(m, counts[s]);
    }
    return op == SetOperationKind::kIntersect ? (m > 0 ? 1 : 0) : m;
  }
  uint64_t sub = 0;
  constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
  for (size_t s = 1; s < counts.size(); ++s) {
    sub = counts[s] > kMaxU64 - sub ? kMaxU64 : sub + counts[s];
  }
  if (op == SetOperationKind::kExcept) {
    return (first > 0 && sub == 0) ? 1 : 0;
  }
  return first > sub ? (first - sub) : 0;
}

Status AppendRowCopiesToVec(std::vector<Row>& dst, Row& row, uint64_t emit_n,
                            const char* oom, const char* big) {
  const auto extra = static_cast<size_t>(emit_n - 1);
  return RunAllocSafe(
      [&]() {
        ReserveGeometric(dst, static_cast<size_t>(emit_n));
        for (size_t i = 0; i < extra; ++i) {
          dst.push_back(row);
        }
        dst.push_back(std::move(row));
      },
      oom, StatusCode::kMemoryLimitExceeded, big);
}

struct SetOpGroupEntry {
  Row row;
  // A union needs one presence counter, and binary set operations need
  // at most two. Wider inputs use the same counters in external storage.
  static constexpr size_t kInline = 2;
  std::array<uint64_t, kInline> local{};
  std::unique_ptr<uint64_t[]> external;

  std::span<uint64_t> Counts(size_t width) {
    return {external ? external.get() : local.data(), width};
  }
};

// Compact flat open-addressed group index (`OOC-04(h)`).
struct SetOpGroupTable {
  static constexpr uint32_t kEmpty = std::numeric_limits<uint32_t>::max();
  size_t width{0};
  size_t num_sources{0};
  SetRowPrefixHash hasher;
  std::vector<uint32_t> slots;
  std::vector<uint64_t> hashes;
  std::vector<SetOpGroupEntry> entries;
  // Two entries share a hash, so they may match each other.
  bool has_siblings{false};

  SetOpGroupTable(size_t w, size_t n_src)
      : width(w), num_sources(n_src), hasher{.cols = w} {}

  void Reset() noexcept {
    FreeVec(slots);
    FreeVec(hashes);
    FreeVec(entries);
    has_siblings = false;
  }

  static size_t Bucket(uint64_t key, size_t mask) {
    return (key & SetRowPrefixHash::kExact ? SplitMix64(key) : key) & mask;
  }

  static size_t FindEmpty(const std::vector<uint32_t>& s,
                          uint64_t hash) noexcept {
    const size_t mask = s.size() - 1;
    size_t pos = Bucket(hash, mask);
    while (s[pos] != kEmpty) {
      pos = (pos + 1) & mask;
    }
    return pos;
  }

  struct Probe {
    uint64_t hash;
    size_t vacant = 0;
    bool sibling = false;
  };

  template <typename Matches>
  bool Accumulate(Probe& probe, size_t src_idx, Matches matches) {
    if (slots.empty()) return false;
    const size_t mask = slots.size() - 1;
    const uint64_t hash = probe.hash;
    size_t pos = Bucket(hash, mask);
    for (; slots[pos] != kEmpty; pos = (pos + 1) & mask) {
      const uint32_t idx = slots[pos];
      if (hashes[idx] == hash) {
        if ((hash & SetRowPrefixHash::kExact) || matches(entries[idx].row)) {
          ++entries[idx].Counts(num_sources)[src_idx];
          return true;
        }
        probe.sibling = true;
      }
    }
    probe.vacant = pos;
    return false;
  }

  // Grant denial leaves the row intact for the spill transition.
  StatusOr<bool> AddRow(Row&& row, size_t src_idx, size_t budget,
                        OptCache& opt_cache, size_t* charged,
                        std::optional<Probe> probed = std::nullopt,
                        size_t* needed_add = nullptr) {
    Probe probe = probed ? *probed : Probe{hasher.GroupKey(row)};
    const uint64_t hash = probe.hash;
    if (!probed && Accumulate(probe, src_idx, [&](const Row& stored) {
          return SameSetRow(stored, row, width);
        }))
      return true;
    const size_t cur_cap = slots.size();
    const size_t new_cap =
        (cur_cap == 0 || (entries.size() + 1) * 10 >= cur_cap * 7)
            ? std::max<size_t>(16, cur_cap * 2)
            : cur_cap;
    const size_t add = ((new_cap - cur_cap) * sizeof(uint32_t)) +
                       VecGrowthBytes(hashes) + VecGrowthBytes(entries) +
                       (num_sources > SetOpGroupEntry::kInline
                            ? num_sources * sizeof(uint64_t) + 16
                            : 0) +
                       EstimateRowMemoryBytes(row);
    BatchCache* cache = opt_cache.has_value() ? &*opt_cache : nullptr;
    if (WillAddExceed(*charged, add, budget) ||
        (cache != nullptr && !cache->Reserve(add))) {
      if (needed_add != nullptr) {
        *needed_add = add;
      }
      return false;
    }
    auto release = [&]() {
      if (cache != nullptr && add > 0) {
        cache->Release(add);
      }
    };
    if (entries.size() >= kEmpty) {
      release();
      return StatusError(StatusCode::kTooBigData,
                         "set op group table overflow");
    }
    const auto new_idx = static_cast<uint32_t>(entries.size());
    RETURN_IF_FAIL(RunAllocSafeWithRollback(
        [&]() {
          SetOpGroupEntry entry;
          if (num_sources > SetOpGroupEntry::kInline)
            entry.external = std::make_unique<uint64_t[]>(num_sources);
          if (src_idx < num_sources) ++entry.Counts(num_sources)[src_idx];
          if (new_cap != cur_cap) {
            std::vector<uint32_t> ns(new_cap, kEmpty);
            for (size_t i = 0; i < hashes.size(); ++i) {
              ns[FindEmpty(ns, hashes[i])] = static_cast<uint32_t>(i);
            }
            slots.swap(ns);
          }
          ReserveGeometric(hashes, 1);
          ReserveGeometric(entries, 1);
          hashes.push_back(hash);
          entry.row = std::move(row);
          entries.push_back(std::move(entry));
          // Only a rehash invalidates the vacant slot from the lookup.
          slots[new_cap == cur_cap ? probe.vacant : FindEmpty(slots, hash)] =
              new_idx;
          has_siblings |= probe.sibling;
        },
        [&]() {
          hashes.resize(std::min<size_t>(hashes.size(), new_idx));
          entries.resize(std::min<size_t>(entries.size(), new_idx));
          release();
        },
        "set op group alloc failed", StatusCode::kMemoryLimitExceeded,
        "set op group table too large"));
    *charged += add;
    return true;
  }
};

// Rewrites the counts of entries that share a hash so that
// ComputeSetOpEmitCount yields the rows each of them emits. EXCEPT and
// INTERSECT keep the first-input rows that no / some later row matches, which
// is what their anti / semi join form computes; the ALL variants cancel
// matching rows one for one, identical ones first. DISTINCT operations then
// emit one row per DISTINCT peer, represented by the first of `entries`.
Status ResolveSetSiblings(const PipelineContext* ctx, SetOperationKind op,
                          size_t width, size_t num_sources,
                          std::span<SetOpGroupEntry* const> entries) {
  const size_t n = entries.size();
  const bool all = op == SetOperationKind::kIntersectAll ||
                   op == SetOperationKind::kExceptAll;
  const bool except =
      op == SetOperationKind::kExcept || op == SetOperationKind::kExceptAll;
  size_t iter = 0;
  return RunAllocSafe(
      [&]() -> Status {
        std::vector<std::string> tags(n);
        for (size_t i = 0; i < n; ++i) {
          for (size_t c = 0; c < width; ++c) {
            AppendTextTags(entries[i]->row[c], &tags[i]);
          }
        }
        // Entries with the same collations differ in their text.
        if (std::ranges::all_of(
                tags, [&](const std::string& t) { return t == tags[0]; })) {
          return Status::kSuccess;
        }
        if (op != SetOperationKind::kUnion) {
          // Cancelling must not depend on the order entries were met in.
          std::vector<size_t> order(n);
          std::iota(order.begin(), order.end(), size_t{0});
          if (all) {
            std::vector<std::string> images = tags;
            for (size_t i = 0; i < n; ++i) {
              for (size_t c = 0; c < width; ++c) {
                ASSIGN_OR_RETURN(std::string, image,
                                 relational_detail::CanonicalDistinctValue(
                                     entries[i]->row[c])
                                     .TryEncodeMemcomparableFormat());
                images[i] += image;
              }
            }
            std::ranges::sort(
                order, {}, [&](size_t i) -> const auto& { return images[i]; });
          }
          // matched[i * num_sources + s]: rows of input s that entry i meets.
          std::vector<uint64_t> matched(n * num_sources, 0);
          std::vector<uint64_t> need(n), left(n);
          for (size_t s = 1; s < num_sources; ++s) {
            for (size_t i = 0; i < n; ++i) {
              const auto counts = entries[i]->Counts(num_sources);
              left[i] = counts[s];
              if (s == 1 || !except) {
                need[i] = counts[0];
              }
            }
            const auto meet = [&](size_t i, size_t j) {
              const uint64_t take = std::min(need[i], left[j]);
              matched[(i * num_sources) + s] += take;
              if (all) {
                need[i] -= take;
                left[j] -= take;
              } else if (take > 0) {
                need[i] = 0;  // One match settles IN.
              }
            };
            for (size_t i = 0; i < n; ++i) {
              meet(i, i);
            }
            for (const size_t i : order) {
              for (const size_t j : order) {
                RETURN_IF_FAIL(PollCancel(ctx, iter));
                if (need[i] == 0 || left[j] == 0 || tags[i] == tags[j]) {
                  continue;
                }
                ASSIGN_OR_RETURN(
                    bool, same,
                    SetRowsMatch(entries[i]->row, entries[j]->row, width));
                if (same) {
                  meet(i, j);
                }
              }
            }
          }
          for (size_t i = 0; i < n; ++i) {
            const auto counts = entries[i]->Counts(num_sources);
            for (size_t s = 1; s < num_sources; ++s) {
              counts[s] = matched[(i * num_sources) + s];
            }
          }
        }
        if (all) {
          return Status::kSuccess;
        }
        for (size_t i = 0; i < n; ++i) {
          if (ComputeSetOpEmitCount(op, entries[i]->Counts(num_sources)) == 0) {
            continue;
          }
          for (size_t j = i + 1; j < n; ++j) {
            RETURN_IF_FAIL(PollCancel(ctx, iter));
            if (tags[i] != tags[j] &&
                SameDistinctRow(entries[i]->row, entries[j]->row, width)) {
              std::ranges::fill(entries[j]->Counts(num_sources), 0);
            }
          }
        }
        return Status::kSuccess;
      },
      "set op sibling alloc failed", StatusCode::kMemoryLimitExceeded,
      "set op sibling groups too large");
}

Status ResolveGroupSiblings(const PipelineContext* ctx, SetOperationKind op,
                            SetOpGroupTable& groups) {
  if (!groups.has_siblings) {
    return Status::kSuccess;
  }
  std::vector<SetOpGroupEntry*> siblings;
  const size_t mask = groups.slots.size() - 1;
  size_t iter = 0;
  for (uint32_t i = 0; i < groups.entries.size(); ++i) {
    const uint64_t hash = groups.hashes[i];
    if ((hash & SetRowPrefixHash::kExact) != 0) {
      continue;
    }
    siblings.clear();
    // Entry i leads the siblings if it was inserted first; rehashing keeps
    // that order within a chain.
    for (size_t pos = SetOpGroupTable::Bucket(hash, mask);
         groups.slots[pos] != SetOpGroupTable::kEmpty; pos = (pos + 1) & mask) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      const uint32_t idx = groups.slots[pos];
      if (groups.hashes[idx] != hash) {
        continue;
      }
      if (idx < i) {
        break;
      }
      RETURN_IF_FAIL(
          RunAllocSafe([&]() { siblings.push_back(&groups.entries[idx]); }));
    }
    if (siblings.size() > 1) {
      RETURN_IF_FAIL(ResolveSetSiblings(ctx, op, groups.width,
                                        groups.num_sources, siblings));
    }
  }
  groups.has_siblings = false;
  return Status::kSuccess;
}

Status EmitGroupEntries(PipelineContext* ctx, SetOperationKind op,
                        SetOpGroupTable& groups, size_t budget, OptCache& cache,
                        size_t base_res, size_t& charged,
                        std::vector<Row>& ready, StorePtr* store_out,
                        bool* overflow) {
  size_t iter = 0, ready_bytes = 0;
  const size_t ready_cap = budget > 0 ? budget : kMaxSize;
  const bool spill = store_out != nullptr;
  RETURN_IF_FAIL(ResolveGroupSiblings(ctx, op, groups));
  for (SetOpGroupEntry& e : groups.entries) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    const uint64_t n = ComputeSetOpEmitCount(op, e.Counts(groups.num_sources));
    e.external.reset();
    if (n == 0) {
      continue;
    }
    if (!spill || *store_out == nullptr) {
      const size_t kb = EstimateRowMemoryBytes(e.row) + 16;
      const size_t vd = VecGrowthBytes(ready);
      const bool ovf = n > ready_cap / kb;
      const size_t add = ovf ? 0 : static_cast<size_t>(n) * kb;
      bool do_spill = ovf || WillAddExceed(ready_bytes, add, budget) ||
                      (!spill && budget > 0 && vd > budget);
      const size_t need =
          base_res + ready_bytes +
          (ovf ? 0 : ((spill ? add : static_cast<size_t>(n - 1) * kb) + vd));
      if (!do_spill && cache.has_value() && need > charged) {
        if (cache->Reserve(need - charged)) {
          charged = need;
        } else {
          do_spill = true;
        }
      }
      if (!do_spill) {
        RETURN_IF_FAIL(AppendRowCopiesToVec(
            ready, e.row, n, "set op alloc failed", "set op output too large"));
        ready_bytes += add;
        continue;
      }
      if (!spill) {
        *overflow = true;
        return Status::kSuccess;
      }
      *store_out = std::make_unique<SpillableStore>(
          SpillableStore::Options{.spill_store = &ctx->spill_store,
                                  .memory_budget_bytes = budget,
                                  .grant = &ctx->grant,
                                  .force_spill = true});
      for (Row& rr : ready) {
        RETURN_IF_FAIL((*store_out)->AppendRow(rr));
      }
      FreeVec(ready);
      // The unconsumed entries still own their rows and reservations.
      ready_bytes = 0;
    }
    for (uint64_t i = 0; i < n; ++i) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      RETURN_IF_FAIL((*store_out)->AppendRow(e.row));
    }
  }
  groups.Reset();
  if (spill && *store_out != nullptr) {
    ReleaseCache(cache);
    RETURN_IF_FAIL((*store_out)->Seal());
    RETURN_IF_FAIL((*store_out)->ResetCursor());
  } else if (cache.has_value() && charged > ready_bytes) {
    cache->Release(charged - ready_bytes);
  }
  if (spill) {
    charged = 0;
  }
  return Status::kSuccess;
}

}  // namespace

class OocSetOpOutputSource final : public PipelineSource {
 public:
  OocSetOpOutputSource(SetOperationKind op, Schema output_schema,
                       size_t num_sources, size_t width, TypeVec common_types,
                       SpillStore* store,
                       std::optional<PartitionLeafSet> leaves,
                       std::vector<Row> ready_rows, StorePtr ready_store,
                       size_t budget_bytes, std::optional<ConsumerGuard> guard,
                       OptCache grant_cache,
                       std::vector<OocSetOpExplainRef> explain_srcs)
      : op_(op),
        output_schema_(std::move(output_schema)),
        num_sources_(num_sources),
        width_(width),
        common_types_(std::move(common_types)),
        store_(store),
        leaves_(std::move(leaves)),
        ready_rows_(std::move(ready_rows)),
        ready_store_(std::move(ready_store)),
        budget_bytes_(
            budget_bytes > 0 ? std::max<size_t>(kMinBudget, budget_bytes) : 0),
        guard_(std::move(guard)),
        grant_cache_(std::move(grant_cache)),
        explain_srcs_(std::move(explain_srcs)) {}

  struct LaneKey {
    explicit LaneKey() = default;
  };
  OocSetOpOutputSource(LaneKey /*key*/, OocSetOpOutputSource& parent,
                       size_t lane_budget)
      : op_(parent.op_),
        output_schema_(parent.output_schema_),
        num_sources_(parent.num_sources_),
        width_(parent.width_),
        common_types_(parent.common_types_),
        store_(parent.store_),
        budget_bytes_(
            lane_budget > 0 ? std::max<size_t>(kMinBudget, lane_budget) : 0),
        parent_(&parent) {}

  ~OocSetOpOutputSource() override {
    if (parallel_ != nullptr) {
      for (size_t w = 0; w < parallel_->lanes.size(); ++w) {
        ReleaseParallelWorker(w);
      }
      parallel_.reset();
    }
    ReleaseOwnResources();
  }

  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    if (parent_ != nullptr || parallel_ != nullptr || ready_store_ != nullptr ||
        skew_sorter_ != nullptr) {
      return false;
    }
    if (leaves_.has_value()) {
      return leaf_idx_ == 0 && ready_rows_.empty() &&
             leaves_->leaves.size() > 1;
    }
    return ready_cursor_ == 0 && ready_rows_.size() > kDefaultVectorSize;
  }

  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return SupportsParallelPull();
  }

  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    if (parent_ == nullptr && !leaves_.has_value() && ready_store_ == nullptr &&
        skew_sorter_ == nullptr && ready_cursor_ <= ready_rows_.size()) {
      return static_cast<uint64_t>(ready_rows_.size() - ready_cursor_);
    }
    return std::nullopt;
  }

  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* /*ctx*/) override {
    if (!SupportsParallelPull()) {
      return size_t{1};
    }
    if (leaves_.has_value()) {
      return leaves_->leaves.size();
    }
    return (ready_rows_.size() + kDefaultVectorSize - 1U) / kDefaultVectorSize;
  }

  Status Open(PipelineContext* /*ctx*/) override {
    if (parallel_ != nullptr) {
      return InvalidArg(
          "OocSetOpOutputSource is already open for parallel pull");
    }
    return Status::kSuccess;
  }

  Status OpenParallel(PipelineContext* /*ctx*/, size_t worker_count) override {
    if (!SupportsParallelPull()) {
      return InvalidArg("OocSetOpOutputSource cannot pull in parallel");
    }
    const size_t max_lanes =
        leaves_.has_value() ? leaves_->leaves.size()
                            : (ready_rows_.size() + kDefaultVectorSize - 1U) /
                                  kDefaultVectorSize;
    const size_t lane_count =
        std::min(std::max<size_t>(1, worker_count), max_lanes);
    const size_t lane_budget =
        budget_bytes_ == 0
            ? 0
            : std::max<size_t>(kMinBudget, budget_bytes_ / lane_count);
    return RunAllocSafe(
        [&]() -> Status {
          auto pull = std::make_unique<ParallelPull>();
          pull->released = std::make_unique<std::atomic<uint8_t>[]>(lane_count);
          for (size_t i = 0; i < lane_count; ++i) {
            pull->released[i].store(0, std::memory_order_relaxed);
          }
          pull->lanes.reserve(lane_count);
          for (size_t i = 0; i < lane_count; ++i) {
            pull->lanes.push_back(std::make_unique<OocSetOpOutputSource>(
                LaneKey{}, *this, lane_budget));
          }
          parallel_ = std::move(pull);
          return Status::kSuccess;
        },
        "set op parallel pull alloc failed");
  }

  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (parallel_ == nullptr) {
      return InvalidArg("OocSetOpOutputSource parallel pull is not open");
    }
    ParallelPull& pull = *parallel_;
    if (worker_id >= pull.lanes.size() ||
        pull.released[worker_id].load(std::memory_order_acquire) != 0 ||
        pull.lanes[worker_id] == nullptr) {
      return false;
    }
    if (pull.failed.load(std::memory_order_acquire)) {
      ReleaseParallelWorker(worker_id);
      return false;
    }
    OocSetOpOutputSource* lane = pull.lanes[worker_id].get();
    StatusOr<bool> got =
        leaves_.has_value()
            ? lane->NextTile(ctx, arena, out, max_rows)
            : NextReadySliceTile(ctx, lane, arena, out, max_rows);
    if (!got.HasValue()) {
      // The runner reclaims memory and retries kMemoryLimitExceeded; keep the
      // lane and its claimed leaf/slice intact without poisoning `failed`.
      if (got.GetStatus().GetCode() != StatusCode::kMemoryLimitExceeded) {
        pull.failed.store(true, std::memory_order_release);
        ReleaseParallelWorker(worker_id);
      }
      return got;
    }
    if (!got.Value()) {
      // Wrappers do not forward ReleaseParallelWorker; self-release on EOF.
      ReleaseParallelWorker(worker_id);
    }
    return got;
  }

  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (parallel_ == nullptr || worker_id >= parallel_->lanes.size()) {
      return;
    }
    ParallelPull& pull = *parallel_;
    if (pull.released[worker_id].exchange(1, std::memory_order_acq_rel) != 0) {
      return;
    }
    if (OocSetOpOutputSource* lane = pull.lanes[worker_id].get()) {
      lane->ReleaseOwnResources();
      FinishLaneClaim(lane);
      pull.lanes[worker_id].reset();
    }
    if (pull.finished.fetch_add(1, std::memory_order_acq_rel) + 1 ==
        pull.lanes.size()) {
      // Every lane is destroyed before dropping parent leaves/rows/guard_.
      ReleaseOwnResources();
    }
  }

  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (max_rows == 0) {
      return false;
    }
    if (!pending_out_.Empty()) {
      ASSIGN_OR_RETURN(
          size_t, committed,
          pending_out_.Flush(arena, out, max_rows, &output_schema_));
      return committed > 0;
    }
    const uint32_t cap = ClampTileRows(max_rows);
    RETURN_IF_FAIL(pending_out_.Reserve(cap));
    size_t iter = 0;
    while (pending_out_.Size() < cap) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      if (ready_cursor_ < ready_rows_.size()) {
        while (pending_out_.Size() < cap &&
               ready_cursor_ < ready_rows_.size()) {
          RETURN_IF_FAIL(
              pending_out_.Push(std::move(ready_rows_[ready_cursor_++])));
        }
        if (ready_cursor_ >= ready_rows_.size()) {
          FreeVec(ready_rows_);
          ready_cursor_ = 0;
          ReleaseCache(grant_cache_);
        }
        continue;
      }
      if (ready_store_ != nullptr) {
        while (pending_out_.Size() < cap) {
          if (ready_store_row_idx_ >= ready_store_tile_.Size()) {
            ready_store_tile_.Reset();
            if (ctx != nullptr && ctx->grant.SpillRequested()) {
              ready_store_arena_.ReleaseAll();
            } else {
              ready_store_arena_.Reset();
            }
            ready_store_row_idx_ = 0;
            StatusOr<bool> got_or =
                ready_store_->NextTile(ready_store_arena_, &ready_store_tile_);
            if (!got_or.HasValue()) {
              ready_store_tile_.Reset();
              ready_store_arena_.ReleaseAll();
              return got_or.GetStatus();
            }
            if (!got_or.Value() || ready_store_tile_.Empty()) {
              ready_store_tile_.Reset();
              ready_store_arena_.ReleaseAll();
              ready_store_.reset();
              break;
            }
          }
          RETURN_IF_FAIL(pending_out_.Push(
              ready_store_tile_.RowAt(ready_store_row_idx_),
              ready_store_tile_.PositionAt(ready_store_row_idx_)));
          ++ready_store_row_idx_;
        }
        if (ready_store_ != nullptr || !pending_out_.Empty()) {
          continue;
        }
      }
      if (skew_emit_idx_ < skew_emits_.size()) {
        uint64_t& left = skew_emits_[skew_emit_idx_];
        while (left > 0 && pending_out_.Size() < cap) {
          RETURN_IF_FAIL(pending_out_.Push(skew_group_[skew_emit_idx_].row));
          --left;
        }
        if (left == 0 && ++skew_emit_idx_ == skew_emits_.size()) {
          ClearSkewGroup();
        }
        continue;
      }
      if (skew_sorter_ != nullptr) {
        RETURN_IF_FAIL(PumpSkewSorter(ctx));
        continue;
      }
      const PartitionLeaf* leaf = nullptr;
      if (parent_ != nullptr) {
        if (!claimed_leaf_.has_value()) {
          claimed_leaf_ = parent_->ClaimNextLeaf();
          if (!claimed_leaf_.has_value()) {
            ReleaseCache(grant_cache_, true);
            break;
          }
        }
        leaf = &parent_->leaves_->leaves[*claimed_leaf_];
      } else {
        if (!leaves_.has_value() || leaf_idx_ >= leaves_->leaves.size()) {
          ReleaseCache(grant_cache_, true);
          guard_.reset();
          break;
        }
        leaf = &leaves_->leaves[leaf_idx_];
      }
      bool use_skew = leaf->skew_fallback;
      if (!use_skew) {
        RETURN_IF_FAIL(LoadHashLeaf(ctx, *leaf, &use_skew));
      }
      if (use_skew) {
        RETURN_IF_FAIL(OpenSkewLeaf(ctx, *leaf));
      }
      if (parent_ != nullptr) {
        parent_->FinishLaneClaim(this);
      } else if (leaves_.has_value()) {
        leaves_->DropLeaf(leaf_idx_++);
      }
    }
    if (pending_out_.Empty()) {
      pending_out_.Release();
      return false;
    }
    ASSIGN_OR_RETURN(size_t, committed,
                     pending_out_.Flush(arena, out, max_rows, &output_schema_));
    return committed > 0;
  }

  void DumpExplain(std::ostream& out, int indent) const override {
    DumpSetOpExplainRefs(out, indent, explain_srcs_);
  }

  void Explain(std::ostream& out, int indent) const override {
    DumpExplain(out, indent);
  }

  [[nodiscard]] std::string Describe() const override { return "SetOperation"; }

 private:
  struct ParallelPull {
    std::mutex mu;
    size_t next_leaf{0};
    std::atomic<size_t> next_row{0};
    std::atomic<bool> failed{false};
    std::vector<std::unique_ptr<OocSetOpOutputSource>> lanes;
    std::unique_ptr<std::atomic<uint8_t>[]> released;
    std::atomic<size_t> finished{0};
  };

  void ReleaseOwnResources() noexcept {
    pending_out_.Release();
    ready_store_tile_.Reset();
    ready_store_arena_.ReleaseAll();
    ready_store_.reset();
    skew_sorter_.reset();
    ClearSkewGroup();
    skew_lookahead_.reset();
    skew_images_ = Row();
    FreeVec(skew_text_cols_);
    FreeVec(ready_rows_);
    ready_cursor_ = 0;
    lane_ready_end_ = 0;
    if (leaves_.has_value()) {
      leaves_->DropAll();
      leaves_.reset();
    }
    ReleaseCache(grant_cache_, true);
    guard_.reset();
  }

  std::optional<size_t> ClaimNextLeaf() noexcept {
    std::scoped_lock lock(parallel_->mu);
    if (!leaves_.has_value() ||
        parallel_->next_leaf >= leaves_->leaves.size()) {
      return std::nullopt;
    }
    return parallel_->next_leaf++;
  }

  void FinishLaneClaim(OocSetOpOutputSource* lane) noexcept {
    if (!lane->claimed_leaf_.has_value()) {
      return;
    }
    const size_t idx = *lane->claimed_leaf_;
    lane->claimed_leaf_.reset();
    std::scoped_lock lock(parallel_->mu);
    if (leaves_.has_value()) {
      leaves_->DropLeaf(idx);
    }
  }

  StatusOr<bool> NextReadySliceTile(const PipelineContext* ctx,
                                    OocSetOpOutputSource* lane,
                                    TileArena& arena, TileView* out,
                                    size_t max_rows) {
    if (!lane->pending_out_.Empty()) {
      ASSIGN_OR_RETURN(
          size_t, committed,
          lane->pending_out_.Flush(arena, out, max_rows, &output_schema_));
      return committed > 0;
    }
    const uint32_t cap = ClampTileRows(max_rows);
    RETURN_IF_FAIL(lane->pending_out_.Reserve(cap));
    size_t iter = 0;
    while (lane->pending_out_.Size() < cap) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      if (lane->ready_cursor_ >= lane->lane_ready_end_) {
        const size_t total = ready_rows_.size();
        const size_t begin = parallel_->next_row.fetch_add(
            kDefaultVectorSize, std::memory_order_relaxed);
        if (begin >= total) {
          break;
        }
        lane->ready_cursor_ = begin;
        lane->lane_ready_end_ = std::min(total, begin + kDefaultVectorSize);
      }
      while (lane->pending_out_.Size() < cap &&
             lane->ready_cursor_ < lane->lane_ready_end_) {
        RETURN_IF_FAIL(RunAllocSafe(
            [&]() -> Status {
              Row copy = ready_rows_[lane->ready_cursor_];
              return lane->pending_out_.Push(std::move(copy));
            },
            "set op output row copy alloc failed"));
        ++lane->ready_cursor_;
      }
    }
    if (lane->pending_out_.Empty()) {
      lane->pending_out_.Release();
      return false;
    }
    ASSIGN_OR_RETURN(
        size_t, committed,
        lane->pending_out_.Flush(arena, out, max_rows, &output_schema_));
    return committed > 0;
  }

  Status OpenSkewLeaf(PipelineContext* ctx, const PartitionLeaf& leaf) {
    if (width_ > kMaxSlot + 1) {
      return InvalidArg("set operation sorter key column out of range");
    }
    // Text sorts by its folded image, appended after the source tag, so that
    // rows of any collations that can match each other are adjacent.
    std::vector<OocSortKey> keys;
    keys.reserve(width_);
    skew_text_cols_.clear();
    for (size_t c = 0; c < width_; ++c) {
      const ValueType t =
          c < common_types_.size() ? common_types_[c] : ValueType::kNull;
      const bool text = t == ValueType::kVarChar || t == ValueType::kStruct ||
                        t == ValueType::kArray || t == ValueType::kNull;
      const size_t slot =
          text ? width_ + 1 + skew_text_cols_.size() : static_cast<size_t>(c);
      if (slot > kMaxSlot) {
        return InvalidArg("set operation sorter key column out of range");
      }
      if (text) {
        skew_text_cols_.push_back(c);
      }
      keys.push_back({.column_index = static_cast<slot_t>(slot),
                      .ignore_collation_tags = true});
    }
    // Commit only after ReadLeafRows + Finish succeed (#39349).
    auto sorter = std::make_unique<ExternalSorter>(MakeOocSorterOptions(
        store_, budget_bytes_, ctx != nullptr ? &ctx->grant : nullptr,
        std::move(keys), std::nullopt, true));
    size_t iter = 0;
    struct FoldedImageSink {
      ExternalSorter* sorter;
      const std::vector<size_t>& text_cols;
      size_t width;
      Status AddRow(Row&& row) const {
        if (row.Count() != width + 1) {
          return Corrupt("set operation spill row width mismatch");
        }
        for (const size_t c : text_cols) {
          row.values_.push_back(FoldAllText(row[c]));
        }
        return sorter->AddRow(std::move(row));
      }
    } sink{sorter.get(), skew_text_cols_, width_};
    RETURN_IF_FAIL(ReadCoercedLeafInto(ctx, store_, leaf, width_, common_types_,
                                       &sink, iter));
    RETURN_IF_FAIL(sorter->Finish());
    skew_sorter_ = std::move(sorter);
    ClearSkewGroup();
    skew_images_ = Row();
    skew_lookahead_.reset();
    skew_eof_ = false;
    return Status::kSuccess;
  }

  StatusOr<size_t> RemoveSourceTag(Row* tagged) const {
    if (tagged->Count() == 0 || tagged->Count() - 1 != width_) {
      return Corrupt("set operation spill row width mismatch");
    }
    const Value& tag = tagged->values_.back();
    if (tag.type != ValueType::kInt64 || tag.value.int_value < 0 ||
        std::cmp_greater_equal(tag.value.int_value, num_sources_)) {
      return Corrupt("set operation spill row has an invalid source tag");
    }
    const auto source = static_cast<size_t>(tag.value.int_value);
    tagged->values_.pop_back();
    return source;
  }

  void ClearSkewGroup() noexcept {
    FreeVec(skew_group_);
    FreeVec(skew_emits_);
    skew_emit_idx_ = 0;
    skew_group_bytes_ = 0;
    if (grant_cache_.has_value() && skew_group_reserved_ > 0) {
      grant_cache_->Release(skew_group_reserved_);
    }
    skew_group_reserved_ = 0;
  }

  // Adds a row to the group of rows whose text folds alike.
  Status AddSkewRow(Row row, size_t src_idx) {
    for (SetOpGroupEntry& e : skew_group_) {
      if (SameSetRow(e.row, row, width_)) {
        ++e.Counts(num_sources_)[src_idx];
        return Status::kSuccess;
      }
    }
    // One operator budget is the floor that lets a denied grant progress.
    const size_t add = EstimateRowMemoryBytes(row) + sizeof(SetOpGroupEntry) +
                       (num_sources_ * sizeof(uint64_t));
    if (!skew_group_.empty()) {
      if (grant_cache_.has_value() && grant_cache_->Reserve(add)) {
        skew_group_reserved_ += add;
      } else if (WillAddExceed(skew_group_bytes_, add, budget_bytes_)) {
        return StatusError(StatusCode::kMemoryLimitExceeded,
                           "set operation skew group exceeds its budget");
      } else {
        skew_group_bytes_ += add;
      }
    }
    return RunAllocSafe(
        [&]() {
          SetOpGroupEntry entry;
          if (num_sources_ > SetOpGroupEntry::kInline) {
            entry.external = std::make_unique<uint64_t[]>(num_sources_);
          }
          ++entry.Counts(num_sources_)[src_idx];
          entry.row = std::move(row);
          skew_group_.push_back(std::move(entry));
        },
        "set op skew group alloc failed");
  }

  // Splits the folded images off a sorted row.
  Status SplitSkewRow(Row* tagged, size_t* src_idx, Row* images) const {
    const size_t base = width_ + 1;
    if (tagged->Count() != base + skew_text_cols_.size()) {
      return Corrupt("set operation spill row width mismatch");
    }
    const auto tail =
        tagged->values_.begin() + static_cast<std::ptrdiff_t>(base);
    images->values_.assign(std::make_move_iterator(tail),
                           std::make_move_iterator(tagged->values_.end()));
    tagged->values_.erase(tail, tagged->values_.end());
    ASSIGN_OR_RETURN(size_t, source, RemoveSourceTag(tagged));
    *src_idx = source;
    return Status::kSuccess;
  }

  [[nodiscard]] bool SameSkewGroup(const Row& row, const Row& images) const {
    const Row& head = skew_group_.front().row;
    size_t next_text = 0;
    for (size_t c = 0; c < width_; ++c) {
      const bool text =
          next_text < skew_text_cols_.size() && skew_text_cols_[next_text] == c;
      const Value& a = text ? skew_images_[next_text] : head[c];
      const Value& b = text ? images[next_text] : row[c];
      next_text += text ? 1 : 0;
      if (!relational_detail::DistinctValueEqual{}(a, b)) {
        return false;
      }
    }
    return true;
  }

  // Collects the next group and resolves what each of its entries emits.
  Status PumpSkewSorter(const PipelineContext* ctx) {
    if (skew_lookahead_.has_value()) {
      RETURN_IF_FAIL(
          AddSkewRow(std::move(*skew_lookahead_), skew_lookahead_src_));
      skew_lookahead_.reset();
    }
    Row tagged, images;
    size_t iter = 0;
    while (!skew_eof_) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      ASSIGN_OR_RETURN(bool, got, skew_sorter_->NextRow(&tagged));
      if (!got) {
        skew_eof_ = true;
        break;
      }
      size_t src_idx = 0;
      RETURN_IF_FAIL(SplitSkewRow(&tagged, &src_idx, &images));
      if (skew_group_.empty()) {
        skew_images_ = std::move(images);
      } else if (!SameSkewGroup(tagged, images)) {
        skew_images_ = std::move(images);
        skew_lookahead_ = std::move(tagged);
        skew_lookahead_src_ = src_idx;
        break;
      }
      RETURN_IF_FAIL(AddSkewRow(std::move(tagged), src_idx));
    }
    if (skew_group_.empty()) {
      skew_sorter_.reset();
      return Status::kSuccess;
    }
    if (skew_group_.size() > 1) {
      std::vector<SetOpGroupEntry*> siblings;
      RETURN_IF_FAIL(RunAllocSafe([&]() {
        siblings.reserve(skew_group_.size());
        for (SetOpGroupEntry& e : skew_group_) {
          siblings.push_back(&e);
        }
      }));
      RETURN_IF_FAIL(
          ResolveSetSiblings(ctx, op_, width_, num_sources_, siblings));
    }
    return RunAllocSafe([&]() {
      skew_emits_.reserve(skew_group_.size());
      for (SetOpGroupEntry& e : skew_group_) {
        skew_emits_.push_back(
            ComputeSetOpEmitCount(op_, e.Counts(num_sources_)));
      }
    });
  }

  Status LoadHashLeaf(PipelineContext* ctx, const PartitionLeaf& leaf,
                      bool* fell_back_to_skew) {
    *fell_back_to_skew = false;
    if (!grant_cache_.has_value() && ctx != nullptr) {
      grant_cache_.emplace(&ctx->grant,
                           ComputeOocGrantRefillBytes(budget_bytes_));
    }
    SetOpGroupTable groups(width_, num_sources_);
    ScopeExit cleanup([&]() {
      FreeVec(ready_rows_);
      groups.Reset();
      ReleaseCache(grant_cache_);
    });
    auto fallback_skew = [&]() {
      *fell_back_to_skew = true;
      return Status::kSuccess;
    };
    size_t leaf_reserved = 0;
    bool grant_exhausted = false;
    size_t iter = 0;
    const Status read_st = RecursivePartitioner::ReadLeafRows(
        store_, leaf, [&](Row&& tagged) -> Status {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          ASSIGN_OR_RETURN(size_t, src_idx, RemoveSourceTag(&tagged));
          if (!common_types_.empty()) {
            RETURN_IF_FAIL(CoerceValuesToTypes(tagged.values_, common_types_));
          }
          ASSIGN_OR_RETURN(bool, ok,
                           groups.AddRow(std::move(tagged), src_idx, 0,
                                         grant_cache_, &leaf_reserved));
          if (!ok) {
            grant_exhausted = true;
            return StatusError(StatusCode::kMemoryLimitExceeded,
                               "set operation leaf grant exhausted");
          }
          return Status::kSuccess;
        });
    if (grant_exhausted) {
      return fallback_skew();
    }
    RETURN_IF_FAIL(read_st);
    ready_rows_.clear();
    ready_cursor_ = 0;
    size_t charged = leaf_reserved;
    bool overflow = false;
    RETURN_IF_FAIL(EmitGroupEntries(ctx, op_, groups, budget_bytes_,
                                    grant_cache_, leaf_reserved, charged,
                                    ready_rows_, nullptr, &overflow));
    if (overflow) {
      return fallback_skew();
    }
    cleanup.Release();
    return Status::kSuccess;
  }

  SetOperationKind op_;
  Schema output_schema_;
  size_t num_sources_{0};
  size_t width_{0};
  TypeVec common_types_;
  SpillStore* store_{nullptr};
  std::optional<PartitionLeafSet> leaves_;
  std::vector<Row> ready_rows_;
  size_t ready_cursor_{0};
  StorePtr ready_store_;
  TileArena ready_store_arena_{MakePipelineWireArena()};
  TileView ready_store_tile_;
  uint32_t ready_store_row_idx_{0};
  size_t budget_bytes_{0};
  std::optional<ConsumerGuard> guard_;
  OptCache grant_cache_;
  std::vector<OocSetOpExplainRef> explain_srcs_;
  size_t leaf_idx_{0};
  SorterPtr skew_sorter_;
  std::vector<size_t> skew_text_cols_;
  // Rows of one group, one entry per collation, and what each still emits.
  std::vector<SetOpGroupEntry> skew_group_;
  std::vector<uint64_t> skew_emits_;
  size_t skew_emit_idx_{0};
  size_t skew_group_bytes_{0};
  size_t skew_group_reserved_{0};
  // Folded text of `skew_group_`, or of the lookahead row once that is set.
  Row skew_images_;
  bool skew_eof_{false};
  std::optional<Row> skew_lookahead_;
  size_t skew_lookahead_src_{0};
  StagedRowTileBuffer pending_out_;
  OocSetOpOutputSource* parent_{nullptr};
  std::optional<size_t> claimed_leaf_;
  size_t lane_ready_end_{0};
  std::unique_ptr<ParallelPull> parallel_;
};

namespace {

template <typename SchemaAt>
Status InferCommonTypes(size_t input_count, const SchemaAt& schema_at,
                        std::vector<ValueType>* types) {
  if (!types->empty() || input_count == 0) {
    return Status::kSuccess;
  }
  const size_t cols = schema_at(0).ColumnCount();
  for (size_t s = 1; s < input_count; ++s) {
    const size_t sc = schema_at(s).ColumnCount();
    if (cols > 0 && sc > 0 && sc != cols) {
      return InvalidArg(kColCountErr);
    }
  }
  types->resize(cols, ValueType::kNull);
  for (size_t c = 0; c < cols; ++c) {
    ValueType cur = schema_at(0).GetColumn(c).Type();
    for (size_t s = 1; s < input_count; ++s) {
      const Schema& schema = schema_at(s);
      if (c < schema.ColumnCount()) {
        ASSIGN_OR_RETURN(ValueType, unified,
                         CommonSetValueType(cur, schema.GetColumn(c).Type()));
        cur = unified;
      }
    }
    (*types)[c] = cur;
  }
  return Status::kSuccess;
}

// Resolves each column's order-independent `und:ci` flag across input schemas
// (true iff at least one input declares `und:ci` and none declares `binary`,
// falling back to `output_schema` when every input is untagged). When inputs
// declare conflicting collations (`und:ci` and `binary`), clears the
// branch-0-inherited collation on `output_schema` so stamping and all-NULL
// tile metadata never depend on branch order.
template <typename SchemaAt>
void ResolveSetSchemaCollations(size_t input_count, const SchemaAt& schema_at,
                                size_t width, Schema* output_schema,
                                std::vector<bool>* col_has_ci = nullptr) {
  if (col_has_ci != nullptr) {
    col_has_ci->assign(width, false);
  }
  std::vector<uint8_t> cleared;
  bool modified = false;
  for (size_t c = 0; c < width; ++c) {
    SetCollationResolver resolver;
    for (size_t s = 0; s < input_count; ++s) {
      const Schema& schema = schema_at(s);
      if (c < schema.ColumnCount()) {
        resolver.Add(schema.GetColumn(c).GetCollation());
      }
    }
    if (!resolver.any_ci && !resolver.any_bin && output_schema != nullptr &&
        c < output_schema->ColumnCount()) {
      resolver.Add(output_schema->GetColumn(c).GetCollation());
    }
    if (col_has_ci != nullptr) {
      (*col_has_ci)[c] = resolver.Resolve() == Collation::kCaseInsensitive;
    }
    if (resolver.HasConflict() && output_schema != nullptr &&
        c < output_schema->ColumnCount() &&
        output_schema->GetColumn(c).GetCollation() != 0) {
      if (cleared.empty()) {
        cleared.assign(output_schema->ColumnCount(), 0);
      }
      cleared[c] = 1;
      modified = true;
    }
  }
  if (modified) {
    std::vector<Column> cols;
    cols.reserve(output_schema->ColumnCount());
    for (size_t c = 0; c < output_schema->ColumnCount(); ++c) {
      Column col = output_schema->GetColumn(static_cast<slot_t>(c));
      if (cleared[c] != 0) {
        col.SetCollation(0);
      }
      cols.push_back(std::move(col));
    }
    *output_schema = Schema(output_schema->Name(), std::move(cols));
  }
}

}  // namespace

namespace {

bool IsTemporalTextTarget(ValueType t) noexcept {
  return t == ValueType::kDate || t == ValueType::kTimestamp ||
         t == ValueType::kDatetime || t == ValueType::kTime ||
         t == ValueType::kInterval;
}

// Updates `common_types` from one observed tile while enforcing runtime
// compatibility (symmetric numeric widening INT64/UINT64 <-> NUMERIC <->
// DOUBLE, temporal text coercion, and C7-P1-3 STRING vs STRUCT rejection).
Status ObserveAndUpdateDynamicCommonTypes(
    const TileView& batch, std::vector<ValueType>* common_types,
    std::vector<uint8_t>* seen_non_null_varchar) {
  if (common_types->empty()) {
    common_types->resize(batch.ColumnCount(), ValueType::kNull);
  }
  if (batch.ColumnCount() != common_types->size()) {
    return InvalidArg(kColCountErr);
  }
  if (seen_non_null_varchar->size() != common_types->size()) {
    seen_non_null_varchar->assign(common_types->size(), 0);
  }
  auto observe_value_type = [&](size_t c, ValueType bt) -> Status {
    if (bt == ValueType::kNull) {
      return Status::kSuccess;
    }
    ValueType& ct = (*common_types)[c];
    if (ct == ValueType::kNull) {
      ct = bt;
    } else if (ct == bt) {
      // Already aligned.
    } else if ((ct == ValueType::kInt64 && bt == ValueType::kDouble) ||
               (ct == ValueType::kDouble && bt == ValueType::kInt64)) {
      ct = ValueType::kDouble;
    } else if ((ct == ValueType::kInt64 && bt == ValueType::kNumeric) ||
               (ct == ValueType::kNumeric && bt == ValueType::kInt64)) {
      ct = ValueType::kNumeric;
    } else if ((ct == ValueType::kNumeric && bt == ValueType::kDouble) ||
               (ct == ValueType::kDouble && bt == ValueType::kNumeric)) {
      ct = ValueType::kDouble;
    } else if (ct == ValueType::kVarChar && bt == ValueType::kStruct) {
      if ((*seen_non_null_varchar)[c] != 0) {
        return InvalidArg("set operation value cannot be coerced");
      }
      ct = ValueType::kStruct;
    } else if (ct == ValueType::kStruct && bt == ValueType::kVarChar) {
      return InvalidArg("set operation value cannot be coerced");
    } else if (ct == ValueType::kVarChar && IsTemporalTextTarget(bt)) {
      ct = bt;
    } else if (bt == ValueType::kVarChar && IsTemporalTextTarget(ct)) {
      // Keep the temporal target; CoerceTileToSchema validates text rows.
    } else {
      return InvalidArg("set operation value cannot be coerced");
    }
    if (bt == ValueType::kVarChar) {
      (*seen_non_null_varchar)[c] = 1;
    }
    return Status::kSuccess;
  };
  for (size_t c = 0; c < common_types->size(); ++c) {
    const TileColumnView& col = batch.Col(c);
    if (col.IsAllNull() ||
        (col.logical_type == ValueType::kNull && !col.is_heterogeneous)) {
      continue;
    }
    if (!col.is_heterogeneous) {
      if (!col.HasNulls() && !batch.HasSelection()) {
        RETURN_IF_FAIL(observe_value_type(c, col.logical_type));
      } else {
        for (uint32_t r = 0; r < batch.Size(); ++r) {
          if (!batch.IsNull(c, r)) {
            RETURN_IF_FAIL(observe_value_type(c, col.logical_type));
            break;
          }
        }
      }
      continue;
    }
    for (uint32_t r = 0; r < batch.Size(); ++r) {
      if (batch.IsNull(c, r)) {
        continue;
      }
      RETURN_IF_FAIL(observe_value_type(c, batch.ValueAt(c, r).type));
    }
  }
  return Status::kSuccess;
}

}  // namespace

// --- 1. OocConcatSource (`UNION ALL`) ---

OocConcatSource::OocConcatSource(std::vector<OocSetOpInputStream> inputs,
                                 Schema output_schema,
                                 const std::vector<ValueType>& common_types)
    : inputs_(std::move(inputs)),
      output_schema_(std::move(output_schema)),
      common_types_(common_types) {
  common_type_status_ = InferCommonTypes(
      inputs_.size(),
      [&](size_t i) -> const Schema& { return inputs_[i].schema; },
      &common_types_);
  if (!inputs_.empty()) {
    ResolveSetSchemaCollations(
        inputs_.size(),
        [&](size_t i) -> const Schema& { return inputs_[i].schema; },
        output_schema_.ColumnCount(), &output_schema_);
  }
  base_common_types_ = common_types_;
  if (inputs_.size() >= 2 && common_type_status_.ok()) {
    for (size_t c = 0; c < common_types_.size() && !stage_dynamic_; ++c) {
      const ValueType ct = common_types_[c];
      if (ct != ValueType::kNull && ct != ValueType::kInt64 &&
          ct != ValueType::kNumeric && ct != ValueType::kVarChar) {
        continue;
      }
      for (const OocSetOpInputStream& in : inputs_) {
        if (c < in.schema.ColumnCount() &&
            in.schema.GetColumn(c).Type() == ValueType::kNull &&
            (c >= in.provably_null_cols.size() ||
             in.provably_null_cols[c] == 0)) {
          stage_dynamic_ = true;
          break;
        }
      }
    }
  }
}

bool OocConcatSource::EmitsUncollatedVarchar(slot_t slot) const noexcept {
  if (!common_type_status_.ok() || stage_dynamic_ || inputs_.empty() ||
      slot >= output_schema_.ColumnCount() ||
      slot >= base_common_types_.size()) {
    return false;
  }
  const Column& out_col = output_schema_.GetColumn(slot);
  if (out_col.Type() != ValueType::kVarChar || out_col.GetCollation() != 0 ||
      base_common_types_[slot] != ValueType::kVarChar) {
    return false;
  }
  for (const OocSetOpInputStream& in : inputs_) {
    if (slot >= in.schema.ColumnCount()) return false;
    const Column& in_col = in.schema.GetColumn(slot);
    if (in_col.GetCollation() != 0) return false;
    if (slot < in.provably_null_cols.size() &&
        in.provably_null_cols[slot] != 0) {
      continue;
    }
    if (in_col.Type() != ValueType::kVarChar || !in.source) return false;
    slot_t cur = slot;
    bool resolved_const = false;
    bool ok = true;
    for (size_t i = in.operators.size(); i > 0; --i) {
      const auto& op = in.operators[i - 1];
      if (!op) {
        ok = false;
        break;
      }
      if (!op->BlocksRuntimeFilterPushdown()) {
        continue;
      }
      const auto* proj = dynamic_cast<const ProjectOp*>(op.get());
      if (!proj || cur >= proj->Expressions().size()) {
        ok = false;
        break;
      }
      const Expression& expr = proj->Expressions()[cur].expression;
      if (!expr) {
        ok = false;
        break;
      }
      if (expr->Type() == TypeTag::kConstantValue) {
        const Value& v = expr->AsConstantValue().GetValue();
        if (v.IsNull() || (v.type == ValueType::kVarChar && !v.IsJson() &&
                           v.Collation() == 0)) {
          resolved_const = true;
          break;
        }
        ok = false;
        break;
      }
      std::optional<size_t> off;
      try {
        off = high_detail::ResolveColumnExprOffset(proj->InputSchema(), expr);
      } catch (...) {
        return false;
      }
      if (!off.has_value()) {
        ok = false;
        break;
      }
      const Column& src_col =
          proj->InputSchema().GetColumn(static_cast<slot_t>(*off));
      if (src_col.Type() != ValueType::kVarChar ||
          src_col.GetCollation() != 0) {
        ok = false;
        break;
      }
      cur = static_cast<slot_t>(*off);
    }
    if (!ok) return false;
    if (!resolved_const && !in.source->EmitsUncollatedVarchar(cur)) {
      return false;
    }
  }
  return true;
}

struct OocConcatSource::ParallelBranchState {
  explicit ParallelBranchState(size_t workers) noexcept
      : remaining_workers(workers) {}
  std::atomic<size_t> remaining_workers{0};
  std::atomic<bool> any_incomplete{false};
};

struct alignas(64) OocConcatSource::ParallelWorkerState {
  explicit ParallelWorkerState(size_t branch_count)
      : branch_ops(branch_count),
        branch_eof(branch_count, uint8_t{0}),
        branch_released(branch_count, uint8_t{0}) {}
  size_t branch_idx{0};
  std::vector<OpVec> branch_ops;
  std::vector<uint8_t> branch_eof;
  std::vector<uint8_t> branch_released;
};

namespace {
[[nodiscard]] bool IsInfallibleSetWidening(const Column& from,
                                           const Column& to) noexcept {
  if (from.Type() == ValueType::kInt64 && !from.IsBool()) {
    if (to.Type() == ValueType::kDouble) return true;
    if (to.Type() == ValueType::kNumeric) {
      if (to.NumericPrecision() == 0) return true;
      const uint8_t scale = to.HasNumericScale() ? to.NumericScale() : 0;
      return to.NumericPrecision() >= scale &&
             (to.NumericPrecision() - scale) >= 20;
    }
  }
  return from.Type() == ValueType::kNumeric && to.Type() == ValueType::kDouble;
}

[[nodiscard]] bool IsSafeFilterExpression(const Expression& expr,
                                          const Schema& schema) {
  return !expr || (!ContainsVolatileCall(expr) &&
                   SafeToReduceEvaluationCountWithSchema(expr, schema));
}

[[nodiscard]] bool ResolveBranchFilterColumns(
    const OocSetOpInputStream& in, const Schema& output_schema,
    std::span<const slot_t> output_cols, std::vector<slot_t>* mapped_out) {
  if (!in.source || in.schema.ColumnCount() != output_schema.ColumnCount()) {
    return false;
  }
  const size_t width = output_schema.ColumnCount();
  for (size_t c = 0; c < width; ++c) {
    const Column& from = in.schema.GetColumn(static_cast<slot_t>(c));
    const Column& to = output_schema.GetColumn(static_cast<slot_t>(c));
    if (high_detail::SameSetDomain(from, to)) continue;
    const bool provably_null = from.Type() == ValueType::kNull &&
                               c < in.provably_null_cols.size() &&
                               in.provably_null_cols[c] != 0;
    if (!provably_null && !IsInfallibleSetWidening(from, to)) {
      return false;
    }
  }
  if (const auto* scan =
          dynamic_cast<const ParallelTableScanSource*>(in.source.get());
      scan != nullptr && scan->HasRowFilter()) {
    const auto& conjs = scan->RowFilterConjuncts();
    if (conjs.empty()) return false;
    for (const Expression& conj : conjs) {
      if (!conj || ContainsVolatileCall(conj) ||
          !SafeToReduceEvaluationCountWithSchema(conj, scan->OutputSchema())) {
        return false;
      }
    }
  }
  mapped_out->clear();
  mapped_out->reserve(output_cols.size());
  std::vector<Column> cur_cols;
  cur_cols.reserve(output_cols.size());
  for (const slot_t s : output_cols) {
    if (s >= width) return false;
    const Column& from = in.schema.GetColumn(s);
    const Column& to = output_schema.GetColumn(s);
    if (!high_detail::SameSetDomain(from, to) || from.GetCollation() != 0 ||
        from.IsBool() || from.IsUnsigned()) {
      return false;
    }
    mapped_out->push_back(s);
    cur_cols.push_back(from);
  }
  for (size_t i = in.operators.size(); i > 0; --i) {
    const auto& op = in.operators[i - 1];
    if (!op) return false;
    if (dynamic_cast<const RenameOp*>(op.get()) != nullptr) continue;
    if (const auto* flt = dynamic_cast<const FilterOp*>(op.get())) {
      if (!IsSafeFilterExpression(flt->Predicate(), flt->InputSchema())) {
        return false;
      }
      continue;
    }
    if (const auto* proj = dynamic_cast<const ProjectOp*>(op.get())) {
      for (const NamedExpression& ne : proj->Expressions()) {
        if (!IsSafeFilterExpression(ne.expression, proj->InputSchema())) {
          return false;
        }
      }
      for (size_t k = 0; k < mapped_out->size(); ++k) {
        const slot_t cur = (*mapped_out)[k];
        if (cur >= proj->Expressions().size()) return false;
        const auto off = high_detail::ResolveColumnExprOffset(
            proj->InputSchema(), proj->Expressions()[cur].expression);
        if (!off.has_value()) return false;
        const Column& src_col =
            proj->InputSchema().GetColumn(static_cast<slot_t>(*off));
        if (!high_detail::SameSetDomain(src_col, cur_cols[k])) return false;
        (*mapped_out)[k] = static_cast<slot_t>(*off);
        cur_cols[k] = src_col;
      }
      continue;
    }
    if (!op->IsPassThrough()) return false;
  }
  return true;
}
}  // namespace

OocConcatSource::~OocConcatSource() { ResetParallelState(); }

void OocConcatSource::ResetParallelState() noexcept {
  for (size_t w = 0; w < parallel_workers_.size(); ++w) {
    ReleaseParallelWorker(w);
  }
  parallel_workers_.clear();
  parallel_branches_.clear();
  parallel_active_ = false;
}

bool OocConcatSource::AttachRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group, slot_t column,
    ValueType type) {
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
  if (opened_.load(std::memory_order_acquire) || !common_type_status_.ok() ||
      stage_dynamic_ || inputs_.empty() || !group || group->empty() ||
      column >= output_schema_.ColumnCount() ||
      column >= base_common_types_.size()) {
    return false;
  }
  const Column& out_col = output_schema_.GetColumn(column);
  if (out_col.Type() == ValueType::kNull ||
      base_common_types_[column] != out_col.Type() ||
      out_col.GetCollation() != 0 || out_col.IsBool() || out_col.IsUnsigned()) {
    return false;
  }
  if (type != ValueType::kNull && type != out_col.Type() &&
      !group->RejectsAll()) {
    return false;
  }
  const bool need_uncollated_str = out_col.Type() == ValueType::kVarChar &&
                                   group->HasStringFilter() &&
                                   !group->StringCaseInsensitive();
  bool any_attached = false;
  std::vector<slot_t> mapped;
  const std::array<slot_t, 1> cols{column};
  for (OocSetOpInputStream& in : inputs_) {
    if (!ResolveBranchFilterColumns(in, output_schema_, cols, &mapped)) {
      continue;
    }
    if (need_uncollated_str && !in.source->EmitsUncollatedVarchar(mapped[0])) {
      continue;
    }
    if (in.source->AttachRuntimeFilter(group, mapped[0], type)) {
      any_attached = true;
    }
  }
  if (any_attached) {
    has_runtime_filter_.store(true, std::memory_order_release);
    NoteRuntimeFilterAttached();
  }
  return any_attached;
}

bool OocConcatSource::AttachCompositeRuntimeFilter(
    const std::shared_ptr<const RuntimeFilterGroup>& group,
    const std::vector<slot_t>& columns, const std::vector<ValueType>& types,
    const std::vector<bool>& case_insensitive) {
  std::lock_guard<std::mutex> lock(runtime_filter_mu_);
  if (opened_.load(std::memory_order_acquire) || !common_type_status_.ok() ||
      stage_dynamic_ || inputs_.empty() || !group || group->empty() ||
      columns.size() < 2 || columns.size() != types.size() ||
      columns.size() != case_insensitive.size()) {
    return false;
  }
  for (size_t k = 0; k < columns.size(); ++k) {
    const slot_t c = columns[k];
    if (c >= output_schema_.ColumnCount() || c >= base_common_types_.size()) {
      return false;
    }
    const Column& out_col = output_schema_.GetColumn(c);
    if (out_col.Type() == ValueType::kNull ||
        base_common_types_[c] != out_col.Type() ||
        out_col.GetCollation() != 0 || out_col.IsBool() ||
        out_col.IsUnsigned()) {
      return false;
    }
    if (types[k] != ValueType::kNull && types[k] != out_col.Type() &&
        !group->RejectsAll()) {
      return false;
    }
  }
  bool any_attached = false;
  std::vector<slot_t> mapped;
  for (OocSetOpInputStream& in : inputs_) {
    if (!ResolveBranchFilterColumns(in, output_schema_, columns, &mapped)) {
      continue;
    }
    bool str_ok = true;
    if (group->HasStringFilter()) {
      for (size_t k = 0; k < columns.size(); ++k) {
        if (output_schema_.GetColumn(columns[k]).Type() ==
                ValueType::kVarChar &&
            !case_insensitive[k] &&
            !in.source->EmitsUncollatedVarchar(mapped[k])) {
          str_ok = false;
          break;
        }
      }
    }
    if (!str_ok) continue;
    if (in.source->AttachCompositeRuntimeFilter(group, mapped, types,
                                                case_insensitive)) {
      any_attached = true;
    }
  }
  if (any_attached) {
    has_runtime_filter_.store(true, std::memory_order_release);
    NoteRuntimeFilterAttached();
  }
  return any_attached;
}

bool OocConcatSource::HasRuntimeFilterDependency() const noexcept {
  if (has_runtime_filter_.load(std::memory_order_acquire)) return true;
  return std::ranges::any_of(inputs_, [](const OocSetOpInputStream& in) {
    return in.source != nullptr && in.source->HasRuntimeFilterDependency();
  });
}

bool OocConcatSource::SupportsParallelPull() const noexcept {
  if (!common_type_status_.ok() || stage_dynamic_ || inputs_.empty()) {
    return false;
  }
  for (const OocSetOpInputStream& in : inputs_) {
    if (!in.source) return false;
    if (const auto* deferred =
            dynamic_cast<const DeferredPipelineSource*>(in.source.get());
        deferred != nullptr && deferred->OnDemand()) {
      return false;
    }
    if (!in.source->SupportsParallelPull()) return false;
    for (const auto& op : in.operators) {
      if (!op || !op->IsParallelSafe()) return false;
    }
  }
  return true;
}

std::optional<size_t> OocConcatSource::MaxParallelWorkers(
    PipelineContext* ctx) {
  if (stage_dynamic_) return 1;
  // Open() publishes the first input before worker dispatch. Later inputs
  // are opened inside the serialized pull. Leave workers available to those
  // producers instead of blocking them on the source mutex.
  for (size_t i = 1; i < inputs_.size(); ++i) {
    const auto* deferred =
        dynamic_cast<const DeferredPipelineSource*>(inputs_[i].source.get());
    if (deferred && deferred->OnDemand()) return 1;
  }
  if (!SupportsParallelPull()) return std::nullopt;
  size_t max_w = 1;
  for (const OocSetOpInputStream& in : inputs_) {
    const auto child_w = in.source->MaxParallelWorkers(ctx);
    if (!child_w.has_value()) return std::nullopt;
    max_w = std::max(max_w, *child_w);
  }
  return max_w;
}

Status OocConcatSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(common_type_status_);
  ResetParallelState();
  opened_.store(true, std::memory_order_release);
  active_idx_ = 0;
  cur_child_eof_ = false;
  staged_ = false;
  staged_store_.reset();
  common_types_ = base_common_types_;
  seen_non_null_varchar_.clear();
  common_types_mutated_.store(false, std::memory_order_relaxed);
  return inputs_.empty()
             ? Status::kSuccess
             : OpenStreamChain(ctx, inputs_[0].source, inputs_[0].operators);
}

Status OocConcatSource::OpenParallel(PipelineContext* ctx,
                                     size_t worker_count) {
  RETURN_IF_FAIL(common_type_status_);
  ResetParallelState();
  const size_t nworkers = std::max<size_t>(1, worker_count);
  if (nworkers == 1 || !SupportsParallelPull()) {
    return Open(ctx);
  }
  common_types_ = base_common_types_;
  seen_non_null_varchar_.assign(base_common_types_.size(), uint8_t{0});
  common_types_mutated_.store(false, std::memory_order_relaxed);
  if (seen_varchar_count_ != base_common_types_.size()) {
    seen_varchar_count_ = base_common_types_.size();
    seen_varchar_atomic_ =
        seen_varchar_count_ > 0
            ? std::make_unique<std::atomic<uint8_t>[]>(seen_varchar_count_)
            : nullptr;
  }
  for (size_t c = 0; c < seen_varchar_count_; ++c) {
    seen_varchar_atomic_[c].store(0, std::memory_order_relaxed);
  }
  const size_t nbranches = inputs_.size();
  size_t opened_branches = 0;
  ScopeExit rollback([&]() noexcept {
    for (size_t w = 0; w < parallel_workers_.size(); ++w) {
      auto& pw = *parallel_workers_[w];
      for (size_t bi = 0; bi < opened_branches; ++bi) {
        if (!pw.branch_released[bi]) {
          pw.branch_released[bi] = 1;
          inputs_[bi].source->ReleaseParallelWorker(w);
        }
        for (const auto& op : pw.branch_ops[bi]) {
          if (op) op->ReleaseScratch();
        }
        pw.branch_ops[bi].clear();
      }
    }
    parallel_workers_.clear();
    parallel_branches_.clear();
    parallel_active_ = false;
  });
  RETURN_IF_FAIL(RunAllocSafe([&] {
    parallel_branches_.reserve(nbranches);
    for (size_t bi = 0; bi < nbranches; ++bi) {
      parallel_branches_.push_back(
          std::make_unique<ParallelBranchState>(nworkers));
    }
    parallel_workers_.reserve(nworkers);
    for (size_t w = 0; w < nworkers; ++w) {
      parallel_workers_.push_back(
          std::make_unique<ParallelWorkerState>(nbranches));
    }
  }));
  for (size_t bi = 0; bi < nbranches; ++bi) {
    OocSetOpInputStream& in = inputs_[bi];
    RETURN_IF_FAIL(in.source->OpenParallel(ctx, nworkers));
    in.source->MarkObservedStarted();
    ++opened_branches;
    for (const auto& op : in.operators) {
      bool opened_shared = false;
      for (size_t w = 0; w < nworkers; ++w) {
        if (auto cloned = op->CloneForWorker(); cloned != nullptr) {
          cloned->SetRuntimeFactCounter(op->RuntimeFactCounterPtr());
          std::shared_ptr<PipelineOperator> shared_clone(std::move(cloned));
          RETURN_IF_FAIL(shared_clone->Open(ctx));
          parallel_workers_[w]->branch_ops[bi].push_back(
              std::move(shared_clone));
        } else {
          if (!opened_shared) {
            RETURN_IF_FAIL(op->Open(ctx));
            opened_shared = true;
          }
          parallel_workers_[w]->branch_ops[bi].push_back(op);
        }
      }
      op->MarkObservedStarted();
    }
  }
  parallel_active_ = true;
  opened_.store(true, std::memory_order_release);
  rollback.Release();
  return Status::kSuccess;
}

bool OocConcatSource::NeedsDynamicTypeCheck(
    const TileView& batch) const noexcept {
  if (common_types_mutated_.load(std::memory_order_acquire)) return true;
  if (batch.ColumnCount() != base_common_types_.size()) return true;
  for (size_t c = 0; c < base_common_types_.size(); ++c) {
    const TileColumnView& col = batch.Col(static_cast<slot_t>(c));
    if (col.IsAllNull() ||
        (col.logical_type == ValueType::kNull && !col.is_heterogeneous)) {
      continue;
    }
    if (col.is_heterogeneous) return true;
    const ValueType ct = base_common_types_[c];
    const ValueType bt = col.logical_type;
    if (bt == ValueType::kVarChar) {
      if (ct != ValueType::kVarChar && !IsTemporalTextTarget(ct)) return true;
      if (c >= seen_varchar_count_ ||
          seen_varchar_atomic_[c].load(std::memory_order_acquire) == 0) {
        return true;
      }
      continue;
    }
    if (bt == ct) continue;
    if ((bt == ValueType::kInt64 &&
         (ct == ValueType::kDouble || ct == ValueType::kNumeric)) ||
        (bt == ValueType::kNumeric && ct == ValueType::kDouble)) {
      continue;
    }
    return true;
  }
  return false;
}

void OocConcatSource::FinishWorkerBranch(ParallelWorkerState& pw,
                                         size_t worker_id, size_t bi,
                                         bool reached_eof) noexcept {
  if (bi >= inputs_.size() || pw.branch_released[bi] != 0) return;
  pw.branch_released[bi] = 1;
  pw.branch_eof[bi] = 1;
  inputs_[bi].source->ReleaseParallelWorker(worker_id);
  const auto& proto_ops = inputs_[bi].operators;
  for (size_t oi = 0; oi < pw.branch_ops[bi].size(); ++oi) {
    const auto& op = pw.branch_ops[bi][oi];
    if (op && (oi >= proto_ops.size() || op.get() != proto_ops[oi].get())) {
      op->ReleaseScratch();
    }
  }
  pw.branch_ops[bi].clear();
  ParallelBranchState& bs = *parallel_branches_[bi];
  if (!reached_eof) {
    bs.any_incomplete.store(true, std::memory_order_release);
  }
  if (bs.remaining_workers.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    for (const auto& op : proto_ops) {
      if (op) op->ReleaseScratch();
    }
    if (!bs.any_incomplete.load(std::memory_order_acquire)) {
      inputs_[bi].source->MarkObservedComplete();
      for (const auto& op : proto_ops) {
        if (op) {
          op->MarkObservedComplete();
          op->OnInputDrained();
        }
      }
    }
  }
}

void OocConcatSource::ReleaseParallelWorker(size_t worker_id) noexcept {
  if (!parallel_active_ || worker_id >= parallel_workers_.size() ||
      !parallel_workers_[worker_id]) {
    return;
  }
  ParallelWorkerState& pw = *parallel_workers_[worker_id];
  for (size_t bi = 0; bi < inputs_.size(); ++bi) {
    FinishWorkerBranch(pw, worker_id, bi,
                       /*reached_eof=*/pw.branch_eof[bi] != 0);
  }
  pw.branch_idx = inputs_.size();
}

Status OocConcatSource::StageDynamicInputs(PipelineContext* ctx) {
  auto store = std::make_unique<SpillableStore>(SpillableStore::Options{
      .spill_store = ctx != nullptr ? &ctx->spill_store : nullptr,
      .memory_budget_bytes =
          ctx != nullptr ? ctx->OperatorBudgetBytes() : (16ULL << 20),
      .grant = ctx != nullptr ? &ctx->grant : nullptr,
      .force_spill = ctx != nullptr && AlwaysSpill(),
  });
  TileArena stage_arena = MakePipelineWireArena();
  ScopeExit release_arena([&]() noexcept { stage_arena.ReleaseAll(); });
  size_t iter = 0;
  while (active_idx_ < inputs_.size()) {
    OocSetOpInputStream& cur = inputs_[active_idx_];
    while (!cur_child_eof_) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      TileView batch;
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamTile(ctx, cur.source.get(), cur.operators, stage_arena,
                         &batch, kDefaultVectorSize, &cur_child_eof_));
      if (got && !batch.Empty()) {
        RETURN_IF_FAIL(ObserveAndUpdateDynamicCommonTypes(
            batch, &common_types_, &seen_non_null_varchar_));
        RETURN_IF_FAIL(store->AppendTile(batch));
      }
      stage_arena.Reset();
    }
    cur_child_eof_ = false;
    ++active_idx_;
    if (active_idx_ < inputs_.size()) {
      RETURN_IF_FAIL(OpenStreamChain(ctx, inputs_[active_idx_].source,
                                     inputs_[active_idx_].operators));
    }
  }
  RETURN_IF_FAIL(store->Seal());
  staged_store_ = std::move(store);
  staged_ = true;
  return Status::kSuccess;
}

StatusOr<bool> OocConcatSource::NextTile(PipelineContext* ctx, TileArena& arena,
                                         TileView* out, size_t max_rows) {
  out->Reset();
  if (!opened_.load(std::memory_order_acquire)) {
    RETURN_IF_FAIL(Open(ctx));
  }
  if (max_rows == 0) {
    return false;
  }
  if (stage_dynamic_) {
    if (!staged_) {
      RETURN_IF_FAIL(StageDynamicInputs(ctx));
    }
    if (!staged_store_) {
      return false;
    }
    const TileArena::Watermark mark = arena.Mark();
    TileView batch;
    if (const Status st = staged_store_->DrainTile(arena, &batch, max_rows);
        !st.ok()) {
      arena.Rewind(mark);
      staged_store_.reset();
      return st;
    }
    if (batch.Empty()) {
      arena.Rewind(mark);
      staged_store_.reset();
      return false;
    }
    if (const Status st =
            CoerceTileToSchema(&batch, arena, output_schema_, common_types_);
        !st.ok()) {
      arena.Rewind(mark);
      staged_store_.reset();
      return st;
    }
    *out = std::move(batch);
    return true;
  }
  while (active_idx_ < inputs_.size()) {
    OocSetOpInputStream& cur = inputs_[active_idx_];
    if (!cur_child_eof_) {
      const TileArena::Watermark mark = arena.Mark();
      TileView batch;
      ASSIGN_OR_RETURN(
          bool, got,
          PullStreamTile(ctx, cur.source.get(), cur.operators, arena, &batch,
                         max_rows, &cur_child_eof_));
      if (got && !batch.Empty()) {
        if (const Status st = ObserveAndUpdateDynamicCommonTypes(
                batch, &common_types_, &seen_non_null_varchar_);
            !st.ok()) {
          arena.Rewind(mark);
          return st;
        }
        if (const Status st = CoerceTileToSchema(&batch, arena, output_schema_,
                                                 common_types_);
            !st.ok()) {
          arena.Rewind(mark);
          return st;
        }
        *out = std::move(batch);
        return true;
      }
      arena.Rewind(mark);
    }
    // Keep child streams intact so later Open() replays all children (#39487).
    cur_child_eof_ = false;
    ++active_idx_;
    if (active_idx_ < inputs_.size()) {
      RETURN_IF_FAIL(OpenStreamChain(ctx, inputs_[active_idx_].source,
                                     inputs_[active_idx_].operators));
    }
  }
  return false;
}

StatusOr<bool> OocConcatSource::NextTileParallel(PipelineContext* ctx,
                                                 size_t worker_id,
                                                 TileArena& arena,
                                                 TileView* out,
                                                 size_t max_rows) {
  if (!parallel_active_) {
    std::scoped_lock lk(serial_fallback_mu_);
    return NextTile(ctx, arena, out, max_rows);
  }
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (worker_id >= parallel_workers_.size() || !parallel_workers_[worker_id]) {
    return InvalidArg("OocConcatSource worker_id out of range");
  }
  ParallelWorkerState& pw = *parallel_workers_[worker_id];
  while (pw.branch_idx < inputs_.size()) {
    const size_t bi = pw.branch_idx;
    if (pw.branch_eof[bi] == 0) {
      const TileArena::Watermark mark = arena.Mark();
      TileView batch;
      bool eof = false;
      StatusOr<bool> got_or =
          PullStreamTile(ctx, inputs_[bi].source.get(), pw.branch_ops[bi],
                         arena, &batch, max_rows, &eof, worker_id);
      if (!got_or.HasValue()) {
        arena.Rewind(mark);
        FinishWorkerBranch(pw, worker_id, bi, /*reached_eof=*/false);
        return got_or.GetStatus();
      }
      if (eof) {
        pw.branch_eof[bi] = 1;
      }
      if (got_or.Value() && !batch.Empty()) {
        Status coerce_st = Status::kSuccess;
        if (!NeedsDynamicTypeCheck(batch)) {
          coerce_st = CoerceTileToSchema(&batch, arena, output_schema_,
                                         base_common_types_);
        } else {
          std::vector<ValueType> local_types;
          {
            std::lock_guard<std::mutex> lock(type_mu_);
            const Status obs_st = ObserveAndUpdateDynamicCommonTypes(
                batch, &common_types_, &seen_non_null_varchar_);
            if (!obs_st.ok()) {
              arena.Rewind(mark);
              FinishWorkerBranch(pw, worker_id, bi, /*reached_eof=*/false);
              return obs_st;
            }
            for (size_t c = 0;
                 c < seen_varchar_count_ && c < seen_non_null_varchar_.size();
                 ++c) {
              if (seen_non_null_varchar_[c] != 0) {
                seen_varchar_atomic_[c].store(1, std::memory_order_release);
              }
            }
            if (common_types_ != base_common_types_) {
              common_types_mutated_.store(true, std::memory_order_release);
            }
            local_types = common_types_;
          }
          coerce_st =
              CoerceTileToSchema(&batch, arena, output_schema_, local_types);
        }
        if (!coerce_st.ok()) {
          arena.Rewind(mark);
          FinishWorkerBranch(pw, worker_id, bi, /*reached_eof=*/false);
          return coerce_st;
        }
        *out = std::move(batch);
        return true;
      }
      arena.Rewind(mark);
    }
    FinishWorkerBranch(pw, worker_id, bi, /*reached_eof=*/true);
    ++pw.branch_idx;
  }
  return false;
}

void OocConcatSource::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

void OocConcatSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "SetOperation\n";
  for (const OocSetOpInputStream& s : inputs_) {
    DumpStreamChain(out, indent + 2, true, s.source, s.operators);
  }
}

// --- 2. OocMergeAppendSource (`UNION ALL` with `OrderKeys`) ---

namespace {

template <typename Cursor>
StatusOr<bool> RefillMergeCursor(PipelineContext* ctx, Cursor& c,
                                 const Schema& schema, const TypeVec& types,
                                 const KeySpecs& keys,
                                 std::vector<SortKeyOrder>& orders,
                                 bool* consumed_pull = nullptr) {
  if (consumed_pull != nullptr) {
    *consumed_pull = false;
  }
  if (c.row_idx >= c.tile.Size()) {
    c.tile.Reset();
    if (ctx != nullptr && ctx->grant.SpillRequested()) {
      c.arena.ReleaseAll();
    } else {
      c.arena.Reset();
    }
    c.row_idx = 0;
    c.cached_keys.clear();
    bool eof = false;
    StatusOr<bool> got_or =
        PullStreamTile(ctx, c.stream.source.get(), c.stream.operators, c.arena,
                       &c.tile, kDefaultVectorSize, &eof);
    if (!got_or.HasValue()) {
      c.tile.Reset();
      c.arena.ReleaseAll();
      return got_or.GetStatus();
    }
    if (!got_or.Value() || c.tile.Empty()) {
      c.tile.Reset();
      c.arena.ReleaseAll();
      c.eof = true;
      return false;
    }
    if (consumed_pull != nullptr) {
      *consumed_pull = true;
    }
    if (const Status st = CoerceTileToSchema(&c.tile, c.arena, schema, types);
        !st.ok()) {
      c.tile.Reset();
      c.arena.ReleaseAll();
      return st;
    }
  }
  RETURN_IF_FAIL(EvalAndObserveKeys(c.tile.RowAt(c.row_idx), schema, keys,
                                    orders, &c.cached_keys));
  return true;
}

}  // namespace

OocMergeAppendSource::OocMergeAppendSource(
    std::vector<OocSetOpInputStream> inputs,
    std::vector<OocSortSink::KeySpec> order_keys, Schema output_schema,
    const std::vector<ValueType>& common_types, SetOperationKind operation)
    : order_keys_(std::move(order_keys)),
      output_schema_(std::move(output_schema)),
      common_types_(common_types),
      operation_(operation) {
  common_type_status_ = InferCommonTypes(
      inputs.size(),
      [&](size_t i) -> const Schema& { return inputs[i].schema; },
      &common_types_);
  if (!inputs.empty()) {
    ResolveSetSchemaCollations(
        inputs.size(),
        [&](size_t i) -> const Schema& { return inputs[i].schema; },
        output_schema_.ColumnCount(), &output_schema_);
  }
  cursors_.reserve(inputs.size());
  for (OocSetOpInputStream& in : inputs) {
    cursors_.emplace_back().stream = std::move(in);
  }
  key_orders_ = BuildKeyOrders(order_keys_);
}

Status OocMergeAppendSource::Open(PipelineContext* ctx) {
  RETURN_IF_FAIL(common_type_status_);
  key_orders_ = BuildKeyOrders(order_keys_);
  pending_refill_.reset();
  fatal_error_ = Status::kSuccess;
  pending_out_.Release();
  collecting_group_ = false;
  group_row_ = Row();
  group_keys_.clear();
  group_counts_.assign(cursors_.size(), 0);
  pending_emit_row_ = Row();
  pending_emit_count_ = 0;
  heap_.clear();
  heap_.reserve(cursors_.size());
  for (size_t i = 0; i < cursors_.size(); ++i) {
    Cursor& c = cursors_[i];
    c.tile.Reset();
    c.arena.ReleaseAll();
    c.row_idx = 0;
    c.eof = false;
    RETURN_IF_FAIL(OpenStreamChain(ctx, c.stream.source, c.stream.operators));
    ASSIGN_OR_RETURN(bool, got,
                     RefillMergeCursor(ctx, c, output_schema_, common_types_,
                                       order_keys_, key_orders_));
    if (got) {
      heap_.push_back(i);
    }
  }
  std::make_heap(heap_.begin(), heap_.end(), [this](size_t l, size_t r) {
    const int cmp = CompareHeads(l, r);
    return cmp != 0 ? cmp > 0 : l > r;
  });
  return Status::kSuccess;
}

int OocMergeAppendSource::CompareKeyVecs(const std::vector<Value>& lk,
                                         const std::vector<Value>& rk) const {
  static const Value kNullVal;
  for (size_t i = 0; i < key_orders_.size(); ++i) {
    const Value& lv = i < lk.size() ? lk[i] : kNullVal;
    const Value& rv = i < rk.size() ? rk[i] : kNullVal;
    const int cmp = key_orders_[i].Compare(lv, rv);
    if (cmp != 0) {
      return cmp;
    }
  }
  return 0;
}

int OocMergeAppendSource::CompareHeads(size_t lhs_idx, size_t rhs_idx) const {
  return CompareKeyVecs(cursors_[lhs_idx].cached_keys,
                        cursors_[rhs_idx].cached_keys);
}

StatusOr<bool> OocMergeAppendSource::NextTile(PipelineContext* ctx,
                                              TileArena& arena, TileView* out,
                                              size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (!fatal_error_.ok()) {
    return fatal_error_;
  }
  OutTileBuilder out_b(pending_out_, arena, output_schema_, max_rows);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  const auto heap_worse = [this](size_t l, size_t r) {
    const int cmp = CompareHeads(l, r);
    return cmp != 0 ? cmp > 0 : l > r;
  };
  auto refill_cursor = [&](size_t idx) -> Status {
    pending_refill_ = idx;
    bool consumed_pull = false;
    StatusOr<bool> got_or =
        RefillMergeCursor(ctx, cursors_[idx], output_schema_, common_types_,
                          order_keys_, key_orders_, &consumed_pull);
    if (!got_or.HasValue()) {
      if (consumed_pull) {
        fatal_error_ = got_or.GetStatus();
        pending_refill_.reset();
        pending_out_.Release();
      }
      return got_or.GetStatus();
    }
    pending_refill_.reset();
    if (got_or.Value()) {
      heap_.push_back(idx);
      std::push_heap(heap_.begin(), heap_.end(), heap_worse);
    }
    return Status::kSuccess;
  };
  if (pending_refill_.has_value()) {
    RETURN_IF_FAIL(refill_cursor(*pending_refill_));
  }
  if (operation_ == SetOperationKind::kUnionAll) {
    if (heap_.empty()) {
      pending_out_.Release();
      return false;
    }
    const uint32_t cap = ClampTileRows(max_rows);
    RETURN_IF_FAIL(pending_out_.Reserve(cap));
    size_t iter = 0;
    while (out_b.Size() < cap && !heap_.empty()) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      std::pop_heap(heap_.begin(), heap_.end(), heap_worse);
      const size_t best = heap_.back();
      heap_.pop_back();
      Cursor& c = cursors_[best];
      if (const Status st = out_b.Append(c.tile.RowAt(c.row_idx),
                                         c.tile.PositionAt(c.row_idx));
          !st.ok()) {
        heap_.push_back(best);
        std::push_heap(heap_.begin(), heap_.end(), heap_worse);
        return st;
      }
      ++c.row_idx;
      RETURN_IF_FAIL(refill_cursor(best));
    }
    return out_b.Finish(out);
  }
  if (heap_.empty() && !collecting_group_ && pending_emit_count_ == 0) {
    pending_out_.Release();
    return false;
  }
  const uint32_t cap = ClampTileRows(max_rows);
  RETURN_IF_FAIL(pending_out_.Reserve(cap));
  size_t iter = 0;
  constexpr uint64_t kMaxU64 = std::numeric_limits<uint64_t>::max();
  while (out_b.Size() < cap) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    if (pending_emit_count_ > 0) {
      RETURN_IF_FAIL(out_b.Append(pending_emit_row_, RowPosition()));
      --pending_emit_count_;
      if (pending_emit_count_ == 0) {
        pending_emit_row_ = Row();
      }
      continue;
    }
    if (collecting_group_) {
      if (!heap_.empty() &&
          CompareKeyVecs(group_keys_, cursors_[heap_.front()].cached_keys) ==
              0) {
        std::pop_heap(heap_.begin(), heap_.end(), heap_worse);
        const size_t best = heap_.back();
        heap_.pop_back();
        if (group_counts_[best] < kMaxU64) {
          ++group_counts_[best];
        }
        ++cursors_[best].row_idx;
        RETURN_IF_FAIL(refill_cursor(best));
        continue;
      }
      const uint64_t emit = ComputeSetOpEmitCount(operation_, group_counts_);
      collecting_group_ = false;
      group_keys_.clear();
      if (emit > 0) {
        pending_emit_row_ = std::move(group_row_);
        pending_emit_count_ = emit;
      } else {
        group_row_ = Row();
      }
      continue;
    }
    if (heap_.empty()) {
      break;
    }
    std::pop_heap(heap_.begin(), heap_.end(), heap_worse);
    const size_t best = heap_.back();
    heap_.pop_back();
    Cursor& c = cursors_[best];
    group_row_ = c.tile.RowAt(c.row_idx);
    group_keys_ = c.cached_keys;
    group_counts_.assign(cursors_.size(), 0);
    group_counts_[best] = 1;
    collecting_group_ = true;
    ++c.row_idx;
    RETURN_IF_FAIL(refill_cursor(best));
  }
  return out_b.Finish(out);
}

void OocMergeAppendSource::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

void OocMergeAppendSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent)
      << (operation_ == SetOperationKind::kUnionAll ? "MergeAppend"
                                                    : "MergeSetOp")
      << "\n";
  for (const auto& c : cursors_) {
    DumpStreamChain(out, indent + 2, true, c.stream.source, c.stream.operators);
  }
}

uint64_t ReadSetOpCountCell(const TileColumnView& col, uint32_t pr) noexcept {
  if (pr == kNullRowIndex || col.IsNullPhysical(pr)) {
    return 0;
  }
  if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef) {
    return static_cast<uint64_t>(col.ValueAtPhysical(pr).value.int_value);
  }
  return static_cast<uint64_t>(tile_detail::ReadIntPhysical(col, pr));
}

// R17: columnar post-filter/multiplicity expansion over `OocGroupAggSink`
// output `[k_0..k_{W-1}, count_0..count_{S-1}]` (zero row conversions).
class OocSetOpAggFilterSource final : public PipelineSource {
 public:
  using AggExprVec = std::vector<std::shared_ptr<AggregateExpression>>;
  OocSetOpAggFilterSource(SetOperationKind op,
                          std::shared_ptr<PipelineSource> inner, size_t width,
                          size_t slots, std::shared_ptr<AggExprVec> agg_exprs,
                          std::vector<OocSetOpExplainRef> explain_srcs)
      : op_(op),
        width_(width),
        slots_(slots),
        agg_exprs_(std::move(agg_exprs)),
        inner_(std::move(inner)),
        explain_srcs_(std::move(explain_srcs)) {
    key_proj_.resize(width_);
    std::iota(key_proj_.begin(), key_proj_.end(), size_t{0});
  }
  ~OocSetOpAggFilterSource() override {
    if (parallel_ != nullptr) {
      for (size_t w = 0; w < parallel_->lane_count; ++w) {
        ReleaseParallelWorker(w);
      }
      parallel_.reset();
    }
    serial_state_.Release();
    inner_.reset();
    agg_exprs_.reset();
  }
  Status Open(PipelineContext* ctx) override {
    if (parallel_ != nullptr) {
      if (inner_ != nullptr && !inner_->CanReset()) {
        return InvalidArg(
            "OocSetOpAggFilterSource is already open for parallel pull");
      }
      for (size_t w = 0; w < parallel_->lane_count; ++w) {
        ReleaseParallelWorker(w);
      }
      parallel_.reset();
    }
    serial_state_.Release();
    if (inner_ == nullptr) return Status::kSuccess;
    return inner_->Open(ctx);
  }
  [[nodiscard]] bool SupportsParallelPull() const noexcept override {
    return inner_ != nullptr && ParallelReopenable() &&
           inner_->SupportsParallelPull();
  }
  [[nodiscard]] bool SupportsParallelRoot() const noexcept override {
    return inner_ != nullptr && ParallelReopenable() &&
           inner_->SupportsParallelRoot();
  }
  [[nodiscard]] std::optional<size_t> MaxParallelWorkers(
      PipelineContext* ctx) override {
    if (inner_ == nullptr || !ParallelReopenable()) {
      return size_t{1};
    }
    return inner_->MaxParallelWorkers(ctx);
  }
  [[nodiscard]] std::optional<uint64_t> EstimatedRowCount()
      const noexcept override {
    if (inner_ == nullptr) return uint64_t{0};
    return op_ == SetOperationKind::kUnion ? inner_->EstimatedRowCount()
                                           : std::nullopt;
  }
  [[nodiscard]] std::optional<uint64_t> ObservedStateBytes()
      const noexcept override {
    return inner_ != nullptr ? inner_->ObservedStateBytes()
                             : std::optional<uint64_t>{0};
  }
  Status OpenParallel(PipelineContext* ctx, size_t worker_count) override {
    if (parallel_ != nullptr) {
      if (inner_ != nullptr && !inner_->CanReset()) {
        return InvalidArg(
            "OocSetOpAggFilterSource is already open for parallel pull");
      }
      for (size_t w = 0; w < parallel_->lane_count; ++w) {
        ReleaseParallelWorker(w);
      }
      parallel_.reset();
    }
    serial_state_.Release();
    if (inner_ == nullptr) return Status::kSuccess;
    if (!inner_->SupportsParallelPull()) {
      return InvalidArg("OocSetOpAggFilterSource cannot pull in parallel");
    }
    const size_t nworkers = std::max<size_t>(1, worker_count);
    std::unique_ptr<ParallelPull> pull;
    RETURN_IF_FAIL(RunAllocSafe(
        [&]() -> Status {
          pull = std::make_unique<ParallelPull>();
          pull->lanes = std::make_unique<FilterLane[]>(nworkers);
          pull->lane_count = nworkers;
          return Status::kSuccess;
        },
        "set op filter parallel pull alloc failed"));
    RETURN_IF_FAIL(inner_->OpenParallel(ctx, nworkers));
    parallel_ = std::move(pull);
    return Status::kSuccess;
  }
  StatusOr<bool> NextTile(PipelineContext* ctx, TileArena& arena, TileView* out,
                          size_t max_rows) override {
    out->Reset();
    if (inner_ == nullptr || max_rows == 0) return false;
    if (op_ == SetOperationKind::kUnion) {
      return inner_->NextTile(ctx, arena, out, max_rows);
    }
    return FilterNextTile(
        ctx,
        [&](TileArena& a, TileView* t) {
          return inner_->NextTile(ctx, a, t, kDefaultVectorSize);
        },
        &serial_state_, arena, out, max_rows);
  }
  StatusOr<bool> NextTileParallel(PipelineContext* ctx, size_t worker_id,
                                  TileArena& arena, TileView* out,
                                  size_t max_rows) override {
    out->Reset();
    if (inner_ == nullptr || max_rows == 0) return false;
    if (parallel_ == nullptr) {
      return InvalidArg("OocSetOpAggFilterSource parallel pull is not open");
    }
    ParallelPull& pull = *parallel_;
    if (worker_id >= pull.lane_count) {
      return InvalidArg("OocSetOpAggFilterSource worker_id out of range");
    }
    if (pull.lanes[worker_id].released.load(std::memory_order_acquire) != 0) {
      return false;
    }
    if (pull.failed.load(std::memory_order_acquire)) {
      ReleaseParallelWorker(worker_id);
      return false;
    }
    StatusOr<bool> got =
        op_ == SetOperationKind::kUnion
            ? inner_->NextTileParallel(ctx, worker_id, arena, out, max_rows)
            : FilterNextTile(
                  ctx,
                  [&](TileArena& a, TileView* t) {
                    return inner_->NextTileParallel(ctx, worker_id, a, t,
                                                    kDefaultVectorSize);
                  },
                  &pull.lanes[worker_id].state, arena, out, max_rows);
    if (!got.HasValue()) {
      // Keep the lane open and do not poison `failed` on retryable OOM.
      if (got.GetStatus().GetCode() != StatusCode::kMemoryLimitExceeded) {
        pull.failed.store(true, std::memory_order_release);
        ReleaseParallelWorker(worker_id);
      }
      return got;
    }
    if (!got.Value()) {
      // Wrappers do not forward ReleaseParallelWorker; self-release on EOF.
      ReleaseParallelWorker(worker_id);
    }
    return got;
  }
  void ReleaseParallelWorker(size_t worker_id) noexcept override {
    if (parallel_ == nullptr || worker_id >= parallel_->lane_count) {
      return;
    }
    FilterLane& lane = parallel_->lanes[worker_id];
    if (lane.released.exchange(1, std::memory_order_acq_rel) != 0) {
      return;
    }
    lane.state.Release();
    if (inner_ != nullptr) {
      inner_->ReleaseParallelWorker(worker_id);
    }
  }
  [[nodiscard]] bool RequiresBufferMemoryGrant() const noexcept override {
    return true;
  }
  void DumpExplain(std::ostream& out, int indent) const override {
    DumpSetOpExplainRefs(out, indent, explain_srcs_, /*r17_group_agg=*/true);
  }
  void Explain(std::ostream& out, int indent) const override {
    DumpExplain(out, indent);
  }
  [[nodiscard]] std::string Describe() const override { return "SetOperation"; }

 private:
  // After OpenParallel the lanes own `inner_`; only a resettable inner source
  // may be reopened for another parallel pull.
  [[nodiscard]] bool ParallelReopenable() const noexcept {
    return parallel_ == nullptr || inner_->CanReset();
  }

  struct FilterState {
    TileArena in_arena{MakePipelineWireArena()};
    TileView cur;
    size_t cur_idx{0};
    uint64_t pending_emits{0};
    void Release() noexcept {
      cur.Reset();
      in_arena.ReleaseAll();
      cur_idx = 0;
      pending_emits = 0;
    }
  };
  struct alignas(64) FilterLane {
    FilterState state;
    std::atomic<uint8_t> released{0};
  };
  struct ParallelPull {
    std::unique_ptr<FilterLane[]> lanes;
    size_t lane_count{0};
    std::atomic<bool> failed{false};
  };

  template <typename PullFn>
  StatusOr<bool> FilterNextTile(const PipelineContext* ctx, PullFn&& pull_inner,
                                FilterState* state, TileArena& arena,
                                TileView* out, size_t max_rows) const {
    const size_t limit =
        std::min(std::max<size_t>(1, max_rows), kDefaultVectorSize);
    std::array<uint32_t, kDefaultVectorSize> emit_idx;
    std::array<uint64_t, 32> counts{};
    size_t emit_n = 0;
    size_t iter = 0;
    size_t saved_idx = state->cur_idx;
    uint64_t saved_pending = state->pending_emits;
    while (emit_n < limit) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      if (state->pending_emits == 0 && state->cur_idx >= state->cur.Size()) {
        if (emit_n > 0) break;
        ResetWireTile(ctx, state->in_arena, state->cur);
        state->cur_idx = 0;
        saved_idx = 0;
        saved_pending = 0;
        ASSIGN_OR_RETURN(bool, has, pull_inner(state->in_arena, &state->cur));
        if (!has) {
          state->Release();
          break;
        }
        continue;
      }
      if (state->pending_emits == 0) {
        const uint32_t pr =
            state->cur.MapRow(static_cast<uint32_t>(state->cur_idx));
        for (size_t j = 0; j < slots_; ++j) {
          counts[j] = ReadSetOpCountCell(state->cur.Col(width_ + j), pr);
        }
        state->pending_emits = ComputeSetOpEmitCount(
            op_, std::span<const uint64_t>(counts.data(), slots_));
        if (state->pending_emits == 0) {
          ++state->cur_idx;
          continue;
        }
      }
      const size_t take = static_cast<size_t>(
          std::min<uint64_t>(state->pending_emits, limit - emit_n));
      std::fill_n(emit_idx.data() + emit_n, take,
                  static_cast<uint32_t>(state->cur_idx));
      emit_n += take;
      state->pending_emits -= take;
      if (state->pending_emits == 0) {
        ++state->cur_idx;
      }
    }
    if (emit_n == 0) return false;
    const Status st = TileView::GatherInto(
        state->cur, std::span<const uint32_t>(emit_idx.data(), emit_n), arena,
        out, key_proj_, /*copy_strings=*/true, /*preserve_dict=*/false);
    if (!st.ok()) {
      // Restore cursor so a retryable OOM never drops gathered rows.
      state->cur_idx = saved_idx;
      state->pending_emits = saved_pending;
      out->Reset();
      return st;
    }
    return true;
  }

  SetOperationKind op_;
  size_t width_{0};
  size_t slots_{0};
  std::vector<size_t> key_proj_;
  // Keep `agg_exprs_` before `inner_` so raw pointers outlive `inner_`.
  std::shared_ptr<AggExprVec> agg_exprs_;
  std::shared_ptr<PipelineSource> inner_;
  FilterState serial_state_;
  std::unique_ptr<ParallelPull> parallel_;
  std::vector<OocSetOpExplainRef> explain_srcs_;
};

bool CanDelegateSetOpToGroupAgg(SetOperationKind op, const Schema& out_schema,
                                const std::vector<Schema>& child_schemas,
                                const std::vector<ValueType>& common_types) {
  if (op == SetOperationKind::kUnionAll || child_schemas.empty()) return false;
  const size_t width = child_schemas[0].ColumnCount();
  if (width == 0 || out_schema.ColumnCount() != width ||
      common_types.size() != width) {
    return false;
  }
  const size_t slots = SetCountSlots(op, child_schemas.size());
  if (slots == 0 || slots > 32U) return false;
  for (const Schema& s : child_schemas) {
    if (s.ColumnCount() != width) return false;
  }
  for (size_t c = 0; c < width; ++c) {
    const Column& oc = out_schema.GetColumn(c);
    const ValueType vt = oc.Type();
    if (oc.GetCollation() != 0 || oc.IsVector() || common_types[c] != vt) {
      return false;
    }
    if (vt != ValueType::kInt64 && vt != ValueType::kDate &&
        vt != ValueType::kTime && vt != ValueType::kDouble &&
        vt != ValueType::kVarChar && vt != ValueType::kBytes &&
        vt != ValueType::kTimestamp && vt != ValueType::kDatetime &&
        vt != ValueType::kInterval && vt != ValueType::kNumeric) {
      return false;
    }
    for (const Schema& s : child_schemas) {
      const Column& cc = s.GetColumn(c);
      if (cc.Type() != vt || cc.GetCollation() != 0 || cc.IsVector() ||
          cc.IsUnsigned() != oc.IsUnsigned() || cc.IsBool() != oc.IsBool()) {
        return false;
      }
      if (vt == ValueType::kNumeric &&
          (cc.NumericPrecision() != oc.NumericPrecision() ||
           cc.NumericScale() != oc.NumericScale())) {
        return false;
      }
    }
  }
  return true;
}

Column CloneSetOpKeyColumn(const Column& src, std::string name) {
  Column dst(std::move(name), src.Type());
  dst.SetUnsigned(src.IsUnsigned());
  dst.SetBool(src.IsBool());
  if (src.Type() == ValueType::kNumeric) {
    dst.SetNumericParameters(src.NumericPrecision(), src.NumericScale());
  }
  return dst;
}

// --- 3. OocSetOpCoordinator + OocSetOpInputSink ---

struct alignas(64) OocSetOpCoordinator::WorkerSlot {
  std::mutex mu;
  TileArena aug_arena{MakePipelineWireArena()};
};

struct OocSetOpCoordinator::ResidentGroups : SetOpGroupTable {
  using SetOpGroupTable::SetOpGroupTable;

  bool AccumulateIntegers(Probe& probe, size_t src_idx,
                          std::span<const TileColumnView> keys,
                          uint32_t phys_row) {
    return Accumulate(probe, src_idx, [&](const Row& stored) {
      for (size_t c = 0; c < keys.size(); ++c) {
        const auto& key = keys[c];
        const auto& v = stored[c];
        if (phys_row == kNullRowIndex || key.IsNullPhysical(phys_row)) {
          if (!v.IsNull()) return false;
          continue;
        }
        const int64_t iv = tile_detail::ReadIntPhysical(key, phys_row);
        if (v.type != key.logical_type || v.value.int_value != iv) return false;
        // Only negative bit patterns have distinct signed/unsigned values.
        if (key.logical_type == ValueType::kInt64 && v.value.int_value < 0 &&
            v.IsUnsigned() != key.IsUnsigned())
          return false;
      }
      return true;
    });
  }
};

OocSetOpCoordinator::OocSetOpCoordinator(SetOperationKind operation,
                                         Schema output_schema,
                                         std::vector<Schema> child_schemas)
    : operation_(operation),
      output_schema_(std::move(output_schema)),
      num_sources_(child_schemas.size()) {
  if (!child_schemas.empty()) {
    width_ = child_schemas[0].ColumnCount();
    // Stamp untagged text only when inputs agree on und:ci (no binary input);
    // conflicting schemas keep each value's own tag independent of branch
    // order.
    ResolveSetSchemaCollations(
        child_schemas.size(),
        [&](size_t i) -> const Schema& { return child_schemas[i]; }, *width_,
        &output_schema_, &col_has_ci_);
    common_type_status_ = InferCommonTypes(
        child_schemas.size(),
        [&](size_t i) -> const Schema& { return child_schemas[i]; },
        &common_types_);
    if (common_type_status_.ok() &&
        CanDelegateSetOpToGroupAgg(operation_, output_schema_, child_schemas,
                                   common_types_)) {
      const size_t width = *width_;
      const size_t slots = operation_ == SetOperationKind::kUnion
                               ? 0U
                               : SetCountSlots(operation_, num_sources_);
      std::vector<Column> in_cols;
      std::vector<Column> out_cols;
      std::vector<Expression> group_keys;
      in_cols.reserve(width + slots);
      out_cols.reserve(width + slots);
      group_keys.reserve(width);
      for (size_t c = 0; c < width; ++c) {
        const std::string kname = "__k" + std::to_string(c);
        in_cols.push_back(
            CloneSetOpKeyColumn(output_schema_.GetColumn(c), kname));
        out_cols.push_back(
            CloneSetOpKeyColumn(output_schema_.GetColumn(c), kname));
        group_keys.push_back(ColumnValueExp(kname));
      }
      agg_exprs_ =
          std::make_shared<std::vector<std::shared_ptr<AggregateExpression>>>();
      agg_exprs_->reserve(slots);
      std::vector<const AggregateExpression*> raw_aggs;
      raw_aggs.reserve(slots);
      for (size_t j = 0; j < slots; ++j) {
        const std::string sname = "__s" + std::to_string(j);
        in_cols.emplace_back(sname, ValueType::kInt64);
        out_cols.emplace_back("__c" + std::to_string(j), ValueType::kInt64);
        auto expr = std::make_shared<AggregateExpression>(
            AggregationType::kCount, ColumnValueExp(sname), false);
        raw_aggs.push_back(expr.get());
        agg_exprs_->push_back(std::move(expr));
      }
      group_agg_ = std::make_unique<OocGroupAggSink>(
          Schema("setop_in", std::move(in_cols)), std::move(group_keys),
          std::move(raw_aggs), Schema("setop_out", std::move(out_cols)),
          "SetOperation");
    }
  }
}

OocSetOpCoordinator::~OocSetOpCoordinator() {
  group_agg_initialized_.store(false, std::memory_order_release);
  group_agg_.reset();
  agg_exprs_.reset();
  worker_slots_.reset();
  group_agg_workers_ = 0;
  partitioner_.reset();
  groups_.reset();
  ReleaseCache(grant_cache_, true);
  consumer_guard_.reset();
}

void OocSetOpCoordinator::ReleaseAugArenasLocked() noexcept {
  if (worker_slots_ == nullptr) {
    return;
  }
  for (size_t i = 0; i < group_agg_workers_; ++i) {
    worker_slots_[i].aug_arena.ReleaseAll();
  }
}

Status OocSetOpCoordinator::EnsureGroupAggInitializedLocked(
    PipelineContext* ctx, size_t workers) {
  const size_t w = std::max<size_t>(1, workers);
  group_agg_initialized_.store(false, std::memory_order_release);
  group_agg_workers_ = 0;
  worker_slots_.reset();
  RETURN_IF_FAIL(group_agg_->Init(ctx, w));
  RETURN_IF_FAIL(
      RunAllocSafe([&]() { worker_slots_ = std::make_unique<WorkerSlot[]>(w); },
                   "setop worker slot alloc failed"));
  group_agg_workers_ = w;
  group_agg_initialized_.store(true, std::memory_order_release);
  return Status::kSuccess;
}

Status OocSetOpCoordinator::InitStage(PipelineContext* ctx, size_t worker_count,
                                      bool is_final) {
  RETURN_IF_FAIL(common_type_status_);
  const size_t req = std::max<size_t>(1, worker_count);
  std::scoped_lock lock(mu_);
  if (active_stages_ == 0 &&
      group_agg_demoted_.load(std::memory_order_acquire) &&
      group_agg_ != nullptr) {
    RETURN_IF_FAIL(DrainDemotedGroupAggLocked(ctx));
  }
  if (group_agg_ != nullptr &&
      !group_agg_demoted_.load(std::memory_order_acquire)) {
    size_t target = req;
    if (!is_final && num_sources_ > 1 && ctx != nullptr &&
        ctx->permitted_dop > target) {
      size_t budget = ctx->DopBudgetBytes();
      const size_t granted = ctx->grant.GrantedBytes();
      if (granted > 0) {
        const size_t used = ctx->grant.UsedBytes();
        budget = used >= granted ? 0 : std::min(budget, granted - used);
      }
      if (budget > 0 || ctx->grant.Unlimited()) {
        const size_t ceiling = ParallelWorkerCount(ctx->permitted_dop);
        const size_t max_dop = QueryMemoryGrant::ComputeEffectiveDop(
            ceiling, budget, size_t{128} << 10);
        target = std::max(target, max_dop);
      }
    }
    const bool was_init =
        group_agg_initialized_.load(std::memory_order_acquire);
    if (!was_init) {
      RETURN_IF_FAIL(EnsureGroupAggInitializedLocked(ctx, target));
      stage_workers_.store(req, std::memory_order_release);
    } else if (active_stages_ == 0) {
      if (req > group_agg_workers_ &&
          !group_agg_has_rows_.load(std::memory_order_acquire)) {
        RETURN_IF_FAIL(EnsureGroupAggInitializedLocked(ctx, target));
      }
      stage_workers_.store(req, std::memory_order_release);
    } else {
      // Keep `worker_slots_` and `group_agg_workers_` fixed while overlapping
      // stages are active; per-slot mutexes serialize concurrent callers.
      stage_workers_.store(
          std::max(stage_workers_.load(std::memory_order_relaxed), req),
          std::memory_order_release);
    }
  }
  ++active_stages_;
  return Status::kSuccess;
}

Status OocSetOpCoordinator::EndStage(PipelineContext* ctx) {
  std::scoped_lock lock(mu_);
  if (active_stages_ > 0) {
    --active_stages_;
  }
  if (active_stages_ > 0) {
    return Status::kSuccess;
  }
  stage_workers_.store(0, std::memory_order_release);
  ReleaseAugArenasLocked();
  if (group_agg_ != nullptr &&
      group_agg_demoted_.load(std::memory_order_acquire)) {
    return DrainDemotedGroupAggLocked(ctx);
  }
  return Status::kSuccess;
}

void OocSetOpCoordinator::AbandonStage() noexcept {
  std::scoped_lock lock(mu_);
  if (active_stages_ > 0) {
    --active_stages_;
  }
  if (active_stages_ == 0) {
    stage_workers_.store(0, std::memory_order_release);
    ReleaseAugArenasLocked();
  }
}

void OocSetOpCoordinator::RegisterExplainSource(
    const std::shared_ptr<PipelineSource>& src, std::string fallback_explain) {
  if (src == nullptr && fallback_explain.empty()) {
    return;
  }
  if (src != nullptr && fallback_explain.empty()) {
    CaptureSourceDumpSnapshot(src, &fallback_explain);
  }
  std::scoped_lock lock(mu_);
  explain_sources_.push_back(
      {.source = src, .fallback_explain = std::move(fallback_explain)});
}

Status OocSetOpCoordinator::TransitionToSpill(PipelineContext* ctx) {
  if (spilled_) {
    return Status::kSuccess;
  }
  budget_bytes_ = ctx->OperatorBudgetBytes();
  auto candidate = MakeSetOpPartitioner(
      ctx, budget_bytes_, width_.value_or(output_schema_.ColumnCount()));
  size_t iter = 0;
  // DISTINCT needs only presence per input. ALL must preserve multiplicities
  // in the existing tagged spill format.
  const bool all = operation_ == SetOperationKind::kIntersectAll ||
                   operation_ == SetOperationKind::kExceptAll;
  if (groups_) {
    for (auto& entry : groups_->entries) {
      RETURN_IF_FAIL(CoerceValuesToTypes(entry.row.values_, common_types_));
      const auto counts = entry.Counts(groups_->num_sources);
      for (size_t s = 0; s < counts.size(); ++s) {
        const uint64_t n = all ? counts[s] : (counts[s] != 0);
        for (uint64_t i = 0; i < n; ++i) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          Row tagged = entry.row;
          tagged.values_.emplace_back(static_cast<int64_t>(s));
          RETURN_IF_FAIL(candidate->AddRow(std::move(tagged)));
        }
      }
    }
    groups_.reset();
  }
  partitioner_ = std::move(candidate);
  mem_bytes_ = 0;
  ReleaseCache(grant_cache_);
  spilled_ = true;
  return Status::kSuccess;
}

bool OocSetOpCoordinator::TileMatchesDelegatedSchema(
    const TileView& input) const noexcept {
  if (!width_.has_value() || input.ColumnCount() != *width_ ||
      output_schema_.ColumnCount() != *width_) {
    return false;
  }
  for (size_t c = 0; c < *width_; ++c) {
    const TileColumnView& col = input.Col(c);
    if (col.has_mixed_collation || col.collation != Collation::kNone ||
        col.is_json) {
      return false;
    }
    if (col.IsAllNull()) {
      continue;
    }
    const Column& oc = output_schema_.GetColumn(c);
    if (col.is_heterogeneous || col.encoding == TileEncoding::kRowRef ||
        col.logical_type != oc.Type() || col.IsUnsigned() != oc.IsUnsigned() ||
        col.is_bool != oc.IsBool()) {
      return false;
    }
  }
  return true;
}

Status OocSetOpCoordinator::DrainDemotedGroupAggLocked(PipelineContext* ctx) {
  const bool was_init =
      group_agg_initialized_.exchange(false, std::memory_order_acq_rel);
  const bool had_rows =
      group_agg_has_rows_.exchange(false, std::memory_order_acq_rel);
  std::unique_ptr<OocGroupAggSink> agg = std::move(group_agg_);
  worker_slots_.reset();
  group_agg_workers_ = 0;
  std::shared_ptr<PipelineSource> src;
  TileArena pull_arena = MakePipelineWireArena();
  TileArena gather_arena = MakePipelineWireArena();
  TileView tile;
  TileView gathered;
  // Drop tiles/arenas and `src` before `agg_exprs_` so raw aggregate
  // pointers outlive `agg`/`src`, and clear `agg_exprs_` so DumpExplain
  // reflects the native fallback.
  ScopeExit cleanup([&]() noexcept {
    gathered.Reset();
    tile.Reset();
    gather_arena.ReleaseAll();
    pull_arena.ReleaseAll();
    src.reset();
    agg.reset();
    agg_exprs_.reset();
  });
  if (agg == nullptr || !was_init || !had_rows) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(agg->Combine(ctx));
  ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, finalized,
                   agg->Finalize(ctx));
  src = std::move(finalized);
  agg.reset();
  if (src == nullptr) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(src->Open(ctx));
  const size_t w = width_.value_or(output_schema_.ColumnCount());
  const bool is_union = operation_ == SetOperationKind::kUnion;
  const size_t slots = is_union ? 0U : SetCountSlots(operation_, num_sources_);
  const bool keep_all = operation_ == SetOperationKind::kIntersectAll ||
                        operation_ == SetOperationKind::kExceptAll;
  std::vector<size_t> key_proj;
  if (!is_union) {
    key_proj.resize(w);
    std::iota(key_proj.begin(), key_proj.end(), size_t{0});
  }
  std::array<uint32_t, kDefaultVectorSize> idx_buf;
  size_t iter = 0;
  for (;;) {
    RETURN_IF_FAIL(CheckOocCancel(ctx));
    tile.Reset();
    pull_arena.Reset();
    ASSIGN_OR_RETURN(bool, has,
                     src->NextTile(ctx, pull_arena, &tile, kDefaultVectorSize));
    if (!has) {
      break;
    }
    if (tile.Empty()) {
      continue;
    }
    if (is_union) {
      RETURN_IF_FAIL(ConsumeNativeLocked(ctx, 0, tile));
      continue;
    }
    for (size_t j = 0; j < slots; ++j) {
      size_t idx_n = 0;
      auto flush = [&]() -> Status {
        if (idx_n == 0) {
          return Status::kSuccess;
        }
        gathered.Reset();
        gather_arena.Reset();
        RETURN_IF_FAIL(TileView::GatherInto(
            tile, std::span<const uint32_t>(idx_buf.data(), idx_n),
            gather_arena, &gathered, key_proj, /*copy_strings=*/false,
            /*preserve_dict=*/false));
        idx_n = 0;
        const Status st = ConsumeNativeLocked(ctx, j, gathered);
        gathered.Reset();
        return st;
      };
      const TileColumnView& count_col = tile.Col(w + j);
      for (uint32_t r = 0; r < tile.Size(); ++r) {
        uint64_t cnt = ReadSetOpCountCell(count_col, tile.MapRow(r));
        if (!keep_all && cnt > 1) {
          cnt = 1;
        }
        while (cnt > 0) {
          RETURN_IF_FAIL(PollCancel(ctx, iter));
          const size_t take = static_cast<size_t>(
              std::min<uint64_t>(cnt, idx_buf.size() - idx_n));
          std::fill_n(idx_buf.data() + idx_n, take, r);
          idx_n += take;
          cnt -= take;
          if (idx_n == idx_buf.size()) {
            RETURN_IF_FAIL(flush());
          }
        }
      }
      RETURN_IF_FAIL(flush());
    }
  }
  return Status::kSuccess;
}

Status OocSetOpCoordinator::ConsumeDelegatedIntoSlotLocked(
    PipelineContext* ctx, size_t source_idx, size_t slot,
    const TileView& input) {
  if (!group_agg_has_rows_.load(std::memory_order_relaxed)) {
    group_agg_has_rows_.store(true, std::memory_order_release);
  }
  if (operation_ == SetOperationKind::kUnion) {
    return group_agg_->ConsumeTile(ctx, slot, input);
  }
  const size_t cols = input.ColumnCount();
  const size_t slots = SetCountSlots(operation_, num_sources_);
  const size_t target_slot = std::min(source_idx, slots - 1U);
  TileArena& aug_arena = worker_slots_[slot].aug_arena;
  aug_arena.Reset();
  TileView compacted;
  TileView aug;
  bool ok = false;
  ScopeExit cleanup([&]() noexcept {
    aug.Reset();
    compacted.Reset();
    if (ok) {
      aug_arena.Reset();
    } else {
      aug_arena.ReleaseAll();
    }
  });
  const TileView* base = &input;
  if (input.HasSelection()) {
    const uint32_t* sel = input.SelectionData();
    const size_t sz = input.Size();
    bool has_null_row = false;
    for (size_t r = 0; r < sz; ++r) {
      if (sel[r] == kNullRowIndex) {
        has_null_row = true;
        break;
      }
    }
    if (has_null_row) {
      RETURN_IF_FAIL(input.CompactInto(aug_arena, &compacted,
                                       /*copy_strings=*/false,
                                       /*preserve_dict=*/true));
      base = &compacted;
    }
  }
  const size_t phys_rows = base->PhysicalSize();
  ASSIGN_OR_RETURN(
      TileColumnView, one_col,
      TileColumnView::MakeConstValue(Value(int64_t{1}), phys_rows, aug_arena));
  ASSIGN_OR_RETURN(
      TileColumnView, null_col,
      TileColumnView::MakeConstNull(ValueType::kInt64,
                                    PhysType::FromLogical(ValueType::kInt64),
                                    phys_rows, aug_arena));
  RETURN_IF_FAIL(RunAllocSafe(
      [&]() {
        std::vector<TileColumnView> aug_cols;
        aug_cols.reserve(cols + slots);
        for (size_t c = 0; c < cols; ++c) {
          aug_cols.push_back(base->Col(c));
        }
        for (size_t j = 0; j < slots; ++j) {
          aug_cols.push_back(j == target_slot ? one_col : null_col);
        }
        aug.SetColumns(phys_rows, std::move(aug_cols));
        if (base->HasSelection()) {
          aug.SetSelection(base->SelectionData(), base->Size());
        }
      },
      "setop augmented tile alloc failed"));
  RETURN_IF_FAIL(group_agg_->ConsumeTile(ctx, slot, aug));
  ok = true;
  return Status::kSuccess;
}

Status OocSetOpCoordinator::ConsumeDelegatedLocked(PipelineContext* ctx,
                                                   size_t source_idx,
                                                   const TileView& input) {
  const size_t cols = input.ColumnCount();
  if (!width_.has_value() || *width_ != cols) {
    return InvalidArg(kColCountErr);
  }
  if (source_idx >= num_sources_) {
    return InvalidArg("set operation source index out of range");
  }
  if (!TileMatchesDelegatedSchema(input)) {
    group_agg_demoted_.store(true, std::memory_order_release);
    if (active_stages_ == 0) {
      RETURN_IF_FAIL(DrainDemotedGroupAggLocked(ctx));
    }
    return ConsumeNativeLocked(ctx, source_idx, input);
  }
  if (!group_agg_initialized_.load(std::memory_order_acquire)) {
    RETURN_IF_FAIL(EnsureGroupAggInitializedLocked(ctx, 1));
  }
  std::scoped_lock slot_lock(worker_slots_[0].mu);
  return ConsumeDelegatedIntoSlotLocked(ctx, source_idx, 0, input);
}

Status OocSetOpCoordinator::ConsumeFromSource(PipelineContext* ctx,
                                              size_t source_idx,
                                              size_t worker_id,
                                              const TileView& input) {
  RETURN_IF_FAIL(common_type_status_);
  if (input.Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  // Check atomic state before reading `group_agg_`, `group_agg_workers_`, or
  // `worker_slots_`.
  if (group_agg_initialized_.load(std::memory_order_acquire) &&
      !group_agg_demoted_.load(std::memory_order_acquire)) {
    const size_t stage_w = stage_workers_.load(std::memory_order_acquire);
    if (stage_w > 0) {
      const size_t cols = input.ColumnCount();
      if (!width_.has_value() || *width_ != cols) {
        return InvalidArg(kColCountErr);
      }
      if (source_idx >= num_sources_) {
        return InvalidArg("set operation source index out of range");
      }
      const size_t total_w = group_agg_workers_;
      if (worker_id >= stage_w || total_w == 0) {
        return InvalidArg("set operation worker_id out of range");
      }
      if (TileMatchesDelegatedSchema(input)) {
        const size_t slot = worker_id % total_w;
        std::scoped_lock slot_lock(worker_slots_[slot].mu);
        return ConsumeDelegatedIntoSlotLocked(ctx, source_idx, slot, input);
      }
      // Defer draining `group_agg_` until EndStage/Finalize so peer workers
      // finish without racing; `mu_` is acquired without holding any slot lock.
      group_agg_demoted_.store(true, std::memory_order_release);
      std::scoped_lock lock(mu_);
      return ConsumeNativeLocked(ctx, source_idx, input);
    }
  }
  return ConsumeFromSource(ctx, source_idx, input);
}

Status OocSetOpCoordinator::ConsumeFromSource(PipelineContext* ctx,
                                              size_t source_idx,
                                              const TileView& input) {
  RETURN_IF_FAIL(common_type_status_);
  if (input.Empty()) {
    return Status::kSuccess;
  }
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  std::scoped_lock lock(mu_);
  if (group_agg_ != nullptr &&
      !group_agg_demoted_.load(std::memory_order_acquire)) {
    return ConsumeDelegatedLocked(ctx, source_idx, input);
  }
  return ConsumeNativeLocked(ctx, source_idx, input);
}

Status OocSetOpCoordinator::ConsumeNativeLocked(PipelineContext* ctx,
                                                size_t source_idx,
                                                const TileView& input) {
  if (!native_initialized_) {
    native_initialized_ = true;
    consumer_guard_.emplace(&ctx->grant);
    budget_bytes_ = ctx->OperatorBudgetBytes();
    in_mem_budget_ =
        budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_, kMinBudget) : 0;
    grant_cache_.emplace(&ctx->grant,
                         ComputeOocGrantRefillBytes(budget_bytes_));
    type_widened_after_spill_ = false;
  } else if (!spilled_) {
    budget_bytes_ = ctx->OperatorBudgetBytes();
    in_mem_budget_ =
        budget_bytes_ > 0 ? std::max<size_t>(budget_bytes_, kMinBudget) : 0;
  }
  const size_t cols = input.ColumnCount();
  if (!width_.has_value()) {
    width_ = cols;
    common_types_.assign(cols, ValueType::kNull);
    col_has_ci_.assign(cols, false);
  } else if (*width_ != cols) {
    return InvalidArg(kColCountErr);
  }
  if (col_has_ci_.size() < cols) {
    col_has_ci_.resize(cols, false);
  }
  if (source_idx >= num_sources_)
    return InvalidArg("set operation source index out of range");
  const size_t slots = SetCountSlots(operation_, num_sources_);
  source_idx = std::min(source_idx, slots - 1);
  const bool force_spill = AlwaysSpill();
  // Once the common type is known, probe directly from the tile. Only a
  // new group or a spill needs an owned row. Widening still goes through the
  // ordinary coercion and partition transition below.
  // Homogeneous resolved numeric columns cannot widen or change collation
  // within the batch. Validate their layout once, including the miss path.
  bool resolved = common_types_.size() == cols;
  bool integers = true;
  for (size_t c = 0; resolved && c < cols; ++c) {
    const TileColumnView& column = input.Col(c);
    const ValueType type = column.logical_type;
    const bool integral =
        (type == ValueType::kInt64 || type == ValueType::kDate ||
         type == ValueType::kTime) &&
        column.encoding != TileEncoding::kRowRef &&
        (tile_detail::IsIntLikePhysKind(column.phys_type.kind) ||
         column.phys_type.kind == PhysTypeKind::kNull);
    const bool fixed_uncollated = integral || type == ValueType::kDouble ||
                                  type == ValueType::kTimestamp ||
                                  type == ValueType::kDatetime ||
                                  type == ValueType::kInterval;
    resolved = !column.is_heterogeneous && type == common_types_[c] &&
               fixed_uncollated;
    integers &= integral;
  }
  const bool fast_int_probe =
      !spilled_ && !force_spill && cols > 0 && resolved && integers;
  const std::span<const TileColumnView> keys = input.Columns();
  for (uint32_t r = 0; r < input.Size(); ++r) {
    std::optional<SetOpGroupTable::Probe> probed;
    if (!spilled_ && groups_ && fast_int_probe) {
      const uint32_t pr = input.MapRow(r);
      probed.emplace(SetRowPrefixHash::HashIntegers(keys, pr));
      if (groups_->AccumulateIntegers(*probed, source_idx, keys, pr)) continue;
    }
    Row row = input.RowAt(r);
    bool widened = false;
    if (!resolved) {
      for (size_t c = 0; c < cols; ++c) {
        if (row[c].IsNull()) {
          continue;
        }
        // Only untagged text adopts a unanimous und:ci column collation;
        // explicit binary tags are never overwritten (keeping UNION DISTINCT
        // commutative across branch order and aligned with DISTINCT/GROUP BY).
        if (col_has_ci_[c] && row[c].type == ValueType::kVarChar &&
            !row[c].IsJson() && row[c].Collation() == 0) {
          row[c].SetCollation(
              static_cast<uint8_t>(Collation::kCaseInsensitive));
        }
        const ValueType prev = common_types_[c];
        ASSIGN_OR_RETURN(ValueType, unified,
                         CommonSetValueType(prev, row[c].type));
        widened |= prev != ValueType::kNull && prev != unified;
        common_types_[c] = unified;
      }
      RETURN_IF_FAIL(CoerceValuesToTypes(row.values_, common_types_));
    }
    // Existing hashes cannot be probed under widened keys. Reuse the same
    // coercion and partitioning contract as a grant-driven transition.
    if (spilled_) {
      type_widened_after_spill_ |= widened;
    } else {
      if (!force_spill && !(widened && groups_)) {
        if (!groups_) {
          RETURN_IF_FAIL(RunAllocSafe(
              [&] { groups_ = std::make_unique<ResidentGroups>(cols, slots); },
              "set operation group initialization failed"));
        }
        size_t overflow_add = 0;
        ASSIGN_OR_RETURN(
            bool, accepted,
            groups_->AddRow(std::move(row), source_idx, in_mem_budget_,
                            grant_cache_, &mem_bytes_, probed, &overflow_add));
        if (!accepted && !ctx->grant.SpillRequested()) {
          const size_t grow_need = std::max(
              overflow_add, EstimateRowMemoryBytes(row) + size_t{65536});
          const size_t target_op =
              mem_bytes_ > std::numeric_limits<size_t>::max() - grow_need
                  ? std::numeric_limits<size_t>::max()
                  : mem_bytes_ + grow_need;
          if (ctx->TryGrowOperatorBudget(target_op, grow_need)) {
            budget_bytes_ = ctx->OperatorBudgetBytes();
            in_mem_budget_ = budget_bytes_ > 0
                                 ? std::max<size_t>(budget_bytes_, kMinBudget)
                                 : 0;
            ASSIGN_OR_RETURN(
                bool, retry_accepted,
                groups_->AddRow(std::move(row), source_idx, in_mem_budget_,
                                grant_cache_, &mem_bytes_, probed));
            accepted = retry_accepted;
          }
        }
        if (accepted) continue;
      }
      RETURN_IF_FAIL(TransitionToSpill(ctx));
    }
    row.values_.emplace_back(static_cast<int64_t>(source_idx));
    RETURN_IF_FAIL(partitioner_->AddRow(std::move(row)));
  }
  return Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSetOpCoordinator::Finalize(
    PipelineContext* ctx) {
  RETURN_IF_FAIL(common_type_status_);
  std::scoped_lock lock(mu_);
  stage_workers_.store(0, std::memory_order_release);
  ReleaseAugArenasLocked();
  if (group_agg_ != nullptr &&
      group_agg_demoted_.load(std::memory_order_acquire)) {
    RETURN_IF_FAIL(DrainDemotedGroupAggLocked(ctx));
  }
  if (group_agg_ != nullptr) {
    const size_t w = width_.value_or(output_schema_.ColumnCount());
    const size_t slots = SetCountSlots(operation_, num_sources_);
    if (!group_agg_initialized_.load(std::memory_order_acquire) ||
        !group_agg_has_rows_.load(std::memory_order_acquire)) {
      group_agg_initialized_.store(false, std::memory_order_release);
      group_agg_.reset();
      worker_slots_.reset();
      group_agg_workers_ = 0;
      return std::make_shared<OocSetOpAggFilterSource>(
          operation_, nullptr, w, slots, agg_exprs_, explain_sources_);
    }
    RETURN_IF_FAIL(group_agg_->Combine(ctx));
    ASSIGN_OR_RETURN(std::shared_ptr<PipelineSource>, agg_src,
                     group_agg_->Finalize(ctx));
    group_agg_initialized_.store(false, std::memory_order_release);
    group_agg_.reset();
    worker_slots_.reset();
    group_agg_workers_ = 0;
    return std::make_shared<OocSetOpAggFilterSource>(
        operation_, std::move(agg_src), w, slots, agg_exprs_, explain_sources_);
  }
  if (!native_initialized_ || !spilled_) {
    budget_bytes_ = ctx->OperatorBudgetBytes();
  }
  const size_t w = width_.value_or(output_schema_.ColumnCount());
  auto make_output = [&](SpillStore* store,
                         std::optional<PartitionLeafSet> leaves,
                         std::vector<Row> ready, StorePtr ready_store) {
    return std::make_shared<OocSetOpOutputSource>(
        operation_, output_schema_, SetCountSlots(operation_, num_sources_), w,
        common_types_, store, std::move(leaves), std::move(ready),
        std::move(ready_store), budget_bytes_, std::move(consumer_guard_),
        std::move(grant_cache_), explain_sources_);
  };
  if (!spilled_) {
    std::vector<Row> ready;
    StorePtr ready_store;
    if (groups_) {
      bool overflow = false;
      RETURN_IF_FAIL(EmitGroupEntries(ctx, operation_, *groups_, budget_bytes_,
                                      grant_cache_, mem_bytes_, mem_bytes_,
                                      ready, &ready_store, &overflow));
      groups_.reset();
    }
    return make_output(nullptr, std::nullopt, std::move(ready),
                       std::move(ready_store));
  }
  PartitionLeafSet leaves;
  RETURN_IF_FAIL(partitioner_->Finalize(&leaves));
  partitioner_.reset();
  if (type_widened_after_spill_) {
    auto repart = MakeSetOpPartitioner(ctx, budget_bytes_, w);
    size_t iter = 0;
    for (size_t i = 0; i < leaves.leaves.size(); ++i) {
      RETURN_IF_FAIL(ReadCoercedLeafInto(ctx, &ctx->spill_store,
                                         leaves.leaves[i], w, common_types_,
                                         repart.get(), iter));
      leaves.DropLeaf(i);
    }
    PartitionLeafSet re_leaves;
    RETURN_IF_FAIL(repart->Finalize(&re_leaves));
    leaves = std::move(re_leaves);
  }
  return make_output(&ctx->spill_store, std::move(leaves), {}, nullptr);
}

void OocSetOpCoordinator::DumpExplain(std::ostream& out, int indent) const {
  DumpSetOpExplainRefs(out, indent, explain_sources_,
                       /*r17_group_agg=*/agg_exprs_ != nullptr);
}

OocSetOpInputSink::OocSetOpInputSink(
    std::shared_ptr<OocSetOpCoordinator> coord, size_t source_idx,
    bool is_final, const std::shared_ptr<PipelineSource>& explain_src)
    : coord_(std::move(coord)),
      source_idx_(source_idx),
      is_final_(is_final),
      explain_src_(explain_src) {
  CaptureSourceDumpSnapshot(explain_src, &explain_fallback_);
}

OocSetOpInputSink::~OocSetOpInputSink() {
  if (stage_open_ && coord_ != nullptr) {
    coord_->AbandonStage();
  }
}

Status OocSetOpInputSink::Init(PipelineContext* ctx, size_t worker_count) {
  if (!explain_src_.expired() || !explain_fallback_.empty()) {
    coord_->RegisterExplainSource(explain_src_.lock(), explain_fallback_);
  }
  if (stage_open_) {
    RETURN_IF_FAIL(CloseStage(ctx));
  }
  RETURN_IF_FAIL(coord_->InitStage(ctx, worker_count, is_final_));
  stage_open_ = true;
  return Status::kSuccess;
}

Status OocSetOpInputSink::ConsumeTile(PipelineContext* ctx, size_t worker_id,
                                      const TileView& input) {
  return coord_->ConsumeFromSource(ctx, source_idx_, worker_id, input);
}

Status OocSetOpInputSink::CloseStage(PipelineContext* ctx) {
  if (!stage_open_) {
    return Status::kSuccess;
  }
  stage_open_ = false;
  return coord_ != nullptr ? coord_->EndStage(ctx) : Status::kSuccess;
}

Status OocSetOpInputSink::Combine(PipelineContext* ctx) {
  return CloseStage(ctx);
}

Status OocSetOpCoordinator::OnSpillRequested(PipelineContext* ctx) {
  std::scoped_lock lock(mu_);
  if (group_agg_initialized_.load(std::memory_order_acquire)) {
    const size_t w = group_agg_workers_;
    size_t locked = 0;
    ScopeExit unlock_slots([&]() noexcept {
      for (size_t s = locked; s > 0; --s) {
        worker_slots_[s - 1].mu.unlock();
      }
    });
    for (size_t s = 0; s < w; ++s) {
      worker_slots_[s].mu.lock();
      ++locked;
    }
    ReleaseAugArenasLocked();
    RETURN_IF_FAIL(group_agg_->OnSpillRequested(ctx));
  }
  if (native_initialized_) {
    if (!spilled_ && mem_bytes_ > 0) {
      RETURN_IF_FAIL(TransitionToSpill(ctx));
    }
    if (spilled_ && partitioner_ != nullptr) {
      RETURN_IF_FAIL(partitioner_->FlushStagedTiles());
    }
    if (grant_cache_.has_value()) {
      grant_cache_->FlushUnusedCache();
    }
  }
  return Status::kSuccess;
}

Status OocSetOpCoordinator::OnSpillRequested(PipelineContext* ctx,
                                             size_t worker_id) {
  const bool ga_init = group_agg_initialized_.load(std::memory_order_acquire);
  if (ga_init) {
    const size_t stage_w = stage_workers_.load(std::memory_order_acquire);
    if (stage_w == 0) {
      return worker_id == 0 ? OnSpillRequested(ctx) : Status::kSuccess;
    }
    const size_t total_w = group_agg_workers_;
    if (worker_id < stage_w && total_w > 0) {
      const size_t slot = worker_id % total_w;
      {
        std::scoped_lock slot_lock(worker_slots_[slot].mu);
        worker_slots_[slot].aug_arena.ReleaseAll();
        RETURN_IF_FAIL(group_agg_->OnSpillRequested(ctx, slot));
      }
      // Allow any worker to flush idle higher-indexed slots populated by an
      // earlier wider stage (worker 0 may already have exited on EOF). Lock
      // one slot at a time so concurrent InitStage/Consume/Spill stay safe.
      const size_t cur_stage_w = stage_workers_.load(std::memory_order_acquire);
      if (cur_stage_w > 0 && cur_stage_w < total_w) {
        for (size_t s = cur_stage_w; s < total_w; ++s) {
          std::scoped_lock idle_lock(worker_slots_[s].mu);
          if (s < stage_workers_.load(std::memory_order_acquire)) {
            continue;
          }
          worker_slots_[s].aug_arena.ReleaseAll();
          RETURN_IF_FAIL(group_agg_->OnSpillRequested(ctx, s));
        }
      }
    }
  }
  if (!ga_init || group_agg_demoted_.load(std::memory_order_acquire)) {
    std::scoped_lock lock(mu_);
    if (native_initialized_) {
      if (!spilled_ && mem_bytes_ > 0) {
        RETURN_IF_FAIL(TransitionToSpill(ctx));
      }
      if (spilled_ && partitioner_ != nullptr) {
        RETURN_IF_FAIL(partitioner_->FlushStagedTiles());
      }
      if (grant_cache_.has_value()) {
        grant_cache_->FlushUnusedCache();
      }
    }
  }
  return Status::kSuccess;
}

Status OocSetOpInputSink::OnSpillRequested(PipelineContext* ctx) {
  return coord_ != nullptr ? coord_->OnSpillRequested(ctx) : Status::kSuccess;
}

Status OocSetOpInputSink::OnSpillRequested(PipelineContext* ctx,
                                           size_t worker_id) {
  return coord_ != nullptr ? coord_->OnSpillRequested(ctx, worker_id)
                           : Status::kSuccess;
}

StatusOr<std::shared_ptr<PipelineSource>> OocSetOpInputSink::Finalize(
    PipelineContext* ctx) {
  RETURN_IF_FAIL(CloseStage(ctx));
  if (!is_final_) {
    return std::make_shared<RowVectorSource>(std::vector<Row>{},
                                             "SetOpStagingDone");
  }
  return coord_->Finalize(ctx);
}

void OocSetOpInputSink::DumpExplain(std::ostream& out, int indent) const {
  if (is_final_) {
    coord_->DumpExplain(out, indent);
  }
}

// --- 4. IncrementalSortSource ---

IncrementalSortSource::IncrementalSortSource(
    std::shared_ptr<PipelineSource> upstream_source,
    std::vector<std::shared_ptr<PipelineOperator>> ops, Schema schema,
    std::vector<OocSortSink::KeySpec> prefix_keys,
    std::vector<OocSortSink::KeySpec> suffix_keys)
    : upstream_source_(std::move(upstream_source)),
      upstream_ops_(std::move(ops)),
      schema_(std::move(schema)),
      prefix_keys_(std::move(prefix_keys)),
      suffix_keys_(std::move(suffix_keys)) {
  prefix_orders_ = BuildKeyOrders(prefix_keys_);
  suffix_orders_ = BuildKeyOrders(suffix_keys_);
}

Status IncrementalSortSource::Open(PipelineContext* ctx) {
  consumer_guard_.emplace(&ctx->grant);
  budget_bytes_ = ctx->OperatorBudgetBytes();
  group_cache_.emplace(&ctx->grant,
                       ComputeOocGrantRefillBytes(budget_bytes_, kMinBudget));
  txn_ = ctx->txn;
  in_tile_.Reset();
  in_arena_.ReleaseAll();
  in_idx_ = 0;
  in_mem_group_cursor_ = singleton_runs_ = 0;
  upstream_eof_ = has_lookahead_ = false;
  lookahead_row_ = Row();
  lookahead_prefix_ = Row();
  FreeVec(in_mem_group_rows_);
  group_sorter_.reset();
  singleton_row_.reset();
  fatal_error_ = Status::kSuccess;
  pending_out_.Release();
  RETURN_IF_FAIL(EnsureSuffixKeysResolved());
  return OpenStreamChain(ctx, upstream_source_, upstream_ops_);
}

Status IncrementalSortSource::EnsureSuffixKeysResolved() {
  if (suffix_keys_resolved_) {
    return Status::kSuccess;
  }
  cached_sort_keys_.clear();
  cached_computed_indices_.clear();
  cached_sort_keys_.reserve(suffix_keys_.size());
  const size_t base_cols = schema_.ColumnCount();
  for (size_t i = 0; i < suffix_keys_.size(); ++i) {
    int off = -1;
    if (const std::optional<size_t> cs = suffix_keys_[i].column_slot;
        cs.has_value()) {
      if (*cs >= base_cols) {
        return InvalidArg("sort key column index out of range");
      }
      off = static_cast<int>(*cs);
    } else if (suffix_keys_[i].expression &&
               suffix_keys_[i].expression->Type() == TypeTag::kColumnValue) {
      off = schema_.Offset(
          suffix_keys_[i].expression->AsColumnValue().GetColumnName());
    }
    size_t slot = off >= 0 ? static_cast<size_t>(off)
                           : base_cols + cached_computed_indices_.size();
    if (off < 0 ? WillAddExceedRaw(base_cols, cached_computed_indices_.size(),
                                   kMaxSlot)
                : slot > kMaxSlot) {
      return InvalidArg("sort key column index out of range");
    }
    if (off < 0) {
      cached_computed_indices_.push_back(i);
    }
    cached_sort_keys_.push_back({.column_index = static_cast<slot_t>(slot),
                                 .ascending = suffix_keys_[i].ascending,
                                 .nulls_first = suffix_keys_[i].nulls_first,
                                 .collation = suffix_keys_[i].collation});
  }
  suffix_keys_resolved_ = true;
  return Status::kSuccess;
}

StatusOr<Row> IncrementalSortSource::ExtractPrefix(const Row& row) {
  std::vector<Value> vals;
  RETURN_IF_FAIL(
      EvalAndObserveKeys(row, schema_, prefix_keys_, prefix_orders_, &vals));
  return Row(std::move(vals));
}

Status IncrementalSortSource::FillNextGroup(PipelineContext* ctx) {
  group_sorter_.reset();
  singleton_row_.reset();
  FreeVec(in_mem_group_rows_);
  in_mem_group_cursor_ = 0;
  ReleaseCache(group_cache_);
  RETURN_IF_FAIL(EnsureSuffixKeysResolved());
  const size_t base_cols = schema_.ColumnCount();
  const auto& sort_keys = cached_sort_keys_;
  const auto& computed = cached_computed_indices_;
  auto set_lookahead = [&](Row r, Row p) {
    lookahead_row_ = std::move(r);
    lookahead_prefix_ = std::move(p);
    has_lookahead_ = true;
  };
  auto next_row = [&](Row* r) -> StatusOr<bool> {
    while (in_idx_ >= in_tile_.Size()) {
      in_tile_.Reset();
      in_idx_ = 0;
      if (upstream_eof_) {
        in_arena_.ReleaseAll();
        return false;
      }
      if (ctx != nullptr && ctx->grant.SpillRequested()) {
        in_arena_.ReleaseAll();
      } else {
        in_arena_.Reset();
      }
      StatusOr<bool> got_or =
          PullStreamTile(ctx, upstream_source_.get(), upstream_ops_, in_arena_,
                         &in_tile_, kDefaultVectorSize, &upstream_eof_);
      if (!got_or.HasValue()) {
        in_tile_.Reset();
        in_arena_.ReleaseAll();
        return got_or.GetStatus();
      }
      if (!got_or.Value() || in_tile_.Empty()) {
        in_tile_.Reset();
        in_arena_.ReleaseAll();
        upstream_eof_ = true;
        return false;
      }
    }
    *r = in_tile_.RowAt(in_idx_);
    if (!computed.empty() && r->values_.size() != base_cols) {
      return InvalidArg("IncrementalSort upstream row width mismatch");
    }
    for (const size_t ci : computed) {
      ASSIGN_OR_RETURN(
          Value, kv,
          EvalRowExpression(suffix_keys_[ci].expression, schema_, *r));
      r->values_.push_back(std::move(kv));
    }
    for (size_t i = 0; i < sort_keys.size(); ++i) {
      RETURN_IF_FAIL(
          suffix_orders_[i].Observe((*r)[sort_keys[i].column_index]));
    }
    ++in_idx_;
    return true;
  };
  auto fail_closed = [&](const Status& st) -> Status {
    fatal_error_ = st;
    group_sorter_.reset();
    singleton_row_.reset();
    FreeVec(in_mem_group_rows_);
    in_mem_group_cursor_ = 0;
    ReleaseCache(group_cache_);
    in_tile_.Reset();
    in_arena_.ReleaseAll();
    consumer_guard_.reset();
    pending_out_.Release();
    return st;
  };
  if (!has_lookahead_) {
    Row first;
    ASSIGN_OR_RETURN(bool, got, next_row(&first));
    if (!got) {
      return Status::kSuccess;
    }
    StatusOr<Row> fp = ExtractPrefix(first);
    if (!fp.HasValue()) {
      return fail_closed(fp.GetStatus());
    }
    set_lookahead(std::move(first), fp.MoveValue());
  }
  const Row group_prefix = std::move(lookahead_prefix_);
  Row first_row = std::move(lookahead_row_);
  has_lookahead_ = false;
  auto prefix_eq = [this](const Row& a, const Row& b) {
    if (a.Count() != b.Count() || a.Count() != prefix_orders_.size()) {
      return false;
    }
    for (size_t i = 0; i < a.Count(); ++i) {
      if (prefix_orders_[i].Compare(a[i], b[i]) != 0) {
        return false;
      }
    }
    return true;
  };
  const Status group_st = [&]() -> Status {
    Row second_row;
    ASSIGN_OR_RETURN(bool, got_second, next_row(&second_row));
    if (!got_second) {
      ++singleton_runs_;
      singleton_row_ = std::move(first_row);
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Row, sp, ExtractPrefix(second_row));
    if (!prefix_eq(group_prefix, sp)) {
      ++singleton_runs_;
      singleton_row_ = std::move(first_row);
      set_lookahead(std::move(second_row), std::move(sp));
      return Status::kSuccess;
    }
    // Sort small/medium groups in memory (`OOC-16`); escalate on overflow.
    const bool force_spill = AlwaysSpill();
    budget_bytes_ = ctx->OperatorBudgetBytes();
    size_t cap =
        force_spill
            ? 0
            : (budget_bytes_ > 0 ? std::max<size_t>(kMinBudget, budget_bytes_)
                                 : size_t{4} << 20);
    SorterPtr sorter;
    size_t mem = 0;
    auto push_row = [&](Row&& r) -> Status {
      if (sorter != nullptr) {
        return sorter->AddRow(std::move(r));
      }
      const size_t add =
          EstimateRowMemoryBytes(r) + VecGrowthBytes(in_mem_group_rows_) + 8;
      bool fits = !force_spill && !WillAddExceedRaw(mem, add, cap) &&
                  (!group_cache_.has_value() || group_cache_->Reserve(add));
      if (!fits && !force_spill && !ctx->grant.SpillRequested()) {
        const size_t need_op = mem > std::numeric_limits<size_t>::max() - add
                                   ? std::numeric_limits<size_t>::max()
                                   : mem + add;
        if (ctx->TryGrowOperatorBudget(need_op, add)) {
          budget_bytes_ = ctx->OperatorBudgetBytes();
          cap = budget_bytes_ > 0 ? std::max<size_t>(kMinBudget, budget_bytes_)
                                  : size_t{4} << 20;
          fits = !WillAddExceedRaw(mem, add, cap) &&
                 (!group_cache_.has_value() || group_cache_->Reserve(add));
        }
      }
      if (!fits) {
        ExternalSorter::Options sopts = MakeOocSorterOptions(
            &ctx->spill_store, budget_bytes_, &ctx->grant, sort_keys);
        sopts.wave_stage_count = ctx->WaveStageCount();
        sopts.wave_start_used = ctx->WaveStartUsedBytes();
        sopts.follow_grant_budget =
            !force_spill && !ctx->grant.Unlimited() &&
            ProcessMemoryBudget::Global().OpMemoryOverrideBytes() == 0 &&
            !ctx->HasWaveMemoryOverride();
        sorter = std::make_unique<ExternalSorter>(std::move(sopts));
        for (Row& prev : in_mem_group_rows_) {
          RETURN_IF_FAIL(sorter->AddRow(std::move(prev)));
        }
        FreeVec(in_mem_group_rows_);
        mem = 0;
        ReleaseCache(group_cache_);
        return sorter->AddRow(std::move(r));
      }
      RETURN_IF_FAIL(PushRowWithRollback(
          in_mem_group_rows_, std::move(r), group_cache_, add,
          "incremental sort alloc failed", "incremental sort group too large"));
      mem += add;
      return Status::kSuccess;
    };
    RETURN_IF_FAIL(push_row(std::move(first_row)));
    RETURN_IF_FAIL(push_row(std::move(second_row)));
    size_t iter = 2;
    while (true) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      Row nxt;
      ASSIGN_OR_RETURN(bool, got, next_row(&nxt));
      if (!got) {
        break;
      }
      ASSIGN_OR_RETURN(Row, np, ExtractPrefix(nxt));
      if (!prefix_eq(group_prefix, np)) {
        set_lookahead(std::move(nxt), std::move(np));
        break;
      }
      RETURN_IF_FAIL(push_row(std::move(nxt)));
    }
    if (sorter != nullptr) {
      RETURN_IF_FAIL(sorter->Finish());
      group_sorter_ = std::move(sorter);
      return Status::kSuccess;
    }
    std::stable_sort(in_mem_group_rows_.begin(), in_mem_group_rows_.end(),
                     [&](const Row& lhs, const Row& rhs) {
                       static const Value kNull;
                       for (size_t i = 0; i < suffix_orders_.size(); ++i) {
                         const size_t c = sort_keys[i].column_index;
                         const int cmp = suffix_orders_[i].Compare(
                             c < lhs.Count() ? lhs[c] : kNull,
                             c < rhs.Count() ? rhs[c] : kNull);
                         if (cmp != 0) {
                           return cmp < 0;
                         }
                       }
                       return false;
                     });
    in_mem_group_cursor_ = 0;
    return Status::kSuccess;
  }();
  if (!group_st.ok()) {
    return fail_closed(group_st);
  }
  return Status::kSuccess;
}

StatusOr<bool> IncrementalSortSource::NextTile(PipelineContext* ctx,
                                               TileArena& arena, TileView* out,
                                               size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (!fatal_error_.ok()) {
    return fatal_error_;
  }
  if (!pending_out_.Empty()) {
    ASSIGN_OR_RETURN(size_t, committed,
                     pending_out_.Flush(arena, out, max_rows, &schema_));
    return committed > 0;
  }
  const size_t base_cols = schema_.ColumnCount();
  const uint32_t cap = ClampTileRows(max_rows);
  RETURN_IF_FAIL(pending_out_.Reserve(cap));
  auto emit = [&](Row r) -> Status {
    if (r.Count() > base_cols) {
      r.values_.resize(base_cols);
    }
    return pending_out_.Push(std::move(r));
  };
  while (pending_out_.Size() < cap) {
    if (singleton_row_.has_value()) {
      RETURN_IF_FAIL(emit(std::move(*singleton_row_)));
      singleton_row_.reset();
      continue;
    }
    if (in_mem_group_cursor_ < in_mem_group_rows_.size()) {
      while (pending_out_.Size() < cap &&
             in_mem_group_cursor_ < in_mem_group_rows_.size()) {
        RETURN_IF_FAIL(
            emit(std::move(in_mem_group_rows_[in_mem_group_cursor_++])));
      }
      if (in_mem_group_cursor_ >= in_mem_group_rows_.size()) {
        FreeVec(in_mem_group_rows_);
        in_mem_group_cursor_ = 0;
        ReleaseCache(group_cache_);
      }
      continue;
    }
    if (group_sorter_ != nullptr) {
      Row r;
      ASSIGN_OR_RETURN(bool, has, group_sorter_->NextRow(&r));
      if (has) {
        RETURN_IF_FAIL(emit(std::move(r)));
        continue;
      }
      group_sorter_.reset();
    }
    RETURN_IF_FAIL(FillNextGroup(ctx));
    if (!singleton_row_.has_value() && group_sorter_ == nullptr &&
        in_mem_group_cursor_ >= in_mem_group_rows_.size()) {
      in_tile_.Reset();
      in_arena_.ReleaseAll();
      consumer_guard_.reset();
      break;
    }
  }
  if (pending_out_.Empty()) {
    pending_out_.Release();
    return false;
  }
  ASSIGN_OR_RETURN(size_t, committed,
                   pending_out_.Flush(arena, out, max_rows, &schema_));
  return committed > 0;
}

void IncrementalSortSource::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

void IncrementalSortSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "IncrementalSort";
  if (singleton_runs_ != 0) {
    out << " singleton_runs=" << singleton_runs_;
  }
  if (!prefix_keys_.empty() && prefix_keys_.front().expression) {
    const Expression& p = prefix_keys_.front().expression;
    out << " presorted="
        << (p->Type() == TypeTag::kColumnValue
                ? p->AsColumnValue().GetColumnName().name
                : p->ToString());
  }
  out << " (prefix_keys=" << prefix_keys_.size()
      << ", suffix_keys=" << suffix_keys_.size() << ")\n";
  DumpStreamChain(out, indent + 2, true, upstream_source_, upstream_ops_);
}

// --- 5. MinMaxIndexSource ---

MinMaxIndexSource::MinMaxIndexSource(
    std::shared_ptr<PipelineSource> child_source, OpVec ops, Schema out_schema,
    size_t value_slot)
    : child_source_(std::move(child_source)),
      ops_(std::move(ops)),
      out_schema_(std::move(out_schema)),
      value_slot_(value_slot) {}

Status MinMaxIndexSource::Open(PipelineContext* ctx) {
  emitted_ = false;
  pending_out_.Release();
  return OpenStreamChain(ctx, child_source_, ops_);
}

StatusOr<bool> MinMaxIndexSource::NextTile(PipelineContext* ctx,
                                           TileArena& arena, TileView* out,
                                           size_t max_rows) {
  out->Reset();
  if (max_rows == 0) {
    return false;
  }
  if (!pending_out_.Empty()) {
    ASSIGN_OR_RETURN(size_t, committed,
                     pending_out_.Flush(arena, out, max_rows, &out_schema_));
    return committed > 0;
  }
  if (emitted_) {
    return false;
  }
  RETURN_IF_FAIL(pending_out_.Reserve(1));
  auto emit_single = [&](Value v) -> StatusOr<bool> {
    RETURN_IF_FAIL(pending_out_.Push(Row({std::move(v)})));
    emitted_ = true;
    ASSIGN_OR_RETURN(size_t, committed,
                     pending_out_.Flush(arena, out, max_rows, &out_schema_));
    return committed > 0;
  };
  TileArena pull_arena = MakePipelineWireArena();
  bool eof = false;
  while (!eof) {
    pull_arena.Reset();
    TileView batch;
    ASSIGN_OR_RETURN(bool, got,
                     PullStreamTile(ctx, child_source_.get(), ops_, pull_arena,
                                    &batch, 1, &eof));
    if (!got || batch.Empty()) {
      break;
    }
    if (value_slot_ >= batch.ColumnCount()) {
      return Corrupt("MinMaxIndex value_slot out of range");
    }
    for (uint32_t i = 0; i < batch.Size(); ++i) {
      if (!batch.IsNull(value_slot_, i)) {
        Value found = batch.ValueAt(value_slot_, i);
        batch.Reset();
        pull_arena.ReleaseAll();
        return emit_single(std::move(found));
      }
    }
  }
  pull_arena.ReleaseAll();
  return emit_single(Value());
}

void MinMaxIndexSource::Explain(std::ostream& out, int indent) const {
  DumpExplain(out, indent);
}

void MinMaxIndexSource::DumpExplain(std::ostream& out, int indent) const {
  out << Pad(indent) << "MinMaxIndex limit=1\n";
  DumpStreamChain(out, indent + 2, true, child_source_, ops_);
}

// --- 6. OocBitmapScanSource & OocMultiIndexCoveringSource ---

namespace {

using GuardEntry = std::pair<page_id_t, TransactionManager::IndexReadGuard>;

Row EncodeRowPositionKey(RowPosition pos) {
  return Row({Value(static_cast<int64_t>(pos.page_id >> 32)),
              Value(static_cast<int64_t>(pos.page_id & 0xFFFFFFFFULL)),
              Value(static_cast<int64_t>(pos.slot))});
}

StatusOr<RowPosition> TryDecodeRowPositionKey(const Row& r) {
  if (r.Count() < 3) {
    return Corrupt("truncated row-position key");
  }
  for (size_t i = 0; i < 3; ++i) {
    if (r[i].IsNull() || r[i].type != ValueType::kInt64) {
      return Corrupt("invalid row-position key");
    }
  }
  constexpr auto kHalfMax =
      static_cast<int64_t>(std::numeric_limits<uint32_t>::max());
  const int64_t hi = r[0].value.int_value;
  const int64_t lo = r[1].value.int_value;
  const int64_t sl = r[2].value.int_value;
  if (hi < 0 || hi > kHalfMax || lo < 0 || lo > kHalfMax || sl < 0 ||
      std::cmp_greater_equal(sl, kMaxSlot)) {
    return Corrupt("out-of-range row-position key");
  }
  const RowPosition pos{
      (static_cast<uint64_t>(hi) << 32) | static_cast<uint64_t>(lo),
      static_cast<slot_t>(sl)};
  if (!pos.IsValid()) {
    return Corrupt("invalid row-position key");
  }
  return pos;
}

bool PosBefore(const RowPosition& a, const RowPosition& b) noexcept {
  return a.page_id != b.page_id ? (a.page_id < b.page_id) : (a.slot < b.slot);
}

Status AdvanceUniquePos(ExternalSorter* sorter, bool* valid,
                        RowPosition* cur_pos, Row* cur_row = nullptr) {
  Row r;
  while (true) {
    ASSIGN_OR_RETURN(bool, got, sorter->NextRow(&r));
    if (!got) {
      *valid = false;
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(RowPosition, pos, TryDecodeRowPositionKey(r));
    if (*valid && pos == *cur_pos) {
      continue;
    }
    *cur_pos = pos;
    if (cur_row != nullptr) {
      *cur_row = std::move(r);
    }
    *valid = true;
    return Status::kSuccess;
  }
}

// Acquires fresh IndexReadGuards, scans all ranges, releases guards before
// Finish() merge I/O (`docs/lock_order.md`). Returns false on stale index.
template <typename RangeAt, typename EncodeFn>
StatusOr<bool> ScanRangesIntoSorters(PipelineContext* ctx, const Table& table,
                                     Transaction& txn, size_t count,
                                     size_t per_budget, RangeAt&& range_at,
                                     EncodeFn&& encode_fn,
                                     std::vector<SorterPtr>* out) {
  std::vector<page_id_t> roots;
  roots.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    roots.push_back(range_at(i).index->Root());
  }
  std::ranges::sort(roots);
  roots.erase(std::unique(roots.begin(), roots.end()), roots.end());
  std::vector<GuardEntry> held;
  held.reserve(roots.size());
  for (const page_id_t root : roots) {
    if (txn.IndexKeysMayBeStale(root)) {
      return false;
    }
    held.emplace_back(root, txn.AcquireIndexReadGuard(root));
    if (txn.IndexKeysMayBeStale(root)) {
      return false;
    }
  }
  const std::vector<OocSortKey> pos_keys = {
      {.column_index = 0}, {.column_index = 1}, {.column_index = 2}};
  out->clear();
  out->reserve(count);
  for (size_t i = 0; i < count; ++i) {
    const OocIndexRange& range = range_at(i);
    const auto git = std::ranges::find_if(held, [&](const GuardEntry& e) {
      return e.first == range.index->Root();
    });
    if (git == held.end()) {
      return false;
    }
    auto sorter = std::make_unique<ExternalSorter>(
        MakeOocSorterOptions(&ctx->spill_store, per_budget, &ctx->grant,
                             pos_keys, std::nullopt, true));
    IndexScanIterator it(table, *range.index, txn, range.begin_key,
                         range.end_key, true, false, &git->second);
    size_t iter = 0;
    for (; it.IsValid(); ++it) {
      RETURN_IF_FAIL(PollCancel(ctx, iter));
      if (it.Position().IsValid()) {
        RETURN_IF_FAIL(sorter->AddRow(encode_fn(i, it)));
      }
    }
    RETURN_IF_FAIL(it.GetStatus());
    out->push_back(std::move(sorter));
  }
  held.clear();
  for (auto& sorter : *out) {
    RETURN_IF_FAIL(sorter->Finish());
  }
  return true;
}

template <typename Cursors, typename PosFn, typename AdvFn>
StatusOr<bool> IntersectPosCursors(Cursors& cs, PosFn&& pos_at, AdvFn&& adv_fn,
                                   RowPosition* out_pos) {
  while (true) {
    RowPosition max_pos = pos_at(cs[0]);
    bool all_valid = cs[0].valid, all_equal = true;
    for (size_t i = 1; i < cs.size(); ++i) {
      if (!cs[i].valid) {
        all_valid = false;
        break;
      }
      const RowPosition p = pos_at(cs[i]);
      if (p != max_pos) {
        all_equal = false;
        if (PosBefore(max_pos, p)) {
          max_pos = p;
        }
      }
    }
    if (!all_valid) {
      return false;
    }
    if (all_equal) {
      *out_pos = max_pos;
      return true;
    }
    for (auto& c : cs) {
      while (c.valid && PosBefore(pos_at(c), max_pos)) {
        RETURN_IF_FAIL(adv_fn(c));
      }
    }
  }
}

StatusOr<bool> PassesWhere(const Expression& where,
                           const std::vector<Expression>& conjuncts,
                           const Row& row, const Schema& schema) {
  if (!where) {
    return true;
  }
  return relational_detail::EvaluateConjunctsTolerant(
      conjuncts,
      [&](const Expression& c) { return c->TryEvaluate(row, schema); });
}

Status InitFallbackSource(PipelineContext* ctx,
                          const OocScanFallbackFactory& factory,
                          std::shared_ptr<PipelineSource>* out, const char* tag,
                          StatusCode null_code) {
  if (!factory) {
    return InvalidArg(tag);
  }
  *out = factory(ctx);
  if (*out == nullptr) {
    return StatusError(null_code, tag);
  }
  return (*out)->Open(ctx);
}

template <typename Cursors, typename AdvFn>
Status InitPosCursors(std::vector<SorterPtr>& sorters, Cursors& cs,
                      AdvFn&& adv_fn) {
  for (size_t i = 0; i < sorters.size(); ++i) {
    cs[i].sorter = std::move(sorters[i]);
    cs[i].valid = false;
    RETURN_IF_FAIL(adv_fn(cs[i]));
  }
  return Status::kSuccess;
}

}  // namespace

OocBitmapScanSource::OocBitmapScanSource(
    const Table* table, std::vector<OocIndexRange> ranges, bool is_and,
    Expression where, Schema schema, OocScanFallbackFactory fallback_factory)
    : table_(table),
      ranges_(std::move(ranges)),
      is_and_(is_and),
      where_(std::move(where)),
      where_conjuncts_(SplitConjuncts(where_)),
      schema_(std::move(schema)),
      fallback_factory_(std::move(fallback_factory)) {}

Status OocBitmapScanSource::AdvanceCursor(SortedPosCursor* c) {
  return AdvanceUniquePos(c->sorter.get(), &c->valid, &c->cur);
}

Status OocBitmapScanSource::Open(PipelineContext* ctx) {
  txn_ = ctx->txn;
  cursors_.clear();
  last_emitted_pos_.reset();
  scanned_positions_ = 0;
  fallback_full_scan_ = false;
  fallback_source_.reset();
  if (table_ == nullptr || txn_ == nullptr) {
    return InvalidArg("invalid BitmapScan state");
  }
  if (ranges_.empty()) {
    return Status::kSuccess;
  }
  // No per-sorter 16 KiB floor so N ranges cannot hold 16 KiB * N.
  std::vector<SorterPtr> sorters;
  ASSIGN_OR_RETURN(
      bool, fresh,
      ScanRangesIntoSorters(
          ctx, *table_, txn_->txn_, ranges_.size(),
          ctx->OperatorBudgetBytes() / ranges_.size(),
          [&](size_t i) -> const OocIndexRange& { return ranges_[i]; },
          [](size_t, IndexScanIterator& it) {
            return EncodeRowPositionKey(it.Position());
          },
          &sorters));
  if (!fresh) {
    fallback_full_scan_ = true;
    return InitFallbackSource(ctx, fallback_factory_, &fallback_source_,
                              "BitmapScan fallback unavailable",
                              StatusCode::kInvalidArgument);
  }
  cursors_.resize(sorters.size());
  return InitPosCursors(sorters, cursors_,
                        [](SortedPosCursor& c) { return AdvanceCursor(&c); });
}

StatusOr<bool> OocBitmapScanSource::NextPosition(RowPosition* out) {
  if (cursors_.empty()) {
    return false;
  }
  if (!is_and_) {
    while (true) {
      size_t best = cursors_.size();
      for (size_t i = 0; i < cursors_.size(); ++i) {
        if (cursors_[i].valid &&
            (best == cursors_.size() ||
             PosBefore(cursors_[i].cur, cursors_[best].cur))) {
          best = i;
        }
      }
      if (best == cursors_.size()) {
        return false;
      }
      const RowPosition picked = cursors_[best].cur;
      for (SortedPosCursor& c : cursors_) {
        while (c.valid && c.cur == picked) {
          RETURN_IF_FAIL(AdvanceCursor(&c));
        }
      }
      if (!last_emitted_pos_.has_value() || *last_emitted_pos_ != picked) {
        last_emitted_pos_ = picked;
        *out = picked;
        return true;
      }
    }
  }
  ASSIGN_OR_RETURN(
      bool, found,
      IntersectPosCursors(
          cursors_, [](const SortedPosCursor& c) { return c.cur; },
          [](SortedPosCursor& c) { return AdvanceCursor(&c); }, out));
  if (found) {
    for (auto& c : cursors_) {
      RETURN_IF_FAIL(AdvanceCursor(&c));
    }
  }
  return found;
}

StatusOr<bool> OocBitmapScanSource::NextTile(PipelineContext* ctx,
                                             TileArena& arena, TileView* out,
                                             size_t max_rows) {
  if (fallback_full_scan_) {
    return fallback_source_->NextTile(ctx, arena, out, max_rows);
  }
  out->Reset();
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (max_rows == 0) {
    return false;
  }
  const uint32_t cap = ClampTileRows(max_rows);
  OutTileBuilder out_b(pending_out_, arena, schema_, cap,
                       /*keep_pos=*/true);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  size_t iter = 0;
  while (out_b.Size() < cap) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    RowPosition pos;
    ASSIGN_OR_RETURN(bool, got, NextPosition(&pos));
    if (!got) {
      break;
    }
    ++scanned_positions_;
    StatusOr<Row> row_or =
        table_->Read(txn_->txn_, pos, /*resolve_head=*/false);
    if (row_or.GetStatus() == Status::kNotExists) {
      continue;
    }
    RETURN_IF_FAIL(row_or.GetStatus());
    ASSIGN_OR_RETURN(
        bool, pass,
        PassesWhere(where_, where_conjuncts_, row_or.Value(), schema_));
    if (pass) {
      RETURN_IF_FAIL(out_b.Append(row_or.MoveValue(), pos));
    }
  }
  return out_b.Finish(out);
}

void OocBitmapScanSource::DumpExplain(std::ostream& out, int indent) const {
  if (fallback_full_scan_ && fallback_source_ != nullptr) {
    fallback_source_->DumpExplain(out, indent);
    return;
  }
  const std::string pad = Pad(indent);
  out << pad << (is_and_ ? "BitmapAnd" : "BitmapOr") << "\n"
      << pad << "  BitmapHeapScan: (" << scanned_positions_ << " positions)\n";
  if (where_) {
    out << pad << "  Recheck: " << *where_ << "\n";
  }
}

OocMultiIndexCoveringSource::OocMultiIndexCoveringSource(
    const Table* table, std::vector<OocIndexRange> participants,
    Expression where, std::vector<slot_t> covered_slots, Schema output_schema,
    bool force_fallback, OocScanFallbackFactory fallback_factory)
    : table_(table),
      where_(std::move(where)),
      where_conjuncts_(SplitConjuncts(where_)),
      covered_slots_(std::move(covered_slots)),
      output_schema_(std::move(output_schema)),
      force_fallback_(force_fallback),
      fallback_factory_(std::move(fallback_factory)) {
  participants_.reserve(participants.size());
  for (OocIndexRange& range : participants) {
    ParticipantState ps;
    ps.range = std::move(range);
    std::unordered_map<slot_t, size_t> img;
    size_t off = 0;
    for (const slot_t k : ps.range.index->sc_.key_) {
      img.emplace(k, off++);
    }
    for (const slot_t inc : ps.range.index->sc_.include_) {
      img.emplace(inc, off++);
    }
    for (size_t c = 0; c < covered_slots_.size(); ++c) {
      if (const auto it = img.find(covered_slots_[c]); it != img.end()) {
        ps.fills.emplace_back(c, it->second);
      }
    }
    participants_.push_back(std::move(ps));
  }
}

Status OocMultiIndexCoveringSource::BuildFallbackScan(PipelineContext* ctx) {
  return InitFallbackSource(ctx, fallback_factory_, &fallback_source_,
                            "MultiIndexCoveringScan fallback unavailable",
                            StatusCode::kUnknown);
}

Status OocMultiIndexCoveringSource::AdvanceParticipant(ParticipantState* p) {
  return AdvanceUniquePos(p->sorter.get(), &p->valid, &p->cur_pos, &p->cur_row);
}

Status OocMultiIndexCoveringSource::Open(PipelineContext* ctx) {
  txn_ = ctx->txn;
  fallback_source_.reset();
  if (table_ == nullptr || txn_ == nullptr) {
    return InvalidArg("invalid MultiIndexCoveringScan state");
  }
  std::vector<SorterPtr> sorters;
  bool fresh = false;
  if (!force_fallback_ && !participants_.empty()) {
    const size_t total = ctx->OperatorBudgetBytes();
    const size_t per_budget =
        total == 0 ? 0 : std::max<size_t>(1, total / participants_.size());
    ASSIGN_OR_RETURN(
        bool, ok,
        ScanRangesIntoSorters(
            ctx, *table_, txn_->txn_, participants_.size(), per_budget,
            [&](size_t i) -> const OocIndexRange& {
              return participants_[i].range;
            },
            [&](size_t i, IndexScanIterator& iter) {
              Row encoded = EncodeRowPositionKey(iter.Position());
              Row image;
              const bool index_only = iter.TryReadIndexOnly(&image);
              encoded.values_.emplace_back(
                  static_cast<int64_t>(index_only ? 0 : 1));
              if (index_only) {
                for (const auto& [out_col, entry_idx] :
                     participants_[i].fills) {
                  (void)out_col;
                  encoded.values_.push_back(
                      entry_idx < image.Count() ? image[entry_idx] : Value());
                }
              }
              return encoded;
            },
            &sorters));
    fresh = ok;
  }
  if (!fresh) {
    return BuildFallbackScan(ctx);
  }
  return InitPosCursors(sorters, participants_, [](ParticipantState& p) {
    return AdvanceParticipant(&p);
  });
}

StatusOr<bool> OocMultiIndexCoveringSource::NextTile(PipelineContext* ctx,
                                                     TileArena& arena,
                                                     TileView* out,
                                                     size_t max_rows) {
  if (fallback_source_ != nullptr) {
    return fallback_source_->NextTile(ctx, arena, out, max_rows);
  }
  out->Reset();
  RETURN_IF_FAIL(CheckOocCancel(ctx));
  if (max_rows == 0) {
    return false;
  }
  const uint32_t cap = ClampTileRows(max_rows);
  OutTileBuilder out_b(pending_out_, arena, output_schema_, cap,
                       /*keep_pos=*/true);
  if (!out_b.Empty()) {
    return out_b.Finish(out);
  }
  RETURN_IF_FAIL(out_b.Reserve());
  size_t iter = 0;
  while (out_b.Size() < cap) {
    RETURN_IF_FAIL(PollCancel(ctx, iter));
    RowPosition max_pos;
    ASSIGN_OR_RETURN(
        bool, found,
        IntersectPosCursors(
            participants_, [](const ParticipantState& p) { return p.cur_pos; },
            [](ParticipantState& p) { return AdvanceParticipant(&p); },
            &max_pos));
    if (!found) {
      break;
    }
    bool need_heap = false;
    Row assembled;
    assembled.values_.resize(output_schema_.ColumnCount());
    for (const ParticipantState& ps : participants_) {
      const Row& r = ps.cur_row;
      if (r.Count() <= 3 || r[3].value.int_value != 0) {
        need_heap = true;
        break;
      }
      for (size_t k = 0; k < ps.fills.size(); ++k) {
        const size_t out_col = ps.fills[k].first;
        if (4 + k < r.Count() && out_col < assembled.values_.size()) {
          assembled.values_[out_col] = r[4 + k];
        }
      }
    }
    for (ParticipantState& ps : participants_) {
      RETURN_IF_FAIL(AdvanceParticipant(&ps));
    }
    if (need_heap) {
      StatusOr<Row> row_or =
          table_->Read(txn_->txn_, max_pos, /*resolve_head=*/false);
      if (row_or.GetStatus() == Status::kNotExists) {
        continue;
      }
      RETURN_IF_FAIL(row_or.GetStatus());
      const Row& heap = row_or.Value();
      for (size_t i = 0; i < covered_slots_.size(); ++i) {
        if (covered_slots_[i] >= heap.Count()) {
          return Corrupt("covering scan column is outside the heap row");
        }
        if (i >= assembled.values_.size()) {
          return Corrupt("covering scan slot is outside the output row");
        }
        assembled.values_[i] = heap[covered_slots_[i]];
      }
    }
    ASSIGN_OR_RETURN(
        bool, pass,
        PassesWhere(where_, where_conjuncts_, assembled, output_schema_));
    if (pass) {
      RETURN_IF_FAIL(out_b.Append(std::move(assembled), max_pos));
    }
  }
  return out_b.Finish(out);
}

void OocMultiIndexCoveringSource::DumpExplain(std::ostream& out,
                                              int indent) const {
  if (fallback_source_ != nullptr) {
    fallback_source_->DumpExplain(out, indent);
    return;
  }
  const std::string pad = Pad(indent);
  out << pad << "MultiIndexCoveringScan: " << participants_.size()
      << " indexes\n";
  for (const ParticipantState& ps : participants_) {
    out << pad << "  Cover: " << ps.range.index->sc_.name_ << " on "
        << table_->GetSchema().Name() << "\n";
  }
  if (where_) {
    out << pad << "  Recheck: " << *where_ << "\n";
  }
}

}  // namespace tinylamb
