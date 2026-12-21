/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tile_builtin.hpp"

#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <exception>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "common/value_type.hpp"
#include "expression/constant_value.hpp"
#include "expression/data_chunk.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/expression.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/function_registry.hpp"
#include "expression/interval_expression.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "transaction/transaction.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/numeric.hpp"
#include "type/row.hpp"
#include "type/schema.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

constexpr uint32_t kWordsShift = 6U;

[[nodiscard]] constexpr size_t BitmapWords(uint32_t count) noexcept {
  return (static_cast<size_t>(count) + 63U) >> kWordsShift;
}

[[nodiscard]] constexpr bool BitIsSet(const uint64_t* bitmap,
                                      uint32_t row) noexcept {
  return ((bitmap[row >> kWordsShift] >> (row & 63U)) & 1U) != 0U;
}

inline void SetBit(uint64_t* bitmap, uint32_t row) noexcept {
  bitmap[row >> kWordsShift] |= (uint64_t{1} << (row & 63U));
}

[[nodiscard]] std::string AsciiLowerCopy(std::string_view text) {
  std::string out(text);
  std::ranges::transform(out, out.begin(), [](char c) {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
  });
  return out;
}

[[nodiscard]] bool IsValidInputEncoding(const TileColView& col) noexcept {
  switch (col.encoding) {
    case TileColEncoding::kNull:
      return true;
    case TileColEncoding::kInt64:
      return col.type == ValueType::kInt64 || col.type == ValueType::kDate ||
             col.type == ValueType::kTime;
    case TileColEncoding::kDouble:
      return col.type == ValueType::kDouble;
    case TileColEncoding::kStringSlice:
      return col.type == ValueType::kVarChar || col.type == ValueType::kBytes;
    case TileColEncoding::kDecimal64:
    case TileColEncoding::kDecimal128:
      return col.type == ValueType::kNumeric &&
             col.decimal_scale <= Numeric128::kMaxNumericScale;
    case TileColEncoding::kNumeric128:
      return col.type == ValueType::kNumeric;
    case TileColEncoding::kTimestamp:
      return col.type == ValueType::kTimestamp ||
             col.type == ValueType::kDatetime;
    case TileColEncoding::kInterval:
      return col.type == ValueType::kInterval;
    case TileColEncoding::kValue:
      return true;
  }
  return false;
}

[[nodiscard]] bool IsValidOutputEncoding(const TileColOut& col,
                                         uint32_t count) noexcept {
  if (col.encoding == TileColEncoding::kNull) {
    return true;
  }
  if (count > 0 && (col.data == nullptr || col.null_bitmap == nullptr)) {
    return false;
  }
  TileColView as_view{.data = col.data,
                      .null_bitmap = col.null_bitmap,
                      .type = col.type,
                      .encoding = col.encoding,
                      .decimal_scale = col.decimal_scale,
                      .collation = col.collation,
                      .flags = col.flags};
  return IsValidInputEncoding(as_view);
}

// Reads lane `row` (or lane 0 when kTileColFlagConstant is set) without ever
// dereferencing `col.data` on NULL lanes or kNull columns.
[[nodiscard]] StatusOr<Value> ReadTileCell(const TileColView& col,
                                           uint32_t row) {
  if (col.encoding == TileColEncoding::kNull) {
    return Value{};
  }
  const uint32_t idx = (col.flags & kTileColFlagConstant) != 0U ? 0U : row;
  if (col.null_bitmap != nullptr && BitIsSet(col.null_bitmap, idx)) {
    return Value{};
  }
  if (col.data == nullptr) {
    return StatusError(StatusCode::kInvalidArgument,
                       "tile input column data is null on a non-NULL lane");
  }
  switch (col.encoding) {
    case TileColEncoding::kNull:
      return Value{};
    case TileColEncoding::kInt64: {
      const int64_t v = static_cast<const int64_t*>(col.data)[idx];
      if (col.type == ValueType::kDate) {
        return Value::DateFromDays(v);
      }
      if (col.type == ValueType::kTime) {
        if (!IsValidTimeNanos(v)) {
          return StatusError(StatusCode::kCorrupt,
                             "tile input TIME nanoseconds out of range");
        }
        return Value::TimeFromNanos(v);
      }
      Value val(v);
      if ((col.flags & kTileColFlagUnsigned) != 0U || col.collation == 3U) {
        val.SetUnsigned();
      } else if ((col.flags & kTileColFlagBoolTag) != 0U ||
                 col.collation == 4U) {
        val.SetCollation(4U);
      }
      return val;
    }
    case TileColEncoding::kDouble:
      return Value(static_cast<const double*>(col.data)[idx]);
    case TileColEncoding::kStringSlice: {
      const StringSlice& slice = static_cast<const StringSlice*>(col.data)[idx];
      const std::string_view sv = slice.View();
      if (col.type == ValueType::kBytes) {
        return Value::Bytes(sv);
      }
      Value val{std::string(sv)};
      if ((col.flags & kTileColFlagJson) != 0U || col.collation == 5U) {
        val.SetJson();
      } else if (col.collation != 0U) {
        val.SetCollation(col.collation);
      }
      return val;
    }
    case TileColEncoding::kDecimal64: {
      const int64_t raw = static_cast<const int64_t*>(col.data)[idx];
      if (!IsValidDecimal64Unscaled(raw)) {
        return StatusError(StatusCode::kCorrupt,
                           "tile input Decimal64 unscaled value out of range");
      }
      return Value::Numeric(Decimal64ToNumeric(raw, col.decimal_scale));
    }
    case TileColEncoding::kDecimal128: {
      const Decimal128Bits bits =
          static_cast<const Decimal128Bits*>(col.data)[idx];
      if (!IsValidDecimal128Bits(bits)) {
        return StatusError(StatusCode::kCorrupt,
                           "tile input Decimal128 unscaled value out of range");
      }
      return Value::Numeric(bits.ToNumeric(col.decimal_scale));
    }
    case TileColEncoding::kNumeric128:
      return Value::Numeric(static_cast<const Numeric128*>(col.data)[idx]);
    case TileColEncoding::kTimestamp: {
      const TimestampValue ts =
          static_cast<const TimestampValue*>(col.data)[idx];
      if (!ts.IsValid()) {
        return StatusError(StatusCode::kCorrupt,
                           "tile input timestamp value is invalid");
      }
      return col.type == ValueType::kDatetime ? Value::Datetime(ts)
                                              : Value::Timestamp(ts);
    }
    case TileColEncoding::kInterval:
      return Value::Interval(static_cast<const IntervalValue*>(col.data)[idx]);
    case TileColEncoding::kValue:
      return static_cast<const Value*>(col.data)[idx];
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unknown tile input encoding");
}

void ScrubOutLane(TileColOut& out, uint32_t row) noexcept {
  switch (out.encoding) {
    case TileColEncoding::kNull:
      return;
    case TileColEncoding::kInt64:
    case TileColEncoding::kDecimal64:
      static_cast<int64_t*>(out.data)[row] = 0;
      return;
    case TileColEncoding::kDouble:
      static_cast<double*>(out.data)[row] = 0.0;
      return;
    case TileColEncoding::kStringSlice:
      static_cast<StringSlice*>(out.data)[row] = StringSlice{};
      return;
    case TileColEncoding::kDecimal128:
      static_cast<Decimal128Bits*>(out.data)[row] = Decimal128Bits{};
      return;
    case TileColEncoding::kNumeric128:
      static_cast<Numeric128*>(out.data)[row] = Numeric128{};
      return;
    case TileColEncoding::kTimestamp:
      static_cast<TimestampValue*>(out.data)[row] = TimestampValue{};
      return;
    case TileColEncoding::kInterval:
      static_cast<IntervalValue*>(out.data)[row] = IntervalValue{};
      return;
    case TileColEncoding::kValue:
      static_cast<Value*>(out.data)[row] = Value{};
      return;
  }
}

void WriteNullLane(TileColOut& out, uint32_t row) noexcept {
  ScrubOutLane(out, row);
  if (out.null_bitmap != nullptr) {
    SetBit(out.null_bitmap, row);
  }
}

[[nodiscard]] Status WriteTileCell(TileColOut& out, uint32_t row, Value val,
                                   LambStageArena* arena) {
  if (val.IsNull()) {
    WriteNullLane(out, row);
    return Status::kSuccess;
  }
  switch (out.encoding) {
    case TileColEncoding::kNull:
      return StatusError(
          StatusCode::kInvalidArgument,
          "non-NULL builtin result cannot be written to a kNull tile output");
    case TileColEncoding::kInt64: {
      auto* dst = static_cast<int64_t*>(out.data);
      if (out.type == ValueType::kDate) {
        if (val.type != ValueType::kDate) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected DATE result");
        }
        dst[row] = val.AsDateDays();
        return Status::kSuccess;
      }
      if (out.type == ValueType::kTime) {
        if (val.type != ValueType::kTime) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected TIME result");
        }
        dst[row] = val.AsTimeNanos();
        return Status::kSuccess;
      }
      const bool expect_unsigned =
          (out.flags & kTileColFlagUnsigned) != 0U || out.collation == 3U;
      const bool expect_bool_tag =
          (out.flags & kTileColFlagBoolTag) != 0U || out.collation == 4U;
      if (val.type != ValueType::kInt64 ||
          val.IsUnsigned() != expect_unsigned ||
          (val.Collation() == 4U) != expect_bool_tag) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output INT64/UINT64/BOOL tag mismatch");
      }
      dst[row] = val.value.int_value;
      return Status::kSuccess;
    }
    case TileColEncoding::kDouble:
      if (val.type != ValueType::kDouble) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected DOUBLE result");
      }
      static_cast<double*>(out.data)[row] = val.value.double_value;
      return Status::kSuccess;
    case TileColEncoding::kStringSlice: {
      if (out.type == ValueType::kBytes) {
        if (val.type != ValueType::kBytes) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected BYTES result");
        }
      } else {
        const bool expect_json =
            (out.flags & kTileColFlagJson) != 0U || out.collation == 5U;
        if (val.type != ValueType::kVarChar || val.IsJson() != expect_json ||
            (!expect_json && val.Collation() != out.collation)) {
          return StatusError(
              StatusCode::kInvalidArgument,
              "tile output expected matching STRING/JSON/collation result");
        }
      }
      const std::string_view sv(val.value.varchar_value);
      auto* dst = static_cast<StringSlice*>(out.data);
      if (sv.size() <= StringSlice::kInlineLimit) {
        dst[row] = StringSlice::MakeInline(sv);
        return Status::kSuccess;
      }
      if (arena == nullptr) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "non-inline string tile output requires a LambStageArena");
      }
      const StringSlice* stored = arena->Concat(sv, {});
      if (stored == nullptr) {
        const Status st = arena->GetStatus();
        return st.ok() ? Status(StatusCode::kMemoryLimitExceeded) : st;
      }
      dst[row] = *stored;
      return Status::kSuccess;
    }
    case TileColEncoding::kDecimal64: {
      if (val.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected NUMERIC result");
      }
      const Numeric128 num = val.AsNumeric();
      int64_t unscaled = 0;
      if (num.Scale() != out.decimal_scale || !FitsDecimal64(num, &unscaled)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "tile output NUMERIC result does not fit target Decimal64 scale");
      }
      static_cast<int64_t*>(out.data)[row] = unscaled;
      return Status::kSuccess;
    }
    case TileColEncoding::kDecimal128: {
      if (val.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected NUMERIC result");
      }
      const Numeric128 num = val.AsNumeric();
      const Decimal128Bits bits = Decimal128Bits::FromNumeric(num);
      if (num.Scale() != out.decimal_scale || !IsValidDecimal128Bits(bits)) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "tile output NUMERIC result does not fit target Decimal128 scale");
      }
      static_cast<Decimal128Bits*>(out.data)[row] = bits;
      return Status::kSuccess;
    }
    case TileColEncoding::kNumeric128:
      if (val.type != ValueType::kNumeric) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected NUMERIC result");
      }
      static_cast<Numeric128*>(out.data)[row] = val.AsNumeric();
      return Status::kSuccess;
    case TileColEncoding::kTimestamp: {
      if (out.type == ValueType::kDatetime) {
        if (val.type != ValueType::kDatetime) {
          return StatusError(StatusCode::kInvalidArgument,
                             "tile output expected DATETIME result");
        }
        static_cast<TimestampValue*>(out.data)[row] = val.AsDatetime();
        return Status::kSuccess;
      }
      if (val.type != ValueType::kTimestamp) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected TIMESTAMP result");
      }
      static_cast<TimestampValue*>(out.data)[row] = val.AsTimestamp();
      return Status::kSuccess;
    }
    case TileColEncoding::kInterval:
      if (val.type != ValueType::kInterval) {
        return StatusError(StatusCode::kInvalidArgument,
                           "tile output expected INTERVAL result");
      }
      static_cast<IntervalValue*>(out.data)[row] = val.AsInterval();
      return Status::kSuccess;
    case TileColEncoding::kValue:
      static_cast<Value*>(out.data)[row] = std::move(val);
      return Status::kSuccess;
  }
  return StatusError(StatusCode::kInvalidArgument,
                     "unknown tile output encoding");
}

uint32_t FailFatal(const Status& status, LambStageArena* arena,
                   Status* first_error) noexcept {
  const StatusCode code =
      status.ok() ? StatusCode::kRuntimeError : status.GetCode();
  if (arena != nullptr && IsFatalTileStatus(code)) {
    arena->RecordFailure(code);
  }
  if (first_error != nullptr) {
    try {
      *first_error = status;
    } catch (...) {
      *first_error = Status(code);
    }
  }
  return StatusCodeToTileResult(code);
}

void RecordRowError(uint32_t row, const Status& status, TileColOut& out,
                    uint64_t* err_mask, Status* first_error,
                    bool* recorded_first_error) noexcept {
  WriteNullLane(out, row);
  SetBit(err_mask, row);
  if (first_error != nullptr && !*recorded_first_error) {
    *recorded_first_error = true;
    try {
      *first_error = status;
    } catch (...) {
      *first_error = Status(status.GetCode());
    }
  }
}

[[nodiscard]] bool IsTemporalBucket(ScalarFunctionId id) noexcept {
  return id == ScalarFunctionId::kDateBucket ||
         id == ScalarFunctionId::kDatetimeBucket ||
         id == ScalarFunctionId::kTimestampBucket;
}

[[nodiscard]] StatusOr<Expression> MakeIntervalExprChecked(
    int64_t amount, std::string_view unit, const char* raw_amount) {
  try {
    return std::make_shared<IntervalExpression>(
        amount, std::string(unit),
        raw_amount != nullptr ? std::string(raw_amount) : std::string{});
  } catch (const std::bad_alloc&) {
    return Status(StatusCode::kMemoryLimitExceeded);
  } catch (const std::exception& e) {
    return StatusError(StatusCode::kInvalidArgument, e.what());
  }
}

uint32_t CallBuiltinTileImpl(ScalarFunctionId id, const TileBuiltinSpec* spec,
                             const TileColView* args, uint32_t arity,
                             const uint64_t* active_mask, uint32_t count,
                             TileColOut* out, uint64_t* err_mask,
                             LambStageArena* arena, EvaluationContext* eval_ctx,
                             Status* first_error) noexcept {
  if (first_error != nullptr) {
    *first_error = Status::kSuccess;
  }
  const TileBuiltinInfo info = DescribeTileBuiltin(id);
  if (info.kind == TileBuiltinKind::kUnsupported) {
    return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                 "unsupported or unknown ScalarFunctionId"),
                     arena, first_error);
  }
  if (info.kind == TileBuiltinKind::kDedicatedControl) {
    return FailFatal(
        StatusError(StatusCode::kInvalidArgument,
                    "control-flow/error-handling builtin requires dedicated "
                    "LambIR instruction rather than tile dispatch"),
        arena, first_error);
  }
  if (out == nullptr || !IsValidOutputEncoding(*out, count)) {
    return FailFatal(
        StatusError(StatusCode::kInvalidArgument, "invalid tile output"), arena,
        first_error);
  }
  if (arity > 0 && args == nullptr) {
    return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                 "tile args pointer is null for arity > 0"),
                     arena, first_error);
  }
  for (uint32_t a = 0; a < arity; ++a) {
    if (!IsValidInputEncoding(args[a])) {
      return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                   "invalid tile input column encoding"),
                       arena, first_error);
    }
  }

  try {
    std::string fn_name;
    bool const_interval = false;
    bool has_raw_interval = false;
    if (info.kind == TileBuiltinKind::kNeedsFunctionName) {
      if (spec == nullptr || spec->function_name == nullptr ||
          spec->function_name[0] == '\0') {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "dynamic EXTRACT builtin requires spec->function_name"),
            arena, first_error);
      }
      fn_name = AsciiLowerCopy(spec->function_name);
      if (LookupScalarFunctionId(fn_name) != id) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "spec->function_name does not match ScalarFunctionId"),
            arena, first_error);
      }
    } else {
      fn_name.assign(info.canonical_name);
    }

    if (info.kind == TileBuiltinKind::kNeedsIntervalArg) {
      if (spec == nullptr || spec->interval_unit == nullptr ||
          spec->interval_unit[0] == '\0') {
        return FailFatal(
            StatusError(
                StatusCode::kInvalidArgument,
                "temporal interval builtin requires spec->interval_unit"),
            arena, first_error);
      }
      has_raw_interval = spec->interval_raw_amount != nullptr;
      const_interval =
          has_raw_interval || (spec->flags & kTileSpecConstInterval) != 0U;
      const bool bucket = IsTemporalBucket(id);
      const uint32_t min_arity = const_interval ? 1U : 2U;
      const uint32_t max_arity = bucket ? (min_arity + 1U) : min_arity;
      if (arity < min_arity || arity > max_arity) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "temporal interval builtin arity mismatch"),
            arena, first_error);
      }
    } else if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
      if (spec == nullptr || spec->row_schema == nullptr ||
          (spec->row_schema->ColumnCount() > 0 && spec->row_cols == nullptr) ||
          arity != 1U) {
        return FailFatal(
            StatusError(StatusCode::kInvalidArgument,
                        "__row_struct requires spec->row_schema, row_cols, and "
                        "arity == 1"),
            arena, first_error);
      }
      for (size_t c = 0; c < spec->row_schema->ColumnCount(); ++c) {
        if (!IsValidInputEncoding(spec->row_cols[c])) {
          return FailFatal(StatusError(StatusCode::kInvalidArgument,
                                       "invalid __row_struct row column"),
                           arena, first_error);
        }
      }
    }

    if (count == 0) {
      return kTileBuiltinOk;
    }
    if (err_mask == nullptr) {
      return FailFatal(
          StatusError(StatusCode::kInvalidArgument, "err_mask is null"), arena,
          first_error);
    }
    if (const Status timeout = Transaction::CheckThreadStatementTimeout();
        !timeout.ok()) {
      return FailFatal(timeout, arena, first_error);
    }

    const size_t words = BitmapWords(count);
    std::memset(err_mask, 0, words * sizeof(uint64_t));
    if (out->null_bitmap != nullptr) {
      std::memset(out->null_bitmap, 0, words * sizeof(uint64_t));
    }

    std::optional<ScopedThreadEvaluationContext> scoped_ctx;
    if (eval_ctx != nullptr) {
      scoped_ctx.emplace(eval_ctx);
    }

    const Schema empty_schema;
    const Row empty_row;
    std::vector<Value> row_args(arity);
    std::vector<Expression> call_args;
    std::vector<Value> struct_values;
    if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
      struct_values.resize(spec->row_schema->ColumnCount());
    }
    // Lazily constructed on the first active row so an all-zero active_mask
    // never parses or fails on a malformed interval literal.
    std::optional<StatusOr<Expression>> cached_const_interval;
    bool recorded_first_error = false;

    for (size_t w = 0; w < words; ++w) {
      const uint32_t base = static_cast<uint32_t>(w << kWordsShift);
      const uint32_t len = std::min<uint32_t>(64U, count - base);
      const uint64_t word_mask =
          len == 64U ? ~uint64_t{0} : ((uint64_t{1} << len) - 1U);
      const uint64_t active_word =
          active_mask != nullptr ? (active_mask[w] & word_mask) : word_mask;

      // Scrub inactive lanes without ever reading input columns or evaluating.
      uint64_t inactive_word = (~active_word) & word_mask;
      while (inactive_word != 0U) {
        const uint32_t bit =
            static_cast<uint32_t>(std::countr_zero(inactive_word));
        WriteNullLane(*out, base + bit);
        inactive_word &= inactive_word - 1U;
      }
      if (active_word == 0U) {
        continue;
      }

      if (const Status timeout = Transaction::CheckThreadStatementTimeout();
          !timeout.ok()) {
        return FailFatal(timeout, arena, first_error);
      }

      uint64_t pending = active_word;
      while (pending != 0U) {
        const uint32_t bit = static_cast<uint32_t>(std::countr_zero(pending));
        const uint32_t row = base + bit;
        pending &= pending - 1U;

        for (uint32_t a = 0; a < arity; ++a) {
          StatusOr<Value> cell = ReadTileCell(args[a], row);
          if (!cell.HasValue()) {
            return FailFatal(cell.GetStatus(), arena, first_error);
          }
          row_args[a] = cell.MoveValue();
        }

        StatusOr<Value> result = Status(StatusCode::kRuntimeError);
        try {
          if (info.kind == TileBuiltinKind::kNeedsIntervalArg) {
            Expression iv_expr;
            bool short_null = false;
            if (const_interval) {
              if (!cached_const_interval.has_value()) {
                cached_const_interval = MakeIntervalExprChecked(
                    spec->interval_amount, spec->interval_unit,
                    has_raw_interval ? spec->interval_raw_amount : nullptr);
              }
              if (!cached_const_interval->HasValue()) {
                result = cached_const_interval->GetStatus();
                short_null = true;
              } else {
                iv_expr = cached_const_interval->Value();
              }
            } else {
              const Value& amt = row_args[1];
              const bool is_time_add_sub = id == ScalarFunctionId::kTimeAdd ||
                                           id == ScalarFunctionId::kTimeSub;
              if (is_time_add_sub) {
                // Delegate dynamic TIME_ADD/TIME_SUB directly through
                // make_interval(amt, unit) so AST handles unit validation,
                // NULL propagation, positive UINT64, and INT128 scaling.
                call_args.clear();
                call_args.push_back(ConstantValueExp(row_args[0]));
                call_args.push_back(FunctionCallExp(
                    "make_interval",
                    {ConstantValueExp(amt), ConstantValueExp(Value(std::string(
                                                spec->interval_unit)))}));
                FunctionCallExpression call(fn_name, std::move(call_args));
                result =
                    eval_ctx != nullptr
                        ? call.TryEvaluate(empty_row, empty_schema, *eval_ctx)
                        : call.TryEvaluate(empty_row, empty_schema);
                short_null = true;
              } else if (row_args[0].IsNull() || amt.IsNull()) {
                result = Value{};
                short_null = true;
              } else if (amt.type != ValueType::kInt64 || amt.IsUnsigned()) {
                result = StatusError(
                    StatusCode::kInvalidArgument,
                    fn_name + " dynamic interval amount must be INT64");
                short_null = true;
              } else {
                auto built = MakeIntervalExprChecked(
                    amt.value.int_value, spec->interval_unit, nullptr);
                if (!built.HasValue()) {
                  result = built.GetStatus();
                  short_null = true;
                } else {
                  iv_expr = built.MoveValue();
                }
              }
            }
            if (!short_null) {
              call_args.clear();
              call_args.push_back(ConstantValueExp(row_args[0]));
              call_args.push_back(std::move(iv_expr));
              const uint32_t origin_idx = const_interval ? 1U : 2U;
              if (IsTemporalBucket(id) && arity > origin_idx) {
                call_args.push_back(ConstantValueExp(row_args[origin_idx]));
              }
              FunctionCallExpression call(fn_name, std::move(call_args));
              result =
                  eval_ctx != nullptr
                      ? call.TryEvaluate(empty_row, empty_schema, *eval_ctx)
                      : call.TryEvaluate(empty_row, empty_schema);
            }
          } else if (info.kind == TileBuiltinKind::kNeedsRowSchema) {
            for (size_t c = 0; c < struct_values.size(); ++c) {
              StatusOr<Value> cell = ReadTileCell(spec->row_cols[c], row);
              if (!cell.HasValue()) {
                return FailFatal(cell.GetStatus(), arena, first_error);
              }
              struct_values[c] = cell.MoveValue();
            }
            const Row full_row(struct_values);
            call_args.clear();
            call_args.push_back(ConstantValueExp(row_args[0]));
            FunctionCallExpression call(fn_name, std::move(call_args));
            result =
                eval_ctx != nullptr
                    ? call.TryEvaluate(full_row, *spec->row_schema, *eval_ctx)
                    : call.TryEvaluate(full_row, *spec->row_schema);
          } else if (eval_ctx != nullptr) {
            call_args.clear();
            call_args.reserve(arity);
            for (uint32_t a = 0; a < arity; ++a) {
              call_args.push_back(ConstantValueExp(row_args[a]));
            }
            FunctionCallExpression call(fn_name, std::move(call_args));
            result = call.TryEvaluate(empty_row, empty_schema, *eval_ctx);
          } else {
            result = ExecuteFunction(fn_name, row_args);
          }
        } catch (const std::bad_alloc&) {
          return FailFatal(Status(StatusCode::kMemoryLimitExceeded), arena,
                           first_error);
        } catch (const std::exception& e) {
          result = StatusError(StatusCode::kRuntimeError, e.what());
        } catch (...) {
          result = StatusError(StatusCode::kRuntimeError,
                               "unknown exception in builtin tile call");
        }

        if (!result.HasValue()) {
          const Status& st = result.GetStatus();
          if (IsFatalTileStatus(st.GetCode()) || MustAbortEvaluation(st)) {
            return FailFatal(st, arena, first_error);
          }
          RecordRowError(row, st, *out, err_mask, first_error,
                         &recorded_first_error);
          continue;
        }

        const Status write_st =
            WriteTileCell(*out, row, result.MoveValue(), arena);
        if (!write_st.ok()) {
          WriteNullLane(*out, row);
          return FailFatal(write_st, arena, first_error);
        }
      }
    }

    return kTileBuiltinOk;
  } catch (const std::bad_alloc&) {
    return FailFatal(Status(StatusCode::kMemoryLimitExceeded), arena,
                     first_error);
  } catch (const std::exception& e) {
    return FailFatal(StatusError(StatusCode::kRuntimeError, e.what()), arena,
                     first_error);
  } catch (...) {
    return FailFatal(StatusError(StatusCode::kRuntimeError,
                                 "unknown exception in builtin tile call"),
                     arena, first_error);
  }
}

}  // namespace

extern "C" {

uint32_t TinylambCallBuiltinTile(ScalarFunctionId id, const TileColView* args,
                                 uint32_t arity, const uint64_t* active_mask,
                                 uint32_t count, TileColOut* out,
                                 uint64_t* err_mask, LambStageArena* arena,
                                 EvaluationContext* eval_ctx) noexcept {
  return CallBuiltinTileImpl(id, nullptr, args, arity, active_mask, count, out,
                             err_mask, arena, eval_ctx, nullptr);
}

uint32_t TinylambCallBuiltinTileWithSpec(
    ScalarFunctionId id, const TileBuiltinSpec* spec, const TileColView* args,
    uint32_t arity, const uint64_t* active_mask, uint32_t count,
    TileColOut* out, uint64_t* err_mask, LambStageArena* arena,
    EvaluationContext* eval_ctx, Status* first_error) noexcept {
  return CallBuiltinTileImpl(id, spec, args, arity, active_mask, count, out,
                             err_mask, arena, eval_ctx, first_error);
}

}  // extern "C"

}  // namespace tinylamb
