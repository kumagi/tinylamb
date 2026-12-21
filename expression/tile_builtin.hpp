/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_EXPRESSION_TILE_BUILTIN_HPP
#define TINYLAMB_EXPRESSION_TILE_BUILTIN_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <type_traits>

#include "common/constants.hpp"
#include "common/value_type.hpp"
#include "expression/data_chunk.hpp"
#include "expression/function_registry.hpp"

namespace tinylamb {

class EvaluationContext;
class LambStageArena;
class Schema;

// Return code 0 denotes no fatal error (per-row SQL errors, if any, are
// recorded in `err_mask`). Note that StatusCode::kSuccess == 1 in
// common/constants.hpp, so non-zero return values encode the failing
// StatusCode directly (all error StatusCodes are >= 2).
inline constexpr uint32_t kTileBuiltinOk = 0;

[[nodiscard]] constexpr bool IsFatalTileStatus(StatusCode code) noexcept {
  return code == StatusCode::kMemoryLimitExceeded ||
         code == StatusCode::kNoSpace || code == StatusCode::kTooBigData ||
         code == StatusCode::kCorrupt || code == StatusCode::kQueryCanceled;
}

[[nodiscard]] constexpr uint32_t StatusCodeToTileResult(
    StatusCode code) noexcept {
  if (code == StatusCode::kSuccess) return kTileBuiltinOk;
  const auto raw = static_cast<uint32_t>(code);
  return raw == kTileBuiltinOk
             ? static_cast<uint32_t>(StatusCode::kRuntimeError)
             : raw;
}

[[nodiscard]] constexpr StatusCode TileResultToStatusCode(
    uint32_t result) noexcept {
  return result == kTileBuiltinOk ? StatusCode::kSuccess
                                  : static_cast<StatusCode>(result);
}

// Physical payload encoding for a TileColView input or TileColOut output.
enum class TileColEncoding : uint8_t {
  kNull = 0,         // Always SQL NULL; `data` is ignored (never dereferenced).
  kInt64 = 1,        // int64_t[n] (signed/unsigned INT64, DATE days, TIME ns).
  kDouble = 2,       // double[n].
  kStringSlice = 3,  // StringSlice[n] (STRING, JSON, or BYTES; non-inline out
                     // bytes are copied into LambStageArena).
  kDecimal64 = 4,    // int64_t[n] unscaled, uniform decimal_scale <= 9.
  kDecimal128 = 5,   // Decimal128Bits[n] unscaled, uniform decimal_scale <= 9.
  kNumeric128 = 6,   // Numeric128[n] (self-describing scale).
  kTimestamp = 7,    // TimestampValue[n] (TIMESTAMP or DATETIME per `type`).
  kInterval = 8,     // IntervalValue[n] (24B).
  kValue = 9,        // Value[n] (ARRAY, STRUCT, JSON, VECTOR, mixed-scale
                     // NUMERIC, or heterogeneous inputs/outputs).
};

enum : uint32_t {
  kTileColFlagNone = 0,
  kTileColFlagConstant = 1U << 0,  // Broadcast lane 0 across all active rows.
  kTileColFlagUnsigned = 1U << 1,  // INT64 carries UINT64 tag (collation 3).
  kTileColFlagJson = 1U << 2,      // VARCHAR carries JSON tag (collation 5).
  kTileColFlagBoolTag = 1U << 3,   // INT64 carries STRUCT BOOL tag (4).
};

// Standard-layout, trivially copyable input tile descriptor (C ABI).
// Bit i == 1 in `null_bitmap` marks lane i as SQL NULL; nullptr means no NULLs.
// `data` is never dereferenced on inactive rows or NULL lanes (so uncommitted
// all-NULL columns may pass data == nullptr).
struct TileColView {
  const void* data{nullptr};
  const uint64_t* null_bitmap{nullptr};
  ValueType type{ValueType::kNull};
  TileColEncoding encoding{TileColEncoding::kNull};
  uint8_t decimal_scale{kUnspecifiedDecimalScale};
  uint8_t collation{0};
  uint32_t flags{kTileColFlagNone};
};

// Standard-layout, trivially copyable output tile descriptor (C ABI).
// `null_bitmap` is required when `count > 0` and `encoding != kNull`.
// Inactive, NULL, and SQL-error lanes are marked NULL (bit 1) and scrubbed;
// trailing bits at indices >= `count` in the final word are zeroed.
struct TileColOut {
  void* data{nullptr};
  uint64_t* null_bitmap{nullptr};
  ValueType type{ValueType::kNull};
  TileColEncoding encoding{TileColEncoding::kNull};
  uint8_t decimal_scale{kUnspecifiedDecimalScale};
  uint8_t collation{0};
  uint32_t flags{kTileColFlagNone};
};

static_assert(std::is_standard_layout_v<TileColView>);
static_assert(std::is_trivially_copyable_v<TileColView>);
static_assert(sizeof(TileColView) == 24);
static_assert(offsetof(TileColView, data) == 0);
static_assert(offsetof(TileColView, null_bitmap) == 8);

static_assert(std::is_standard_layout_v<TileColOut>);
static_assert(std::is_trivially_copyable_v<TileColOut>);
static_assert(sizeof(TileColOut) == 24);
static_assert(offsetof(TileColOut, data) == 0);
static_assert(offsetof(TileColOut, null_bitmap) == 8);

enum : uint32_t {
  kTileSpecFlagNone = 0,
  // For kNeedsIntervalArg: take the interval amount from
  // TileBuiltinSpec::interval_amount instead of reading per-row INT64 amounts
  // from args[1] (so 2-arg *_BUCKET(base, origin) with a constant interval is
  // unambiguous from 2-arg *_BUCKET(base, dynamic_amount)).
  kTileSpecConstInterval = 1U << 0,
};

// Optional AST-derived metadata for the 14 ScalarFunctionIds whose AST
// dispatch requires information beyond evaluated Value arguments:
//   - kNeedsFunctionName (2 IDs: kExtractWeekWithParam, kExtractOther):
//     set `function_name` to the exact SQL spelling (e.g.
//     "extract_week(monday)").
//   - kNeedsIntervalArg (11 IDs: DATE/DATETIME/TIMESTAMP/TIME _ADD/_SUB and
//     DATE/DATETIME/TIMESTAMP_BUCKET):
//     set `interval_unit` (e.g. "day", "month", "hour"). Either supply
//     `interval_raw_amount` (parsed via IntervalExpression(0, unit, raw)),
//     set kTileSpecConstInterval with `interval_amount`, or pass per-row INT64
//     amounts in `args[1]`.
//   - kNeedsRowSchema (1 ID: kInternalRowStruct):
//     set `row_schema` and `row_cols` (row_schema->ColumnCount() descriptors)
//     and pass the alias argument in `args[0]` (arity == 1).
struct TileBuiltinSpec {
  const char* function_name{nullptr};
  const char* interval_unit{nullptr};
  const char* interval_raw_amount{nullptr};
  int64_t interval_amount{0};
  const Schema* row_schema{nullptr};
  const TileColView* row_cols{nullptr};
  uint32_t flags{kTileSpecFlagNone};
};

static_assert(std::is_standard_layout_v<TileBuiltinSpec>);
static_assert(std::is_trivially_copyable_v<TileBuiltinSpec>);

enum class TileBuiltinKind : uint8_t {
  kUnsupported = 0,        // kUnknown or out-of-range enum value.
  kDedicatedControl = 1,   // 7 IDs lowered to dedicated IR ops (short-circuit /
                           // error capture / NULLIF).
  kDirect = 2,             // 265 IDs with fixed name and eager value arguments.
  kNeedsFunctionName = 3,  // 2 dynamic EXTRACT IDs.
  kNeedsIntervalArg = 4,   // 11 temporal-interval IDs.
  kNeedsRowSchema = 5,     // 1 row-struct ID (kInternalRowStruct).
};

struct TileBuiltinInfo {
  ScalarFunctionId id{ScalarFunctionId::kUnknown};
  TileBuiltinKind kind{TileBuiltinKind::kUnsupported};
  std::string_view canonical_name{};
  // True when AST short-circuits later arguments on an earlier result
  // (currently kInternalBetween skips `hi` when `lhs < lo`). Callers whose
  // RHS may raise a SQL error must keep masked evaluation rather than
  // evaluating it eagerly before calling the tile ABI.
  bool short_circuits_rhs{false};
};

[[nodiscard]] constexpr TileBuiltinInfo DescribeTileBuiltin(
    ScalarFunctionId id) noexcept {
  using enum ScalarFunctionId;
  const auto raw = static_cast<size_t>(id);
  if (id == kUnknown || raw > static_cast<size_t>(kWeek)) {
    return TileBuiltinInfo{.id = id, .kind = TileBuiltinKind::kUnsupported};
  }
  switch (id) {
    case kCoalesce:
    case kIf:
    case kIferror:
    case kIfnull:
    case kIserror:
    case kNullif:
    case kNulliferror:
      return TileBuiltinInfo{.id = id,
                             .kind = TileBuiltinKind::kDedicatedControl,
                             .canonical_name = ScalarFunctionName(id)};
    case kExtractWeekWithParam:
    case kExtractOther:
      return TileBuiltinInfo{.id = id,
                             .kind = TileBuiltinKind::kNeedsFunctionName};
    case kDateAdd:
    case kDateSub:
    case kDatetimeAdd:
    case kDatetimeSub:
    case kTimestampAdd:
    case kTimestampSub:
    case kTimeAdd:
    case kTimeSub:
    case kDateBucket:
    case kDatetimeBucket:
    case kTimestampBucket:
      return TileBuiltinInfo{.id = id,
                             .kind = TileBuiltinKind::kNeedsIntervalArg,
                             .canonical_name = ScalarFunctionName(id)};
    case kInternalRowStruct:
      return TileBuiltinInfo{.id = id,
                             .kind = TileBuiltinKind::kNeedsRowSchema,
                             .canonical_name = ScalarFunctionName(id)};
    case kInternalBetween:
      return TileBuiltinInfo{.id = id,
                             .kind = TileBuiltinKind::kDirect,
                             .canonical_name = ScalarFunctionName(id),
                             .short_circuits_rhs = true};
    default:
      return TileBuiltinInfo{.id = id,
                             .kind = TileBuiltinKind::kDirect,
                             .canonical_name = ScalarFunctionName(id)};
  }
}

[[nodiscard]] constexpr bool SupportsTileBuiltin(ScalarFunctionId id) noexcept {
  const TileBuiltinKind kind = DescribeTileBuiltin(id).kind;
  return kind != TileBuiltinKind::kUnsupported &&
         kind != TileBuiltinKind::kDedicatedControl;
}

[[nodiscard]] constexpr bool TileBuiltinRequiresSpec(
    ScalarFunctionId id) noexcept {
  const TileBuiltinKind kind = DescribeTileBuiltin(id).kind;
  return kind == TileBuiltinKind::kNeedsFunctionName ||
         kind == TileBuiltinKind::kNeedsIntervalArg ||
         kind == TileBuiltinKind::kNeedsRowSchema;
}

// Compile-time registry partitioning every ScalarFunctionId (excluding
// kUnknown) with zero runtime heap allocation.
class TileBuiltinRegistry {
 public:
  static constexpr size_t kTotalDeclaredCount =
      static_cast<size_t>(ScalarFunctionId::kWeek);

  [[nodiscard]] static constexpr TileBuiltinInfo Describe(
      ScalarFunctionId id) noexcept {
    return DescribeTileBuiltin(id);
  }

  [[nodiscard]] static constexpr bool Supports(ScalarFunctionId id) noexcept {
    return SupportsTileBuiltin(id);
  }

  [[nodiscard]] static constexpr std::span<const TileBuiltinInfo>
  Entries() noexcept {
    return kEntries;
  }

  [[nodiscard]] static constexpr size_t CountByKind(
      TileBuiltinKind kind) noexcept {
    size_t n = 0;
    for (const auto& entry : kEntries) {
      if (entry.kind == kind) ++n;
    }
    return n;
  }

  [[nodiscard]] static constexpr size_t SupportedCount() noexcept {
    return kTotalDeclaredCount - CountByKind(TileBuiltinKind::kUnsupported) -
           CountByKind(TileBuiltinKind::kDedicatedControl);
  }

 private:
  static constexpr std::array<TileBuiltinInfo, kTotalDeclaredCount> kEntries =
      []() consteval {
        std::array<TileBuiltinInfo, kTotalDeclaredCount> entries{};
        for (size_t i = 0; i < kTotalDeclaredCount; ++i) {
          entries[i] =
              DescribeTileBuiltin(static_cast<ScalarFunctionId>(i + 1));
        }
        return entries;
      }();
};

static_assert(TileBuiltinRegistry::kTotalDeclaredCount == 286);
static_assert(TileBuiltinRegistry::CountByKind(TileBuiltinKind::kUnsupported) ==
              0);
static_assert(
    TileBuiltinRegistry::CountByKind(TileBuiltinKind::kDedicatedControl) == 7);
static_assert(
    TileBuiltinRegistry::CountByKind(TileBuiltinKind::kNeedsFunctionName) == 2);
static_assert(
    TileBuiltinRegistry::CountByKind(TileBuiltinKind::kNeedsIntervalArg) == 11);
static_assert(
    TileBuiltinRegistry::CountByKind(TileBuiltinKind::kNeedsRowSchema) == 1);
static_assert(TileBuiltinRegistry::CountByKind(TileBuiltinKind::kDirect) ==
              265);
static_assert(TileBuiltinRegistry::SupportedCount() == 279);

// Generic tile-level dispatch over the AST FunctionCallExpression
// implementation. Evaluates only rows where `active_mask` is null or has bit r
// set (in ascending row order). Records per-row SQL errors in `err_mask`
// (and the first SQL error in `first_error` when non-null) and returns
// `kTileBuiltinOk` (0). Fatal errors (kMemoryLimitExceeded, kNoSpace,
// kTooBigData, kCorrupt, kQueryCanceled) and ABI/spec contract errors abort
// immediately and return a non-zero StatusCode without setting `err_mask`.
extern "C" {
uint32_t TinylambCallBuiltinTile(ScalarFunctionId id, const TileColView* args,
                                 uint32_t arity, const uint64_t* active_mask,
                                 uint32_t count, TileColOut* out,
                                 uint64_t* err_mask, LambStageArena* arena,
                                 EvaluationContext* eval_ctx) noexcept;

uint32_t TinylambCallBuiltinTileWithSpec(
    ScalarFunctionId id, const TileBuiltinSpec* spec, const TileColView* args,
    uint32_t arity, const uint64_t* active_mask, uint32_t count,
    TileColOut* out, uint64_t* err_mask, LambStageArena* arena,
    EvaluationContext* eval_ctx, Status* first_error) noexcept;
}  // extern "C"

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_TILE_BUILTIN_HPP
