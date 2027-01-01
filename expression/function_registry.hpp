/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_EXPRESSION_FUNCTION_REGISTRY_HPP
#define TINYLAMB_EXPRESSION_FUNCTION_REGISTRY_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace tinylamb {

// Canonical identifier for every built-in scalar function handled by
// ExecuteBuiltin(). Keeping this enum dense and header-only lets both AST
// dispatch and future evaluators share an O(1) compile-time frozen hash table
// without a 130-branch linear if/else-if chain or heap allocations.
enum class ScalarFunctionId : uint16_t {
  kUnknown = 0,
  kProtoEnumGuard,
  kProtoFieldGuard,
  kProtoRepeatedGuard,
  kInternalBetween,
  kInternalBitAnd,
  kInternalBitOr,
  kInternalBitXor,
  kInternalBoolTag,
  kInternalCastVector,
  kInternalGetExtension,
  kInternalGetFieldSafe,
  kInternalLikeEscape,
  kInternalPipeConcat,
  kInternalProtoNew,
  kInternalProtoSet,
  kInternalQuantified,
  kInternalRowStruct,
  kInternalSafeCastVector,
  kInternalScalePartialSum,
  kInternalShiftLeft,
  kInternalShiftRight,
  kInternalStructJson,
  kInternalStructSet,
  kInternalValueTableProto,
  kInternalValueTableProtoExisting,
  kInternalValueTableValue,
  kAbs,
  kAcos,
  kAddMonths,
  kArrayConcat,
  kArrayElementOffset,
  kArrayElementOrdinal,
  kArrayElementSafeOffset,
  kArrayElementSafeOrdinal,
  kArrayFirst,
  kArrayIncludes,
  kArrayIncludesAll,
  kArrayIncludesAny,
  kArrayIsDistinct,
  kArrayLast,
  kArrayLength,
  kArrayReverse,
  kArraySlice,
  kArrayToString,
  kAscii,
  kAsin,
  kAtan,
  kAtan2,
  kBitCastToInt64,
  kBitCastToUint64,
  kBitCount,
  kBool,
  kByteLeft,
  kByteLength,
  kByteRegexpExtract,
  kByteRegexpExtractAll,
  kByteRegexpInstr,
  kByteRegexpMatch,
  kByteRegexpReplace,
  kByteReverse,
  kByteRight,
  kByteStrpos,
  kByteSubstr,
  kCbrt,
  kCeil,
  kCeiling,
  kCharLength,
  kCharacterLength,
  kChr,
  kCoalesce,
  kCodePointsToBytes,
  kCodePointsToString,
  kCollate,
  kConcat,
  kContainsSubstr,
  kCos,
  kCosh,
  kCosineDistance,
  kCot,
  kCoth,
  kCsc,
  kCsch,
  kCurrentCatalog,
  kCurrentDate,
  kCurrentDatetime,
  kCurrentRole,
  kCurrentSchema,
  kCurrentTime,
  kCurrentTimestamp,
  kCurrentUser,
  kDate,
  kDateAdd,
  kDateBucket,
  kDateDiff,
  kDateFromUnixDate,
  kDateSub,
  kDateTrunc,
  kDatetime,
  kDatetimeAdd,
  kDatetimeBucket,
  kDatetimeDiff,
  kDatetimeSub,
  kDatetimeTrunc,
  kDegrees,
  kDiv,
  kEditDistance,
  kElement,
  kEndsWith,
  kError,
  kEuclideanDistance,
  kExp,
  kExtractDate,
  kExtractDatetime,
  kExtractDay,
  kExtractDayofweek,
  kExtractDayofyear,
  kExtractHour,
  kExtractIsoweek,
  kExtractIsoyear,
  kExtractMicrosecond,
  kExtractMillisecond,
  kExtractMinute,
  kExtractMonth,
  kExtractNanosecond,
  kExtractQuarter,
  kExtractSecond,
  kExtractTime,
  kExtractWeek,
  kExtractWeekday,
  kExtractYear,
  kExtractWeekWithParam,
  kExtractOther,
  kFarmFingerprint,
  kFloat64,
  kFloor,
  kFormat,
  kFormatDate,
  kFormatDatetime,
  kFormatTime,
  kFormatTimestamp,
  kFromBase32,
  kFromBase64,
  kFromHex,
  kGenerateArray,
  kGenerateDateArray,
  kGenerateSeries,
  kGenerateTimestampArray,
  kGenerateUuid,
  kGetField,
  kGreatest,
  kHllCountExtract,
  kIeeeDivide,
  kIf,
  kIferror,
  kIfnull,
  kInitcap,
  kInstr,
  kInt64,
  kIsInf,
  kIsNan,
  kIserror,
  kJsonArray,
  kJsonArrayLength,
  kJsonExists,
  kJsonExtract,
  kJsonExtractArray,
  kJsonExtractScalar,
  kJsonExtractStringArray,
  kJsonInsert,
  kJsonKeys,
  kJsonObject,
  kJsonQuery,
  kJsonQueryArray,
  kJsonRemove,
  kJsonReplace,
  kJsonSet,
  kJsonType,
  kJsonValue,
  kJsonValueArray,
  kJustifyDays,
  kJustifyHours,
  kJustifyInterval,
  kLastDay,
  kLaxBool,
  kLaxFloat64,
  kLaxInt64,
  kLaxString,
  kLeast,
  kLeft,
  kLength,
  kLn,
  kLocalTime,
  kLocalTimestamp,
  kLog,
  kLog10,
  kLower,
  kLpad,
  kLtrim,
  kMakeInterval,
  kMd5,
  kMod,
  kMonthsBetween,
  kNextDay,
  kNormalize,
  kNormalizeAndCasefold,
  kNullif,
  kNulliferror,
  kOctetLength,
  kOffset,
  kOrdinal,
  kParseDate,
  kParseDatetime,
  kParseJson,
  kParseTime,
  kParseTimestamp,
  kPi,
  kPow,
  kPower,
  kRadians,
  kRand,
  kRegexpContains,
  kRegexpExtract,
  kRegexpExtractAll,
  kRegexpExtractGroups,
  kRegexpInstr,
  kRegexpMatch,
  kRegexpReplace,
  kRegexpSubstr,
  kRepeat,
  kReplace,
  kReverse,
  kRight,
  kRound,
  kRpad,
  kRtrim,
  kSafeAdd,
  kSafeConvertBytesToString,
  kSafeDivide,
  kSafeMultiply,
  kSafeNegate,
  kSafeSubtract,
  kSearchSubstring,
  kSec,
  kSech,
  kSessionUser,
  kSha1,
  kSha256,
  kSha512,
  kSign,
  kSin,
  kSinh,
  kSoundex,
  kSplit,
  kSplitSubstr,
  kSqrt,
  kStartsWith,
  kString,
  kStrpos,
  kSubstr,
  kSubstring,
  kTan,
  kTanh,
  kTime,
  kTimeAdd,
  kTimeDiff,
  kTimeSub,
  kTimeTrunc,
  kTimestamp,
  kTimestampAdd,
  kTimestampBucket,
  kTimestampDiff,
  kTimestampSub,
  kTimestampTrunc,
  kToBase32,
  kToBase64,
  kToCodePoints,
  kToHex,
  kToJson,
  kToJsonString,
  kTranslate,
  kTrim,
  kTrunc,
  kTruncate,
  kUnicode,
  kUnixDate,
  kUnixMicros,
  kUnixMillis,
  kUnixSeconds,
  kUpper,
  kUser,
  kUtf8Left,
  kUtf8Right,
  kWeek,
};

// Fixed, single-argument EXTRACT fields returning INT64 on DATE.
// Parameterized week starts depend on the function spelling.
[[nodiscard]] constexpr bool IsIntegerDatePart(ScalarFunctionId id) noexcept {
  using enum ScalarFunctionId;
  switch (id) {
    case kExtractYear:
    case kExtractMonth:
    case kExtractDay:
    case kExtractQuarter:
    case kExtractDayofweek:
    case kExtractWeekday:
    case kExtractDayofyear:
    case kExtractWeek:
    case kExtractIsoweek:
    case kExtractIsoyear:
    case kExtractHour:
    case kExtractMinute:
    case kExtractSecond:
    case kExtractMillisecond:
    case kExtractMicrosecond:
    case kExtractNanosecond:
      return true;
    default:
      return false;
  }
}

enum class ScalarResultKind : uint8_t {
  kVarChar = 0,
  kBigInt,
  kDouble,
  kDate,
  kTimestamp,
  kDatetime,
  kTime,
  kInterval,
  kArray,
  kBytes,
  kInvalid,
  kCustom,
};

namespace detail {

struct ScalarFunctionEntry {
  std::string_view name;
  ScalarFunctionId id{ScalarFunctionId::kUnknown};
  ScalarResultKind result_kind{ScalarResultKind::kVarChar};
  constexpr ScalarFunctionEntry() noexcept = default;
  constexpr ScalarFunctionEntry(
      std::string_view n, ScalarFunctionId i,
      ScalarResultKind r = ScalarResultKind::kVarChar) noexcept
      : name(n), id(i), result_kind(r) {}
};

constexpr char AsciiLowerChar(char c) noexcept {
  return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
}

constexpr uint64_t HashAsciiICase(std::string_view s) noexcept {
  uint64_t h = 14695981039346656037ULL;
  for (const char c : s) {
    h ^= static_cast<unsigned char>(AsciiLowerChar(c));
    h *= 1099511628211ULL;
  }
  h ^= h >> 33U;
  h *= 0xff51afd7ed558ccdULL;
  h ^= h >> 33U;
  return h;
}

constexpr bool EqualsAsciiICase(std::string_view a,
                                std::string_view lower_b) noexcept {
  if (a.size() != lower_b.size()) {
    return false;
  }
  for (size_t i = 0; i < a.size(); ++i) {
    if (AsciiLowerChar(a[i]) != lower_b[i]) {
      return false;
    }
  }
  return true;
}

constexpr bool StartsWithAsciiICase(std::string_view s,
                                    std::string_view lower_prefix) noexcept {
  if (s.size() < lower_prefix.size()) {
    return false;
  }
  return EqualsAsciiICase(s.substr(0, lower_prefix.size()), lower_prefix);
}

inline constexpr auto kBuiltinScalarFunctions = std::to_array<
    ScalarFunctionEntry>({
    {"$proto_enum_guard", ScalarFunctionId::kProtoEnumGuard},
    {"$proto_field_guard", ScalarFunctionId::kProtoFieldGuard},
    {"$proto_repeated_guard", ScalarFunctionId::kProtoRepeatedGuard},
    {"__between", ScalarFunctionId::kInternalBetween,
     ScalarResultKind::kBigInt},
    {"__bit_and", ScalarFunctionId::kInternalBitAnd, ScalarResultKind::kBigInt},
    {"__bit_or", ScalarFunctionId::kInternalBitOr, ScalarResultKind::kBigInt},
    {"__bit_xor", ScalarFunctionId::kInternalBitXor, ScalarResultKind::kBigInt},
    {"__bool_tag__", ScalarFunctionId::kInternalBoolTag,
     ScalarResultKind::kBigInt},
    {"__cast_vector", ScalarFunctionId::kInternalCastVector,
     ScalarResultKind::kBytes},
    {"__get_extension", ScalarFunctionId::kInternalGetExtension},
    {"__get_field_safe", ScalarFunctionId::kInternalGetFieldSafe,
     ScalarResultKind::kCustom},
    {"__like_escape", ScalarFunctionId::kInternalLikeEscape,
     ScalarResultKind::kBigInt},
    {"__pipe_concat", ScalarFunctionId::kInternalPipeConcat},
    {"__proto_new", ScalarFunctionId::kInternalProtoNew},
    {"__proto_set", ScalarFunctionId::kInternalProtoSet},
    {"__quantified__", ScalarFunctionId::kInternalQuantified,
     ScalarResultKind::kBigInt},
    {"__row_struct", ScalarFunctionId::kInternalRowStruct},
    {"__safe_cast_vector", ScalarFunctionId::kInternalSafeCastVector,
     ScalarResultKind::kBytes},
    {"__scale_partial_sum", ScalarFunctionId::kInternalScalePartialSum,
     ScalarResultKind::kBytes},
    {"__shift_left", ScalarFunctionId::kInternalShiftLeft,
     ScalarResultKind::kBigInt},
    {"__shift_right", ScalarFunctionId::kInternalShiftRight,
     ScalarResultKind::kBigInt},
    {"__struct_json__", ScalarFunctionId::kInternalStructJson},
    {"__struct_set", ScalarFunctionId::kInternalStructSet},
    {"__value_table_proto", ScalarFunctionId::kInternalValueTableProto},
    {"__value_table_proto_existing",
     ScalarFunctionId::kInternalValueTableProtoExisting},
    {"__value_table_value", ScalarFunctionId::kInternalValueTableValue},
    {"abs", ScalarFunctionId::kAbs, ScalarResultKind::kCustom},
    {"acos", ScalarFunctionId::kAcos, ScalarResultKind::kDouble},
    {"add_months", ScalarFunctionId::kAddMonths, ScalarResultKind::kCustom},
    {"array_concat", ScalarFunctionId::kArrayConcat},
    {"array_element_offset", ScalarFunctionId::kArrayElementOffset},
    {"array_element_ordinal", ScalarFunctionId::kArrayElementOrdinal},
    {"array_element_safe_offset", ScalarFunctionId::kArrayElementSafeOffset},
    {"array_element_safe_ordinal", ScalarFunctionId::kArrayElementSafeOrdinal},
    {"array_first", ScalarFunctionId::kArrayFirst},
    {"array_includes", ScalarFunctionId::kArrayIncludes},
    {"array_includes_all", ScalarFunctionId::kArrayIncludesAll},
    {"array_includes_any", ScalarFunctionId::kArrayIncludesAny},
    {"array_is_distinct", ScalarFunctionId::kArrayIsDistinct},
    {"array_last", ScalarFunctionId::kArrayLast},
    {"array_length", ScalarFunctionId::kArrayLength, ScalarResultKind::kBigInt},
    {"array_reverse", ScalarFunctionId::kArrayReverse},
    {"array_slice", ScalarFunctionId::kArraySlice},
    {"array_to_string", ScalarFunctionId::kArrayToString},
    {"ascii", ScalarFunctionId::kAscii, ScalarResultKind::kBigInt},
    {"asin", ScalarFunctionId::kAsin, ScalarResultKind::kDouble},
    {"atan", ScalarFunctionId::kAtan, ScalarResultKind::kDouble},
    {"atan2", ScalarFunctionId::kAtan2, ScalarResultKind::kDouble},
    {"bit_cast_to_int64", ScalarFunctionId::kBitCastToInt64},
    {"bit_cast_to_uint64", ScalarFunctionId::kBitCastToUint64},
    {"bit_count", ScalarFunctionId::kBitCount, ScalarResultKind::kBigInt},
    {"bool", ScalarFunctionId::kBool, ScalarResultKind::kBigInt},
    {"byte_left", ScalarFunctionId::kByteLeft, ScalarResultKind::kBytes},
    {"byte_length", ScalarFunctionId::kByteLength, ScalarResultKind::kBigInt},
    {"byte_regexp_extract", ScalarFunctionId::kByteRegexpExtract,
     ScalarResultKind::kBytes},
    {"byte_regexp_extract_all", ScalarFunctionId::kByteRegexpExtractAll,
     ScalarResultKind::kArray},
    {"byte_regexp_instr", ScalarFunctionId::kByteRegexpInstr,
     ScalarResultKind::kBigInt},
    {"byte_regexp_match", ScalarFunctionId::kByteRegexpMatch,
     ScalarResultKind::kBigInt},
    {"byte_regexp_replace", ScalarFunctionId::kByteRegexpReplace,
     ScalarResultKind::kBytes},
    {"byte_reverse", ScalarFunctionId::kByteReverse, ScalarResultKind::kBytes},
    {"byte_right", ScalarFunctionId::kByteRight, ScalarResultKind::kBytes},
    {"byte_strpos", ScalarFunctionId::kByteStrpos, ScalarResultKind::kBigInt},
    {"byte_substr", ScalarFunctionId::kByteSubstr, ScalarResultKind::kBytes},
    {"cbrt", ScalarFunctionId::kCbrt, ScalarResultKind::kDouble},
    {"ceil", ScalarFunctionId::kCeil, ScalarResultKind::kCustom},
    {"ceiling", ScalarFunctionId::kCeiling, ScalarResultKind::kCustom},
    {"char_length", ScalarFunctionId::kCharLength, ScalarResultKind::kBigInt},
    {"character_length", ScalarFunctionId::kCharacterLength,
     ScalarResultKind::kBigInt},
    {"chr", ScalarFunctionId::kChr},
    {"coalesce", ScalarFunctionId::kCoalesce, ScalarResultKind::kCustom},
    {"code_points_to_bytes", ScalarFunctionId::kCodePointsToBytes},
    {"code_points_to_string", ScalarFunctionId::kCodePointsToString},
    {"collate", ScalarFunctionId::kCollate},
    {"concat", ScalarFunctionId::kConcat, ScalarResultKind::kCustom},
    {"contains_substr", ScalarFunctionId::kContainsSubstr,
     ScalarResultKind::kBigInt},
    {"cos", ScalarFunctionId::kCos, ScalarResultKind::kDouble},
    {"cosh", ScalarFunctionId::kCosh, ScalarResultKind::kDouble},
    {"cosine_distance", ScalarFunctionId::kCosineDistance,
     ScalarResultKind::kDouble},
    {"cot", ScalarFunctionId::kCot, ScalarResultKind::kDouble},
    {"coth", ScalarFunctionId::kCoth, ScalarResultKind::kDouble},
    {"csc", ScalarFunctionId::kCsc, ScalarResultKind::kDouble},
    {"csch", ScalarFunctionId::kCsch, ScalarResultKind::kDouble},
    {"current_catalog", ScalarFunctionId::kCurrentCatalog},
    {"current_date", ScalarFunctionId::kCurrentDate, ScalarResultKind::kDate},
    {"current_datetime", ScalarFunctionId::kCurrentDatetime,
     ScalarResultKind::kDatetime},
    {"current_role", ScalarFunctionId::kCurrentRole},
    {"current_schema", ScalarFunctionId::kCurrentSchema},
    {"current_time", ScalarFunctionId::kCurrentTime, ScalarResultKind::kTime},
    {"current_timestamp", ScalarFunctionId::kCurrentTimestamp,
     ScalarResultKind::kTimestamp},
    {"current_user", ScalarFunctionId::kCurrentUser},
    {"date", ScalarFunctionId::kDate},
    {"date_add", ScalarFunctionId::kDateAdd, ScalarResultKind::kCustom},
    {"date_bucket", ScalarFunctionId::kDateBucket, ScalarResultKind::kCustom},
    {"date_diff", ScalarFunctionId::kDateDiff, ScalarResultKind::kBigInt},
    {"date_from_unix_date", ScalarFunctionId::kDateFromUnixDate,
     ScalarResultKind::kDate},
    {"date_sub", ScalarFunctionId::kDateSub, ScalarResultKind::kCustom},
    {"date_trunc", ScalarFunctionId::kDateTrunc, ScalarResultKind::kCustom},
    {"datetime", ScalarFunctionId::kDatetime, ScalarResultKind::kDatetime},
    {"datetime_add", ScalarFunctionId::kDatetimeAdd,
     ScalarResultKind::kDatetime},
    {"datetime_bucket", ScalarFunctionId::kDatetimeBucket,
     ScalarResultKind::kDatetime},
    {"datetime_diff", ScalarFunctionId::kDatetimeDiff,
     ScalarResultKind::kBigInt},
    {"datetime_sub", ScalarFunctionId::kDatetimeSub,
     ScalarResultKind::kDatetime},
    {"datetime_trunc", ScalarFunctionId::kDatetimeTrunc,
     ScalarResultKind::kDatetime},
    {"degrees", ScalarFunctionId::kDegrees, ScalarResultKind::kDouble},
    {"div", ScalarFunctionId::kDiv, ScalarResultKind::kCustom},
    {"edit_distance", ScalarFunctionId::kEditDistance,
     ScalarResultKind::kBigInt},
    {"element", ScalarFunctionId::kElement},
    {"ends_with", ScalarFunctionId::kEndsWith, ScalarResultKind::kBigInt},
    {"error", ScalarFunctionId::kError, ScalarResultKind::kInvalid},
    {"euclidean_distance", ScalarFunctionId::kEuclideanDistance},
    {"exp", ScalarFunctionId::kExp, ScalarResultKind::kDouble},
    {"extract_date", ScalarFunctionId::kExtractDate, ScalarResultKind::kDate},
    {"extract_datetime", ScalarFunctionId::kExtractDatetime,
     ScalarResultKind::kDatetime},
    {"extract_day", ScalarFunctionId::kExtractDay, ScalarResultKind::kBigInt},
    {"extract_dayofweek", ScalarFunctionId::kExtractDayofweek,
     ScalarResultKind::kBigInt},
    {"extract_dayofyear", ScalarFunctionId::kExtractDayofyear,
     ScalarResultKind::kBigInt},
    {"extract_hour", ScalarFunctionId::kExtractHour, ScalarResultKind::kBigInt},
    {"extract_isoweek", ScalarFunctionId::kExtractIsoweek,
     ScalarResultKind::kBigInt},
    {"extract_isoyear", ScalarFunctionId::kExtractIsoyear,
     ScalarResultKind::kBigInt},
    {"extract_microsecond", ScalarFunctionId::kExtractMicrosecond,
     ScalarResultKind::kBigInt},
    {"extract_millisecond", ScalarFunctionId::kExtractMillisecond,
     ScalarResultKind::kBigInt},
    {"extract_minute", ScalarFunctionId::kExtractMinute,
     ScalarResultKind::kBigInt},
    {"extract_month", ScalarFunctionId::kExtractMonth,
     ScalarResultKind::kBigInt},
    {"extract_nanosecond", ScalarFunctionId::kExtractNanosecond,
     ScalarResultKind::kBigInt},
    {"extract_quarter", ScalarFunctionId::kExtractQuarter,
     ScalarResultKind::kBigInt},
    {"extract_second", ScalarFunctionId::kExtractSecond,
     ScalarResultKind::kBigInt},
    {"extract_time", ScalarFunctionId::kExtractTime, ScalarResultKind::kTime},
    {"extract_week", ScalarFunctionId::kExtractWeek, ScalarResultKind::kBigInt},
    {"extract_weekday", ScalarFunctionId::kExtractWeekday,
     ScalarResultKind::kBigInt},
    {"extract_year", ScalarFunctionId::kExtractYear, ScalarResultKind::kBigInt},
    {"farm_fingerprint", ScalarFunctionId::kFarmFingerprint,
     ScalarResultKind::kBigInt},
    {"float64", ScalarFunctionId::kFloat64, ScalarResultKind::kDouble},
    {"floor", ScalarFunctionId::kFloor, ScalarResultKind::kCustom},
    {"format", ScalarFunctionId::kFormat},
    {"format_date", ScalarFunctionId::kFormatDate},
    {"format_datetime", ScalarFunctionId::kFormatDatetime},
    {"format_time", ScalarFunctionId::kFormatTime},
    {"format_timestamp", ScalarFunctionId::kFormatTimestamp},
    {"from_base32", ScalarFunctionId::kFromBase32, ScalarResultKind::kBytes},
    {"from_base64", ScalarFunctionId::kFromBase64, ScalarResultKind::kBytes},
    {"from_hex", ScalarFunctionId::kFromHex, ScalarResultKind::kBytes},
    {"generate_array", ScalarFunctionId::kGenerateArray,
     ScalarResultKind::kArray},
    {"generate_date_array", ScalarFunctionId::kGenerateDateArray,
     ScalarResultKind::kArray},
    {"generate_series", ScalarFunctionId::kGenerateSeries,
     ScalarResultKind::kArray},
    {"generate_timestamp_array", ScalarFunctionId::kGenerateTimestampArray,
     ScalarResultKind::kArray},
    {"generate_uuid", ScalarFunctionId::kGenerateUuid},
    {"get_field", ScalarFunctionId::kGetField, ScalarResultKind::kCustom},
    {"greatest", ScalarFunctionId::kGreatest, ScalarResultKind::kCustom},
    {"hll_count.extract", ScalarFunctionId::kHllCountExtract},
    {"ieee_divide", ScalarFunctionId::kIeeeDivide, ScalarResultKind::kDouble},
    {"if", ScalarFunctionId::kIf, ScalarResultKind::kCustom},
    {"iferror", ScalarFunctionId::kIferror, ScalarResultKind::kCustom},
    {"ifnull", ScalarFunctionId::kIfnull, ScalarResultKind::kCustom},
    {"initcap", ScalarFunctionId::kInitcap},
    {"instr", ScalarFunctionId::kInstr, ScalarResultKind::kBigInt},
    {"int64", ScalarFunctionId::kInt64, ScalarResultKind::kBigInt},
    {"is_inf", ScalarFunctionId::kIsInf, ScalarResultKind::kBigInt},
    {"is_nan", ScalarFunctionId::kIsNan, ScalarResultKind::kBigInt},
    {"iserror", ScalarFunctionId::kIserror, ScalarResultKind::kBigInt},
    {"json_array", ScalarFunctionId::kJsonArray},
    {"json_array_length", ScalarFunctionId::kJsonArrayLength,
     ScalarResultKind::kBigInt},
    {"json_exists", ScalarFunctionId::kJsonExists, ScalarResultKind::kBigInt},
    {"json_extract", ScalarFunctionId::kJsonExtract},
    {"json_extract_array", ScalarFunctionId::kJsonExtractArray,
     ScalarResultKind::kArray},
    {"json_extract_scalar", ScalarFunctionId::kJsonExtractScalar},
    {"json_extract_string_array", ScalarFunctionId::kJsonExtractStringArray,
     ScalarResultKind::kArray},
    {"json_insert", ScalarFunctionId::kJsonInsert},
    {"json_keys", ScalarFunctionId::kJsonKeys, ScalarResultKind::kArray},
    {"json_object", ScalarFunctionId::kJsonObject},
    {"json_query", ScalarFunctionId::kJsonQuery},
    {"json_query_array", ScalarFunctionId::kJsonQueryArray,
     ScalarResultKind::kArray},
    {"json_remove", ScalarFunctionId::kJsonRemove},
    {"json_replace", ScalarFunctionId::kJsonReplace},
    {"json_set", ScalarFunctionId::kJsonSet},
    {"json_type", ScalarFunctionId::kJsonType},
    {"json_value", ScalarFunctionId::kJsonValue},
    {"json_value_array", ScalarFunctionId::kJsonValueArray,
     ScalarResultKind::kArray},
    {"justify_days", ScalarFunctionId::kJustifyDays,
     ScalarResultKind::kInterval},
    {"justify_hours", ScalarFunctionId::kJustifyHours,
     ScalarResultKind::kInterval},
    {"justify_interval", ScalarFunctionId::kJustifyInterval,
     ScalarResultKind::kInterval},
    {"last_day", ScalarFunctionId::kLastDay, ScalarResultKind::kDate},
    {"lax_bool", ScalarFunctionId::kLaxBool, ScalarResultKind::kBigInt},
    {"lax_float64", ScalarFunctionId::kLaxFloat64, ScalarResultKind::kDouble},
    {"lax_int64", ScalarFunctionId::kLaxInt64, ScalarResultKind::kBigInt},
    {"lax_string", ScalarFunctionId::kLaxString},
    {"least", ScalarFunctionId::kLeast, ScalarResultKind::kCustom},
    {"left", ScalarFunctionId::kLeft, ScalarResultKind::kCustom},
    {"length", ScalarFunctionId::kLength, ScalarResultKind::kBigInt},
    {"ln", ScalarFunctionId::kLn, ScalarResultKind::kDouble},
    {"localtime", ScalarFunctionId::kLocalTime, ScalarResultKind::kTime},
    {"localtimestamp", ScalarFunctionId::kLocalTimestamp,
     ScalarResultKind::kTimestamp},
    {"log", ScalarFunctionId::kLog, ScalarResultKind::kDouble},
    {"log10", ScalarFunctionId::kLog10, ScalarResultKind::kDouble},
    {"lower", ScalarFunctionId::kLower, ScalarResultKind::kCustom},
    {"lpad", ScalarFunctionId::kLpad, ScalarResultKind::kCustom},
    {"ltrim", ScalarFunctionId::kLtrim, ScalarResultKind::kCustom},
    {"make_interval", ScalarFunctionId::kMakeInterval,
     ScalarResultKind::kInterval},
    {"md5", ScalarFunctionId::kMd5},
    {"mod", ScalarFunctionId::kMod, ScalarResultKind::kCustom},
    {"months_between", ScalarFunctionId::kMonthsBetween,
     ScalarResultKind::kDouble},
    {"next_day", ScalarFunctionId::kNextDay, ScalarResultKind::kDate},
    {"normalize", ScalarFunctionId::kNormalize},
    {"normalize_and_casefold", ScalarFunctionId::kNormalizeAndCasefold},
    {"nullif", ScalarFunctionId::kNullif, ScalarResultKind::kCustom},
    {"nulliferror", ScalarFunctionId::kNulliferror, ScalarResultKind::kCustom},
    {"octet_length", ScalarFunctionId::kOctetLength, ScalarResultKind::kBigInt},
    {"offset", ScalarFunctionId::kOffset},
    {"ordinal", ScalarFunctionId::kOrdinal},
    {"parse_date", ScalarFunctionId::kParseDate},
    {"parse_datetime", ScalarFunctionId::kParseDatetime,
     ScalarResultKind::kDatetime},
    {"parse_json", ScalarFunctionId::kParseJson},
    {"parse_time", ScalarFunctionId::kParseTime, ScalarResultKind::kTime},
    {"parse_timestamp", ScalarFunctionId::kParseTimestamp,
     ScalarResultKind::kTimestamp},
    {"pi", ScalarFunctionId::kPi, ScalarResultKind::kDouble},
    {"pow", ScalarFunctionId::kPow, ScalarResultKind::kDouble},
    {"power", ScalarFunctionId::kPower, ScalarResultKind::kDouble},
    {"radians", ScalarFunctionId::kRadians, ScalarResultKind::kDouble},
    {"rand", ScalarFunctionId::kRand, ScalarResultKind::kDouble},
    {"regexp_contains", ScalarFunctionId::kRegexpContains,
     ScalarResultKind::kBigInt},
    {"regexp_extract", ScalarFunctionId::kRegexpExtract,
     ScalarResultKind::kCustom},
    {"regexp_extract_all", ScalarFunctionId::kRegexpExtractAll,
     ScalarResultKind::kArray},
    {"regexp_extract_groups", ScalarFunctionId::kRegexpExtractGroups,
     ScalarResultKind::kArray},
    {"regexp_instr", ScalarFunctionId::kRegexpInstr, ScalarResultKind::kBigInt},
    {"regexp_match", ScalarFunctionId::kRegexpMatch, ScalarResultKind::kBigInt},
    {"regexp_replace", ScalarFunctionId::kRegexpReplace,
     ScalarResultKind::kCustom},
    {"regexp_substr", ScalarFunctionId::kRegexpSubstr,
     ScalarResultKind::kCustom},
    {"repeat", ScalarFunctionId::kRepeat, ScalarResultKind::kCustom},
    {"replace", ScalarFunctionId::kReplace, ScalarResultKind::kCustom},
    {"reverse", ScalarFunctionId::kReverse, ScalarResultKind::kCustom},
    {"right", ScalarFunctionId::kRight, ScalarResultKind::kCustom},
    {"round", ScalarFunctionId::kRound, ScalarResultKind::kCustom},
    {"rpad", ScalarFunctionId::kRpad, ScalarResultKind::kCustom},
    {"rtrim", ScalarFunctionId::kRtrim, ScalarResultKind::kCustom},
    {"safe_add", ScalarFunctionId::kSafeAdd, ScalarResultKind::kCustom},
    {"safe_convert_bytes_to_string",
     ScalarFunctionId::kSafeConvertBytesToString},
    {"safe_divide", ScalarFunctionId::kSafeDivide, ScalarResultKind::kCustom},
    {"safe_multiply", ScalarFunctionId::kSafeMultiply,
     ScalarResultKind::kCustom},
    {"safe_negate", ScalarFunctionId::kSafeNegate, ScalarResultKind::kCustom},
    {"safe_subtract", ScalarFunctionId::kSafeSubtract,
     ScalarResultKind::kCustom},
    {"search_substring", ScalarFunctionId::kSearchSubstring,
     ScalarResultKind::kBigInt},
    {"sec", ScalarFunctionId::kSec, ScalarResultKind::kDouble},
    {"sech", ScalarFunctionId::kSech, ScalarResultKind::kDouble},
    {"session_user", ScalarFunctionId::kSessionUser},
    {"sha1", ScalarFunctionId::kSha1},
    {"sha256", ScalarFunctionId::kSha256},
    {"sha512", ScalarFunctionId::kSha512},
    {"sign", ScalarFunctionId::kSign, ScalarResultKind::kCustom},
    {"sin", ScalarFunctionId::kSin, ScalarResultKind::kDouble},
    {"sinh", ScalarFunctionId::kSinh, ScalarResultKind::kDouble},
    {"soundex", ScalarFunctionId::kSoundex},
    {"split", ScalarFunctionId::kSplit, ScalarResultKind::kArray},
    {"split_substr", ScalarFunctionId::kSplitSubstr},
    {"sqrt", ScalarFunctionId::kSqrt, ScalarResultKind::kDouble},
    {"starts_with", ScalarFunctionId::kStartsWith, ScalarResultKind::kBigInt},
    {"string", ScalarFunctionId::kString},
    {"strpos", ScalarFunctionId::kStrpos, ScalarResultKind::kBigInt},
    {"substr", ScalarFunctionId::kSubstr, ScalarResultKind::kCustom},
    {"substring", ScalarFunctionId::kSubstring, ScalarResultKind::kCustom},
    {"tan", ScalarFunctionId::kTan, ScalarResultKind::kDouble},
    {"tanh", ScalarFunctionId::kTanh, ScalarResultKind::kDouble},
    {"time", ScalarFunctionId::kTime, ScalarResultKind::kTime},
    {"time_add", ScalarFunctionId::kTimeAdd, ScalarResultKind::kTime},
    {"time_diff", ScalarFunctionId::kTimeDiff, ScalarResultKind::kBigInt},
    {"time_sub", ScalarFunctionId::kTimeSub, ScalarResultKind::kTime},
    {"time_trunc", ScalarFunctionId::kTimeTrunc, ScalarResultKind::kTime},
    {"timestamp", ScalarFunctionId::kTimestamp, ScalarResultKind::kTimestamp},
    {"timestamp_add", ScalarFunctionId::kTimestampAdd,
     ScalarResultKind::kTimestamp},
    {"timestamp_bucket", ScalarFunctionId::kTimestampBucket,
     ScalarResultKind::kTimestamp},
    {"timestamp_diff", ScalarFunctionId::kTimestampDiff,
     ScalarResultKind::kBigInt},
    {"timestamp_sub", ScalarFunctionId::kTimestampSub,
     ScalarResultKind::kTimestamp},
    {"timestamp_trunc", ScalarFunctionId::kTimestampTrunc,
     ScalarResultKind::kTimestamp},
    {"to_base32", ScalarFunctionId::kToBase32},
    {"to_base64", ScalarFunctionId::kToBase64},
    {"to_code_points", ScalarFunctionId::kToCodePoints,
     ScalarResultKind::kArray},
    {"to_hex", ScalarFunctionId::kToHex},
    {"to_json", ScalarFunctionId::kToJson},
    {"to_json_string", ScalarFunctionId::kToJsonString},
    {"translate", ScalarFunctionId::kTranslate},
    {"trim", ScalarFunctionId::kTrim, ScalarResultKind::kCustom},
    {"trunc", ScalarFunctionId::kTrunc, ScalarResultKind::kCustom},
    {"truncate", ScalarFunctionId::kTruncate, ScalarResultKind::kCustom},
    {"unicode", ScalarFunctionId::kUnicode, ScalarResultKind::kBigInt},
    {"unix_date", ScalarFunctionId::kUnixDate, ScalarResultKind::kBigInt},
    {"unix_micros", ScalarFunctionId::kUnixMicros, ScalarResultKind::kBigInt},
    {"unix_millis", ScalarFunctionId::kUnixMillis, ScalarResultKind::kBigInt},
    {"unix_seconds", ScalarFunctionId::kUnixSeconds, ScalarResultKind::kBigInt},
    {"upper", ScalarFunctionId::kUpper, ScalarResultKind::kCustom},
    {"user", ScalarFunctionId::kUser},
    {"utf8_left", ScalarFunctionId::kUtf8Left},
    {"utf8_right", ScalarFunctionId::kUtf8Right},
    {"week", ScalarFunctionId::kWeek},
});

inline constexpr size_t kScalarRegistryTableSize = 1024;
static_assert(kBuiltinScalarFunctions.size() * 2 <= kScalarRegistryTableSize);
inline constexpr size_t kScalarRegistryTableMask = kScalarRegistryTableSize - 1;

struct FrozenRegistrySlot {
  uint64_t hash{0};
  std::string_view name;
  ScalarFunctionId id{ScalarFunctionId::kUnknown};
};

consteval std::array<FrozenRegistrySlot, kScalarRegistryTableSize>
BuildFrozenScalarRegistry() {
  std::array<FrozenRegistrySlot, kScalarRegistryTableSize> table{};
  for (const auto& entry : kBuiltinScalarFunctions) {
    const uint64_t h = HashAsciiICase(entry.name);
    size_t idx = static_cast<size_t>(h) & kScalarRegistryTableMask;
    while (table[idx].id != ScalarFunctionId::kUnknown) {
      idx = (idx + 1) & kScalarRegistryTableMask;
    }
    table[idx] =
        FrozenRegistrySlot{.hash = h, .name = entry.name, .id = entry.id};
  }
  return table;
}

inline constexpr std::array<FrozenRegistrySlot, kScalarRegistryTableSize>
    kFrozenScalarRegistry = BuildFrozenScalarRegistry();

inline constexpr size_t kScalarFunctionIdTableSize =
    static_cast<size_t>(ScalarFunctionId::kWeek) + 1;

consteval std::array<ScalarResultKind, kScalarFunctionIdTableSize>
BuildScalarResultTable() {
  std::array<ScalarResultKind, kScalarFunctionIdTableSize> table{};
  table.fill(ScalarResultKind::kVarChar);
  table[static_cast<size_t>(ScalarFunctionId::kUnknown)] =
      ScalarResultKind::kCustom;
  table[static_cast<size_t>(ScalarFunctionId::kExtractWeekWithParam)] =
      ScalarResultKind::kBigInt;
  table[static_cast<size_t>(ScalarFunctionId::kExtractOther)] =
      ScalarResultKind::kBigInt;
  for (const auto& entry : kBuiltinScalarFunctions) {
    table[static_cast<size_t>(entry.id)] = entry.result_kind;
  }
  return table;
}

inline constexpr std::array<ScalarResultKind, kScalarFunctionIdTableSize>
    kScalarResultKinds = BuildScalarResultTable();

}  // namespace detail

// O(1) static lookup of a built-in scalar function identifier (ASCII
// case-insensitive). Dynamic EXTRACT(<part>) prefixes map to
// kExtractWeekWithParam / kExtractOther; unrecognized names (JSON-family
// functions, SQL UDFs, or invalid names) return kUnknown.
[[nodiscard]] constexpr ScalarFunctionId LookupScalarFunctionId(
    std::string_view name) noexcept {
  const uint64_t h = detail::HashAsciiICase(name);
  size_t idx = static_cast<size_t>(h) & detail::kScalarRegistryTableMask;
  while (true) {
    const auto& slot = detail::kFrozenScalarRegistry[idx];
    if (slot.id == ScalarFunctionId::kUnknown) {
      break;
    }
    if (slot.hash == h && detail::EqualsAsciiICase(name, slot.name)) {
      return slot.id;
    }
    idx = (idx + 1) & detail::kScalarRegistryTableMask;
  }
  if (detail::StartsWithAsciiICase(name, "extract_")) {
    if (name.size() >= sizeof("extract_week(") &&
        detail::StartsWithAsciiICase(name, "extract_week(") &&
        name.back() == ')') {
      return ScalarFunctionId::kExtractWeekWithParam;
    }
    return ScalarFunctionId::kExtractOther;
  }
  return ScalarFunctionId::kUnknown;
}

// Returns the canonical lowercase builtin name for fixed entries, or empty
// string_view for kUnknown and dynamic kExtractWeekWithParam / kExtractOther.
[[nodiscard]] constexpr std::string_view ScalarFunctionName(
    ScalarFunctionId id) noexcept {
  for (const auto& entry : detail::kBuiltinScalarFunctions) {
    if (entry.id == id) {
      return entry.name;
    }
  }
  return {};
}

// O(1) static result kind lookup for ResolveFunctionResultType().
[[nodiscard]] constexpr ScalarResultKind ScalarFunctionStaticResult(
    ScalarFunctionId id) noexcept {
  const auto idx = static_cast<size_t>(id);
  return idx < detail::kScalarFunctionIdTableSize
             ? detail::kScalarResultKinds[idx]
             : ScalarResultKind::kCustom;
}

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_FUNCTION_REGISTRY_HPP
