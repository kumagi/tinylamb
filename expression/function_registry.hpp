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
  kInternalPipeConcat,
  kInternalProtoNew,
  kInternalProtoSet,
  kInternalSafeCastVector,
  kInternalShiftLeft,
  kInternalShiftRight,
  kInternalStructJson,
  kInternalStructSet,
  kInternalValueTableProto,
  kInternalValueTableProtoExisting,
  kInternalValueTableValue,
  kAbs,
  kAcos,
  kArrayToString,
  kAscii,
  kAsin,
  kAtan,
  kAtan2,
  kBitCount,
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
  kCurrentDate,
  kCurrentDatetime,
  kCurrentTimestamp,
  kCurrentUser,
  kDegrees,
  kDiv,
  kEditDistance,
  kEndsWith,
  kError,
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
  kFloor,
  kFormat,
  kFormatDate,
  kFormatDatetime,
  kFormatTime,
  kFormatTimestamp,
  kGenerateArray,
  kGenerateDateArray,
  kGenerateSeries,
  kGenerateTimestampArray,
  kGetField,
  kGreatest,
  kIeeeDivide,
  kIfnull,
  kInitcap,
  kInstr,
  kIsInf,
  kIsNan,
  kJsonExists,
  kJsonExtract,
  kJsonExtractArray,
  kJsonExtractScalar,
  kJsonExtractStringArray,
  kJsonQuery,
  kJsonQueryArray,
  kJsonValue,
  kJsonValueArray,
  kLeast,
  kLeft,
  kLength,
  kLn,
  kLog,
  kLog10,
  kLower,
  kLpad,
  kLtrim,
  kMakeInterval,
  kMd5,
  kMod,
  kNormalize,
  kNormalizeAndCasefold,
  kNullif,
  kOctetLength,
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
  kTimeDiff,
  kTimeTrunc,
  kToCodePoints,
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
};

namespace detail {

struct ScalarFunctionEntry {
  std::string_view name;
  ScalarFunctionId id{ScalarFunctionId::kUnknown};
};

constexpr inline char AsciiLowerChar(char c) noexcept {
  return (c >= 'A' && c <= 'Z') ? static_cast<char>(c + ('a' - 'A')) : c;
}

constexpr inline uint64_t HashAsciiICase(std::string_view s) noexcept {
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

constexpr inline bool EqualsAsciiICase(std::string_view a,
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

constexpr inline bool StartsWithAsciiICase(
    std::string_view s, std::string_view lower_prefix) noexcept {
  if (s.size() < lower_prefix.size()) {
    return false;
  }
  return EqualsAsciiICase(s.substr(0, lower_prefix.size()), lower_prefix);
}

inline constexpr std::array kBuiltinScalarFunctions = {
    ScalarFunctionEntry{"$proto_enum_guard", ScalarFunctionId::kProtoEnumGuard},
    ScalarFunctionEntry{"$proto_field_guard",
                        ScalarFunctionId::kProtoFieldGuard},
    ScalarFunctionEntry{"$proto_repeated_guard",
                        ScalarFunctionId::kProtoRepeatedGuard},
    ScalarFunctionEntry{"__between", ScalarFunctionId::kInternalBetween},
    ScalarFunctionEntry{"__bit_and", ScalarFunctionId::kInternalBitAnd},
    ScalarFunctionEntry{"__bit_or", ScalarFunctionId::kInternalBitOr},
    ScalarFunctionEntry{"__bit_xor", ScalarFunctionId::kInternalBitXor},
    ScalarFunctionEntry{"__bool_tag__", ScalarFunctionId::kInternalBoolTag},
    ScalarFunctionEntry{"__cast_vector", ScalarFunctionId::kInternalCastVector},
    ScalarFunctionEntry{"__get_extension",
                        ScalarFunctionId::kInternalGetExtension},
    ScalarFunctionEntry{"__get_field_safe",
                        ScalarFunctionId::kInternalGetFieldSafe},
    ScalarFunctionEntry{"__pipe_concat", ScalarFunctionId::kInternalPipeConcat},
    ScalarFunctionEntry{"__proto_new", ScalarFunctionId::kInternalProtoNew},
    ScalarFunctionEntry{"__proto_set", ScalarFunctionId::kInternalProtoSet},
    ScalarFunctionEntry{"__safe_cast_vector",
                        ScalarFunctionId::kInternalSafeCastVector},
    ScalarFunctionEntry{"__shift_left", ScalarFunctionId::kInternalShiftLeft},
    ScalarFunctionEntry{"__shift_right", ScalarFunctionId::kInternalShiftRight},
    ScalarFunctionEntry{"__struct_json__",
                        ScalarFunctionId::kInternalStructJson},
    ScalarFunctionEntry{"__struct_set", ScalarFunctionId::kInternalStructSet},
    ScalarFunctionEntry{"__value_table_proto",
                        ScalarFunctionId::kInternalValueTableProto},
    ScalarFunctionEntry{"__value_table_proto_existing",
                        ScalarFunctionId::kInternalValueTableProtoExisting},
    ScalarFunctionEntry{"__value_table_value",
                        ScalarFunctionId::kInternalValueTableValue},
    ScalarFunctionEntry{"abs", ScalarFunctionId::kAbs},
    ScalarFunctionEntry{"acos", ScalarFunctionId::kAcos},
    ScalarFunctionEntry{"array_to_string", ScalarFunctionId::kArrayToString},
    ScalarFunctionEntry{"ascii", ScalarFunctionId::kAscii},
    ScalarFunctionEntry{"asin", ScalarFunctionId::kAsin},
    ScalarFunctionEntry{"atan", ScalarFunctionId::kAtan},
    ScalarFunctionEntry{"atan2", ScalarFunctionId::kAtan2},
    ScalarFunctionEntry{"bit_count", ScalarFunctionId::kBitCount},
    ScalarFunctionEntry{"byte_left", ScalarFunctionId::kByteLeft},
    ScalarFunctionEntry{"byte_length", ScalarFunctionId::kByteLength},
    ScalarFunctionEntry{"byte_regexp_extract",
                        ScalarFunctionId::kByteRegexpExtract},
    ScalarFunctionEntry{"byte_regexp_extract_all",
                        ScalarFunctionId::kByteRegexpExtractAll},
    ScalarFunctionEntry{"byte_regexp_instr",
                        ScalarFunctionId::kByteRegexpInstr},
    ScalarFunctionEntry{"byte_regexp_match",
                        ScalarFunctionId::kByteRegexpMatch},
    ScalarFunctionEntry{"byte_regexp_replace",
                        ScalarFunctionId::kByteRegexpReplace},
    ScalarFunctionEntry{"byte_reverse", ScalarFunctionId::kByteReverse},
    ScalarFunctionEntry{"byte_right", ScalarFunctionId::kByteRight},
    ScalarFunctionEntry{"byte_strpos", ScalarFunctionId::kByteStrpos},
    ScalarFunctionEntry{"byte_substr", ScalarFunctionId::kByteSubstr},
    ScalarFunctionEntry{"cbrt", ScalarFunctionId::kCbrt},
    ScalarFunctionEntry{"ceil", ScalarFunctionId::kCeil},
    ScalarFunctionEntry{"ceiling", ScalarFunctionId::kCeiling},
    ScalarFunctionEntry{"char_length", ScalarFunctionId::kCharLength},
    ScalarFunctionEntry{"character_length", ScalarFunctionId::kCharacterLength},
    ScalarFunctionEntry{"chr", ScalarFunctionId::kChr},
    ScalarFunctionEntry{"coalesce", ScalarFunctionId::kCoalesce},
    ScalarFunctionEntry{"code_points_to_bytes",
                        ScalarFunctionId::kCodePointsToBytes},
    ScalarFunctionEntry{"code_points_to_string",
                        ScalarFunctionId::kCodePointsToString},
    ScalarFunctionEntry{"collate", ScalarFunctionId::kCollate},
    ScalarFunctionEntry{"concat", ScalarFunctionId::kConcat},
    ScalarFunctionEntry{"contains_substr", ScalarFunctionId::kContainsSubstr},
    ScalarFunctionEntry{"cos", ScalarFunctionId::kCos},
    ScalarFunctionEntry{"cosh", ScalarFunctionId::kCosh},
    ScalarFunctionEntry{"cosine_distance", ScalarFunctionId::kCosineDistance},
    ScalarFunctionEntry{"cot", ScalarFunctionId::kCot},
    ScalarFunctionEntry{"coth", ScalarFunctionId::kCoth},
    ScalarFunctionEntry{"csc", ScalarFunctionId::kCsc},
    ScalarFunctionEntry{"csch", ScalarFunctionId::kCsch},
    ScalarFunctionEntry{"current_date", ScalarFunctionId::kCurrentDate},
    ScalarFunctionEntry{"current_datetime", ScalarFunctionId::kCurrentDatetime},
    ScalarFunctionEntry{"current_timestamp",
                        ScalarFunctionId::kCurrentTimestamp},
    ScalarFunctionEntry{"current_user", ScalarFunctionId::kCurrentUser},
    ScalarFunctionEntry{"degrees", ScalarFunctionId::kDegrees},
    ScalarFunctionEntry{"div", ScalarFunctionId::kDiv},
    ScalarFunctionEntry{"edit_distance", ScalarFunctionId::kEditDistance},
    ScalarFunctionEntry{"ends_with", ScalarFunctionId::kEndsWith},
    ScalarFunctionEntry{"error", ScalarFunctionId::kError},
    ScalarFunctionEntry{"exp", ScalarFunctionId::kExp},
    ScalarFunctionEntry{"extract_date", ScalarFunctionId::kExtractDate},
    ScalarFunctionEntry{"extract_datetime", ScalarFunctionId::kExtractDatetime},
    ScalarFunctionEntry{"extract_day", ScalarFunctionId::kExtractDay},
    ScalarFunctionEntry{"extract_dayofweek",
                        ScalarFunctionId::kExtractDayofweek},
    ScalarFunctionEntry{"extract_dayofyear",
                        ScalarFunctionId::kExtractDayofyear},
    ScalarFunctionEntry{"extract_hour", ScalarFunctionId::kExtractHour},
    ScalarFunctionEntry{"extract_isoweek", ScalarFunctionId::kExtractIsoweek},
    ScalarFunctionEntry{"extract_isoyear", ScalarFunctionId::kExtractIsoyear},
    ScalarFunctionEntry{"extract_microsecond",
                        ScalarFunctionId::kExtractMicrosecond},
    ScalarFunctionEntry{"extract_millisecond",
                        ScalarFunctionId::kExtractMillisecond},
    ScalarFunctionEntry{"extract_minute", ScalarFunctionId::kExtractMinute},
    ScalarFunctionEntry{"extract_month", ScalarFunctionId::kExtractMonth},
    ScalarFunctionEntry{"extract_nanosecond",
                        ScalarFunctionId::kExtractNanosecond},
    ScalarFunctionEntry{"extract_quarter", ScalarFunctionId::kExtractQuarter},
    ScalarFunctionEntry{"extract_second", ScalarFunctionId::kExtractSecond},
    ScalarFunctionEntry{"extract_time", ScalarFunctionId::kExtractTime},
    ScalarFunctionEntry{"extract_week", ScalarFunctionId::kExtractWeek},
    ScalarFunctionEntry{"extract_weekday", ScalarFunctionId::kExtractWeekday},
    ScalarFunctionEntry{"extract_year", ScalarFunctionId::kExtractYear},
    ScalarFunctionEntry{"farm_fingerprint", ScalarFunctionId::kFarmFingerprint},
    ScalarFunctionEntry{"floor", ScalarFunctionId::kFloor},
    ScalarFunctionEntry{"format", ScalarFunctionId::kFormat},
    ScalarFunctionEntry{"format_date", ScalarFunctionId::kFormatDate},
    ScalarFunctionEntry{"format_datetime", ScalarFunctionId::kFormatDatetime},
    ScalarFunctionEntry{"format_time", ScalarFunctionId::kFormatTime},
    ScalarFunctionEntry{"format_timestamp", ScalarFunctionId::kFormatTimestamp},
    ScalarFunctionEntry{"generate_array", ScalarFunctionId::kGenerateArray},
    ScalarFunctionEntry{"generate_date_array",
                        ScalarFunctionId::kGenerateDateArray},
    ScalarFunctionEntry{"generate_series", ScalarFunctionId::kGenerateSeries},
    ScalarFunctionEntry{"generate_timestamp_array",
                        ScalarFunctionId::kGenerateTimestampArray},
    ScalarFunctionEntry{"get_field", ScalarFunctionId::kGetField},
    ScalarFunctionEntry{"greatest", ScalarFunctionId::kGreatest},
    ScalarFunctionEntry{"ieee_divide", ScalarFunctionId::kIeeeDivide},
    ScalarFunctionEntry{"ifnull", ScalarFunctionId::kIfnull},
    ScalarFunctionEntry{"initcap", ScalarFunctionId::kInitcap},
    ScalarFunctionEntry{"instr", ScalarFunctionId::kInstr},
    ScalarFunctionEntry{"is_inf", ScalarFunctionId::kIsInf},
    ScalarFunctionEntry{"is_nan", ScalarFunctionId::kIsNan},
    ScalarFunctionEntry{"json_exists", ScalarFunctionId::kJsonExists},
    ScalarFunctionEntry{"json_extract", ScalarFunctionId::kJsonExtract},
    ScalarFunctionEntry{"json_extract_array",
                        ScalarFunctionId::kJsonExtractArray},
    ScalarFunctionEntry{"json_extract_scalar",
                        ScalarFunctionId::kJsonExtractScalar},
    ScalarFunctionEntry{"json_extract_string_array",
                        ScalarFunctionId::kJsonExtractStringArray},
    ScalarFunctionEntry{"json_query", ScalarFunctionId::kJsonQuery},
    ScalarFunctionEntry{"json_query_array", ScalarFunctionId::kJsonQueryArray},
    ScalarFunctionEntry{"json_value", ScalarFunctionId::kJsonValue},
    ScalarFunctionEntry{"json_value_array", ScalarFunctionId::kJsonValueArray},
    ScalarFunctionEntry{"least", ScalarFunctionId::kLeast},
    ScalarFunctionEntry{"left", ScalarFunctionId::kLeft},
    ScalarFunctionEntry{"length", ScalarFunctionId::kLength},
    ScalarFunctionEntry{"ln", ScalarFunctionId::kLn},
    ScalarFunctionEntry{"log", ScalarFunctionId::kLog},
    ScalarFunctionEntry{"log10", ScalarFunctionId::kLog10},
    ScalarFunctionEntry{"lower", ScalarFunctionId::kLower},
    ScalarFunctionEntry{"lpad", ScalarFunctionId::kLpad},
    ScalarFunctionEntry{"ltrim", ScalarFunctionId::kLtrim},
    ScalarFunctionEntry{"make_interval", ScalarFunctionId::kMakeInterval},
    ScalarFunctionEntry{"md5", ScalarFunctionId::kMd5},
    ScalarFunctionEntry{"mod", ScalarFunctionId::kMod},
    ScalarFunctionEntry{"normalize", ScalarFunctionId::kNormalize},
    ScalarFunctionEntry{"normalize_and_casefold",
                        ScalarFunctionId::kNormalizeAndCasefold},
    ScalarFunctionEntry{"nullif", ScalarFunctionId::kNullif},
    ScalarFunctionEntry{"octet_length", ScalarFunctionId::kOctetLength},
    ScalarFunctionEntry{"parse_datetime", ScalarFunctionId::kParseDatetime},
    ScalarFunctionEntry{"parse_json", ScalarFunctionId::kParseJson},
    ScalarFunctionEntry{"parse_time", ScalarFunctionId::kParseTime},
    ScalarFunctionEntry{"parse_timestamp", ScalarFunctionId::kParseTimestamp},
    ScalarFunctionEntry{"pi", ScalarFunctionId::kPi},
    ScalarFunctionEntry{"pow", ScalarFunctionId::kPow},
    ScalarFunctionEntry{"power", ScalarFunctionId::kPower},
    ScalarFunctionEntry{"radians", ScalarFunctionId::kRadians},
    ScalarFunctionEntry{"rand", ScalarFunctionId::kRand},
    ScalarFunctionEntry{"regexp_contains", ScalarFunctionId::kRegexpContains},
    ScalarFunctionEntry{"regexp_extract", ScalarFunctionId::kRegexpExtract},
    ScalarFunctionEntry{"regexp_extract_all",
                        ScalarFunctionId::kRegexpExtractAll},
    ScalarFunctionEntry{"regexp_extract_groups",
                        ScalarFunctionId::kRegexpExtractGroups},
    ScalarFunctionEntry{"regexp_instr", ScalarFunctionId::kRegexpInstr},
    ScalarFunctionEntry{"regexp_match", ScalarFunctionId::kRegexpMatch},
    ScalarFunctionEntry{"regexp_replace", ScalarFunctionId::kRegexpReplace},
    ScalarFunctionEntry{"regexp_substr", ScalarFunctionId::kRegexpSubstr},
    ScalarFunctionEntry{"repeat", ScalarFunctionId::kRepeat},
    ScalarFunctionEntry{"replace", ScalarFunctionId::kReplace},
    ScalarFunctionEntry{"reverse", ScalarFunctionId::kReverse},
    ScalarFunctionEntry{"right", ScalarFunctionId::kRight},
    ScalarFunctionEntry{"round", ScalarFunctionId::kRound},
    ScalarFunctionEntry{"rpad", ScalarFunctionId::kRpad},
    ScalarFunctionEntry{"rtrim", ScalarFunctionId::kRtrim},
    ScalarFunctionEntry{"safe_add", ScalarFunctionId::kSafeAdd},
    ScalarFunctionEntry{"safe_convert_bytes_to_string",
                        ScalarFunctionId::kSafeConvertBytesToString},
    ScalarFunctionEntry{"safe_divide", ScalarFunctionId::kSafeDivide},
    ScalarFunctionEntry{"safe_multiply", ScalarFunctionId::kSafeMultiply},
    ScalarFunctionEntry{"safe_negate", ScalarFunctionId::kSafeNegate},
    ScalarFunctionEntry{"safe_subtract", ScalarFunctionId::kSafeSubtract},
    ScalarFunctionEntry{"search_substring", ScalarFunctionId::kSearchSubstring},
    ScalarFunctionEntry{"sec", ScalarFunctionId::kSec},
    ScalarFunctionEntry{"sech", ScalarFunctionId::kSech},
    ScalarFunctionEntry{"session_user", ScalarFunctionId::kSessionUser},
    ScalarFunctionEntry{"sha1", ScalarFunctionId::kSha1},
    ScalarFunctionEntry{"sha256", ScalarFunctionId::kSha256},
    ScalarFunctionEntry{"sha512", ScalarFunctionId::kSha512},
    ScalarFunctionEntry{"sign", ScalarFunctionId::kSign},
    ScalarFunctionEntry{"sin", ScalarFunctionId::kSin},
    ScalarFunctionEntry{"sinh", ScalarFunctionId::kSinh},
    ScalarFunctionEntry{"soundex", ScalarFunctionId::kSoundex},
    ScalarFunctionEntry{"split", ScalarFunctionId::kSplit},
    ScalarFunctionEntry{"split_substr", ScalarFunctionId::kSplitSubstr},
    ScalarFunctionEntry{"sqrt", ScalarFunctionId::kSqrt},
    ScalarFunctionEntry{"starts_with", ScalarFunctionId::kStartsWith},
    ScalarFunctionEntry{"string", ScalarFunctionId::kString},
    ScalarFunctionEntry{"strpos", ScalarFunctionId::kStrpos},
    ScalarFunctionEntry{"substr", ScalarFunctionId::kSubstr},
    ScalarFunctionEntry{"substring", ScalarFunctionId::kSubstring},
    ScalarFunctionEntry{"tan", ScalarFunctionId::kTan},
    ScalarFunctionEntry{"tanh", ScalarFunctionId::kTanh},
    ScalarFunctionEntry{"time_diff", ScalarFunctionId::kTimeDiff},
    ScalarFunctionEntry{"time_trunc", ScalarFunctionId::kTimeTrunc},
    ScalarFunctionEntry{"to_code_points", ScalarFunctionId::kToCodePoints},
    ScalarFunctionEntry{"to_json", ScalarFunctionId::kToJson},
    ScalarFunctionEntry{"to_json_string", ScalarFunctionId::kToJsonString},
    ScalarFunctionEntry{"translate", ScalarFunctionId::kTranslate},
    ScalarFunctionEntry{"trim", ScalarFunctionId::kTrim},
    ScalarFunctionEntry{"trunc", ScalarFunctionId::kTrunc},
    ScalarFunctionEntry{"truncate", ScalarFunctionId::kTruncate},
    ScalarFunctionEntry{"unicode", ScalarFunctionId::kUnicode},
    ScalarFunctionEntry{"unix_date", ScalarFunctionId::kUnixDate},
    ScalarFunctionEntry{"unix_micros", ScalarFunctionId::kUnixMicros},
    ScalarFunctionEntry{"unix_millis", ScalarFunctionId::kUnixMillis},
    ScalarFunctionEntry{"unix_seconds", ScalarFunctionId::kUnixSeconds},
    ScalarFunctionEntry{"upper", ScalarFunctionId::kUpper},
    ScalarFunctionEntry{"user", ScalarFunctionId::kUser},
    ScalarFunctionEntry{"utf8_left", ScalarFunctionId::kUtf8Left},
    ScalarFunctionEntry{"utf8_right", ScalarFunctionId::kUtf8Right},
};

inline constexpr size_t kScalarRegistryTableSize = 512;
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
    table[idx] = FrozenRegistrySlot{h, entry.name, entry.id};
  }
  return table;
}

inline constexpr std::array<FrozenRegistrySlot, kScalarRegistryTableSize>
    kFrozenScalarRegistry = BuildFrozenScalarRegistry();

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

}  // namespace tinylamb

#endif  // TINYLAMB_EXPRESSION_FUNCTION_REGISTRY_HPP
