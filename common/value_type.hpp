/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#ifndef TINYLAMB_COMMON_VALUE_TYPE_HPP
#define TINYLAMB_COMMON_VALUE_TYPE_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string_view>

namespace tinylamb {

enum class ValueType : uint8_t {
  kNull,
  kInt64,
  kVarChar,
  kDouble,
  kDate,
  kArray,
  kBytes,
  kStruct,
  kNumeric,
  kTimestamp,
  kDatetime,
  kTime,
  kInterval,
};

inline constexpr ValueType kMaxValueType = ValueType::kInterval;
inline constexpr size_t kValueTypeCount =
    static_cast<size_t>(kMaxValueType) + 1;
static_assert(static_cast<uint8_t>(ValueType::kTimestamp) == 9);
static_assert(static_cast<uint8_t>(ValueType::kDatetime) == 10);
static_assert(static_cast<uint8_t>(ValueType::kTime) == 11);
static_assert(static_cast<uint8_t>(ValueType::kInterval) == 12);
static_assert(kValueTypeCount == 13);

// Title-case diagnostic names (distinct from SQL names in Type::ToString).
inline std::string_view ValueTypeToString(ValueType type) {
  static constexpr std::array<std::string_view, kValueTypeCount> kNames = {
      "(null)", "Integer", "Varchar",   "Double",   "Date", "Array",   "Bytes",
      "Struct", "Numeric", "Timestamp", "Datetime", "Time", "Interval"};
  const auto i = static_cast<size_t>(type);
  return i < kNames.size() ? kNames[i] : "unknown value type";
}

// SQL type name for a runtime tag; returns "" for tags without a scalar name.
inline std::string_view ElementSqlTypeName(ValueType type) {
  static constexpr std::array<std::string_view, kValueTypeCount> kSql = {
      "",       "INT64",   "STRING",    "FLOAT64",  "DATE", "",        "BYTES",
      "STRUCT", "NUMERIC", "TIMESTAMP", "DATETIME", "TIME", "INTERVAL"};
  const auto i = static_cast<size_t>(type);
  return i < kSql.size() ? kSql[i] : std::string_view{};
}

// Packs ValueType (0..15) and collation (0..5) into one byte; bit 3 rides in
// 0x40 so ValueTypes 0..7 stay unchanged (0x80 reserved). Tag 4 is only the
// INT64 STRUCT-BOOL marker; the retired VARCHAR-as-INTERVAL tag fails closed.
inline uint8_t EncodeValueTag(ValueType type, uint8_t collation) noexcept {
  const auto raw = static_cast<uint8_t>(type);
  return static_cast<uint8_t>((raw & 0x07U) | ((collation & 0x07U) << 3U) |
                              ((raw & 0x08U) << 3U));
}

inline bool DecodeValueTag(uint8_t encoded, ValueType* out_type,
                           uint8_t* out_collation) noexcept {
  const auto raw =
      static_cast<uint8_t>((encoded & 0x07U) | ((encoded & 0x40U) >> 3U));
  const auto coll = static_cast<uint8_t>((encoded >> 3U) & 0x07U);
  if ((encoded & 0x80U) != 0U || raw > static_cast<uint8_t>(kMaxValueType) ||
      coll > 5 ||
      (raw == static_cast<uint8_t>(ValueType::kVarChar) && coll == 4)) {
    return false;
  }
  *out_type = static_cast<ValueType>(raw);
  *out_collation = coll;
  return true;
}

}  // namespace tinylamb

template <>
class std::hash<tinylamb::ValueType> {
 public:
  uint64_t operator()(const tinylamb::ValueType& c) const {
    return std::hash<uint8_t>()(static_cast<uint8_t>(c));
  }
};

#endif  // TINYLAMB_COMMON_VALUE_TYPE_HPP
