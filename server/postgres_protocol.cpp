/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "server/postgres_protocol.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cctype>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "common/string_util.hpp"
#include "type/date.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"
#include "type/vector.hpp"

namespace tinylamb::pgwire {
namespace {

void AppendCString(std::string* output, std::string_view value) {
  output->append(value);
  output->push_back('\0');
}

void AppendSanitizedCString(std::string* output, std::string_view value) {
  if (value.find('\0') == std::string_view::npos) {
    AppendCString(output, value);
    return;
  }
  const size_t pos = output->size();
  output->append(value);
  std::replace(output->begin() + static_cast<std::ptrdiff_t>(pos),
               output->end(), '\0', ' ');
  output->push_back('\0');
}

// A run of 4 or 5 consecutive quotes (e.g. `''''` or `""""`) is a
// doubled-quote single-quoted literal / identifier, not a triple-quoted
// opener; 3 or 6+ starts a triple-quoted literal (matching sql_template.cpp).
bool IsTripleQuoteStart(std::string_view sql, size_t pos, char quote) {
  size_t run = 0;
  while (pos + run < sql.size() && sql[pos + run] == quote) {
    ++run;
  }
  return run == 3 || run >= 6;
}

constexpr size_t kMaxPgMessagePayloadBytes =
    static_cast<size_t>(std::numeric_limits<uint32_t>::max()) - 4U;

std::string Message(char type, const std::string& payload) {
  if (payload.size() > kMaxPgMessagePayloadBytes) {
    CHECK_MSG(false, "PostgreSQL wire message payload exceeds uint32 length");
  }
  std::string result;
  result.reserve(payload.size() + 5);
  result.push_back(type);
  AppendUint32(&result, static_cast<uint32_t>(payload.size() + 4));
  result += payload;
  return result;
}

std::string SanitizeField(std::string_view value) {
  if (value.find('\0') == std::string_view::npos) {
    return std::string(value);  // common case: no copy-and-scan round trip
  }
  std::string result(value);
  std::ranges::replace(result, '\0', ' ');
  return result;
}

std::string ValueText(const Value& value, uint32_t pg_type_oid = 0) {
  switch (value.type) {
    case ValueType::kNull:
      return {};
    case ValueType::kInt64:
      if (pg_type_oid == kPgBoolTypeOid) {
        return value.value.int_value != 0 ? "t" : "f";
      }
      return value.AsString();
    case ValueType::kVarChar:
      return std::string(value.value.varchar_value);
    case ValueType::kBytes: {
      if (value.IsVector()) {
        auto formatted = FormatVectorText(value.value.varchar_value);
        if (formatted.HasValue()) {
          return formatted.MoveValue();
        }
      }
      static constexpr std::string_view kHex = "0123456789abcdef";
      const std::string_view sv = value.value.varchar_value;
      std::string out;
      out.reserve(2 + (sv.size() * 2));
      out += "\\x";
      for (unsigned char byte : sv) {
        out.push_back(kHex[byte >> 4]);
        out.push_back(kHex[byte & 0x0F]);
      }
      return out;
    }
    case ValueType::kDate:
      return value.AsString();
    case ValueType::kDouble:
      // PostgreSQL emits the shortest round-tripping representation (0.1,
      // not 0.10000000000000001); max_digits10 with the default float format
      // always printed 17 digits.  Non-finite values use PostgreSQL's wire
      // spelling (NaN / Infinity / -Infinity): strict clients (JDBC's
      // Double.parseDouble) reject the C++ ostream "nan"/"inf" forms.
      if (pg_type_oid == 700) {
        const auto f = static_cast<float>(value.value.double_value);
        if (std::isnan(f)) {
          return "NaN";
        }
        if (f == std::numeric_limits<float>::infinity()) {
          return "Infinity";
        }
        if (f == -std::numeric_limits<float>::infinity()) {
          return "-Infinity";
        }
        std::array<char, 32> buf{};
        const auto res = std::to_chars(buf.data(), buf.data() + buf.size(), f);
        if (res.ec == std::errc{}) {
          return {buf.data(), static_cast<size_t>(res.ptr - buf.data())};
        }
        return FormatDoubleShortest(static_cast<double>(f));
      }
      if (std::isnan(value.value.double_value)) {
        return "NaN";
      }
      if (value.value.double_value == std::numeric_limits<double>::infinity()) {
        return "Infinity";
      }
      if (value.value.double_value ==
          -std::numeric_limits<double>::infinity()) {
        return "-Infinity";
      }
      return FormatDoubleShortest(value.value.double_value);
    case ValueType::kNumeric:
      return value.value.numeric_value.ToPgText();
    case ValueType::kArray:
    case ValueType::kStruct:
      return value.AsString();
  }
  return {};
}

struct PgType {
  uint32_t oid;
  int16_t length;
};

PgType ToPgType(ValueType type) {
  switch (type) {
    case ValueType::kInt64:
      return {.oid = 20, .length = 8};  // int8
    case ValueType::kDouble:
      return {.oid = 701, .length = 8};  // float8
    case ValueType::kDate:
      return {.oid = 1082, .length = 4};  // date
    case ValueType::kBytes:
      return {.oid = 17, .length = -1};  // bytea
    case ValueType::kNumeric:
      return {.oid = kPgNumericTypeOid, .length = -1};  // numeric
    case ValueType::kNull:  // untyped NULL / unknown column type -> text
    case ValueType::kVarChar:
    case ValueType::kArray:
    case ValueType::kStruct:
      return {.oid = 25, .length = -1};  // text
  }
  return {.oid = 25, .length = -1};
}

std::string_view Trim(std::string_view value) {
  const size_t begin = value.find_first_not_of(" \t\r\n");
  if (begin == std::string_view::npos) {
    return {};
  }
  const size_t end = value.find_last_not_of(" \t\r\n");
  return value.substr(begin, end - begin + 1);
}

size_t Utf8CharacterCount(std::string_view text) {
  return static_cast<size_t>(std::ranges::count_if(
      text, [](unsigned char c) { return (c & 0xC0) != 0x80; }));
}

}  // namespace

StatusOr<uint16_t> ReadUint16(std::string_view bytes, size_t offset) {
  if (offset > bytes.size() || bytes.size() - offset < sizeof(uint16_t)) {
    return Status(Status::kCorrupt, "short PostgreSQL protocol field");
  }
  const auto* data = reinterpret_cast<const unsigned char*>(bytes.data());
  return static_cast<uint16_t>((static_cast<uint16_t>(data[offset]) << 8U) |
                               static_cast<uint16_t>(data[offset + 1]));
}

StatusOr<uint32_t> ReadUint32(std::string_view bytes, size_t offset) {
  if (offset > bytes.size() || bytes.size() - offset < sizeof(uint32_t)) {
    return Status(Status::kCorrupt, "short PostgreSQL protocol field");
  }
  const auto* data = reinterpret_cast<const unsigned char*>(bytes.data());
  return (static_cast<uint32_t>(data[offset]) << 24U) |
         (static_cast<uint32_t>(data[offset + 1]) << 16U) |
         (static_cast<uint32_t>(data[offset + 2]) << 8U) |
         static_cast<uint32_t>(data[offset + 3]);
}

void AppendUint16(std::string* output, uint16_t value) {
  output->push_back(static_cast<char>((value >> 8U) & 0xffU));
  output->push_back(static_cast<char>(value & 0xffU));
}

void AppendUint32(std::string* output, uint32_t value) {
  output->push_back(static_cast<char>((value >> 24U) & 0xffU));
  output->push_back(static_cast<char>((value >> 16U) & 0xffU));
  output->push_back(static_cast<char>((value >> 8U) & 0xffU));
  output->push_back(static_cast<char>(value & 0xffU));
}

namespace {

constexpr int64_t kPgDateEpochOffsetDays = 10957;  // 2000-01-01 - 1970-01-01.

inline StatusOr<int32_t> ToPgDateDays(int64_t unix_days) {
  // Subtract in int64_t without signed overflow/underflow and reject values
  // outside finite PostgreSQL 32-bit DATE bounds (INT32_MIN/MAX = +-infinity).
  constexpr int64_t kMinFiniteUnixDays =
      static_cast<int64_t>(std::numeric_limits<int32_t>::min()) + 1 +
      kPgDateEpochOffsetDays;
  constexpr int64_t kMaxFiniteUnixDays =
      static_cast<int64_t>(std::numeric_limits<int32_t>::max()) - 1 +
      kPgDateEpochOffsetDays;
  if (unix_days < kMinFiniteUnixDays || unix_days > kMaxFiniteUnixDays) {
    return StatusError(StatusCode::kIsInfinity,
                       "date exceeds PostgreSQL binary date range");
  }
  return static_cast<int32_t>(unix_days - kPgDateEpochOffsetDays);
}

inline bool NullBitmapRangeHasNull(const std::vector<uint64_t>& nulls,
                                   size_t row_begin, size_t row_end) noexcept {
  if (nulls.empty() || row_begin >= row_end) {
    return false;
  }
  const size_t first_word = row_begin / 64;
  if (first_word >= nulls.size()) {
    return false;
  }
  const size_t last_word = (row_end - 1) / 64;
  const size_t word_limit = std::min(last_word + 1, nulls.size());
  for (size_t w = first_word; w < word_limit; ++w) {
    uint64_t mask = ~uint64_t{0};
    if (w == first_word) {
      mask &= (~uint64_t{0} << (row_begin % 64));
    }
    if (w == last_word && (row_end % 64) != 0) {
      mask &= ((uint64_t{1} << (row_end % 64)) - uint64_t{1});
    }
    if ((nulls[w] & mask) != 0) {
      return true;
    }
  }
  return false;
}

inline void WriteBe16(char* dst, uint16_t value) noexcept {
  dst[0] = static_cast<char>((value >> 8U) & 0xffU);
  dst[1] = static_cast<char>(value & 0xffU);
}

inline void WriteBe32(char* dst, uint32_t value) noexcept {
  dst[0] = static_cast<char>((value >> 24U) & 0xffU);
  dst[1] = static_cast<char>((value >> 16U) & 0xffU);
  dst[2] = static_cast<char>((value >> 8U) & 0xffU);
  dst[3] = static_cast<char>(value & 0xffU);
}

inline void WriteBe64(char* dst, uint64_t value) noexcept {
  dst[0] = static_cast<char>((value >> 56U) & 0xffU);
  dst[1] = static_cast<char>((value >> 48U) & 0xffU);
  dst[2] = static_cast<char>((value >> 40U) & 0xffU);
  dst[3] = static_cast<char>((value >> 32U) & 0xffU);
  dst[4] = static_cast<char>((value >> 24U) & 0xffU);
  dst[5] = static_cast<char>((value >> 16U) & 0xffU);
  dst[6] = static_cast<char>((value >> 8U) & 0xffU);
  dst[7] = static_cast<char>(value & 0xffU);
}

inline void AppendUint64(std::string* output, uint64_t value) {
  std::array<char, 8> buf{};
  WriteBe64(buf.data(), value);
  output->append(buf.data(), buf.size());
}

// Follows PostgreSQL v3 Bind result-format rules: 0 codes => all text,
// 1 code => applied to every result column, N codes => per-column.
inline uint16_t ResolveColumnFormat(const std::vector<uint16_t>& result_formats,
                                    size_t col_idx) noexcept {
  if (result_formats.empty()) {
    return 0;
  }
  if (result_formats.size() == 1) {
    return result_formats[0];
  }
  return col_idx < result_formats.size() ? result_formats[col_idx] : 0;
}

StatusOr<std::string> ReadCString(std::string_view payload, size_t* cursor) {
  if (*cursor > payload.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "unterminated C-string in PostgreSQL message");
  }
  const size_t nul = payload.find('\0', *cursor);
  if (nul == std::string_view::npos) {
    return StatusError(StatusCode::kInvalidArgument,
                       "unterminated C-string in PostgreSQL message");
  }
  std::string out(payload.substr(*cursor, nul - *cursor));
  *cursor = nul + 1;
  return out;
}

namespace {

std::string FormatFloat64SqlLiteral(double d) {
  if (std::isnan(d)) {
    return "CAST('NaN' AS FLOAT64)";
  }
  if (d == std::numeric_limits<double>::infinity()) {
    return "CAST('Infinity' AS FLOAT64)";
  }
  if (d == -std::numeric_limits<double>::infinity()) {
    return "CAST('-Infinity' AS FLOAT64)";
  }
  std::string literal = FormatDoubleShortest(d);
  if (literal.find_first_of(".eE") == std::string::npos) {
    literal.append(".0");
  }
  return literal;
}

std::string_view TrimAsciiWhitespace(std::string_view sv) {
  while (!sv.empty() &&
         std::isspace(static_cast<unsigned char>(sv.front())) != 0) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() &&
         std::isspace(static_cast<unsigned char>(sv.back())) != 0) {
    sv.remove_suffix(1);
  }
  return sv;
}

std::string FormatBytesSqlLiteral(std::string_view raw_bytes) {
  static constexpr std::string_view kHex = "0123456789abcdef";
  std::string out;
  out.reserve(3 + (raw_bytes.size() * 4));
  out += "b'";
  for (unsigned char byte : raw_bytes) {
    out += "\\x";
    out.push_back(kHex[byte >> 4U]);
    out.push_back(kHex[byte & 0x0FU]);
  }
  out.push_back('\'');
  return out;
}

int HexNibble(char ch) {
  if (ch >= '0' && ch <= '9') {
    return ch - '0';
  }
  if (ch >= 'a' && ch <= 'f') {
    return 10 + (ch - 'a');
  }
  if (ch >= 'A' && ch <= 'F') {
    return 10 + (ch - 'A');
  }
  return -1;
}

StatusOr<std::string> DecodePgByteaText(std::string_view input) {
  if (input.size() >= 2 && input[0] == '\\' &&
      (input[1] == 'x' || input[1] == 'X')) {
    const std::string_view hex = input.substr(2);
    if ((hex.size() % 2U) != 0U) {
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid input syntax for type bytea: \"" +
                             std::string(input) + "\"");
    }
    std::string out;
    out.reserve(hex.size() / 2U);
    for (size_t i = 0; i < hex.size(); i += 2) {
      const int hi = HexNibble(hex[i]);
      const int lo = HexNibble(hex[i + 1]);
      if (hi < 0 || lo < 0) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid input syntax for type bytea: \"" +
                               std::string(input) + "\"");
      }
      out.push_back(static_cast<char>((hi << 4) | lo));
    }
    return out;
  }
  std::string out;
  out.reserve(input.size());
  for (size_t i = 0; i < input.size(); ++i) {
    if (input[i] != '\\') {
      out.push_back(input[i]);
      continue;
    }
    if (i + 1 < input.size() && input[i + 1] == '\\') {
      out.push_back('\\');
      ++i;
      continue;
    }
    if (i + 3 < input.size() && input[i + 1] >= '0' && input[i + 1] <= '3' &&
        input[i + 2] >= '0' && input[i + 2] <= '7' && input[i + 3] >= '0' &&
        input[i + 3] <= '7') {
      const int val = ((input[i + 1] - '0') << 6) |
                      ((input[i + 2] - '0') << 3) | (input[i + 3] - '0');
      out.push_back(static_cast<char>(val));
      i += 3;
      continue;
    }
    return StatusError(
        StatusCode::kInvalidArgument,
        "invalid input syntax for type bytea: \"" + std::string(input) + "\"");
  }
  return out;
}

}  // namespace

StatusOr<Value> DecodePgParamInternal(uint32_t param_oid, uint16_t format_code,
                                      const std::optional<std::string>& raw,
                                      std::string* sql_literal_out) {
  auto finish = [&](Value v, auto&& render_sql) -> Value {
    if (sql_literal_out != nullptr) {
      *sql_literal_out = render_sql();
    }
    return v;
  };
  if (!raw.has_value()) {
    return finish(Value(), [] { return std::string("NULL"); });
  }
  const std::string& bytes = *raw;
  if (format_code == 1) {
    // Binary parameter decoding for standard PostgreSQL OIDs.
    if (param_oid == 20 && bytes.size() == 8) {  // int8
      const auto* p = reinterpret_cast<const unsigned char*>(bytes.data());
      const uint64_t u = (static_cast<uint64_t>(p[0]) << 56U) |
                         (static_cast<uint64_t>(p[1]) << 48U) |
                         (static_cast<uint64_t>(p[2]) << 40U) |
                         (static_cast<uint64_t>(p[3]) << 32U) |
                         (static_cast<uint64_t>(p[4]) << 24U) |
                         (static_cast<uint64_t>(p[5]) << 16U) |
                         (static_cast<uint64_t>(p[6]) << 8U) |
                         static_cast<uint64_t>(p[7]);
      const int64_t val = std::bit_cast<int64_t>(u);
      return finish(Value(val), [val] { return std::to_string(val); });
    }
    if (param_oid == 23 && bytes.size() == 4) {  // int4
      ASSIGN_OR_RETURN(uint32_t, u, ReadUint32(bytes, 0));
      const int32_t val = std::bit_cast<int32_t>(u);
      return finish(Value(static_cast<int64_t>(val)),
                    [val] { return std::to_string(val); });
    }
    if (param_oid == 21 && bytes.size() == 2) {  // int2
      ASSIGN_OR_RETURN(uint16_t, u, ReadUint16(bytes, 0));
      const int16_t val = std::bit_cast<int16_t>(u);
      return finish(Value(static_cast<int64_t>(val)),
                    [val] { return std::to_string(val); });
    }
    if (param_oid == 700 && bytes.size() == 4) {  // float4
      ASSIGN_OR_RETURN(uint32_t, u, ReadUint32(bytes, 0));
      const double d = static_cast<double>(std::bit_cast<float>(u));
      return finish(Value(d), [d] { return FormatFloat64SqlLiteral(d); });
    }
    if (param_oid == 701 && bytes.size() == 8) {  // float8
      const auto* p = reinterpret_cast<const unsigned char*>(bytes.data());
      const uint64_t u = (static_cast<uint64_t>(p[0]) << 56U) |
                         (static_cast<uint64_t>(p[1]) << 48U) |
                         (static_cast<uint64_t>(p[2]) << 40U) |
                         (static_cast<uint64_t>(p[3]) << 32U) |
                         (static_cast<uint64_t>(p[4]) << 24U) |
                         (static_cast<uint64_t>(p[5]) << 16U) |
                         (static_cast<uint64_t>(p[6]) << 8U) |
                         static_cast<uint64_t>(p[7]);
      const double d = std::bit_cast<double>(u);
      return finish(Value(d), [d] { return FormatFloat64SqlLiteral(d); });
    }
    if (param_oid == 1082 && bytes.size() == 4) {  // date
      ASSIGN_OR_RETURN(uint32_t, u, ReadUint32(bytes, 0));
      const auto pg_days = std::bit_cast<int32_t>(u);
      if (pg_days == std::numeric_limits<int32_t>::max() ||
          pg_days == std::numeric_limits<int32_t>::min()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "infinite DATE binary parameter is not supported");
      }
      const int64_t unix_days =
          static_cast<int64_t>(pg_days) + kPgDateEpochOffsetDays;
      if (unix_days < kDateMinDays || unix_days > kDateMaxDays) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE binary parameter out of range");
      }
      Value date_val = Value::DateFromDays(unix_days);
      const std::string formatted = date_val.AsString();
      if (!TryParseDateDays(formatted).HasValue()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "DATE binary parameter out of range");
      }
      return finish(std::move(date_val),
                    [&] { return "DATE '" + formatted + "'"; });
    }
    if (param_oid == 16 && bytes.size() == 1) {  // bool
      const auto raw_byte = static_cast<unsigned char>(bytes[0]);
      if (raw_byte == 0U) {
        return finish(Value(int64_t{0}), [] { return std::string("FALSE"); });
      }
      if (raw_byte == 1U) {
        return finish(Value(int64_t{1}), [] { return std::string("TRUE"); });
      }
      return StatusError(StatusCode::kInvalidArgument,
                         "invalid binary boolean parameter value");
    }
    if (param_oid == 17) {  // bytea
      return finish(Value::Bytes(bytes),
                    [&] { return FormatBytesSqlLiteral(bytes); });
    }
    if (param_oid == kPgNumericTypeOid) {  // numeric
      ASSIGN_OR_RETURN(Numeric128, num, Numeric128::FromPgBinary(bytes));
      return finish(Value::Numeric(num),
                    [&] { return "NUMERIC '" + num.ToString() + "'"; });
    }
    if (param_oid == kPgVectorTypeOid) {  // vector
      std::string payload;
      RETURN_IF_FAIL(DecodeVectorPgBinary(bytes, std::nullopt, &payload));
      Value vec = Value::VectorFromPayload(payload);
      uint16_t dim = 0;
      RETURN_IF_FAIL(PeekVectorDimension(vec.value.varchar_value, &dim));
      if (sql_literal_out != nullptr) {
        ASSIGN_OR_RETURN(std::string, formatted,
                         FormatVectorText(vec.value.varchar_value));
        *sql_literal_out =
            "CAST('" + formatted + "' AS VECTOR(" + std::to_string(dim) + "))";
      }
      return vec;
    }
    if ((param_oid == 1114 || param_oid == 1184) &&
        bytes.size() == 8) {  // timestamp / timestamptz
      const auto* p = reinterpret_cast<const unsigned char*>(bytes.data());
      const uint64_t u = (static_cast<uint64_t>(p[0]) << 56U) |
                         (static_cast<uint64_t>(p[1]) << 48U) |
                         (static_cast<uint64_t>(p[2]) << 40U) |
                         (static_cast<uint64_t>(p[3]) << 32U) |
                         (static_cast<uint64_t>(p[4]) << 24U) |
                         (static_cast<uint64_t>(p[5]) << 16U) |
                         (static_cast<uint64_t>(p[6]) << 8U) |
                         static_cast<uint64_t>(p[7]);
      const auto pg_usec = std::bit_cast<int64_t>(u);
      if (pg_usec == std::numeric_limits<int64_t>::max() ||
          pg_usec == std::numeric_limits<int64_t>::min()) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "infinite TIMESTAMP binary parameter is not supported");
      }
      constexpr int64_t kUsecPerSec = 1000000LL;
      constexpr int64_t kSecPerDay = 86400LL;
      constexpr int64_t kUsecPerDay = kSecPerDay * kUsecPerSec;
      int64_t pg_days = pg_usec / kUsecPerDay;
      int64_t rem_usec = pg_usec % kUsecPerDay;
      if (rem_usec < 0) {
        rem_usec += kUsecPerDay;
        --pg_days;
      }
      const int64_t unix_days = pg_days + kPgDateEpochOffsetDays;
      if (unix_days < kDateMinDays || unix_days > kDateMaxDays) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIMESTAMP binary parameter out of range");
      }
      const std::string date_str = Value::DateFromDays(unix_days).AsString();
      if (!TryParseDateDays(date_str).HasValue()) {
        return StatusError(StatusCode::kInvalidArgument,
                           "TIMESTAMP binary parameter out of range");
      }
      const int64_t sec_of_day = rem_usec / kUsecPerSec;
      const int64_t usec = rem_usec % kUsecPerSec;
      const int hour = static_cast<int>(sec_of_day / 3600);
      const int minute = static_cast<int>((sec_of_day % 3600) / 60);
      const int second = static_cast<int>(sec_of_day % 60);
      std::array<char, 32> time_buf{};
      const int time_size =
          usec != 0 ? std::snprintf(time_buf.data(), time_buf.size(),
                                    " %02d:%02d:%02d.%06lld", hour, minute,
                                    second, static_cast<long long>(usec))
                    : std::snprintf(time_buf.data(), time_buf.size(),
                                    " %02d:%02d:%02d", hour, minute, second);
      if (time_size < 0 || std::cmp_greater_equal(time_size, time_buf.size())) {
        return StatusError(StatusCode::kInvalidArgument,
                           "Could not format TIMESTAMP binary parameter");
      }
      std::string ts_value = date_str;
      ts_value.append(time_buf.data(), static_cast<size_t>(time_size));
      if (param_oid == 1184) {
        ts_value += "+00";
      }
      if (sql_literal_out != nullptr) {
        *sql_literal_out = "'" + ts_value + "'";
      }
      return Value(std::move(ts_value));
    }
    if (param_oid == 3802) {  // jsonb: 1-byte version (0x01) + UTF-8 JSON text
      if (bytes.empty() || static_cast<unsigned char>(bytes[0]) != 1U) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "invalid binary jsonb parameter: unsupported version or empty");
      }
      const std::string_view json_text(bytes.data() + 1, bytes.size() - 1);
      if (json_text.find('\0') != std::string_view::npos) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid byte sequence for encoding \"UTF8\": 0x00");
      }
      if (!IsValidUtf8Text(json_text)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid byte sequence for encoding \"UTF8\"");
      }
      if (sql_literal_out != nullptr) {
        std::string out;
        out.reserve(json_text.size() + 2);
        out.push_back('\'');
        for (const char ch : json_text) {
          if (ch == '\'' || ch == '\\') {
            out.push_back('\\');
          }
          out.push_back(ch);
        }
        out.push_back('\'');
        *sql_literal_out = std::move(out);
      }
      return Value(std::string(json_text));
    }
    if (param_oid != 0 && param_oid != 25 && param_oid != 114 &&
        param_oid != 1042 && param_oid != 1043) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "unsupported binary parameter OID " + std::to_string(param_oid) +
              " or invalid byte length " + std::to_string(bytes.size()));
    }
  }
  // Numeric text OIDs render unquoted when syntactically valid and within the
  // declared integer width, and reject invalid numeric syntax instead of
  // falling through to SQL string literal quoting.
  if (format_code == 0 &&
      (param_oid == 20 || param_oid == 21 || param_oid == 23)) {
    std::string_view sv = TrimAsciiWhitespace(bytes);
    if (sv.size() >= 2 && sv[0] == '+' &&
        std::isdigit(static_cast<unsigned char>(sv[1])) != 0) {
      sv.remove_prefix(1);
    }
    int64_t parsed = 0;
    const auto res = std::from_chars(sv.data(), sv.data() + sv.size(), parsed);
    if (!sv.empty() && res.ec == std::errc{} &&
        res.ptr == sv.data() + sv.size()) {
      if (param_oid == 21 && (parsed < std::numeric_limits<int16_t>::min() ||
                              parsed > std::numeric_limits<int16_t>::max())) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "value \"" + bytes + "\" is out of range for type smallint");
      }
      if (param_oid == 23 && (parsed < std::numeric_limits<int32_t>::min() ||
                              parsed > std::numeric_limits<int32_t>::max())) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "value \"" + bytes + "\" is out of range for type integer");
      }
      return finish(Value(parsed), [&] { return std::string(sv); });
    }
    const char* type_name = param_oid == 21   ? "smallint"
                            : param_oid == 23 ? "integer"
                                              : "bigint";
    if (res.ec == std::errc::result_out_of_range &&
        res.ptr == sv.data() + sv.size()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "value \"" + bytes + "\" is out of range for type " + type_name);
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid input syntax for type " +
                           std::string(type_name) + ": \"" + bytes + "\"");
  }
  if (format_code == 0 && (param_oid == 700 || param_oid == 701)) {
    std::string_view trimmed = TrimAsciiWhitespace(bytes);
    std::string lower;
    lower.reserve(trimmed.size());
    for (const char ch : trimmed) {
      lower.push_back(
          static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
    }
    if (lower == "nan" || lower == "+nan" || lower == "-nan") {
      return finish(Value(std::numeric_limits<double>::quiet_NaN()),
                    [] { return std::string("CAST('NaN' AS FLOAT64)"); });
    }
    if (lower == "infinity" || lower == "+infinity" || lower == "inf" ||
        lower == "+inf") {
      return finish(Value(std::numeric_limits<double>::infinity()),
                    [] { return std::string("CAST('Infinity' AS FLOAT64)"); });
    }
    if (lower == "-infinity" || lower == "-inf") {
      return finish(Value(-std::numeric_limits<double>::infinity()),
                    [] { return std::string("CAST('-Infinity' AS FLOAT64)"); });
    }
    std::string_view sv = trimmed;
    if (sv.size() >= 2 && sv[0] == '+' &&
        (std::isdigit(static_cast<unsigned char>(sv[1])) != 0 ||
         sv[1] == '.')) {
      sv.remove_prefix(1);
    }
    const char* float_type_name =
        param_oid == 700 ? "real" : "double precision";
    double parsed = 0.0;
    const auto res = std::from_chars(sv.data(), sv.data() + sv.size(), parsed);
    if (!sv.empty() && res.ec == std::errc{} &&
        res.ptr == sv.data() + sv.size() && std::isfinite(parsed)) {
      if (param_oid == 700 &&
          std::abs(parsed) >
              static_cast<double>(std::numeric_limits<float>::max())) {
        return StatusError(
            StatusCode::kInvalidArgument,
            "value \"" + bytes + "\" is out of range for type real");
      }
      if (sql_literal_out != nullptr) {
        std::string literal(sv);
        if (literal.find_first_of(".eE") == std::string::npos) {
          literal.append(".0");
        }
        *sql_literal_out = std::move(literal);
      }
      return Value(parsed);
    }
    if (res.ec == std::errc::result_out_of_range &&
        res.ptr == sv.data() + sv.size()) {
      return StatusError(StatusCode::kInvalidArgument,
                         "value \"" + bytes + "\" is out of range for type " +
                             float_type_name);
    }
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid input syntax for type " +
                           std::string(float_type_name) + ": \"" + bytes +
                           "\"");
  }
  if (format_code == 0 && param_oid == 16) {  // bool
    const std::string_view trimmed = TrimAsciiWhitespace(bytes);
    std::string lower;
    lower.reserve(trimmed.size());
    for (const char ch : trimmed) {
      lower.push_back(
          static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
    }
    // PostgreSQL §8.6: accept trimmed, case-insensitive unique prefixes of
    // true/yes/on/1 and false/no/off/0 ("o" alone is ambiguous).
    const auto is_prefix_of = [&](std::string_view word) {
      return !lower.empty() && word.starts_with(lower);
    };
    if (is_prefix_of("true") || is_prefix_of("yes") || lower == "on" ||
        lower == "1") {
      return finish(Value(int64_t{1}), [] { return std::string("TRUE"); });
    }
    if (is_prefix_of("false") || is_prefix_of("no") || lower == "of" ||
        lower == "off" || lower == "0") {
      return finish(Value(int64_t{0}), [] { return std::string("FALSE"); });
    }
    return StatusError(
        StatusCode::kInvalidArgument,
        "invalid input syntax for type boolean: \"" + bytes + "\"");
  }
  if (format_code == 0 && param_oid == 1082) {  // date
    const StatusOr<int64_t> days = TryParseDateDays(TrimAsciiWhitespace(bytes));
    if (!days.HasValue()) {
      return StatusError(
          StatusCode::kInvalidArgument,
          "invalid input syntax for type date: \"" + bytes + "\"");
    }
    Value date_val = Value::DateFromDays(days.Value());
    const std::string formatted = date_val.AsString();
    return finish(std::move(date_val),
                  [&] { return "DATE '" + formatted + "'"; });
  }
  if (format_code == 0 && param_oid == 17) {  // bytea
    ASSIGN_OR_RETURN(std::string, decoded, DecodePgByteaText(bytes));
    if (sql_literal_out != nullptr) {
      *sql_literal_out = FormatBytesSqlLiteral(decoded);
    }
    return Value::Bytes(std::move(decoded));
  }
  if (format_code == 0 && param_oid == kPgNumericTypeOid) {  // numeric
    ASSIGN_OR_RETURN(Numeric128, num,
                     Numeric128::Parse(TrimAsciiWhitespace(bytes)));
    return finish(Value::Numeric(num),
                  [&] { return "NUMERIC '" + num.ToString() + "'"; });
  }
  if (format_code == 0 && param_oid == kPgVectorTypeOid) {  // vector
    std::string payload;
    RETURN_IF_FAIL(ParseVectorText(bytes, std::nullopt, &payload));
    Value vec = Value::VectorFromPayload(payload);
    uint16_t dim = 0;
    RETURN_IF_FAIL(PeekVectorDimension(vec.value.varchar_value, &dim));
    if (sql_literal_out != nullptr) {
      ASSIGN_OR_RETURN(std::string, formatted,
                       FormatVectorText(vec.value.varchar_value));
      *sql_literal_out =
          "CAST('" + formatted + "' AS VECTOR(" + std::to_string(dim) + "))";
    }
    return vec;
  }
  // Default: single-quoted SQL string literal (escaping quotes and backslashes
  // because GoogleSQL interprets backslash escapes). PostgreSQL text cannot
  // contain NUL bytes, and raw NUL would truncate downstream SQL text.
  if (bytes.find('\0') != std::string::npos) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid byte sequence for encoding \"UTF8\": 0x00");
  }
  if (!IsValidUtf8Text(bytes)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid byte sequence for encoding \"UTF8\"");
  }
  if (sql_literal_out != nullptr) {
    std::string out;
    out.reserve(bytes.size() + 2);
    out.push_back('\'');
    for (const char ch : bytes) {
      if (ch == '\'' || ch == '\\') {
        out.push_back('\\');
      }
      out.push_back(ch);
    }
    out.push_back('\'');
    *sql_literal_out = std::move(out);
  }
  return Value(std::string(bytes));
}

Status TryAppendBinaryValue(std::string* wire_out, const Value& value,
                            uint32_t pg_type_oid = 0) {
  if (value.IsNull()) {
    AppendUint32(wire_out, std::numeric_limits<uint32_t>::max());
    return Status::kSuccess;
  }
  switch (value.type) {
    case ValueType::kInt64:
      if (pg_type_oid == kPgBoolTypeOid) {
        AppendUint32(wire_out, 1);
        wire_out->push_back(value.value.int_value != 0 ? '\x01' : '\x00');
        return Status::kSuccess;
      }
      if (pg_type_oid == kPgNumericTypeOid) {
        const Numeric128 num =
            value.IsUnsigned()
                ? Numeric128::FromUint64(
                      static_cast<uint64_t>(value.value.int_value), 0)
                : Numeric128::FromInt64(value.value.int_value, 0);
        const std::string encoded = num.ToPgBinary();
        AppendUint32(wire_out, static_cast<uint32_t>(encoded.size()));
        wire_out->append(encoded);
        return Status::kSuccess;
      }
      if (pg_type_oid == 21) {  // int2
        if (value.IsUnsigned()) {
          if (static_cast<uint64_t>(value.value.int_value) >
              static_cast<uint64_t>(std::numeric_limits<int16_t>::max())) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer exceeds PostgreSQL binary int2 range");
          }
        } else if (value.value.int_value <
                       std::numeric_limits<int16_t>::min() ||
                   value.value.int_value >
                       std::numeric_limits<int16_t>::max()) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer exceeds PostgreSQL binary int2 range");
        }
        AppendUint32(wire_out, 2);
        AppendUint16(wire_out, std::bit_cast<uint16_t>(static_cast<int16_t>(
                                   value.value.int_value)));
        return Status::kSuccess;
      }
      if (pg_type_oid == 23) {  // int4
        if (value.IsUnsigned()) {
          if (static_cast<uint64_t>(value.value.int_value) >
              static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) {
            return StatusError(StatusCode::kIsInfinity,
                               "integer exceeds PostgreSQL binary int4 range");
          }
        } else if (value.value.int_value <
                       std::numeric_limits<int32_t>::min() ||
                   value.value.int_value >
                       std::numeric_limits<int32_t>::max()) {
          return StatusError(StatusCode::kIsInfinity,
                             "integer exceeds PostgreSQL binary int4 range");
        }
        AppendUint32(wire_out, 4);
        AppendUint32(wire_out, std::bit_cast<uint32_t>(static_cast<int32_t>(
                                   value.value.int_value)));
        return Status::kSuccess;
      }
      if (value.IsUnsigned() && value.value.int_value < 0) {
        return StatusError(
            StatusCode::kIsInfinity,
            "unsigned 64-bit integer exceeds PostgreSQL binary int8 range");
      }
      AppendUint32(wire_out, 8);
      AppendUint64(wire_out, std::bit_cast<uint64_t>(value.value.int_value));
      return Status::kSuccess;
    case ValueType::kDouble:
      if (pg_type_oid == kPgNumericTypeOid) {
        const double d = value.value.double_value;
        if (std::isnan(d)) {
          // PostgreSQL NUMERIC NaN: ndigits=0, weight=0, sign=0xC000, dscale=0.
          AppendUint32(wire_out, 8);
          AppendUint16(wire_out, 0);
          AppendUint16(wire_out, 0);
          AppendUint16(wire_out, 0xC000);
          AppendUint16(wire_out, 0);
          return Status::kSuccess;
        }
        if (std::isinf(d)) {
          // PostgreSQL NUMERIC +/-Infinity: sign=0xD000 (+Inf) / 0xF000 (-Inf).
          AppendUint32(wire_out, 8);
          AppendUint16(wire_out, 0);
          AppendUint16(wire_out, 0);
          AppendUint16(wire_out, d > 0 ? 0xD000 : 0xF000);
          AppendUint16(wire_out, 0);
          return Status::kSuccess;
        }
        ASSIGN_OR_RETURN(Numeric128, num, Numeric128::FromDouble(d));
        const std::string encoded = num.ToPgBinary();
        AppendUint32(wire_out, static_cast<uint32_t>(encoded.size()));
        wire_out->append(encoded);
        return Status::kSuccess;
      }
      if (pg_type_oid == 700) {
        const auto f = static_cast<float>(value.value.double_value);
        AppendUint32(wire_out, 4);
        AppendUint32(wire_out, std::bit_cast<uint32_t>(f));
        return Status::kSuccess;
      }
      AppendUint32(wire_out, 8);
      AppendUint64(wire_out, std::bit_cast<uint64_t>(value.value.double_value));
      return Status::kSuccess;
    case ValueType::kNumeric: {
      const std::string encoded = value.value.numeric_value.ToPgBinary();
      AppendUint32(wire_out, static_cast<uint32_t>(encoded.size()));
      wire_out->append(encoded);
      return Status::kSuccess;
    }
    case ValueType::kDate: {
      ASSIGN_OR_RETURN(int32_t, pg_days, ToPgDateDays(value.DateDays()));
      AppendUint32(wire_out, 4);
      AppendUint32(wire_out, std::bit_cast<uint32_t>(pg_days));
      return Status::kSuccess;
    }
    case ValueType::kVarChar: {
      const std::string_view sv = value.value.varchar_value;
      if (sv.size() > std::numeric_limits<uint32_t>::max()) {
        return StatusError(
            StatusCode::kTooBigData,
            "PostgreSQL binary DataRow cell exceeds uint32 length");
      }
      AppendUint32(wire_out, static_cast<uint32_t>(sv.size()));
      wire_out->append(sv);
      return Status::kSuccess;
    }
    case ValueType::kBytes: {
      if (value.IsVector()) {
        std::string encoded;
        RETURN_IF_FAIL(
            EncodeVectorPgBinary(value.value.varchar_value, &encoded));
        if (encoded.size() > std::numeric_limits<uint32_t>::max()) {
          return StatusError(
              StatusCode::kTooBigData,
              "PostgreSQL binary DataRow cell exceeds uint32 length");
        }
        AppendUint32(wire_out, static_cast<uint32_t>(encoded.size()));
        wire_out->append(encoded);
        return Status::kSuccess;
      }
      const std::string_view sv = value.value.varchar_value;
      if (sv.size() > std::numeric_limits<uint32_t>::max()) {
        return StatusError(
            StatusCode::kTooBigData,
            "PostgreSQL binary DataRow cell exceeds uint32 length");
      }
      AppendUint32(wire_out, static_cast<uint32_t>(sv.size()));
      wire_out->append(sv);
      return Status::kSuccess;
    }
    case ValueType::kNull:
    case ValueType::kArray:
    case ValueType::kStruct: {
      const std::string text = value.AsString();
      if (text.size() > std::numeric_limits<uint32_t>::max()) {
        return StatusError(
            StatusCode::kTooBigData,
            "PostgreSQL binary DataRow cell exceeds uint32 length");
      }
      AppendUint32(wire_out, static_cast<uint32_t>(text.size()));
      wire_out->append(text);
      return Status::kSuccess;
    }
  }
  return Status::kSuccess;
}

}  // namespace

StatusOr<Value> DecodePgParamValue(uint32_t param_oid, uint16_t format_code,
                                   const std::optional<std::string>& raw) {
  return DecodePgParamInternal(param_oid, format_code, raw, nullptr);
}

StatusOr<std::vector<Value>> DecodeSqlParameters(
    const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params) {
  std::vector<Value> decoded;
  decoded.reserve(params.size());
  for (size_t i = 0; i < params.size(); ++i) {
    const uint32_t oid = i < param_types.size() ? param_types[i] : 0U;
    const uint16_t fmt = ResolveColumnFormat(param_formats, i);
    ASSIGN_OR_RETURN(Value, val, DecodePgParamValue(oid, fmt, params[i]));
    decoded.push_back(std::move(val));
  }
  return decoded;
}

StatusOr<ParseMessage> ParseParseMessage(std::string_view payload) {
  size_t cursor = 0;
  ASSIGN_OR_RETURN(std::string, stmt_name, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(std::string, query, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(uint16_t, param_count, ReadUint16(payload, cursor));
  cursor += 2;
  if (cursor > payload.size() ||
      payload.size() - cursor != static_cast<size_t>(param_count) * 4) {
    return StatusError(StatusCode::kInvalidArgument,
                       "malformed PostgreSQL Parse message length");
  }
  ParseMessage msg;
  msg.statement_name = std::move(stmt_name);
  msg.query = std::move(query);
  msg.param_types.reserve(param_count);
  for (uint16_t i = 0; i < param_count; ++i) {
    ASSIGN_OR_RETURN(uint32_t, oid, ReadUint32(payload, cursor));
    cursor += 4;
    msg.param_types.push_back(oid);
  }
  return msg;
}

StatusOr<BindMessage> ParseBindMessage(std::string_view payload) {
  size_t cursor = 0;
  ASSIGN_OR_RETURN(std::string, portal_name, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(std::string, stmt_name, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(uint16_t, param_fmt_count, ReadUint16(payload, cursor));
  cursor += 2;
  if (payload.size() - cursor < static_cast<size_t>(param_fmt_count) * 2) {
    return StatusError(StatusCode::kInvalidArgument,
                       "truncated parameter formats in PostgreSQL Bind");
  }
  BindMessage msg;
  msg.portal_name = std::move(portal_name);
  msg.statement_name = std::move(stmt_name);
  msg.param_formats.reserve(param_fmt_count);
  for (uint16_t i = 0; i < param_fmt_count; ++i) {
    ASSIGN_OR_RETURN(uint16_t, fmt, ReadUint16(payload, cursor));
    cursor += 2;
    if (fmt != 0 && fmt != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported parameter format code in Bind");
    }
    msg.param_formats.push_back(fmt);
  }
  ASSIGN_OR_RETURN(uint16_t, param_count, ReadUint16(payload, cursor));
  cursor += 2;
  if (param_fmt_count > 1 && param_fmt_count != param_count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "Bind parameter format count mismatch");
  }
  msg.params.reserve(param_count);
  for (uint16_t i = 0; i < param_count; ++i) {
    ASSIGN_OR_RETURN(uint32_t, raw_len, ReadUint32(payload, cursor));
    cursor += 4;
    const auto len = std::bit_cast<int32_t>(raw_len);
    if (len == -1) {
      msg.params.emplace_back(std::nullopt);
      continue;
    }
    if (len < 0 || payload.size() - cursor < static_cast<size_t>(len)) {
      return StatusError(StatusCode::kInvalidArgument,
                         "truncated parameter value in PostgreSQL Bind");
    }
    msg.params.emplace_back(
        std::string(payload.substr(cursor, static_cast<size_t>(len))));
    cursor += static_cast<size_t>(len);
  }
  ASSIGN_OR_RETURN(uint16_t, result_fmt_count, ReadUint16(payload, cursor));
  cursor += 2;
  if (payload.size() - cursor != static_cast<size_t>(result_fmt_count) * 2) {
    return StatusError(StatusCode::kInvalidArgument,
                       "malformed result format codes in PostgreSQL Bind");
  }
  msg.result_formats.reserve(result_fmt_count);
  for (uint16_t i = 0; i < result_fmt_count; ++i) {
    ASSIGN_OR_RETURN(uint16_t, fmt, ReadUint16(payload, cursor));
    cursor += 2;
    if (fmt != 0 && fmt != 1) {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported result format code in Bind");
    }
    msg.result_formats.push_back(fmt);
  }
  return msg;
}

StatusOr<DescribeMessage> ParseDescribeMessage(std::string_view payload) {
  if (payload.size() < 2) {
    return StatusError(StatusCode::kInvalidArgument,
                       "truncated PostgreSQL Describe message");
  }
  const char target = payload[0];
  if (target != 'S' && target != 'P') {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid PostgreSQL Describe target");
  }
  size_t cursor = 1;
  ASSIGN_OR_RETURN(std::string, name, ReadCString(payload, &cursor));
  if (cursor != payload.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "trailing bytes in PostgreSQL Describe message");
  }
  return DescribeMessage{.target = target, .name = std::move(name)};
}

StatusOr<ExecuteMessage> ParseExecuteMessage(std::string_view payload) {
  size_t cursor = 0;
  ASSIGN_OR_RETURN(std::string, portal_name, ReadCString(payload, &cursor));
  if (payload.size() - cursor != 4) {
    return StatusError(StatusCode::kInvalidArgument,
                       "malformed PostgreSQL Execute message");
  }
  ASSIGN_OR_RETURN(uint32_t, raw_max_rows, ReadUint32(payload, cursor));
  const auto signed_max_rows = std::bit_cast<int32_t>(raw_max_rows);
  if (signed_max_rows < 0) {
    return StatusError(StatusCode::kInvalidArgument,
                       "negative max_rows in PostgreSQL Execute message");
  }
  return ExecuteMessage{.portal_name = std::move(portal_name),
                        .max_rows = static_cast<uint32_t>(signed_max_rows)};
}

StatusOr<CloseMessage> ParseCloseMessage(std::string_view payload) {
  if (payload.size() < 2) {
    return StatusError(StatusCode::kInvalidArgument,
                       "truncated PostgreSQL Close message");
  }
  const char target = payload[0];
  if (target != 'S' && target != 'P') {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid PostgreSQL Close target");
  }
  size_t cursor = 1;
  ASSIGN_OR_RETURN(std::string, name, ReadCString(payload, &cursor));
  if (cursor != payload.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "trailing bytes in PostgreSQL Close message");
  }
  return CloseMessage{.target = target, .name = std::move(name)};
}

namespace {

Status ProcessBoundSqlParameters(
    std::string_view sql, const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params,
    size_t max_output_bytes, std::string* out_sql,
    std::vector<Value>* out_values) {
  auto exceeded_limit = []() {
    return StatusError(StatusCode::kInvalidArgument,
                       "bound SQL statement exceeds maximum size");
  };
  if (max_output_bytes > 0 && sql.size() > max_output_bytes) {
    return exceeded_limit();
  }
  if (out_values != nullptr) {
    out_values->clear();
    out_values->reserve(params.size());
  }
  if (params.empty()) {
    if (out_sql != nullptr) {
      *out_sql = std::string(sql);
    }
    return Status::kSuccess;
  }
  std::vector<std::string> rendered;
  rendered.reserve(params.size());
  for (size_t i = 0; i < params.size(); ++i) {
    const uint32_t oid = i < param_types.size() ? param_types[i] : 0U;
    const uint16_t fmt = ResolveColumnFormat(param_formats, i);
    std::string lit;
    ASSIGN_OR_RETURN(Value, decoded_val,
                     DecodePgParamInternal(oid, fmt, params[i], &lit));
    if (out_values != nullptr) {
      out_values->push_back(std::move(decoded_val));
    }
    rendered.push_back(std::move(lit));
  }
  size_t total_bytes = 0;
  char last_char = '\0';
  if (out_sql != nullptr) {
    out_sql->clear();
    const size_t reserve_hint =
        sql.size() + std::min<size_t>(params.size() * 8, 65536);
    out_sql->reserve(max_output_bytes > 0
                         ? std::min(reserve_hint, max_output_bytes)
                         : reserve_hint);
  }
  auto append_char = [&](char c) -> bool {
    if (max_output_bytes > 0 && total_bytes >= max_output_bytes) {
      return false;
    }
    ++total_bytes;
    last_char = c;
    if (out_sql != nullptr) {
      out_sql->push_back(c);
    }
    return true;
  };
  auto append_str = [&](std::string_view s) -> bool {
    if (s.empty()) {
      return true;
    }
    if (max_output_bytes > 0 && (s.size() > max_output_bytes ||
                                 total_bytes > max_output_bytes - s.size())) {
      return false;
    }
    total_bytes += s.size();
    last_char = s.back();
    if (out_sql != nullptr) {
      out_sql->append(s);
    }
    return true;
  };
  bool single_quote = false;
  bool double_quote = false;
  bool backtick_quote = false;
  char triple_quote = '\0';
  bool line_comment = false;
  int block_comment_depth = 0;
  bool dollar_quote = false;
  std::string dollar_tag;
  for (size_t i = 0; i < sql.size(); ++i) {
    const char ch = sql[i];
    if (line_comment) {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      if (ch == '\n' || ch == '\r') {
        line_comment = false;
      }
      continue;
    }
    if (block_comment_depth > 0) {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      if (ch == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
        if (!append_char('*')) {
          return exceeded_limit();
        }
        ++i;
        ++block_comment_depth;
      } else if (ch == '*' && i + 1 < sql.size() && sql[i + 1] == '/') {
        if (!append_char('/')) {
          return exceeded_limit();
        }
        ++i;
        --block_comment_depth;
      }
      continue;
    }
    if (dollar_quote) {
      if (sql.substr(i, dollar_tag.size()) == dollar_tag) {
        if (!append_str(dollar_tag)) {
          return exceeded_limit();
        }
        i += dollar_tag.size() - 1;
        dollar_quote = false;
        dollar_tag.clear();
        continue;
      }
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      continue;
    }
    if (triple_quote != '\0') {
      if (ch == '\\' && i + 1 < sql.size()) {
        if (!append_char(ch) || !append_char(sql[++i])) {
          return exceeded_limit();
        }
        continue;
      }
      if (ch == triple_quote && i + 2 < sql.size() &&
          sql[i + 1] == triple_quote && sql[i + 2] == triple_quote) {
        if (!append_str(sql.substr(i, 3))) {
          return exceeded_limit();
        }
        i += 2;
        triple_quote = '\0';
        continue;
      }
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      continue;
    }
    if (single_quote) {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      if (ch == '\\' && i + 1 < sql.size()) {
        if (!append_char(sql[++i])) {
          return exceeded_limit();
        }
      } else if (ch == '\'') {
        if (i + 1 < sql.size() && sql[i + 1] == '\'') {
          if (!append_char(sql[++i])) {
            return exceeded_limit();
          }
        } else {
          single_quote = false;
        }
      }
      continue;
    }
    if (double_quote) {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      if (ch == '\\' && i + 1 < sql.size()) {
        if (!append_char(sql[++i])) {
          return exceeded_limit();
        }
      } else if (ch == '"') {
        if (i + 1 < sql.size() && sql[i + 1] == '"') {
          if (!append_char(sql[++i])) {
            return exceeded_limit();
          }
        } else {
          double_quote = false;
        }
      }
      continue;
    }
    if (backtick_quote) {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      if (ch == '\\' && i + 1 < sql.size()) {
        if (!append_char(sql[++i])) {
          return exceeded_limit();
        }
      } else if (ch == '`') {
        backtick_quote = false;
      }
      continue;
    }
    if (ch == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
      if (!append_str("--")) {
        return exceeded_limit();
      }
      ++i;
      line_comment = true;
      continue;
    }
    if (ch == '#') {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      line_comment = true;
      continue;
    }
    if (ch == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      if (!append_str("/*")) {
        return exceeded_limit();
      }
      ++i;
      block_comment_depth = 1;
      continue;
    }
    if (ch == '\'') {
      if (IsTripleQuoteStart(sql, i, '\'')) {
        triple_quote = '\'';
        if (!append_str("'''")) {
          return exceeded_limit();
        }
        i += 2;
        continue;
      }
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      single_quote = true;
      continue;
    }
    if (ch == '"') {
      if (IsTripleQuoteStart(sql, i, '"')) {
        triple_quote = '"';
        if (!append_str(R"(""")")) {
          return exceeded_limit();
        }
        i += 2;
        continue;
      }
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      double_quote = true;
      continue;
    }
    if (ch == '`') {
      if (!append_char(ch)) {
        return exceeded_limit();
      }
      backtick_quote = true;
      continue;
    }
    if (ch == '$') {
      // Check for dollar-quoted string: $$ or $tag$ (where tag starts with
      // [A-Za-z_] and continues with [A-Za-z0-9_]*).
      if (i + 1 < sql.size() && sql[i + 1] == '$') {
        dollar_tag = "$$";
        dollar_quote = true;
        if (!append_str("$$")) {
          return exceeded_limit();
        }
        ++i;
        continue;
      }
      if (i + 1 < sql.size() &&
          (std::isalpha(static_cast<unsigned char>(sql[i + 1])) != 0 ||
           sql[i + 1] == '_')) {
        size_t j = i + 2;
        while (j < sql.size() &&
               (std::isalnum(static_cast<unsigned char>(sql[j])) != 0 ||
                sql[j] == '_')) {
          ++j;
        }
        if (j < sql.size() && sql[j] == '$') {
          dollar_tag.assign(sql.substr(i, j - i + 1));
          dollar_quote = true;
          if (!append_str(dollar_tag)) {
            return exceeded_limit();
          }
          i = j;
          continue;
        }
      }
      if (i + 1 < sql.size() &&
          std::isdigit(static_cast<unsigned char>(sql[i + 1])) != 0) {
        size_t j = i + 1;
        size_t idx = 0;
        bool overflow = false;
        while (j < sql.size() &&
               std::isdigit(static_cast<unsigned char>(sql[j])) != 0) {
          const auto digit = static_cast<size_t>(sql[j] - '0');
          if (idx > (std::numeric_limits<size_t>::max() - digit) / 10) {
            overflow = true;
          } else {
            idx = (idx * 10) + digit;
          }
          ++j;
        }
        if (overflow || idx == 0 || idx > rendered.size()) {
          return StatusError(StatusCode::kInvalidArgument,
                             "bind parameter index out of range");
        }
        const std::string& param_sql = rendered[idx - 1];
        if (total_bytes > 0 && last_char == '-' && !param_sql.empty() &&
            param_sql.front() == '-') {
          // Break `-` + `-5` so parameter substitution never forms a `--`
          // SQL line comment delimiter.
          if (!append_char('(') || !append_str(param_sql) ||
              !append_char(')')) {
            return exceeded_limit();
          }
        } else {
          if (!append_str(param_sql)) {
            return exceeded_limit();
          }
        }
        i = j - 1;
        continue;
      }
    }
    if (!append_char(ch)) {
      return exceeded_limit();
    }
  }
  return Status::kSuccess;
}

}  // namespace

StatusOr<std::string> BindSqlParameters(
    std::string_view sql, const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params,
    size_t max_output_bytes) {
  std::string out;
  RETURN_IF_FAIL(ProcessBoundSqlParameters(sql, param_types, param_formats,
                                           params, max_output_bytes, &out,
                                           nullptr));
  return out;
}

StatusOr<std::vector<Value>> DecodeAndValidateBoundSqlParameters(
    std::string_view sql, const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params,
    size_t max_output_bytes) {
  std::vector<Value> values;
  RETURN_IF_FAIL(ProcessBoundSqlParameters(sql, param_types, param_formats,
                                           params, max_output_bytes, nullptr,
                                           &values));
  return values;
}

bool IsSupportedPgTypeOid(uint32_t oid) {
  switch (oid) {
    case 0:                  // unspecified
    case kPgBoolTypeOid:     // 16: bool
    case 17:                 // bytea
    case 20:                 // int8
    case 21:                 // int2
    case 23:                 // int4
    case 25:                 // text
    case 114:                // json
    case 700:                // float4
    case 701:                // float8
    case 1042:               // bpchar
    case 1043:               // varchar
    case 1082:               // date
    case 1114:               // timestamp
    case 1184:               // timestamptz
    case kPgNumericTypeOid:  // 1700: numeric
    case 3802:               // jsonb
    case kPgVectorTypeOid:   // 16385: vector
      return true;
    default:
      return false;
  }
}

uint32_t ValueTypeToPgTypeOid(ValueType type) { return ToPgType(type).oid; }

namespace {

enum class SqlTokKind : uint8_t {
  kIdent,
  kParam,
  kIntLit,
  kFloatLit,
  kStringLit,
  kBytesLit,
  kOp,
  kLParen,
  kRParen,
  kComma,
  kDot,
  kOther,
};

struct SqlTok {
  SqlTokKind kind{SqlTokKind::kOther};
  std::string text{};
  std::string upper{};
  size_t param_index{0};
  bool quoted{false};
};

std::string AsciiToUpper(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char ch : sv) {
    out.push_back(
        static_cast<char>(std::toupper(static_cast<unsigned char>(ch))));
  }
  return out;
}

std::string AsciiToLower(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char ch : sv) {
    out.push_back(
        static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

bool IsIdentStartChar(char ch) {
  return (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch == '_';
}

bool IsIdentContChar(char ch) {
  return IsIdentStartChar(ch) || (ch >= '0' && ch <= '9');
}

std::vector<SqlTok> TokenizeSqlForParamInference(std::string_view sql) {
  std::vector<SqlTok> tokens;
  const size_t n = sql.size();
  size_t i = 0;
  while (i < n) {
    const char ch = sql[i];
    if (std::isspace(static_cast<unsigned char>(ch)) != 0) {
      ++i;
      continue;
    }
    // Line comments: -- or #
    if ((ch == '-' && i + 1 < n && sql[i + 1] == '-') || ch == '#') {
      i += (ch == '#') ? 1 : 2;
      while (i < n && sql[i] != '\n' && sql[i] != '\r') {
        ++i;
      }
      continue;
    }
    // Nested block comments: /* ... */
    if (ch == '/' && i + 1 < n && sql[i + 1] == '*') {
      int depth = 1;
      i += 2;
      while (i < n && depth > 0) {
        if (sql[i] == '/' && i + 1 < n && sql[i + 1] == '*') {
          ++depth;
          i += 2;
        } else if (sql[i] == '*' && i + 1 < n && sql[i + 1] == '/') {
          --depth;
          i += 2;
        } else {
          ++i;
        }
      }
      continue;
    }
    // Single-quoted string (including '''...''')
    if (ch == '\'') {
      if (IsTripleQuoteStart(sql, i, '\'')) {
        i += 3;
        while (i < n) {
          if (sql[i] == '\\' && i + 1 < n) {
            i += 2;
          } else if (sql[i] == '\'' && i + 2 < n && sql[i + 1] == '\'' &&
                     sql[i + 2] == '\'') {
            i += 3;
            break;
          } else {
            ++i;
          }
        }
      } else {
        ++i;
        while (i < n) {
          if (sql[i] == '\\' && i + 1 < n) {
            i += 2;
          } else if (sql[i] == '\'') {
            if (i + 1 < n && sql[i + 1] == '\'') {
              i += 2;
            } else {
              ++i;
              break;
            }
          } else {
            ++i;
          }
        }
      }
      tokens.push_back(SqlTok{.kind = SqlTokKind::kStringLit});
      continue;
    }
    // Quoted identifiers: "..." or `...`
    if (ch == '"' || ch == '`') {
      const char q = ch;
      ++i;
      std::string ident;
      while (i < n) {
        if (sql[i] == '\\' && i + 1 < n) {
          ident.push_back(sql[i + 1]);
          i += 2;
        } else if (sql[i] == q) {
          if (q == '"' && i + 1 < n && sql[i + 1] == '"') {
            ident.push_back('"');
            i += 2;
          } else {
            ++i;
            break;
          }
        } else {
          ident.push_back(sql[i]);
          ++i;
        }
      }
      SqlTok tok;
      tok.kind = SqlTokKind::kIdent;
      tok.upper = AsciiToUpper(ident);
      tok.text = std::move(ident);
      tok.quoted = true;
      tokens.push_back(std::move(tok));
      continue;
    }
    // Dollar-quoted string or $N bind parameter
    if (ch == '$') {
      if (i + 1 < n &&
          std::isdigit(static_cast<unsigned char>(sql[i + 1])) != 0) {
        size_t j = i + 1;
        size_t idx = 0;
        bool overflow = false;
        while (j < n && std::isdigit(static_cast<unsigned char>(sql[j])) != 0) {
          const auto digit = static_cast<size_t>(sql[j] - '0');
          if (idx > (std::numeric_limits<size_t>::max() - digit) / 10U) {
            overflow = true;
          } else {
            idx = (idx * 10U) + digit;
          }
          ++j;
        }
        if (j == n || !IsIdentContChar(sql[j])) {
          SqlTok tok;
          tok.kind = SqlTokKind::kParam;
          tok.param_index = overflow ? 0 : idx;
          tokens.push_back(std::move(tok));
          i = j;
          continue;
        }
      }
      // Dollar-quoted string: $tag$...$tag$
      size_t j = i + 1;
      if (j < n && (sql[j] == '$' || IsIdentStartChar(sql[j]))) {
        while (j < n && sql[j] != '$' && IsIdentContChar(sql[j])) {
          ++j;
        }
        if (j < n && sql[j] == '$') {
          const std::string_view tag = sql.substr(i, j - i + 1);
          i = j + 1;
          const size_t end = sql.find(tag, i);
          if (end == std::string_view::npos) {
            i = n;
          } else {
            i = end + tag.size();
          }
          tokens.push_back(SqlTok{.kind = SqlTokKind::kStringLit});
          continue;
        }
      }
      tokens.push_back(SqlTok{.kind = SqlTokKind::kOther, .text = "$"});
      ++i;
      continue;
    }
    // Bytes / raw string literals: b'...', B'...', r'...', R'...', rb'...'
    if ((ch == 'b' || ch == 'B' || ch == 'r' || ch == 'R') && i + 1 < n &&
        (sql[i + 1] == '\'' ||
         ((sql[i + 1] == 'b' || sql[i + 1] == 'B' || sql[i + 1] == 'r' ||
           sql[i + 1] == 'R') &&
          sql[i + 1] != ch && i + 2 < n && sql[i + 2] == '\''))) {
      const bool is_bytes =
          (ch == 'b' || ch == 'B' || sql[i + 1] == 'b' || sql[i + 1] == 'B');
      i += (sql[i + 1] == '\'') ? 1 : 2;
      // Consume the quoted string
      ++i;
      while (i < n) {
        if (sql[i] == '\\' && i + 1 < n) {
          i += 2;
        } else if (sql[i] == '\'') {
          if (i + 1 < n && sql[i + 1] == '\'') {
            i += 2;
          } else {
            ++i;
            break;
          }
        } else {
          ++i;
        }
      }
      tokens.push_back(SqlTok{.kind = is_bytes ? SqlTokKind::kBytesLit
                                               : SqlTokKind::kStringLit});
      continue;
    }
    // Numeric literals
    if (std::isdigit(static_cast<unsigned char>(ch)) != 0 ||
        (ch == '.' && i + 1 < n &&
         std::isdigit(static_cast<unsigned char>(sql[i + 1])) != 0)) {
      const size_t start = i;
      bool is_float = false;
      while (i < n && std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
        ++i;
      }
      if (i < n && sql[i] == '.') {
        is_float = true;
        ++i;
        while (i < n && std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
      }
      if (i < n && (sql[i] == 'e' || sql[i] == 'E')) {
        is_float = true;
        ++i;
        if (i < n && (sql[i] == '+' || sql[i] == '-')) {
          ++i;
        }
        while (i < n && std::isdigit(static_cast<unsigned char>(sql[i])) != 0) {
          ++i;
        }
      }
      SqlTok tok;
      tok.kind = is_float ? SqlTokKind::kFloatLit : SqlTokKind::kIntLit;
      tok.text = std::string(sql.substr(start, i - start));
      tokens.push_back(std::move(tok));
      continue;
    }
    // Unquoted identifier or keyword
    if (IsIdentStartChar(ch)) {
      const size_t start = i;
      ++i;
      while (i < n && IsIdentContChar(sql[i])) {
        ++i;
      }
      SqlTok tok;
      tok.kind = SqlTokKind::kIdent;
      tok.text = std::string(sql.substr(start, i - start));
      tok.upper = AsciiToUpper(tok.text);
      tokens.push_back(std::move(tok));
      continue;
    }
    // Punctuation & operators
    if (ch == '(') {
      tokens.push_back(SqlTok{.kind = SqlTokKind::kLParen, .text = "("});
      ++i;
      continue;
    }
    if (ch == ')') {
      tokens.push_back(SqlTok{.kind = SqlTokKind::kRParen, .text = ")"});
      ++i;
      continue;
    }
    if (ch == ',') {
      tokens.push_back(SqlTok{.kind = SqlTokKind::kComma, .text = ","});
      ++i;
      continue;
    }
    if (ch == '.') {
      tokens.push_back(SqlTok{.kind = SqlTokKind::kDot, .text = "."});
      ++i;
      continue;
    }
    if (i + 1 < n) {
      const std::string_view two = sql.substr(i, 2);
      if (two == "!=" || two == "<>" || two == "<=" || two == ">=" ||
          two == "||" || two == "::") {
        tokens.push_back(
            SqlTok{.kind = SqlTokKind::kOp, .text = std::string(two)});
        i += 2;
        continue;
      }
    }
    if (ch == '=' || ch == '<' || ch == '>' || ch == '+' || ch == '-' ||
        ch == '*' || ch == '/' || ch == '%') {
      tokens.push_back(
          SqlTok{.kind = SqlTokKind::kOp, .text = std::string(1, ch)});
      ++i;
      continue;
    }
    tokens.push_back(
        SqlTok{.kind = SqlTokKind::kOther, .text = std::string(1, ch)});
    ++i;
  }
  return tokens;
}

bool IsKw(const SqlTok& tok, std::string_view kw) {
  return tok.kind == SqlTokKind::kIdent && !tok.quoted && tok.upper == kw;
}

bool IsClauseOrKeyword(const SqlTok& tok) {
  if (tok.kind != SqlTokKind::kIdent || tok.quoted) {
    return false;
  }
  const std::string_view u = tok.upper;
  return u == "SELECT" || u == "FROM" || u == "WHERE" || u == "JOIN" ||
         u == "INNER" || u == "LEFT" || u == "RIGHT" || u == "FULL" ||
         u == "CROSS" || u == "OUTER" || u == "ON" || u == "USING" ||
         u == "GROUP" || u == "ORDER" || u == "HAVING" || u == "LIMIT" ||
         u == "OFFSET" || u == "UNION" || u == "EXCEPT" || u == "INTERSECT" ||
         u == "SET" || u == "VALUES" || u == "INTO" || u == "AS" ||
         u == "AND" || u == "OR" || u == "NOT" || u == "IN" || u == "IS" ||
         u == "NULL" || u == "TRUE" || u == "FALSE" || u == "LIKE" ||
         u == "ILIKE" || u == "BETWEEN" || u == "CASE" || u == "WHEN" ||
         u == "THEN" || u == "ELSE" || u == "END" || u == "RETURNING" ||
         u == "NATURAL";
}

bool IsComparisonOp(const SqlTok& tok) {
  if (tok.kind != SqlTokKind::kOp) {
    return false;
  }
  return tok.text == "=" || tok.text == "!=" || tok.text == "<>" ||
         tok.text == "<" || tok.text == "<=" || tok.text == ">" ||
         tok.text == ">=";
}

bool IsArithmeticOp(const SqlTok& tok) {
  if (tok.kind != SqlTokKind::kOp) {
    return false;
  }
  return tok.text == "+" || tok.text == "-" || tok.text == "*" ||
         tok.text == "/" || tok.text == "%";
}

bool IsNumericPgOid(uint32_t oid) {
  return oid == 20 || oid == 21 || oid == 23 || oid == 700 || oid == 701 ||
         oid == kPgNumericTypeOid;
}

uint32_t SqlTypeNameToPgOid(std::string_view upper_name) {
  if (upper_name == "INT64" || upper_name == "BIGINT" || upper_name == "INT8" ||
      upper_name == "INT") {
    return 20;
  }
  if (upper_name == "INT32" || upper_name == "INTEGER" ||
      upper_name == "INT4") {
    return 23;
  }
  if (upper_name == "INT16" || upper_name == "SMALLINT" ||
      upper_name == "INT2") {
    return 21;
  }
  if (upper_name == "FLOAT64" || upper_name == "DOUBLE") {
    return 701;
  }
  if (upper_name == "FLOAT32" || upper_name == "FLOAT" ||
      upper_name == "REAL" || upper_name == "FLOAT4") {
    return 700;
  }
  if (upper_name == "BOOL" || upper_name == "BOOLEAN") {
    return kPgBoolTypeOid;
  }
  if (upper_name == "DATE") {
    return 1082;
  }
  if (upper_name == "NUMERIC" || upper_name == "BIGNUMERIC" ||
      upper_name == "DECIMAL" || upper_name == "BIGDECIMAL") {
    return kPgNumericTypeOid;
  }
  if (upper_name == "BYTES" || upper_name == "BYTEA") {
    return 17;
  }
  if (upper_name == "STRING" || upper_name == "TEXT" ||
      upper_name == "VARCHAR" || upper_name == "CHAR" ||
      upper_name == "CHARACTER" || upper_name == "BPCHAR") {
    return 25;
  }
  if (upper_name == "VECTOR") {
    return kPgVectorTypeOid;
  }
  return 0;
}

// Extracts the single parameter index from a simple expression slice `[begin,
// end)` such as `$1`, `($1)`, `-$1`, `+$1`. Returns 0 if not a simple param.
size_t ExtractSimpleParamIndex(const std::vector<SqlTok>& tokens, size_t begin,
                               size_t end) {
  while (begin + 2 <= end && tokens[begin].kind == SqlTokKind::kLParen &&
         tokens[end - 1].kind == SqlTokKind::kRParen) {
    // Only strip outer parens if they match each other.
    int depth = 0;
    bool wraps_all = true;
    for (size_t k = begin; k < end; ++k) {
      if (tokens[k].kind == SqlTokKind::kLParen) {
        ++depth;
      } else if (tokens[k].kind == SqlTokKind::kRParen) {
        --depth;
        if (depth == 0 && k + 1 < end) {
          wraps_all = false;
          break;
        }
      }
    }
    if (!wraps_all) {
      break;
    }
    ++begin;
    --end;
  }
  if (begin + 1 == end && tokens[begin].kind == SqlTokKind::kParam) {
    return tokens[begin].param_index;
  }
  if (begin + 2 == end && tokens[begin].kind == SqlTokKind::kOp &&
      (tokens[begin].text == "+" || tokens[begin].text == "-") &&
      tokens[begin + 1].kind == SqlTokKind::kParam) {
    return tokens[begin + 1].param_index;
  }
  return 0;
}

}  // namespace

void InferSqlParameterTypes(std::string_view sql, size_t param_count,
                            const TableSchemaLookup& lookup_table,
                            std::vector<uint32_t>* param_types) {
  if (param_types == nullptr) {
    return;
  }
  param_types->resize(param_count, 0U);
  if (param_count == 0) {
    return;
  }
  std::vector<bool> fixed(param_count, false);
  bool any_unspecified = false;
  for (size_t i = 0; i < param_count; ++i) {
    if ((*param_types)[i] != 0U) {
      fixed[i] = true;
    } else {
      any_unspecified = true;
    }
  }
  if (!any_unspecified) {
    return;
  }

  auto set_inferred = [&](size_t one_based_idx, uint32_t oid) {
    if (one_based_idx == 0 || one_based_idx > param_count || oid == 0U) {
      return;
    }
    const size_t slot = one_based_idx - 1;
    if (fixed[slot]) {
      return;
    }
    // Widen int8 -> float8 when a parameter is reused in a float8 context.
    if ((*param_types)[slot] == 0U ||
        ((*param_types)[slot] == 20U && oid == 701U)) {
      (*param_types)[slot] = oid;
    }
  };

  const std::vector<SqlTok> tokens = TokenizeSqlForParamInference(sql);
  const size_t n = tokens.size();

  // Cached table schema lookup.
  std::unordered_map<std::string, std::vector<TableColumnOid>> table_cache;
  auto get_table_cols =
      [&](std::string_view tbl) -> const std::vector<TableColumnOid>& {
    const std::string key = AsciiToLower(tbl);
    auto it = table_cache.find(key);
    if (it != table_cache.end()) {
      return it->second;
    }
    std::vector<TableColumnOid> cols;
    if (lookup_table) {
      cols = lookup_table(tbl);
    }
    return table_cache.emplace(key, std::move(cols)).first->second;
  };

  constexpr uint32_t kAmbiguousOid = 0xFFFFFFFFU;
  std::unordered_map<std::string, uint32_t> qualified_col_oid;
  std::unordered_map<std::string, uint32_t> unqualified_col_oid;

  auto register_table = [&](std::string_view tbl, std::string_view alias) {
    const auto& cols = get_table_cols(tbl);
    if (cols.empty()) {
      return;
    }
    const std::string tbl_lower = AsciiToLower(tbl);
    const std::string alias_lower = AsciiToLower(alias);
    for (const TableColumnOid& col : cols) {
      if (col.pg_type_oid == 0U) {
        continue;
      }
      const std::string col_lower = AsciiToLower(col.name);
      std::string qualified = tbl_lower;
      qualified.append(".").append(col_lower);
      qualified_col_oid[qualified] = col.pg_type_oid;
      if (!alias_lower.empty()) {
        qualified = alias_lower;
        qualified.append(".").append(col_lower);
        qualified_col_oid[qualified] = col.pg_type_oid;
      }
      auto it = unqualified_col_oid.find(col_lower);
      if (it == unqualified_col_oid.end()) {
        unqualified_col_oid.emplace(col_lower, col.pg_type_oid);
      } else if (it->second != col.pg_type_oid) {
        it->second = kAmbiguousOid;
      }
    }
  };

  // Reads a table name (handling optional `schema.table`) starting at `pos`
  // and advances `*pos` past it. Returns empty string if not an identifier.
  auto read_table_name = [&](size_t* pos) -> std::string {
    if (*pos >= n || tokens[*pos].kind != SqlTokKind::kIdent ||
        IsClauseOrKeyword(tokens[*pos])) {
      return {};
    }
    std::string name = tokens[*pos].text;
    ++(*pos);
    if (*pos + 1 < n && tokens[*pos].kind == SqlTokKind::kDot &&
        tokens[*pos + 1].kind == SqlTokKind::kIdent) {
      name = tokens[*pos + 1].text;
      *pos += 2;
    }
    return name;
  };

  auto read_optional_alias = [&](size_t* pos) -> std::string {
    if (*pos < n && IsKw(tokens[*pos], "AS") && *pos + 1 < n &&
        tokens[*pos + 1].kind == SqlTokKind::kIdent) {
      std::string alias = tokens[*pos + 1].text;
      *pos += 2;
      return alias;
    }
    if (*pos < n && tokens[*pos].kind == SqlTokKind::kIdent &&
        !IsClauseOrKeyword(tokens[*pos])) {
      std::string alias = tokens[*pos].text;
      ++(*pos);
      return alias;
    }
    return {};
  };

  // Pass 1: Collect referenced tables from FROM / JOIN / UPDATE / DELETE /
  // INSERT INTO.
  for (size_t i = 0; i < n; ++i) {
    if (IsKw(tokens[i], "FROM") || IsKw(tokens[i], "JOIN")) {
      size_t p = i + 1;
      while (p < n) {
        const std::string tbl = read_table_name(&p);
        if (tbl.empty()) {
          break;
        }
        const std::string alias = read_optional_alias(&p);
        register_table(tbl, alias);
        if (IsKw(tokens[i], "FROM") && p < n &&
            tokens[p].kind == SqlTokKind::kComma) {
          ++p;
          continue;
        }
        break;
      }
    } else if (IsKw(tokens[i], "UPDATE")) {
      size_t p = i + 1;
      const std::string tbl = read_table_name(&p);
      if (!tbl.empty()) {
        const std::string alias = read_optional_alias(&p);
        register_table(tbl, alias);
      }
    } else if (IsKw(tokens[i], "DELETE") && i + 1 < n &&
               !IsKw(tokens[i + 1], "FROM")) {
      size_t p = i + 1;
      const std::string tbl = read_table_name(&p);
      if (!tbl.empty()) {
        const std::string alias = read_optional_alias(&p);
        register_table(tbl, alias);
      }
    }
  }

  auto lookup_col_oid_at = [&](size_t col_idx) -> uint32_t {
    if (col_idx >= n || tokens[col_idx].kind != SqlTokKind::kIdent ||
        IsClauseOrKeyword(tokens[col_idx])) {
      return 0U;
    }
    const std::string col_lower = AsciiToLower(tokens[col_idx].text);
    if (col_idx >= 2 && tokens[col_idx - 1].kind == SqlTokKind::kDot &&
        tokens[col_idx - 2].kind == SqlTokKind::kIdent) {
      const std::string key =
          AsciiToLower(tokens[col_idx - 2].text) + "." + col_lower;
      const auto it = qualified_col_oid.find(key);
      return it != qualified_col_oid.end() ? it->second : 0U;
    }
    const auto it = unqualified_col_oid.find(col_lower);
    if (it != unqualified_col_oid.end() && it->second != kAmbiguousOid) {
      return it->second;
    }
    return 0U;
  };

  // Pass 2: INSERT [OR ...] INTO tbl [(col1, col2, ...)] VALUES ($1, $2, ...)
  for (size_t i = 0; i < n; ++i) {
    if (!IsKw(tokens[i], "INSERT")) {
      continue;
    }
    size_t p = i + 1;
    // Skip optional OR IGNORE / OR REPLACE / OR UPDATE.
    if (p + 1 < n && IsKw(tokens[p], "OR")) {
      p += 2;
    }
    if (p < n && IsKw(tokens[p], "INTO")) {
      ++p;
    }
    const std::string tbl = read_table_name(&p);
    if (tbl.empty()) {
      continue;
    }
    const auto& cols = get_table_cols(tbl);
    if (cols.empty()) {
      continue;
    }
    std::vector<uint32_t> target_oids;
    if (p < n && tokens[p].kind == SqlTokKind::kLParen) {
      ++p;
      while (p < n && tokens[p].kind != SqlTokKind::kRParen) {
        if (tokens[p].kind == SqlTokKind::kIdent) {
          const std::string want = AsciiToLower(tokens[p].text);
          uint32_t found_oid = 0U;
          for (const TableColumnOid& c : cols) {
            if (AsciiToLower(c.name) == want) {
              found_oid = c.pg_type_oid;
              break;
            }
          }
          target_oids.push_back(found_oid);
        }
        ++p;
        if (p < n && tokens[p].kind == SqlTokKind::kComma) {
          ++p;
        }
      }
      if (p < n && tokens[p].kind == SqlTokKind::kRParen) {
        ++p;
      }
    } else {
      target_oids.reserve(cols.size());
      for (const TableColumnOid& c : cols) {
        target_oids.push_back(c.pg_type_oid);
      }
    }
    if (p >= n || !IsKw(tokens[p], "VALUES")) {
      continue;
    }
    ++p;
    // Parse one or more VALUES tuples: (...), (...), ...
    while (p < n && tokens[p].kind == SqlTokKind::kLParen) {
      ++p;
      size_t col_pos = 0;
      size_t expr_begin = p;
      int depth = 0;
      while (p < n) {
        if (tokens[p].kind == SqlTokKind::kLParen) {
          ++depth;
        } else if (tokens[p].kind == SqlTokKind::kRParen) {
          if (depth == 0) {
            if (col_pos < target_oids.size()) {
              const size_t pidx =
                  ExtractSimpleParamIndex(tokens, expr_begin, p);
              if (pidx > 0) {
                set_inferred(pidx, target_oids[col_pos]);
              }
            }
            ++p;
            break;
          }
          --depth;
        } else if (tokens[p].kind == SqlTokKind::kComma && depth == 0) {
          if (col_pos < target_oids.size()) {
            const size_t pidx = ExtractSimpleParamIndex(tokens, expr_begin, p);
            if (pidx > 0) {
              set_inferred(pidx, target_oids[col_pos]);
            }
          }
          ++col_pos;
          expr_begin = p + 1;
        }
        ++p;
      }
      if (p < n && tokens[p].kind == SqlTokKind::kComma) {
        ++p;
      } else {
        break;
      }
    }
  }

  // Pass 3: UPDATE tbl [[AS] alias] SET col = $1, ...
  for (size_t i = 0; i < n; ++i) {
    if (!IsKw(tokens[i], "UPDATE")) {
      continue;
    }
    size_t p = i + 1;
    const std::string tbl = read_table_name(&p);
    if (tbl.empty()) {
      continue;
    }
    (void)read_optional_alias(&p);
    if (p >= n || !IsKw(tokens[p], "SET")) {
      continue;
    }
    const auto& cols = get_table_cols(tbl);
    if (cols.empty()) {
      continue;
    }
    auto find_tbl_col_oid = [&](std::string_view col_name) -> uint32_t {
      const std::string want = AsciiToLower(col_name);
      for (const TableColumnOid& c : cols) {
        if (AsciiToLower(c.name) == want) {
          return c.pg_type_oid;
        }
      }
      return 0U;
    };
    ++p;
    int depth = 0;
    while (p < n) {
      if (depth == 0 &&
          (IsKw(tokens[p], "WHERE") || IsKw(tokens[p], "FROM") ||
           IsKw(tokens[p], "RETURNING") || tokens[p].text == ";")) {
        break;
      }
      if (depth == 0 && tokens[p].kind == SqlTokKind::kIdent) {
        size_t col_tok = p;
        size_t eq_pos = p + 1;
        if (eq_pos + 1 < n && tokens[eq_pos].kind == SqlTokKind::kDot &&
            tokens[eq_pos + 1].kind == SqlTokKind::kIdent) {
          col_tok = eq_pos + 1;
          eq_pos += 2;
        }
        if (eq_pos < n && tokens[eq_pos].kind == SqlTokKind::kOp &&
            tokens[eq_pos].text == "=") {
          const uint32_t col_oid = find_tbl_col_oid(tokens[col_tok].text);
          const size_t rhs_begin = eq_pos + 1;
          size_t rhs_end = rhs_begin;
          int rhs_depth = 0;
          while (rhs_end < n) {
            if (tokens[rhs_end].kind == SqlTokKind::kLParen) {
              ++rhs_depth;
            } else if (tokens[rhs_end].kind == SqlTokKind::kRParen) {
              if (rhs_depth == 0) {
                break;
              }
              --rhs_depth;
            } else if (rhs_depth == 0 &&
                       (tokens[rhs_end].kind == SqlTokKind::kComma ||
                        IsKw(tokens[rhs_end], "WHERE") ||
                        IsKw(tokens[rhs_end], "FROM") ||
                        IsKw(tokens[rhs_end], "RETURNING") ||
                        tokens[rhs_end].text == ";")) {
              break;
            }
            ++rhs_end;
          }
          const size_t pidx =
              ExtractSimpleParamIndex(tokens, rhs_begin, rhs_end);
          if (pidx > 0 && col_oid != 0U) {
            set_inferred(pidx, col_oid);
          }
          p = rhs_end;
          if (p < n && tokens[p].kind == SqlTokKind::kComma) {
            ++p;
          }
          continue;
        }
      }
      if (tokens[p].kind == SqlTokKind::kLParen) {
        ++depth;
      } else if (tokens[p].kind == SqlTokKind::kRParen && depth > 0) {
        --depth;
      }
      ++p;
    }
  }

  // Pass 4: Column comparisons, IN, BETWEEN, LIKE.
  for (size_t i = 0; i < n; ++i) {
    // col <cmp> $N  or  col <cmp> +$N / -$N
    if (IsComparisonOp(tokens[i])) {
      // Left is column, right is $N
      if (i >= 1 && tokens[i - 1].kind == SqlTokKind::kIdent) {
        const uint32_t col_oid = lookup_col_oid_at(i - 1);
        if (col_oid != 0U) {
          if (i + 1 < n && tokens[i + 1].kind == SqlTokKind::kParam) {
            set_inferred(tokens[i + 1].param_index, col_oid);
          } else if (i + 2 < n && tokens[i + 1].kind == SqlTokKind::kOp &&
                     (tokens[i + 1].text == "+" || tokens[i + 1].text == "-") &&
                     tokens[i + 2].kind == SqlTokKind::kParam &&
                     IsNumericPgOid(col_oid)) {
            set_inferred(tokens[i + 2].param_index, col_oid);
          }
        }
      }
      // Left is $N, right is col (or qual.col)
      if (i >= 1 && tokens[i - 1].kind == SqlTokKind::kParam && i + 1 < n &&
          tokens[i + 1].kind == SqlTokKind::kIdent) {
        size_t col_pos = i + 1;
        if (col_pos + 2 < n && tokens[col_pos + 1].kind == SqlTokKind::kDot &&
            tokens[col_pos + 2].kind == SqlTokKind::kIdent) {
          col_pos += 2;
        }
        const bool is_func_call =
            (col_pos + 1 < n &&
             tokens[col_pos + 1].kind == SqlTokKind::kLParen);
        if (!is_func_call) {
          const uint32_t col_oid = lookup_col_oid_at(col_pos);
          if (col_oid != 0U) {
            set_inferred(tokens[i - 1].param_index, col_oid);
          }
        }
      }
    }
    // col [NOT] IN ($1, $2, ...)
    if (IsKw(tokens[i], "IN") && i >= 1 && i + 1 < n &&
        tokens[i + 1].kind == SqlTokKind::kLParen) {
      size_t col_idx = i - 1;
      if (IsKw(tokens[col_idx], "NOT") && col_idx >= 1) {
        --col_idx;
      }
      const uint32_t col_oid = lookup_col_oid_at(col_idx);
      if (col_oid != 0U) {
        size_t p = i + 2;
        size_t item_begin = p;
        int depth = 0;
        while (p < n) {
          if (tokens[p].kind == SqlTokKind::kLParen) {
            ++depth;
          } else if (tokens[p].kind == SqlTokKind::kRParen) {
            if (depth == 0) {
              const size_t pidx =
                  ExtractSimpleParamIndex(tokens, item_begin, p);
              if (pidx > 0) {
                set_inferred(pidx, col_oid);
              }
              break;
            }
            --depth;
          } else if (tokens[p].kind == SqlTokKind::kComma && depth == 0) {
            const size_t pidx = ExtractSimpleParamIndex(tokens, item_begin, p);
            if (pidx > 0) {
              set_inferred(pidx, col_oid);
            }
            item_begin = p + 1;
          }
          ++p;
        }
      }
    }
    // col [NOT] BETWEEN $1 AND $2
    if (IsKw(tokens[i], "BETWEEN") && i >= 1) {
      size_t col_idx = i - 1;
      if (IsKw(tokens[col_idx], "NOT") && col_idx >= 1) {
        --col_idx;
      }
      const uint32_t col_oid = lookup_col_oid_at(col_idx);
      if (col_oid != 0U) {
        if (i + 1 < n && tokens[i + 1].kind == SqlTokKind::kParam) {
          set_inferred(tokens[i + 1].param_index, col_oid);
        }
        // Find matching AND at depth 0 within a few tokens.
        int depth = 0;
        for (size_t p = i + 1; p < n; ++p) {
          if (tokens[p].kind == SqlTokKind::kLParen) {
            ++depth;
          } else if (tokens[p].kind == SqlTokKind::kRParen) {
            if (depth == 0) {
              break;
            }
            --depth;
          } else if (depth == 0 && IsKw(tokens[p], "AND")) {
            if (p + 1 < n && tokens[p + 1].kind == SqlTokKind::kParam) {
              set_inferred(tokens[p + 1].param_index, col_oid);
            }
            break;
          }
        }
      }
    }
    // col [NOT] LIKE / ILIKE $N
    if ((IsKw(tokens[i], "LIKE") || IsKw(tokens[i], "ILIKE")) && i + 1 < n &&
        tokens[i + 1].kind == SqlTokKind::kParam) {
      set_inferred(tokens[i + 1].param_index, 25U);
    }
  }

  // Pass 5: Explicit CAST / ::, LIMIT / OFFSET, arithmetic, literal
  // comparisons, string concat, boolean NOT.
  for (size_t i = 0; i < n; ++i) {
    // CAST($N AS <type>)
    if (IsKw(tokens[i], "CAST") && i + 5 < n &&
        tokens[i + 1].kind == SqlTokKind::kLParen &&
        tokens[i + 2].kind == SqlTokKind::kParam && IsKw(tokens[i + 3], "AS") &&
        tokens[i + 4].kind == SqlTokKind::kIdent) {
      const uint32_t cast_oid = SqlTypeNameToPgOid(tokens[i + 4].upper);
      if (cast_oid != 0U) {
        set_inferred(tokens[i + 2].param_index, cast_oid);
      }
    }
    // $N :: <type>
    if (tokens[i].kind == SqlTokKind::kOp && tokens[i].text == "::" && i >= 1 &&
        tokens[i - 1].kind == SqlTokKind::kParam && i + 1 < n &&
        tokens[i + 1].kind == SqlTokKind::kIdent) {
      const uint32_t cast_oid = SqlTypeNameToPgOid(tokens[i + 1].upper);
      if (cast_oid != 0U) {
        set_inferred(tokens[i - 1].param_index, cast_oid);
      }
    }
    // LIMIT $N / OFFSET $N
    if ((IsKw(tokens[i], "LIMIT") || IsKw(tokens[i], "OFFSET")) && i + 1 < n &&
        tokens[i + 1].kind == SqlTokKind::kParam) {
      set_inferred(tokens[i + 1].param_index, 20U);
    }
    // Arithmetic: $N <arith> lit/col  or  lit/col <arith> $N
    if (IsArithmeticOp(tokens[i])) {
      if (i >= 1 && tokens[i - 1].kind == SqlTokKind::kParam && i + 1 < n) {
        const SqlTok& rhs = tokens[i + 1];
        if (rhs.kind == SqlTokKind::kIntLit) {
          set_inferred(tokens[i - 1].param_index, 20U);
        } else if (rhs.kind == SqlTokKind::kFloatLit) {
          set_inferred(tokens[i - 1].param_index, 701U);
        } else if (rhs.kind == SqlTokKind::kIdent) {
          size_t col_pos = i + 1;
          if (col_pos + 2 < n && tokens[col_pos + 1].kind == SqlTokKind::kDot &&
              tokens[col_pos + 2].kind == SqlTokKind::kIdent) {
            col_pos += 2;
          }
          if (col_pos + 1 >= n ||
              tokens[col_pos + 1].kind != SqlTokKind::kLParen) {
            const uint32_t col_oid = lookup_col_oid_at(col_pos);
            if (IsNumericPgOid(col_oid)) {
              set_inferred(tokens[i - 1].param_index, col_oid);
            }
          }
        }
      }
      if (i + 1 < n && tokens[i + 1].kind == SqlTokKind::kParam && i >= 1) {
        const SqlTok& lhs = tokens[i - 1];
        if (lhs.kind == SqlTokKind::kIntLit) {
          set_inferred(tokens[i + 1].param_index, 20U);
        } else if (lhs.kind == SqlTokKind::kFloatLit) {
          set_inferred(tokens[i + 1].param_index, 701U);
        } else if (lhs.kind == SqlTokKind::kIdent) {
          const uint32_t col_oid = lookup_col_oid_at(i - 1);
          if (IsNumericPgOid(col_oid)) {
            set_inferred(tokens[i + 1].param_index, col_oid);
          }
        }
      }
    }
    // Literal comparisons: $N <cmp> lit  or  lit <cmp> $N
    if (IsComparisonOp(tokens[i])) {
      auto infer_from_lit = [&](size_t pidx, size_t lit_pos, bool is_rhs) {
        const SqlTok& tok = tokens[lit_pos];
        if (tok.kind == SqlTokKind::kIntLit) {
          set_inferred(pidx, 20U);
        } else if (tok.kind == SqlTokKind::kFloatLit) {
          set_inferred(pidx, 701U);
        } else if (tok.kind == SqlTokKind::kBytesLit) {
          set_inferred(pidx, 17U);
        } else if (tok.kind == SqlTokKind::kStringLit) {
          if (!is_rhs && lit_pos >= 1 && IsKw(tokens[lit_pos - 1], "DATE")) {
            set_inferred(pidx, 1082U);
          } else if (!is_rhs && lit_pos >= 1 &&
                     (IsKw(tokens[lit_pos - 1], "NUMERIC") ||
                      IsKw(tokens[lit_pos - 1], "BIGNUMERIC"))) {
            set_inferred(pidx, kPgNumericTypeOid);
          } else {
            set_inferred(pidx, 25U);
          }
        } else if (IsKw(tok, "TRUE") || IsKw(tok, "FALSE")) {
          set_inferred(pidx, kPgBoolTypeOid);
        } else if (is_rhs && IsKw(tok, "DATE") && lit_pos + 1 < n &&
                   tokens[lit_pos + 1].kind == SqlTokKind::kStringLit) {
          set_inferred(pidx, 1082U);
        } else if (is_rhs &&
                   (IsKw(tok, "NUMERIC") || IsKw(tok, "BIGNUMERIC")) &&
                   lit_pos + 1 < n &&
                   tokens[lit_pos + 1].kind == SqlTokKind::kStringLit) {
          set_inferred(pidx, kPgNumericTypeOid);
        } else if (is_rhs && tok.kind == SqlTokKind::kOp &&
                   (tok.text == "+" || tok.text == "-") && lit_pos + 1 < n) {
          if (tokens[lit_pos + 1].kind == SqlTokKind::kIntLit) {
            set_inferred(pidx, 20U);
          } else if (tokens[lit_pos + 1].kind == SqlTokKind::kFloatLit) {
            set_inferred(pidx, 701U);
          }
        }
      };
      if (i >= 1 && tokens[i - 1].kind == SqlTokKind::kParam && i + 1 < n) {
        infer_from_lit(tokens[i - 1].param_index, i + 1, /*is_rhs=*/true);
      }
      if (i + 1 < n && tokens[i + 1].kind == SqlTokKind::kParam && i >= 1) {
        infer_from_lit(tokens[i + 1].param_index, i - 1, /*is_rhs=*/false);
      }
    }
    // String concatenation: $N || ... or ... || $N
    if (tokens[i].kind == SqlTokKind::kOp && tokens[i].text == "||") {
      if (i >= 1 && tokens[i - 1].kind == SqlTokKind::kParam) {
        set_inferred(tokens[i - 1].param_index, 25U);
      }
      if (i + 1 < n && tokens[i + 1].kind == SqlTokKind::kParam) {
        set_inferred(tokens[i + 1].param_index, 25U);
      }
    }
    // Boolean NOT $N
    if (IsKw(tokens[i], "NOT") && i + 1 < n &&
        tokens[i + 1].kind == SqlTokKind::kParam) {
      set_inferred(tokens[i + 1].param_index, kPgBoolTypeOid);
    }
  }
}

std::optional<StartupPacket> ParseStartupPacket(std::string_view packet,
                                                std::string* error) {
  const auto set_error = [&](std::string_view msg) {
    if (error != nullptr) {
      *error = std::string(msg);
    }
  };
  const StatusOr<uint32_t> declared = ReadUint32(packet, 0);
  if (packet.size() < 8 || !declared.HasValue() ||
      declared.Value() != packet.size()) {
    set_error("malformed PostgreSQL startup packet");
    return std::nullopt;
  }
  StartupPacket result;
  const StatusOr<uint32_t> version = ReadUint32(packet, 4);
  if (!version.HasValue()) {
    set_error("malformed PostgreSQL startup packet");
    return std::nullopt;
  }
  result.protocol_version = version.Value();
  size_t cursor = 8;
  while (cursor < packet.size()) {
    const size_t name_end = packet.find('\0', cursor);
    if (name_end == std::string_view::npos) {
      set_error("unterminated startup parameter name");
      return std::nullopt;
    }
    if (name_end == cursor) {
      if (name_end + 1 != packet.size()) {
        set_error("data after startup packet terminator");
        return std::nullopt;
      }
      return result;
    }
    const size_t value_begin = name_end + 1;
    const size_t value_end = packet.find('\0', value_begin);
    if (value_end == std::string_view::npos) {
      set_error("unterminated startup parameter value");
      return std::nullopt;
    }
    result.parameters.insert_or_assign(
        std::string(packet.substr(cursor, name_end - cursor)),
        std::string(packet.substr(value_begin, value_end - value_begin)));
    cursor = value_end + 1;
  }
  set_error("startup packet has no terminator");
  return std::nullopt;
}

void DiscardQueuedReply(std::string& output, size_t sent_prefix,
                        size_t earlier_pending_bytes) {
  // Guard the precondition (sent_prefix <= output.size()): a miscomputed
  // prefix must not wrap `output.size() - sent_prefix` through size_t and
  // request a ~2^64 resize, which aborts the whole process. Clamping keeps
  // the caller's earlier-bytes intact instead.
  if (sent_prefix > output.size()) {  // NOLINT(readability-use-std-min-max)
    sent_prefix = output.size();
  }
  const size_t pending = output.size() - sent_prefix;
  output.resize(sent_prefix + std::min(pending, earlier_pending_bytes));
}

std::string AuthenticationOk() {
  std::string payload;
  AppendUint32(&payload, 0);
  return Message('R', payload);
}

std::string AuthenticationCleartextPassword() {
  std::string payload;
  AppendUint32(&payload, 3);
  return Message('R', payload);
}

std::string AuthenticationSASL(const std::vector<std::string>& mechanisms) {
  std::string payload;
  AppendUint32(&payload, 10);
  for (const std::string& mech : mechanisms) {
    AppendSanitizedCString(&payload, mech);
  }
  payload.push_back('\0');
  return Message('R', payload);
}

std::string AuthenticationSASLContinue(std::string_view data) {
  std::string payload;
  payload.reserve(4 + data.size());
  AppendUint32(&payload, 11);
  payload.append(data);
  return Message('R', payload);
}

std::string AuthenticationSASLFinal(std::string_view data) {
  std::string payload;
  payload.reserve(4 + data.size());
  AppendUint32(&payload, 12);
  payload.append(data);
  return Message('R', payload);
}

std::string ParameterStatus(std::string_view name, std::string_view value) {
  std::string payload;
  AppendSanitizedCString(&payload, name);
  AppendSanitizedCString(&payload, value);
  return Message('S', payload);
}

void AppendParameterStatus(std::string* output, std::string_view name,
                           std::string_view value) {
  // Same wire bytes as ParameterStatus() but appended in place: batching
  // the startup parameter set avoids one temporary string per message.
  const size_t start = output->size();
  output->push_back('S');
  AppendUint32(output, 0);  // length placeholder, patched below
  AppendSanitizedCString(output, name);
  AppendSanitizedCString(output, value);
  const size_t frame_len = output->size() - start - 1;  // = payload + 4
  if (frame_len > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
    output->resize(start);
    CHECK_MSG(false, "PostgreSQL wire message payload exceeds uint32 length");
  }
  const auto length = static_cast<uint32_t>(frame_len);
  (*output)[start + 1] = static_cast<char>((length >> 24U) & 0xffU);
  (*output)[start + 2] = static_cast<char>((length >> 16U) & 0xffU);
  (*output)[start + 3] = static_cast<char>((length >> 8U) & 0xffU);
  (*output)[start + 4] = static_cast<char>(length & 0xffU);
}

std::string BackendKeyData(uint32_t process_id, uint32_t secret_key) {
  std::string payload;
  AppendUint32(&payload, process_id);
  AppendUint32(&payload, secret_key);
  return Message('K', payload);
}

std::string ReadyForQuery(char transaction_status) {
  return Message('Z', std::string(1, transaction_status));
}

namespace {

std::string SanitizeClientErrorMessage(std::string_view message) {
  static constexpr std::array<std::string_view, 29> kInternalPrefixes = {
      "ERROR: ",
      "Error: ",
      "INVALID_ARGUMENT: ",
      "INTERNAL: ",
      "UNIMPLEMENTED: ",
      "OUT_OF_RANGE: ",
      "NOT_FOUND: ",
      "ALREADY_EXISTS: ",
      "ABORTED: ",
      "FAILED_PRECONDITION: ",
      "RESOURCE_EXHAUSTED: ",
      "CANCELLED: ",
      "UNKNOWN: ",
      "InvalidArgument: ",
      "Internal: ",
      "Corrupt: ",
      "Corruption: ",
      "RuntimeError: ",
      "IOError: ",
      "NotImplemented: ",
      "NotExists: ",
      "AlreadyExists: ",
      "Conflicts: ",
      "MemoryLimitExceeded: ",
      "QueryCanceled: ",
      "NoSpace: ",
      "IsInfinity: ",
      "DivisionByZero: ",
      "Unknown: ",
  };
  bool stripped = true;
  while (stripped) {
    stripped = false;
    for (std::string_view prefix : kInternalPrefixes) {
      if (message.starts_with(prefix) && message.size() > prefix.size()) {
        message.remove_prefix(prefix.size());
        while (message.size() > 1 && message.front() == ' ') {
          message.remove_prefix(1);
        }
        stripped = true;
        break;
      }
    }
  }
  std::string out = SanitizeField(message);
  static constexpr std::string_view kCachedSuffix = " (recently cached)";
  size_t pos = 0;
  while ((pos = out.find(kCachedSuffix, pos)) != std::string::npos) {
    out.erase(pos, kCachedSuffix.size());
  }
  return out;
}

}  // namespace

std::string ErrorResponse(std::string_view message, std::string_view sqlstate,
                          std::string_view severity,
                          std::optional<size_t> position) {
  std::string payload;
  payload.push_back('S');
  AppendSanitizedCString(&payload, severity);
  payload.push_back('V');
  AppendSanitizedCString(&payload, severity);
  payload.push_back('C');
  AppendSanitizedCString(&payload, sqlstate);
  payload.push_back('M');
  AppendCString(&payload, SanitizeClientErrorMessage(message));
  if (position.has_value()) {
    payload.push_back('P');
    AppendCString(&payload, std::to_string(*position));
  }
  payload.push_back('\0');
  return Message('E', payload);
}

std::optional<size_t> SqlErrorPosition(std::string_view message,
                                       const SqlStatement& statement,
                                       size_t parsed_byte_offset) {
  const std::string_view diagnostic = message.substr(0, message.find('\n'));
  const size_t at = diagnostic.rfind("[at ");
  // The "[at L:C]" tag is matched by content, not by an "ERROR:" prefix or a
  // terminal ']' — diagnostics from non-parse sources and future formats
  // with trailing hint text must keep their position.
  if (at == std::string_view::npos ||
      parsed_byte_offset > statement.text.size()) {
    return std::nullopt;
  }
  const size_t close = diagnostic.find(']', at + 4);
  if (close == std::string_view::npos) {
    return std::nullopt;
  }
  const auto location = diagnostic.substr(at + 4, close - at - 4);
  const size_t colon = location.find(':');
  if (colon == std::string_view::npos) {
    return std::nullopt;
  }
  const char* const split = location.data() + colon;
  const char* const end = location.data() + location.size();
  size_t line = 0;
  size_t column = 0;
  // from_chars receives the explicit end pointer.
  // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
  const auto parsed_line = std::from_chars(location.data(), split, line);
  const auto parsed_col = std::from_chars(split + 1, end, column);
  if (parsed_line.ptr != split || parsed_line.ec != std::errc{} || line == 0 ||
      parsed_col.ptr != end || parsed_col.ec != std::errc{} || column == 0) {
    return std::nullopt;
  }

  const std::string_view sql = statement.text;
  if (!IsValidUtf8Text(sql)) {
    return std::nullopt;
  }
  size_t offset = parsed_byte_offset;
  for (size_t row = 1; row < line; ++row) {
    offset = sql.find_first_of("\r\n", offset);
    if (offset == std::string_view::npos) {
      return std::nullopt;
    }
    offset += sql.substr(offset, 2) == "\r\n" ? 2 : 1;
  }
  size_t display_column = 1;
  while (display_column < column && offset < sql.size() &&
         sql[offset] != '\n' && sql[offset] != '\r') {
    if (sql[offset] == '\t') {
      // GoogleSQL reports columns after expansion to eight-column tab stops.
      display_column += 8 - ((display_column - 1) % 8);
      ++offset;
    } else {
      offset += Utf8SequenceLength(static_cast<unsigned char>(sql[offset]));
      ++display_column;
    }
  }
  if (display_column != column) {
    return std::nullopt;
  }
  return statement.position + Utf8CharacterCount(sql.substr(0, offset));
}

std::string NoticeResponse(std::string_view message, std::string_view sqlstate,
                           std::string_view severity) {
  std::string payload;
  payload.push_back('S');
  AppendSanitizedCString(&payload, severity);
  payload.push_back('V');
  AppendSanitizedCString(&payload, severity);
  payload.push_back('C');
  AppendSanitizedCString(&payload, sqlstate);
  payload.push_back('M');
  AppendSanitizedCString(&payload, message);
  payload.push_back('\0');
  return Message('N', payload);
}

std::string EmptyQueryResponse() { return Message('I', {}); }
std::string ParseComplete() { return Message('1', {}); }
std::string BindComplete() { return Message('2', {}); }
std::string CloseComplete() { return Message('3', {}); }
std::string NoData() { return Message('n', {}); }
std::string PortalSuspended() { return Message('s', {}); }

std::string ParameterDescription(const std::vector<uint32_t>& param_oids) {
  if (param_oids.size() > std::numeric_limits<uint16_t>::max()) {
    // The wire format declares the parameter count as uint16; truncating would
    // desynchronize the protocol stream.
    CHECK_MSG(false, "too many parameters for PostgreSQL protocol");
  }
  std::string payload;
  payload.reserve(2 + (param_oids.size() * 4));
  AppendUint16(&payload, static_cast<uint16_t>(param_oids.size()));
  for (const uint32_t oid : param_oids) {
    AppendUint32(&payload, oid);
  }
  return Message('t', payload);
}

namespace {

int16_t DefaultPgTypeLength(uint32_t oid, int16_t fallback_len) {
  switch (oid) {
    case 16:  // bool
      return 1;
    case 21:  // int2
      return 2;
    case 23:    // int4
    case 700:   // float4
    case 1082:  // date
      return 4;
    case 20:    // int8
    case 701:   // float8
    case 1114:  // timestamp
    case 1184:  // timestamptz
      return 8;
    case 17:    // bytea
    case 25:    // text
    case 114:   // json
    case 1042:  // bpchar
    case 1043:  // varchar
    case 1700:  // numeric
    case 3802:  // jsonb
    case kPgVectorTypeOid:
      return -1;
    default:
      return fallback_len;
  }
}

}  // namespace

std::string RowDescription(const std::vector<ColumnDescription>& columns,
                           const std::vector<uint16_t>& result_formats) {
  if (columns.size() > std::numeric_limits<uint16_t>::max()) {
    // The wire format declares the column count as uint16; truncating would
    // desynchronize the protocol stream.
    CHECK_MSG(false, "too many columns for PostgreSQL protocol");
  }
  std::string payload;
  AppendUint16(&payload, static_cast<uint16_t>(columns.size()));
  for (size_t i = 0; i < columns.size(); ++i) {
    const ColumnDescription& column = columns[i];
    const std::string safe_name =
        column.name.find('\0') == std::string::npos && !column.name.empty()
            ? column.name
            : "?column?";
    AppendCString(&payload, safe_name);
    AppendUint32(&payload, 0);  // Not tied to a pg_catalog table OID.
    AppendUint16(&payload, 0);
    const PgType fallback = ToPgType(column.type);
    const uint32_t oid =
        column.pg_type_oid != 0 ? column.pg_type_oid : fallback.oid;
    const int16_t len =
        column.pg_type_length != 0
            ? column.pg_type_length
            : (column.pg_type_oid != 0
                   ? DefaultPgTypeLength(column.pg_type_oid, fallback.length)
                   : fallback.length);
    const int32_t typmod =
        column.pg_type_oid != 0 ? column.pg_type_modifier : -1;
    AppendUint32(&payload, oid);
    AppendUint16(&payload, std::bit_cast<uint16_t>(len));
    AppendUint32(&payload, std::bit_cast<uint32_t>(typmod));
    AppendUint16(&payload, ResolveColumnFormat(result_formats, i));
  }
  return Message('T', payload);
}

StatusOr<std::string> TryRowDescription(
    const std::vector<ColumnDescription>& columns,
    const std::vector<uint16_t>& result_formats) {
  if (columns.size() > std::numeric_limits<uint16_t>::max()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many columns for PostgreSQL protocol");
  }
  size_t payload_bytes = 2;  // uint16 column count
  for (const ColumnDescription& column : columns) {
    const size_t name_len =
        column.name.find('\0') == std::string::npos && !column.name.empty()
            ? column.name.size()
            : std::string_view("?column?").size();
    const size_t col_bytes = name_len + 1 + 18;  // name + NUL + 18 fixed bytes
    if (col_bytes > kMaxPgMessagePayloadBytes - payload_bytes) {
      return StatusError(StatusCode::kTooBigData,
                         "PostgreSQL RowDescription exceeds uint32 length");
    }
    payload_bytes += col_bytes;
  }
  return RowDescription(columns, result_formats);
}

StatusOr<std::string> TryDataRow(
    const Row& row, const std::vector<uint16_t>& result_formats,
    const std::vector<ColumnDescription>& columns) {
  if (row.values_.size() > std::numeric_limits<uint16_t>::max()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many values for PostgreSQL protocol");
  }
  std::string payload;
  AppendUint16(&payload, static_cast<uint16_t>(row.values_.size()));
  for (size_t i = 0; i < row.values_.size(); ++i) {
    const Value& value = row.values_[i];
    if (value.IsNull()) {
      AppendUint32(&payload, std::numeric_limits<uint32_t>::max());
      continue;
    }
    const uint32_t col_oid = i < columns.size() ? columns[i].pg_type_oid : 0;
    if (ResolveColumnFormat(result_formats, i) == 1) {
      RETURN_IF_FAIL(TryAppendBinaryValue(&payload, value, col_oid));
      continue;
    }
    // PostgreSQL text values cannot contain NUL: clients read PQgetvalue as a
    // NUL-terminated C string, so an embedded NUL would silently truncate the
    // cell. Match ErrorResponse's SanitizeField policy (NUL -> space).
    const std::string text = SanitizeField(ValueText(value, col_oid));
    if (text.size() > std::numeric_limits<uint32_t>::max()) {
      return StatusError(StatusCode::kTooBigData,
                         "PostgreSQL DataRow cell exceeds uint32 length");
    }
    AppendUint32(&payload, static_cast<uint32_t>(text.size()));
    payload.append(text);
  }
  if (payload.size() > std::numeric_limits<uint32_t>::max() - 4) {
    return StatusError(StatusCode::kTooBigData,
                       "PostgreSQL DataRow payload exceeds uint32 length");
  }
  return Message('D', payload);
}

std::string DataRow(const Row& row, const std::vector<uint16_t>& result_formats,
                    const std::vector<ColumnDescription>& columns) {
  StatusOr<std::string> encoded = TryDataRow(row, result_formats, columns);
  CHECK_MSG(encoded.HasValue(), encoded.GetStatus().GetMessage());
  return encoded.MoveValue();
}

// Lean proof:
// lean/TinylambOpt/ResearchProofs/ColumnarToPgWireChunkedFramingEquiv.lean
// (sound)
Status AppendDataRowFromChunk(std::string* wire_out, const DataChunk& chunk,
                              size_t row_idx,
                              const std::vector<uint16_t>& result_formats,
                              const std::vector<ColumnDescription>& columns) {
  if (wire_out == nullptr || row_idx >= chunk.Size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid DataChunk row index for PostgreSQL DataRow");
  }
  const size_t col_count = chunk.ColumnCount();
  if (col_count > std::numeric_limits<uint16_t>::max()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many values for PostgreSQL protocol");
  }
  if (result_formats.size() > 1 && result_formats.size() != col_count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "result format count does not match column count");
  }
  for (size_t c = 0; c < col_count; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.IsNull(row_idx)) {
      continue;
    }
    const uint16_t fmt = ResolveColumnFormat(result_formats, c);
    if (!col.IsHeterogeneous()) {
      if ((col.Type() == ValueType::kVarChar ||
           col.Type() == ValueType::kBytes) &&
          col.StringData()[row_idx].size() >
              static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
        return StatusError(StatusCode::kTooBigData,
                           "PostgreSQL DataRow cell exceeds uint32 length");
      }
      if (fmt == 1 && col.Type() == ValueType::kInt64 && col.IsUnsigned() &&
          col.IntegerData()[row_idx] < 0) {
        return StatusError(
            StatusCode::kIsInfinity,
            "unsigned 64-bit integer exceeds PostgreSQL binary int8 range");
      }
    } else if (fmt == 1) {
      const Value val = col.ValueAt(row_idx);
      if (val.type == ValueType::kInt64 && val.IsUnsigned() &&
          val.value.int_value < 0) {
        return StatusError(
            StatusCode::kIsInfinity,
            "unsigned 64-bit integer exceeds PostgreSQL binary int8 range");
      }
    }
  }
  const size_t frame_start = wire_out->size();
  wire_out->push_back('D');
  AppendUint32(wire_out, 0);  // Patched below with final frame length.
  AppendUint16(wire_out, static_cast<uint16_t>(col_count));
  std::array<char, 64> num_buf{};
  for (size_t c = 0; c < col_count; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.IsNull(row_idx)) {
      AppendUint32(wire_out, std::numeric_limits<uint32_t>::max());
      continue;
    }
    const uint16_t fmt = ResolveColumnFormat(result_formats, c);
    const uint32_t col_oid = c < columns.size() ? columns[c].pg_type_oid : 0;
    if (fmt == 1) {
      if (!col.IsHeterogeneous()) {
        switch (col.Type()) {
          case ValueType::kInt64: {
            if (col_oid == kPgNumericTypeOid || col_oid == 21 ||
                col_oid == 23) {
              break;  // Route NUMERIC / int2 / int4 OID payloads through
                      // TryAppendBinaryValue.
            }
            if (col_oid == kPgBoolTypeOid) {
              std::array<char, 5> cell{};
              WriteBe32(cell.data(), 1);
              cell[4] = col.IntegerData()[row_idx] != 0 ? '\x01' : '\x00';
              wire_out->append(cell.data(), cell.size());
              continue;
            }
            std::array<char, 12> cell{};
            WriteBe32(cell.data(), 8);
            WriteBe64(cell.data() + 4,
                      std::bit_cast<uint64_t>(col.IntegerData()[row_idx]));
            wire_out->append(cell.data(), cell.size());
            continue;
          }
          case ValueType::kDouble: {
            if (col_oid == kPgNumericTypeOid) {
              break;  // Route NUMERIC OID payloads through
                      // TryAppendBinaryValue.
            }
            if (col_oid == 700) {
              const auto f = static_cast<float>(col.DoubleData()[row_idx]);
              std::array<char, 8> cell{};
              WriteBe32(cell.data(), 4);
              WriteBe32(cell.data() + 4, std::bit_cast<uint32_t>(f));
              wire_out->append(cell.data(), cell.size());
              continue;
            }
            std::array<char, 12> cell{};
            WriteBe32(cell.data(), 8);
            WriteBe64(cell.data() + 4,
                      std::bit_cast<uint64_t>(col.DoubleData()[row_idx]));
            wire_out->append(cell.data(), cell.size());
            continue;
          }
          case ValueType::kDate: {
            const StatusOr<int32_t> pg_days =
                ToPgDateDays(col.IntegerData()[row_idx]);
            if (!pg_days.HasValue()) {
              wire_out->resize(frame_start);
              return pg_days.GetStatus();
            }
            std::array<char, 8> cell{};
            WriteBe32(cell.data(), 4);
            WriteBe32(cell.data() + 4,
                      std::bit_cast<uint32_t>(pg_days.Value()));
            wire_out->append(cell.data(), cell.size());
            continue;
          }
          case ValueType::kVarChar: {
            const std::string& s = col.StringData()[row_idx];
            AppendUint32(wire_out, static_cast<uint32_t>(s.size()));
            wire_out->append(s);
            continue;
          }
          case ValueType::kBytes: {
            if (col_oid == kPgVectorTypeOid) {
              break;  // Route vector payloads through TryAppendBinaryValue.
            }
            const std::string& s = col.StringData()[row_idx];
            AppendUint32(wire_out, static_cast<uint32_t>(s.size()));
            wire_out->append(s);
            continue;
          }
          default:
            break;
        }
      }
      const Status bin_st =
          TryAppendBinaryValue(wire_out, col.ValueAt(row_idx), col_oid);
      if (bin_st != Status::kSuccess) {
        wire_out->resize(frame_start);
        return bin_st;
      }
      continue;
    }
    if (!col.IsHeterogeneous()) {
      switch (col.Type()) {
        case ValueType::kInt64: {
          if (col_oid == kPgBoolTypeOid) {
            std::array<char, 5> cell{};
            WriteBe32(cell.data(), 1);
            cell[4] = col.IntegerData()[row_idx] != 0 ? 't' : 'f';
            wire_out->append(cell.data(), cell.size());
            continue;
          }
          // Lean proof:
          // lean/TinylambOpt/ResearchProofs/AnalyticsWorkloads/PhysicalChoices.lean
          // (FieldBytes_sound)
          // Pre-encoded length-prefixed wire bytes for hot integers in
          // [-1024, 65535], preserving exact DataRow framing bytes.
          struct HotIntWireEntry {
            std::array<char, 15> bytes{};
            uint8_t len{0};
          };
          static constexpr int64_t kHotIntMin = -1024;
          static constexpr int64_t kHotIntMax = 65535;
          static const std::vector<HotIntWireEntry> kHotIntTable = [] {
            std::vector<HotIntWireEntry> table(
                static_cast<size_t>(kHotIntMax - kHotIntMin + 1));
            std::array<char, 32> tmp{};
            for (int64_t v = kHotIntMin; v <= kHotIntMax; ++v) {
              const auto r =
                  std::to_chars(tmp.data(), tmp.data() + tmp.size(), v);
              const auto dlen = static_cast<uint32_t>(r.ptr - tmp.data());
              HotIntWireEntry& e = table[static_cast<size_t>(v - kHotIntMin)];
              e.bytes[0] = static_cast<char>((dlen >> 24U) & 0xffU);
              e.bytes[1] = static_cast<char>((dlen >> 16U) & 0xffU);
              e.bytes[2] = static_cast<char>((dlen >> 8U) & 0xffU);
              e.bytes[3] = static_cast<char>(dlen & 0xffU);
              std::memcpy(e.bytes.data() + 4, tmp.data(), dlen);
              e.len = static_cast<uint8_t>(4U + dlen);
            }
            return table;
          }();
          const int64_t raw_v = col.IntegerData()[row_idx];
          if (!col.IsUnsigned()) {
            if (raw_v >= kHotIntMin && raw_v <= kHotIntMax) {
              const HotIntWireEntry& e =
                  kHotIntTable[static_cast<size_t>(raw_v - kHotIntMin)];
              wire_out->append(e.bytes.data(), e.len);
              continue;
            }
            const auto res = std::to_chars(
                num_buf.data(), num_buf.data() + num_buf.size(), raw_v);
            const auto len = static_cast<uint32_t>(res.ptr - num_buf.data());
            AppendUint32(wire_out, len);
            wire_out->append(num_buf.data(), len);
            continue;
          }
          const auto uv = static_cast<uint64_t>(raw_v);
          if (uv <= static_cast<uint64_t>(kHotIntMax)) {
            const HotIntWireEntry& e = kHotIntTable[static_cast<size_t>(
                static_cast<int64_t>(uv) - kHotIntMin)];
            wire_out->append(e.bytes.data(), e.len);
            continue;
          }
          const auto res = std::to_chars(num_buf.data(),
                                         num_buf.data() + num_buf.size(), uv);
          const auto len = static_cast<uint32_t>(res.ptr - num_buf.data());
          AppendUint32(wire_out, len);
          wire_out->append(num_buf.data(), len);
          continue;
        }
        case ValueType::kDouble: {
          const double d = col.DoubleData()[row_idx];
          if (col_oid == 700) {
            const auto f = static_cast<float>(d);
            if (std::isnan(f)) {
              AppendUint32(wire_out, 3);
              wire_out->append("NaN", 3);
              continue;
            }
            if (f == std::numeric_limits<float>::infinity()) {
              AppendUint32(wire_out, 8);
              wire_out->append("Infinity", 8);
              continue;
            }
            if (f == -std::numeric_limits<float>::infinity()) {
              AppendUint32(wire_out, 9);
              wire_out->append("-Infinity", 9);
              continue;
            }
            const auto res = std::to_chars(num_buf.data(),
                                           num_buf.data() + num_buf.size(), f);
            if (res.ec == std::errc{}) {
              const auto len = static_cast<uint32_t>(res.ptr - num_buf.data());
              AppendUint32(wire_out, len);
              wire_out->append(num_buf.data(), len);
              continue;
            }
            break;
          }
          if (std::isnan(d)) {
            AppendUint32(wire_out, 3);
            wire_out->append("NaN", 3);
            continue;
          }
          if (d == std::numeric_limits<double>::infinity()) {
            AppendUint32(wire_out, 8);
            wire_out->append("Infinity", 8);
            continue;
          }
          if (d == -std::numeric_limits<double>::infinity()) {
            AppendUint32(wire_out, 9);
            wire_out->append("-Infinity", 9);
            continue;
          }
          const auto res =
              std::to_chars(num_buf.data(), num_buf.data() + num_buf.size(), d);
          if (res.ec == std::errc{}) {
            const auto len = static_cast<uint32_t>(res.ptr - num_buf.data());
            AppendUint32(wire_out, len);
            wire_out->append(num_buf.data(), len);
            continue;
          }
          break;
        }
        case ValueType::kVarChar: {
          const std::string& s = col.StringData()[row_idx];
          AppendUint32(wire_out, static_cast<uint32_t>(s.size()));
          if (s.find('\0') == std::string::npos) {
            wire_out->append(s);
          } else {
            const size_t pos = wire_out->size();
            wire_out->append(s);
            std::replace(wire_out->begin() + static_cast<std::ptrdiff_t>(pos),
                         wire_out->end(), '\0', ' ');
          }
          continue;
        }
        default:
          break;
      }
    }
    const std::string text =
        SanitizeField(ValueText(col.ValueAt(row_idx), col_oid));
    if (text.size() >
        static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
      wire_out->resize(frame_start);
      return StatusError(StatusCode::kTooBigData,
                         "PostgreSQL DataRow cell exceeds uint32 length");
    }
    AppendUint32(wire_out, static_cast<uint32_t>(text.size()));
    wire_out->append(text);
  }
  const size_t msg_len = wire_out->size() - (frame_start + 1);
  if (msg_len > static_cast<size_t>(std::numeric_limits<uint32_t>::max())) {
    wire_out->resize(frame_start);
    return StatusError(StatusCode::kTooBigData,
                       "PostgreSQL DataRow frame exceeds uint32 length");
  }
  const auto len32 = static_cast<uint32_t>(msg_len);
  (*wire_out)[frame_start + 1] = static_cast<char>((len32 >> 24U) & 0xffU);
  (*wire_out)[frame_start + 2] = static_cast<char>((len32 >> 16U) & 0xffU);
  (*wire_out)[frame_start + 3] = static_cast<char>((len32 >> 8U) & 0xffU);
  (*wire_out)[frame_start + 4] = static_cast<char>(len32 & 0xffU);
  return Status::kSuccess;
}

Status AppendDataRowsFromChunk(std::string* wire_out, const DataChunk& chunk,
                               size_t row_begin, size_t row_end,
                               size_t max_bytes,
                               const std::vector<uint16_t>& result_formats,
                               size_t* rows_written,
                               const std::vector<ColumnDescription>& columns) {
  if (wire_out == nullptr || rows_written == nullptr || row_begin > row_end ||
      row_end > chunk.Size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid DataChunk row range for PostgreSQL DataRow");
  }
  *rows_written = 0;
  if (row_begin == row_end) {
    return Status::kSuccess;
  }
  const size_t col_count = chunk.ColumnCount();
  if (col_count > std::numeric_limits<uint16_t>::max()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many values for PostgreSQL protocol");
  }
  if (result_formats.size() > 1 && result_formats.size() != col_count) {
    return StatusError(StatusCode::kInvalidArgument,
                       "result format count does not match column count");
  }

  // Specialized zero-allocation fast path: all columns binary + fixed-width
  // scalar (int8 / float8 / date) + no NULLs in the chunk.
  bool all_fixed_binary = (col_count > 0);
  size_t fixed_row_bytes = 7;  // 'D' + uint32 len + uint16 col_count.
  for (size_t c = 0; c < col_count && all_fixed_binary; ++c) {
    if (ResolveColumnFormat(result_formats, c) != 1) {
      all_fixed_binary = false;
      break;
    }
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.IsHeterogeneous() ||
        NullBitmapRangeHasNull(col.NullBitmap(), row_begin, row_end)) {
      all_fixed_binary = false;
      break;
    }
    switch (col.Type()) {
      case ValueType::kInt64:
        // Unsigned 64-bit integers can exceed signed int8 (>= 2^63) and must
        // go through AppendDataRowFromChunk's per-row range validation.
        // BOOL columns encode as 1-byte values rather than 8-byte int8.
        if (col.IntegerData().size() < row_end || col.IsUnsigned() ||
            (c < columns.size() &&
             (columns[c].pg_type_oid == kPgBoolTypeOid ||
              columns[c].pg_type_oid == kPgNumericTypeOid ||
              columns[c].pg_type_oid == 21 || columns[c].pg_type_oid == 23))) {
          all_fixed_binary = false;
          break;
        }
        fixed_row_bytes += 12;  // uint32(8) + 8 bytes.
        break;
      case ValueType::kDouble:
        if (col.DoubleData().size() < row_end ||
            (c < columns.size() &&
             (columns[c].pg_type_oid == 700 ||
              columns[c].pg_type_oid == kPgNumericTypeOid))) {
          all_fixed_binary = false;
          break;
        }
        fixed_row_bytes += 12;  // uint32(8) + 8 bytes.
        break;
      case ValueType::kDate:
        if (col.IntegerData().size() < row_end) {
          all_fixed_binary = false;
          break;
        }
        fixed_row_bytes += 8;  // uint32(4) + 4 bytes.
        break;
      default:
        all_fixed_binary = false;
        break;
    }
  }
  if (all_fixed_binary) {
    const size_t avail = row_end - row_begin;
    size_t count = avail;
    if (max_bytes > 0) {
      const size_t rem_bytes =
          wire_out->size() < max_bytes ? (max_bytes - wire_out->size()) : 0;
      const size_t budget_rows =
          std::max<size_t>(1, rem_bytes / fixed_row_bytes);
      count = std::min(avail, budget_rows);
    }
    for (size_t c = 0; c < col_count; ++c) {
      const ColumnVector& col = chunk.ColumnAt(c);
      if (col.Type() != ValueType::kDate) {
        continue;
      }
      const auto& days = col.IntegerData();
      for (size_t r = row_begin; r < row_begin + count; ++r) {
        RETURN_IF_FAIL(ToPgDateDays(days[r]).GetStatus());
      }
    }
    const size_t base = wire_out->size();
    wire_out->resize(base + (count * fixed_row_bytes));
    char* dst = wire_out->data() + base;
    const auto frame_len = static_cast<uint32_t>(fixed_row_bytes - 1);
    const auto ncols = static_cast<uint16_t>(col_count);
    for (size_t r = row_begin; r < row_begin + count; ++r) {
      *dst++ = 'D';
      WriteBe32(dst, frame_len);
      dst += 4;
      WriteBe16(dst, ncols);
      dst += 2;
      for (size_t c = 0; c < col_count; ++c) {
        const ColumnVector& col = chunk.ColumnAt(c);
        switch (col.Type()) {
          case ValueType::kInt64:
            WriteBe32(dst, 8);
            WriteBe64(dst + 4, std::bit_cast<uint64_t>(col.IntegerData()[r]));
            dst += 12;
            break;
          case ValueType::kDouble:
            WriteBe32(dst, 8);
            WriteBe64(dst + 4, std::bit_cast<uint64_t>(col.DoubleData()[r]));
            dst += 12;
            break;
          case ValueType::kDate: {
            const auto pg_days = static_cast<int32_t>(col.IntegerData()[r] -
                                                      kPgDateEpochOffsetDays);
            WriteBe32(dst, 4);
            WriteBe32(dst + 4, std::bit_cast<uint32_t>(pg_days));
            dst += 8;
            break;
          }
          default:
            break;
        }
      }
    }
    *rows_written = count;
    return Status::kSuccess;
  }

  for (size_t r = row_begin; r < row_end; ++r) {
    if (*rows_written > 0 && max_bytes > 0 && wire_out->size() >= max_bytes) {
      break;
    }
    const size_t row_start = wire_out->size();
    RETURN_IF_FAIL(
        AppendDataRowFromChunk(wire_out, chunk, r, result_formats, columns));
    if (*rows_written > 0 && max_bytes > 0 && wire_out->size() > max_bytes) {
      wire_out->resize(row_start);
      break;
    }
    ++(*rows_written);
  }
  return Status::kSuccess;
}

std::string CommandComplete(std::string_view tag) {
  std::string payload;
  AppendSanitizedCString(&payload, tag);
  return Message('C', payload);
}

std::string NegotiateProtocolVersion(
    uint32_t newest_minor,
    const std::vector<std::string>& unsupported_parameters) {
  std::string payload;
  AppendUint32(&payload, newest_minor);
  AppendUint32(&payload, static_cast<uint32_t>(unsupported_parameters.size()));
  for (const std::string& parameter : unsupported_parameters) {
    AppendSanitizedCString(&payload, parameter);
  }
  return Message('v', payload);
}

StatusOr<std::vector<SqlStatement>> SplitSqlStatementsWithPositions(
    std::string_view sql, size_t max_statements) {
  std::vector<SqlStatement> statements;
  bool overflowed = false;
  std::string current;
  size_t segment_start = 0;
  size_t counted_bytes = 0;
  size_t characters = 0;
  // Length of `current` up to the last character that is neither whitespace
  // nor comment bytes. A trailing comment (or trailing whitespace/comment
  // run) after the final real token of a statement is dropped, so a client
  // sending "select 1; -- note" does not get a bogus second statement.
  size_t meaningful = 0;
  bool single_quote = false;
  bool double_quote = false;
  bool backtick_quote = false;
  bool dollar_quote = false;
  char triple_quote = '\0';
  std::string dollar_tag;
  bool line_comment = false;
  bool block_comment = false;
  int block_comment_depth = 0;
  const auto Append = [&](char c) {
    current.push_back(c);
    if (!std::isspace(static_cast<unsigned char>(c))) {
      meaningful = current.size();
    }
  };
  const auto FlushCurrent = [&](size_t segment_end) {
    current.resize(meaningful);
    const std::string_view text = Trim(current);
    if (!text.empty()) {
      if (max_statements > 0 && statements.size() >= max_statements) {
        overflowed = true;
      } else {
        const size_t start =
            segment_start + static_cast<size_t>(text.data() - current.data());
        characters += Utf8CharacterCount(
            sql.substr(counted_bytes, start - counted_bytes));
        counted_bytes = start;
        statements.push_back({std::string(text), characters + 1});
      }
    }
    current.clear();
    meaningful = 0;
    segment_start = segment_end + 1;
  };
  for (size_t i = 0; i < sql.size(); ++i) {
    const char current_char = sql[i];
    const char next = i + 1 < sql.size() ? sql[i + 1] : '\0';
    if (line_comment) {
      // Comment bytes are buffered verbatim but do not count as meaningful;
      // a trailing comment with no real content after it is dropped at
      // flush time (see `meaningful`).
      current.push_back(current_char);
      if (current_char == '\n' || current_char == '\r') {
        line_comment = false;
      }
      continue;
    }
    if (block_comment) {
      current.push_back(current_char);
      // PostgreSQL nests block comments: track depth so `/* outer /* inner */`
      // does not end the comment (and splice the rest of the message into a
      // bogus statement).
      if (current_char == '/' && next == '*') {
        ++block_comment_depth;
        ++i;
        current.push_back('*');
        continue;
      }
      if (current_char == '*' && next == '/') {
        --block_comment_depth;
        if (block_comment_depth <= 0) {
          block_comment = false;
        }
        ++i;
        current.push_back('/');
      }
      continue;
    }
    if (!single_quote && !double_quote && !backtick_quote && !dollar_quote &&
        triple_quote == '\0') {
      if (current_char == '-' && next == '-') {
        line_comment = true;
        ++i;
        current.push_back(current_char);
        current.push_back('-');
        continue;
      }
      // GoogleSQL also accepts '#' as a line comment; the frontend skips it,
      // so the statement splitter must not treat a ';' inside it as a boundary.
      if (current_char == '#') {
        line_comment = true;
        current.push_back(current_char);
        continue;
      }
      if (current_char == '/' && next == '*') {
        block_comment = true;
        block_comment_depth = 1;
        ++i;
        current.push_back(current_char);
        current.push_back('*');
        continue;
      }
      if (current_char == '$') {
        // Dollar-quoted string ($tag$...$tag$, tag optional): a ';' inside
        // it must not split statements.  Scan the optional identifier tag
        // and require the closing '$' of the opener; otherwise the '$' is a
        // placeholder and stays ordinary text.
        size_t j = i + 1;
        // PostgreSQL dollar-quote tags follow unquoted-identifier rules:
        // the first character cannot be a digit ($1$ is a placeholder).
        if (j < sql.size() &&
            std::isdigit(static_cast<unsigned char>(sql[j])) != 0) {
          Append(current_char);
          continue;
        }
        while (j < sql.size() &&
               (std::isalnum(static_cast<unsigned char>(sql[j])) != 0 ||
                sql[j] == '_')) {
          ++j;
        }
        if (j < sql.size() && sql[j] == '$') {
          dollar_tag = std::string(sql.substr(i, j - i + 1));
          dollar_quote = true;
          for (const char tag_char : dollar_tag) {
            Append(tag_char);
          }
          i = j;
          continue;
        }
      }
    }
    if (dollar_quote) {
      if (sql.substr(i, dollar_tag.size()) == dollar_tag) {
        for (const char tag_char : dollar_tag) {
          Append(tag_char);
        }
        i += dollar_tag.size() - 1;
        dollar_quote = false;
        continue;
      }
      Append(current_char);
      continue;
    }
    if (triple_quote != '\0') {
      // In GoogleSQL, even raw triple-quoted strings (r'''...''', r"""...""")
      // treat a backslash as escaping the immediately following character so
      // \' / \" does not close the literal and \\ escapes the backslash.
      if (current_char == '\\' && i + 1 < sql.size()) {
        Append(current_char);
        ++i;
        Append(sql[i]);
        continue;
      }
      if (current_char == triple_quote && i + 2 < sql.size() &&
          sql[i + 1] == triple_quote && sql[i + 2] == triple_quote) {
        Append(current_char);
        Append(sql[i + 1]);
        Append(sql[i + 2]);
        i += 2;
        triple_quote = '\0';
        continue;
      }
      Append(current_char);
      continue;
    }
    // Backslash escapes the next character inside a quoted string (including
    // GoogleSQL raw strings r'...' / r"...", where \' / \" does not close the
    // literal and \\ escapes the backslash): swallowing the pair here keeps
    // `SELECT 'It\'s'; SELECT 2;` in two statements and prevents a `;`
    // inside a string from splitting statements.  GoogleSQL double quotes
    // are STRINGS too, so `"` must escape there as well -- restricting this
    // to single quotes left the splitter "inside" a string after `"a\""`
    // and silently merged every following statement into one parse error.
    if ((single_quote || double_quote || backtick_quote) &&
        current_char == '\\' && i + 1 < sql.size()) {
      Append(current_char);
      ++i;
      Append(sql[i]);
      continue;
    }
    if (!double_quote && !backtick_quote && current_char == '\'') {
      if (!single_quote && IsTripleQuoteStart(sql, i, '\'')) {
        triple_quote = '\'';
        Append(current_char);
        Append(sql[i + 1]);
        Append(sql[i + 2]);
        i += 2;
        continue;
      }
      if (single_quote && next == '\'') {
        ++i;
        Append(current_char);
        Append(next);
        continue;
      }
      single_quote = !single_quote;
      Append(current_char);
      continue;
    }
    if (!single_quote && !backtick_quote && current_char == '"') {
      if (!double_quote && IsTripleQuoteStart(sql, i, '"')) {
        triple_quote = '"';
        Append(current_char);
        Append(sql[i + 1]);
        Append(sql[i + 2]);
        i += 2;
        continue;
      }
      if (double_quote && next == '"') {
        ++i;
        Append(current_char);
        Append(next);
        continue;
      }
      double_quote = !double_quote;
      Append(current_char);
      continue;
    }
    if (!single_quote && !double_quote && current_char == '`') {
      backtick_quote = !backtick_quote;
      Append(current_char);
      continue;
    }
    if (current_char == ';' && !single_quote && !double_quote &&
        !backtick_quote) {
      FlushCurrent(i);
      continue;
    }
    Append(current_char);
  }
  if (block_comment) {
    return StatusError(StatusCode::kInvalidArgument, "unterminated /* comment");
  }
  FlushCurrent(sql.size());
  if (overflowed) {
    return StatusError(StatusCode::kInvalidArgument,
                       "too many SQL statements in one message (limit " +
                           std::to_string(max_statements) + ")");
  }
  return statements;
}

StatusOr<std::vector<std::string>> SplitSqlStatements(std::string_view sql,
                                                      size_t max_statements) {
  ASSIGN_OR_RETURN(std::vector<SqlStatement>, with_positions,
                   SplitSqlStatementsWithPositions(sql, max_statements));
  std::vector<std::string> statements;
  statements.reserve(with_positions.size());
  for (SqlStatement& statement : with_positions) {
    statements.push_back(std::move(statement.text));
  }
  return statements;
}

namespace {

void SecureZeroBytes(void* ptr, size_t len) noexcept {
  auto* volatile p = static_cast<volatile uint8_t*>(ptr);
  for (size_t i = 0; i < len; ++i) {
    p[i] = 0;
  }
}

class Sha256State {
 public:
  Sha256State() noexcept { Reset(); }

  void Reset() noexcept {
    h_ = {0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
          0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U};
    total_bytes_ = 0;
    buf_used_ = 0;
  }

  void Update(const uint8_t* data, size_t len) noexcept {
    if (len == 0) {
      return;
    }
    total_bytes_ += static_cast<uint64_t>(len);
    size_t offset = 0;
    if (buf_used_ > 0) {
      const size_t take = std::min(len, size_t{64} - buf_used_);
      std::memcpy(buf_.data() + buf_used_, data, take);
      buf_used_ += take;
      offset += take;
      if (buf_used_ == 64) {
        Compress(buf_.data());
        buf_used_ = 0;
      }
    }
    while (offset + 64 <= len) {
      Compress(data + offset);
      offset += 64;
    }
    if (offset < len) {
      const size_t rem = len - offset;
      std::memcpy(buf_.data(), data + offset, rem);
      buf_used_ = rem;
    }
  }

  void Update(std::string_view sv) noexcept {
    Update(reinterpret_cast<const uint8_t*>(sv.data()), sv.size());
  }

  void Update(std::span<const uint8_t> sp) noexcept {
    Update(sp.data(), sp.size());
  }

  std::array<uint8_t, 32> Final() noexcept {
    const uint64_t bit_len = total_bytes_ << 3U;
    buf_[buf_used_++] = 0x80U;
    if (buf_used_ > 56) {
      while (buf_used_ < 64) {
        buf_[buf_used_++] = 0;
      }
      Compress(buf_.data());
      buf_used_ = 0;
    }
    while (buf_used_ < 56) {
      buf_[buf_used_++] = 0;
    }
    for (int shift = 56; shift >= 0; shift -= 8) {
      buf_[buf_used_++] = static_cast<uint8_t>((bit_len >> shift) & 0xffU);
    }
    Compress(buf_.data());
    std::array<uint8_t, 32> out{};
    for (size_t i = 0; i < 8; ++i) {
      out[i * 4 + 0] = static_cast<uint8_t>((h_[i] >> 24U) & 0xffU);
      out[i * 4 + 1] = static_cast<uint8_t>((h_[i] >> 16U) & 0xffU);
      out[i * 4 + 2] = static_cast<uint8_t>((h_[i] >> 8U) & 0xffU);
      out[i * 4 + 3] = static_cast<uint8_t>(h_[i] & 0xffU);
    }
    SecureZeroBytes(buf_.data(), buf_.size());
    return out;
  }

 private:
  void Compress(const uint8_t block[64]) noexcept {
    static constexpr std::array<uint32_t, 64> kK = {
        0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U, 0x3956c25bU,
        0x59f111f1U, 0x923f82a4U, 0xab1c5ed5U, 0xd807aa98U, 0x12835b01U,
        0x243185beU, 0x550c7dc3U, 0x72be5d74U, 0x80deb1feU, 0x9bdc06a7U,
        0xc19bf174U, 0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU,
        0x2de92c6fU, 0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU, 0x983e5152U,
        0xa831c66dU, 0xb00327c8U, 0xbf597fc7U, 0xc6e00bf3U, 0xd5a79147U,
        0x06ca6351U, 0x14292967U, 0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU,
        0x53380d13U, 0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U,
        0xa2bfe8a1U, 0xa81a664bU, 0xc24b8b70U, 0xc76c51a3U, 0xd192e819U,
        0xd6990624U, 0xf40e3585U, 0x106aa070U, 0x19a4c116U, 0x1e376c08U,
        0x2748774cU, 0x34b0bcb5U, 0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU,
        0x682e6ff3U, 0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U,
        0x90befffaU, 0xa4506cebU, 0xbef9a3f7U, 0xc67178f2U};
    std::array<uint32_t, 64> w{};
    for (size_t i = 0; i < 16; ++i) {
      w[i] = (static_cast<uint32_t>(block[i * 4 + 0]) << 24U) |
             (static_cast<uint32_t>(block[i * 4 + 1]) << 16U) |
             (static_cast<uint32_t>(block[i * 4 + 2]) << 8U) |
             static_cast<uint32_t>(block[i * 4 + 3]);
    }
    for (size_t i = 16; i < 64; ++i) {
      const uint32_t s0 = std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^
                          (w[i - 15] >> 3U);
      const uint32_t s1 =
          std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10U);
      w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    uint32_t a = h_[0];
    uint32_t b = h_[1];
    uint32_t c = h_[2];
    uint32_t d = h_[3];
    uint32_t e = h_[4];
    uint32_t f = h_[5];
    uint32_t g = h_[6];
    uint32_t h = h_[7];
    for (size_t i = 0; i < 64; ++i) {
      const uint32_t s1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
      const uint32_t ch = (e & f) ^ ((~e) & g);
      const uint32_t temp1 = h + s1 + ch + kK[i] + w[i];
      const uint32_t s0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
      const uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
      const uint32_t temp2 = s0 + maj;
      h = g;
      g = f;
      f = e;
      e = d + temp1;
      d = c;
      c = b;
      b = a;
      a = temp1 + temp2;
    }
    h_[0] += a;
    h_[1] += b;
    h_[2] += c;
    h_[3] += d;
    h_[4] += e;
    h_[5] += f;
    h_[6] += g;
    h_[7] += h;
    SecureZeroBytes(w.data(), sizeof(w));
  }

  std::array<uint32_t, 8> h_{};
  std::array<uint8_t, 64> buf_{};
  uint64_t total_bytes_{0};
  size_t buf_used_{0};
};

class HmacSha256Midstate {
 public:
  explicit HmacSha256Midstate(std::span<const uint8_t> key) noexcept {
    std::array<uint8_t, 64> padded{};
    if (key.size() > padded.size()) {
      Sha256State key_hash;
      key_hash.Update(key);
      const std::array<uint8_t, 32> digest = key_hash.Final();
      std::memcpy(padded.data(), digest.data(), digest.size());
    } else if (!key.empty()) {
      std::memcpy(padded.data(), key.data(), key.size());
    }
    std::array<uint8_t, 64> ipad{};
    std::array<uint8_t, 64> opad{};
    for (size_t i = 0; i < 64; ++i) {
      ipad[i] = padded[i] ^ 0x36U;
      opad[i] = padded[i] ^ 0x5cU;
    }
    ipad_base_.Update(ipad);
    opad_base_.Update(opad);
    SecureZeroBytes(padded.data(), padded.size());
    SecureZeroBytes(ipad.data(), ipad.size());
    SecureZeroBytes(opad.data(), opad.size());
  }

  ~HmacSha256Midstate() noexcept {
    SecureZeroBytes(&ipad_base_, sizeof(ipad_base_));
    SecureZeroBytes(&opad_base_, sizeof(opad_base_));
  }

  std::array<uint8_t, 32> Compute(std::span<const uint8_t> msg) const noexcept {
    Sha256State inner = ipad_base_;
    inner.Update(msg);
    std::array<uint8_t, 32> inner_hash = inner.Final();
    Sha256State outer = opad_base_;
    outer.Update(inner_hash);
    SecureZeroBytes(inner_hash.data(), inner_hash.size());
    return outer.Final();
  }

  std::array<uint8_t, 32> ComputeWithCounter1(
      std::span<const uint8_t> salt) const noexcept {
    static constexpr std::array<uint8_t, 4> kCounter1 = {0, 0, 0, 1};
    Sha256State inner = ipad_base_;
    inner.Update(salt);
    inner.Update(kCounter1);
    std::array<uint8_t, 32> inner_hash = inner.Final();
    Sha256State outer = opad_base_;
    outer.Update(inner_hash);
    SecureZeroBytes(inner_hash.data(), inner_hash.size());
    return outer.Final();
  }

 private:
  Sha256State ipad_base_;
  Sha256State opad_base_;
};

std::string_view BytesView(std::span<const uint8_t> bytes) noexcept {
  return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

std::span<const uint8_t> AsByteSpan(std::string_view sv) noexcept {
  return {reinterpret_cast<const uint8_t*>(sv.data()), sv.size()};
}

bool IsValidScramNonce(std::string_view nonce) noexcept {
  if (nonce.empty() || nonce.size() > 256) {
    return false;
  }
  for (const unsigned char ch : nonce) {
    if (ch < 0x21U || ch > 0x7eU || ch == ',') {
      return false;
    }
  }
  return true;
}

}  // namespace

std::array<uint8_t, 32> Sha256(std::string_view data) noexcept {
  Sha256State state;
  state.Update(data);
  return state.Final();
}

std::array<uint8_t, 32> HmacSha256(std::string_view key,
                                   std::string_view data) noexcept {
  const HmacSha256Midstate mac(AsByteSpan(key));
  return mac.Compute(AsByteSpan(data));
}

std::array<uint8_t, 32> Pbkdf2HmacSha256(std::string_view password,
                                         std::span<const uint8_t> salt,
                                         uint32_t iterations) noexcept {
  if (iterations == 0) {
    return {};
  }
  const HmacSha256Midstate prf(AsByteSpan(password));
  std::array<uint8_t, 32> u = prf.ComputeWithCounter1(salt);
  std::array<uint8_t, 32> acc = u;
  for (uint32_t i = 1; i < iterations; ++i) {
    u = prf.Compute(u);
    for (size_t j = 0; j < acc.size(); ++j) {
      acc[j] ^= u[j];
    }
  }
  SecureZeroBytes(u.data(), u.size());
  return acc;
}

std::string Base64Encode(std::span<const uint8_t> data) {
  static constexpr char kAlphabet[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve(((data.size() + 2U) / 3U) * 4U);
  for (size_t i = 0; i < data.size(); i += 3) {
    const uint32_t b0 = data[i];
    const uint32_t b1 = (i + 1 < data.size()) ? data[i + 1] : 0U;
    const uint32_t b2 = (i + 2 < data.size()) ? data[i + 2] : 0U;
    const uint32_t triple = (b0 << 16U) | (b1 << 8U) | b2;
    out.push_back(kAlphabet[(triple >> 18U) & 0x3fU]);
    out.push_back(kAlphabet[(triple >> 12U) & 0x3fU]);
    out.push_back((i + 1 < data.size()) ? kAlphabet[(triple >> 6U) & 0x3fU]
                                        : '=');
    out.push_back((i + 2 < data.size()) ? kAlphabet[triple & 0x3fU] : '=');
  }
  return out;
}

std::optional<std::vector<uint8_t>> Base64Decode(std::string_view encoded) {
  if (encoded.empty()) {
    return std::vector<uint8_t>{};
  }
  if ((encoded.size() % 4U) != 0U) {
    return std::nullopt;
  }
  auto decode_char = [](unsigned char ch) noexcept -> int {
    if (ch >= 'A' && ch <= 'Z') {
      return ch - 'A';
    }
    if (ch >= 'a' && ch <= 'z') {
      return ch - 'a' + 26;
    }
    if (ch >= '0' && ch <= '9') {
      return ch - '0' + 52;
    }
    if (ch == '+') {
      return 62;
    }
    if (ch == '/') {
      return 63;
    }
    return -1;
  };
  size_t pad = 0;
  if (encoded.back() == '=') {
    ++pad;
    if (encoded[encoded.size() - 2] == '=') {
      ++pad;
    }
  }
  std::vector<uint8_t> out;
  out.reserve((encoded.size() / 4U) * 3U - pad);
  for (size_t i = 0; i < encoded.size(); i += 4) {
    const int v0 = decode_char(static_cast<unsigned char>(encoded[i]));
    const int v1 = decode_char(static_cast<unsigned char>(encoded[i + 1]));
    if (v0 < 0 || v1 < 0) {
      return std::nullopt;
    }
    const bool last_block = (i + 4 == encoded.size());
    const unsigned char c2 = static_cast<unsigned char>(encoded[i + 2]);
    const unsigned char c3 = static_cast<unsigned char>(encoded[i + 3]);
    if (c2 == '=') {
      if (!last_block || c3 != '=' || (v1 & 0x0f) != 0) {
        return std::nullopt;
      }
      out.push_back(static_cast<uint8_t>((v0 << 2) | (v1 >> 4)));
      break;
    }
    const int v2 = decode_char(c2);
    if (v2 < 0) {
      return std::nullopt;
    }
    if (c3 == '=') {
      if (!last_block || (v2 & 0x03) != 0) {
        return std::nullopt;
      }
      const uint32_t triple = (static_cast<uint32_t>(v0) << 18U) |
                              (static_cast<uint32_t>(v1) << 12U) |
                              (static_cast<uint32_t>(v2) << 6U);
      out.push_back(static_cast<uint8_t>((triple >> 16U) & 0xffU));
      out.push_back(static_cast<uint8_t>((triple >> 8U) & 0xffU));
      break;
    }
    const int v3 = decode_char(c3);
    if (v3 < 0) {
      return std::nullopt;
    }
    const uint32_t triple = (static_cast<uint32_t>(v0) << 18U) |
                            (static_cast<uint32_t>(v1) << 12U) |
                            (static_cast<uint32_t>(v2) << 6U) |
                            static_cast<uint32_t>(v3);
    out.push_back(static_cast<uint8_t>((triple >> 16U) & 0xffU));
    out.push_back(static_cast<uint8_t>((triple >> 8U) & 0xffU));
    out.push_back(static_cast<uint8_t>(triple & 0xffU));
  }
  return out;
}

bool ConstantTimeBytesEqual(std::string_view a, std::string_view b) noexcept {
  volatile uint8_t diff = (a.size() == b.size()) ? 0U : 1U;
  const size_t min_len = std::min(a.size(), b.size());
  for (size_t i = 0; i < min_len; ++i) {
    diff = static_cast<uint8_t>(diff | static_cast<uint8_t>(a[i] ^ b[i]));
  }
  return diff == 0U && a.size() == b.size();
}

StatusOr<std::string> ScramSha256Session::HandleClientFirst(
    std::string_view sasl_initial_payload, std::string_view server_nonce_b64,
    std::span<const uint8_t> salt, uint32_t iterations) {
  initialized_ = false;
  if (iterations == 0 || salt.empty() || !IsValidScramNonce(server_nonce_b64)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid SCRAM server parameters");
  }
  const size_t nul = sasl_initial_payload.find('\0');
  if (nul == std::string_view::npos || nul + 5 > sasl_initial_payload.size()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid SASLInitialResponse message");
  }
  const std::string_view mechanism = sasl_initial_payload.substr(0, nul);
  if (mechanism != "SCRAM-SHA-256") {
    return StatusError(StatusCode::kNotImplemented,
                       "unsupported SASL mechanism");
  }
  ASSIGN_OR_RETURN(uint32_t, client_len_raw,
                   ReadUint32(sasl_initial_payload, nul + 1));
  const auto client_len = std::bit_cast<int32_t>(client_len_raw);
  if (client_len < 0 || sasl_initial_payload.size() !=
                            nul + 5 + static_cast<size_t>(client_len)) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid SASLInitialResponse client data length");
  }
  const std::string_view client_first =
      sasl_initial_payload.substr(nul + 5, static_cast<size_t>(client_len));
  if (client_first.find('\0') != std::string_view::npos) {
    return StatusError(StatusCode::kInvalidArgument,
                       "invalid NUL in SCRAM client-first-message");
  }
  if (!client_first.starts_with("n,,") && !client_first.starts_with("y,,")) {
    return StatusError(StatusCode::kInvalidArgument,
                       "unsupported SCRAM GS2 header or channel binding");
  }
  const std::string_view gs2 = client_first.substr(0, 3);
  const std::string_view bare = client_first.substr(3);
  if (bare.empty()) {
    return StatusError(StatusCode::kInvalidArgument,
                       "empty SCRAM client-first-message-bare");
  }
  bool seen_n = false;
  bool seen_r = false;
  std::string_view client_nonce;
  size_t pos = 0;
  while (pos <= bare.size()) {
    const size_t comma = bare.find(',', pos);
    const std::string_view attr = comma == std::string_view::npos
                                      ? bare.substr(pos)
                                      : bare.substr(pos, comma - pos);
    if (attr.size() < 2 || attr[1] != '=') {
      return StatusError(StatusCode::kInvalidArgument,
                         "malformed SCRAM attribute");
    }
    const char key = attr[0];
    const std::string_view val = attr.substr(2);
    if (key == 'm') {
      return StatusError(StatusCode::kInvalidArgument,
                         "unsupported mandatory SCRAM extension");
    }
    if (key == 'n') {
      if (seen_n || seen_r) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid SCRAM attribute ordering");
      }
      seen_n = true;
    } else if (key == 'r') {
      if (!seen_n || seen_r || !IsValidScramNonce(val)) {
        return StatusError(StatusCode::kInvalidArgument,
                           "invalid SCRAM client nonce");
      }
      seen_r = true;
      client_nonce = val;
    }
    if (comma == std::string_view::npos) {
      break;
    }
    pos = comma + 1;
  }
  if (!seen_n || !seen_r) {
    return StatusError(StatusCode::kInvalidArgument,
                       "missing required SCRAM client-first attributes");
  }
  gs2_header_ = std::string(gs2);
  client_first_bare_ = std::string(bare);
  combined_nonce_ = std::string(client_nonce);
  combined_nonce_.append(server_nonce_b64);
  salt_.assign(salt.begin(), salt.end());
  iterations_ = iterations;
  server_first_message_ = "r=" + combined_nonce_ + ",s=" + Base64Encode(salt_) +
                          ",i=" + std::to_string(iterations_);
  initialized_ = true;
  return server_first_message_;
}

ScramSha256Session::VerifyResult ScramSha256Session::VerifyClientFinal(
    std::string_view client_final_message, std::string_view expected_password) {
  if (!initialized_) {
    return {VerifyStatus::kProtocolError,
            "SCRAM session is not awaiting final message"};
  }
  initialized_ = false;
  if (client_final_message.empty() ||
      client_final_message.find('\0') != std::string_view::npos) {
    return {VerifyStatus::kProtocolError, "invalid SCRAM client-final-message"};
  }
  const size_t proof_sep = client_final_message.rfind(",p=");
  if (proof_sep == std::string_view::npos || proof_sep == 0) {
    return {VerifyStatus::kProtocolError, "missing SCRAM client proof"};
  }
  const std::string_view without_proof =
      client_final_message.substr(0, proof_sep);
  const std::string_view proof_b64 = client_final_message.substr(proof_sep + 3);
  if (proof_b64.empty() || proof_b64.find(',') != std::string_view::npos) {
    return {VerifyStatus::kProtocolError, "malformed SCRAM client proof"};
  }
  bool seen_c = false;
  bool seen_r = false;
  std::string_view cb_b64;
  std::string_view nonce;
  size_t pos = 0;
  while (pos <= without_proof.size()) {
    const size_t comma = without_proof.find(',', pos);
    const std::string_view attr = comma == std::string_view::npos
                                      ? without_proof.substr(pos)
                                      : without_proof.substr(pos, comma - pos);
    if (attr.size() < 2 || attr[1] != '=') {
      return {VerifyStatus::kProtocolError,
              "malformed SCRAM client-final attribute"};
    }
    const char key = attr[0];
    const std::string_view val = attr.substr(2);
    if (key == 'm') {
      return {VerifyStatus::kProtocolError,
              "unsupported mandatory SCRAM extension"};
    }
    if (key == 'c') {
      if (seen_c || seen_r) {
        return {VerifyStatus::kProtocolError,
                "invalid SCRAM client-final ordering"};
      }
      seen_c = true;
      cb_b64 = val;
    } else if (key == 'r') {
      if (!seen_c || seen_r) {
        return {VerifyStatus::kProtocolError,
                "invalid SCRAM client-final ordering"};
      }
      seen_r = true;
      nonce = val;
    }
    if (comma == std::string_view::npos) {
      break;
    }
    pos = comma + 1;
  }
  if (!seen_c || !seen_r) {
    return {VerifyStatus::kProtocolError,
            "missing SCRAM channel-binding or nonce"};
  }
  const std::optional<std::vector<uint8_t>> decoded_cb = Base64Decode(cb_b64);
  if (!decoded_cb.has_value()) {
    return {VerifyStatus::kProtocolError,
            "invalid SCRAM channel-binding base64"};
  }
  const std::optional<std::vector<uint8_t>> decoded_proof =
      Base64Decode(proof_b64);
  if (!decoded_proof.has_value()) {
    return {VerifyStatus::kProtocolError, "invalid SCRAM proof base64"};
  }
  if (!ConstantTimeBytesEqual(BytesView(*decoded_cb), gs2_header_) ||
      !ConstantTimeBytesEqual(nonce, combined_nonce_) ||
      decoded_proof->size() != 32U) {
    return {VerifyStatus::kAuthFailed, "password authentication failed"};
  }
  std::array<uint8_t, 32> salted_password =
      Pbkdf2HmacSha256(expected_password, salt_, iterations_);
  std::array<uint8_t, 32> client_key =
      HmacSha256(BytesView(salted_password), "Client Key");
  std::array<uint8_t, 32> stored_key = Sha256(BytesView(client_key));
  std::string auth_message;
  auth_message.reserve(client_first_bare_.size() +
                       server_first_message_.size() + without_proof.size() + 2);
  auth_message.append(client_first_bare_);
  auth_message.push_back(',');
  auth_message.append(server_first_message_);
  auth_message.push_back(',');
  auth_message.append(without_proof);
  std::array<uint8_t, 32> client_signature =
      HmacSha256(BytesView(stored_key), auth_message);
  std::array<uint8_t, 32> recovered_client_key{};
  for (size_t i = 0; i < 32; ++i) {
    recovered_client_key[i] = (*decoded_proof)[i] ^ client_signature[i];
  }
  std::array<uint8_t, 32> recovered_stored_key =
      Sha256(BytesView(recovered_client_key));
  const bool proof_ok = ConstantTimeBytesEqual(BytesView(recovered_stored_key),
                                               BytesView(stored_key));
  std::string server_final;
  if (proof_ok) {
    std::array<uint8_t, 32> server_key =
        HmacSha256(BytesView(salted_password), "Server Key");
    const std::array<uint8_t, 32> server_signature =
        HmacSha256(BytesView(server_key), auth_message);
    server_final = "v=" + Base64Encode(server_signature);
    SecureZeroBytes(server_key.data(), server_key.size());
  }
  SecureZeroBytes(salted_password.data(), salted_password.size());
  SecureZeroBytes(client_key.data(), client_key.size());
  SecureZeroBytes(stored_key.data(), stored_key.size());
  SecureZeroBytes(client_signature.data(), client_signature.size());
  SecureZeroBytes(recovered_client_key.data(), recovered_client_key.size());
  SecureZeroBytes(recovered_stored_key.data(), recovered_stored_key.size());
  if (!auth_message.empty()) {
    SecureZeroBytes(auth_message.data(), auth_message.size());
  }
  if (!proof_ok) {
    return {VerifyStatus::kAuthFailed, "password authentication failed"};
  }
  return {VerifyStatus::kOk, std::move(server_final)};
}

}  // namespace tinylamb::pgwire
