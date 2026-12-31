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
#include <initializer_list>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/log_message.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "server/sql_scanner.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb::pgwire {
namespace {

template <typename T>
constexpr auto kMax = std::numeric_limits<T>::max();
template <typename T>
constexpr auto kMin = std::numeric_limits<T>::min();

constexpr size_t kMaxPgPayloadBytes = static_cast<size_t>(kMax<uint32_t>) - 4U;
constexpr int64_t kPgDateEpochOffsetDays = 10957;  // 2000-01-01 - 1970-01-01.
constexpr int64_t kPgEpochOffsetSeconds =
    kPgDateEpochOffsetDays * kSecondsPerDay;
constexpr int64_t kMicrosPerSecond = 1'000'000;
constexpr int64_t kNanosPerMicro = 1'000;
constexpr const char* kCellTooBig =
    "PostgreSQL DataRow cell exceeds uint32 length";
constexpr const char* kBinCellTooBig =
    "PostgreSQL binary DataRow cell exceeds uint32 length";

Status InvalidArg(std::string m) {
  return StatusError(StatusCode::kInvalidArgument, std::move(m));
}
Status TooBig(std::string m) {
  return StatusError(StatusCode::kTooBigData, std::move(m));
}
Status InfinityErr(std::string m) {
  return StatusError(StatusCode::kIsInfinity, std::move(m));
}
void SetSql(std::string* out, std::string_view s) {
  if (out != nullptr) {
    *out = s;
  }
}
template <typename Fn>
void SetSqlLazy(std::string* out, Fn&& fn) {
  if (out != nullptr) {
    *out = fn();
  }
}

bool IsDigitChar(char c) noexcept {
  return std::isdigit(static_cast<unsigned char>(c)) != 0;
}

template <typename Uint>
constexpr Uint LoadBe(const char* src) noexcept {
  uint64_t val = 0;
  for (size_t i = 0; i < sizeof(Uint); ++i) {
    val = (val << 8U) | static_cast<unsigned char>(src[i]);
  }
  return static_cast<Uint>(val);
}
template <typename Uint>
StatusOr<Uint> ReadBe(std::string_view b, size_t off) {
  return (off > b.size() || b.size() - off < sizeof(Uint))
             ? StatusOr<Uint>(
                   Status(Status::kCorrupt, "short PostgreSQL protocol field"))
             : StatusOr<Uint>(LoadBe<Uint>(b.data() + off));
}
template <typename Uint>
StatusOr<Uint> TakeBe(std::string_view b, size_t* cur) {
  ASSIGN_OR_RETURN(Uint, val, ReadBe<Uint>(b, *cur));
  *cur += sizeof(Uint);
  return val;
}
template <typename Uint>
constexpr void WriteBe(char* dst, Uint v) noexcept {
  for (size_t i = 0; i < sizeof(Uint); ++i) {
    dst[i] = static_cast<char>((v >> ((sizeof(Uint) - 1U - i) * 8U)) & 0xffU);
  }
}
template <typename Uint>
void AppendBe(std::string* out, Uint v) {
  const size_t pos = out->size();
  out->resize(pos + sizeof(Uint));
  WriteBe<Uint>(out->data() + pos, v);
}
void AppendSanitizedBytes(std::string* out, std::string_view sv) {
  const size_t pos = out->size();
  out->append(sv);
  if (sv.find('\0') != std::string_view::npos) {
    std::replace(out->begin() + static_cast<std::ptrdiff_t>(pos), out->end(),
                 '\0', ' ');
  }
}
void AppendSanitizedCString(std::string* out, std::string_view sv) {
  AppendSanitizedBytes(out, sv);
  out->push_back('\0');
}
std::string SanitizeField(std::string_view sv) {
  std::string res;
  res.reserve(sv.size());
  AppendSanitizedBytes(&res, sv);
  return res;
}
size_t BeginFrame(std::string* out, char type) {
  const size_t start = out->size();
  out->push_back(type);
  AppendBe<uint32_t>(out, 0);
  return start;
}
Status FinishFrame(std::string* out, size_t start, std::string_view err_msg) {
  const size_t len = out->size() - (start + 1);
  if (len > kMax<uint32_t>) {
    out->resize(start);
    return TooBig(std::string(err_msg));
  }
  WriteBe<uint32_t>(out->data() + start + 1, static_cast<uint32_t>(len));
  return Status::kSuccess;
}
StatusOr<std::string> TryMessage(char type, std::string_view payload) {
  if (payload.size() > kMaxPgPayloadBytes) {
    return TooBig("PostgreSQL wire message payload exceeds uint32 length");
  }
  std::string res;
  res.reserve(payload.size() + 5);
  res.push_back(type);
  AppendBe<uint32_t>(&res, static_cast<uint32_t>(payload.size() + 4));
  res.append(payload);
  return res;
}
std::string UnwrapOrCheck(StatusOr<std::string> res) {
  CHECK_MSG(res.HasValue(), res.GetStatus().GetMessage());
  return res.MoveValue();
}
std::string Message(char type, std::string_view payload) {
  return UnwrapOrCheck(TryMessage(type, payload));
}
std::string AuthFrame(uint32_t code, std::string_view extra = {}) {
  std::string p;
  p.reserve(4 + extra.size());
  AppendBe<uint32_t>(&p, code);
  p.append(extra);
  return Message('R', p);
}

struct PgOidMeta {
  constexpr PgOidMeta(uint32_t o, int16_t l, bool n) noexcept
      : oid(o), length(l), is_numeric(n) {}
  uint32_t oid;
  int16_t length;
  bool is_numeric;
};

constexpr std::array<PgOidMeta, 19> kPgOids = {{
    {kPgBoolTypeOid, 1, false},
    {17, -1, false},
    {20, 8, true},
    {21, 2, true},
    {23, 4, true},
    {25, -1, false},
    {114, -1, false},
    {700, 4, true},
    {701, 8, true},
    {1042, -1, false},
    {1043, -1, false},
    {1082, 4, false},
    {kPgTimeTypeOid, 8, false},
    {kPgTimestampTypeOid, 8, false},
    {kPgTimestamptzTypeOid, 8, false},
    {kPgIntervalTypeOid, 16, false},
    {kPgNumericTypeOid, -1, true},
    {3802, -1, false},
    {kPgVectorTypeOid, -1, false},
}};

constexpr const PgOidMeta* FindPgOidMeta(uint32_t oid) noexcept {
  for (const auto& e : kPgOids) {
    if (e.oid == oid) {
      return &e;
    }
  }
  return nullptr;
}

bool IsNumericPgOid(uint32_t oid) noexcept {
  const PgOidMeta* m = FindPgOidMeta(oid);
  return m != nullptr && m->is_numeric;
}

bool EqAnyIdent(std::string_view n,
                std::initializer_list<std::string_view> ks) {
  return std::ranges::any_of(
      ks, [&](std::string_view k) { return IdentifierEquals(n, k); });
}

uint32_t SqlTypeNameToPgOid(std::string_view n) noexcept {
  return EqAnyIdent(n, {"INT64", "BIGINT", "INT8", "INT"})       ? 20U
         : EqAnyIdent(n, {"INT32", "INTEGER", "INT4"})           ? 23U
         : EqAnyIdent(n, {"INT16", "SMALLINT", "INT2"})          ? 21U
         : EqAnyIdent(n, {"FLOAT64", "DOUBLE"})                  ? 701U
         : EqAnyIdent(n, {"FLOAT32", "FLOAT", "REAL", "FLOAT4"}) ? 700U
         : EqAnyIdent(n, {"BOOL", "BOOLEAN"})          ? kPgBoolTypeOid
         : IdentifierEquals(n, "DATE")                 ? 1082U
         : IdentifierEquals(n, "TIME")                 ? kPgTimeTypeOid
         : IdentifierEquals(n, "DATETIME")             ? kPgTimestampTypeOid
         : EqAnyIdent(n, {"TIMESTAMP", "TIMESTAMPTZ"}) ? kPgTimestamptzTypeOid
         : IdentifierEquals(n, "INTERVAL")             ? kPgIntervalTypeOid
         : EqAnyIdent(n, {"NUMERIC", "BIGNUMERIC", "DECIMAL", "BIGDECIMAL"})
             ? kPgNumericTypeOid
         : EqAnyIdent(n, {"BYTES", "BYTEA"}) ? 17U
         : EqAnyIdent(
               n, {"STRING", "TEXT", "VARCHAR", "CHAR", "CHARACTER", "BPCHAR"})
             ? 25U
         : IdentifierEquals(n, "VECTOR") ? kPgVectorTypeOid
                                         : 0U;
}

uint16_t ResolveColumnFormat(const std::vector<uint16_t>& fmts,
                             size_t col) noexcept {
  return fmts.empty()       ? uint16_t{0}
         : fmts.size() == 1 ? fmts[0]
                            : (col < fmts.size() ? fmts[col] : uint16_t{0});
}

template <typename FloatT>
const char* SpecialFloatText(FloatT v) noexcept {
  return std::isnan(v)                                   ? "NaN"
         : v == std::numeric_limits<FloatT>::infinity()  ? "Infinity"
         : v == -std::numeric_limits<FloatT>::infinity() ? "-Infinity"
                                                         : nullptr;
}

template <typename FloatT>
std::string FormatPgFloatText(FloatT v) {
  if (const char* sp = SpecialFloatText(v)) {
    return sp;
  }
  if constexpr (std::is_same_v<FloatT, float>) {
    std::array<char, 32> buf{};
    if (const auto r = std::to_chars(buf.data(), buf.data() + buf.size(), v);
        r.ec == std::errc{}) {
      return {buf.data(), static_cast<size_t>(r.ptr - buf.data())};
    }
  }
  return FormatDoubleShortest(static_cast<double>(v));
}

Status AppendSizedPayload(std::string* out, std::string_view sv,
                          const char* err_msg) {
  if (sv.size() > kMax<uint32_t>) {
    return TooBig(err_msg);
  }
  AppendBe<uint32_t>(out, static_cast<uint32_t>(sv.size()));
  out->append(sv);
  return Status::kSuccess;
}

Status AppendSanitizedTextCell(std::string* out, std::string_view sv) {
  if (sv.size() > kMax<uint32_t>) {
    return TooBig(kCellTooBig);
  }
  AppendBe<uint32_t>(out, static_cast<uint32_t>(sv.size()));
  AppendSanitizedBytes(out, sv);
  return Status::kSuccess;
}

template <typename Uint>
void AppendBinaryCell(std::string* out, Uint val) {
  std::array<char, 4 + sizeof(Uint)> cell{};
  WriteBe<uint32_t>(cell.data(), static_cast<uint32_t>(sizeof(Uint)));
  WriteBe<Uint>(cell.data() + 4, val);
  out->append(cell.data(), cell.size());
}

template <typename FloatT>
bool TryAppendFloatTextCell(std::string* out, FloatT v,
                            std::array<char, 64>* buf) {
  if (const char* sp = SpecialFloatText(v)) {
    const std::string_view sv(sp);
    AppendBe<uint32_t>(out, static_cast<uint32_t>(sv.size()));
    out->append(sv);
    return true;
  }
  const auto res = std::to_chars(buf->data(), buf->data() + buf->size(), v);
  if (res.ec != std::errc{}) {
    return false;
  }
  const auto len = static_cast<uint32_t>(res.ptr - buf->data());
  AppendBe<uint32_t>(out, len);
  out->append(buf->data(), len);
  return true;
}

StatusOr<int32_t> ToPgDateDays(int64_t unix_days) {
  constexpr int64_t kLo =
      static_cast<int64_t>(kMin<int32_t>) + 1 + kPgDateEpochOffsetDays;
  constexpr int64_t kHi =
      static_cast<int64_t>(kMax<int32_t>) - 1 + kPgDateEpochOffsetDays;
  if (unix_days < kLo || unix_days > kHi) {
    return InfinityErr("date exceeds PostgreSQL binary date range");
  }
  return static_cast<int32_t>(unix_days - kPgDateEpochOffsetDays);
}

// Converts a normalized TimestampValue (nanos in [0, 1e9)) to PostgreSQL binary
// microseconds since 2000-01-01 00:00:00. Sub-microsecond nanoseconds are
// floored (truncated in the fractional-second field, preserving order and
// avoiding rollover across midnight/9999-12-31, including pre-2000 instants).
// INT64_MIN/INT64_MAX are reserved for PostgreSQL -/+infinity.
StatusOr<int64_t> ToPgTimestampMicros(TimestampValue ts) {
  if (!ts.IsValid()) {
    return InfinityErr("timestamp exceeds PostgreSQL binary timestamp range");
  }
  int64_t pg_sec = 0;
  int64_t sec_usec = 0;
  int64_t pg_usec = 0;
  const int64_t sub_usec = static_cast<int64_t>(ts.nanos) / kNanosPerMicro;
  if (__builtin_sub_overflow(ts.seconds, kPgEpochOffsetSeconds, &pg_sec) ||
      __builtin_mul_overflow(pg_sec, kMicrosPerSecond, &sec_usec) ||
      __builtin_add_overflow(sec_usec, sub_usec, &pg_usec) ||
      pg_usec == kMin<int64_t> || pg_usec == kMax<int64_t>) {
    return InfinityErr("timestamp exceeds PostgreSQL binary timestamp range");
  }
  return pg_usec;
}

StatusOr<int64_t> ToPgTimeMicros(int64_t nanos) {
  if (!IsValidTimeNanos(nanos)) {
    return InfinityErr("time exceeds PostgreSQL binary time range");
  }
  return nanos / kNanosPerMicro;
}

bool NullBitmapRangeHasNull(const std::vector<uint64_t>& nulls, size_t lo,
                            size_t hi) noexcept {
  if (nulls.empty() || lo >= hi || (lo / 64) >= nulls.size()) {
    return false;
  }
  const size_t fw = lo / 64, lw = (hi - 1) / 64;
  for (size_t w = fw, end = std::min(lw + 1, nulls.size()); w < end; ++w) {
    uint64_t m = ~uint64_t{0};
    if (w == fw) {
      m &= (~uint64_t{0} << (lo % 64));
    }
    if (w == lw && (hi % 64) != 0) {
      m &= ((uint64_t{1} << (hi % 64)) - 1);
    }
    if ((nulls[w] & m) != 0) {
      return true;
    }
  }
  return false;
}

StatusOr<std::string> ReadCString(std::string_view payload, size_t* cursor) {
  const size_t nul = *cursor <= payload.size() ? payload.find('\0', *cursor)
                                               : std::string_view::npos;
  if (nul == std::string_view::npos) {
    return InvalidArg("unterminated C-string in PostgreSQL message");
  }
  std::string out(payload.substr(*cursor, nul - *cursor));
  *cursor = nul + 1;
  return out;
}

std::string FormatBytesHex(std::string_view sv, bool as_sql) {
  static constexpr std::string_view kHex = "0123456789abcdef";
  std::string out;
  out.reserve((as_sql ? 3U : 2U) + (sv.size() * (as_sql ? 4U : 2U)));
  out += (as_sql ? "b'" : "\\x");
  for (unsigned char b : sv) {
    if (as_sql) {
      out += "\\x";
    }
    out.push_back(kHex[b >> 4U]);
    out.push_back(kHex[b & 0x0FU]);
  }
  if (as_sql) {
    out.push_back('\'');
  }
  return out;
}

std::string ValueText(const Value& v, uint32_t oid = 0) {
  switch (v.type) {
    case ValueType::kNull:
      return {};
    case ValueType::kInt64:
      return oid == kPgBoolTypeOid ? (v.value.int_value != 0 ? "t" : "f")
                                   : v.AsString();
    case ValueType::kVarChar:
      return std::string(v.value.varchar_value);
    case ValueType::kBytes:
      if (v.IsVector()) {
        if (auto f = FormatVectorText(v.value.varchar_value); f.HasValue()) {
          return f.MoveValue();
        }
      }
      return FormatBytesHex(v.value.varchar_value, false);
    case ValueType::kDate:
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
    case ValueType::kTime:
    case ValueType::kInterval:
    case ValueType::kArray:
    case ValueType::kStruct:
      return v.AsString();
    case ValueType::kDouble:
      return oid == 700
                 ? FormatPgFloatText(static_cast<float>(v.value.double_value))
                 : FormatPgFloatText(v.value.double_value);
    case ValueType::kNumeric:
      return v.value.numeric_value.ToPgText();
  }
  return {};
}

std::string FormatFloat64SqlLiteral(double d) {
  if (const char* sp = SpecialFloatText(d)) {
    return "CAST('" + std::string(sp) + "' AS FLOAT64)";
  }
  std::string lit = FormatDoubleShortest(d);
  if (lit.find_first_of(".eE") == std::string::npos) {
    lit.append(".0");
  }
  return lit;
}

int HexNibble(char c) noexcept {
  return (c >= '0' && c <= '9')   ? (c - '0')
         : (c >= 'a' && c <= 'f') ? (10 + (c - 'a'))
         : (c >= 'A' && c <= 'F') ? (10 + (c - 'A'))
                                  : -1;
}

StatusOr<std::string> DecodePgByteaText(std::string_view in) {
  auto bad = [&] {
    return InvalidArg("invalid input syntax for type bytea: \"" +
                      std::string(in) + "\"");
  };
  if (in.starts_with("\\x") || in.starts_with("\\X")) {
    const std::string_view hex = in.substr(2);
    if ((hex.size() % 2U) != 0U) {
      return bad();
    }
    std::string out;
    out.reserve(hex.size() / 2U);
    for (size_t i = 0; i < hex.size(); i += 2) {
      const int hi = HexNibble(hex[i]), lo = HexNibble(hex[i + 1]);
      if (hi < 0 || lo < 0) {
        return bad();
      }
      out.push_back(static_cast<char>((hi << 4) | lo));
    }
    return out;
  }
  std::string out;
  out.reserve(in.size());
  for (size_t i = 0; i < in.size(); ++i) {
    if (in[i] != '\\') {
      out.push_back(in[i]);
    } else if (i + 1 < in.size() && in[i + 1] == '\\') {
      out.push_back('\\');
      ++i;
    } else if (i + 3 < in.size() && in[i + 1] >= '0' && in[i + 1] <= '3' &&
               in[i + 2] >= '0' && in[i + 2] <= '7' && in[i + 3] >= '0' &&
               in[i + 3] <= '7') {
      out.push_back(static_cast<char>(((in[i + 1] - '0') << 6) |
                                      ((in[i + 2] - '0') << 3) |
                                      (in[i + 3] - '0')));
      i += 3;
    } else {
      return bad();
    }
  }
  return out;
}

StatusOr<Value> DecodeUtf8TextParam(std::string_view text,
                                    std::string* sql_out) {
  if (text.find('\0') != std::string_view::npos) {
    return InvalidArg("invalid byte sequence for encoding \"UTF8\": 0x00");
  }
  if (!IsValidUtf8Text(text)) {
    return InvalidArg("invalid byte sequence for encoding \"UTF8\"");
  }
  if (sql_out != nullptr) {
    sql_out->assign(1, '\'');
    sql_out->reserve(text.size() + 2);
    for (const char ch : text) {
      if (ch == '\'' || ch == '\\') {
        sql_out->push_back('\\');
      }
      sql_out->push_back(ch);
    }
    sql_out->push_back('\'');
  }
  return Value(std::string(text));
}

StatusOr<Value> DecodeVectorParam(std::string_view raw, bool is_bin,
                                  std::string* sql_out) {
  std::string payload;
  RETURN_IF_FAIL(is_bin ? DecodeVectorPgBinary(raw, std::nullopt, &payload)
                        : ParseVectorText(raw, std::nullopt, &payload));
  Value vec = Value::VectorFromPayload(payload);
  uint16_t dim = 0;
  RETURN_IF_FAIL(PeekVectorDimension(vec.value.varchar_value, &dim));
  if (sql_out != nullptr) {
    ASSIGN_OR_RETURN(std::string, fmt,
                     FormatVectorText(vec.value.varchar_value));
    *sql_out = "CAST('" + fmt + "' AS VECTOR(" + std::to_string(dim) + "))";
  }
  return vec;
}

StatusOr<std::string> ValidateUnixDaysToDateString(int64_t days,
                                                   std::string_view kind) {
  std::string fmt = (days >= kDateMinDays && days <= kDateMaxDays)
                        ? Value::DateFromDays(days).AsString()
                        : std::string{};
  return (!fmt.empty() && TryParseDateDays(fmt).HasValue())
             ? StatusOr<std::string>(std::move(fmt))
             : StatusOr<std::string>(InvalidArg(
                   std::string(kind) + " binary parameter out of range"));
}

template <typename SignedT>
StatusOr<Value> DecodeBinaryIntParam(std::string_view b, std::string* sql_out) {
  ASSIGN_OR_RETURN(std::make_unsigned_t<SignedT>, u,
                   ReadBe<std::make_unsigned_t<SignedT>>(b, 0));
  const auto val = static_cast<int64_t>(std::bit_cast<SignedT>(u));
  SetSqlLazy(sql_out, [&] { return std::to_string(val); });
  return Value(val);
}

StatusOr<Value> DecodeBinaryParam(uint32_t oid, std::string_view b,
                                  std::string* sql_out, bool* fallback_utf8) {
  *fallback_utf8 = false;
  if ((oid == 20 && b.size() == 8) || (oid == 23 && b.size() == 4) ||
      (oid == 21 && b.size() == 2)) {
    return oid == 20   ? DecodeBinaryIntParam<int64_t>(b, sql_out)
           : oid == 23 ? DecodeBinaryIntParam<int32_t>(b, sql_out)
                       : DecodeBinaryIntParam<int16_t>(b, sql_out);
  }
  if ((oid == 700 && b.size() == 4) || (oid == 701 && b.size() == 8)) {
    double d = 0.0;
    if (oid == 700) {
      ASSIGN_OR_RETURN(uint32_t, u, ReadBe<uint32_t>(b, 0));
      d = static_cast<double>(std::bit_cast<float>(u));
    } else {
      ASSIGN_OR_RETURN(uint64_t, u, ReadBe<uint64_t>(b, 0));
      d = std::bit_cast<double>(u);
    }
    SetSqlLazy(sql_out, [&] { return FormatFloat64SqlLiteral(d); });
    return Value(d);
  }
  if (oid == 1082 && b.size() == 4) {
    ASSIGN_OR_RETURN(uint32_t, u, ReadBe<uint32_t>(b, 0));
    const auto pg_days = std::bit_cast<int32_t>(u);
    if (pg_days == kMax<int32_t> || pg_days == kMin<int32_t>) {
      return InvalidArg("infinite DATE binary parameter is not supported");
    }
    const int64_t udays =
        static_cast<int64_t>(pg_days) + kPgDateEpochOffsetDays;
    ASSIGN_OR_RETURN(std::string, fmt,
                     ValidateUnixDaysToDateString(udays, "DATE"));
    SetSqlLazy(sql_out, [&] { return "DATE '" + fmt + "'"; });
    return Value::DateFromDays(udays);
  }
  if (oid == kPgBoolTypeOid && b.size() == 1) {
    const auto v = static_cast<unsigned char>(b[0]);
    if (v > 1U) {
      return InvalidArg("invalid binary boolean parameter value");
    }
    SetSql(sql_out, (v != 0U) ? "TRUE" : "FALSE");
    return Value(int64_t{v});
  }
  if (oid == 17) {
    SetSqlLazy(sql_out, [&] { return FormatBytesHex(b, true); });
    return Value::Bytes(b);
  }
  if (oid == kPgNumericTypeOid) {
    ASSIGN_OR_RETURN(Numeric128, num, Numeric128::FromPgBinary(b));
    SetSqlLazy(sql_out, [&] { return "NUMERIC '" + num.ToString() + "'"; });
    return Value::Numeric(num);
  }
  if (oid == kPgVectorTypeOid) {
    return DecodeVectorParam(b, true, sql_out);
  }
  if ((oid == kPgTimestampTypeOid || oid == kPgTimestamptzTypeOid) &&
      b.size() == 8) {
    ASSIGN_OR_RETURN(uint64_t, u, ReadBe<uint64_t>(b, 0));
    const auto pg_usec = std::bit_cast<int64_t>(u);
    if (pg_usec == kMax<int64_t> || pg_usec == kMin<int64_t>) {
      return InvalidArg("infinite TIMESTAMP binary parameter is not supported");
    }
    constexpr int64_t kMicrosPerDay = kSecondsPerDay * kMicrosPerSecond;
    int64_t pg_days = pg_usec / kMicrosPerDay;
    int64_t rem = pg_usec % kMicrosPerDay;
    if (rem < 0) {
      rem += kMicrosPerDay;
      --pg_days;
    }
    const int64_t unix_days = pg_days + kPgDateEpochOffsetDays;
    if (auto valid_date = ValidateUnixDaysToDateString(unix_days, "TIMESTAMP");
        !valid_date.HasValue()) {
      return valid_date.GetStatus();
    }
    const int64_t sec_of_day = rem / kMicrosPerSecond;
    const int64_t sub_usec = rem % kMicrosPerSecond;
    const int64_t unix_sec = (unix_days * kSecondsPerDay) + sec_of_day;
    const int64_t nanos = sub_usec * kNanosPerMicro;
    const bool is_tz = oid == kPgTimestamptzTypeOid;
    ASSIGN_OR_RETURN(Value, out,
                     is_tz ? Value::TryTimestamp(unix_sec, nanos)
                           : Value::TryDatetime(unix_sec, nanos));
    SetSqlLazy(sql_out, [&] {
      return std::string(is_tz ? "TIMESTAMP '" : "DATETIME '") +
             out.AsString() + "'";
    });
    return out;
  }
  if (oid == kPgTimeTypeOid && b.size() == 8) {
    ASSIGN_OR_RETURN(uint64_t, u, ReadBe<uint64_t>(b, 0));
    const auto usec = std::bit_cast<int64_t>(u);
    constexpr int64_t kMicrosPerDay = kSecondsPerDay * kMicrosPerSecond;
    if (usec < 0 || usec >= kMicrosPerDay) {
      return InvalidArg("TIME binary parameter out of range");
    }
    ASSIGN_OR_RETURN(Value, out,
                     Value::TryTimeFromNanos(usec * kNanosPerMicro));
    SetSqlLazy(sql_out, [&] { return "TIME '" + out.AsString() + "'"; });
    return out;
  }
  if (oid == kPgIntervalTypeOid && b.size() == 16) {
    ASSIGN_OR_RETURN(uint64_t, u_usec, ReadBe<uint64_t>(b, 0));
    ASSIGN_OR_RETURN(uint32_t, u_days, ReadBe<uint32_t>(b, 8));
    ASSIGN_OR_RETURN(uint32_t, u_months, ReadBe<uint32_t>(b, 12));
    const auto usec = std::bit_cast<int64_t>(u_usec);
    const auto days = std::bit_cast<int32_t>(u_days);
    const auto months = std::bit_cast<int32_t>(u_months);
    if ((usec == kMax<int64_t> && days == kMax<int32_t> &&
         months == kMax<int32_t>) ||
        (usec == kMin<int64_t> && days == kMin<int32_t> &&
         months == kMin<int32_t>)) {
      return InvalidArg("infinite INTERVAL binary parameter is not supported");
    }
    int64_t nanos = 0;
    if (__builtin_mul_overflow(usec, kNanosPerMicro, &nanos)) {
      return InvalidArg("INTERVAL binary parameter out of range");
    }
    Value out =
        Value::Interval({.months = months, .days = days, .nanos = nanos});
    SetSqlLazy(sql_out, [&] {
      return "INTERVAL '" + out.AsString() + "' YEAR TO SECOND";
    });
    return out;
  }
  if (oid == 3802) {
    return (b.empty() || static_cast<unsigned char>(b[0]) != 1U)
               ? InvalidArg(
                     "invalid binary jsonb parameter: unsupported version or "
                     "empty")
               : DecodeUtf8TextParam(b.substr(1), sql_out);
  }
  if (oid == 0 || oid == 25 || oid == 114 || oid == 1042 || oid == 1043) {
    *fallback_utf8 = true;
    return Value();
  }
  return InvalidArg("unsupported binary parameter OID " + std::to_string(oid) +
                    " or invalid byte length " + std::to_string(b.size()));
}

Status NumericSyntaxErr(std::string_view tn, std::string_view raw, bool oor) {
  return oor ? InvalidArg("value \"" + std::string(raw) +
                          "\" is out of range for type " + std::string(tn))
             : InvalidArg("invalid input syntax for type " + std::string(tn) +
                          ": \"" + std::string(raw) + "\"");
}

std::string_view StripPlus(std::string_view sv, bool allow_dot) {
  if (sv.size() >= 2 && sv[0] == '+' &&
      (IsDigitChar(sv[1]) || (allow_dot && sv[1] == '.'))) {
    sv.remove_prefix(1);
  }
  return sv;
}

StatusOr<Value> DecodeTextIntParam(uint32_t oid, std::string_view bytes,
                                   std::string* sql_out) {
  const std::string_view sv = StripPlus(TrimSqlAscii(bytes), false);
  int64_t val = 0;
  const auto res = std::from_chars(sv.data(), sv.data() + sv.size(), val);
  const char* tn = oid == 21 ? "smallint" : oid == 23 ? "integer" : "bigint";
  const bool whole = res.ptr == sv.data() + sv.size();
  const bool in_bounds =
      oid == 21   ? (val >= kMin<int16_t> && val <= kMax<int16_t>)
      : oid == 23 ? (val >= kMin<int32_t> && val <= kMax<int32_t>)
                  : true;
  if (!sv.empty() && res.ec == std::errc{} && whole) {
    return in_bounds ? (SetSql(sql_out, sv), StatusOr<Value>(Value(val)))
                     : NumericSyntaxErr(tn, bytes, true);
  }
  return NumericSyntaxErr(tn, bytes,
                          res.ec == std::errc::result_out_of_range && whole);
}

StatusOr<Value> DecodeTextFloatParam(uint32_t oid, std::string_view bytes,
                                     std::string* sql_out) {
  const std::string_view trimmed = TrimSqlAscii(bytes);
  const std::string lo = AsciiToLower(trimmed);
  const bool is_nan = lo == "nan" || lo == "+nan" || lo == "-nan";
  const bool is_pinf =
      lo == "infinity" || lo == "+infinity" || lo == "inf" || lo == "+inf";
  const bool is_ninf = lo == "-infinity" || lo == "-inf";
  if (is_nan || is_pinf || is_ninf) {
    SetSql(sql_out, is_nan    ? "CAST('NaN' AS FLOAT64)"
                    : is_pinf ? "CAST('Infinity' AS FLOAT64)"
                              : "CAST('-Infinity' AS FLOAT64)");
    return Value(is_nan    ? std::numeric_limits<double>::quiet_NaN()
                 : is_pinf ? std::numeric_limits<double>::infinity()
                           : -std::numeric_limits<double>::infinity());
  }
  const std::string_view sv = StripPlus(trimmed, true);
  const char* tn = oid == 700 ? "real" : "double precision";
  double val = 0.0;
  const auto res = std::from_chars(sv.data(), sv.data() + sv.size(), val);
  const bool whole = res.ptr == sv.data() + sv.size();
  if (!sv.empty() && res.ec == std::errc{} && whole && std::isfinite(val)) {
    if (oid == 700 && std::abs(val) > static_cast<double>(kMax<float>)) {
      return NumericSyntaxErr("real", bytes, true);
    }
    SetSqlLazy(sql_out, [&] {
      std::string lit(sv);
      return lit.find_first_of(".eE") == std::string::npos ? lit + ".0" : lit;
    });
    return Value(val);
  }
  return NumericSyntaxErr(tn, bytes,
                          res.ec == std::errc::result_out_of_range && whole);
}

StatusOr<Value> DecodePgParamInternal(uint32_t oid, uint16_t fmt,
                                      const std::optional<std::string>& raw,
                                      std::string* sql_out) {
  if (!raw.has_value()) {
    SetSql(sql_out, "NULL");
    return Value();
  }
  const std::string& bytes = *raw;
  if (fmt == 1) {
    bool fb = false;
    ASSIGN_OR_RETURN(Value, v, DecodeBinaryParam(oid, bytes, sql_out, &fb));
    return fb ? DecodeUtf8TextParam(bytes, sql_out) : std::move(v);
  }
  if (fmt == 0) {
    if (oid == 20 || oid == 21 || oid == 23 || oid == 700 || oid == 701) {
      return (oid == 700 || oid == 701)
                 ? DecodeTextFloatParam(oid, bytes, sql_out)
                 : DecodeTextIntParam(oid, bytes, sql_out);
    }
    if (oid == kPgBoolTypeOid) {
      const std::string lo = AsciiToLower(TrimSqlAscii(bytes));
      auto pfx = [&](std::string_view w) {
        return !lo.empty() && w.starts_with(lo);
      };
      const bool t = pfx("true") || pfx("yes") || lo == "on" || lo == "1";
      const bool f =
          pfx("false") || pfx("no") || lo == "of" || lo == "off" || lo == "0";
      if (!t && !f) {
        return InvalidArg("invalid input syntax for type boolean: \"" + bytes +
                          "\"");
      }
      SetSql(sql_out, t ? "TRUE" : "FALSE");
      return Value(int64_t{t ? 1 : 0});
    }
    if (oid == 1082) {
      const StatusOr<int64_t> days = TryParseDateDays(TrimSqlAscii(bytes));
      if (!days.HasValue()) {
        return InvalidArg("invalid input syntax for type date: \"" + bytes +
                          "\"");
      }
      Value dv = Value::DateFromDays(days.Value());
      SetSqlLazy(sql_out, [&] { return "DATE '" + dv.AsString() + "'"; });
      return dv;
    }
    if (oid == kPgTimestamptzTypeOid) {
      const auto ts = ParseTimestampText(TrimSqlAscii(bytes));
      if (!ts.has_value()) {
        return InvalidArg(
            "invalid input syntax for type timestamp with time "
            "zone: \"" +
            bytes + "\"");
      }
      Value tv = Value::Timestamp(*ts);
      SetSqlLazy(sql_out, [&] { return "TIMESTAMP '" + tv.AsString() + "'"; });
      return tv;
    }
    if (oid == kPgTimestampTypeOid) {
      const auto dt = ParseDatetimeText(TrimSqlAscii(bytes));
      if (!dt.has_value()) {
        return InvalidArg("invalid input syntax for type timestamp: \"" +
                          bytes + "\"");
      }
      Value dv = Value::Datetime(*dt);
      SetSqlLazy(sql_out, [&] { return "DATETIME '" + dv.AsString() + "'"; });
      return dv;
    }
    if (oid == kPgTimeTypeOid) {
      const auto ns = ParseTimeText(TrimSqlAscii(bytes));
      if (!ns.has_value()) {
        return InvalidArg("invalid input syntax for type time: \"" + bytes +
                          "\"");
      }
      Value tv = Value::TimeFromNanos(*ns);
      SetSqlLazy(sql_out, [&] { return "TIME '" + tv.AsString() + "'"; });
      return tv;
    }
    if (oid == kPgIntervalTypeOid) {
      const std::string_view trimmed = TrimSqlAscii(bytes);
      const auto iv = trimmed.empty()
                          ? StatusOr<IntervalValue>(Status::kInvalidArgument)
                          : IntervalValue::TryParse(trimmed);
      if (!iv.HasValue()) {
        return InvalidArg("invalid input syntax for type interval: \"" + bytes +
                          "\"");
      }
      Value v = Value::Interval(iv.Value());
      SetSqlLazy(sql_out, [&] {
        return "INTERVAL '" + v.AsString() + "' YEAR TO SECOND";
      });
      return v;
    }
    if (oid == 17) {
      ASSIGN_OR_RETURN(std::string, dec, DecodePgByteaText(bytes));
      SetSqlLazy(sql_out, [&] { return FormatBytesHex(dec, true); });
      return Value::Bytes(std::move(dec));
    }
    if (oid == kPgNumericTypeOid) {
      ASSIGN_OR_RETURN(Numeric128, num, Numeric128::Parse(TrimSqlAscii(bytes)));
      SetSqlLazy(sql_out, [&] { return "NUMERIC '" + num.ToString() + "'"; });
      return Value::Numeric(num);
    }
    if (oid == kPgVectorTypeOid) {
      return DecodeVectorParam(bytes, false, sql_out);
    }
  }
  return DecodeUtf8TextParam(bytes, sql_out);
}

template <typename TargetT>
Status AppendNarrowBinaryInt(std::string* out, int64_t iv, bool is_unsigned,
                             const char* msg) {
  if (is_unsigned
          ? (static_cast<uint64_t>(iv) > static_cast<uint64_t>(kMax<TargetT>))
          : (iv < kMin<TargetT> || iv > kMax<TargetT>)) {
    return InfinityErr(msg);
  }
  using U = std::make_unsigned_t<TargetT>;
  AppendBinaryCell<U>(out, std::bit_cast<U>(static_cast<TargetT>(iv)));
  return Status::kSuccess;
}

Status AppendBinaryInt64(std::string* out, int64_t iv, bool is_unsigned,
                         uint32_t oid) {
  if (oid == kPgNumericTypeOid) {
    const Numeric128 num =
        is_unsigned ? Numeric128::FromUint64(static_cast<uint64_t>(iv), 0)
                    : Numeric128::FromInt64(iv, 0);
    return AppendSizedPayload(out, num.ToPgBinary(), kBinCellTooBig);
  }
  if (oid == 21 || oid == 23) {
    return oid == 21 ? AppendNarrowBinaryInt<int16_t>(
                           out, iv, is_unsigned,
                           "integer exceeds PostgreSQL binary int2 range")
                     : AppendNarrowBinaryInt<int32_t>(
                           out, iv, is_unsigned,
                           "integer exceeds PostgreSQL binary int4 range");
  }
  if (oid != kPgBoolTypeOid && is_unsigned && iv < 0) {
    return InfinityErr(
        "unsigned 64-bit integer exceeds PostgreSQL binary int8 range");
  }
  if (oid == kPgBoolTypeOid) {
    AppendBinaryCell<uint8_t>(out, iv != 0 ? 1U : 0U);
  } else {
    AppendBinaryCell<uint64_t>(out, std::bit_cast<uint64_t>(iv));
  }
  return Status::kSuccess;
}

Status AppendBinaryDouble(std::string* out, double d, uint32_t oid) {
  if (oid == kPgNumericTypeOid) {
    if (std::isnan(d) || std::isinf(d)) {
      const uint16_t sign = std::isnan(d) ? 0xC000 : (d > 0 ? 0xD000 : 0xF000);
      AppendBe<uint32_t>(out, 8);
      AppendBe<uint64_t>(out, static_cast<uint64_t>(sign) << 16U);
      return Status::kSuccess;
    }
    ASSIGN_OR_RETURN(Numeric128, num, Numeric128::FromDouble(d));
    return AppendSizedPayload(out, num.ToPgBinary(), kBinCellTooBig);
  }
  if (oid == 700) {
    AppendBinaryCell<uint32_t>(out,
                               std::bit_cast<uint32_t>(static_cast<float>(d)));
  } else {
    AppendBinaryCell<uint64_t>(out, std::bit_cast<uint64_t>(d));
  }
  return Status::kSuccess;
}

Status AppendBinaryDate(std::string* out, int64_t udays) {
  ASSIGN_OR_RETURN(int32_t, pg_days, ToPgDateDays(udays));
  AppendBinaryCell<uint32_t>(out, std::bit_cast<uint32_t>(pg_days));
  return Status::kSuccess;
}

Status AppendBinaryTimestamp(std::string* out, TimestampValue ts) {
  ASSIGN_OR_RETURN(int64_t, pg_usec, ToPgTimestampMicros(ts));
  AppendBinaryCell<uint64_t>(out, std::bit_cast<uint64_t>(pg_usec));
  return Status::kSuccess;
}

Status AppendBinaryTime(std::string* out, int64_t nanos) {
  ASSIGN_OR_RETURN(int64_t, pg_usec, ToPgTimeMicros(nanos));
  AppendBinaryCell<uint64_t>(out, std::bit_cast<uint64_t>(pg_usec));
  return Status::kSuccess;
}

// PostgreSQL interval_send: 16B = BE int64 usec + BE int32 days + BE int32
// months. Sub-microsecond nanos truncate toward zero; |nanos / 1000| stays
// strictly inside (INT64_MIN, INT64_MAX), so it never collides with PG's
// +/-infinity sentinels.
Status AppendBinaryInterval(std::string* out, const IntervalValue& iv) {
  if (iv.days < kMin<int32_t> || iv.days > kMax<int32_t> ||
      iv.months < kMin<int32_t> || iv.months > kMax<int32_t>) {
    return InfinityErr("interval exceeds PostgreSQL binary interval range");
  }
  const int64_t usec = iv.nanos / kNanosPerMicro;
  std::array<char, 20> cell{};
  WriteBe<uint32_t>(cell.data(), 16U);
  WriteBe<uint64_t>(cell.data() + 4, std::bit_cast<uint64_t>(usec));
  WriteBe<uint32_t>(cell.data() + 12,
                    std::bit_cast<uint32_t>(static_cast<int32_t>(iv.days)));
  WriteBe<uint32_t>(cell.data() + 16,
                    std::bit_cast<uint32_t>(static_cast<int32_t>(iv.months)));
  out->append(cell.data(), cell.size());
  return Status::kSuccess;
}

Status TryAppendBinaryValue(std::string* out, const Value& v,
                            uint32_t oid = 0) {
  if (v.IsNull()) {
    AppendBe<uint32_t>(out, kMax<uint32_t>);
    return Status::kSuccess;
  }
  switch (v.type) {
    case ValueType::kInt64:
      return AppendBinaryInt64(out, v.value.int_value, v.IsUnsigned(), oid);
    case ValueType::kDouble:
      return AppendBinaryDouble(out, v.value.double_value, oid);
    case ValueType::kNumeric:
      return AppendSizedPayload(out, v.value.numeric_value.ToPgBinary(),
                                kBinCellTooBig);
    case ValueType::kDate:
      return AppendBinaryDate(out, v.DateDays());
    case ValueType::kTimestamp:
      return AppendBinaryTimestamp(out, v.AsTimestamp());
    case ValueType::kDatetime:
      return AppendBinaryTimestamp(out, v.AsDatetime());
    case ValueType::kTime:
      return AppendBinaryTime(out, v.AsTimeNanos());
    case ValueType::kInterval:
      return AppendBinaryInterval(out, v.AsInterval());
    case ValueType::kVarChar:
      return AppendSizedPayload(out, v.value.varchar_value, kBinCellTooBig);
    case ValueType::kBytes:
      if (v.IsVector()) {
        std::string enc;
        RETURN_IF_FAIL(EncodeVectorPgBinary(v.value.varchar_value, &enc));
        return AppendSizedPayload(out, enc, kBinCellTooBig);
      }
      return AppendSizedPayload(out, v.value.varchar_value, kBinCellTooBig);
    case ValueType::kNull:
    case ValueType::kArray:
    case ValueType::kStruct:
      return AppendSizedPayload(out, v.AsString(), kBinCellTooBig);
  }
  return Status::kSuccess;
}

Status ReadFormatList(std::string_view payload, size_t* cursor,
                      std::vector<uint16_t>* out, const char* trunc_msg,
                      const char* bad_msg) {
  ASSIGN_OR_RETURN(uint16_t, count, TakeBe<uint16_t>(payload, cursor));
  if (payload.size() - *cursor < static_cast<size_t>(count) * 2) {
    return InvalidArg(trunc_msg);
  }
  out->reserve(count);
  for (uint16_t i = 0; i < count; ++i) {
    ASSIGN_OR_RETURN(uint16_t, fmt, TakeBe<uint16_t>(payload, cursor));
    if (fmt != 0 && fmt != 1) {
      return InvalidArg(bad_msg);
    }
    out->push_back(fmt);
  }
  return Status::kSuccess;
}

template <typename Msg>
StatusOr<Msg> ParseTargetMessage(std::string_view payload,
                                 std::string_view kind) {
  if (payload.size() < 2 || (payload[0] != 'S' && payload[0] != 'P')) {
    return InvalidArg(
        payload.size() < 2
            ? "truncated PostgreSQL " + std::string(kind) + " message"
            : "invalid PostgreSQL " + std::string(kind) + " target");
  }
  size_t cursor = 1;
  ASSIGN_OR_RETURN(std::string, name, ReadCString(payload, &cursor));
  return cursor != payload.size()
             ? StatusOr<Msg>(InvalidArg("trailing bytes in PostgreSQL " +
                                        std::string(kind) + " message"))
             : StatusOr<Msg>(
                   Msg{.target = payload[0], .name = std::move(name)});
}

}  // namespace

StatusOr<uint16_t> ReadUint16(std::string_view bytes, size_t offset) {
  return ReadBe<uint16_t>(bytes, offset);
}
StatusOr<uint32_t> ReadUint32(std::string_view bytes, size_t offset) {
  return ReadBe<uint32_t>(bytes, offset);
}
void AppendUint16(std::string* output, uint16_t value) {
  AppendBe<uint16_t>(output, value);
}
void AppendUint32(std::string* output, uint32_t value) {
  AppendBe<uint32_t>(output, value);
}

StatusOr<ParseMessage> ParseParseMessage(std::string_view payload) {
  size_t cursor = 0;
  ASSIGN_OR_RETURN(std::string, stmt, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(std::string, query, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(uint16_t, nparams, TakeBe<uint16_t>(payload, &cursor));
  if (payload.size() - cursor != static_cast<size_t>(nparams) * 4) {
    return InvalidArg("malformed PostgreSQL Parse message length");
  }
  ParseMessage msg{.statement_name = std::move(stmt),
                   .query = std::move(query),
                   .param_types = {}};
  msg.param_types.reserve(nparams);
  for (uint16_t i = 0; i < nparams; ++i) {
    ASSIGN_OR_RETURN(uint32_t, oid, TakeBe<uint32_t>(payload, &cursor));
    msg.param_types.push_back(oid);
  }
  return msg;
}

StatusOr<BindMessage> ParseBindMessage(std::string_view payload) {
  size_t cursor = 0;
  ASSIGN_OR_RETURN(std::string, portal, ReadCString(payload, &cursor));
  ASSIGN_OR_RETURN(std::string, stmt, ReadCString(payload, &cursor));
  BindMessage msg{.portal_name = std::move(portal),
                  .statement_name = std::move(stmt),
                  .param_formats = {},
                  .params = {},
                  .result_formats = {}};
  RETURN_IF_FAIL(
      ReadFormatList(payload, &cursor, &msg.param_formats,
                     "truncated parameter formats in PostgreSQL Bind",
                     "unsupported parameter format code in Bind"));
  ASSIGN_OR_RETURN(uint16_t, nparams, TakeBe<uint16_t>(payload, &cursor));
  if (msg.param_formats.size() > 1 && msg.param_formats.size() != nparams) {
    return InvalidArg("Bind parameter format count mismatch");
  }
  msg.params.reserve(nparams);
  for (uint16_t i = 0; i < nparams; ++i) {
    ASSIGN_OR_RETURN(uint32_t, raw_len, TakeBe<uint32_t>(payload, &cursor));
    const auto len = std::bit_cast<int32_t>(raw_len);
    if (len == -1) {
      msg.params.emplace_back(std::nullopt);
      continue;
    }
    if (len < 0 || payload.size() - cursor < static_cast<size_t>(len)) {
      return InvalidArg("truncated parameter value in PostgreSQL Bind");
    }
    msg.params.emplace_back(
        std::string(payload.substr(cursor, static_cast<size_t>(len))));
    cursor += static_cast<size_t>(len);
  }
  RETURN_IF_FAIL(
      ReadFormatList(payload, &cursor, &msg.result_formats,
                     "malformed result format codes in PostgreSQL Bind",
                     "unsupported result format code in Bind"));
  if (cursor != payload.size()) {
    return InvalidArg("malformed result format codes in PostgreSQL Bind");
  }
  return msg;
}

StatusOr<DescribeMessage> ParseDescribeMessage(std::string_view payload) {
  return ParseTargetMessage<DescribeMessage>(payload, "Describe");
}

StatusOr<ExecuteMessage> ParseExecuteMessage(std::string_view payload) {
  size_t cursor = 0;
  ASSIGN_OR_RETURN(std::string, portal, ReadCString(payload, &cursor));
  if (payload.size() - cursor != 4) {
    return InvalidArg("malformed PostgreSQL Execute message");
  }
  ASSIGN_OR_RETURN(uint32_t, raw_max, ReadBe<uint32_t>(payload, cursor));
  const auto max_rows = std::bit_cast<int32_t>(raw_max);
  if (max_rows < 0) {
    return InvalidArg("negative max_rows in PostgreSQL Execute message");
  }
  return ExecuteMessage{.portal_name = std::move(portal),
                        .max_rows = static_cast<uint32_t>(max_rows)};
}

StatusOr<CloseMessage> ParseCloseMessage(std::string_view payload) {
  return ParseTargetMessage<CloseMessage>(payload, "Close");
}

StatusOr<std::vector<Value>> DecodeAndValidateBoundSqlParameters(
    std::string_view sql, const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params,
    size_t max_output_bytes) {
  auto exceeded = [] {
    return InvalidArg("bound SQL statement exceeds maximum size");
  };
  if (max_output_bytes > 0 && sql.size() > max_output_bytes) {
    return exceeded();
  }
  std::vector<Value> values;
  if (params.empty()) {
    return values;
  }
  values.reserve(params.size());
  std::vector<std::string> rendered;
  rendered.reserve(params.size());
  for (size_t i = 0; i < params.size(); ++i) {
    std::string lit;
    ASSIGN_OR_RETURN(
        Value, val,
        DecodePgParamInternal(i < param_types.size() ? param_types[i] : 0U,
                              ResolveColumnFormat(param_formats, i), params[i],
                              &lit));
    values.push_back(std::move(val));
    rendered.push_back(std::move(lit));
  }
  size_t total = 0;
  char last = '\0';
  auto emit = [&](std::string_view s) {
    if (s.empty()) {
      return true;
    }
    if (max_output_bytes > 0 &&
        (s.size() > max_output_bytes || total > max_output_bytes - s.size())) {
      return false;
    }
    total += s.size();
    last = s.back();
    return true;
  };
  for (size_t i = 0; i < sql.size();) {
    const size_t start = i;
    if (SkipSqlLiteralOrComment(sql, &i, true)) {
      if (!emit(sql.substr(start, i - start))) {
        return exceeded();
      }
      continue;
    }
    size_t j = 0, idx = 0;
    bool ov = false;
    if (sql[i] == '$' && TryParseBindParamDigits(sql, i, kMax<size_t>, true,
                                                 false, &idx, &j, &ov)) {
      if (ov || idx == 0 || idx > rendered.size()) {
        return InvalidArg("bind parameter index out of range");
      }
      const std::string& p = rendered[idx - 1];
      const bool parens = total > 0 && last == '-' && !p.empty() && p[0] == '-';
      if (parens ? (!emit("(") || !emit(p) || !emit(")")) : !emit(p)) {
        return exceeded();
      }
      i = j;
      continue;
    }
    if (!emit(sql.substr(i++, 1))) {
      return exceeded();
    }
  }
  return values;
}

bool IsSupportedPgTypeOid(uint32_t oid) {
  return oid == 0 || FindPgOidMeta(oid) != nullptr;
}

uint32_t ValueTypeToPgTypeOid(ValueType type) {
  switch (type) {
    case ValueType::kInt64:
      return 20;
    case ValueType::kDouble:
      return 701;
    case ValueType::kDate:
      return 1082;
    case ValueType::kTime:
      return kPgTimeTypeOid;
    case ValueType::kDatetime:
      return kPgTimestampTypeOid;
    case ValueType::kTimestamp:
      return kPgTimestamptzTypeOid;
    case ValueType::kInterval:
      return kPgIntervalTypeOid;
    case ValueType::kBytes:
      return 17;
    case ValueType::kNumeric:
      return kPgNumericTypeOid;
    default:
      return 25;
  }
}

namespace {

enum class TK : uint8_t { kId, kPar, kInt, kFlt, kStr, kByt, kSym };

struct SqlTok {
  TK kind{TK::kSym};
  std::string text{};
  size_t p{0};
  bool quoted{false};
  [[nodiscard]] bool is_id() const noexcept { return kind == TK::kId; }
  [[nodiscard]] bool is_p() const noexcept { return kind == TK::kPar; }
  [[nodiscard]] bool is(std::string_view s) const noexcept {
    return kind == TK::kSym && text == s;
  }
  [[nodiscard]] bool kw(std::string_view k) const noexcept {
    return is_id() && !quoted && IdentifierEquals(text, k);
  }
};

std::vector<SqlTok> TokenizeSqlForParamInference(std::string_view sql) {
  std::vector<SqlTok> toks;
  const size_t n = sql.size();
  auto is_br = [](char c) {
    char l = AsciiToLower(c);
    return l == 'b' || l == 'r';
  };
  for (size_t i = 0; i < n;) {
    static_cast<void>(SkipSqlTrivia(sql, &i));
    if (i >= n) {
      break;
    }
    const char ch = sql[i];
    if (ch == '\'') {
      static_cast<void>(SkipSqlQuoted(sql, &i, true));
      toks.push_back(SqlTok{.kind = TK::kStr});
    } else if (ch == '"' || ch == '`') {
      const char q = ch;
      std::string id;
      for (++i; i < n;) {
        if (sql[i] == '\\' && i + 1 < n) {
          id.push_back(sql[i + 1]);
          i += 2;
        } else if (sql[i] == q) {
          if (q == '"' && i + 1 < n && sql[i + 1] == '"') {
            id.push_back('"');
            i += 2;
          } else {
            ++i;
            break;
          }
        } else {
          id.push_back(sql[i++]);
        }
      }
      toks.push_back(
          SqlTok{.kind = TK::kId, .text = std::move(id), .quoted = true});
    } else if (ch == '$') {
      size_t j = 0, idx = 0;
      bool ov = false;
      if (TryParseBindParamDigits(sql, i, kMax<size_t>, true, true, &idx, &j,
                                  &ov)) {
        toks.push_back(SqlTok{.kind = TK::kPar, .p = ov ? 0 : idx});
        i = j;
      } else if (TrySkipDollarQuotedString(sql, &i)) {
        toks.push_back(SqlTok{.kind = TK::kStr});
      } else {
        toks.push_back(SqlTok{.kind = TK::kSym, .text = "$"});
        ++i;
      }
    } else if (is_br(ch) && i + 1 < n &&
               (sql[i + 1] == '\'' ||
                (is_br(sql[i + 1]) &&
                 AsciiToLower(sql[i + 1]) != AsciiToLower(ch) && i + 2 < n &&
                 sql[i + 2] == '\''))) {
      const bool bytes =
          AsciiToLower(ch) == 'b' || AsciiToLower(sql[i + 1]) == 'b';
      i += (sql[i + 1] == '\'') ? 1 : 2;
      static_cast<void>(SkipSqlQuoted(sql, &i, false));
      toks.push_back(SqlTok{.kind = bytes ? TK::kByt : TK::kStr});
    } else if (IsDigitChar(ch) ||
               (ch == '.' && i + 1 < n && IsDigitChar(sql[i + 1]))) {
      const size_t s = i;
      bool flt = false;
      auto dig = [&] {
        while (i < n && IsDigitChar(sql[i])) {
          ++i;
        }
      };
      dig();
      if (i < n && sql[i] == '.') {
        flt = true;
        ++i;
        dig();
      }
      if (i < n && (sql[i] == 'e' || sql[i] == 'E')) {
        flt = true;
        ++i;
        if (i < n && (sql[i] == '+' || sql[i] == '-')) {
          ++i;
        }
        dig();
      }
      toks.push_back(SqlTok{.kind = flt ? TK::kFlt : TK::kInt,
                            .text = std::string(sql.substr(s, i - s))});
    } else if (IsSqlWordStart(ch)) {
      const size_t s = i++;
      while (i < n && IsSqlWordCont(sql[i])) {
        ++i;
      }
      toks.push_back(
          SqlTok{.kind = TK::kId, .text = std::string(sql.substr(s, i - s))});
    } else if (i + 1 < n && sql[i] != ' ' && sql[i + 1] != ' ' &&
               std::string_view("!= <> <= >= || ::").find(sql.substr(i, 2)) !=
                   std::string_view::npos) {
      toks.push_back(
          SqlTok{.kind = TK::kSym, .text = std::string(sql.substr(i, 2))});
      i += 2;
    } else {
      toks.push_back(SqlTok{.kind = TK::kSym, .text = std::string(1, ch)});
      ++i;
    }
  }
  return toks;
}

bool IsClauseKw(const SqlTok& tok) noexcept {
  static constexpr auto kClauses = std::to_array<std::string_view>(
      {"SELECT", "FROM",  "WHERE",  "JOIN",  "INNER",  "LEFT",      "RIGHT",
       "FULL",   "CROSS", "OUTER",  "ON",    "USING",  "GROUP",     "ORDER",
       "HAVING", "LIMIT", "OFFSET", "UNION", "EXCEPT", "INTERSECT", "SET",
       "VALUES", "INTO",  "AS",     "AND",   "OR",     "NOT",       "IN",
       "IS",     "NULL",  "TRUE",   "FALSE", "LIKE",   "ILIKE",     "BETWEEN",
       "CASE",   "WHEN",  "THEN",   "ELSE",  "END",    "RETURNING", "NATURAL"});
  return tok.is_id() && !tok.quoted &&
         std::ranges::any_of(kClauses, [&](std::string_view kw) {
           return IdentifierEquals(tok.text, kw);
         });
}

size_t ExtractSimpleParam(const std::vector<SqlTok>& toks, size_t b,
                          size_t e) noexcept {
  while (b + 2 <= e && toks[b].is("(") && toks[e - 1].is(")")) {
    int d = 0;
    bool wraps = true;
    for (size_t k = b; k < e; ++k) {
      d += toks[k].is("(") ? 1 : (toks[k].is(")") ? -1 : 0);
      if (d == 0 && k + 1 < e) {
        wraps = false;
        break;
      }
    }
    if (!wraps) {
      break;
    }
    ++b;
    --e;
  }
  if (b + 1 == e && toks[b].is_p()) {
    return toks[b].p;
  }
  if (b + 2 == e && (toks[b].is("+") || toks[b].is("-")) &&
      toks[b + 1].is_p()) {
    return toks[b + 1].p;
  }
  return 0;
}

template <typename Fn>
size_t FindTopLevel(const std::vector<SqlTok>& toks, size_t start, Fn&& stop) {
  for (size_t p = start, d = 0; p < toks.size(); ++p) {
    if (toks[p].is("(")) {
      ++d;
    } else if (toks[p].is(")")) {
      if (d-- == 0) {
        return p;
      }
    } else if (d == 0 && stop(p)) {
      return p;
    }
  }
  return toks.size();
}
template <typename Fn>
size_t ScanParenItems(const std::vector<SqlTok>& toks, size_t lparen, Fn&& fn) {
  size_t p = lparen + 1, item_b = p, idx = 0;
  for (int d = 0; p < toks.size(); ++p) {
    if (toks[p].is("(")) {
      ++d;
    } else if (toks[p].is(")")) {
      if (d-- == 0) {
        fn(idx, item_b, p);
        return p + 1;
      }
    } else if (toks[p].is(",") && d == 0) {
      fn(idx++, item_b, p);
      item_b = p + 1;
    }
  }
  return p;
}

struct InferCtx {
  const std::vector<SqlTok>& toks;
  const TableSchemaLookup& lookup;
  const std::vector<uint32_t>& fixed;
  std::vector<uint32_t>* out;
  std::unordered_map<std::string, std::vector<TableColumnOid>> cache{};
  std::unordered_map<std::string, uint32_t> qual{}, unqual{};
  static constexpr uint32_t kAmb = 0xFFFFFFFFU;

  void set(size_t idx1, uint32_t oid) const {
    if (idx1 == 0 || idx1 > fixed.size() || oid == 0U) {
      return;
    }
    const size_t s = idx1 - 1;
    if (fixed[s] == 0U &&
        ((*out)[s] == 0U || ((*out)[s] == 20U && oid == 701U))) {
      (*out)[s] = oid;
    }
  }
  const std::vector<TableColumnOid>& cols(std::string_view tbl) {
    return cache
        .try_emplace(AsciiToLower(tbl),
                     lookup ? lookup(tbl) : std::vector<TableColumnOid>{})
        .first->second;
  }
  static uint32_t find_col(const std::vector<TableColumnOid>& cs,
                           std::string_view n) {
    for (const auto& c : cs) {
      if (IdentifierEquals(c.name, n)) {
        return c.pg_type_oid;
      }
    }
    return 0U;
  }
  std::string read_tbl(size_t* pos) const {
    if (*pos >= toks.size() || !toks[*pos].is_id() || IsClauseKw(toks[*pos])) {
      return {};
    }
    std::string n = toks[(*pos)++].text;
    if (*pos + 1 < toks.size() && toks[*pos].is(".") &&
        toks[*pos + 1].is_id()) {
      n = toks[*pos + 1].text;
      *pos += 2;
    }
    return n;
  }
  std::string read_alias(size_t* pos) const {
    if (*pos + 1 < toks.size() && toks[*pos].kw("AS") &&
        toks[*pos + 1].is_id()) {
      *pos += 2;
      return toks[*pos - 1].text;
    }
    return (*pos < toks.size() && toks[*pos].is_id() && !IsClauseKw(toks[*pos]))
               ? toks[(*pos)++].text
               : std::string{};
  }
  void reg(std::string_view tbl, std::string_view alias) {
    const std::string t_lo = AsciiToLower(tbl), a_lo = AsciiToLower(alias);
    for (const auto& c : cols(tbl)) {
      if (c.pg_type_oid == 0U) {
        continue;
      }
      const std::string c_lo = AsciiToLower(c.name);
      auto put_qual = [&](const std::string& pfx) {
        std::string key;
        key.reserve(pfx.size() + 1 + c_lo.size());
        key.append(pfx).append(".").append(c_lo);
        qual[std::move(key)] = c.pg_type_oid;
      };
      put_qual(t_lo);
      if (!a_lo.empty()) {
        put_qual(a_lo);
      }
      if (auto [it, ins] = unqual.emplace(c_lo, c.pg_type_oid);
          !ins && it->second != c.pg_type_oid) {
        it->second = kAmb;
      }
    }
  }
  uint32_t col_at(size_t i) const {
    if (i >= toks.size() || !toks[i].is_id() || IsClauseKw(toks[i])) {
      return 0U;
    }
    const std::string c_lo = AsciiToLower(toks[i].text);
    if (i >= 2 && toks[i - 1].is(".") && toks[i - 2].is_id()) {
      const auto it = qual.find(AsciiToLower(toks[i - 2].text) + "." + c_lo);
      return it != qual.end() ? it->second : 0U;
    }
    const auto it = unqual.find(c_lo);
    return (it != unqual.end() && it->second != kAmb) ? it->second : 0U;
  }
  uint32_t rhs_col(size_t s) const {
    if (s >= toks.size() || !toks[s].is_id()) {
      return 0U;
    }
    size_t p =
        (s + 2 < toks.size() && toks[s + 1].is(".") && toks[s + 2].is_id())
            ? s + 2
            : s;
    return (p + 1 < toks.size() && toks[p + 1].is("(")) ? 0U : col_at(p);
  }
  uint32_t prev_col(size_t kw) const {
    if (kw == 0) {
      return 0U;
    }
    size_t c = kw - 1;
    if (toks[c].kw("NOT") && c >= 1) {
      --c;
    }
    return col_at(c);
  }
  void infer_lit(size_t pidx, size_t pos, bool rhs) const {
    const SqlTok& l = toks[pos];
    auto kw_str = [&](size_t kp) -> uint32_t {
      return toks[kp].kw("DATE")       ? 1082U
             : toks[kp].kw("TIME")     ? kPgTimeTypeOid
             : toks[kp].kw("DATETIME") ? kPgTimestampTypeOid
             : (toks[kp].kw("TIMESTAMP") || toks[kp].kw("TIMESTAMPTZ"))
                 ? kPgTimestamptzTypeOid
             : toks[kp].kw("INTERVAL") ? kPgIntervalTypeOid
             : (toks[kp].kw("NUMERIC") || toks[kp].kw("BIGNUMERIC"))
                 ? kPgNumericTypeOid
                 : 0U;
    };
    uint32_t oid = 0U;
    if (l.kind == TK::kInt || l.kind == TK::kFlt || l.kind == TK::kByt) {
      oid = l.kind == TK::kInt ? 20U : (l.kind == TK::kFlt ? 701U : 17U);
    } else if (l.kind == TK::kStr) {
      const uint32_t ko = (!rhs && pos >= 1) ? kw_str(pos - 1) : 0U;
      oid = ko != 0U ? ko : 25U;
    } else if (l.kw("TRUE") || l.kw("FALSE")) {
      oid = kPgBoolTypeOid;
    } else if (rhs && pos + 1 < toks.size()) {
      const TK nk = toks[pos + 1].kind;
      oid = nk == TK::kStr ? kw_str(pos)
            : ((l.is("+") || l.is("-")) && (nk == TK::kInt || nk == TK::kFlt))
                ? (nk == TK::kInt ? 20U : 701U)
                : 0U;
    }
    set(pidx, oid);
  }
};

}  // namespace

void InferSqlParameterTypes(std::string_view sql, size_t param_count,
                            const TableSchemaLookup& lookup_table,
                            std::vector<uint32_t>* param_types) {
  if (param_types == nullptr) {
    return;
  }
  param_types->resize(param_count, 0U);
  const std::vector<uint32_t> fixed = *param_types;
  if (std::ranges::all_of(fixed, [](uint32_t o) { return o != 0U; })) {
    return;
  }

  const std::vector<SqlTok> toks = TokenizeSqlForParamInference(sql);
  const size_t n = toks.size();
  InferCtx env{
      .toks = toks, .lookup = lookup_table, .fixed = fixed, .out = param_types};

  // Pass 1: FROM / JOIN / UPDATE / DELETE tables.
  for (size_t i = 0; i < n; ++i) {
    if (toks[i].kw("FROM") || toks[i].kw("JOIN")) {
      for (size_t p = i + 1; p < n;) {
        const std::string tbl = env.read_tbl(&p);
        if (tbl.empty()) {
          break;
        }
        env.reg(tbl, env.read_alias(&p));
        if (toks[i].kw("FROM") && p < n && toks[p].is(",")) {
          ++p;
        } else {
          break;
        }
      }
    } else if (toks[i].kw("UPDATE") ||
               (toks[i].kw("DELETE") && i + 1 < n && !toks[i + 1].kw("FROM"))) {
      size_t p = i + 1;
      if (const std::string tbl = env.read_tbl(&p); !tbl.empty()) {
        env.reg(tbl, env.read_alias(&p));
      }
    }
  }

  // Pass 2: INSERT ... VALUES.
  for (size_t i = 0; i < n; ++i) {
    if (!toks[i].kw("INSERT")) {
      continue;
    }
    size_t p = i + 1;
    if (p + 1 < n && toks[p].kw("OR")) {
      p += 2;
    }
    if (p < n && toks[p].kw("INTO")) {
      ++p;
    }
    const std::string tbl = env.read_tbl(&p);
    if (tbl.empty()) {
      continue;
    }
    const auto& cols = env.cols(tbl);
    if (cols.empty()) {
      continue;
    }
    std::vector<uint32_t> oids;
    if (p < n && toks[p].is("(")) {
      p = ScanParenItems(toks, p, [&](size_t, size_t b, size_t e) {
        if (b < e && toks[b].is_id()) {
          oids.push_back(InferCtx::find_col(cols, toks[b].text));
        }
      });
    } else {
      oids.reserve(cols.size());
      for (const auto& c : cols) {
        oids.push_back(c.pg_type_oid);
      }
    }
    if (p >= n || !toks[p].kw("VALUES")) {
      continue;
    }
    for (++p; p < n && toks[p].is("(");) {
      p = ScanParenItems(toks, p, [&](size_t pos, size_t b, size_t e) {
        if (pos < oids.size()) {
          env.set(ExtractSimpleParam(toks, b, e), oids[pos]);
        }
      });
      if (p < n && toks[p].is(",")) {
        ++p;
      } else {
        break;
      }
    }
  }

  // Pass 3: UPDATE tbl SET col = $1, ...
  for (size_t i = 0; i < n; ++i) {
    if (!toks[i].kw("UPDATE")) {
      continue;
    }
    size_t p = i + 1;
    const std::string tbl = env.read_tbl(&p);
    if (tbl.empty()) {
      continue;
    }
    static_cast<void>(env.read_alias(&p));
    if (p >= n || !toks[p].kw("SET")) {
      continue;
    }
    const auto& cols = env.cols(tbl);
    if (cols.empty()) {
      continue;
    }
    auto is_end = [&](size_t k) {
      return toks[k].kw("WHERE") || toks[k].kw("FROM") ||
             toks[k].kw("RETURNING") || toks[k].is(";");
    };
    ++p;
    for (int d = 0; p < n && (d != 0 || !is_end(p));) {
      if (d == 0 && toks[p].is_id()) {
        size_t col_t = p, eq = p + 1;
        if (eq + 1 < n && toks[eq].is(".") && toks[eq + 1].is_id()) {
          col_t = eq + 1;
          eq += 2;
        }
        if (eq < n && toks[eq].is("=")) {
          const uint32_t oid = InferCtx::find_col(cols, toks[col_t].text);
          const size_t rb = eq + 1;
          const size_t re = FindTopLevel(
              toks, rb, [&](size_t k) { return toks[k].is(",") || is_end(k); });
          env.set(ExtractSimpleParam(toks, rb, re), oid);
          p = re + (re < n && toks[re].is(",") ? 1U : 0U);
          continue;
        }
      }
      d += toks[p].is("(") ? 1 : (toks[p].is(")") && d > 0 ? -1 : 0);
      ++p;
    }
  }

  // Pass 4 & 5: comparisons, IN, BETWEEN, LIKE, CAST/::, LIMIT/OFFSET, arith,
  // ||, NOT.
  auto is_cmp = [](const SqlTok& t) {
    return t.kind == TK::kSym &&
           (t.text == "=" || t.text == "!=" || t.text == "<>" ||
            t.text == "<" || t.text == "<=" || t.text == ">" || t.text == ">=");
  };
  auto is_arith = [](const SqlTok& t) {
    return t.kind == TK::kSym && t.text.size() == 1 &&
           std::string_view("+-*/%").find(t.text[0]) != std::string_view::npos;
  };
  for (size_t i = 0; i < n; ++i) {
    const SqlTok& t = toks[i];
    if (is_cmp(t) && i >= 1 && i + 1 < n) {
      if (const uint32_t co = env.col_at(i - 1); co != 0U) {
        if (toks[i + 1].is_p()) {
          env.set(toks[i + 1].p, co);
        } else if (i + 2 < n && (toks[i + 1].is("+") || toks[i + 1].is("-")) &&
                   toks[i + 2].is_p() && IsNumericPgOid(co)) {
          env.set(toks[i + 2].p, co);
        }
      }
      if (toks[i - 1].is_p()) {
        env.set(toks[i - 1].p, env.rhs_col(i + 1));
        env.infer_lit(toks[i - 1].p, i + 1, true);
      }
      if (toks[i + 1].is_p()) {
        env.infer_lit(toks[i + 1].p, i - 1, false);
      }
    }
    if (t.kw("IN") && i + 1 < n && toks[i + 1].is("(")) {
      if (const uint32_t co = env.prev_col(i); co != 0U) {
        static_cast<void>(
            ScanParenItems(toks, i + 1, [&](size_t, size_t b, size_t e) {
              env.set(ExtractSimpleParam(toks, b, e), co);
            }));
      }
    }
    if (t.kw("BETWEEN")) {
      if (const uint32_t co = env.prev_col(i); co != 0U) {
        if (i + 1 < n && toks[i + 1].is_p()) {
          env.set(toks[i + 1].p, co);
        }
        const size_t ap = FindTopLevel(
            toks, i + 1, [&](size_t k) { return toks[k].kw("AND"); });
        if (ap + 1 < n && toks[ap].kw("AND") && toks[ap + 1].is_p()) {
          env.set(toks[ap + 1].p, co);
        }
      }
    }
    if (i + 1 < n && toks[i + 1].is_p()) {
      const uint32_t foid = (t.kw("LIKE") || t.kw("ILIKE") || t.is("||")) ? 25U
                            : (t.kw("LIMIT") || t.kw("OFFSET"))           ? 20U
                            : t.kw("NOT") ? kPgBoolTypeOid
                                          : 0U;
      env.set(toks[i + 1].p, foid);
    }
    if (t.is("||") && i >= 1 && toks[i - 1].is_p()) {
      env.set(toks[i - 1].p, 25U);
    }
    if (t.kw("CAST") && i + 5 < n && toks[i + 1].is("(") &&
        toks[i + 2].is_p() && toks[i + 3].kw("AS") && toks[i + 4].is_id()) {
      env.set(toks[i + 2].p, SqlTypeNameToPgOid(toks[i + 4].text));
    }
    if (t.is("::") && i >= 1 && toks[i - 1].is_p() && i + 1 < n &&
        toks[i + 1].is_id()) {
      env.set(toks[i - 1].p, SqlTypeNameToPgOid(toks[i + 1].text));
    }
    if (is_arith(t) && i >= 1 && i + 1 < n) {
      auto arith = [&](size_t pidx, size_t pos, bool rhs) {
        const SqlTok& o = toks[pos];
        const uint32_t co =
            o.is_id() ? (rhs ? env.rhs_col(pos) : env.col_at(pos)) : 0U;
        env.set(pidx, o.kind == TK::kInt   ? 20U
                      : o.kind == TK::kFlt ? 701U
                      : IsNumericPgOid(co) ? co
                                           : 0U);
      };
      if (toks[i - 1].is_p()) {
        arith(toks[i - 1].p, i + 1, true);
      }
      if (toks[i + 1].is_p()) {
        arith(toks[i + 1].p, i - 1, false);
      }
    }
  }
}

std::optional<StartupPacket> ParseStartupPacket(std::string_view packet,
                                                std::string* error) {
  auto fail = [&](std::string_view msg) -> std::nullopt_t {
    if (error != nullptr) {
      *error = std::string(msg);
    }
    return std::nullopt;
  };
  const auto declared = ReadUint32(packet, 0), version = ReadUint32(packet, 4);
  if (packet.size() < 8 || !declared.HasValue() || !version.HasValue() ||
      declared.Value() != packet.size()) {
    return fail("malformed PostgreSQL startup packet");
  }
  StartupPacket res{.protocol_version = version.Value(), .parameters = {}};
  for (size_t cur = 8; cur < packet.size();) {
    const size_t ne = packet.find('\0', cur);
    if (ne == std::string_view::npos) {
      return fail("unterminated startup parameter name");
    }
    if (ne == cur) {
      return ne + 1 == packet.size()
                 ? std::optional<StartupPacket>(std::move(res))
                 : fail("data after startup packet terminator");
    }
    const size_t ve = packet.find('\0', ne + 1);
    if (ve == std::string_view::npos) {
      return fail("unterminated startup parameter value");
    }
    res.parameters.insert_or_assign(
        std::string(packet.substr(cur, ne - cur)),
        std::string(packet.substr(ne + 1, ve - ne - 1)));
    cur = ve + 1;
  }
  return fail("startup packet has no terminator");
}

void DiscardQueuedReply(std::string& output, size_t sent_prefix,
                        size_t earlier_pending_bytes) {
  if (sent_prefix > output.size()) {  // NOLINT(readability-use-std-min-max)
    sent_prefix = output.size();
  }
  output.resize(sent_prefix +
                std::min(output.size() - sent_prefix, earlier_pending_bytes));
}

std::string AuthenticationOk() { return AuthFrame(0); }
std::string AuthenticationCleartextPassword() { return AuthFrame(3); }
std::string AuthenticationSASL(const std::vector<std::string>& mechanisms) {
  std::string p;
  AppendBe<uint32_t>(&p, 10);
  for (const std::string& m : mechanisms) {
    AppendSanitizedCString(&p, m);
  }
  p.push_back('\0');
  return Message('R', p);
}
std::string AuthenticationSASLContinue(std::string_view data) {
  return AuthFrame(11, data);
}
std::string AuthenticationSASLFinal(std::string_view data) {
  return AuthFrame(12, data);
}
Status TryAppendParameterStatus(std::string* output, std::string_view name,
                                std::string_view value) {
  const size_t start = BeginFrame(output, 'S');
  AppendSanitizedCString(output, name);
  AppendSanitizedCString(output, value);
  return FinishFrame(output, start,
                     "PostgreSQL wire message payload exceeds uint32 length");
}
void AppendParameterStatus(std::string* output, std::string_view name,
                           std::string_view value) {
  const Status st = TryAppendParameterStatus(output, name, value);
  CHECK_MSG(st == Status::kSuccess, st.GetMessage());
}
std::string ParameterStatus(std::string_view name, std::string_view value) {
  std::string out;
  AppendParameterStatus(&out, name, value);
  return out;
}
std::string BackendKeyData(uint32_t process_id, uint32_t secret_key) {
  std::string p;
  AppendBe<uint32_t>(&p, process_id);
  AppendBe<uint32_t>(&p, secret_key);
  return Message('K', p);
}
std::string ReadyForQuery(char transaction_status) {
  return Message('Z', {&transaction_status, 1});
}

namespace {

std::string SanitizeClientErrorMessage(std::string_view msg) {
  static constexpr std::string_view kPfx =
      "ERROR: |Error: |INVALID_ARGUMENT: |INTERNAL: |UNIMPLEMENTED: |"
      "OUT_OF_RANGE: |NOT_FOUND: |ALREADY_EXISTS: |ABORTED: |"
      "FAILED_PRECONDITION: |RESOURCE_EXHAUSTED: |CANCELLED: |UNKNOWN: |"
      "InvalidArgument: |Internal: |Corrupt: |Corruption: |RuntimeError: |"
      "IOError: |NotImplemented: |NotExists: |AlreadyExists: |Conflicts: |"
      "MemoryLimitExceeded: |QueryCanceled: |NoSpace: |IsInfinity: |"
      "DivisionByZero: |Unknown: ";
  for (bool stripped = true; stripped;) {
    stripped = false;
    for (size_t pos = 0; pos < kPfx.size();) {
      const size_t bar = kPfx.find('|', pos);
      const std::string_view p = bar == std::string_view::npos
                                     ? kPfx.substr(pos)
                                     : kPfx.substr(pos, bar - pos);
      pos = bar == std::string_view::npos ? kPfx.size() : bar + 1;
      if (msg.starts_with(p) && msg.size() > p.size()) {
        msg.remove_prefix(p.size());
        while (msg.size() > 1 && msg.front() == ' ') {
          msg.remove_prefix(1);
        }
        stripped = true;
        break;
      }
    }
  }
  std::string out = SanitizeField(msg);
  static constexpr std::string_view kCached = " (recently cached)";
  for (size_t pos = 0; (pos = out.find(kCached, pos)) != std::string::npos;) {
    out.erase(pos, kCached.size());
  }
  return out;
}

std::string DiagnosticMessage(char type, std::string_view msg,
                              std::string_view sqlstate, std::string_view sev,
                              std::optional<size_t> pos = std::nullopt) {
  std::string p;
  for (const auto& [k, v] :
       {std::pair{'S', sev}, {'V', sev}, {'C', sqlstate}}) {
    p.push_back(k);
    AppendSanitizedCString(&p, v);
  }
  const std::string pos_str = pos.has_value() ? std::to_string(*pos) : "";
  const size_t pos_bytes = pos.has_value() ? pos_str.size() + 2 : 0;
  // Reserve space for 'M' (tag + NUL), optional 'P', and the trailing NUL so
  // an oversized diagnostic truncates cleanly instead of aborting.
  const size_t overhead = p.size() + 3 + pos_bytes;
  const size_t max_msg =
      overhead <= kMaxPgPayloadBytes ? kMaxPgPayloadBytes - overhead : 0;
  p.push_back('M');
  AppendSanitizedCString(&p, msg.substr(0, max_msg));
  if (pos.has_value()) {
    p.push_back('P');
    AppendSanitizedCString(&p, pos_str);
  }
  p.push_back('\0');
  return Message(type, p);
}

}  // namespace

std::string ErrorResponse(std::string_view message, std::string_view sqlstate,
                          std::string_view severity,
                          std::optional<size_t> position) {
  return DiagnosticMessage('E', SanitizeClientErrorMessage(message), sqlstate,
                           severity, position);
}

std::optional<size_t> SqlErrorPosition(std::string_view message,
                                       const SqlStatement& statement,
                                       size_t parsed_byte_offset) {
  const std::string_view diag = message.substr(0, message.find('\n'));
  const size_t at = diag.rfind("[at ");
  if (at == std::string_view::npos ||
      parsed_byte_offset > statement.text.size()) {
    return std::nullopt;
  }
  const size_t close = diag.find(']', at + 4);
  const size_t colon = close == std::string_view::npos
                           ? std::string_view::npos
                           : diag.substr(at + 4, close - at - 4).find(':');
  if (colon == std::string_view::npos) {
    return std::nullopt;
  }
  const std::string_view loc = diag.substr(at + 4, close - at - 4);
  size_t line = 0, col = 0;
  // NOLINTNEXTLINE(bugprone-suspicious-stringview-data-usage)
  const auto pl = std::from_chars(loc.data(), loc.data() + colon, line);
  const auto pc =
      std::from_chars(loc.data() + colon + 1, loc.data() + loc.size(), col);
  const std::string_view sql = statement.text;
  if (pl.ptr != loc.data() + colon || pl.ec != std::errc{} || line == 0 ||
      pc.ptr != loc.data() + loc.size() || pc.ec != std::errc{} || col == 0 ||
      !IsValidUtf8Text(sql)) {
    return std::nullopt;
  }
  size_t off = parsed_byte_offset;
  for (size_t row = 1; row < line; ++row) {
    off = sql.find_first_of("\r\n", off);
    if (off == std::string_view::npos) {
      return std::nullopt;
    }
    off += sql.substr(off, 2) == "\r\n" ? 2 : 1;
  }
  size_t disp = 1;
  while (disp < col && off < sql.size() && sql[off] != '\n' &&
         sql[off] != '\r') {
    if (sql[off] == '\t') {
      disp += 8 - ((disp - 1) % 8);
      ++off;
    } else {
      off += Utf8SequenceLength(static_cast<unsigned char>(sql[off]));
      ++disp;
    }
  }
  if (disp != col) {
    return std::nullopt;
  }
  return statement.position +
         static_cast<size_t>(Utf8CodePointCountSwar(sql.substr(0, off)));
}

std::string NoticeResponse(std::string_view message, std::string_view sqlstate,
                           std::string_view severity) {
  return DiagnosticMessage('N', message, sqlstate, severity);
}
std::string EmptyQueryResponse() { return Message('I', {}); }
std::string ParseComplete() { return Message('1', {}); }
std::string BindComplete() { return Message('2', {}); }
std::string CloseComplete() { return Message('3', {}); }
std::string NoData() { return Message('n', {}); }
std::string PortalSuspended() { return Message('s', {}); }

StatusOr<std::string> TryParameterDescription(
    const std::vector<uint32_t>& param_oids) {
  if (param_oids.size() > kMax<uint16_t>) {
    return InvalidArg("too many parameters for PostgreSQL protocol");
  }
  std::string p;
  p.reserve(2 + (param_oids.size() * 4));
  AppendBe<uint16_t>(&p, static_cast<uint16_t>(param_oids.size()));
  for (uint32_t oid : param_oids) {
    AppendBe<uint32_t>(&p, oid);
  }
  return TryMessage('t', p);
}
std::string ParameterDescription(const std::vector<uint32_t>& param_oids) {
  return UnwrapOrCheck(TryParameterDescription(param_oids));
}
StatusOr<std::string> TryRowDescription(
    const std::vector<ColumnDescription>& columns,
    const std::vector<uint16_t>& result_formats) {
  if (columns.size() > kMax<uint16_t>) {
    return InvalidArg("too many columns for PostgreSQL protocol");
  }
  auto col_name = [](const ColumnDescription& c) -> std::string_view {
    return c.name.find('\0') == std::string::npos && !c.name.empty()
               ? std::string_view(c.name)
               : std::string_view("?column?");
  };
  size_t payload_bytes = 2;
  for (const auto& c : columns) {
    const size_t cb = col_name(c).size() + 19;
    if (cb > kMaxPgPayloadBytes - payload_bytes) {
      return TooBig("PostgreSQL RowDescription exceeds uint32 length");
    }
    payload_bytes += cb;
  }
  std::string p;
  p.reserve(payload_bytes);
  AppendBe<uint16_t>(&p, static_cast<uint16_t>(columns.size()));
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& c = columns[i];
    AppendSanitizedCString(&p, col_name(c));
    AppendBe<uint32_t>(&p, 0);
    AppendBe<uint16_t>(&p, 0);
    const uint32_t oid =
        c.pg_type_oid != 0 ? c.pg_type_oid : ValueTypeToPgTypeOid(c.type);
    const PgOidMeta* m = FindPgOidMeta(oid);
    const int16_t len = c.pg_type_length != 0
                            ? c.pg_type_length
                            : (m != nullptr ? m->length : int16_t{-1});
    const int32_t mod = c.pg_type_oid != 0 ? c.pg_type_modifier : -1;
    AppendBe<uint32_t>(&p, oid);
    AppendBe<uint16_t>(&p, std::bit_cast<uint16_t>(len));
    AppendBe<uint32_t>(&p, std::bit_cast<uint32_t>(mod));
    AppendBe<uint16_t>(&p, ResolveColumnFormat(result_formats, i));
  }
  return TryMessage('T', p);
}

std::string RowDescription(const std::vector<ColumnDescription>& columns,
                           const std::vector<uint16_t>& result_formats) {
  return UnwrapOrCheck(TryRowDescription(columns, result_formats));
}
StatusOr<std::string> TryDataRow(
    const Row& row, const std::vector<uint16_t>& result_formats,
    const std::vector<ColumnDescription>& columns) {
  if (row.values_.size() > kMax<uint16_t>) {
    return InvalidArg("too many values for PostgreSQL protocol");
  }
  std::string out;
  const size_t start = BeginFrame(&out, 'D');
  AppendBe<uint16_t>(&out, static_cast<uint16_t>(row.values_.size()));
  for (size_t i = 0; i < row.values_.size(); ++i) {
    const Value& v = row.values_[i];
    if (v.IsNull()) {
      AppendBe<uint32_t>(&out, kMax<uint32_t>);
      continue;
    }
    const uint32_t oid = i < columns.size() ? columns[i].pg_type_oid : 0;
    RETURN_IF_FAIL(ResolveColumnFormat(result_formats, i) == 1
                       ? TryAppendBinaryValue(&out, v, oid)
                       : AppendSanitizedTextCell(&out, ValueText(v, oid)));
  }
  RETURN_IF_FAIL(FinishFrame(
      &out, start, "PostgreSQL DataRow payload exceeds uint32 length"));
  return out;
}
std::string DataRow(const Row& row, const std::vector<uint16_t>& result_formats,
                    const std::vector<ColumnDescription>& columns) {
  return UnwrapOrCheck(TryDataRow(row, result_formats, columns));
}

namespace {

// Lean proof:
// lean/TinylambOpt/Execution/PhysicalChoices.lean
// (FieldBytes_sound)
void AppendHotOrDecimalIntCell(std::string* out, int64_t raw_v,
                               bool is_unsigned, std::array<char, 64>* buf) {
  struct HotEntry {
    std::array<char, 15> bytes{};
    uint8_t len{0};
  };
  static constexpr int64_t kLo = -1024, kHi = 65535;
  static const std::vector<HotEntry> kHot = [] {
    std::vector<HotEntry> t(static_cast<size_t>(kHi - kLo + 1));
    std::array<char, 32> tmp{};
    for (int64_t v = kLo; v <= kHi; ++v) {
      const auto r = std::to_chars(tmp.data(), tmp.data() + tmp.size(), v);
      const auto dl = static_cast<uint32_t>(r.ptr - tmp.data());
      HotEntry& e = t[static_cast<size_t>(v - kLo)];
      WriteBe<uint32_t>(e.bytes.data(), dl);
      std::memcpy(e.bytes.data() + 4, tmp.data(), dl);
      e.len = static_cast<uint8_t>(4U + dl);
    }
    return t;
  }();
  const auto uv = static_cast<uint64_t>(raw_v);
  if ((!is_unsigned && raw_v >= kLo && raw_v <= kHi) ||
      (is_unsigned && uv <= static_cast<uint64_t>(kHi))) {
    const int64_t k = is_unsigned ? static_cast<int64_t>(uv) : raw_v;
    const HotEntry& e = kHot[static_cast<size_t>(k - kLo)];
    out->append(e.bytes.data(), e.len);
    return;
  }
  const auto res =
      is_unsigned
          ? std::to_chars(buf->data(), buf->data() + buf->size(), uv)
          : std::to_chars(buf->data(), buf->data() + buf->size(), raw_v);
  const auto len = static_cast<uint32_t>(res.ptr - buf->data());
  AppendBe<uint32_t>(out, len);
  out->append(buf->data(), len);
}

Status ValidateChunkRowSpec(const std::vector<uint16_t>& fmts, size_t ncols) {
  if (ncols > kMax<uint16_t>) {
    return InvalidArg("too many values for PostgreSQL protocol");
  }
  if (fmts.size() > 1 && fmts.size() != ncols) {
    return InvalidArg("result format count does not match column count");
  }
  return Status::kSuccess;
}

}  // namespace

// Lean proof:
// lean/TinylambOpt/Execution/ColumnarToPgWireChunkedFramingEquiv.lean
// (sound)
Status AppendDataRowFromChunk(std::string* wire_out, const DataChunk& chunk,
                              size_t row_idx,
                              const std::vector<uint16_t>& result_formats,
                              const std::vector<ColumnDescription>& columns) {
  if (wire_out == nullptr || row_idx >= chunk.Size()) {
    return InvalidArg("invalid DataChunk row index for PostgreSQL DataRow");
  }
  const size_t ncols = chunk.ColumnCount();
  RETURN_IF_FAIL(ValidateChunkRowSpec(result_formats, ncols));
  const size_t start = BeginFrame(wire_out, 'D');
  auto rb = [&](const Status& st) {
    wire_out->resize(start);
    return st;
  };
  AppendBe<uint16_t>(wire_out, static_cast<uint16_t>(ncols));
  std::array<char, 64> buf{};
  for (size_t c = 0; c < ncols; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    if (col.IsNull(row_idx)) {
      AppendBe<uint32_t>(wire_out, kMax<uint32_t>);
      continue;
    }
    const uint32_t oid = c < columns.size() ? columns[c].pg_type_oid : 0;
    const bool hom = !col.IsHeterogeneous();
    Status st = Status::kSuccess;
    if (ResolveColumnFormat(result_formats, c) == 1) {
      if (hom && col.Type() == ValueType::kInt64) {
        st = AppendBinaryInt64(wire_out, col.IntegerData()[row_idx],
                               col.IsUnsigned(), oid);
      } else if (hom && col.Type() == ValueType::kDouble) {
        st = AppendBinaryDouble(wire_out, col.DoubleData()[row_idx], oid);
      } else if (hom && col.Type() == ValueType::kDate) {
        st = AppendBinaryDate(wire_out, col.IntegerData()[row_idx]);
      } else if (hom && (col.Type() == ValueType::kTimestamp ||
                         col.Type() == ValueType::kDatetime)) {
        st = AppendBinaryTimestamp(wire_out, col.TimestampAt(row_idx));
      } else if (hom && col.Type() == ValueType::kTime) {
        st = AppendBinaryTime(wire_out, col.IntegerData()[row_idx]);
      } else if (hom && ((col.Type() == ValueType::kBytes &&
                          oid != kPgVectorTypeOid) ||
                         col.Type() == ValueType::kVarChar)) {
        st = AppendSizedPayload(wire_out, col.StringData()[row_idx],
                                kCellTooBig);
      } else {
        st = TryAppendBinaryValue(wire_out, col.ValueAt(row_idx), oid);
      }
      if (st != Status::kSuccess) {
        return rb(st);
      }
      continue;
    }
    if (hom && col.Type() == ValueType::kInt64) {
      if (oid == kPgBoolTypeOid) {
        AppendBinaryCell<uint8_t>(
            wire_out,
            static_cast<uint8_t>(col.IntegerData()[row_idx] != 0 ? 't' : 'f'));
      } else {
        AppendHotOrDecimalIntCell(wire_out, col.IntegerData()[row_idx],
                                  col.IsUnsigned(), &buf);
      }
      continue;
    }
    if (hom && col.Type() == ValueType::kDouble) {
      const double d = col.DoubleData()[row_idx];
      if (oid == 700
              ? TryAppendFloatTextCell(wire_out, static_cast<float>(d), &buf)
              : TryAppendFloatTextCell(wire_out, d, &buf)) {
        continue;
      }
    }
    if (hom && col.Type() == ValueType::kVarChar) {
      st = AppendSanitizedTextCell(wire_out, col.StringData()[row_idx]);
    } else {
      st = AppendSanitizedTextCell(wire_out,
                                   ValueText(col.ValueAt(row_idx), oid));
    }
    if (st != Status::kSuccess) {
      return rb(st);
    }
  }
  return FinishFrame(wire_out, start,
                     "PostgreSQL DataRow frame exceeds uint32 length");
}

Status AppendDataRowsFromChunk(std::string* wire_out, const DataChunk& chunk,
                               size_t row_begin, size_t row_end,
                               size_t max_bytes,
                               const std::vector<uint16_t>& result_formats,
                               size_t* rows_written,
                               const std::vector<ColumnDescription>& columns) {
  if (wire_out == nullptr || rows_written == nullptr || row_begin > row_end ||
      row_end > chunk.Size()) {
    return InvalidArg("invalid DataChunk row range for PostgreSQL DataRow");
  }
  *rows_written = 0;
  if (row_begin == row_end) {
    return Status::kSuccess;
  }
  const size_t ncols = chunk.ColumnCount();
  RETURN_IF_FAIL(ValidateChunkRowSpec(result_formats, ncols));

  bool fast = (ncols > 0);
  size_t row_bytes = 7;
  for (size_t c = 0; c < ncols && fast; ++c) {
    const ColumnVector& col = chunk.ColumnAt(c);
    const uint32_t oid = c < columns.size() ? columns[c].pg_type_oid : 0U;
    const bool ok_base =
        ResolveColumnFormat(result_formats, c) == 1 && !col.IsHeterogeneous() &&
        !NullBitmapRangeHasNull(col.NullBitmap(), row_begin, row_end);
    const bool is_i64 = ok_base && col.Type() == ValueType::kInt64 &&
                        col.IntegerData().size() >= row_end &&
                        !col.IsUnsigned() && oid != kPgBoolTypeOid &&
                        oid != kPgNumericTypeOid && oid != 21 && oid != 23;
    const bool is_f64 = ok_base && col.Type() == ValueType::kDouble &&
                        col.DoubleData().size() >= row_end && oid != 700 &&
                        oid != kPgNumericTypeOid;
    const bool is_date = ok_base && col.Type() == ValueType::kDate &&
                         col.IntegerData().size() >= row_end;
    const bool is_time = ok_base && col.Type() == ValueType::kTime &&
                         col.IntegerData().size() >= row_end;
    const bool is_ts = ok_base &&
                       (col.Type() == ValueType::kTimestamp ||
                        col.Type() == ValueType::kDatetime) &&
                       col.TimestampData().size() >= row_end;
    if (!is_i64 && !is_f64 && !is_date && !is_time && !is_ts) {
      fast = false;
    } else {
      row_bytes += is_date ? 8U : 12U;
    }
  }
  if (fast) {
    const size_t avail = row_end - row_begin;
    size_t count = avail;
    if (max_bytes > 0) {
      const size_t rem =
          wire_out->size() < max_bytes ? (max_bytes - wire_out->size()) : 0;
      count = std::min(avail, std::max<size_t>(1, rem / row_bytes));
    }
    for (size_t c = 0; c < ncols; ++c) {
      const ValueType ct = chunk.ColumnAt(c).Type();
      if (ct == ValueType::kDate) {
        const auto& days = chunk.ColumnAt(c).IntegerData();
        for (size_t r = row_begin; r < row_begin + count; ++r) {
          RETURN_IF_FAIL(ToPgDateDays(days[r]).GetStatus());
        }
      } else if (ct == ValueType::kTime) {
        const auto& nanos = chunk.ColumnAt(c).IntegerData();
        for (size_t r = row_begin; r < row_begin + count; ++r) {
          RETURN_IF_FAIL(ToPgTimeMicros(nanos[r]).GetStatus());
        }
      } else if (ct == ValueType::kTimestamp || ct == ValueType::kDatetime) {
        const auto& ts = chunk.ColumnAt(c).TimestampData();
        for (size_t r = row_begin; r < row_begin + count; ++r) {
          RETURN_IF_FAIL(ToPgTimestampMicros(ts[r]).GetStatus());
        }
      }
    }
    const size_t base = wire_out->size();
    wire_out->resize(base + (count * row_bytes));
    char* dst = wire_out->data() + base;
    const auto flen = static_cast<uint32_t>(row_bytes - 1);
    const auto nc16 = static_cast<uint16_t>(ncols);
    for (size_t r = row_begin; r < row_begin + count; ++r) {
      *dst++ = 'D';
      WriteBe<uint32_t>(dst, flen);
      WriteBe<uint16_t>(dst + 4, nc16);
      dst += 6;
      for (size_t c = 0; c < ncols; ++c) {
        const ColumnVector& col = chunk.ColumnAt(c);
        const ValueType ct = col.Type();
        if (ct == ValueType::kDate) {
          WriteBe<uint32_t>(dst, 4);
          WriteBe<uint32_t>(
              dst + 4, std::bit_cast<uint32_t>(static_cast<int32_t>(
                           col.IntegerData()[r] - kPgDateEpochOffsetDays)));
          dst += 8;
        } else {
          uint64_t bits = 0;
          if (ct == ValueType::kInt64) {
            bits = std::bit_cast<uint64_t>(col.IntegerData()[r]);
          } else if (ct == ValueType::kDouble) {
            bits = std::bit_cast<uint64_t>(col.DoubleData()[r]);
          } else if (ct == ValueType::kTime) {
            bits =
                std::bit_cast<uint64_t>(col.IntegerData()[r] / kNanosPerMicro);
          } else {
            const TimestampValue tv = col.TimestampData()[r];
            const int64_t usec =
                ((tv.seconds - kPgEpochOffsetSeconds) * kMicrosPerSecond) +
                (static_cast<int64_t>(tv.nanos) / kNanosPerMicro);
            bits = std::bit_cast<uint64_t>(usec);
          }
          WriteBe<uint32_t>(dst, 8);
          WriteBe<uint64_t>(dst + 4, bits);
          dst += 12;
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
  std::string p;
  AppendSanitizedCString(&p, tag);
  return Message('C', p);
}

std::string NegotiateProtocolVersion(
    uint32_t newest_minor,
    const std::vector<std::string>& unsupported_parameters) {
  std::string p;
  AppendBe<uint32_t>(&p, newest_minor);
  AppendBe<uint32_t>(&p, static_cast<uint32_t>(unsupported_parameters.size()));
  for (const std::string& s : unsupported_parameters) {
    AppendSanitizedCString(&p, s);
  }
  return Message('v', p);
}

StatusOr<std::vector<SqlStatement>> SplitSqlStatementsWithPositions(
    std::string_view sql, size_t max_statements) {
  std::vector<SqlStatement> stmts;
  bool overflowed = false;
  size_t seg_start = 0, m_end = 0, counted = 0, chars = 0;

  auto flush = [&](size_t next_start) {
    const std::string_view text =
        TrimAsciiWhitespace(sql.substr(seg_start, m_end - seg_start));
    if (!text.empty()) {
      if (max_statements > 0 && stmts.size() >= max_statements) {
        overflowed = true;
      } else {
        const auto s = static_cast<size_t>(text.data() - sql.data());
        chars += static_cast<size_t>(
            Utf8CodePointCountSwar(sql.substr(counted, s - counted)));
        counted = s;
        stmts.push_back({.text = std::string(text), .position = chars + 1});
      }
    }
    seg_start = m_end = next_start;
  };

  for (size_t i = 0; i < sql.size();) {
    const char ch = sql[i];
    if (IsLineCommentStart(sql, i)) {
      SkipSqlLineComment(sql, &i);
      if (i < sql.size()) {
        ++i;
      }
    } else if (ch == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      if (!SkipSqlBlockComment(sql, &i)) {
        return InvalidArg("unterminated /* comment");
      }
    } else if (ch == '$') {
      if (const std::string_view tag = TryParseDollarQuoteTag(sql, i, false);
          !tag.empty()) {
        const size_t close = sql.find(tag, i + tag.size());
        i = close == std::string_view::npos ? sql.size() : close + tag.size();
      } else {
        ++i;
      }
      m_end = i;
    } else if (ch == '\'' || ch == '"' || ch == '`') {
      static_cast<void>(SkipSqlQuoted(sql, &i, true));
      m_end = i;
    } else if (ch == ';') {
      flush(++i);
    } else {
      if (std::isspace(static_cast<unsigned char>(ch)) == 0) {
        m_end = i + 1;
      }
      ++i;
    }
  }
  flush(sql.size());
  if (overflowed) {
    return InvalidArg("too many SQL statements in one message (limit " +
                      std::to_string(max_statements) + ")");
  }
  return stmts;
}

StatusOr<std::vector<std::string>> SplitSqlStatements(std::string_view sql,
                                                      size_t max_statements) {
  ASSIGN_OR_RETURN(std::vector<SqlStatement>, wp,
                   SplitSqlStatementsWithPositions(sql, max_statements));
  std::vector<std::string> out;
  out.reserve(wp.size());
  for (SqlStatement& s : wp) {
    out.push_back(std::move(s.text));
  }
  return out;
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
  void Update(const uint8_t* data, size_t len) noexcept {
    if (len == 0) {
      return;
    }
    total_ += static_cast<uint64_t>(len);
    size_t off = 0;
    if (used_ > 0) {
      const size_t take = std::min(len, size_t{64} - used_);
      std::memcpy(buf_.data() + used_, data, take);
      used_ += take;
      off += take;
      if (used_ == 64) {
        Compress(buf_.data());
        used_ = 0;
      }
    }
    for (; off + 64 <= len; off += 64) {
      Compress(data + off);
    }
    if (off < len) {
      used_ = len - off;
      std::memcpy(buf_.data(), data + off, used_);
    }
  }
  void Update(std::string_view sv) noexcept {
    Update(reinterpret_cast<const uint8_t*>(sv.data()), sv.size());
  }
  void Update(std::span<const uint8_t> sp) noexcept {
    Update(sp.data(), sp.size());
  }

  std::array<uint8_t, 32> Final() noexcept {
    const uint64_t bits = total_ << 3U;
    buf_[used_++] = 0x80U;
    if (used_ > 56) {
      std::memset(buf_.data() + used_, 0, 64 - used_);
      Compress(buf_.data());
      used_ = 0;
    }
    std::memset(buf_.data() + used_, 0, 56 - used_);
    WriteBe<uint64_t>(reinterpret_cast<char*>(buf_.data() + 56), bits);
    Compress(buf_.data());
    std::array<uint8_t, 32> out{};
    for (size_t i = 0; i < 8; ++i) {
      WriteBe<uint32_t>(reinterpret_cast<char*>(out.data() + (i * 4)), h_[i]);
    }
    SecureZeroBytes(buf_.data(), buf_.size());
    return out;
  }

 private:
  void Compress(const uint8_t* blk) noexcept {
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
      w[i] = LoadBe<uint32_t>(reinterpret_cast<const char*>(blk + (i * 4)));
    }
    for (size_t i = 16; i < 64; ++i) {
      const uint32_t s0 = std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^
                          (w[i - 15] >> 3U);
      const uint32_t s1 =
          std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10U);
      w[i] = w[i - 16] + s0 + w[i - 7] + s1;
    }
    std::array<uint32_t, 8> v = h_;
    for (size_t i = 0; i < 64; ++i) {
      const uint32_t s1 =
          std::rotr(v[4], 6) ^ std::rotr(v[4], 11) ^ std::rotr(v[4], 25);
      const uint32_t ch = (v[4] & v[5]) ^ ((~v[4]) & v[6]);
      const uint32_t t1 = v[7] + s1 + ch + kK[i] + w[i];
      const uint32_t s0 =
          std::rotr(v[0], 2) ^ std::rotr(v[0], 13) ^ std::rotr(v[0], 22);
      const uint32_t maj = (v[0] & v[1]) ^ (v[0] & v[2]) ^ (v[1] & v[2]);
      for (int j = 7; j > 0; --j) {
        v[j] = v[j - 1];
      }
      v[4] += t1;
      v[0] = t1 + s0 + maj;
    }
    for (size_t i = 0; i < 8; ++i) {
      h_[i] += v[i];
    }
    SecureZeroBytes(w.data(), sizeof(w));
  }

  std::array<uint32_t, 8> h_{0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U,
                             0xa54ff53aU, 0x510e527fU, 0x9b05688cU,
                             0x1f83d9abU, 0x5be0cd19U};
  std::array<uint8_t, 64> buf_{};
  uint64_t total_{0};
  size_t used_{0};
};

class HmacSha256Midstate {
 public:
  explicit HmacSha256Midstate(std::span<const uint8_t> key) noexcept {
    std::array<uint8_t, 64> pad{}, ipad{}, opad{};
    if (key.size() > pad.size()) {
      Sha256State ks;
      ks.Update(key);
      const auto dig = ks.Final();
      std::memcpy(pad.data(), dig.data(), dig.size());
    } else if (!key.empty()) {
      std::memcpy(pad.data(), key.data(), key.size());
    }
    for (size_t i = 0; i < 64; ++i) {
      ipad[i] = pad[i] ^ 0x36U;
      opad[i] = pad[i] ^ 0x5cU;
    }
    in_.Update(ipad);
    out_.Update(opad);
    for (auto* a : {&pad, &ipad, &opad}) {
      SecureZeroBytes(a->data(), a->size());
    }
  }
  HmacSha256Midstate(const HmacSha256Midstate&) = delete;
  HmacSha256Midstate& operator=(const HmacSha256Midstate&) = delete;
  HmacSha256Midstate(HmacSha256Midstate&&) = delete;
  HmacSha256Midstate& operator=(HmacSha256Midstate&&) = delete;
  ~HmacSha256Midstate() noexcept {
    SecureZeroBytes(&in_, sizeof(in_));
    SecureZeroBytes(&out_, sizeof(out_));
  }
  [[nodiscard]] std::array<uint8_t, 32> Compute(
      std::span<const uint8_t> a,
      std::span<const uint8_t> b = {}) const noexcept {
    Sha256State inner = in_;
    inner.Update(a);
    inner.Update(b);
    auto ih = inner.Final();
    Sha256State outer = out_;
    outer.Update(ih);
    SecureZeroBytes(ih.data(), ih.size());
    return outer.Final();
  }

 private:
  Sha256State in_, out_;
};

std::string_view BytesView(std::span<const uint8_t> b) noexcept {
  return {reinterpret_cast<const char*>(b.data()), b.size()};
}
std::span<const uint8_t> AsByteSpan(std::string_view sv) noexcept {
  return {reinterpret_cast<const uint8_t*>(sv.data()), sv.size()};
}
bool IsValidScramNonce(std::string_view n) noexcept {
  return !n.empty() && n.size() <= 256 &&
         std::ranges::all_of(n, [](unsigned char ch) {
           return ch >= 0x21U && ch <= 0x7eU && ch != ',';
         });
}

Status ParseScramTwoAttrs(std::string_view text, char k1, char k2,
                          std::string_view* v1, std::string_view* v2) {
  bool s1 = false, s2 = false;
  for (size_t pos = 0; pos <= text.size();) {
    const size_t c = text.find(',', pos);
    const std::string_view a = c == std::string_view::npos
                                   ? text.substr(pos)
                                   : text.substr(pos, c - pos);
    if (a.size() < 2 || a[1] != '=') {
      return InvalidArg("malformed SCRAM attribute");
    }
    if (a[0] == 'm') {
      return InvalidArg("unsupported mandatory SCRAM extension");
    }
    if (a[0] == k1) {
      if (s1 || s2) {
        return InvalidArg("invalid SCRAM attribute ordering");
      }
      s1 = true;
      *v1 = a.substr(2);
    } else if (a[0] == k2) {
      if (!s1 || s2) {
        return InvalidArg("invalid SCRAM attribute ordering");
      }
      s2 = true;
      *v2 = a.substr(2);
    }
    if (c == std::string_view::npos) {
      break;
    }
    pos = c + 1;
  }
  return (s1 && s2) ? Status::kSuccess
                    : InvalidArg("missing required SCRAM attributes");
}

}  // namespace

std::array<uint8_t, 32> Sha256(std::string_view data) noexcept {
  Sha256State st;
  st.Update(data);
  return st.Final();
}

std::array<uint8_t, 32> HmacSha256(std::string_view key,
                                   std::string_view data) noexcept {
  return HmacSha256Midstate(AsByteSpan(key)).Compute(AsByteSpan(data));
}

std::array<uint8_t, 32> Pbkdf2HmacSha256(std::string_view password,
                                         std::span<const uint8_t> salt,
                                         uint32_t iterations) noexcept {
  if (iterations == 0) {
    return {};
  }
  static constexpr std::array<uint8_t, 4> kC1 = {0, 0, 0, 1};
  const HmacSha256Midstate prf(AsByteSpan(password));
  std::array<uint8_t, 32> u = prf.Compute(salt, kC1), acc = u;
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
  static constexpr std::string_view kA =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve(((data.size() + 2U) / 3U) * 4U);
  for (size_t i = 0; i < data.size(); i += 3) {
    const uint32_t t =
        (static_cast<uint32_t>(data[i]) << 16U) |
        ((i + 1 < data.size() ? static_cast<uint32_t>(data[i + 1]) : 0U)
         << 8U) |
        (i + 2 < data.size() ? static_cast<uint32_t>(data[i + 2]) : 0U);
    out.push_back(kA[(t >> 18U) & 0x3fU]);
    out.push_back(kA[(t >> 12U) & 0x3fU]);
    out.push_back((i + 1 < data.size()) ? kA[(t >> 6U) & 0x3fU] : '=');
    out.push_back((i + 2 < data.size()) ? kA[t & 0x3fU] : '=');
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
  auto dec = [](unsigned char c) noexcept -> int {
    return (c >= 'A' && c <= 'Z')   ? (c - 'A')
           : (c >= 'a' && c <= 'z') ? (c - 'a' + 26)
           : (c >= '0' && c <= '9') ? (c - '0' + 52)
           : c == '+'               ? 62
                                    : (c == '/' ? 63 : -1);
  };
  const size_t pad = (encoded.back() == '=' ? 1U : 0U) +
                     (encoded[encoded.size() - 2] == '=' ? 1U : 0U);
  std::vector<uint8_t> out;
  out.reserve(((encoded.size() / 4U) * 3U) - pad);
  for (size_t i = 0; i < encoded.size(); i += 4) {
    const int v0 = dec(static_cast<unsigned char>(encoded[i]));
    const int v1 = dec(static_cast<unsigned char>(encoded[i + 1]));
    if (v0 < 0 || v1 < 0) {
      return std::nullopt;
    }
    const bool last = (i + 4 == encoded.size());
    const auto c2 = static_cast<unsigned char>(encoded[i + 2]);
    const auto c3 = static_cast<unsigned char>(encoded[i + 3]);
    if (c2 == '=') {
      if (!last || c3 != '=' || (v1 & 0x0f) != 0) {
        return std::nullopt;
      }
      out.push_back(static_cast<uint8_t>((v0 << 2) | (v1 >> 4)));
      break;
    }
    const int v2 = dec(c2), v3 = (c3 == '=') ? 0 : dec(c3);
    if (v2 < 0 || (c3 == '=' ? (!last || (v2 & 0x03) != 0) : v3 < 0)) {
      return std::nullopt;
    }
    const uint32_t t = (static_cast<uint32_t>(v0) << 18U) |
                       (static_cast<uint32_t>(v1) << 12U) |
                       (static_cast<uint32_t>(v2) << 6U) |
                       static_cast<uint32_t>(v3);
    out.push_back(static_cast<uint8_t>((t >> 16U) & 0xffU));
    out.push_back(static_cast<uint8_t>((t >> 8U) & 0xffU));
    if (c3 != '=') {
      out.push_back(static_cast<uint8_t>(t & 0xffU));
    }
  }
  return out;
}

bool ConstantTimeBytesEqual(std::string_view a, std::string_view b) noexcept {
  volatile uint8_t diff = (a.size() == b.size()) ? 0U : 1U;
  for (size_t i = 0, n = std::min(a.size(), b.size()); i < n; ++i) {
    diff = static_cast<uint8_t>(diff | static_cast<uint8_t>(a[i] ^ b[i]));
  }
  return diff == 0U && a.size() == b.size();
}

StatusOr<std::string> ScramSha256Session::HandleClientFirst(
    std::string_view sasl_initial_payload, std::string_view server_nonce_b64,
    std::span<const uint8_t> salt, uint32_t iterations) {
  initialized_ = false;
  if (iterations == 0 || salt.empty() || !IsValidScramNonce(server_nonce_b64)) {
    return InvalidArg("invalid SCRAM server parameters");
  }
  const size_t nul = sasl_initial_payload.find('\0');
  if (nul == std::string_view::npos || nul + 5 > sasl_initial_payload.size() ||
      sasl_initial_payload.substr(0, nul) != "SCRAM-SHA-256") {
    return (nul != std::string_view::npos &&
            nul + 5 <= sasl_initial_payload.size())
               ? StatusError(StatusCode::kNotImplemented,
                             "unsupported SASL mechanism")
               : InvalidArg("invalid SASLInitialResponse message");
  }
  ASSIGN_OR_RETURN(uint32_t, raw_len,
                   ReadUint32(sasl_initial_payload, nul + 1));
  const auto len = std::bit_cast<int32_t>(raw_len);
  if (len < 0 ||
      sasl_initial_payload.size() != nul + 5 + static_cast<size_t>(len)) {
    return InvalidArg("invalid SASLInitialResponse client data length");
  }
  const std::string_view cf =
      sasl_initial_payload.substr(nul + 5, static_cast<size_t>(len));
  const std::string_view bare =
      cf.size() >= 3 ? cf.substr(3) : std::string_view{};
  if (cf.find('\0') != std::string_view::npos ||
      (!cf.starts_with("n,,") && !cf.starts_with("y,,")) || bare.empty()) {
    return InvalidArg(cf.find('\0') != std::string_view::npos
                          ? "invalid NUL in SCRAM client-first-message"
                      : (!cf.starts_with("n,,") && !cf.starts_with("y,,"))
                          ? "unsupported SCRAM GS2 header or channel binding"
                          : "empty SCRAM client-first-message-bare");
  }
  std::string_view ignored_user, c_nonce;
  RETURN_IF_FAIL(ParseScramTwoAttrs(bare, 'n', 'r', &ignored_user, &c_nonce));
  if (!IsValidScramNonce(c_nonce)) {
    return InvalidArg("invalid SCRAM client nonce");
  }
  gs2_header_ = std::string(cf.substr(0, 3));
  client_first_bare_ = std::string(bare);
  combined_nonce_ = std::string(c_nonce) + std::string(server_nonce_b64);
  salt_.assign(salt.begin(), salt.end());
  iterations_ = iterations;
  server_first_message_ = "r=" + combined_nonce_ + ",s=" + Base64Encode(salt_) +
                          ",i=" + std::to_string(iterations_);
  initialized_ = true;
  return server_first_message_;
}

ScramSha256Session::VerifyResult ScramSha256Session::VerifyClientFinal(
    std::string_view client_final_message, std::string_view expected_password) {
  auto err = [](std::string m) {
    return VerifyResult{.status = VerifyStatus::kProtocolError,
                        .payload = std::move(m)};
  };
  if (!initialized_) {
    return err("SCRAM session is not awaiting final message");
  }
  initialized_ = false;
  if (client_final_message.empty() ||
      client_final_message.find('\0') != std::string_view::npos) {
    return err("invalid SCRAM client-final-message");
  }
  const size_t sep = client_final_message.rfind(",p=");
  if (sep == std::string_view::npos || sep == 0) {
    return err("missing SCRAM client proof");
  }
  const std::string_view no_proof = client_final_message.substr(0, sep);
  const std::string_view proof_b64 = client_final_message.substr(sep + 3);
  if (proof_b64.empty() || proof_b64.find(',') != std::string_view::npos) {
    return err("malformed SCRAM client proof");
  }
  std::string_view cb_b64, nonce;
  if (const Status st = ParseScramTwoAttrs(no_proof, 'c', 'r', &cb_b64, &nonce);
      st != Status::kSuccess) {
    return err(st.GetMessage());
  }
  const auto dec_cb = Base64Decode(cb_b64), dec_p = Base64Decode(proof_b64);
  if (!dec_cb.has_value() || !dec_p.has_value()) {
    return err(!dec_cb.has_value() ? "invalid SCRAM channel-binding base64"
                                   : "invalid SCRAM proof base64");
  }
  if (!ConstantTimeBytesEqual(BytesView(*dec_cb), gs2_header_) ||
      !ConstantTimeBytesEqual(nonce, combined_nonce_) || dec_p->size() != 32U) {
    return VerifyResult{.status = VerifyStatus::kAuthFailed,
                        .payload = "password authentication failed"};
  }
  auto salted = Pbkdf2HmacSha256(expected_password, salt_, iterations_);
  auto ckey = HmacSha256(BytesView(salted), "Client Key");
  auto skey = Sha256(BytesView(ckey));
  std::string auth_msg = client_first_bare_ + "," + server_first_message_ +
                         "," + std::string(no_proof);
  auto csig = HmacSha256(BytesView(skey), auth_msg);
  std::array<uint8_t, 32> rkey{};
  for (size_t i = 0; i < 32; ++i) {
    rkey[i] = (*dec_p)[i] ^ csig[i];
  }
  auto rskey = Sha256(BytesView(rkey));
  const bool ok = ConstantTimeBytesEqual(BytesView(rskey), BytesView(skey));
  std::string sfinal;
  if (ok) {
    auto svk = HmacSha256(BytesView(salted), "Server Key");
    sfinal = "v=" + Base64Encode(HmacSha256(BytesView(svk), auth_msg));
    SecureZeroBytes(svk.data(), svk.size());
  }
  for (auto* a : {&salted, &ckey, &skey, &csig, &rkey, &rskey}) {
    SecureZeroBytes(a->data(), a->size());
  }
  if (!auth_msg.empty()) {
    SecureZeroBytes(auth_msg.data(), auth_msg.size());
  }
  return ok ? VerifyResult{.status = VerifyStatus::kOk,
                           .payload = std::move(sfinal)}
            : VerifyResult{.status = VerifyStatus::kAuthFailed,
                           .payload = "password authentication failed"};
}

}  // namespace tinylamb::pgwire
