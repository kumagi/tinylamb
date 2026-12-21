/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/value.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <ostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/decoder.hpp"
#include "common/encoder.hpp"
#include "common/hash.hpp"
#include "common/json_string.hpp"
#include "common/log_message.hpp"
#include "common/platform/endian.hpp"
#include "common/serdes.hpp"
#include "common/string_util.hpp"
#include "common/value_type.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/out_of_line_ref.hpp"
#include "type/vector.hpp"

namespace tinylamb {

struct ValuePayload {
  enum class Kind : uint8_t {
    kString = 0,
    kArray = 1,
    kStruct = 2,
    kInterval = 3
  };
  explicit ValuePayload(Kind k) : kind(k) {}
  std::atomic<size_t> references{1};
  Kind kind;
};

struct StringPayload : ValuePayload {
  explicit StringPayload(std::string text_in)
      : ValuePayload(Kind::kString), text(std::move(text_in)) {}
  std::string text;
  // 0 = uncomputed; UINT64_MAX = disabled after Mutable()/Take() alias.
  std::atomic<uint64_t> hash{0};
};

struct ArrayPayload : ValuePayload {
  ArrayPayload(std::string t, std::vector<Value> e)
      : ValuePayload(Kind::kArray),
        element_sql_type(std::move(t)),
        elements(std::move(e)) {}
  std::string element_sql_type;
  std::vector<Value> elements;
};

struct StructPayload : ValuePayload {
  explicit StructPayload(std::vector<std::pair<std::string, Value>> f)
      : ValuePayload(Kind::kStruct), fields(std::move(f)) {}
  std::vector<std::pair<std::string, Value>> fields;
};

struct IntervalPayload : ValuePayload {
  explicit IntervalPayload(const IntervalValue& iv)
      : ValuePayload(Kind::kInterval), interval(iv) {}
  IntervalValue interval;
};

namespace {

using SC = StatusCode;
using SV = std::string_view;
using VT = ValueType;

// NOLINTBEGIN(cppcoreguidelines-pro-type-static-cast-downcast)
template <typename T, ValuePayload::Kind K>
T* AsPayload(ValuePayload* p) noexcept {
  return p != nullptr && p->kind == K ? static_cast<T*>(p) : nullptr;
}
inline StringPayload* AsStr(ValuePayload* p) noexcept {
  return AsPayload<StringPayload, ValuePayload::Kind::kString>(p);
}

void DeletePayload(ValuePayload* p) noexcept {
  switch (p->kind) {
    case ValuePayload::Kind::kString:
      std::unique_ptr<StringPayload>(static_cast<StringPayload*>(p)).reset();
      return;
    case ValuePayload::Kind::kArray:
      std::unique_ptr<ArrayPayload>(static_cast<ArrayPayload*>(p)).reset();
      return;
    case ValuePayload::Kind::kStruct:
      std::unique_ptr<StructPayload>(static_cast<StructPayload*>(p)).reset();
      return;
    case ValuePayload::Kind::kInterval:
      std::unique_ptr<IntervalPayload>(static_cast<IntervalPayload*>(p))
          .reset();
      return;
  }
}
// NOLINTEND(cppcoreguidelines-pro-type-static-cast-downcast)

template <typename TextArg>
void AssignStringPayload(OwnedValuePayload& owner, ValuePayload*& slot,
                         TextArg&& text) {
  if (text.empty()) {
    owner.clear();
    return;
  }
  if (auto* s = AsStr(slot);
      s != nullptr && s->references.load(std::memory_order_acquire) == 1) {
    const bool mut = s->hash.load(std::memory_order_relaxed) == UINT64_MAX;
    if (!mut) {
      s->hash.store(0, std::memory_order_relaxed);
    }
    if constexpr (std::is_same_v<TextArg, std::string>) {
      s->text = std::forward<TextArg>(text);
    } else if (!mut && s->text.capacity() > 4096 &&
               text.size() * 4 < s->text.capacity()) {
      s->text = std::string(text);
      s->text.shrink_to_fit();
    } else {
      s->text.assign(text);
    }
    return;
  }
  // Copy before releasing shared storage: text may alias our own buffer.
  auto next =
      std::make_unique<StringPayload>(std::string(std::forward<TextArg>(text)));
  owner.clear();
  slot = next.release();
}

constexpr uint64_t HashInt64Bits(uint64_t bits) noexcept {
  bits ^= bits >> 33;
  bits *= 0xff51afd7ed558ccdULL;
  return bits ^ (bits >> 33);
}

uint64_t HashStringView(SV text) {
  constexpr uint64_t kMul = 0x100000001b3ULL;
  uint64_t h = 0xcbf29ce484222325ULL ^ (text.size() * kMul);
  const auto* p = reinterpret_cast<const unsigned char*>(text.data());
  size_t n = text.size();
  for (; n >= 8; p += 8, n -= 8) {
    uint64_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    h = (h ^ w) * kMul;
  }
  if (n >= 4) {
    uint32_t w = 0;
    std::memcpy(&w, p, sizeof(w));
    h = (h ^ w) * kMul;
    p += 4;
    n -= 4;
  }
  while (n-- != 0) {
    h = (h ^ *p++) * kMul;
  }
  h = HashInt64Bits(h);
  return h == 0 ? 0xD1B54A32D192ED03ULL : h;
}

Status Corrupt(SV m) { return StatusError(SC::kCorrupt, std::string(m)); }
Status TooBig(SV m) { return StatusError(SC::kTooBigData, std::string(m)); }
Status InvalidArg(SV m) {
  return StatusError(SC::kInvalidArgument, std::string(m));
}
Status InfErr(SV m) { return StatusError(SC::kIsInfinity, std::string(m)); }

constexpr size_t kMaxContainerCount = size_t{1} << 20;
constexpr size_t kMaxBinStrLen = std::numeric_limits<bin_size_t>::max();

template <typename T>
int Cmp3(T a, T b) noexcept {
  return a < b ? -1 : (b < a ? 1 : 0);
}

const std::vector<Value> kEmptyArrayElements{};
const std::vector<std::pair<std::string, Value>> kEmptyStructFields{};
constexpr IntervalValue kZeroInterval{};

enum AggFlag : uint8_t { kStat = 1, kTwoIn = 2, kSketch = 4 };
struct AggMeta {
  constexpr AggMeta(const char* n, int8_t r, uint8_t f)
      : name(n), res(r), flags(f) {}
  const char* name;
  int8_t res;
  uint8_t flags;
};
constexpr int8_t kNoRes = -1;
constexpr int8_t kI64 = static_cast<int8_t>(VT::kInt64);
constexpr int8_t kStr = static_cast<int8_t>(VT::kVarChar);
constexpr int8_t kDbl = static_cast<int8_t>(VT::kDouble);
constexpr int8_t kArr = static_cast<int8_t>(VT::kArray);

constexpr std::array<AggMeta, 47> kAggMeta = {{
    {"COUNT", kI64, 0},
    {"SUM", kNoRes, 0},
    {"AVG", kDbl, 0},
    {"MIN", kNoRes, 0},
    {"MAX", kNoRes, 0},
    {"LOGICAL_AND", kNoRes, 0},
    {"LOGICAL_OR", kNoRes, 0},
    {"ARRAY_AGG", kArr, 0},
    {"STRING_AGG", kStr, 0},
    {"COUNTIF", kI64, 0},
    {"ANY_VALUE", kNoRes, 0},
    {"VAR_SAMP", kDbl, kStat},
    {"VAR_POP", kDbl, kStat},
    {"STDDEV_SAMP", kDbl, kStat},
    {"STDDEV_POP", kDbl, kStat},
    {"COVAR_SAMP", kDbl, kStat | kTwoIn},
    {"COVAR_POP", kDbl, kStat | kTwoIn},
    {"CORR", kDbl, kStat | kTwoIn},
    {"APPROX_QUANTILES", kArr, kSketch},
    {"BIT_AND", kNoRes, 0},
    {"BIT_OR", kNoRes, 0},
    {"BIT_XOR", kNoRes, 0},
    {"ARRAY_CONCAT_AGG", kArr, 0},
    {"ELEMENTWISE_SUM", kArr, 0},
    {"ELEMENTWISE_AVG", kArr, 0},
    {"APPROX_TOP_COUNT", kArr, kSketch},
    {"APPROX_TOP_SUM", kArr, kSketch},
    {"HLL_COUNT.INIT", kStr, kSketch},
    {"HLL_COUNT.MERGE", kI64, kSketch},
    {"HLL_COUNT.MERGE_PARTIAL", kStr, kSketch},
    {"KLL_QUANTILES.INIT_INT64", kStr, kSketch},
    {"KLL_QUANTILES.INIT_UINT64", kStr, kSketch},
    {"KLL_QUANTILES.INIT_DOUBLE", kStr, kSketch},
    {"KLL_QUANTILES.MERGE_PARTIAL", kStr, kSketch},
    {"PERCENTILE_CONT", kDbl, 0},
    {"PERCENTILE_DISC", kNoRes, 0},
    {"APPROX_COUNT_DISTINCT", kI64, 0},
    {"MODE", kNoRes, 0},
    {"REGR_SLOPE", kDbl, kStat | kTwoIn},
    {"REGR_INTERCEPT", kDbl, kStat | kTwoIn},
    {"REGR_COUNT", kI64, kStat | kTwoIn},
    {"REGR_R2", kDbl, kStat | kTwoIn},
    {"REGR_AVGX", kDbl, kStat | kTwoIn},
    {"REGR_AVGY", kDbl, kStat | kTwoIn},
    {"REGR_SXX", kDbl, kStat | kTwoIn},
    {"REGR_SYY", kDbl, kStat | kTwoIn},
    {"REGR_SXY", kDbl, kStat | kTwoIn},
}};
static_assert(kAggMeta.size() ==
              static_cast<size_t>(AggregationType::kRegrSxy) + 1);
static_assert(
    SV(kAggMeta[static_cast<size_t>(AggregationType::kRegrSxy)].name) ==
    "REGR_SXY");

const AggMeta* FindAggMeta(AggregationType t) noexcept {
  const auto i = static_cast<size_t>(t);
  return i < kAggMeta.size() ? &kAggMeta[i] : nullptr;
}

bool ViewInsideOwned(SV owned, SV view) noexcept {
  return !owned.empty() &&
         !std::less<const char*>{}(view.data(), owned.data()) &&
         !std::less<const char*>{}(owned.data() + owned.size(),
                                   view.data() + view.size());
}

void AssignSlowPayload(Value& dst, const Value& src, Value* move_src) {
  auto transfer = [&] {
    if (move_src != nullptr) {
      dst.owned_data = std::move(move_src->owned_data);
    } else {
      dst.owned_data = src.owned_data;
    }
  };
  if (src.type != VT::kVarChar && src.type != VT::kBytes) {
    transfer();
    return;
  }
  const SV view = src.value.varchar_value, owned = src.owned_data;
  if (view.empty()) {
    dst.owned_data.clear();
    dst.value.varchar_value = {};
  } else if (ViewInsideOwned(owned, view) &&
             (owned.size() <= 4096 || view.size() * 4 > owned.size() ||
              src.owned_data.HasRetainedMutableReference())) {
    transfer();
    dst.value.varchar_value = view;
    return;
  } else {
    dst.owned_data.assign(view);
    dst.value.varchar_value = dst.owned_data;
  }
  if (move_src != nullptr) {
    move_src->owned_data.clear();
  }
}

struct ScopedDepthGuard {
  size_t& depth;
  explicit ScopedDepthGuard(size_t& d) noexcept : depth(d) { ++depth; }
  ~ScopedDepthGuard() { --depth; }
  ScopedDepthGuard(const ScopedDepthGuard&) = delete;
  ScopedDepthGuard(ScopedDepthGuard&&) = delete;
  ScopedDepthGuard& operator=(const ScopedDepthGuard&) = delete;
  ScopedDepthGuard& operator=(ScopedDepthGuard&&) = delete;
};

size_t ChildSerializedSize(const Value& child) noexcept {
  return 1 + (child.IsNull() ? 0 : 1 + child.Size());
}

void SerializeChild(char*& cursor, const Value& child) {
  if (child.IsNull()) {
    *cursor++ = 0;
    return;
  }
  *cursor++ = 1;
  *cursor++ = static_cast<char>(EncodeValueTag(child.type, child.Collation()));
  cursor += child.Serialize(cursor);
}

template <bool Construct>
size_t WalkSerializedValue(const char* src, VT as_type, Value* dst,
                           Status* out_status, size_t depth = 0) {
  auto fail = [&](Status s) -> size_t {
    if constexpr (Construct) {
      dst->SetNull();
    }
    *out_status = std::move(s);
    return 0;
  };
  if constexpr (Construct) {
    if (static_cast<uint8_t>(as_type) > static_cast<uint8_t>(kMaxValueType)) {
      return fail(Corrupt("corrupt value type tag"));
    }
    dst->type = as_type;
    std::ignore = dst->SetCollation(0);
  }
  switch (as_type) {
    case VT::kNull:
      if constexpr (Construct) {
        dst->owned_data.clear();
      }
      *out_status = InvalidArg(Construct ? "Cannot parse without type."
                                         : "Cannot skip without type.");
      return 0;
    case VT::kInt64:
      return Construct ? DeserializeInteger(src, &dst->value.int_value)
                       : sizeof(int64_t);
    case VT::kDate: {
      if constexpr (!Construct) {
        return sizeof(int64_t);
      }
      int64_t days = 0;
      const size_t n = DeserializeInteger(src, &days);
      if (days < kDateMinDays || days > kDateMaxDays) {
        return fail(Corrupt("corrupt date: day count out of range"));
      }
      dst->value.int_value = days;
      return n;
    }
    case VT::kTime: {
      if constexpr (!Construct) {
        return sizeof(int64_t);
      }
      int64_t nanos = 0;
      const size_t n = DeserializeInteger(src, &nanos);
      if (!IsValidTimeNanos(nanos)) {
        return fail(Corrupt("corrupt time: nanoseconds out of range"));
      }
      dst->value.int_value = nanos;
      return n;
    }
    case VT::kTimestamp:
    case VT::kDatetime: {
      if constexpr (!Construct) {
        return kTimestampSerializedSize;
      }
      int64_t seconds = 0;
      uint32_t raw_nanos = 0;
      const size_t n1 = DeserializeInteger(src, &seconds);
      const size_t n2 = DeserializeU32(src + n1, &raw_nanos);
      if (raw_nanos >= static_cast<uint32_t>(kNanosPerSecond)) {
        return fail(
            Corrupt(as_type == VT::kTimestamp
                        ? "corrupt timestamp: nanoseconds out of range"
                        : "corrupt datetime: nanoseconds out of range"));
      }
      const TimestampValue ts{.seconds = seconds,
                              .nanos = static_cast<int32_t>(raw_nanos),
                              .reserved = 0};
      if (!ts.IsValid()) {
        return fail(Corrupt(as_type == VT::kTimestamp
                                ? "corrupt timestamp: seconds out of range"
                                : "corrupt datetime: seconds out of range"));
      }
      dst->value.timestamp_value = ts;
      return n1 + n2;
    }
    case VT::kInterval: {
      if constexpr (!Construct) {
        return kIntervalSerializedSize;
      }
      IntervalValue iv;
      const char* cur = src;
      cur += DeserializeInteger(cur, &iv.months);
      cur += DeserializeInteger(cur, &iv.days);
      cur += DeserializeInteger(cur, &iv.nanos);
      dst->owned_data.SetInterval(std::make_unique<IntervalPayload>(iv));
      return static_cast<size_t>(cur - src);
    }
    case VT::kDouble:
      return Construct ? DeserializeDouble(src, &dst->value.double_value)
                       : sizeof(double);
    case VT::kNumeric: {
      if constexpr (!Construct) {
        return Numeric128::kSerializedSize;
      }
      auto dec = Numeric128::TryDeserialize({src, Numeric128::kSerializedSize});
      if (!dec.HasValue()) {
        return fail(dec.GetStatus());
      }
      dst->value.numeric_value = dec.Value();
      return Numeric128::kSerializedSize;
    }
    case VT::kVarChar:
    case VT::kBytes: {
      if constexpr (!Construct) {
        bin_size_t len = 0;
        DeserializeU16(src, &len);
        return sizeof(bin_size_t) + len;
      }
      SV sv;
      const size_t n = DeserializeStringView(src, &sv);
      dst->owned_data.assign(sv);
      dst->value.varchar_value = dst->owned_data;
      return n;
    }
    case VT::kArray:
    case VT::kStruct: {
      const bool is_arr = as_type == VT::kArray;
      auto arr_err = [is_arr](SV s) {
        return Corrupt(
            std::string(is_arr ? "corrupt array" : "corrupt struct").append(s));
      };
      if (depth >= Value::kMaxArrayNestingDepth) {
        return fail(arr_err(": nesting depth exceeded"));
      }
      if constexpr (Construct) {
        dst->owned_data.clear();
      }
      const char* cur = src;
      uint32_t count = 0;
      cur += DeserializeU32(cur, &count);
      if (count > kMaxContainerCount) {
        *out_status = arr_err(is_arr ? " element count" : " field count");
        return 0;
      }
      SV sql_type;
      if (is_arr) {
        cur += DeserializeStringView(cur, &sql_type);
      }
      std::vector<Value> elems;
      std::vector<std::pair<std::string, Value>> fields;
      if constexpr (Construct) {
        const size_t cap = std::min<uint32_t>(count, 1024);
        is_arr ? elems.reserve(cap) : fields.reserve(cap);
      }
      Value dummy;
      for (uint32_t i = 0; i < count; ++i) {
        SV name;
        if (!is_arr) {
          cur += DeserializeStringView(cur, &name);
        }
        Value& target =
            Construct
                ? (is_arr
                       ? elems.emplace_back()
                       : fields.emplace_back(std::string(name), Value{}).second)
                : dummy;
        if (*cur++ == 0) {
          continue;
        }
        VT ct = VT::kNull;
        uint8_t cc = 0;
        if (!DecodeValueTag(static_cast<uint8_t>(*cur++), &ct, &cc)) {
          *out_status = Status::kCorrupt;
          return 0;
        }
        cur += WalkSerializedValue<Construct>(cur, ct, &target, out_status,
                                              depth + 1);
        if (*out_status == Status::kSuccess && Construct &&
            !target.SetCollation(cc)) {
          *out_status = Status::kCorrupt;
        }
        if (*out_status != Status::kSuccess) {
          return 0;
        }
      }
      if constexpr (Construct) {
        is_arr ? dst->owned_data.SetArray(std::make_unique<ArrayPayload>(
                     std::string(sql_type), std::move(elems)))
               : dst->owned_data.SetStruct(
                     std::make_unique<StructPayload>(std::move(fields)));
      }
      return static_cast<size_t>(cur - src);
    }
  }
  *out_status = Corrupt("undefined type");
  return 0;
}

void AppendStructFieldJson(std::string& out, const Value& field) {
  if (field.IsNull()) {
    out += "null";
  } else if (field.type == VT::kVarChar) {
    json_text::AppendJsonString(out, field.AsStringView());
  } else if (field.type == VT::kDate) {
    json_text::AppendJsonString(
        out, FormatDateDaysForDisplay(field.value.int_value));
  } else if (field.type == VT::kTimestamp || field.type == VT::kDatetime ||
             field.type == VT::kTime || field.type == VT::kInterval) {
    json_text::AppendJsonString(out, field.AsString());
  } else if (field.type == VT::kBytes) {
    if (field.IsVector()) {
      if (auto fmt = FormatVectorText(field.AsBytesView()); fmt.HasValue()) {
        out += fmt.MoveValue();
        return;
      }
    }
    json_text::AppendJsonString(out, field.AsBytesView());
  } else if (field.type == VT::kDouble) {
    const double d = field.value.double_value;
    out += std::isnan(d)
               ? "\"NaN\""
               : (std::isinf(d) ? (d > 0 ? "\"Infinity\"" : "\"-Infinity\"")
                                : FormatDoubleShortest(d));
  } else {
    out += field.AsString();
  }
}

void StepDepth(char ch, int& depth) noexcept {
  depth += (ch == '<' || ch == '(')
               ? 1
               : ((ch == '>' || ch == ')') && depth > 0 ? -1 : 0);
}

SV StripStructFieldName(SV field) {
  if (field.front() == '`') {
    const size_t close = field.find('`', 1);
    if (close != SV::npos && close + 1 < field.size()) {
      const auto rest = TrimAsciiWhitespace(field.substr(close + 1));
      return rest.empty() ? field : rest;
    }
    return field;
  }
  int fdepth = 0;
  for (size_t i = 0; i < field.size(); ++i) {
    const char ch = field[i];
    if (fdepth == 0 && (ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r')) {
      const auto rest = TrimAsciiWhitespace(field.substr(i + 1));
      if (!rest.empty() && !(IdentifierEquals(field.substr(0, i), "DOUBLE") &&
                             IdentifierEquals(rest, "PRECISION"))) {
        return rest;
      }
      break;
    }
    StepDepth(ch, fdepth);
  }
  return field;
}

std::string CanonicalArrayElementType(SV raw, size_t depth = 0) {
  const SV type = TrimAsciiWhitespace(raw);
  if (type.empty() || depth >= Value::kMaxArrayNestingDepth) {
    return std::string(type);
  }
  if (IdentifierEquals(type.substr(0, 6), "ARRAY<") && type.back() == '>') {
    return "ARRAY<" +
           CanonicalArrayElementType(type.substr(6, type.size() - 7),
                                     depth + 1) +
           ">";
  }
  if (IdentifierEquals(type.substr(0, 7), "STRUCT<") && type.back() == '>') {
    const auto inner = TrimAsciiWhitespace(type.substr(7, type.size() - 8));
    if (inner.empty()) {
      return "STRUCT<>";
    }
    std::string out = "STRUCT<";
    size_t start = 0;
    int bdepth = 0;
    bool in_bt = false, first = true;
    auto emit = [&](SV f_raw) {
      const auto f = TrimAsciiWhitespace(f_raw);
      if (f.empty()) {
        return;
      }
      if (!first) {
        out += ", ";
      }
      first = false;
      out += CanonicalArrayElementType(StripStructFieldName(f), depth + 1);
    };
    for (size_t i = 0; i < inner.size(); ++i) {
      const char ch = inner[i];
      if (ch == '`') {
        in_bt = !in_bt;
      } else if (!in_bt) {
        if (ch == ',' && bdepth == 0) {
          emit(inner.substr(start, i - start));
          start = i + 1;
        } else {
          StepDepth(ch, bdepth);
        }
      }
    }
    emit(inner.substr(start));
    out.push_back('>');
    return out;
  }
  const std::string bare =
      AsciiToUpper(TrimAsciiWhitespace(type.substr(0, type.find('('))));
  static constexpr std::array<std::pair<SV, const char*>, 12> kAliases = {{
      {"DOUBLE", "FLOAT64"},
      {"DOUBLE PRECISION", "FLOAT64"},
      {"FLOAT", "FLOAT64"},
      {"FLOAT64", "FLOAT64"},
      {"REAL", "FLOAT64"},
      {"BIGINT", "INT64"},
      {"INTEGER", "INT64"},
      {"INT", "INT64"},
      {"INT64", "INT64"},
      {"VARCHAR", "STRING"},
      {"TEXT", "STRING"},
      {"STRING", "STRING"},
  }};
  for (const auto& [k, v] : kAliases) {
    if (bare == k) {
      return v;
    }
  }
  return AsciiToUpper(type);
}

std::optional<int> TryCompareIntervalValues(const Value& a, const Value& b,
                                            bool require_space) {
  const SV s1 = a.value.varchar_value, s2 = b.value.varchar_value;
  if (require_space && (!ViewContainsSpace(s1) || !ViewContainsSpace(s2))) {
    return std::nullopt;
  }
  auto iv1 = IntervalValue::TryParse(s1), iv2 = IntervalValue::TryParse(s2);
  return (iv1.HasValue() && iv2.HasValue())
             ? std::optional<int>(Cmp3(iv1.Value(), iv2.Value()))
             : std::nullopt;
}

std::optional<Numeric128> ToNumericForCmp(const Value& v) noexcept {
  if (v.type == VT::kNumeric) {
    return v.value.numeric_value;
  }
  if (v.type == VT::kInt64) {
    return v.IsUnsigned() ? Numeric128::FromUint64(
                                static_cast<uint64_t>(v.value.int_value), 0)
                          : Numeric128::FromInt64(v.value.int_value, 0);
  }
  return std::nullopt;
}

std::optional<int> CompareNumericDomain(const Value& a, const Value& b,
                                        bool allow_int_double) noexcept {
  const auto ta = a.type, tb = b.type;
  if (ta == VT::kInt64 && tb == VT::kInt64) {
    if (a.IsUnsigned() || b.IsUnsigned()) {
      if (!a.IsUnsigned() && a.value.int_value < 0) {
        return -1;
      }
      if (!b.IsUnsigned() && b.value.int_value < 0) {
        return 1;
      }
      return Cmp3(static_cast<uint64_t>(a.value.int_value),
                  static_cast<uint64_t>(b.value.int_value));
    }
    return Cmp3(a.value.int_value, b.value.int_value);
  }
  if (ta == VT::kDouble && tb == VT::kDouble) {
    const double x = a.value.double_value, y = b.value.double_value;
    return (std::isnan(x) || std::isnan(y))
               ? ((std::isnan(x) && std::isnan(y)) ? 0
                                                   : (std::isnan(x) ? -1 : 1))
               : Cmp3(x, y);
  }
  if (!allow_int_double && ((ta == VT::kInt64 && tb == VT::kDouble) ||
                            (ta == VT::kDouble && tb == VT::kInt64))) {
    return std::nullopt;
  }
  if (const auto na = ToNumericForCmp(a)) {
    if (const auto nb = ToNumericForCmp(b)) {
      return Numeric128::Compare(*na, *nb);
    }
    if (tb == VT::kDouble) {
      return std::isnan(b.value.double_value)
                 ? 1
                 : na->CompareWithDouble(b.value.double_value);
    }
  } else if (ta == VT::kDouble && (tb == VT::kNumeric || tb == VT::kInt64)) {
    if (const auto c = CompareNumericDomain(b, a, allow_int_double)) {
      return -*c;
    }
  }
  return std::nullopt;
}

StatusOr<int> CompareContainerOrder(const Value& a, const Value& b,
                                    bool for_order_by) {
  const bool is_array = a.type == VT::kArray;
  if (is_array) {
    const std::string at = CanonicalArrayElementType(a.ArrayElementSqlType());
    const std::string bt = CanonicalArrayElementType(b.ArrayElementSqlType());
    if (at != bt) {
      return at < bt ? -1 : 1;
    }
  }
  const size_t na =
      is_array ? a.ArrayElements().size() : a.StructFields().size();
  const size_t nb =
      is_array ? b.ArrayElements().size() : b.StructFields().size();
  const size_t n = std::min(na, nb);
  for (size_t i = 0; i < n; ++i) {
    const Value& l =
        is_array ? a.ArrayElements()[i] : a.StructFields()[i].second;
    const Value& r =
        is_array ? b.ArrayElements()[i] : b.StructFields()[i].second;
    if (for_order_by) {
      if (const int c = CompareForOrderBy(l, r); c != 0) {
        return c;
      }
      continue;
    }
    if (l == r) {
      continue;
    }
    if (l.IsNull() || r.IsNull()) {
      return l.IsNull() ? -1 : 1;
    }
    if (!is_array && ((l.type == VT::kInt64 && r.type == VT::kDouble) ||
                      (l.type == VT::kDouble && r.type == VT::kInt64))) {
      if (const auto cmp = CompareNumericDomain(l, r, true);
          cmp.has_value() && *cmp != 0) {
        return *cmp < 0 ? -1 : 1;
      }
      continue;
    }
    ASSIGN_OR_RETURN(bool, lt, l.TryLess(r));
    return lt ? -1 : 1;
  }
  return Cmp3(na, nb);
}

constexpr uint8_t kMemcomparableUint64 = 6;
constexpr uint8_t kMemcomparableInterval = 7;
constexpr uint8_t kMemcomparableBytes = 8;
constexpr uint8_t kMemcomparableVector = 9;
constexpr uint8_t kMemcomparableStruct = 10;
constexpr uint8_t kMemcomparableNumeric = 11;
constexpr uint8_t kMemcomparableTimestamp = 12;
constexpr uint8_t kMemcomparableDatetime = 13;
constexpr uint8_t kMemcomparableTime = 14;

template <typename UInt>
UInt BswapBe(UInt v) noexcept {
  if constexpr (sizeof(UInt) == 2) {
    return be16toh(v);
  } else if constexpr (sizeof(UInt) == 4) {
    return be32toh(v);
  } else {
    return be64toh(v);
  }
}

template <typename UInt>
bool ReadBe(const char*& p, const char* end, UInt* out) noexcept {
  if (static_cast<size_t>(end - p) < sizeof(UInt)) {
    return false;
  }
  UInt be = 0;
  std::memcpy(&be, p, sizeof(be));
  p += sizeof(be);
  *out = BswapBe(be);
  return true;
}

template <typename UInt>
void AppendBe(std::string& out, UInt val) {
  const UInt be = BswapBe(val);
  out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

size_t MemcomparableVarcharSize(size_t size) noexcept {
  return size == 0 ? 10 : 1 + ((size + 7) / 8 * 9);
}

size_t EncodeMemcomparableVarcharTo(char* dst, uint8_t tag, SV in) noexcept {
  dst[0] = static_cast<char>(tag);
  if (in.empty()) {
    std::memset(dst + 1, 0, 9);
    return 10;
  }
  char* d = dst + 1;
  const char* src = in.data();
  const size_t size = in.size();
  for (size_t i = 0;; i += 8) {
    if (9 <= size - i) {
      std::memcpy(d, src, 8);
      d += 8;
      src += 8;
      *d++ = 9;
    } else {
      std::memcpy(d, src, size - i);
      std::memset(d + (size - i), 0, 8 - (size - i));
      d += 8;
      *d++ = static_cast<char>((size % 8) + (size % 8 == 0 ? 8 : 0));
      return static_cast<size_t>(d - dst);
    }
  }
}

Status AppendMemcomparable(const Value& v, std::string* out) {
  switch (v.type) {
    case VT::kVarChar:
      if (v.IsInterval()) {
        ASSIGN_OR_RETURN(IntervalValue, iv,
                         IntervalValue::TryParse(v.value.varchar_value));
        out->push_back(static_cast<char>(kMemcomparableInterval));
        for (int64_t part : {iv.months, iv.days, iv.nanos}) {
          AppendBe(*out, static_cast<uint64_t>(part) ^ (uint64_t{1} << 63));
        }
        return Status::kSuccess;
      }
      [[fallthrough]];
    case VT::kBytes:
    case VT::kNull:
    case VT::kInt64:
    case VT::kDate:
    case VT::kDouble: {
      const size_t n =
          v.type == VT::kNull
              ? 1
              : ((v.type == VT::kVarChar || v.type == VT::kBytes)
                     ? MemcomparableVarcharSize(v.value.varchar_value.size())
                     : 9);
      const size_t off = out->size();
      out->resize(off + n);
      std::ignore = v.EncodeMemcomparableFormatTo(out->data() + off);
      return Status::kSuccess;
    }
    case VT::kTime: {
      if (!IsValidTimeNanos(v.value.int_value)) {
        return Corrupt("corrupt time: nanoseconds out of range");
      }
      const size_t off = out->size();
      out->resize(off + 1 + sizeof(int64_t));
      std::ignore = v.EncodeMemcomparableFormatTo(out->data() + off);
      return Status::kSuccess;
    }
    case VT::kTimestamp:
    case VT::kDatetime: {
      if (!v.value.timestamp_value.IsValid()) {
        return Corrupt(v.type == VT::kTimestamp
                           ? "corrupt timestamp: value out of range"
                           : "corrupt datetime: value out of range");
      }
      const size_t off = out->size();
      out->resize(off + 1 + kTimestampSerializedSize);
      std::ignore = v.EncodeMemcomparableFormatTo(out->data() + off);
      return Status::kSuccess;
    }
    case VT::kInterval: {
      const size_t off = out->size();
      out->resize(off + 1 + kIntervalSerializedSize);
      std::ignore = v.EncodeMemcomparableFormatTo(out->data() + off);
      return Status::kSuccess;
    }
    case VT::kNumeric:
      out->push_back(static_cast<char>(kMemcomparableNumeric));
      v.value.numeric_value.AppendMemcomparable(out);
      return Status::kSuccess;
    case VT::kArray:
    case VT::kStruct: {
      const bool is_arr = v.type == VT::kArray;
      const size_t count =
          is_arr ? v.ArrayElements().size() : v.StructFields().size();
      if (count > kMaxContainerCount) {
        return TooBig(is_arr ? "array has too many elements to encode"
                             : "struct has too many fields to encode");
      }
      out->push_back(static_cast<char>(is_arr ? static_cast<uint8_t>(VT::kArray)
                                              : kMemcomparableStruct));
      AppendBe(*out, static_cast<uint32_t>(count));
      if (is_arr) {
        const std::string et =
            CanonicalArrayElementType(v.ArrayElementSqlType());
        if (et.size() > kMaxBinStrLen) {
          return TooBig("array type name too long to encode");
        }
        out->append(et);
        out->push_back('\0');
      }
      for (size_t i = 0; i < count; ++i) {
        if (!is_arr) {
          const std::string& name = v.StructFields()[i].first;
          if (name.size() > kMaxBinStrLen) {
            return TooBig("struct field name too long to encode");
          }
          AppendBe(*out, static_cast<uint16_t>(name.size()));
          out->append(name);
        }
        const Value& child =
            is_arr ? v.ArrayElements()[i] : v.StructFields()[i].second;
        out->push_back(child.IsNull() ? 0 : 1);
        if (!child.IsNull()) {
          RETURN_IF_FAIL(AppendMemcomparable(child, out));
        }
      }
      return Status::kSuccess;
    }
  }
  CHECK_MSG(false, "undefined type");
  return Status::kSuccess;
}

StatusOr<size_t> DecodeMemcomparableVarchar(const char* src, const char* end,
                                            std::string* dst) {
  dst->clear();
  for (const char* const init = src;;) {
    if (static_cast<size_t>(end - src) < 9) {
      return Corrupt("corrupt memcomparable varchar: truncated");
    }
    const auto flag = static_cast<unsigned char>(src[8]);
    if (flag == 9) {
      dst->append(src, 8);
      src += 9;
      continue;
    }
    const auto zeroes = [](const char* a, const char* b) {
      return std::all_of(a, b, [](char c) { return c == '\0'; });
    };
    if (flag > 8 || (flag == 0 && (src != init || !zeroes(src, src + 8)))) {
      return Corrupt("corrupt memcomparable varchar length");
    }
    if (flag > 0 && !zeroes(src + flag, src + 8)) {
      return Corrupt("corrupt memcomparable varchar padding");
    }
    dst->append(src, flag);
    return static_cast<size_t>((src + 9) - init);
  }
}

StatusOr<size_t> DecodeMemcomparableNumeric(const char* src, const char* end,
                                            Numeric128* dst) {
  const auto bad = [](SV m) {
    return Corrupt(std::string("corrupt memcomparable numeric: ") += m);
  };
  if (src == end) {
    return bad("truncated");
  }
  const char* cursor = src;
  const auto sign = static_cast<uint8_t>(*cursor++);
  if (sign == 0x80U) {
    *dst = Numeric128::Zero(0);
    return 1;
  }
  if (sign != 0xFFU && sign != 0x00U) {
    return bad("invalid sign byte");
  }
  const bool neg = (sign == 0x00U);
  if (cursor == end) {
    return bad("missing exponent");
  }
  const auto raw_exp = static_cast<uint8_t>(*cursor++);
  const int exp =
      static_cast<int>(neg ? static_cast<uint8_t>(~raw_exp) : raw_exp) - 64;
  if (exp < -37 || exp > 38) {
    return bad("exponent out of range");
  }
  const uint8_t term = neg ? uint8_t{0xFF} : uint8_t{0x00};
  std::string digits;
  digits.reserve(Numeric128::kMaxPrecision);
  bool found_term = false;
  while (cursor < end) {
    const auto raw = static_cast<uint8_t>(*cursor++);
    if (raw == term) {
      found_term = true;
      break;
    }
    const uint8_t d = neg ? static_cast<uint8_t>(~raw) : raw;
    if (d < 1 || d > 10 || digits.size() >= Numeric128::kMaxPrecision) {
      return bad("invalid digit");
    }
    digits.push_back(static_cast<char>('0' + (d - 1)));
  }
  if (!found_term || digits.empty() || digits.front() == '0') {
    return bad("malformed mantissa");
  }
  const int scale = std::max(static_cast<int>(digits.size()) - exp, 0);
  if (std::cmp_greater(scale, Numeric128::kMaxScale)) {
    return bad("scale out of range");
  }
  std::string decimal = (neg ? "-0." : "0.") + digits + 'e';
  AppendInteger(decimal, exp);
  auto parsed = Numeric128::Parse(decimal, Numeric128::kMaxPrecision,
                                  static_cast<uint8_t>(scale));
  if (!parsed.HasValue()) {
    return bad(parsed.GetStatus().GetMessage());
  }
  *dst = parsed.Value();
  return static_cast<size_t>(cursor - src);
}

StatusOr<size_t> DecodeMemcomparableValue(SV src, Value* out, size_t depth) {
  const char* cursor = src.data();
  const char* const end = src.data() + src.size();
  if (cursor == end) {
    return Corrupt("corrupt memcomparable value: empty buffer");
  }
  const auto prefix = static_cast<uint8_t>(*cursor++);
  switch (prefix) {
    case static_cast<uint8_t>(VT::kNull):
      return 1;
    case static_cast<uint8_t>(VT::kInt64):
    case kMemcomparableUint64:
    case static_cast<uint8_t>(VT::kDate): {
      uint64_t raw = 0;
      if (!ReadBe(cursor, end, &raw)) {
        return Corrupt(prefix == kMemcomparableUint64
                           ? "corrupt memcomparable uint64: truncated"
                           : "corrupt memcomparable integer: truncated");
      }
      const auto val = static_cast<int64_t>(
          prefix == kMemcomparableUint64 ? raw : (raw ^ (uint64_t{1} << 63)));
      if (prefix == static_cast<uint8_t>(VT::kDate)) {
        if (val < kDateMinDays || val > kDateMaxDays) {
          return Corrupt("corrupt memcomparable date: day count out of range");
        }
        out->type = VT::kDate;
      } else {
        out->type = VT::kInt64;
        if (prefix == kMemcomparableUint64) {
          out->SetUnsigned();
        }
      }
      out->value.int_value = val;
      return 1 + sizeof(int64_t);
    }
    case kMemcomparableTime: {
      uint64_t raw = 0;
      if (!ReadBe(cursor, end, &raw)) {
        return Corrupt("corrupt memcomparable time: truncated");
      }
      const auto nanos = static_cast<int64_t>(raw ^ (uint64_t{1} << 63));
      if (!IsValidTimeNanos(nanos)) {
        return Corrupt("corrupt memcomparable time: nanoseconds out of range");
      }
      out->SetTimeNanos(nanos);
      return 1 + sizeof(int64_t);
    }
    case kMemcomparableTimestamp:
    case kMemcomparableDatetime: {
      const bool is_ts = prefix == kMemcomparableTimestamp;
      uint64_t raw_sec = 0;
      uint32_t raw_ns = 0;
      if (!ReadBe(cursor, end, &raw_sec) || !ReadBe(cursor, end, &raw_ns)) {
        return Corrupt(is_ts ? "corrupt memcomparable timestamp: truncated"
                             : "corrupt memcomparable datetime: truncated");
      }
      if (raw_ns >= static_cast<uint32_t>(kNanosPerSecond)) {
        return Corrupt(
            is_ts ? "corrupt memcomparable timestamp: nanoseconds out of range"
                  : "corrupt memcomparable datetime: nanoseconds out of range");
      }
      const TimestampValue ts{
          .seconds = static_cast<int64_t>(raw_sec ^ (uint64_t{1} << 63)),
          .nanos = static_cast<int32_t>(raw_ns),
          .reserved = 0};
      if (!ts.IsValid()) {
        return Corrupt(
            is_ts ? "corrupt memcomparable timestamp: seconds out of range"
                  : "corrupt memcomparable datetime: seconds out of range");
      }
      if (is_ts) {
        out->SetTimestamp(ts);
      } else {
        out->SetDatetime(ts);
      }
      return 1 + kTimestampSerializedSize;
    }
    case kMemcomparableInterval: {
      IntervalValue iv;
      for (int64_t* part : {&iv.months, &iv.days, &iv.nanos}) {
        uint64_t raw = 0;
        if (!ReadBe(cursor, end, &raw)) {
          return Corrupt("corrupt memcomparable integer: truncated");
        }
        *part = static_cast<int64_t>(raw ^ (uint64_t{1} << 63));
      }
      // B.2a keeps legacy tagged-VARCHAR decode so existing INTERVAL index
      // scans stay compatible; flip to Value::Interval(iv) with B.2b/B.2c.
      ASSIGN_OR_RETURN(std::string, text, iv.TryToString());
      *out = Value(std::move(text)).WithInterval();
      return static_cast<size_t>(cursor - src.data());
    }
    case static_cast<uint8_t>(VT::kVarChar):
    case kMemcomparableBytes:
    case kMemcomparableVector: {
      ASSIGN_OR_RETURN(
          size_t, len,
          DecodeMemcomparableVarchar(cursor, end, &out->owned_data.Mutable()));
      out->type = prefix == static_cast<uint8_t>(VT::kVarChar) ? VT::kVarChar
                                                               : VT::kBytes;
      if (prefix == kMemcomparableVector) {
        out->SetVector();
      }
      out->value.varchar_value = out->owned_data;
      return len + 1;
    }
    case static_cast<uint8_t>(VT::kDouble): {
      uint64_t code = 0;
      if (!ReadBe(cursor, end, &code)) {
        return Corrupt("corrupt memcomparable double: truncated");
      }
      code = (code & (uint64_t{1} << 63)) != 0 ? (code ^ (1ULL << 63)) : ~code;
      out->type = VT::kDouble;
      std::memcpy(&out->value.double_value, &code, sizeof(double));
      return 1 + sizeof(double);
    }
    case kMemcomparableNumeric: {
      Numeric128 num;
      ASSIGN_OR_RETURN(size_t, len,
                       DecodeMemcomparableNumeric(cursor, end, &num));
      out->SetNumeric(num);
      return len + 1;
    }
    case static_cast<uint8_t>(VT::kArray):
    case kMemcomparableStruct: {
      const bool is_arr = prefix == static_cast<uint8_t>(VT::kArray);
      auto mem_err = [is_arr](SV tail) {
        return Corrupt(std::string(is_arr ? "corrupt memcomparable array"
                                          : "corrupt memcomparable struct") +=
                       tail);
      };
      if (depth >= Value::kMaxArrayNestingDepth) {
        return mem_err(": nesting depth exceeded");
      }
      const char* p = cursor;
      uint32_t count = 0;
      if (!ReadBe(p, end, &count)) {
        return mem_err(": truncated");
      }
      std::string sql_type;
      if (is_arr) {
        const SV rem(p, static_cast<size_t>(end - p));
        const size_t nul = rem.find('\0');
        if (nul >= kMaxBinStrLen) {
          return Corrupt("corrupt memcomparable array type name");
        }
        sql_type = CanonicalArrayElementType(rem.substr(0, nul));
        p += nul + 1;
      }
      if (count > kMaxContainerCount || std::cmp_greater(count, end - p)) {
        return mem_err(is_arr ? " element count" : " field count");
      }
      std::vector<Value> elems;
      std::vector<std::pair<std::string, Value>> fields;
      is_arr ? elems.reserve(count) : fields.reserve(count);
      for (uint32_t i = 0; i < count; ++i) {
        std::string name;
        if (!is_arr) {
          uint16_t name_len = 0;
          if (!ReadBe(p, end, &name_len) ||
              static_cast<size_t>(end - p) < size_t{name_len} + 1) {
            return mem_err(": truncated");
          }
          name.assign(p, name_len);
          p += name_len;
        }
        if (p == end) {
          return mem_err(": truncated");
        }
        Value child;
        if (const auto pres = static_cast<uint8_t>(*p++); pres == 1) {
          ASSIGN_OR_RETURN(
              size_t, adv,
              DecodeMemcomparableValue({p, static_cast<size_t>(end - p)},
                                       &child, depth + 1));
          if (child.IsNull()) {
            return mem_err(is_arr ? " non-null element is null"
                                  : " non-null field is null");
          }
          p += adv;
        } else if (pres != 0) {
          return mem_err(is_arr ? " element presence" : " field presence");
        }
        if (is_arr) {
          elems.push_back(std::move(child));
        } else {
          fields.emplace_back(std::move(name), std::move(child));
        }
      }
      *out = is_arr ? Value::Array(std::move(elems), std::move(sql_type))
                    : Value::Struct(std::move(fields));
      return static_cast<size_t>(p - src.data());
    }
    default:
      return Corrupt("broken data");
  }
}

StatusOr<Value> EvalMixedSignedUnsignedArith(const Value& lhs, const Value& rhs,
                                             BinaryOperation op,
                                             const char* sym) {
  __extension__ using I128 = __int128;
  __extension__ using U128 = unsigned __int128;
  const auto exact = [](const Value& v) -> I128 {
    return v.IsUnsigned()
               ? static_cast<I128>(static_cast<uint64_t>(v.value.int_value))
               : static_cast<I128>(v.value.int_value);
  };
  const I128 a = exact(lhs), b = exact(rhs);
  if (op == BinaryOperation::kDivide || op == BinaryOperation::kModulo) {
    if (lhs.IsUnsigned() && b < 0) {
      return InvalidArg(
          op == BinaryOperation::kDivide
              ? "DIV with a negative divisor and UINT64 is invalid"
              : "MOD with a negative divisor and UINT64 is invalid");
    }
    if (b == 0) {
      return InfErr("division by zero");
    }
  }
  I128 r = 0;
  bool ovf = false;
  if (op == BinaryOperation::kAdd) {
    r = a + b;
  } else if (op == BinaryOperation::kSubtract) {
    r = a - b;
  } else if (op == BinaryOperation::kDivide) {
    r = a / b;
  } else if (op == BinaryOperation::kModulo) {
    r = a % b;
  } else {
#ifdef __clang_analyzer__
    r = a * b;
#else
    ovf = __builtin_mul_overflow(a, b, &r);
#endif
  }
  if (!ovf) {
    if (r < 0 && r >= static_cast<I128>(std::numeric_limits<int64_t>::min())) {
      return Value(static_cast<int64_t>(r));
    }
    if (r >= 0 && static_cast<uint64_t>(static_cast<U128>(r) >> 64) == 0U) {
      return Value(std::bit_cast<int64_t>(static_cast<uint64_t>(r)))
          .WithUnsigned();
    }
  }
  return InfErr(std::string("integer overflow on '") + sym + "'");
}

struct ArithOpSpec {
  constexpr ArithOpSpec(BinaryOperation o, const char* s, const char* m)
      : op(o), sym(s), mismatch_msg(m) {}
  BinaryOperation op;
  const char* sym;
  const char* mismatch_msg;
};

constexpr std::array<ArithOpSpec, 8> kArithSpecs = {{
    {BinaryOperation::kAdd, "+", "Different types cannot be added."},
    {BinaryOperation::kSubtract, "-", "Different types cannot be subtracted."},
    {BinaryOperation::kMultiply, "*", "Different types cannot be multiplied."},
    {BinaryOperation::kDivide, "/", "Different types cannot be divided."},
    {BinaryOperation::kModulo, "%", "Different types cannot do modulo."},
    {BinaryOperation::kAnd, "&", "Different types cannot do AND."},
    {BinaryOperation::kOr, "|", "Different types cannot do OR."},
    {BinaryOperation::kXor, "^", "Different types cannot do XOR."},
}};

const ArithOpSpec* FindArithSpec(BinaryOperation op) noexcept {
  for (const auto& s : kArithSpecs) {
    if (s.op == op) {
      return &s;
    }
  }
  return nullptr;
}

template <typename Int>
bool IntOverflowOp(BinaryOperation op, Int a, Int b, Int* out) noexcept {
  return op == BinaryOperation::kAdd        ? __builtin_add_overflow(a, b, out)
         : op == BinaryOperation::kSubtract ? __builtin_sub_overflow(a, b, out)
                                            : __builtin_mul_overflow(a, b, out);
}

uint64_t HashDoubleCanonical(double d) noexcept {
  if (std::isnan(d)) {
    return std::hash<int64_t>()(0x7ff8000000000000LL);
  }
  if (d == 0.0) {
    return HashInt64Bits(0);
  }
  if (std::isfinite(d) && std::trunc(d) == d) {
    if (d >= -9223372036854775808.0 && d < 9223372036854775808.0) {
      return HashInt64Bits(static_cast<uint64_t>(static_cast<int64_t>(d)));
    }
    if (d >= 9223372036854775808.0 && d < 18446744073709551616.0) {
      return HashInt64Bits(static_cast<uint64_t>(d));
    }
  }
  return std::hash<double>()(d);
}

}  // namespace

size_t OwnedValuePayload::RetainedHeapBytes() const noexcept {
  if (payload_ == nullptr) {
    return 0;
  }
  constexpr size_t kOverhead = 96;
  auto cap = [](const std::string& s) {
    return std::max(s.size(), s.capacity());
  };
  if (const auto* s = AsStr(payload_)) {
    return kOverhead + cap(s->text);
  }
  if (const auto* a = Array()) {
    size_t n = kOverhead + cap(a->element_sql_type) +
               (a->elements.capacity() * sizeof(Value));
    for (const Value& e : a->elements) {
      n += e.owned_data.RetainedHeapBytes();
    }
    return n;
  }
  if (const auto* st = Struct()) {
    size_t n = kOverhead +
               (st->fields.capacity() * sizeof(std::pair<std::string, Value>));
    for (const auto& [name, f] : st->fields) {
      n += cap(name) + f.owned_data.RetainedHeapBytes();
    }
    return n;
  }
  if (Interval() != nullptr) {
    return kOverhead + sizeof(IntervalValue);
  }
  return 0;
}

OwnedValuePayload::OwnedValuePayload(std::string text) {
  if (!text.empty()) {
    payload_ = std::make_unique<StringPayload>(std::move(text)).release();
  }
}
OwnedValuePayload::OwnedValuePayload(const OwnedValuePayload& other)
    : payload_(other.payload_) {
  if (payload_ != nullptr) {
    payload_->references.fetch_add(1, std::memory_order_relaxed);
  }
}
OwnedValuePayload& OwnedValuePayload::operator=(
    const OwnedValuePayload& other) {
  if (this != &other && payload_ != other.payload_) {
    if (other.payload_ != nullptr) {
      other.payload_->references.fetch_add(1, std::memory_order_relaxed);
    }
    clear();
    payload_ = other.payload_;
  }
  return *this;
}
OwnedValuePayload& OwnedValuePayload::operator=(std::string text) {
  AssignStringPayload(*this, payload_, std::move(text));
  return *this;
}
void OwnedValuePayload::Release() noexcept {
  ValuePayload* prev = std::exchange(payload_, nullptr);
  if (prev->references.fetch_sub(1, std::memory_order_acq_rel) == 1) {
    DeletePayload(prev);
  }
}
bool OwnedValuePayload::empty() const {
  const auto* s = AsStr(payload_);
  return s == nullptr || s->text.empty();
}
OwnedValuePayload::operator SV() const {
  const auto* s = AsStr(payload_);
  return s == nullptr ? SV("") : SV(s->text);
}
std::string& OwnedValuePayload::Mutable() {
  auto* s = AsStr(payload_);
  if (s == nullptr || s->references.load(std::memory_order_acquire) != 1) {
    auto next =
        std::make_unique<StringPayload>(s != nullptr ? s->text : std::string{});
    clear();
    s = next.release();
    payload_ = s;
  }
  s->hash.store(UINT64_MAX, std::memory_order_relaxed);
  return s->text;
}
bool OwnedValuePayload::HasRetainedMutableReference() const noexcept {
  const auto* s = AsStr(payload_);
  return s != nullptr && s->hash.load(std::memory_order_relaxed) == UINT64_MAX;
}
void OwnedValuePayload::assign(SV text) {
  AssignStringPayload(*this, payload_, text);
}
std::string OwnedValuePayload::Take() {
  auto* s = AsStr(payload_);
  if (s == nullptr) {
    return {};
  }
  if (s->references.load(std::memory_order_acquire) == 1) {
    s->hash.store(UINT64_MAX, std::memory_order_relaxed);
    return std::move(s->text);
  }
  return s->text;
}
void OwnedValuePayload::SetArray(
    std::unique_ptr<ArrayPayload> payload) noexcept {
  clear();
  payload_ = payload.release();
}
ArrayPayload* OwnedValuePayload::Array() const noexcept {
  return AsPayload<ArrayPayload, ValuePayload::Kind::kArray>(payload_);
}
void OwnedValuePayload::SetStruct(
    std::unique_ptr<StructPayload> payload) noexcept {
  clear();
  payload_ = payload.release();
}
StructPayload* OwnedValuePayload::Struct() const noexcept {
  return AsPayload<StructPayload, ValuePayload::Kind::kStruct>(payload_);
}
void OwnedValuePayload::SetInterval(
    std::unique_ptr<IntervalPayload> payload) noexcept {
  clear();
  payload_ = payload.release();
}
IntervalPayload* OwnedValuePayload::Interval() const noexcept {
  return AsPayload<IntervalPayload, ValuePayload::Kind::kInterval>(payload_);
}
uint64_t OwnedValuePayload::StringHash(SV text) const {
  auto* owned = AsStr(payload_);
  if (owned == nullptr || owned->text.data() != text.data() ||
      owned->text.size() != text.size()) {
    return HashStringView(text);
  }
  const uint64_t cached = owned->hash.load(std::memory_order_relaxed);
  if (cached != 0 && cached != UINT64_MAX) {
    return cached;
  }
  const uint64_t h = HashStringView(text);
  if (cached != UINT64_MAX && h != UINT64_MAX) {
    owned->hash.store(h, std::memory_order_relaxed);
  }
  return h;
}

std::string ToString(UnaryOperation type) {
  static constexpr std::array<const char*, 9> kNames = {
      "IS NULL",     "IS NOT NULL", "IS TRUE",
      "IS NOT TRUE", "IS FALSE",    "IS NOT FALSE",
      "NOT",         "-",           "~"};
  const auto i = static_cast<size_t>(type);
  return i < kNames.size() ? kNames[i] : "UNKNOWN";
}
std::string ToString(AggregationType type) {
  const AggMeta* m = FindAggMeta(type);
  return m != nullptr ? m->name : "UNKNOWN";
}
bool IsStatisticalAggregate(AggregationType type) {
  const AggMeta* m = FindAggMeta(type);
  return m != nullptr && (m->flags & kStat) != 0;
}
bool IsTwoInputStatAggregate(AggregationType type) {
  const AggMeta* m = FindAggMeta(type);
  return m != nullptr && (m->flags & kTwoIn) != 0;
}
bool IsSketchAggregate(AggregationType type) {
  const AggMeta* m = FindAggMeta(type);
  return m != nullptr && (m->flags & kSketch) != 0;
}
std::optional<VT> CanonicalAggregateResultKind(AggregationType type) {
  const AggMeta* m = FindAggMeta(type);
  return (m != nullptr && m->res >= 0)
             ? std::optional<VT>(static_cast<VT>(m->res))
             : std::nullopt;
}
bool IsExtendedAggregate(AggregationType type) {
  return type >= AggregationType::kAnyValue;
}

Value::Value(int int_val) : Value(static_cast<int64_t>(int_val)) {}
Value::Value(int64_t int_val) {
  type = VT::kInt64;
  value.int_value = int_val;
}
Value::Value(std::string&& str_val) : owned_data(std::move(str_val)) {
  type = VT::kVarChar;
  value.varchar_value = owned_data;
}
Value::Value(double double_value) {
  type = VT::kDouble;
  value.double_value = double_value;
}
Value Value::Bytes(std::string bytes) {
  Value r;
  r.SetBytes(std::move(bytes));
  return r;
}
Value Value::Bytes(SV bytes) {
  Value r;
  r.CopyFromBytesView(bytes);
  return r;
}
StatusOr<Value> Value::TryDate(SV date) {
  ASSIGN_OR_RETURN(int64_t, days, TryParseDateDays(date));
  return DateFromDays(days);
}
Value Value::DateFromDays(int64_t days) {
  Value r;
  r.type = VT::kDate;
  r.value.int_value =
      std::clamp(days, int64_t{kDateMinDays}, int64_t{kDateMaxDays});
  return r;
}
int64_t Value::DateDays() const {
  CHECK_MSG(type == VT::kDate, "DATE value required");
  return value.int_value;
}
StatusOr<Value> Value::TryTimestamp(int64_t seconds, int64_t nanos) {
  ASSIGN_OR_RETURN(TimestampValue, ts, TryMakeTimestamp(seconds, nanos));
  return Timestamp(ts);
}
Value Value::Timestamp(TimestampValue ts) {
  Value r;
  r.SetTimestamp(ts);
  return r;
}
StatusOr<Value> Value::TryDatetime(int64_t seconds, int64_t nanos) {
  auto dt = TryMakeTimestamp(seconds, nanos);
  if (!dt.HasValue()) {
    return InvalidArg("DATETIME value out of range");
  }
  return Datetime(dt.Value());
}
Value Value::Datetime(TimestampValue dt) {
  Value r;
  r.SetDatetime(dt);
  return r;
}
StatusOr<Value> Value::TryTimeFromNanos(int64_t nanos) {
  if (!IsValidTimeNanos(nanos)) {
    return InvalidArg("TIME value out of range");
  }
  return TimeFromNanos(nanos);
}
Value Value::TimeFromNanos(int64_t nanos) {
  Value r;
  r.SetTimeNanos(nanos);
  return r;
}
Value Value::Interval(const IntervalValue& iv) {
  Value r;
  r.SetIntervalValue(iv);
  return r;
}
void Value::SetTimestamp(TimestampValue ts) {
  ts.reserved = 0;
  CHECK_MSG(ts.IsValid(), "TIMESTAMP value out of range");
  ResetScalar(VT::kTimestamp);
  value.timestamp_value = ts;
}
void Value::SetDatetime(TimestampValue dt) {
  dt.reserved = 0;
  CHECK_MSG(dt.IsValid(), "DATETIME value out of range");
  ResetScalar(VT::kDatetime);
  value.timestamp_value = dt;
}
void Value::SetTimeNanos(int64_t nanos) {
  CHECK_MSG(IsValidTimeNanos(nanos), "TIME value out of range");
  ResetScalar(VT::kTime);
  value.int_value = nanos;
}
void Value::SetIntervalValue(const IntervalValue& iv) {
  owned_data.SetInterval(std::make_unique<IntervalPayload>(iv));
  type = VT::kInterval;
  collation_ = 0;
}
const IntervalValue& Value::AsInterval() const {
  if (type != VT::kInterval) {
    ThrowAsTemporal("AsInterval called on non-interval value");
  }
  const IntervalPayload* p = owned_data.Interval();
  return p != nullptr ? p->interval : kZeroInterval;
}
Value Value::Array(std::vector<Value> elements, std::string element_sql_type) {
  Value r;
  r.type = VT::kArray;
  r.owned_data.SetArray(std::make_unique<ArrayPayload>(
      std::move(element_sql_type), std::move(elements)));
  return r;
}
const std::vector<Value>& Value::ArrayElements() const {
  return owned_data.Array() != nullptr ? owned_data.Array()->elements
                                       : kEmptyArrayElements;
}
const std::string& Value::ArrayElementSqlType() const {
  static const std::string kEmpty;
  return owned_data.Array() != nullptr ? owned_data.Array()->element_sql_type
                                       : kEmpty;
}
Value Value::Struct(std::vector<std::pair<std::string, Value>> fields) {
  Value r;
  r.type = VT::kStruct;
  r.owned_data.SetStruct(std::make_unique<StructPayload>(std::move(fields)));
  return r;
}
Value Value::Numeric(Numeric128 v) {
  Value r;
  r.SetNumeric(v);
  return r;
}
const std::vector<std::pair<std::string, Value>>& Value::StructFields() const {
  return owned_data.Struct() != nullptr ? owned_data.Struct()->fields
                                        : kEmptyStructFields;
}

void Value::InitCopySlow(const Value& o) {
  collation_ = o.collation_;
  AssignSlowPayload(*this, o, nullptr);
}
void Value::InitMoveSlow(Value& o) {
  collation_ = o.collation_;
  AssignSlowPayload(*this, o, &o);
  o.type = VT::kNull;
}
Value& Value::CopyAssignSlow(const Value& rhs) {
  type = rhs.type;
  value = rhs.value;
  collation_ = rhs.collation_;
  AssignSlowPayload(*this, rhs, nullptr);
  return *this;
}
Value& Value::MoveAssignSlow(Value& o) {
  type = o.type;
  value = o.value;
  collation_ = o.collation_;
  AssignSlowPayload(*this, o, &o);
  o.type = VT::kNull;
  return *this;
}

std::string Value::MoveString() {
  if (type != VT::kVarChar && type != VT::kBytes) {
    throw std::runtime_error("MoveString called on non-varchar value");
  }
  const bool keep_mut = owned_data.HasRetainedMutableReference();
  const SV owned = owned_data, visible = value.varchar_value;
  std::string result =
      owned.data() == visible.data() && owned.size() == visible.size()
          ? owned_data.Take()
          : std::string(visible);
  if (!keep_mut) {
    owned_data.clear();
  }
  type = VT::kNull;
  collation_ = 0;
  value.int_value = 0;
  return result;
}

bool Value::Truthy() const {
  if (IsNull()) {
    return false;
  }
  if (type == VT::kInt64) {
    return value.int_value != 0;
  }
  if (type == VT::kDouble) {
    return value.double_value != 0.0;
  }
  return type != VT::kNumeric || !value.numeric_value.IsZero();
}

size_t Value::Size() const {
  switch (type) {
    case VT::kNull:
      return 1;
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return sizeof(int64_t);
    case VT::kTimestamp:
    case VT::kDatetime:
      return kTimestampSerializedSize;
    case VT::kInterval:
      return kIntervalSerializedSize;
    case VT::kVarChar:
    case VT::kBytes:
      return SerializeSize(value.varchar_value);
    case VT::kDouble:
      return sizeof(double);
    case VT::kNumeric:
      return Numeric128::kSerializedSize;
    case VT::kArray: {
      size_t bytes = sizeof(uint32_t) + SerializeSize(ArrayElementSqlType());
      for (const Value& element : ArrayElements()) {
        bytes += ChildSerializedSize(element);
      }
      return bytes;
    }
    case VT::kStruct: {
      size_t bytes = sizeof(uint32_t);
      for (const auto& [name, field] : StructFields()) {
        bytes += SerializeSize(name) + ChildSerializedSize(field);
      }
      return bytes;
    }
  }
  return 0;
}

Status Value::CheckSerializable() const {
  return CheckSerializableWithDepth(0);
}

Status Value::CheckLogicalSerializable() const {
  if (type == VT::kBytes || (type == VT::kVarChar && !IsInterval())) {
    return value.varchar_value.size() > kMaxOutOfLineValueBytes
               ? TooBig("value exceeds maximum out-of-line byte length")
               : Status::kSuccess;
  }
  return CheckSerializableWithDepth(0);
}

Status Value::CheckSerializableWithDepth(size_t depth) const {
  if ((type == VT::kArray || type == VT::kStruct) &&
      depth >= kMaxArrayNestingDepth) {
    return TooBig("array nesting depth exceeds persistence limit");
  }
  switch (type) {
    case VT::kNull:
    case VT::kInt64:
    case VT::kDate:
    case VT::kDouble:
    case VT::kNumeric:
    case VT::kInterval:
      return Status::kSuccess;
    case VT::kTime:
      return IsValidTimeNanos(value.int_value)
                 ? Status::kSuccess
                 : Corrupt("corrupt time: nanoseconds out of range");
    case VT::kTimestamp:
    case VT::kDatetime:
      return value.timestamp_value.IsValid()
                 ? Status::kSuccess
                 : Corrupt(type == VT::kTimestamp
                               ? "corrupt timestamp: value out of range"
                               : "corrupt datetime: value out of range");
    case VT::kVarChar:
    case VT::kBytes:
      return value.varchar_value.size() > kMaxBinStrLen
                 ? TooBig("string too long to serialize")
                 : Status::kSuccess;
    case VT::kArray:
      if (ArrayElements().size() > kMaxContainerCount) {
        return TooBig("array element count exceeds persistence limit");
      }
      if (ArrayElementSqlType().size() > kMaxBinStrLen) {
        return TooBig("array type name too long to serialize");
      }
      for (const Value& e : ArrayElements()) {
        RETURN_IF_FAIL(e.CheckSerializableWithDepth(depth + 1));
      }
      return Status::kSuccess;
    case VT::kStruct:
      if (StructFields().size() > kMaxContainerCount) {
        return TooBig("struct field count exceeds persistence limit");
      }
      for (const auto& [name, field] : StructFields()) {
        if (name.size() > kMaxBinStrLen) {
          return TooBig("struct field name too long to serialize");
        }
        RETURN_IF_FAIL(field.CheckSerializableWithDepth(depth + 1));
      }
      return Status::kSuccess;
  }
  return Corrupt("invalid value type tag");
}

size_t Value::Serialize(char* dst) const {
  switch (type) {
    case VT::kNull:
      return SerializeNull(dst);
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return SerializeInteger(dst, value.int_value);
    case VT::kTimestamp:
    case VT::kDatetime: {
      const size_t n = SerializeInteger(dst, value.timestamp_value.seconds);
      return n + SerializeU32(dst + n, static_cast<uint32_t>(
                                           value.timestamp_value.nanos));
    }
    case VT::kInterval: {
      const IntervalValue& iv = AsInterval();
      char* cursor = dst;
      cursor += SerializeInteger(cursor, iv.months);
      cursor += SerializeInteger(cursor, iv.days);
      cursor += SerializeInteger(cursor, iv.nanos);
      return static_cast<size_t>(cursor - dst);
    }
    case VT::kVarChar:
    case VT::kBytes:
      return SerializeStringView(dst, value.varchar_value);
    case VT::kDouble:
      return SerializeDouble(dst, value.double_value);
    case VT::kNumeric:
      value.numeric_value.SerializeTo(dst);
      return Numeric128::kSerializedSize;
    case VT::kArray: {
      char* cursor = dst;
      const auto& elements = ArrayElements();
      cursor += SerializeU32(cursor, static_cast<uint32_t>(elements.size()));
      cursor += SerializeStringView(cursor, ArrayElementSqlType());
      for (const Value& element : elements) {
        SerializeChild(cursor, element);
      }
      return static_cast<size_t>(cursor - dst);
    }
    case VT::kStruct: {
      char* cursor = dst;
      const auto& fields = StructFields();
      cursor += SerializeU32(cursor, static_cast<uint32_t>(fields.size()));
      for (const auto& [name, field] : fields) {
        cursor += SerializeStringView(cursor, name);
        SerializeChild(cursor, field);
      }
      return static_cast<size_t>(cursor - dst);
    }
  }
  CHECK_MSG(false, "cannot serialize an invalid value type tag");
  return 0;
}

size_t Value::DeserializeInto(const char* src, VT as_type, Status* out_status) {
  return WalkSerializedValue<true>(src, as_type, this, out_status);
}
StatusOr<size_t> Value::TryDeserialize(const char* src, VT as_type) {
  Status s = Status::kSuccess;
  const size_t n = DeserializeInto(src, as_type, &s);
  return s == Status::kSuccess ? StatusOr<size_t>(n) : s;
}
size_t Value::SkipSerializedInto(const char* src, VT as_type,
                                 Status* out_status) {
  return WalkSerializedValue<false>(src, as_type, nullptr, out_status);
}
StatusOr<size_t> Value::TrySkipSerialized(const char* src, VT as_type) {
  Status s = Status::kSuccess;
  const size_t n = SkipSerializedInto(src, as_type, &s);
  return s == Status::kSuccess ? StatusOr<size_t>(n) : s;
}

std::string FormatDoubleShortest(double value) {
  if (std::isnan(value)) {
    return "nan";
  }
  if (std::isinf(value)) {
    return value > 0 ? "inf" : "-inf";
  }
  std::array<char, 64> buf{};
  auto [ptr, ec] = std::to_chars(buf.data(), buf.data() + buf.size(), value);
  return ec == std::errc()
             ? std::string(buf.data(), static_cast<size_t>(ptr - buf.data()))
             : std::to_string(value);
}

std::string Value::AsString() const {
  switch (type) {
    case VT::kNull:
      return "NULL";
    case VT::kInt64:
      return IsUnsigned()
                 ? std::to_string(static_cast<uint64_t>(value.int_value))
                 : std::to_string(value.int_value);
    case VT::kDate:
      return FormatDateDaysForDisplay(value.int_value);
    case VT::kTimestamp:
      return FormatTimestampForDisplay(value.timestamp_value);
    case VT::kDatetime:
      return FormatDatetimeForDisplay(value.timestamp_value);
    case VT::kTime:
      return FormatTimeNanosForDisplay(value.int_value);
    case VT::kInterval: {
      const IntervalValue& iv = AsInterval();
      if (auto s = iv.TryToString(); s.HasValue()) {
        return s.MoveValue();
      }
      return "INTERVAL(" + std::to_string(iv.months) + "," +
             std::to_string(iv.days) + "," + std::to_string(iv.nanos) + ")";
    }
    case VT::kVarChar: {
      std::string out;
      out.reserve(value.varchar_value.size() + 2);
      json_text::AppendJsonString(out, value.varchar_value);
      return out;
    }
    case VT::kBytes: {
      if (IsVector()) {
        if (auto fmt = FormatVectorText(value.varchar_value); fmt.HasValue()) {
          return fmt.MoveValue();
        }
      }
      static constexpr SV kHex = "0123456789abcdef";
      std::string out = "b\"";
      for (unsigned char b : value.varchar_value) {
        if (b == '\\' || b == '"') {
          out += {'\\', static_cast<char>(b)};
        } else if (b >= 0x20 && b <= 0x7E) {
          out.push_back(static_cast<char>(b));
        } else {
          out += {'\\', 'x', kHex[b >> 4], kHex[b & 0x0F]};
        }
      }
      out.push_back('"');
      return out;
    }
    case VT::kDouble:
      return FormatDoubleShortest(value.double_value);
    case VT::kNumeric:
      return value.numeric_value.ToString();
    case VT::kArray: {
      std::string out = "ARRAY<" + ArrayElementSqlType() + ">[";
      const auto& elements = ArrayElements();
      for (size_t i = 0; i < elements.size(); ++i) {
        if (i != 0) {
          out += ", ";
        }
        out += elements[i].AsString();
      }
      out.push_back(']');
      return out;
    }
    case VT::kStruct: {
      std::string out = "{";
      const auto& fields = StructFields();
      for (size_t i = 0; i < fields.size(); ++i) {
        if (i != 0) {
          out.push_back(',');
        }
        json_text::AppendJsonString(out, fields[i].first);
        out.push_back(':');
        AppendStructFieldJson(out, fields[i].second);
      }
      out.push_back('}');
      return out;
    }
  }
  CHECK_MSG(false, "undefined type");
  return "";
}

bool Value::EqualsSlow(const Value& rhs) const {
  if (const auto cmp = CompareNumericDomain(*this, rhs, true);
      cmp.has_value()) {
    return *cmp == 0;
  }
  if (type != rhs.type) {
    return false;
  }
  switch (type) {
    case VT::kNull:
      return true;
    case VT::kDate:
    case VT::kTime:
      return value.int_value == rhs.value.int_value;
    case VT::kTimestamp:
    case VT::kDatetime:
      return value.timestamp_value == rhs.value.timestamp_value;
    case VT::kInterval:
      return AsInterval() == rhs.AsInterval();
    case VT::kVarChar: {
      if (IsInterval() != rhs.IsInterval()) {
        return false;
      }
      if (value.varchar_value == rhs.value.varchar_value) {
        return true;
      }
      if (IsInterval()) {
        if (const auto cmp = TryCompareIntervalValues(*this, rhs, true)) {
          return *cmp == 0;
        }
      }
      return false;
    }
    case VT::kBytes:
      return IsVector() == rhs.IsVector() &&
             value.varchar_value == rhs.value.varchar_value;
    case VT::kArray:
      return CanonicalArrayElementType(ArrayElementSqlType()) ==
                 CanonicalArrayElementType(rhs.ArrayElementSqlType()) &&
             ArrayElements() == rhs.ArrayElements();
    case VT::kStruct: {
      using Field = std::pair<std::string, Value>;
      return std::ranges::equal(StructFields(), rhs.StructFields(), {},
                                &Field::second, &Field::second);
    }
    case VT::kInt64:
    case VT::kDouble:
    case VT::kNumeric:
      break;
  }
  CHECK_MSG(false, "undefined type");
  return false;
}

StatusOr<std::string> Value::TryEncodeMemcomparableFormat() const {
  std::string out;
  RETURN_IF_FAIL(AppendMemcomparable(*this, &out));
  return out;
}

void Value::ThrowAsInt64() {
  throw std::runtime_error("AsInt64 called on non-int64 value");
}
void Value::ThrowAsDouble() {
  throw std::runtime_error("AsDouble called on non-double value");
}
void Value::ThrowAsNumeric() {
  throw std::runtime_error("AsNumeric called on non-numeric value");
}
void Value::ThrowAsStringView() {
  throw std::runtime_error("AsStringView called on non-varchar value");
}
void Value::ThrowAsTemporal(const char* msg) { throw std::runtime_error(msg); }

size_t Value::EncodeMemcomparableFormatTo(char* dst) const {
  switch (type) {
    case VT::kNull:
      dst[0] = static_cast<char>(VT::kNull);
      return 1;
    case VT::kInt64:
      return IsUnsigned()
                 ? EncodeMemcomparableFormatUint64To(dst, value.int_value)
                 : EncodeMemcomparableFormatIntegerTo(dst, value.int_value);
    case VT::kDate: {
      const size_t n = EncodeMemcomparableFormatIntegerTo(dst, value.int_value);
      dst[0] = static_cast<char>(VT::kDate);
      return n;
    }
    case VT::kTime: {
      const size_t n = EncodeMemcomparableFormatIntegerTo(dst, value.int_value);
      dst[0] = static_cast<char>(kMemcomparableTime);
      return n;
    }
    case VT::kTimestamp:
    case VT::kDatetime: {
      const size_t n = EncodeMemcomparableFormatIntegerTo(
          dst, value.timestamp_value.seconds);
      dst[0] =
          static_cast<char>(type == VT::kTimestamp ? kMemcomparableTimestamp
                                                   : kMemcomparableDatetime);
      const uint32_t be_ns =
          htobe32(static_cast<uint32_t>(value.timestamp_value.nanos));
      std::memcpy(dst + n, &be_ns, sizeof(be_ns));
      return n + sizeof(be_ns);
    }
    case VT::kInterval: {
      const IntervalValue& iv = AsInterval();
      dst[0] = static_cast<char>(kMemcomparableInterval);
      char* p = dst + 1;
      for (const int64_t part : {iv.months, iv.days, iv.nanos}) {
        const uint64_t be =
            htobe64(static_cast<uint64_t>(part) ^ (uint64_t{1} << 63));
        std::memcpy(p, &be, sizeof(be));
        p += sizeof(be);
      }
      return 1 + kIntervalSerializedSize;
    }
    case VT::kVarChar:
      if (!IsInterval()) {
        return EncodeMemcomparableVarcharTo(
            dst, static_cast<uint8_t>(VT::kVarChar), value.varchar_value);
      }
      [[fallthrough]];
    case VT::kNumeric:
    case VT::kArray:
    case VT::kStruct: {
      const std::string encoded = EncodeMemcomparableFormat();
      return encoded.copy(dst, encoded.size());
    }
    case VT::kBytes:
      return EncodeMemcomparableVarcharTo(
          dst, IsVector() ? kMemcomparableVector : kMemcomparableBytes,
          value.varchar_value);
    case VT::kDouble:
      return EncodeMemcomparableFormatDoubleTo(dst, value.double_value);
  }
  throw std::runtime_error("undefined type");
}

size_t Value::DecodeMemcomparableFormatBounded(const char* src, size_t avail) {
  return ExcShimUnwrap<size_t>(
      Value().TryDecodeMemcomparableFormat(SV(src, avail)),
      "Value::DecodeMemcomparableFormatBounded");
}

StatusOr<size_t> Value::TryDecodeMemcomparableFormat(SV src) try {
  Value decoded;
  ASSIGN_OR_RETURN(size_t, n, DecodeMemcomparableValue(src, &decoded, 0));
  *this = std::move(decoded);
  return n;
} catch (const std::bad_alloc&) {
  return StatusError(SC::kMemoryLimitExceeded,
                     "out of memory decoding memcomparable value");
}

bool Value::LessSlow(const Value& rhs) const {
  return ExcShimUnwrap(TryLess(rhs), "Value::operator<");
}
int Value::CompareCollatedString(const Value& rhs) const {
  return CompareWithCollation(*this, rhs);
}

StatusOr<bool> Value::TryLess(const Value& rhs) const {
  if (const auto cmp = CompareNumericDomain(*this, rhs, false);
      cmp.has_value()) {
    return *cmp < 0;
  }
  if (type != rhs.type) {
    return InvalidArg("Different type cannot be compared.");
  }
  switch (type) {
    case VT::kNull:
      return InvalidArg("Unknown type cannot be compared.");
    case VT::kDate:
    case VT::kTime:
      return value.int_value < rhs.value.int_value;
    case VT::kTimestamp:
    case VT::kDatetime:
      return value.timestamp_value < rhs.value.timestamp_value;
    case VT::kInterval:
      return AsInterval() < rhs.AsInterval();
    case VT::kVarChar: {
      if (IsInterval() != rhs.IsInterval()) {
        return !IsInterval();
      }
      if (IsInterval()) {
        if (const auto cmp = TryCompareIntervalValues(*this, rhs, true)) {
          return *cmp < 0;
        }
      }
      return CompareWithCollation(*this, rhs) < 0;
    }
    case VT::kBytes:
      return IsVector() != rhs.IsVector()
                 ? !IsVector()
                 : value.varchar_value < rhs.value.varchar_value;
    case VT::kArray:
    case VT::kStruct: {
      ASSIGN_OR_RETURN(int, cmp, CompareContainerOrder(*this, rhs, false));
      return cmp < 0;
    }
    case VT::kInt64:
    case VT::kDouble:
    case VT::kNumeric:
      break;
  }
  return InvalidArg("undefined type");
}

StatusOr<bool> Value::TryGreater(const Value& rhs) const {
  return rhs.TryLess(*this);
}

StatusOr<Value> Value::TryArithmetic(const Value& rhs,
                                     BinaryOperation op) const {
  const ArithOpSpec* spec = FindArithSpec(op);
  if (spec == nullptr) {
    return InvalidArg("Cannot do arithmetic against this type");
  }
  if (type != rhs.type) {
    return InvalidArg(spec->mismatch_msg);
  }
  const bool any_u = IsUnsigned() || rhs.IsUnsigned();
  if (type == VT::kInt64) {
    const bool bit_op = op == BinaryOperation::kAnd ||
                        op == BinaryOperation::kOr ||
                        op == BinaryOperation::kXor;
    if (!bit_op && IsUnsigned() != rhs.IsUnsigned()) {
      return EvalMixedSignedUnsignedArith(*this, rhs, op, spec->sym);
    }
    const int64_t l = value.int_value, r = rhs.value.int_value;
    if (bit_op) {
      const int64_t bit =
          op == BinaryOperation::kAnd
              ? (l & r)
              : (op == BinaryOperation::kOr ? (l | r) : (l ^ r));
      return any_u ? Value(bit).WithUnsigned() : Value(bit);
    }
    auto run_int = [&]<typename Int>(Int a, Int b) -> StatusOr<Value> {
      Int out = 0;
      if (op == BinaryOperation::kDivide || op == BinaryOperation::kModulo) {
        const bool div = op == BinaryOperation::kDivide;
        if (b == 0) {
          return InfErr(div ? "division by zero" : "modulo by zero");
        }
        if constexpr (std::is_signed_v<Int>) {
          if (a == std::numeric_limits<int64_t>::min() && b == -1) {
            return InfErr(std::string("integer overflow on '") + spec->sym +
                          "'");
          }
        }
        out = div ? a / b : a % b;
      } else if (IntOverflowOp(op, a, b, &out)) {
        return InfErr(std::string("integer overflow on '") + spec->sym + "'");
      }
      Value res(static_cast<int64_t>(out));
      return std::is_unsigned_v<Int> ? res.WithUnsigned() : res;
    };
    return any_u ? run_int(static_cast<uint64_t>(l), static_cast<uint64_t>(r))
                 : run_int(l, r);
  }
  if (type == VT::kDouble && op <= BinaryOperation::kDivide) {
    const double l = value.double_value, r = rhs.value.double_value;
    if (op == BinaryOperation::kDivide && r == 0.0) {
      return InfErr("division by zero");
    }
    const double res =
        op == BinaryOperation::kAdd
            ? l + r
            : (op == BinaryOperation::kSubtract
                   ? l - r
                   : (op == BinaryOperation::kMultiply ? l * r : l / r));
    return (std::isfinite(l) && std::isfinite(r) && std::isinf(res))
               ? StatusOr<Value>(InfErr("double overflow"))
               : StatusOr<Value>(Value(res));
  }
  if (type == VT::kNumeric && op <= BinaryOperation::kModulo) {
    if (op == BinaryOperation::kModulo && rhs.value.numeric_value.IsZero()) {
      return InfErr("modulo by zero");
    }
    using NumFn =
        StatusOr<Numeric128> (*)(const Numeric128&, const Numeric128&);
    static constexpr std::array<NumFn, 5> kFns = {
        Numeric128::Add, Numeric128::Subtract, Numeric128::Multiply,
        Numeric128::Divide, Numeric128::Mod};
    ASSIGN_OR_RETURN(Numeric128, v,
                     kFns[static_cast<size_t>(op)](value.numeric_value,
                                                   rhs.value.numeric_value));
    return Value::Numeric(v);
  }
  if (type == VT::kVarChar && op == BinaryOperation::kAdd) {
    std::string s(value.varchar_value);
    s += rhs.value.varchar_value;
    return Value(std::move(s));
  }
  return InvalidArg(std::string("Cannot do '") + spec->sym +
                    "' against this type");
}

int CompareForOrderBy(const Value& a, const Value& b) {
  static constexpr std::array<int, kValueTypeCount> kRank = {
      0, 1, 4, 1, 5, 6, 7, 8, 1, 9, 10, 11, 12};
  auto rank_of = [](const Value& v) {
    const auto i = static_cast<size_t>(v.type);
    return i < kRank.size() ? kRank[i] : 16;
  };
  if (a.IsNull() || b.IsNull()) {
    return (a.IsNull() && b.IsNull()) ? 0 : (a.IsNull() ? -1 : 1);
  }
  if (const int c = Cmp3(rank_of(a), rank_of(b)); c != 0) {
    return c;
  }
  if (const auto cmp = CompareNumericDomain(a, b, true); cmp.has_value()) {
    return *cmp;
  }
  switch (a.type) {
    case VT::kDate:
    case VT::kTime:
      return Cmp3(a.value.int_value, b.value.int_value);
    case VT::kTimestamp:
    case VT::kDatetime:
      return Cmp3(a.value.timestamp_value, b.value.timestamp_value);
    case VT::kInterval:
      return Cmp3(a.AsInterval(), b.AsInterval());
    case VT::kVarChar:
      if (a.IsInterval() != b.IsInterval()) {
        return a.IsInterval() ? 1 : -1;
      }
      if (a.IsInterval()) {
        if (const auto cmp = TryCompareIntervalValues(a, b, false)) {
          return *cmp;
        }
      }
      return CompareVarCharForOrderBy(a.value.varchar_value,
                                      b.value.varchar_value, false);
    case VT::kBytes: {
      if (a.IsVector() != b.IsVector()) {
        return a.IsVector() ? 1 : -1;
      }
      const int cmp = a.value.varchar_value.compare(b.value.varchar_value);
      return static_cast<int>(cmp > 0) - static_cast<int>(cmp < 0);
    }
    case VT::kArray:
    case VT::kStruct:
      return CompareContainerOrder(a, b, true).Value();
    default:
      return 0;
  }
}

std::ostream& operator<<(std::ostream& o, const Value& v) {
  return o << v.AsString();
}

Encoder& operator<<(Encoder& a, const Value& v) {
  static thread_local size_t encoder_depth = 0;
  const bool is_c = v.type == VT::kArray || v.type == VT::kStruct;
  if (is_c && encoder_depth >= Value::kMaxArrayNestingDepth) {
    a.SetFormatError("container nesting depth exceeds maximum");
    return a;
  }
  a << EncodeValueTag(v.type, v.Collation());
  switch (v.type) {
    case VT::kNull:
      return a;
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return a << v.value.int_value;
    case VT::kTimestamp:
    case VT::kDatetime:
      return a << v.value.timestamp_value.seconds
               << static_cast<uint32_t>(v.value.timestamp_value.nanos);
    case VT::kInterval: {
      const IntervalValue& iv = v.AsInterval();
      return a << iv.months << iv.days << iv.nanos;
    }
    case VT::kVarChar:
    case VT::kBytes:
      return a << v.value.varchar_value;
    case VT::kDouble:
      return a << v.value.double_value;
    case VT::kNumeric:
      return a << v.value.numeric_value.RawHi() << v.value.numeric_value.RawLo()
               << v.value.numeric_value.Scale();
    case VT::kArray:
    case VT::kStruct: {
      ScopedDepthGuard guard(encoder_depth);
      if (v.type == VT::kArray) {
        return a << v.ArrayElementSqlType() << v.ArrayElements();
      }
      const auto& fields = v.StructFields();
      a << static_cast<uint32_t>(fields.size());
      for (const auto& [name, field] : fields) {
        a << name << field;
      }
      return a;
    }
  }
  return a;
}

Decoder& operator>>(Decoder& e, Value& v) {
  const auto fail_decode = [&]() -> Decoder& {
    v = Value{};
    e.Fail();
    return e;
  };
  uint8_t encoded_type = 0, collation = 0;
  VT decoded_type = VT::kNull;
  e >> encoded_type;
  if (e.Failed() || !DecodeValueTag(encoded_type, &decoded_type, &collation)) {
    return fail_decode();
  }
  v.type = decoded_type;
  v.collation_ = collation;
  static thread_local size_t decoder_depth = 0;
  switch (v.type) {
    case VT::kNull:
      break;
    case VT::kInt64:
      e >> v.value.int_value;
      break;
    case VT::kDate:
      e >> v.value.int_value;
      if (e.Failed() || v.value.int_value < kDateMinDays ||
          v.value.int_value > kDateMaxDays) {
        return fail_decode();
      }
      break;
    case VT::kTime: {
      int64_t nanos = 0;
      e >> nanos;
      if (e.Failed() || collation != 0 || !IsValidTimeNanos(nanos)) {
        return fail_decode();
      }
      v.value.int_value = nanos;
      break;
    }
    case VT::kTimestamp:
    case VT::kDatetime: {
      int64_t seconds = 0;
      uint32_t raw_nanos = 0;
      e >> seconds >> raw_nanos;
      if (e.Failed() || collation != 0 ||
          raw_nanos >= static_cast<uint32_t>(kNanosPerSecond)) {
        return fail_decode();
      }
      const TimestampValue ts{.seconds = seconds,
                              .nanos = static_cast<int32_t>(raw_nanos),
                              .reserved = 0};
      if (!ts.IsValid()) {
        return fail_decode();
      }
      v.value.timestamp_value = ts;
      break;
    }
    case VT::kInterval: {
      IntervalValue iv;
      e >> iv.months >> iv.days >> iv.nanos;
      if (e.Failed() || collation != 0) {
        return fail_decode();
      }
      v = Value::Interval(iv);
      break;
    }
    case VT::kVarChar:
    case VT::kBytes:
      e >> v.owned_data.Mutable();
      v.value.varchar_value = v.owned_data;
      break;
    case VT::kDouble:
      e >> v.value.double_value;
      break;
    case VT::kNumeric: {
      int64_t hi = 0;
      uint64_t lo = 0;
      uint8_t scale = 0;
      e >> hi >> lo >> scale;
      std::array<char, Numeric128::kSerializedSize> buf{};
      Numeric128::FromRaw(hi, lo, scale).SerializeTo(buf.data());
      auto val = Numeric128::TryDeserialize({buf.data(), buf.size()});
      if (e.Failed() || scale > Numeric128::kMaxScale || !val.HasValue()) {
        return fail_decode();
      }
      v.value.numeric_value = val.Value();
      break;
    }
    case VT::kArray:
    case VT::kStruct: {
      if (decoder_depth >= Value::kMaxArrayNestingDepth) {
        return fail_decode();
      }
      ScopedDepthGuard guard(decoder_depth);
      const uint8_t saved_collation = v.collation_;
      if (v.type == VT::kArray) {
        std::string sql_type;
        std::vector<Value> elements;
        e >> sql_type >> elements;
        if (e.Failed()) {
          return fail_decode();
        }
        v = Value::Array(std::move(elements), std::move(sql_type));
      } else {
        uint32_t count = 0;
        e >> count;
        if (e.Failed() || count > kMaxContainerCount) {
          return fail_decode();
        }
        std::vector<std::pair<std::string, Value>> fields;
        fields.reserve(std::min<uint32_t>(count, 1024));
        for (uint32_t i = 0; i < count; ++i) {
          std::string name;
          Value fv;
          e >> name >> fv;
          if (e.Failed()) {
            return fail_decode();
          }
          fields.emplace_back(std::move(name), std::move(fv));
        }
        v = Value::Struct(std::move(fields));
      }
      if (!v.SetCollation(saved_collation)) {
        return fail_decode();
      }
      break;
    }
    default:
      return fail_decode();
  }
  return e;
}

}  // namespace tinylamb

uint64_t std::hash<tinylamb::Value>::operator()(
    const tinylamb::Value& v) const {
  using tinylamb::HashDoubleCanonical;
  using tinylamb::HashInt64Bits;
  using VT = tinylamb::ValueType;
  switch (v.type) {
    case VT::kNull:
      return 0x9e3779b97f4a7c15ULL;
    case VT::kInt64:
    case VT::kDate:
    case VT::kTime:
      return HashInt64Bits(static_cast<uint64_t>(v.value.int_value));
    case VT::kTimestamp:
    case VT::kDatetime: {
      const auto& ts = v.value.timestamp_value;
      return tinylamb::HashCombine64(
          HashInt64Bits(static_cast<uint64_t>(ts.seconds)),
          HashInt64Bits(
              static_cast<uint64_t>(static_cast<uint32_t>(ts.nanos))));
    }
    case VT::kInterval: {
      const auto& iv = v.AsInterval();
      uint64_t h = HashInt64Bits(static_cast<uint64_t>(iv.months));
      h = tinylamb::HashCombine64(
          h, HashInt64Bits(static_cast<uint64_t>(iv.days)));
      return tinylamb::HashCombine64(
          h, HashInt64Bits(static_cast<uint64_t>(iv.nanos)));
    }
    case VT::kVarChar:
      if (v.IsInterval()) {
        if (const auto iv =
                tinylamb::IntervalValue::TryParse(v.value.varchar_value);
            iv.HasValue()) {
          return std::hash<int64_t>()(iv.Value().nanos) ^
                 (std::hash<int64_t>()(iv.Value().days) *
                  0x9e3779b97f4a7c15ULL) ^
                 (std::hash<int64_t>()(iv.Value().months) << 1);
        }
      }
      return v.owned_data.StringHash(v.value.varchar_value);
    case VT::kBytes: {
      const uint64_t h = v.owned_data.StringHash(v.value.varchar_value);
      return v.IsVector() ? (h ^ 0x564543544f525631ULL) : h;
    }
    case VT::kDouble:
      return HashDoubleCanonical(v.value.double_value);
    case VT::kNumeric: {
      const tinylamb::Numeric128& num = v.value.numeric_value;
      if (const auto i64 = num.TryToExactInt64(); i64.has_value()) {
        return HashInt64Bits(static_cast<uint64_t>(*i64));
      }
      if (const auto u64 = num.TryToExactUint64(); u64.has_value()) {
        return HashInt64Bits(*u64);
      }
      const double d = num.ToDouble();
      return (std::isfinite(d) && num.CompareWithDouble(d) == 0)
                 ? HashDoubleCanonical(d)
                 : num.Hash();
    }
    case VT::kArray: {
      uint64_t h = std::hash<std::string_view>()(
          tinylamb::CanonicalArrayElementType(v.ArrayElementSqlType()));
      for (const tinylamb::Value& element : v.ArrayElements()) {
        h = tinylamb::HashCombine64(h, (*this)(element));
      }
      return h;
    }
    case VT::kStruct: {
      uint64_t h = 0x517cc1b727220a95ULL ^ v.StructFields().size();
      for (const auto& [_, field] : v.StructFields()) {
        h = tinylamb::HashCombine64(h, (*this)(field));
      }
      return h;
    }
  }
  CHECK_MSG(false, "undefined type");
  return 0;
}
