/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "type/row_block_codec.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

#include "common/value_type.hpp"

namespace tinylamb {
namespace {

using SC = StatusCode;
constexpr size_t kHeapOvhd = 96;
constexpr uint32_t kReserveCap = 4096;
constexpr uint32_t kMaxU32 = std::numeric_limits<uint32_t>::max();
constexpr size_t kMaxSize = std::numeric_limits<size_t>::max();
constexpr int kMaxDepth = static_cast<int>(Value::kMaxArrayNestingDepth);

Status Corrupt(const char* m) { return StatusError(SC::kCorrupt, m); }
Status TooBig(const char* m) { return StatusError(SC::kTooBigData, m); }
Status InvArg(const char* m) { return StatusError(SC::kInvalidArgument, m); }

struct DecodeBudget {
  size_t used{0};
  size_t limit{0};
  Status Charge(size_t n) noexcept {
    if (limit != 0 && (n > limit || used > limit - n)) {
      return StatusError(SC::kMemoryLimitExceeded, "decode over memory budget");
    }
    used += limit == 0 ? 0 : n;
    return Status::kSuccess;
  }
};

template <bool IsStream>
struct ByteSource {
  std::string_view* span{nullptr};
  SpillSegmentReader* reader{nullptr};
  uint64_t* rem{nullptr};

  [[nodiscard]] uint64_t Rem() const noexcept {
    return IsStream ? *rem : span->size();
  }
  Status ReadRaw(void* dst, size_t len, const char* err) {
    if (Rem() < len) {
      return Corrupt(err);
    }
    if (len > 0) {
      if constexpr (IsStream) {
        RETURN_IF_FAIL(reader->ReadExact(dst, len));
        *rem -= len;
      } else {
        std::memcpy(dst, span->data(), len);
        span->remove_prefix(len);
      }
    }
    return Status::kSuccess;
  }
  template <typename T>
  Status ReadPod(T* out) {
    return ReadRaw(out, sizeof(T), "truncated stream");
  }
  Status ReadCount(uint32_t* n, const char* err) {
    RETURN_IF_FAIL(ReadPod(n));
    return Rem() < *n ? Corrupt(err) : Status::kSuccess;
  }
  Status ReadString(size_t len, std::string* out, const char* err) {
    out->resize(len);
    const Status st = ReadRaw(out->data(), len, err);
    if (st != Status::kSuccess) {
      out->clear();
    }
    return st;
  }
  Status ReadStr(DecodeBudget* b, size_t ov, const char* err, std::string* s) {
    uint32_t len = 0;
    RETURN_IF_FAIL(ReadCount(&len, err));
    RETURN_IF_FAIL(b->Charge(ov + len));
    return ReadString(len, s, err);
  }
};

template <typename T>
void AppendPod(T val, std::string* dst) {
  dst->append(reinterpret_cast<const char*>(&val), sizeof(T));
}

Status AppendCount(size_t n, const char* err, std::string* dst) {
  if (n > kMaxU32) {
    return TooBig(err);
  }
  AppendPod(static_cast<uint32_t>(n), dst);
  return Status::kSuccess;
}

Status AppendBytes(std::string_view sv, const char* err, std::string* dst) {
  RETURN_IF_FAIL(AppendCount(sv.size(), err, dst));
  dst->append(sv);
  return Status::kSuccess;
}

template <typename Vec>
size_t SpareCapBytes(const Vec& v) noexcept {
  return (v.capacity() - v.size()) * sizeof(typename Vec::value_type);
}

template <typename Vec>
void ReserveCapped(Vec* v, uint32_t count, const DecodeBudget& b) {
  const size_t rem = b.limit == 0 ? kMaxSize : b.limit - b.used;
  const size_t n = std::min({size_t{count}, size_t{kReserveCap},
                             (rem / sizeof(typename Vec::value_type)) + 1});
  const size_t cur = v->size(), cap = v->capacity();
  if (n <= kMaxSize - cur && cur + n > cap) {
    v->reserve(std::max(cur + n, cap <= kMaxSize / 2 ? cap * 2U : kMaxSize));
  }
}

Status EncodeVal(const Value& val, std::string* dst, int depth) {
  if ((val.type == ValueType::kArray || val.type == ValueType::kStruct) &&
      depth <= 0) {
    return TooBig("nesting depth > limit");
  }
  AppendPod(EncodeValueTag(val.type, val.Collation()), dst);
  switch (val.type) {
    case ValueType::kNull:
      break;
    case ValueType::kInt64:
    case ValueType::kDate:
    case ValueType::kTime:
      AppendPod(val.value.int_value, dst);
      break;
    case ValueType::kTimestamp:
    case ValueType::kDatetime:
      AppendPod(val.value.timestamp_value.seconds, dst);
      AppendPod(val.value.timestamp_value.nanos, dst);
      break;
    case ValueType::kInterval: {
      const IntervalValue& iv = val.AsInterval();
      AppendPod(iv.months, dst);
      AppendPod(iv.days, dst);
      AppendPod(iv.nanos, dst);
      break;
    }
    case ValueType::kDouble:
      AppendPod(val.value.double_value, dst);
      break;
    case ValueType::kNumeric:
      val.value.numeric_value.Serialize(dst);
      break;
    case ValueType::kVarChar:
    case ValueType::kBytes:
      return AppendBytes(val.value.varchar_value, "str > 4G", dst);
    case ValueType::kArray: {
      RETURN_IF_FAIL(AppendBytes(val.ArrayElementSqlType(), "type > 4G", dst));
      const auto& elems = val.ArrayElements();
      RETURN_IF_FAIL(AppendCount(elems.size(), "array > u32", dst));
      for (const Value& e : elems) {
        RETURN_IF_FAIL(EncodeVal(e, dst, depth - 1));
      }
      break;
    }
    case ValueType::kStruct: {
      const auto& fields = val.StructFields();
      RETURN_IF_FAIL(AppendCount(fields.size(), "struct > u32", dst));
      for (const auto& [name, field] : fields) {
        RETURN_IF_FAIL(AppendBytes(name, "field > 4G", dst));
        RETURN_IF_FAIL(EncodeVal(field, dst, depth - 1));
      }
      break;
    }
    default:
      return StatusError(SC::kUnknownType, "unsupported ValueType");
  }
  return Status::kSuccess;
}

Status EncodeRow(const Row& row, std::string* dst) {
  RETURN_IF_FAIL(AppendCount(row.values_.size(), "cols > u32", dst));
  for (const Value& v : row.values_) {
    RETURN_IF_FAIL(EncodeVal(v, dst, kMaxDepth));
  }
  return Status::kSuccess;
}

template <bool IsStream>
Status DecodeVal(ByteSource<IsStream>* src, int d, DecodeBudget* b,
                 Value* out) {
  uint8_t tag = 0;
  RETURN_IF_FAIL(src->ReadPod(&tag));
  ValueType vt = ValueType::kNull;
  uint8_t coll = 0;
  if (!DecodeValueTag(tag, &vt, &coll)) {
    return Corrupt("invalid spill value tag");
  }
  if ((vt == ValueType::kArray || vt == ValueType::kStruct) && d <= 0) {
    return Corrupt("nesting depth exceeded");
  }
  RETURN_IF_FAIL(b->Charge(sizeof(Value)));
  switch (vt) {
    case ValueType::kNull:
      break;
    case ValueType::kInt64:
    case ValueType::kDate: {
      int64_t v = 0;
      RETURN_IF_FAIL(src->ReadPod(&v));
      if (vt == ValueType::kInt64) {
        out->SetInt64(v);
      } else {
        *out = Value::DateFromDays(v);
        if (out->DateDays() != v) {
          return Corrupt("out-of-range DATE");
        }
      }
      break;
    }
    case ValueType::kTime: {
      int64_t nanos = 0;
      RETURN_IF_FAIL(src->ReadPod(&nanos));
      if (coll != 0 || !IsValidTimeNanos(nanos)) {
        return Corrupt("out-of-range TIME");
      }
      out->SetTimeNanos(nanos);
      break;
    }
    case ValueType::kTimestamp:
    case ValueType::kDatetime: {
      int64_t seconds = 0;
      int32_t nanos = 0;
      RETURN_IF_FAIL(src->ReadPod(&seconds));
      RETURN_IF_FAIL(src->ReadPod(&nanos));
      const TimestampValue ts{
          .seconds = seconds, .nanos = nanos, .reserved = 0};
      if (coll != 0 || !ts.IsValid()) {
        return Corrupt(vt == ValueType::kTimestamp ? "out-of-range TIMESTAMP"
                                                   : "out-of-range DATETIME");
      }
      if (vt == ValueType::kTimestamp) {
        out->SetTimestamp(ts);
      } else {
        out->SetDatetime(ts);
      }
      break;
    }
    case ValueType::kInterval: {
      if (coll != 0) {
        return Corrupt("invalid INTERVAL collation tag");
      }
      RETURN_IF_FAIL(b->Charge(kHeapOvhd + sizeof(IntervalValue)));
      IntervalValue iv;
      RETURN_IF_FAIL(src->ReadPod(&iv.months));
      RETURN_IF_FAIL(src->ReadPod(&iv.days));
      RETURN_IF_FAIL(src->ReadPod(&iv.nanos));
      out->SetIntervalValue(iv);
      break;
    }
    case ValueType::kDouble: {
      double dv = 0.0;
      RETURN_IF_FAIL(src->ReadPod(&dv));
      out->SetDouble(dv);
      break;
    }
    case ValueType::kNumeric: {
      std::array<char, Numeric128::kSerializedSize> buf{};
      RETURN_IF_FAIL(src->ReadPod(&buf));
      ASSIGN_OR_RETURN(Numeric128, n,
                       Numeric128::TryDeserialize({buf.data(), buf.size()}));
      out->SetNumeric(n);
      break;
    }
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      uint32_t len = 0;
      RETURN_IF_FAIL(src->ReadCount(&len, "truncated bytes"));
      RETURN_IF_FAIL(b->Charge(len > 0 ? kHeapOvhd + len : 0));
      if constexpr (IsStream) {
        std::string tmp;
        RETURN_IF_FAIL(src->ReadString(len, &tmp, "truncated bytes"));
        out->SetString(std::move(tmp));
      } else {
        out->CopyFromStringView(src->span->substr(0, len));
        src->span->remove_prefix(len);
      }
      out->type = vt;
      break;
    }
    case ValueType::kArray: {
      std::string sql_type;
      RETURN_IF_FAIL(src->ReadStr(b, kHeapOvhd, "truncated type", &sql_type));
      uint32_t n = 0;
      RETURN_IF_FAIL(src->ReadCount(&n, "corrupt count"));
      std::vector<Value> elems;
      ReserveCapped(&elems, n, *b);
      for (uint32_t i = 0; i < n; ++i) {
        if (src->Rem() < n - i) {
          return Corrupt("truncated array");
        }
        RETURN_IF_FAIL(DecodeVal(src, d - 1, b, &elems.emplace_back()));
      }
      *out = Value::Array(std::move(elems), std::move(sql_type));
      break;
    }
    case ValueType::kStruct: {
      uint32_t n = 0;
      RETURN_IF_FAIL(src->ReadCount(&n, "corrupt count"));
      RETURN_IF_FAIL(b->Charge(kHeapOvhd));
      std::vector<std::pair<std::string, Value>> fields;
      ReserveCapped(&fields, n, *b);
      for (uint32_t i = 0; i < n; ++i) {
        std::string name;
        RETURN_IF_FAIL(src->ReadStr(b, 0, "truncated field", &name));
        auto& f = fields.emplace_back(std::move(name), Value{});
        RETURN_IF_FAIL(DecodeVal(src, d - 1, b, &f.second));
      }
      *out = Value::Struct(std::move(fields));
      break;
    }
  }
  out->SetCollation(coll);
  return Status::kSuccess;
}

template <bool IsStream>
Status DecodeRow(ByteSource<IsStream>* src, DecodeBudget* b, Row& row) {
  uint32_t n = 0;
  RETURN_IF_FAIL(src->ReadCount(&n, "corrupt column count"));
  RETURN_IF_FAIL(b->Charge(sizeof(Row)));
  row.values_.clear();
  ReserveCapped(&row.values_, n, *b);
  for (uint32_t i = 0; i < n; ++i) {
    RETURN_IF_FAIL(DecodeVal(src, kMaxDepth, b, &row.values_.emplace_back()));
  }
  return Status::kSuccess;
}

template <typename Fn>
auto CatchOom(const char* op, Fn&& fn) {
  using R = decltype(fn());
  try {
    return fn();
  } catch (const std::bad_alloc&) {
    return R(StatusError(SC::kMemoryLimitExceeded, std::string("oom: ") + op));
  } catch (const std::length_error&) {
    return R(StatusError(SC::kMemoryLimitExceeded, std::string("big: ") + op));
  }
}

template <typename Fn>
Status RunAppend(const char* op, std::string* dst, Fn&& fn) {
  if (dst == nullptr) {
    return StatusError(SC::kInvalidArgument, std::string("null dst in ") + op);
  }
  const size_t saved = dst->size();
  const Status st = CatchOom(op, std::forward<Fn>(fn));
  if (st != Status::kSuccess) {
    dst->resize(saved);
  }
  return st;
}

Status DecodeSpanRow(std::string_view* src, RowDecodeLimits lim, const char* op,
                     Row& out) {
  return CatchOom(op, [&] {
    ByteSource<false> bs{.span = src};
    DecodeBudget b{.limit = lim.max_memory_bytes};
    return DecodeRow(&bs, &b, out);
  });
}

Status CheckBlockHdr(uint32_t rows, uint32_t bytes, uint64_t rem) {
  if (bytes > rem || rows > bytes / sizeof(uint32_t) ||
      (rows == 0 && bytes != 0)) {
    return Corrupt("corrupt row block header");
  }
  return Status::kSuccess;
}

Status ReadSpanHdr(std::string_view* src, uint32_t* rows,
                   std::string_view* payload) {
  std::array<uint32_t, 2> hdr = {0, 0};
  RETURN_IF_FAIL(ByteSource<false>{.span = src}.ReadPod(&hdr));
  RETURN_IF_FAIL(CheckBlockHdr(hdr[0], hdr[1], src->size()));
  *rows = hdr[0];
  *payload = src->substr(0, hdr[1]);
  src->remove_prefix(hdr[1]);
  return Status::kSuccess;
}

StatusOr<bool> ReadStreamHdr(SpillSegmentReader* r, uint32_t* rows,
                             uint32_t* bytes) {
  RETURN_IF_FAIL(r->Open());
  if (r->Eof()) {
    return false;
  }
  std::array<uint32_t, 2> hdr = {0, 0};
  RETURN_IF_FAIL(r->ReadExact(hdr.data(), sizeof(hdr)));
  RETURN_IF_FAIL(CheckBlockHdr(hdr[0], hdr[1], r->Remaining()));
  *rows = hdr[0];
  *bytes = hdr[1];
  return true;
}

StatusOr<bool> DecodeBlock(SpillSegmentReader* r, std::vector<Row>* out,
                           RowDecodeLimits lim, const char* op) {
  if (r == nullptr || out == nullptr) {
    return StatusError(SC::kInvalidArgument, std::string("null arg in ") + op);
  }
  const size_t saved = out->size();
  auto res = CatchOom(op, [&]() -> StatusOr<bool> {
    uint32_t n = 0, bytes = 0;
    ASSIGN_OR_RETURN(bool, has, ReadStreamHdr(r, &n, &bytes));
    if (!has) {
      return false;
    }
    uint64_t rem = bytes;
    ByteSource<true> src{.reader = r, .rem = &rem};
    DecodeBudget b{.limit = lim.max_memory_bytes};
    ReserveCapped(out, n, b);
    for (uint32_t i = 0; i < n; ++i) {
      RETURN_IF_FAIL(DecodeRow(&src, &b, out->emplace_back()));
    }
    if (src.Rem() != 0) {
      return Corrupt("trailing bytes in row block");
    }
    return true;
  });
  if (!res.HasValue()) {
    out->resize(saved);
  }
  return res;
}

size_t EstimateValuesBytes(const std::vector<Value>& vs) noexcept {
  size_t n = SpareCapBytes(vs);
  for (const Value& v : vs) {
    n += EstimateValueMemoryBytes(v);
  }
  return n;
}

}  // namespace

size_t EstimateValueMemoryBytes(const Value& val) noexcept {
  size_t total = sizeof(Value);
  switch (val.type) {
    case ValueType::kVarChar:
    case ValueType::kBytes: {
      const size_t n = val.value.varchar_value.size();
      const size_t live = n == 0 ? 0 : kHeapOvhd + n;
      return total + std::max(val.owned_data.RetainedHeapBytes(), live);
    }
    case ValueType::kArray:
      return total + kHeapOvhd + val.ArrayElementSqlType().size() +
             EstimateValuesBytes(val.ArrayElements());
    case ValueType::kStruct:
      total += kHeapOvhd + SpareCapBytes(val.StructFields());
      for (const auto& [name, field] : val.StructFields()) {
        total += sizeof(std::string) + name.capacity() +
                 EstimateValueMemoryBytes(field);
      }
      return total;
    default:
      return total + val.owned_data.RetainedHeapBytes();
  }
}

size_t EstimateRowMemoryBytes(const Row& row) noexcept {
  return sizeof(Row) + EstimateValuesBytes(row.values_);
}

Status EncodeSpillValue(const Value& val, std::string* dst, int max_depth) {
  return RunAppend("EncodeSpillValue", dst,
                   [&] { return EncodeVal(val, dst, max_depth); });
}

StatusOr<Value> DecodeSpillValue(std::string_view* src, int max_depth,
                                 RowDecodeLimits limits) {
  if (src == nullptr) {
    return InvArg("null src in DecodeSpillValue");
  }
  return CatchOom("DecodeSpillValue", [&]() -> StatusOr<Value> {
    ByteSource<false> bs{.span = src};
    DecodeBudget b{.limit = limits.max_memory_bytes};
    Value out;
    RETURN_IF_FAIL(DecodeVal(&bs, max_depth, &b, &out));
    return out;
  });
}

Status EncodeSpillRow(const Row& row, std::string* dst) {
  return RunAppend("EncodeSpillRow", dst, [&] { return EncodeRow(row, dst); });
}

StatusOr<Row> DecodeSpillRow(std::string_view* src, RowDecodeLimits limits) {
  if (src == nullptr) {
    return InvArg("null src in DecodeSpillRow");
  }
  Row row;
  RETURN_IF_FAIL(DecodeSpanRow(src, limits, "DecodeSpillRow", row));
  return row;
}

Status EncodeRowBlock(std::span<const Row> rows, std::string* dst) {
  return RunAppend("EncodeRowBlock", dst, [&]() -> Status {
    const size_t len_off = dst->size() + sizeof(uint32_t);
    RETURN_IF_FAIL(AppendCount(rows.size(), "row block count > u32", dst));
    AppendPod(uint32_t{0}, dst);
    for (const Row& row : rows) {
      RETURN_IF_FAIL(EncodeRow(row, dst));
    }
    const size_t bytes = dst->size() - len_off - sizeof(uint32_t);
    if (bytes > kMaxU32) {
      return TooBig("row block payload > u32");
    }
    const auto u32_bytes = static_cast<uint32_t>(bytes);
    std::memcpy(dst->data() + len_off, &u32_bytes, sizeof(u32_bytes));
    return Status::kSuccess;
  });
}

Status RowBlockCursor::Open(std::string_view frame) {
  if (ReadSpanHdr(&frame, &remaining_, &payload_) != Status::kSuccess ||
      !frame.empty()) {
    payload_ = {};
    remaining_ = 0;
    return Status::kCorrupt;
  }
  return Status::kSuccess;
}

StatusOr<bool> RowBlockCursor::Next(Row& out, RowDecodeLimits limits) {
  if (remaining_ == 0) {
    return false;
  }
  auto input = payload_;
  RETURN_IF_FAIL(DecodeSpanRow(&input, limits, "RowBlockCursor::Next", out));
  if (remaining_ == 1 && !input.empty()) {
    return Status::kCorrupt;
  }
  payload_ = input;
  --remaining_;
  return true;
}

Status WriteRowBlock(SpillSegmentWriter* writer, std::span<const Row> rows,
                     std::string* scratch_buffer) {
  if (writer == nullptr) {
    return InvArg("null writer in WriteRowBlock");
  }
  std::string local;
  std::string* buf = scratch_buffer != nullptr ? scratch_buffer : &local;
  buf->clear();
  return RunAppend("WriteRowBlock", buf, [&]() -> Status {
    RETURN_IF_FAIL(EncodeRowBlock(rows, buf));
    return writer->Write(buf->data(), buf->size());
  });
}

StatusOr<bool> ReadRowBlock(SpillSegmentReader* reader,
                            std::vector<Row>* rows_out,
                            std::string* scratch_buffer,
                            RowDecodeLimits limits) {
  if (scratch_buffer != nullptr) {
    scratch_buffer->clear();
  }
  return DecodeBlock(reader, rows_out, limits, "ReadRowBlock");
}

RowBlockStreamReader::RowBlockStreamReader(SpillSegmentReader* reader,
                                           RowDecodeLimits limits) noexcept
    : reader_(reader), limits_(limits) {}

void RowBlockStreamReader::Reset() noexcept {
  block_rows_remaining_ = 0;
  block_bytes_remaining_ = 0;
  in_block_ = false;
}

StatusOr<bool> RowBlockStreamReader::NextRow(Row* row_out) {
  if (reader_ == nullptr || row_out == nullptr) {
    return InvArg("null arg in NextRow");
  }
  return CatchOom("NextRow", [&]() -> StatusOr<bool> {
    while (block_rows_remaining_ == 0) {
      if (in_block_ && block_bytes_remaining_ != 0) {
        return Corrupt("trailing bytes in row block");
      }
      in_block_ = false;
      uint32_t bytes = 0;
      ASSIGN_OR_RETURN(bool, has,
                       ReadStreamHdr(reader_, &block_rows_remaining_, &bytes));
      if (!has) {
        return false;
      }
      block_bytes_remaining_ = bytes;
      in_block_ = true;
    }
    ByteSource<true> src{.reader = reader_, .rem = &block_bytes_remaining_};
    DecodeBudget b{.limit = limits_.max_memory_bytes};
    Row row;
    RETURN_IF_FAIL(DecodeRow(&src, &b, row));
    if (--block_rows_remaining_ == 0 && block_bytes_remaining_ != 0) {
      return Corrupt("trailing bytes in row block");
    }
    in_block_ = block_rows_remaining_ != 0;
    *row_out = std::move(row);
    return true;
  });
}

}  // namespace tinylamb
