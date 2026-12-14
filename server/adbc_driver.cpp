/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <arrow-adbc/adbc.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <nanoarrow/hpp/unique.hpp>
#include <new>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/query_parallelism.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "executor/data_chunk.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "server/select_result_names.hpp"
#include "type/column.hpp"
#include "type/value_type.hpp"

namespace tinylamb {
namespace {

void ReleaseError(AdbcError* error) noexcept {
  // The ADBC C ABI takes ownership of a runtime-sized message until release.
  // NOLINTNEXTLINE(modernize-avoid-c-arrays)
  const std::unique_ptr<char[]> message(std::exchange(error->message, nullptr));
  error->release = nullptr;
}

AdbcStatusCode Error(AdbcError* error, AdbcStatusCode code,
                     std::string_view message, std::string_view sqlstate = {},
                     int32_t vendor_code = 0) noexcept {
  if (error != nullptr) {
    if (error->release != nullptr) {
      error->release(error);
    }
    error->vendor_code = vendor_code;
    if (sqlstate.size() == sizeof(error->sqlstate)) {
      std::memcpy(error->sqlstate, sqlstate.data(), sizeof(error->sqlstate));
    } else {
      std::memset(error->sqlstate, 0, sizeof(error->sqlstate));
    }
    try {
      // The ADBC C ABI takes ownership of this null-terminated buffer.
      // NOLINTNEXTLINE(modernize-avoid-c-arrays)
      auto buffer = std::make_unique_for_overwrite<char[]>(message.size() + 1);
      std::ranges::copy(message, buffer.get());
      buffer[message.size()] = '\0';
      error->message = buffer.release();
      error->release = ReleaseError;
    } catch (const std::bad_alloc&) {
      return code;
    }
  }
  return code;
}

AdbcStatusCode Error(AdbcError* error, const Status& status,
                     std::string_view message = {}) {
  AdbcStatusCode code = ADBC_STATUS_INTERNAL;
  switch (status.GetCode()) {
    case StatusCode::kInvalidArgument:
      code = ADBC_STATUS_INVALID_ARGUMENT;
      break;
    case StatusCode::kNotExists:
      code = ADBC_STATUS_NOT_FOUND;
      break;
    case StatusCode::kAlreadyExists:
      code = ADBC_STATUS_ALREADY_EXISTS;
      break;
    case StatusCode::kNotImplemented:
      code = ADBC_STATUS_NOT_IMPLEMENTED;
      break;
    case StatusCode::kQueryCanceled:
      code = ADBC_STATUS_CANCELLED;
      break;
    case StatusCode::kIOError:
      code = ADBC_STATUS_IO;
      break;
    default:
      break;
  }
  const std::string_view sqlstate = SqlStateForStatus(status, "XX000");
  const auto vendor = static_cast<int32_t>(status.GetCode());
  if (!message.empty()) {
    return Error(error, code, message, sqlstate, vendor);
  }
  return Error(
      error, code,
      status.GetMessage().empty() ? ToString(status) : status.GetMessage(),
      sqlstate, vendor);
}

template <typename Operation>
AdbcStatusCode Guard(AdbcError* error, Operation operation) noexcept {
  try {
    return operation();
  } catch (const std::exception& exception) {
    return Error(error, ADBC_STATUS_INTERNAL, exception.what());
  } catch (...) {
    return Error(error, ADBC_STATUS_INTERNAL,
                 "TinyLamb driver operation failed");
  }
}

struct DatabaseState {
  std::string path;
  std::shared_ptr<Database> database;
  std::shared_ptr<std::atomic<size_t>> active_queries{
      std::make_shared<std::atomic<size_t>>(0)};
  size_t threads{0};
};

struct ConnectionState {
  std::shared_ptr<Database> database;
  std::shared_ptr<std::atomic<size_t>> active_queries;
  size_t threads{0};
};

struct StatementState {
  ConnectionState connection;
  std::string sql;
  bool validated{false};
};

// Destroy the executor before its engine and transaction. An abandoned
// stream releases its read transaction in the same way as a consumed stream.
struct QueryState {
  explicit QueryState(const ConnectionState& connection)
      : database(connection.database),
        active_queries(connection.active_queries
                           ? connection.active_queries
                           : std::make_shared<std::atomic<size_t>>(0)),
        threads(connection.threads),
        transaction(database->BeginReadOnlyContext()),
        engine(*database) {
    active_queries->fetch_add(1, std::memory_order_acq_rel);
  }
  QueryState(const QueryState&) = delete;
  QueryState& operator=(const QueryState&) = delete;
  QueryState(QueryState&&) = delete;
  QueryState& operator=(QueryState&&) = delete;
  ~QueryState() {
    result.reset();
    if (active_queries != nullptr) {
      active_queries->fetch_sub(1, std::memory_order_acq_rel);
    }
  }

  std::shared_ptr<Database> database;
  std::shared_ptr<std::atomic<size_t>> active_queries;
  const size_t threads;
  TransactionContext transaction;
  SqlEngine engine;
  std::optional<QueryResult> result;
};

struct OutputColumn {
  ValueType type;
  ArrowType arrow_type;
};

ArrowType ArrowTypeFor(ValueType type, const Column* column) {
  switch (type) {
    case ValueType::kNull:
      return NANOARROW_TYPE_NA;
    case ValueType::kInt64:
      if (column != nullptr && column->IsBool()) {
        return NANOARROW_TYPE_BOOL;
      }
      return column != nullptr && column->IsUnsigned() ? NANOARROW_TYPE_UINT64
                                                       : NANOARROW_TYPE_INT64;
    case ValueType::kDouble:
      return NANOARROW_TYPE_DOUBLE;
    case ValueType::kVarChar:
    case ValueType::kNumeric:
    case ValueType::kStruct:
    case ValueType::kArray:
      return NANOARROW_TYPE_STRING;
    case ValueType::kBytes:
      return NANOARROW_TYPE_BINARY;
    case ValueType::kDate:
      return NANOARROW_TYPE_DATE32;
    default:
      return NANOARROW_TYPE_UNINITIALIZED;
  }
}

struct StreamState {
  std::unique_ptr<QueryState> query;
  nanoarrow::UniqueSchema schema;
  std::vector<OutputColumn> columns;
  std::optional<DataChunk> first_batch;
  ArrowError last_error{};
  int failure{0};

  int Fail(int code, const char* message) noexcept {
    ArrowErrorSet(&last_error, "%s", message);
    failure = code;
    query.reset();
    return code;
  }
};

[[nodiscard]] constexpr bool IsIdentifierStart(char ch) noexcept {
  return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_';
}

[[nodiscard]] constexpr bool IsIdentifierPart(char ch) noexcept {
  return IsIdentifierStart(ch) || (ch >= '0' && ch <= '9');
}

[[nodiscard]] constexpr bool IsAsciiSpace(char ch) noexcept {
  return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == '\v' ||
         ch == '\f';
}

[[nodiscard]] bool SkipSqlTrivia(std::string_view sql, size_t* pos) noexcept {
  size_t i = *pos;
  while (i < sql.size()) {
    if (IsAsciiSpace(sql[i])) {
      ++i;
      continue;
    }
    if (sql[i] == '#' ||
        (sql[i] == '-' && i + 1 < sql.size() && sql[i + 1] == '-')) {
      while (i < sql.size() && sql[i] != '\n') {
        ++i;
      }
      continue;
    }
    if (sql[i] == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      const size_t close = sql.find("*/", i + 2);
      if (close == std::string_view::npos) {
        return false;
      }
      i = close + 2;
      continue;
    }
    break;
  }
  *pos = i;
  return true;
}

// Fast conservative lexical pre-filter so common single SELECT/WITH queries do
// not pay a full GoogleSQL parse just to reject DML/DDL/scripts before
// SqlEngine::Execute runs. Any ambiguous syntax (raw/triple quotes, unclosed
// literals, non-SELECT/WITH prefix, extra tokens after ';') returns false and
// falls back to the full parser before Execute.
[[nodiscard]] bool IsSingleSelectSql(std::string_view sql) noexcept {
  size_t i = 0;
  if (!SkipSqlTrivia(sql, &i)) {
    return false;
  }
  while (i < sql.size() && sql[i] == '(') {
    ++i;
    if (!SkipSqlTrivia(sql, &i)) {
      return false;
    }
  }
  if (i >= sql.size() || !IsIdentifierStart(sql[i])) {
    return false;
  }
  const size_t kw_start = i;
  while (i < sql.size() && IsIdentifierPart(sql[i])) {
    ++i;
  }
  const std::string_view first_kw = sql.substr(kw_start, i - kw_start);
  if (!IdentifierEquals(first_kw, "select") &&
      !IdentifierEquals(first_kw, "with")) {
    return false;
  }

  while (i < sql.size()) {
    if (!SkipSqlTrivia(sql, &i)) {
      return false;
    }
    if (i >= sql.size()) {
      break;
    }
    const char ch = sql[i];
    if (ch == '\'' || ch == '"' || ch == '`') {
      if (i > 0 && (sql[i - 1] == 'r' || sql[i - 1] == 'R')) {
        return false;
      }
      if (i + 2 < sql.size() && sql[i + 1] == ch && sql[i + 2] == ch) {
        return false;
      }
      const char quote = ch;
      ++i;
      while (i < sql.size() && sql[i] != quote) {
        if (sql[i] == '\\') {
          ++i;
          if (i >= sql.size()) {
            return false;
          }
        }
        ++i;
      }
      if (i >= sql.size()) {
        return false;
      }
      ++i;
      continue;
    }
    if (ch == ';') {
      ++i;
      if (!SkipSqlTrivia(sql, &i)) {
        return false;
      }
      return i == sql.size();
    }
    ++i;
  }
  return true;
}

AdbcStatusCode ValidateSingleQuerySql(std::string_view sql, AdbcError* error) {
  const auto parsed = GoogleSqlFrontend::Parse(sql);
  if (!parsed.ok) {
    return Error(error, ADBC_STATUS_INVALID_ARGUMENT, parsed.error, "42601");
  }
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    return Error(error, ast.GetStatus());
  }
  const GoogleSqlAstNode& root = *ast.Value();
  if (root.kind != "QueryStatement" &&
      (root.kind != "Script" || root.children.size() != 1 ||
       root.children.front()->kind != "QueryStatement")) {
    return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                 "TinyLamb ADBC supports one read-only SELECT per statement",
                 "0A000");
  }
  return ADBC_STATUS_OK;
}

AdbcStatusCode SetResultSchema(StreamState& stream, std::string_view sql,
                               AdbcError* error) {
  auto& result = stream.query->result;
  if (!result.has_value()) {
    return Error(error, ADBC_STATUS_INVALID_STATE,
                 "Missing TinyLamb query result");
  }
  const auto& types = result->ColumnTypes();
  const auto& columns = result->Columns();
  const auto& result_names = result->ColumnNames();
  if (result_names.empty() && columns.empty()) {
    return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                 "TinyLamb query does not expose an output schema");
  }
  std::vector<std::string> expanded;
  if (std::ranges::find(result_names, "*") != result_names.end() &&
      (columns.empty() || std::ranges::any_of(columns, [](const Column& c) {
         return c.Name().name == "*";
       }))) {
    const auto parsed = GoogleSqlFrontend::Parse(sql);
    if (parsed.ok) {
      const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
      if (ast.HasValue()) {
        const std::string_view source =
            parsed.source_sql.empty() ? sql
                                      : std::string_view(parsed.source_sql);
        auto statement = GoogleSqlAstVisitor::Visit(*ast.Value(), source);
        if (statement.HasValue()) {
          if (const auto* select = dynamic_cast<const SelectStatement*>(
                  statement.Value().get())) {
            ExpandSelectListNamesFromAst(*select, {}, &expanded);
          }
        }
      }
    }
  }
  const bool ast_names = !expanded.empty();
  const auto& names = ast_names ? expanded : result_names;
  const size_t count =
      ast_names || columns.empty() ? names.size() : columns.size();
  ArrowSchemaInit(stream.schema.get());
  if (ArrowSchemaSetTypeStruct(stream.schema.get(),
                               static_cast<int64_t>(count)) != 0) {
    return Error(error, ADBC_STATUS_INTERNAL,
                 "Could not allocate Arrow schema");
  }
  stream.columns.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    if (ast_names ||
        ((i >= types.size() || types[i] == ValueType::kNull) &&
         (i >= columns.size() || columns[i].Type() == ValueType::kNull))) {
      // Some expressions have no declared type in the plan. Preserve their
      // first batch for GetNext while reading its physical column types.
      auto& first_batch = stream.first_batch.emplace();
      if (result->NextBatch(&first_batch) == 0 &&
          result->GetStatus() != Status::kSuccess) {
        return Error(error, result->GetStatus());
      }
      break;
    }
  }
  for (size_t i = 0; i < count; ++i) {
    const Column* column =
        !ast_names && i < columns.size() ? &columns[i] : nullptr;
    ValueType type = column != nullptr ? column->Type() : ValueType::kNull;
    if (type == ValueType::kNull && !ast_names && i < types.size()) {
      type = types[i];
    }
    if (type == ValueType::kNull && stream.first_batch &&
        i < stream.first_batch->ColumnCount()) {
      type = stream.first_batch->ColumnAt(i).Type();
    }
    const ArrowType arrow_type = ArrowTypeFor(type, column);
    const std::string_view name =
        i < names.size() && !names[i].empty() && names[i] != "*"
            ? std::string_view(names[i])
        : column != nullptr ? std::string_view(column->Name().name)
                            : std::string_view();
    if (arrow_type == NANOARROW_TYPE_UNINITIALIZED) {
      return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                   "Unsupported or unknown Arrow type for result column " +
                       std::to_string(i + 1) + " (" + std::string(name) + ")");
    }
    ArrowSchema* field = stream.schema->children[i];
    const std::string field_name(name);
    if (ArrowSchemaSetType(field, arrow_type) != 0 ||
        ArrowSchemaSetName(field, field_name.c_str()) != 0) {
      return Error(error, ADBC_STATUS_INTERNAL,
                   "Could not allocate Arrow field");
    }
    stream.columns.push_back({type, arrow_type});
  }
  return ADBC_STATUS_OK;
}

size_t CountNullBits(const ColumnVector& column, size_t count) noexcept {
  const auto& null_words = column.NullBitmap();
  const size_t full_words = count / 64;
  const size_t tail_bits = count % 64;
  size_t null_count = 0;
  const size_t avail_full = std::min(full_words, null_words.size());
  for (size_t w = 0; w < avail_full; ++w) {
    null_count += static_cast<size_t>(std::popcount(null_words[w]));
  }
  if (tail_bits != 0 && full_words < null_words.size()) {
    const uint64_t tail_mask = (uint64_t{1} << tail_bits) - uint64_t{1};
    null_count +=
        static_cast<size_t>(std::popcount(null_words[full_words] & tail_mask));
  }
  return null_count;
}

int WriteValidityBitmap(const ColumnVector& column, size_t count,
                        size_t null_count, ArrowArray* array) {
  if (null_count == 0) {
    return 0;
  }
  ArrowBitmap* validity = ArrowArrayValidityBitmap(array);
  if (const int code =
          ArrowBitmapReserve(validity, static_cast<int64_t>(count));
      code != 0) {
    return code;
  }
  const auto& null_words = column.NullBitmap();
  const size_t byte_len = (count + 7) / 8;
  for (size_t b = 0; b < byte_len; ++b) {
    const size_t w = b / 8;
    const uint64_t null_word = w < null_words.size() ? null_words[w] : 0ULL;
    uint8_t valid_byte =
        static_cast<uint8_t>(~(null_word >> ((b % 8) * 8U)) & 0xFFU);
    if (b + 1 == byte_len && (count % 8) != 0) {
      valid_byte &= static_cast<uint8_t>((1U << (count % 8)) - 1U);
    }
    validity->buffer.data[b] = valid_byte;
  }
  validity->buffer.size_bytes = static_cast<int64_t>(byte_len);
  validity->size_bits = static_cast<int64_t>(count);
  array->null_count = static_cast<int64_t>(null_count);
  return 0;
}

int AppendArrowColumnFallback(const ColumnVector& column,
                              const OutputColumn& output, ArrowArray* array) {
  for (size_t i = 0; i < column.Size(); ++i) {
    int result = 0;
    if (column.IsNull(i)) {
      result = ArrowArrayAppendNull(array, 1);
    } else if (output.arrow_type == NANOARROW_TYPE_STRING &&
               (column.IsHeterogeneous() ||
                output.type == ValueType::kNumeric ||
                output.type == ValueType::kStruct ||
                output.type == ValueType::kArray)) {
      const std::string serialized = column.IsHeterogeneous()
                                         ? column.ValueAt(i).AsString()
                                         : column.NestedData()[i].AsString();
      if (!IsValidUtf8Text(serialized)) {
        return EILSEQ;
      }
      ArrowBufferView bytes{};
      bytes.data.data = serialized.data();
      bytes.size_bytes = static_cast<int64_t>(serialized.size());
      result = ArrowArrayAppendBytes(array, bytes);
    } else if (output.arrow_type == NANOARROW_TYPE_STRING ||
               output.arrow_type == NANOARROW_TYPE_BINARY) {
      const std::string& value = column.StringData()[i];
      if (output.arrow_type == NANOARROW_TYPE_STRING &&
          !IsValidUtf8Text(value)) {
        return EILSEQ;
      }
      ArrowBufferView bytes{};
      bytes.data.data = value.data();
      bytes.size_bytes = static_cast<int64_t>(value.size());
      result = ArrowArrayAppendBytes(array, bytes);
    } else if (output.arrow_type == NANOARROW_TYPE_DOUBLE) {
      result = ArrowArrayAppendDouble(array, column.DoubleData()[i]);
    } else if (output.arrow_type == NANOARROW_TYPE_UINT64) {
      result = ArrowArrayAppendUInt(
          array, static_cast<uint64_t>(column.IntegerData()[i]));
    } else {
      result = ArrowArrayAppendInt(array, column.IntegerData()[i]);
    }
    if (result != 0) {
      return result;
    }
  }
  return 0;
}

int AppendArrowColumn(const ColumnVector& column, const OutputColumn& output,
                      ArrowArray* array) {
  const size_t count = column.Size();
  if (count == 0) {
    return 0;
  }
  if (column.Type() == ValueType::kNull) {
    return ArrowArrayAppendNull(array, static_cast<int64_t>(count));
  }
  if (column.IsHeterogeneous()) {
    if (output.arrow_type == NANOARROW_TYPE_STRING) {
      return AppendArrowColumnFallback(column, output, array);
    }
    return EINVAL;
  }
  if (column.Type() != output.type) {
    return EINVAL;
  }
  if (output.type == ValueType::kNumeric || output.type == ValueType::kStruct ||
      output.type == ValueType::kArray) {
    if (column.NestedData().size() < count) {
      return EINVAL;
    }
    return AppendArrowColumnFallback(column, output, array);
  }
  if (array->length != 0) {
    return AppendArrowColumnFallback(column, output, array);
  }

  const size_t null_count = CountNullBits(column, count);
  if (null_count == count) {
    return ArrowArrayAppendNull(array, static_cast<int64_t>(count));
  }
  const bool has_nulls = null_count > 0;

  if (output.arrow_type == NANOARROW_TYPE_STRING ||
      output.arrow_type == NANOARROW_TYPE_BINARY) {
    const auto& strings = column.StringData();
    if (strings.size() < count) {
      return EINVAL;
    }
    uint64_t total_bytes = 0;
    const bool check_utf8 = output.arrow_type == NANOARROW_TYPE_STRING;
    for (size_t i = 0; i < count; ++i) {
      if (has_nulls && column.IsNull(i)) {
        continue;
      }
      const std::string& value = strings[i];
      if (check_utf8 && !IsValidUtf8Text(value)) {
        return EILSEQ;
      }
      total_bytes += value.size();
    }
    ArrowBuffer* offsets_buf = ArrowArrayBuffer(array, 1);
    int32_t current_offset = 0;
    const bool has_initial_offset =
        offsets_buf->size_bytes == static_cast<int64_t>(sizeof(int32_t));
    if (!has_initial_offset && offsets_buf->size_bytes != 0) {
      return EINVAL;
    }
    if (has_initial_offset) {
      std::memcpy(&current_offset, offsets_buf->data, sizeof(int32_t));
    }
    if (static_cast<uint64_t>(current_offset) + total_bytes >
        static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) {
      return EOVERFLOW;
    }
    if (const int code = WriteValidityBitmap(column, count, null_count, array);
        code != 0) {
      return code;
    }
    const size_t new_offset_slots = count + (has_initial_offset ? 0U : 1U);
    if (const int code = ArrowBufferReserve(
            offsets_buf,
            static_cast<int64_t>(new_offset_slots * sizeof(int32_t)));
        code != 0) {
      return code;
    }
    ArrowBuffer* data_buf = ArrowArrayBuffer(array, 2);
    if (total_bytes > 0) {
      if (const int code =
              ArrowBufferReserve(data_buf, static_cast<int64_t>(total_bytes));
          code != 0) {
        return code;
      }
    }
    uint8_t* offset_out = offsets_buf->data + offsets_buf->size_bytes;
    if (!has_initial_offset) {
      std::memcpy(offset_out, &current_offset, sizeof(int32_t));
      offset_out += sizeof(int32_t);
      offsets_buf->size_bytes += static_cast<int64_t>(sizeof(int32_t));
    }
    uint8_t* data_out = data_buf->data == nullptr
                            ? nullptr
                            : data_buf->data + data_buf->size_bytes;
    for (size_t i = 0; i < count; ++i) {
      if (!has_nulls || !column.IsNull(i)) {
        const std::string& value = strings[i];
        if (!value.empty()) {
          std::memcpy(data_out, value.data(), value.size());
          data_out += value.size();
          current_offset += static_cast<int32_t>(value.size());
        }
      }
      std::memcpy(offset_out, &current_offset, sizeof(int32_t));
      offset_out += sizeof(int32_t);
    }
    offsets_buf->size_bytes += static_cast<int64_t>(count * sizeof(int32_t));
    data_buf->size_bytes += static_cast<int64_t>(total_bytes);
    array->length = static_cast<int64_t>(count);
    return 0;
  }

  if (output.arrow_type == NANOARROW_TYPE_DOUBLE) {
    const auto& doubles = column.DoubleData();
    if (doubles.size() < count) {
      return EINVAL;
    }
    if (const int code = WriteValidityBitmap(column, count, null_count, array);
        code != 0) {
      return code;
    }
    if (const int code =
            ArrowBufferAppend(ArrowArrayBuffer(array, 1), doubles.data(),
                              static_cast<int64_t>(count * sizeof(double)));
        code != 0) {
      return code;
    }
    array->length = static_cast<int64_t>(count);
    return 0;
  }

  const auto& integers = column.IntegerData();
  if (integers.size() < count) {
    return EINVAL;
  }

  if (output.arrow_type == NANOARROW_TYPE_DATE32) {
    for (size_t i = 0; i < count; ++i) {
      if (has_nulls && column.IsNull(i)) {
        continue;
      }
      if (integers[i] < std::numeric_limits<int32_t>::min() ||
          integers[i] > std::numeric_limits<int32_t>::max()) {
        return EINVAL;
      }
    }
    if (const int code = WriteValidityBitmap(column, count, null_count, array);
        code != 0) {
      return code;
    }
    ArrowBuffer* data_buf = ArrowArrayBuffer(array, 1);
    if (const int code = ArrowBufferReserve(
            data_buf, static_cast<int64_t>(count * sizeof(int32_t)));
        code != 0) {
      return code;
    }
    uint8_t* out = data_buf->data + data_buf->size_bytes;
    for (size_t i = 0; i < count; ++i) {
      const int32_t day = (!has_nulls || !column.IsNull(i))
                              ? static_cast<int32_t>(integers[i])
                              : 0;
      std::memcpy(out, &day, sizeof(int32_t));
      out += sizeof(int32_t);
    }
    data_buf->size_bytes += static_cast<int64_t>(count * sizeof(int32_t));
    array->length = static_cast<int64_t>(count);
    return 0;
  }

  if (output.arrow_type == NANOARROW_TYPE_BOOL) {
    if (const int code = WriteValidityBitmap(column, count, null_count, array);
        code != 0) {
      return code;
    }
    const size_t byte_len = (count + 7) / 8;
    ArrowBuffer* data_buf = ArrowArrayBuffer(array, 1);
    if (const int code =
            ArrowBufferReserve(data_buf, static_cast<int64_t>(byte_len));
        code != 0) {
      return code;
    }
    uint8_t* out = data_buf->data + data_buf->size_bytes;
    std::memset(out, 0, byte_len);
    for (size_t i = 0; i < count; ++i) {
      if ((!has_nulls || !column.IsNull(i)) && integers[i] != 0) {
        out[i >> 3U] |= static_cast<uint8_t>(1U << (i & 7U));
      }
    }
    data_buf->size_bytes += static_cast<int64_t>(byte_len);
    array->length = static_cast<int64_t>(count);
    return 0;
  }

  if (output.arrow_type == NANOARROW_TYPE_INT64 ||
      output.arrow_type == NANOARROW_TYPE_UINT64) {
    if (const int code = WriteValidityBitmap(column, count, null_count, array);
        code != 0) {
      return code;
    }
    if (const int code =
            ArrowBufferAppend(ArrowArrayBuffer(array, 1), integers.data(),
                              static_cast<int64_t>(count * sizeof(int64_t)));
        code != 0) {
      return code;
    }
    array->length = static_cast<int64_t>(count);
    return 0;
  }

  return AppendArrowColumnFallback(column, output, array);
}

int GetSchema(ArrowArrayStream* stream, ArrowSchema* out) noexcept {
  if (stream == nullptr || stream->private_data == nullptr || out == nullptr) {
    return EINVAL;
  }
  auto& state = *static_cast<StreamState*>(stream->private_data);
  *out = {};
  return ArrowSchemaDeepCopy(state.schema.get(), out);
}

int GetNext(ArrowArrayStream* stream, ArrowArray* out) noexcept {
  if (stream == nullptr || stream->private_data == nullptr || out == nullptr) {
    return EINVAL;
  }
  auto& state = *static_cast<StreamState*>(stream->private_data);
  *out = {};
  if (!state.query) {
    return state.failure;
  }
  try {
    const auto& query = *state.query;
    const ScopedQueryParallelismBudget budget(
        query.threads == 0 ? nullptr : query.active_queries.get(),
        query.threads);
    DataChunk chunk;
    auto& query_result = state.query->result;
    if (!query_result.has_value()) {
      return state.Fail(EIO, "Missing TinyLamb query result");
    }
    QueryResult& result = *query_result;
    size_t count = 0;
    if (state.first_batch) {
      chunk = std::move(*state.first_batch);
      state.first_batch.reset();
      count = chunk.Size();
    } else {
      count = result.NextBatch(&chunk);
    }
    if (count == 0) {
      const Status status = result.GetStatus();
      if (status != Status::kSuccess) {
        const std::string message = status.GetMessage().empty()
                                        ? ToString(status)
                                        : status.GetMessage();
        return state.Fail(EIO, message.c_str());
      }
      state.query.reset();
      return 0;
    }
    if (chunk.HasSelection()) {
      chunk.MaterializeSelection();
    }
    if (count != chunk.Size()) {
      return state.Fail(EINVAL,
                        "TinyLamb batch size does not match the row count");
    }
    if (chunk.ColumnCount() != state.columns.size()) {
      const std::string message = "TinyLamb batch has " +
                                  std::to_string(chunk.ColumnCount()) +
                                  " columns but its Arrow schema has " +
                                  std::to_string(state.columns.size());
      return state.Fail(EINVAL, message.c_str());
    }
    nanoarrow::UniqueArray array;
    ArrowError error{};
    if (const int code =
            ArrowArrayInitFromSchema(array.get(), state.schema.get(), &error);
        code != 0) {
      return state.Fail(code, error.message);
    }
    if (const int code = ArrowArrayStartAppending(array.get()); code != 0) {
      return state.Fail(code, "Could not start Arrow batch");
    }
    for (size_t i = 0; i < state.columns.size(); ++i) {
      const ColumnVector& column = chunk.ColumnAt(i);
      if (column.Size() != count) {
        return state.Fail(EINVAL, "TinyLamb batch contains a short column");
      }
      if (const int code =
              AppendArrowColumn(column, state.columns[i], array->children[i]);
          code != 0) {
        return state.Fail(code, "Could not convert TinyLamb column to Arrow");
      }
    }
    array->length = static_cast<int64_t>(count);
    if (const int code = ArrowArrayFinishBuildingDefault(array.get(), &error);
        code != 0) {
      return state.Fail(code, error.message);
    }
    array.move(out);
    return 0;
  } catch (const std::bad_alloc&) {
    return state.Fail(ENOMEM, "Could not allocate Arrow batch");
  } catch (const std::exception& exception) {
    return state.Fail(EIO, exception.what());
  } catch (...) {
    return state.Fail(EIO, "TinyLamb query failed while streaming");
  }
}

const char* GetLastError(ArrowArrayStream* stream) noexcept {
  if (stream == nullptr || stream->private_data == nullptr) {
    return nullptr;
  }
  const auto& state = *static_cast<const StreamState*>(stream->private_data);
  return state.last_error.message[0] == '\0' ? nullptr
                                             : state.last_error.message;
}

void ReleaseStream(ArrowArrayStream* stream) noexcept {
  if (stream == nullptr) {
    return;
  }
  const std::unique_ptr<StreamState> state(
      static_cast<StreamState*>(std::exchange(stream->private_data, nullptr)));
  *stream = {};
}

AdbcStatusCode DatabaseNew(AdbcDatabase* database, AdbcError* error) noexcept {
  return Guard(error, [&] {
    if (database == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Expected a non-null database handle");
    }
    database->private_data = std::make_unique<DatabaseState>().release();
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode DatabaseSetOption(AdbcDatabase* database, const char* key,
                                 const char* value, AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (database == nullptr || database->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Database is not allocated");
    }
    if (key == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Expected a non-null option key");
    }
    auto& state = *static_cast<DatabaseState*>(database->private_data);
    if (state.database) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Database is already open");
    }
    const std::string_view option(key);
    const std::string_view text = value == nullptr ? "" : value;
    if (option == ADBC_OPTION_URI) {
      state.path = text;
      return ADBC_STATUS_OK;
    }
    if (option == "tinylamb.threads") {
      size_t threads = 0;
      const auto [end, ec] =
          std::from_chars(text.data(), text.data() + text.size(), threads);
      if (ec != std::errc{} || end != text.data() + text.size() ||
          threads == 0) {
        return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                     "tinylamb.threads must be a positive integer");
      }
      state.threads = threads;
      return ADBC_STATUS_OK;
    }
    return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                 "Unsupported database option");
  });
}

AdbcStatusCode DatabaseInit(AdbcDatabase* database, AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (database == nullptr || database->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Database is not allocated");
    }
    auto& state = *static_cast<DatabaseState*>(database->private_data);
    if (state.database) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Database is already open");
    }
    std::string_view path = state.path;
    if (path.size() > 3 && path.ends_with(".db") &&
        path[path.size() - 4] != '/' && path[path.size() - 4] != '\\') {
      path.remove_suffix(3);
    }
    if (path.empty() || path.find("://") != std::string_view::npos) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Set uri to a local TinyLamb database path");
    }
    auto opened = Database::Create(path);
    if (!opened.HasValue()) {
      return Error(error, opened.GetStatus());
    }
    state.database = std::move(opened).MoveValue();
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode DatabaseRelease(AdbcDatabase* database,
                               AdbcError* /*unused*/) noexcept {
  if (database == nullptr) {
    return ADBC_STATUS_OK;
  }
  const std::unique_ptr<DatabaseState> state(static_cast<DatabaseState*>(
      std::exchange(database->private_data, nullptr)));
  return ADBC_STATUS_OK;
}

AdbcStatusCode ConnectionNew(AdbcConnection* connection,
                             AdbcError* error) noexcept {
  return Guard(error, [&] {
    if (connection == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Expected a non-null connection handle");
    }
    connection->private_data = std::make_unique<ConnectionState>().release();
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode ConnectionInit(AdbcConnection* connection,
                              AdbcDatabase* database,
                              AdbcError* error) noexcept {
  if (connection == nullptr || connection->private_data == nullptr ||
      database == nullptr || database->private_data == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_STATE,
                 "Expected an open database and a new connection");
  }
  const auto& state = *static_cast<DatabaseState*>(database->private_data);
  auto& attached = *static_cast<ConnectionState*>(connection->private_data);
  if (!state.database || attached.database) {
    return Error(error, ADBC_STATUS_INVALID_STATE,
                 "Expected an open database and a new connection");
  }
  attached = {.database = state.database,
              .active_queries = state.active_queries,
              .threads = state.threads};
  return ADBC_STATUS_OK;
}

AdbcStatusCode ConnectionSetOption(AdbcConnection* connection, const char* key,
                                   const char* value,
                                   AdbcError* error) noexcept {
  if (connection == nullptr || connection->private_data == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_STATE,
                 "Connection is not allocated");
  }
  if (key == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                 "Expected a non-null option key");
  }
  if (std::string_view(key) == ADBC_CONNECTION_OPTION_AUTOCOMMIT &&
      value != nullptr &&
      std::string_view(value) == ADBC_OPTION_VALUE_ENABLED) {
    return ADBC_STATUS_OK;
  }
  return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
               "TinyLamb ADBC supports read-only autocommit connections");
}

AdbcStatusCode ConnectionRelease(AdbcConnection* connection,
                                 AdbcError* /*unused*/) noexcept {
  if (connection == nullptr) {
    return ADBC_STATUS_OK;
  }
  const std::unique_ptr<ConnectionState> state(static_cast<ConnectionState*>(
      std::exchange(connection->private_data, nullptr)));
  return ADBC_STATUS_OK;
}

AdbcStatusCode StatementNew(AdbcConnection* connection,
                            AdbcStatement* statement,
                            AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (connection == nullptr || connection->private_data == nullptr ||
        statement == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE, "Connection is not open");
    }
    const auto& attached =
        *static_cast<ConnectionState*>(connection->private_data);
    if (!attached.database) {
      return Error(error, ADBC_STATUS_INVALID_STATE, "Connection is not open");
    }
    statement->private_data =
        std::make_unique<StatementState>(attached, std::string{}).release();
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode StatementSetSqlQuery(AdbcStatement* statement, const char* sql,
                                    AdbcError* error) noexcept {
  return Guard(error, [&] {
    if (statement == nullptr || statement->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Statement is not initialized");
    }
    auto& state = *static_cast<StatementState*>(statement->private_data);
    state.sql = sql == nullptr ? "" : sql;
    state.validated = false;
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode StatementPrepare(AdbcStatement* statement,
                                AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (statement == nullptr || statement->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Statement is not initialized");
    }
    auto& state = *static_cast<StatementState*>(statement->private_data);
    if (state.sql.empty()) {
      return Error(error, ADBC_STATUS_INVALID_STATE, "No SQL query is set");
    }
    if (!state.validated) {
      const AdbcStatusCode status = ValidateSingleQuerySql(state.sql, error);
      if (status != ADBC_STATUS_OK) {
        return status;
      }
      state.validated = true;
    }
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode StatementExecuteQuery(AdbcStatement* statement,
                                     ArrowArrayStream* out,
                                     int64_t* rows_affected,
                                     AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (statement == nullptr || statement->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Statement is not initialized");
    }
    auto& state = *static_cast<StatementState*>(statement->private_data);
    if (state.sql.empty()) {
      return Error(error, ADBC_STATUS_INVALID_STATE, "No SQL query is set");
    }
    if (out == nullptr) {
      return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                   "Expected a SELECT result stream", "0A000");
    }
    *out = {};
    if (!state.validated && !IsSingleSelectSql(state.sql)) {
      const AdbcStatusCode status = ValidateSingleQuerySql(state.sql, error);
      if (status != ADBC_STATUS_OK) {
        return status;
      }
      state.validated = true;
    }

    auto stream = std::make_unique<StreamState>();
    stream->query = std::make_unique<QueryState>(state.connection);
    const auto& query = *stream->query;
    const ScopedQueryParallelismBudget budget(
        query.threads == 0 ? nullptr : query.active_queries.get(),
        query.threads);
    auto result =
        stream->query->engine.Execute(stream->query->transaction, state.sql);
    if (!result.HasValue()) {
      return Error(error, result.GetStatus(),
                   stream->query->engine.LastError());
    }
    stream->query->result.emplace(std::move(result).MoveValue());
    if (!stream->query->result->Statement().has_value() ||
        *stream->query->result->Statement() != StatementType::kSelect) {
      return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                   "TinyLamb ADBC supports one read-only SELECT per statement",
                   "0A000");
    }
    const AdbcStatusCode schema_status =
        SetResultSchema(*stream, state.sql, error);
    if (schema_status != ADBC_STATUS_OK) {
      return schema_status;
    }
    if (rows_affected != nullptr) {
      *rows_affected = -1;
    }
    out->get_schema = GetSchema;
    out->get_next = GetNext;
    out->get_last_error = GetLastError;
    out->release = ReleaseStream;
    out->private_data = stream.release();
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode StatementRelease(AdbcStatement* statement,
                                AdbcError* /*unused*/) noexcept {
  if (statement == nullptr) {
    return ADBC_STATUS_OK;
  }
  const std::unique_ptr<StatementState> state(static_cast<StatementState*>(
      std::exchange(statement->private_data, nullptr)));
  return ADBC_STATUS_OK;
}

}  // namespace
}  // namespace tinylamb

#ifdef _WIN32
#define TINYLAMB_ADBC_EXPORT __declspec(dllexport)
#else
#define TINYLAMB_ADBC_EXPORT __attribute__((visibility("default")))
#endif

extern "C" TINYLAMB_ADBC_EXPORT AdbcStatusCode
AdbcDriverInit(int version, void* raw_driver, AdbcError* error) {
  if (version != ADBC_VERSION_1_0_0 && version != ADBC_VERSION_1_1_0) {
    return tinylamb::Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                           "Unsupported ADBC API version");
  }
  std::memset(raw_driver, 0,
              version == ADBC_VERSION_1_0_0 ? ADBC_DRIVER_1_0_0_SIZE
                                            : ADBC_DRIVER_1_1_0_SIZE);
  auto& driver = *static_cast<AdbcDriver*>(raw_driver);
  driver.DatabaseNew = tinylamb::DatabaseNew;
  driver.DatabaseInit = tinylamb::DatabaseInit;
  driver.DatabaseSetOption = tinylamb::DatabaseSetOption;
  driver.DatabaseRelease = tinylamb::DatabaseRelease;
  driver.ConnectionNew = tinylamb::ConnectionNew;
  driver.ConnectionInit = tinylamb::ConnectionInit;
  driver.ConnectionSetOption = tinylamb::ConnectionSetOption;
  driver.ConnectionRelease = tinylamb::ConnectionRelease;
  driver.StatementNew = tinylamb::StatementNew;
  driver.StatementSetSqlQuery = tinylamb::StatementSetSqlQuery;
  driver.StatementPrepare = tinylamb::StatementPrepare;
  driver.StatementExecuteQuery = tinylamb::StatementExecuteQuery;
  driver.StatementRelease = tinylamb::StatementRelease;
  return ADBC_STATUS_OK;
}
