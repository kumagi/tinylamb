/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <arrow-adbc/adbc.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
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
                     std::string_view message) noexcept {
  if (error != nullptr) {
    if (error->release != nullptr) {
      error->release(error);
    }
    error->vendor_code = 0;
    std::memset(error->sqlstate, 0, sizeof(error->sqlstate));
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
    case StatusCode::kIOError:
      code = ADBC_STATUS_IO;
      break;
    default:
      break;
  }
  if (!message.empty()) {
    return Error(error, code, message);
  }
  return Error(
      error, code,
      status.GetMessage().empty() ? ToString(status) : status.GetMessage());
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
  size_t threads{0};
};

struct ConnectionState {
  std::shared_ptr<Database> database;
  size_t threads{0};
};

struct StatementState {
  ConnectionState connection;
  std::string sql;
};

// Destroy the executor before its engine and transaction. An abandoned
// stream releases its read transaction in the same way as a consumed stream.
struct QueryState {
  explicit QueryState(const ConnectionState& connection)
      : database(connection.database),
        threads(connection.threads),
        transaction(database->BeginReadOnlyContext()),
        engine(*database) {}

  std::shared_ptr<Database> database;
  const size_t threads;
  const std::atomic<size_t> active{1};
  TransactionContext transaction;
  SqlEngine engine;
  std::optional<QueryResult> result;
};

struct OutputColumn {
  ValueType type;
  ArrowType arrow_type;
};

ArrowType ArrowTypeFor(ValueType type, const Column* column, bool is_unsigned) {
  switch (type) {
    case ValueType::kNull:
      return NANOARROW_TYPE_NA;
    case ValueType::kInt64:
      if (column != nullptr && column->IsBool()) {
        return NANOARROW_TYPE_BOOL;
      }
      return is_unsigned || (column != nullptr && column->IsUnsigned())
                 ? NANOARROW_TYPE_UINT64
                 : NANOARROW_TYPE_INT64;
    case ValueType::kDouble:
      return NANOARROW_TYPE_DOUBLE;
    case ValueType::kVarChar:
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

AdbcStatusCode SetResultSchema(StreamState& stream, const GoogleSqlAstNode& ast,
                               std::string_view source_sql, AdbcError* error) {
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
    auto statement = GoogleSqlAstVisitor::Visit(ast, source_sql);
    if (statement.HasValue()) {
      if (const auto* select =
              dynamic_cast<const SelectStatement*>(statement.Value().get())) {
        ExpandSelectListNamesFromAst(*select, {}, &expanded);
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
    const Column* column =
        !ast_names && i < columns.size() ? &columns[i] : nullptr;
    ValueType type = column != nullptr ? column->Type() : ValueType::kNull;
    if (type == ValueType::kNull && !ast_names && i < types.size()) {
      type = types[i];
    }
    const bool may_need_batch_unsigned =
        type == ValueType::kInt64 &&
        (column == nullptr || (!column->IsBool() && !column->IsUnsigned()));
    if (ast_names || type == ValueType::kNull || may_need_batch_unsigned) {
      // Some expressions have no declared type or omit unsigned metadata in
      // the plan (e.g. CAST(... AS UINT64) or MAX(u)). Preserve their first
      // batch for GetNext while reading its physical column types and flags.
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
    bool is_unsigned = column != nullptr && column->IsUnsigned();
    if (stream.first_batch && i < stream.first_batch->ColumnCount()) {
      const ColumnVector& vector = stream.first_batch->ColumnAt(i);
      if (type == ValueType::kNull) {
        type = vector.Type();
      }
      if (vector.IsUnsigned()) {
        is_unsigned = true;
      }
    }
    const ArrowType arrow_type = ArrowTypeFor(type, column, is_unsigned);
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
    if (ArrowSchemaSetType(field, arrow_type) != 0 ||
        ArrowSchemaSetName(field, name.empty() ? "" : name.data()) != 0) {
      return Error(error, ADBC_STATUS_INTERNAL,
                   "Could not allocate Arrow field");
    }
    stream.columns.push_back({type, arrow_type});
  }
  return ADBC_STATUS_OK;
}

int AppendArrowColumn(const ColumnVector& column, const OutputColumn& output,
                      size_t column_index, ArrowArray* array,
                      ArrowError* error) {
  if (column.IsHeterogeneous()) {
    ArrowErrorSet(error, "TinyLamb column %zu is heterogeneous", column_index);
    return EINVAL;
  }
  if (column.Type() == ValueType::kNull) {
    const int result =
        ArrowArrayAppendNull(array, static_cast<int64_t>(column.Size()));
    if (result != 0) {
      ArrowErrorSet(error,
                    "Could not append nulls to Arrow column %zu (errno %d)",
                    column_index, result);
    }
    return result;
  }
  if (column.Type() != output.type) {
    ArrowErrorSet(error, "TinyLamb column %zu type does not match Arrow schema",
                  column_index);
    return EINVAL;
  }
  if (output.arrow_type == NANOARROW_TYPE_INT64 && column.IsUnsigned()) {
    ArrowErrorSet(
        error, "TinyLamb column %zu is unsigned but Arrow schema expects INT64",
        column_index);
    return EINVAL;
  }
  for (size_t i = 0; i < column.Size(); ++i) {
    int result = 0;
    if (column.IsNull(i)) {
      result = ArrowArrayAppendNull(array, 1);
    } else if (output.arrow_type == NANOARROW_TYPE_STRING ||
               output.arrow_type == NANOARROW_TYPE_BINARY) {
      const std::string& value = column.StringData()[i];
      if (output.arrow_type == NANOARROW_TYPE_STRING &&
          !IsValidUtf8Text(value)) {
        ArrowErrorSet(error, "TinyLamb column %zu contains invalid UTF-8 text",
                      column_index);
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
      ArrowErrorSet(error,
                    "Could not append value to Arrow column %zu (errno %d)",
                    column_index, result);
      return result;
    }
  }
  return 0;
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
        query.threads == 0 ? nullptr : &query.active, query.threads);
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
      ArrowErrorSet(&error, "Could not start Arrow batch (errno %d)", code);
      return state.Fail(code, error.message);
    }
    for (size_t i = 0; i < state.columns.size(); ++i) {
      const ColumnVector& column = chunk.ColumnAt(i);
      if (column.Size() != count) {
        return state.Fail(EINVAL, "TinyLamb batch contains a short column");
      }
      error = {};
      if (const int code = AppendArrowColumn(column, state.columns[i], i,
                                             array->children[i], &error);
          code != 0) {
        return state.Fail(code,
                          error.message[0] != '\0'
                              ? error.message
                              : "Could not convert TinyLamb column to Arrow");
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
      static_cast<StreamState*>(stream->private_data));
  *stream = {};
}

AdbcStatusCode DatabaseNew(AdbcDatabase* database, AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (database == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Database handle is null");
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
                   "Database is not initialized");
    }
    if (key == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT, "Option key is null");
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
                   "Database is not initialized");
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
                               AdbcError* error) noexcept {
  if (database == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                 "Database handle is null");
  }
  const std::unique_ptr<DatabaseState> state(static_cast<DatabaseState*>(
      std::exchange(database->private_data, nullptr)));
  return ADBC_STATUS_OK;
}

AdbcStatusCode ConnectionNew(AdbcConnection* connection,
                             AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (connection == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Connection handle is null");
    }
    connection->private_data = std::make_unique<ConnectionState>().release();
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode ConnectionInit(AdbcConnection* connection,
                              AdbcDatabase* database,
                              AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (connection == nullptr || connection->private_data == nullptr ||
        database == nullptr || database->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Expected an initialized database and connection");
    }
    const auto& state = *static_cast<DatabaseState*>(database->private_data);
    auto& attached = *static_cast<ConnectionState*>(connection->private_data);
    if (!state.database || attached.database) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Expected an open database and a new connection");
    }
    attached = {.database = state.database, .threads = state.threads};
    return ADBC_STATUS_OK;
  });
}

AdbcStatusCode ConnectionSetOption(AdbcConnection* connection, const char* key,
                                   const char* value,
                                   AdbcError* error) noexcept {
  if (connection == nullptr || connection->private_data == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_STATE,
                 "Connection is not initialized");
  }
  if (key == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_ARGUMENT, "Option key is null");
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
                                 AdbcError* error) noexcept {
  if (connection == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                 "Connection handle is null");
  }
  const std::unique_ptr<ConnectionState> state(static_cast<ConnectionState*>(
      std::exchange(connection->private_data, nullptr)));
  return ADBC_STATUS_OK;
}

AdbcStatusCode StatementNew(AdbcConnection* connection,
                            AdbcStatement* statement,
                            AdbcError* error) noexcept {
  return Guard(error, [&]() -> AdbcStatusCode {
    if (connection == nullptr || connection->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Connection is not initialized");
    }
    if (statement == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                   "Statement handle is null");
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
  return Guard(error, [&]() -> AdbcStatusCode {
    if (statement == nullptr || statement->private_data == nullptr) {
      return Error(error, ADBC_STATUS_INVALID_STATE,
                   "Statement is not initialized");
    }
    auto& state = *static_cast<StatementState*>(statement->private_data);
    state.sql = sql == nullptr ? "" : sql;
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
                   "Expected a SELECT result stream");
    }
    *out = {};
    const auto parsed = GoogleSqlFrontend::Parse(state.sql);
    if (!parsed.ok) {
      return Error(error, ADBC_STATUS_INVALID_ARGUMENT, parsed.error);
    }
    const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
    if (!ast.HasValue()) {
      if (ast.GetStatus().GetMessage().find("multiple root nodes") !=
          std::string::npos) {
        return Error(
            error, ADBC_STATUS_NOT_IMPLEMENTED,
            "TinyLamb ADBC supports one read-only SELECT per statement");
      }
      return Error(error, ast.GetStatus());
    }
    const GoogleSqlAstNode& root = *ast.Value();
    if (root.kind != "QueryStatement" &&
        (root.kind != "Script" || root.children.size() != 1 ||
         root.children.front()->kind != "QueryStatement")) {
      return Error(error, ADBC_STATUS_NOT_IMPLEMENTED,
                   "TinyLamb ADBC supports one read-only SELECT per statement");
    }

    auto stream = std::make_unique<StreamState>();
    stream->query = std::make_unique<QueryState>(state.connection);
    const auto& query = *stream->query;
    const ScopedQueryParallelismBudget budget(
        query.threads == 0 ? nullptr : &query.active, query.threads);
    auto result =
        stream->query->engine.Execute(stream->query->transaction, state.sql);
    if (!result.HasValue()) {
      return Error(error, result.GetStatus(),
                   stream->query->engine.LastError());
    }
    stream->query->result.emplace(std::move(result).MoveValue());
    const std::string_view source = parsed.source_sql.empty()
                                        ? std::string_view(state.sql)
                                        : std::string_view(parsed.source_sql);
    const AdbcStatusCode schema_status =
        SetResultSchema(*stream, root, source, error);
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
                                AdbcError* error) noexcept {
  if (statement == nullptr) {
    return Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                 "Statement handle is null");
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
  if (raw_driver == nullptr) {
    return tinylamb::Error(error, ADBC_STATUS_INVALID_ARGUMENT,
                           "Driver output pointer is null");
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
  driver.StatementExecuteQuery = tinylamb::StatementExecuteQuery;
  driver.StatementRelease = tinylamb::StatementRelease;
  return ADBC_STATUS_OK;
}
