/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include <arrow-adbc/adbc.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <cstdint>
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
#include "common/value_type.hpp"
#include "database/database.hpp"
#include "database/transaction_context.hpp"
#include "expression/data_chunk.hpp"
#include "query/googlesql_ast.hpp"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/sql_engine.hpp"
#include "server/select_result_names.hpp"
#include "server/sql_scanner.hpp"
#include "type/column.hpp"
#include "type/date.hpp"
#include "type/interval.hpp"

namespace tinylamb {
namespace {

constexpr const char* kSelectOnly =
    "TinyLamb ADBC supports one read-only SELECT per statement";
constexpr const char* kNoKey = "Expected a non-null option key";
constexpr const char* kMissingResult = "Missing TinyLamb query result";

std::string StatusText(const Status& st) {
  return st.GetMessage().empty() ? ToString(st) : st.GetMessage();
}
void ReleaseError(AdbcError* err) noexcept {
  // NOLINTNEXTLINE(modernize-avoid-c-arrays)
  const std::unique_ptr<char[]> msg(std::exchange(err->message, nullptr));
  err->release = nullptr;
}
AdbcStatusCode Err(AdbcError* err, AdbcStatusCode code, std::string_view msg,
                   std::string_view ss = {}, int32_t vendor = 0) noexcept {
  if (err == nullptr) {
    return code;
  }
  if (err->release != nullptr) {
    err->release(err);
  }
  err->vendor_code = vendor;
  std::memset(err->sqlstate, 0, sizeof(err->sqlstate));
  if (ss.size() == sizeof(err->sqlstate)) {
    std::memcpy(err->sqlstate, ss.data(), sizeof(err->sqlstate));
  }
  try {
    // NOLINTNEXTLINE(modernize-avoid-c-arrays)
    auto buf = std::make_unique_for_overwrite<char[]>(msg.size() + 1);
    std::ranges::copy(msg, buf.get());
    buf[msg.size()] = '\0';
    err->message = buf.release();
    err->release = ReleaseError;
  } catch (const std::bad_alloc&) {
    err->message = nullptr;
  }
  return code;
}
AdbcStatusCode BadState(AdbcError* e, std::string_view m) noexcept {
  return Err(e, ADBC_STATUS_INVALID_STATE, m);
}
AdbcStatusCode BadArg(AdbcError* e, std::string_view m) noexcept {
  return Err(e, ADBC_STATUS_INVALID_ARGUMENT, m);
}
AdbcStatusCode NotImpl(AdbcError* e, std::string_view m,
                       std::string_view ss = {}) noexcept {
  return Err(e, ADBC_STATUS_NOT_IMPLEMENTED, m, ss);
}
AdbcStatusCode StatusErr(AdbcError* err, const Status& st,
                         std::string_view msg = {}) {
  const auto c = st.GetCode();
  const AdbcStatusCode code =
      c == StatusCode::kInvalidArgument  ? ADBC_STATUS_INVALID_ARGUMENT
      : c == StatusCode::kNotExists      ? ADBC_STATUS_NOT_FOUND
      : c == StatusCode::kAlreadyExists  ? ADBC_STATUS_ALREADY_EXISTS
      : c == StatusCode::kNotImplemented ? ADBC_STATUS_NOT_IMPLEMENTED
      : c == StatusCode::kQueryCanceled  ? ADBC_STATUS_CANCELLED
      : c == StatusCode::kIOError        ? ADBC_STATUS_IO
                                         : ADBC_STATUS_INTERNAL;
  const std::string fallback = msg.empty() ? StatusText(st) : std::string();
  return Err(err, code, msg.empty() ? std::string_view(fallback) : msg,
             SqlStateForStatus(st, "XX000"), static_cast<int32_t>(c));
}
template <typename Op>
AdbcStatusCode Guard(AdbcError* err, Op op) noexcept {
  try {
    return op();
  } catch (const std::exception& ex) {
    return Err(err, ADBC_STATUS_INTERNAL, ex.what());
  } catch (...) {
    return Err(err, ADBC_STATUS_INTERNAL, "TinyLamb driver operation failed");
  }
}

struct ConnectionState {
  [[nodiscard]] ScopedQueryParallelismBudget Budget() const {
    return {threads == 0 ? nullptr : active_queries.get(), threads};
  }
  std::shared_ptr<Database> database;
  std::shared_ptr<std::atomic<size_t>> active_queries;
  size_t threads{0};
};
struct DatabaseState {
  std::string path;
  ConnectionState conn{
      .database = nullptr,
      .active_queries = std::make_shared<std::atomic<size_t>>(0),
      .threads = 0};
};

struct StatementState {
  ConnectionState connection;
  std::string sql;
  bool validated{false};
};
// Destroy result before engine/transaction so abandoned streams release reads.
struct QueryState {
  explicit QueryState(const ConnectionState& c)
      : conn{c.database,
             c.active_queries ? c.active_queries
                              : std::make_shared<std::atomic<size_t>>(0),
             c.threads},
        transaction(conn.database->BeginReadOnlyContext()),
        engine(*conn.database) {
    conn.active_queries->fetch_add(1, std::memory_order_acq_rel);
  }
  QueryState(const QueryState&) = delete;
  QueryState& operator=(const QueryState&) = delete;
  QueryState(QueryState&&) = delete;
  QueryState& operator=(QueryState&&) = delete;
  ~QueryState() {
    result.reset();
    if (conn.active_queries != nullptr) {
      conn.active_queries->fetch_sub(1, std::memory_order_acq_rel);
    }
  }
  ConnectionState conn;
  TransactionContext transaction;
  SqlEngine engine;
  std::optional<QueryResult> result;
};
struct OutputColumn {
  ValueType type;
  ArrowType arrow_type;
};
struct StreamState {
  std::unique_ptr<QueryState> query;
  nanoarrow::UniqueSchema schema;
  std::vector<OutputColumn> columns;
  std::optional<DataChunk> first_batch;
  ArrowError last_error{};
  int failure{0};

  int Fail(int code, const char* msg) noexcept {
    ArrowErrorSet(&last_error, "%s", msg);
    failure = code;
    query.reset();
    return code;
  }
};
ArrowType ArrowTypeFor(ValueType type, const Column* col) noexcept {
  return type == ValueType::kNull ? NANOARROW_TYPE_NA
         : type == ValueType::kInt64
             ? (col != nullptr && col->IsBool()       ? NANOARROW_TYPE_BOOL
                : col != nullptr && col->IsUnsigned() ? NANOARROW_TYPE_UINT64
                                                      : NANOARROW_TYPE_INT64)
         : type == ValueType::kDouble ? NANOARROW_TYPE_DOUBLE
         : type == ValueType::kBytes  ? NANOARROW_TYPE_BINARY
         : type == ValueType::kDate   ? NANOARROW_TYPE_DATE32
         : (type == ValueType::kTimestamp || type == ValueType::kDatetime)
             ? NANOARROW_TYPE_TIMESTAMP
         : type == ValueType::kTime     ? NANOARROW_TYPE_TIME64
         : type == ValueType::kInterval ? NANOARROW_TYPE_INTERVAL_MONTH_DAY_NANO
         : (type == ValueType::kVarChar || type == ValueType::kNumeric ||
            type == ValueType::kStruct || type == ValueType::kArray)
             ? NANOARROW_TYPE_STRING
             : NANOARROW_TYPE_UNINITIALIZED;
}

template <typename State, typename Handle>
State* GetState(Handle* h, AdbcError* e, const char* msg) noexcept {
  return (h == nullptr || h->private_data == nullptr)
             ? (BadState(e, msg), static_cast<State*>(nullptr))
             : static_cast<State*>(h->private_data);
}
template <typename State, typename Handle, typename Fn>
AdbcStatusCode WithState(Handle* h, AdbcError* e, const char* msg,
                         Fn&& fn) noexcept {
  return Guard(e, [&]() -> AdbcStatusCode {
    auto* s = GetState<State>(h, e, msg);
    return s == nullptr ? AdbcStatusCode{ADBC_STATUS_INVALID_STATE} : fn(*s);
  });
}
template <typename Fn>
AdbcStatusCode WithUnopenedDb(AdbcDatabase* db, AdbcError* e,
                              Fn&& fn) noexcept {
  return WithState<DatabaseState>(
      db, e, "Database is not allocated",
      [&](DatabaseState& s) -> AdbcStatusCode {
        return s.conn.database ? BadState(e, "Database is already open")
                               : fn(s);
      });
}
template <typename Fn>
AdbcStatusCode WithStmtSql(AdbcStatement* stmt, AdbcError* e,
                           Fn&& fn) noexcept {
  return WithState<StatementState>(
      stmt, e, "Statement is not initialized",
      [&](StatementState& s) -> AdbcStatusCode {
        return s.sql.empty() ? BadState(e, "No SQL query is set") : fn(s);
      });
}
template <typename State, typename Handle>
AdbcStatusCode NewHandle(Handle* h, AdbcError* e) noexcept {
  return Guard(e, [&]() -> AdbcStatusCode {
    return h == nullptr
               ? BadArg(e, "Expected a non-null ADBC handle")
               : (h->private_data = std::make_unique<State>().release(),
                  AdbcStatusCode{ADBC_STATUS_OK});
  });
}
template <typename State, typename Handle>
AdbcStatusCode ReleaseHandle(Handle* h, AdbcError* /*u*/) noexcept {
  if (h != nullptr) {
    const std::unique_ptr<State> owned(
        static_cast<State*>(std::exchange(h->private_data, nullptr)));
  }
  return ADBC_STATUS_OK;
}
[[nodiscard]] bool IsSingleSelectSql(std::string_view sql) noexcept {
  size_t i = 0;
  while (pgwire::SkipSqlTrivia(sql, &i) && i < sql.size() && sql[i] == '(') {
    ++i;
  }
  if (!pgwire::SkipSqlTrivia(sql, &i) || i >= sql.size() ||
      !pgwire::IsSqlWordStart(sql[i])) {
    return false;
  }
  const size_t ks = i;
  while (i < sql.size() && pgwire::IsSqlWordCont(sql[i])) {
    ++i;
  }
  const auto kw = sql.substr(ks, i - ks);
  if (!IdentifierEquals(kw, "select") && !IdentifierEquals(kw, "with")) {
    return false;
  }
  while (pgwire::SkipSqlTrivia(sql, &i) && i < sql.size()) {
    const char ch = sql[i];
    if (ch == '\'' || ch == '"' || ch == '`') {
      if ((i > 0 && (sql[i - 1] == 'r' || sql[i - 1] == 'R')) ||
          (i + 2 < sql.size() && sql[i + 1] == ch && sql[i + 2] == ch) ||
          !pgwire::SkipSqlQuoted(sql, &i, /*allow_triple=*/false)) {
        return false;
      }
      continue;
    }
    if (ch == ';') {
      ++i;
      return pgwire::SkipSqlTrivia(sql, &i) && i == sql.size();
    }
    ++i;
  }
  return true;
}
AdbcStatusCode EnsureValidated(StatementState& s, AdbcError* e) {
  if (s.validated) {
    return ADBC_STATUS_OK;
  }
  const auto parsed = GoogleSqlFrontend::Parse(s.sql);
  if (!parsed.ok) {
    return Err(e, ADBC_STATUS_INVALID_ARGUMENT, parsed.error, "42601");
  }
  const auto ast = GoogleSqlAstParser::Parse(parsed.ast);
  if (!ast.HasValue()) {
    return StatusErr(e, ast.GetStatus());
  }
  const auto& r = *ast.Value();
  return (r.kind == "QueryStatement" ||
          (r.kind == "Script" && r.children.size() == 1 &&
           r.children.front()->kind == "QueryStatement"))
             ? (s.validated = true, AdbcStatusCode{ADBC_STATUS_OK})
             : NotImpl(e, kSelectOnly, "0A000");
}
AdbcStatusCode SetResultSchema(StreamState& s, std::string_view sql,
                               AdbcError* e) {
  auto& res = s.query->result;
  if (!res.has_value()) {
    return BadState(e, kMissingResult);
  }
  const auto& types = res->ColumnTypes();
  const auto& cols = res->Columns();
  const auto& rn = res->ColumnNames();
  if (rn.empty() && cols.empty()) {
    return NotImpl(e, "TinyLamb query does not expose an output schema");
  }
  std::vector<std::string> exp;
  if (std::ranges::find(rn, "*") != rn.end() &&
      (cols.empty() || std::ranges::any_of(cols, [](const Column& c) {
         return c.Name().name == "*";
       }))) {
    if (const auto p = GoogleSqlFrontend::Parse(sql); p.ok) {
      if (const auto ast = GoogleSqlAstParser::Parse(p.ast); ast.HasValue()) {
        const auto src =
            p.source_sql.empty() ? sql : std::string_view(p.source_sql);
        if (auto st = GoogleSqlAstVisitor::Visit(*ast.Value(), src);
            st.HasValue()) {
          if (const auto* sel =
                  dynamic_cast<const SelectStatement*>(st.Value().get())) {
            ExpandSelectListNamesFromAst(*sel, {}, &exp);
          }
        }
      }
    }
  }
  const bool ast_n = !exp.empty();
  const auto& names = ast_n ? exp : rn;
  const size_t n = ast_n || cols.empty() ? names.size() : cols.size();
  ArrowSchemaInit(s.schema.get());
  if (ArrowSchemaSetTypeStruct(s.schema.get(), static_cast<int64_t>(n)) != 0) {
    return Err(e, ADBC_STATUS_INTERNAL, "Could not allocate Arrow schema");
  }
  s.columns.reserve(n);
  for (size_t i = 0; i < n; ++i) {
    if (ast_n || ((i >= types.size() || types[i] == ValueType::kNull) &&
                  (i >= cols.size() || cols[i].Type() == ValueType::kNull))) {
      if (res->NextBatch(&s.first_batch.emplace()) == 0 &&
          res->GetStatus() != Status::kSuccess) {
        return StatusErr(e, res->GetStatus());
      }
      break;
    }
  }
  for (size_t i = 0; i < n; ++i) {
    const Column* col = !ast_n && i < cols.size() ? &cols[i] : nullptr;
    ValueType type =
        col != nullptr
            ? col->Type()
            : (!ast_n && i < types.size() ? types[i] : ValueType::kNull);
    if (type == ValueType::kNull && s.first_batch &&
        i < s.first_batch->ColumnCount()) {
      type = s.first_batch->ColumnAt(i).Type();
    }
    const ArrowType at = ArrowTypeFor(type, col);
    const std::string_view nm =
        i < names.size() && !names[i].empty() && names[i] != "*"
            ? std::string_view(names[i])
            : (col != nullptr ? std::string_view(col->Name().name)
                              : std::string_view());
    if (at == NANOARROW_TYPE_UNINITIALIZED) {
      return NotImpl(e, "Unsupported or unknown Arrow type for result column " +
                            std::to_string(i + 1) + " (" + std::string(nm) +
                            ")");
    }
    const std::string fn(nm);
    ArrowSchema* ch = s.schema->children[i];
    const int type_rc =
        (at == NANOARROW_TYPE_TIMESTAMP || at == NANOARROW_TYPE_TIME64)
            ? ArrowSchemaSetTypeDateTime(
                  ch, at, NANOARROW_TIME_UNIT_NANO,
                  type == ValueType::kTimestamp ? "UTC" : nullptr)
            : ArrowSchemaSetType(ch, at);
    if (type_rc != 0 || ArrowSchemaSetName(ch, fn.c_str()) != 0) {
      return Err(e, ADBC_STATUS_INTERNAL, "Could not allocate Arrow field");
    }
    s.columns.push_back({.type = type, .arrow_type = at});
  }
  return ADBC_STATUS_OK;
}
int AppendArrowColumn(const ColumnVector& col, const OutputColumn& out,
                      ArrowArray* arr) {
  const size_t n = col.Size();
  const ArrowType at = out.arrow_type;
  if (n == 0 || col.Type() == ValueType::kNull) {
    return n == 0 ? 0 : ArrowArrayAppendNull(arr, static_cast<int64_t>(n));
  }
  const bool het = col.IsHeterogeneous();
  const bool is_num = !het && out.type == ValueType::kNumeric;
  const bool is_ts = !het && (out.type == ValueType::kTimestamp ||
                              out.type == ValueType::kDatetime);
  const bool is_iv = !het && out.type == ValueType::kInterval;
  const bool nest = het || out.type == ValueType::kNumeric ||
                    out.type == ValueType::kStruct ||
                    out.type == ValueType::kArray;
  const bool bin = at == NANOARROW_TYPE_STRING || at == NANOARROW_TYPE_BINARY;
  const size_t avail = (is_num || is_ts)             ? n
                       : (nest || is_iv)             ? col.NestedData().size()
                       : bin                         ? col.StringData().size()
                       : at == NANOARROW_TYPE_DOUBLE ? col.DoubleData().size()
                                                     : col.IntegerData().size();
  if (het ? (at != NANOARROW_TYPE_STRING)
          : (col.Type() != out.type || avail < n)) {
    return EINVAL;
  }
  const auto no_nulls = [&]() {
    const auto bm = col.NullBitmap();
    return std::ranges::all_of(bm, [](uint64_t w) { return w == 0U; });
  };
  if (!het &&
      (at == NANOARROW_TYPE_INT64 || at == NANOARROW_TYPE_UINT64 ||
       at == NANOARROW_TYPE_DOUBLE) &&
      no_nulls()) {
    const void* src = at == NANOARROW_TYPE_DOUBLE
                          ? static_cast<const void*>(col.DoubleData().data())
                          : static_cast<const void*>(col.IntegerData().data());
    if (const int c =
            ArrowBufferAppend(ArrowArrayBuffer(arr, 1), src,
                              static_cast<int64_t>(n * sizeof(int64_t)));
        c != 0) {
      return c;
    }
    arr->length += static_cast<int64_t>(n);
    return 0;
  }
  if (const int c = ArrowArrayReserve(arr, static_cast<int64_t>(n)); c != 0) {
    return c;
  }
  for (size_t i = 0; i < n; ++i) {
    int c = 0;
    if (col.IsNull(i)) {
      c = ArrowArrayAppendNull(arr, 1);
    } else if (nest || bin) {
      const std::string owned =
          nest ? ((het || is_num) ? col.ValueAt(i) : col.NestedData()[i])
                     .AsString()
               : std::string{};
      const auto sv = nest ? std::string_view(owned)
                           : std::string_view(col.StringData()[i]);
      if (at == NANOARROW_TYPE_STRING && !IsValidUtf8Text(sv)) {
        return EILSEQ;
      }
      ArrowBufferView bv{};
      bv.data.data = sv.data();
      bv.size_bytes = static_cast<int64_t>(sv.size());
      c = ArrowArrayAppendBytes(arr, bv);
    } else if (is_ts) {
      const TimestampValue ts = col.TimestampAt(i);
      if (!ts.IsValid()) {
        return EINVAL;
      }
      // Rewrite negative seconds with positive nanos as
      // (seconds + 1) * 1e9 - (1e9 - nanos) so INT64_MIN (1677-09-21) fits
      // without overflowing the intermediate product.
      int64_t sec_ns = 0;
      int64_t total_ns = 0;
      const bool overflow =
          (ts.seconds < 0 && ts.nanos > 0)
              ? (__builtin_mul_overflow(ts.seconds + 1,
                                        int64_t{kNanosPerSecond}, &sec_ns) ||
                 __builtin_sub_overflow(
                     sec_ns, int64_t{kNanosPerSecond - ts.nanos}, &total_ns))
              : (__builtin_mul_overflow(ts.seconds, int64_t{kNanosPerSecond},
                                        &sec_ns) ||
                 __builtin_add_overflow(sec_ns, int64_t{ts.nanos}, &total_ns));
      if (overflow) {
        return ERANGE;
      }
      c = ArrowArrayAppendInt(arr, total_ns);
    } else if (is_iv) {
      const IntervalValue& iv = col.NestedData()[i].AsInterval();
      if (iv.months < std::numeric_limits<int32_t>::min() ||
          iv.months > std::numeric_limits<int32_t>::max() ||
          iv.days < std::numeric_limits<int32_t>::min() ||
          iv.days > std::numeric_limits<int32_t>::max()) {
        return ERANGE;
      }
      ArrowInterval aiv{};
      ArrowIntervalInit(&aiv, NANOARROW_TYPE_INTERVAL_MONTH_DAY_NANO);
      aiv.months = static_cast<int32_t>(iv.months);
      aiv.days = static_cast<int32_t>(iv.days);
      aiv.ns = iv.nanos;
      c = ArrowArrayAppendInterval(arr, &aiv);
    } else if (at == NANOARROW_TYPE_DOUBLE) {
      c = ArrowArrayAppendDouble(arr, col.DoubleData()[i]);
    } else if (at == NANOARROW_TYPE_UINT64) {
      c = ArrowArrayAppendUInt(arr,
                               static_cast<uint64_t>(col.IntegerData()[i]));
    } else {
      const int64_t v = col.IntegerData()[i];
      if (at == NANOARROW_TYPE_DATE32 &&
          (v < std::numeric_limits<int32_t>::min() ||
           v > std::numeric_limits<int32_t>::max())) {
        return EINVAL;
      }
      if (at == NANOARROW_TYPE_TIME64 && !IsValidTimeNanos(v)) {
        return EINVAL;
      }
      c = ArrowArrayAppendInt(arr, v);
    }
    if (c != 0) {
      return c;
    }
  }
  return 0;
}
int GetSchema(ArrowArrayStream* s, ArrowSchema* out) noexcept {
  return (s == nullptr || s->private_data == nullptr || out == nullptr)
             ? EINVAL
             : (*out = {},
                ArrowSchemaDeepCopy(
                    static_cast<StreamState*>(s->private_data)->schema.get(),
                    out));
}

int GetNext(ArrowArrayStream* st, ArrowArray* out) noexcept {
  if (st == nullptr || st->private_data == nullptr || out == nullptr) {
    return EINVAL;
  }
  auto& s = *static_cast<StreamState*>(st->private_data);
  *out = {};
  if (!s.query) {
    return s.failure;
  }
  try {
    const auto budget = s.query->conn.Budget();
    auto& qr = s.query->result;
    if (!qr.has_value()) {
      return s.Fail(EIO, kMissingResult);
    }
    DataChunk ch;
    if (s.first_batch) {
      ch = std::move(*s.first_batch);
      s.first_batch.reset();
    } else {
      static_cast<void>(qr->NextBatch(&ch));
    }
    if (ch.Size() == 0) {
      if (const Status qst = qr->GetStatus(); qst != Status::kSuccess) {
        return s.Fail(EIO, StatusText(qst).c_str());
      }
      s.query.reset();
      return 0;
    }
    if (ch.HasSelection()) {
      ch.MaterializeSelection();
    }
    if (ch.ColumnCount() != s.columns.size()) {
      return s.Fail(EINVAL,
                    ("TinyLamb batch has " + std::to_string(ch.ColumnCount()) +
                     " columns but its Arrow schema has " +
                     std::to_string(s.columns.size()))
                        .c_str());
    }
    nanoarrow::UniqueArray arr;
    ArrowError err{};
    if (const int c = ArrowArrayInitFromSchema(arr.get(), s.schema.get(), &err);
        c != 0) {
      return s.Fail(c, err.message);
    }
    if (const int c = ArrowArrayStartAppending(arr.get()); c != 0) {
      return s.Fail(c, "Could not start Arrow batch");
    }
    for (size_t i = 0; i < s.columns.size(); ++i) {
      if (ch.ColumnAt(i).Size() != ch.Size()) {
        return s.Fail(EINVAL, "TinyLamb batch contains a short column");
      }
      if (const int c =
              AppendArrowColumn(ch.ColumnAt(i), s.columns[i], arr->children[i]);
          c != 0) {
        return s.Fail(c, "Could not convert TinyLamb column to Arrow");
      }
    }
    arr->length = static_cast<int64_t>(ch.Size());
    const int c = ArrowArrayFinishBuildingDefault(arr.get(), &err);
    return c != 0 ? s.Fail(c, err.message) : (arr.move(out), 0);
  } catch (const std::bad_alloc&) {
    return s.Fail(ENOMEM, "Could not allocate Arrow batch");
  } catch (const std::exception& ex) {
    return s.Fail(EIO, ex.what());
  } catch (...) {
    return s.Fail(EIO, "TinyLamb query failed while streaming");
  }
}

const char* GetLastError(ArrowArrayStream* s) noexcept {
  const auto* st =
      s != nullptr ? static_cast<const StreamState*>(s->private_data) : nullptr;
  return st != nullptr && st->last_error.message[0] != '\0'
             ? st->last_error.message
             : nullptr;
}
void ReleaseStream(ArrowArrayStream* stream) noexcept {
  if (stream != nullptr) {
    const std::unique_ptr<StreamState> owned(static_cast<StreamState*>(
        std::exchange(stream->private_data, nullptr)));
    *stream = {};
  }
}
AdbcStatusCode DatabaseSetOption(AdbcDatabase* db, const char* key,
                                 const char* value, AdbcError* e) noexcept {
  return WithUnopenedDb(db, e, [&](DatabaseState& s) -> AdbcStatusCode {
    if (key == nullptr) {
      return BadArg(e, kNoKey);
    }
    const std::string_view opt(key), text = value == nullptr ? "" : value;
    if (opt == ADBC_OPTION_URI) {
      s.path = text;
      return ADBC_STATUS_OK;
    }
    if (opt != "tinylamb.threads") {
      return NotImpl(e, "Unsupported database option");
    }
    size_t threads = 0;
    const auto [end, ec] =
        std::from_chars(text.data(), text.data() + text.size(), threads);
    return (ec != std::errc{} || end != text.data() + text.size() ||
            threads == 0)
               ? BadArg(e, "tinylamb.threads must be a positive integer")
               : (s.conn.threads = threads, AdbcStatusCode{ADBC_STATUS_OK});
  });
}
AdbcStatusCode DatabaseInit(AdbcDatabase* db, AdbcError* e) noexcept {
  return WithUnopenedDb(db, e, [&](DatabaseState& s) -> AdbcStatusCode {
    std::string_view path = s.path;
    if (path.size() > 3 && path.ends_with(".db") &&
        path[path.size() - 4] != '/' && path[path.size() - 4] != '\\') {
      path.remove_suffix(3);
    }
    if (path.empty() || path.find("://") != std::string_view::npos) {
      return BadArg(e, "Set uri to a local TinyLamb database path");
    }
    auto opened = Database::Create(path);
    return !opened.HasValue()
               ? StatusErr(e, opened.GetStatus())
               : (s.conn.database = std::move(opened).MoveValue(),
                  AdbcStatusCode{ADBC_STATUS_OK});
  });
}
AdbcStatusCode ConnectionInit(AdbcConnection* conn, AdbcDatabase* db,
                              AdbcError* e) noexcept {
  constexpr const char* kMsg = "Expected an open database and a new connection";
  auto* attached = GetState<ConnectionState>(conn, e, kMsg);
  const auto* state = GetState<DatabaseState>(db, e, kMsg);
  return (attached == nullptr || state == nullptr) ? ADBC_STATUS_INVALID_STATE
         : (!state->conn.database || attached->database)
             ? BadState(e, kMsg)
             : (*attached = state->conn, AdbcStatusCode{ADBC_STATUS_OK});
}
AdbcStatusCode ConnectionSetOption(AdbcConnection* conn, const char* key,
                                   const char* value, AdbcError* e) noexcept {
  return GetState<ConnectionState>(conn, e, "Connection is not allocated") ==
                 nullptr
             ? AdbcStatusCode{ADBC_STATUS_INVALID_STATE}
         : key == nullptr ? BadArg(e, kNoKey)
         : (std::string_view(key) == ADBC_CONNECTION_OPTION_AUTOCOMMIT &&
            value != nullptr &&
            std::string_view(value) == ADBC_OPTION_VALUE_ENABLED)
             ? AdbcStatusCode{ADBC_STATUS_OK}
             : NotImpl(e,
                       "TinyLamb ADBC supports read-only autocommit "
                       "connections");
}
AdbcStatusCode StatementNew(AdbcConnection* conn, AdbcStatement* stmt,
                            AdbcError* e) noexcept {
  return WithState<ConnectionState>(
      conn, e, "Connection is not open",
      [&](const ConnectionState& c) -> AdbcStatusCode {
        if (stmt == nullptr || !c.database) {
          return BadState(e, "Connection is not open");
        }
        auto st = std::make_unique<StatementState>();
        st->connection = c;
        stmt->private_data = st.release();
        return ADBC_STATUS_OK;
      });
}
AdbcStatusCode StatementSetSqlQuery(AdbcStatement* stmt, const char* sql,
                                    AdbcError* e) noexcept {
  return WithState<StatementState>(stmt, e, "Statement is not initialized",
                                   [&](StatementState& s) -> AdbcStatusCode {
                                     s.sql = sql == nullptr ? "" : sql;
                                     s.validated = false;
                                     return ADBC_STATUS_OK;
                                   });
}
AdbcStatusCode StatementPrepare(AdbcStatement* stmt, AdbcError* e) noexcept {
  return WithStmtSql(stmt, e,
                     [&](StatementState& s) { return EnsureValidated(s, e); });
}
AdbcStatusCode StatementExecuteQuery(AdbcStatement* stmt, ArrowArrayStream* out,
                                     int64_t* rows, AdbcError* e) noexcept {
  return WithStmtSql(stmt, e, [&](StatementState& s) -> AdbcStatusCode {
    if (out == nullptr) {
      return NotImpl(e, "Expected a SELECT result stream", "0A000");
    }
    *out = {};
    if (!IsSingleSelectSql(s.sql)) {
      if (const auto st = EnsureValidated(s, e); st != ADBC_STATUS_OK) {
        return st;
      }
    }
    auto st = std::make_unique<StreamState>();
    st->query = std::make_unique<QueryState>(s.connection);
    const auto budget = st->query->conn.Budget();
    auto res = st->query->engine.Execute(st->query->transaction, s.sql);
    if (!res.HasValue()) {
      return StatusErr(e, res.GetStatus(), st->query->engine.LastError());
    }
    auto& qr = st->query->result.emplace(std::move(res).MoveValue());
    if (!qr.Statement().has_value() ||
        *qr.Statement() != StatementType::kSelect) {
      return NotImpl(e, kSelectOnly, "0A000");
    }
    if (const auto sc = SetResultSchema(*st, s.sql, e); sc != ADBC_STATUS_OK) {
      return sc;
    }
    if (rows != nullptr) {
      *rows = -1;
    }
    *out = {.get_schema = GetSchema,
            .get_next = GetNext,
            .get_last_error = GetLastError,
            .release = ReleaseStream,
            .private_data = st.release()};
    return ADBC_STATUS_OK;
  });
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
  namespace tl = tinylamb;
  if (version != ADBC_VERSION_1_0_0 && version != ADBC_VERSION_1_1_0) {
    return tl::NotImpl(error, "Unsupported ADBC API version");
  }
  if (raw_driver == nullptr) {
    return tl::BadArg(error, "Expected a non-null AdbcDriver pointer");
  }
  std::memset(raw_driver, 0,
              version == ADBC_VERSION_1_0_0 ? ADBC_DRIVER_1_0_0_SIZE
                                            : ADBC_DRIVER_1_1_0_SIZE);
  auto& d = *static_cast<AdbcDriver*>(raw_driver);
  d.DatabaseNew = tl::NewHandle<tl::DatabaseState, AdbcDatabase>;
  d.DatabaseInit = tl::DatabaseInit;
  d.DatabaseSetOption = tl::DatabaseSetOption;
  d.DatabaseRelease = tl::ReleaseHandle<tl::DatabaseState, AdbcDatabase>;
  d.ConnectionNew = tl::NewHandle<tl::ConnectionState, AdbcConnection>;
  d.ConnectionInit = tl::ConnectionInit;
  d.ConnectionSetOption = tl::ConnectionSetOption;
  d.ConnectionRelease = tl::ReleaseHandle<tl::ConnectionState, AdbcConnection>;
  d.StatementNew = tl::StatementNew;
  d.StatementSetSqlQuery = tl::StatementSetSqlQuery;
  d.StatementPrepare = tl::StatementPrepare;
  d.StatementExecuteQuery = tl::StatementExecuteQuery;
  d.StatementRelease = tl::ReleaseHandle<tl::StatementState, AdbcStatement>;
  return ADBC_STATUS_OK;
}
