/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_POSTGRES_PROTOCOL_HPP
#define TINYLAMB_POSTGRES_PROTOCOL_HPP

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/status_or.hpp"
#include "executor/data_chunk.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/value_type.hpp"

namespace tinylamb::pgwire {

constexpr uint32_t kProtocolVersion30 = 196608;
// T3102: protocol request codes carry the official wire-message spelling
// (SSLRequest / GSSENCRequest / CancelRequest) so a grep for `SSL` finds
// the constant, the parser branch, and the tests in one sweep. Internal
// feature identifiers elsewhere in the tree keep camelCase (kWal...,
// kJit...); these three name protocol messages, not features.
constexpr uint32_t kSSLRequestCode = 80877103;
constexpr uint32_t kCancelRequestCode = 80877102;
constexpr uint32_t kGSSEncRequestCode = 80877104;

// Dedicated PostgreSQL type OID for VECTOR (in PostgreSQL's user-defined OID
// range, matching pgvector's convention so drivers can select a vector codec
// via RowDescription or pg_catalog.pg_type lookup).
inline constexpr uint32_t kPgVectorTypeOid = 16385;
inline constexpr uint32_t kPgBoolTypeOid = 16;
inline constexpr uint32_t kPgNumericTypeOid = 1700;

struct StartupPacket {
  uint32_t protocol_version{0};
  std::unordered_map<std::string, std::string> parameters;
};

struct ColumnDescription {
  std::string name;
  ValueType type{ValueType::kVarChar};
  uint32_t pg_type_oid{0};
  int16_t pg_type_length{0};
  int32_t pg_type_modifier{-1};
};

// PostgreSQL v3 Extended Query frontend messages.
struct ParseMessage {
  std::string statement_name;
  std::string query;
  std::vector<uint32_t> param_types;
};

struct BindMessage {
  std::string portal_name;
  std::string statement_name;
  std::vector<uint16_t> param_formats;
  std::vector<std::optional<std::string>> params;
  std::vector<uint16_t> result_formats;
};

struct DescribeMessage {
  char target{'\0'};  // 'S' (prepared statement) or 'P' (portal).
  std::string name;
};

struct ExecuteMessage {
  std::string portal_name;
  uint32_t max_rows{0};  // 0 means unlimited.
};

struct CloseMessage {
  char target{'\0'};  // 'S' (prepared statement) or 'P' (portal).
  std::string name;
};

StatusOr<uint16_t> ReadUint16(std::string_view bytes, size_t offset);
StatusOr<uint32_t> ReadUint32(std::string_view bytes, size_t offset);
void AppendUint16(std::string* output, uint16_t value);
void AppendUint32(std::string* output, uint32_t value);

StatusOr<ParseMessage> ParseParseMessage(std::string_view payload);
StatusOr<BindMessage> ParseBindMessage(std::string_view payload);
StatusOr<DescribeMessage> ParseDescribeMessage(std::string_view payload);
StatusOr<ExecuteMessage> ParseExecuteMessage(std::string_view payload);
StatusOr<CloseMessage> ParseCloseMessage(std::string_view payload);
// Cap on the expanded SQL string produced by BindSqlParameters, preventing
// multiplicative amplification when a single Bind parameter is referenced many
// times (e.g. `SELECT $1,$1,...` with a large parameter). Passing
// max_output_bytes = 0 disables the cap (unlimited).
inline constexpr size_t kMaxBoundSqlBytes = size_t{32} * 1024 * 1024;

StatusOr<std::string> BindSqlParameters(
    std::string_view sql, const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params,
    size_t max_output_bytes = kMaxBoundSqlBytes);

// Decodes a single PostgreSQL Bind parameter into a typed tinyLamb `Value`
// using the same OID/format validation rules as `RenderParamAsSqlLiteral`.
StatusOr<Value> DecodePgParamValue(uint32_t param_oid, uint16_t format_code,
                                   const std::optional<std::string>& raw);

// Decodes all PostgreSQL Bind parameters into `Value` slots (`$1` -> index 0).
StatusOr<std::vector<Value>> DecodeSqlParameters(
    const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params);

// Decodes Bind parameters into `Value` slots while verifying unquoted `$N`
// parameter bounds and enforcing `max_output_bytes` against expansion
// amplification without constructing a rewritten SQL string.
StatusOr<std::vector<Value>> DecodeAndValidateBoundSqlParameters(
    std::string_view sql, const std::vector<uint32_t>& param_types,
    const std::vector<uint16_t>& param_formats,
    const std::vector<std::optional<std::string>>& params,
    size_t max_output_bytes = kMaxBoundSqlBytes);

// Returns true if `oid` is 0 (unspecified) or a PostgreSQL type OID recognized
// by tinylamb's wire protocol.
bool IsSupportedPgTypeOid(uint32_t oid);

// Maps a tinylamb ValueType to its default PostgreSQL type OID.
uint32_t ValueTypeToPgTypeOid(ValueType type);

struct TableColumnOid {
  std::string name;
  uint32_t pg_type_oid{0};
};

using TableSchemaLookup =
    std::function<std::vector<TableColumnOid>(std::string_view table_name)>;

// Resizes `param_types` to `param_count` (preserving declared non-zero OIDs)
// and infers PostgreSQL type OIDs for unspecified (0) slots from SQL context
// (INSERT VALUES, UPDATE SET, column comparisons, arithmetic/literal operands,
// CAST, LIMIT/OFFSET).
void InferSqlParameterTypes(std::string_view sql, size_t param_count,
                            const TableSchemaLookup& lookup_table,
                            std::vector<uint32_t>* param_types);

std::optional<StartupPacket> ParseStartupPacket(std::string_view packet,
                                                std::string* error);
// Roll back a withheld response, preserving the earlier bytes still queued.
void DiscardQueuedReply(std::string& output, size_t sent_prefix,
                        size_t earlier_pending_bytes);
std::string AuthenticationOk();
std::string AuthenticationCleartextPassword();
std::string AuthenticationSASL(const std::vector<std::string>& mechanisms);
std::string AuthenticationSASLContinue(std::string_view data);
std::string AuthenticationSASLFinal(std::string_view data);

// Pure-C++ RFC 6234 / 2104 / 8018 / 4648 / 7677 cryptographic and SCRAM-SHA-256
// primitives (unconditional, zero external dependency).
[[nodiscard]] std::array<uint8_t, 32> Sha256(std::string_view data) noexcept;
[[nodiscard]] std::array<uint8_t, 32> HmacSha256(
    std::string_view key, std::string_view data) noexcept;
[[nodiscard]] std::array<uint8_t, 32> Pbkdf2HmacSha256(
    std::string_view password, std::span<const uint8_t> salt,
    uint32_t iterations) noexcept;
[[nodiscard]] std::string Base64Encode(std::span<const uint8_t> data);
[[nodiscard]] std::optional<std::vector<uint8_t>> Base64Decode(
    std::string_view encoded);
[[nodiscard]] bool ConstantTimeBytesEqual(std::string_view a,
                                          std::string_view b) noexcept;

class ScramSha256Session {
 public:
  // Processes a PostgreSQL SASLInitialResponse ('p') payload (`mechanism\0` +
  // int32 length + client-first-message). Returns the server-first-message to
  // wrap in AuthenticationSASLContinue, or an error Status (kInvalidArgument
  // for malformed SASL frames -> 08P01, kNotImplemented for unsupported
  // mechanism -> 28P01).
  StatusOr<std::string> HandleClientFirst(std::string_view sasl_initial_payload,
                                          std::string_view server_nonce_b64,
                                          std::span<const uint8_t> salt,
                                          uint32_t iterations = 4096);

  enum class VerifyStatus {
    kOk,
    kProtocolError,
    kAuthFailed,
  };
  struct VerifyResult {
    VerifyStatus status{VerifyStatus::kProtocolError};
    std::string payload;  // server-final-message ("v=...") on kOk, else error.
  };

  // Processes a PostgreSQL SASLResponse ('p') client-final-message payload and
  // verifies it against `expected_password`.
  VerifyResult VerifyClientFinal(std::string_view client_final_message,
                                 std::string_view expected_password);

 private:
  std::string gs2_header_;
  std::string client_first_bare_;
  std::string server_first_message_;
  std::string combined_nonce_;
  std::vector<uint8_t> salt_;
  uint32_t iterations_{4096};
  bool initialized_{false};
};
std::string ParameterStatus(std::string_view name, std::string_view value);
// Appends one ParameterStatus frame directly into `output` (no temporary
// string), so a batch of frames can be built in a single buffer.
void AppendParameterStatus(std::string* output, std::string_view name,
                           std::string_view value);
std::string BackendKeyData(uint32_t process_id, uint32_t secret_key);
std::string ReadyForQuery(char transaction_status);
// `severity` fills the S/V fields. PostgreSQL's convention: "ERROR" for
// statements that keep the session, "FATAL" when the server closes the
// connection right after the frame (P655). Default matches Simple Query
// statement errors.
std::string ErrorResponse(std::string_view message,
                          std::string_view sqlstate = "XX000",
                          std::string_view severity = "ERROR",
                          std::optional<size_t> position = std::nullopt);

struct SqlStatement {
  std::string text;
  size_t position{1};  // One-based UTF-8 character position in Query message.
};

// Maps a GoogleSQL parser diagnostic to a position in the original query.
std::optional<size_t> SqlErrorPosition(std::string_view message,
                                       const SqlStatement& statement,
                                       size_t parsed_byte_offset);
// NoticeResponse ('N'): same field layout as ErrorResponse. The caller chooses
// NOTICE or WARNING severity according to the PostgreSQL condition being sent.
std::string NoticeResponse(std::string_view message,
                           std::string_view sqlstate = "00000",
                           std::string_view severity = "NOTICE");
std::string EmptyQueryResponse();
std::string ParseComplete();
std::string BindComplete();
std::string CloseComplete();
std::string NoData();
std::string PortalSuspended();
std::string ParameterDescription(const std::vector<uint32_t>& param_oids);
// Callers check that column and value counts fit uint16_t before encoding;
// the encoder CHECK_MSGs as a last resort rather than desynchronize the wire.
// `result_formats` follows PostgreSQL Bind semantics: empty = all text (0),
// size 1 = broadcast to all columns, size N = per-column format (0=text,
// 1=binary).
std::string RowDescription(const std::vector<ColumnDescription>& columns,
                           const std::vector<uint16_t>& result_formats = {});
StatusOr<std::string> TryRowDescription(
    const std::vector<ColumnDescription>& columns,
    const std::vector<uint16_t>& result_formats = {});
std::string DataRow(const Row& row,
                    const std::vector<uint16_t>& result_formats = {},
                    const std::vector<ColumnDescription>& columns = {});
StatusOr<std::string> TryDataRow(
    const Row& row, const std::vector<uint16_t>& result_formats = {},
    const std::vector<ColumnDescription>& columns = {});
// Appends one PostgreSQL DataRow wire frame straight from columnar storage.
// When `result_formats` selects text format (empty or 0), output is
// byte-for-byte identical to `wire_out->append(DataRow(chunk.RowAt(row_idx)))`.
// Lean proof:
// lean/TinylambOpt/ResearchProofs/ColumnarToPgWireChunkedFramingEquiv.lean
// (sound)
Status AppendDataRowFromChunk(
    std::string* wire_out, const DataChunk& chunk, size_t row_idx,
    const std::vector<uint16_t>& result_formats = {},
    const std::vector<ColumnDescription>& columns = {});
// Appends DataRow wire frames for rows `[row_begin, row_end)` up to `max_bytes`
// (writing at least one row when `row_begin < row_end`). Sets `*rows_written`
// to the number of rows encoded. Uses a specialized zero-allocation fixed-width
// fast path when all columns are fixed-width binary (int8/float8/date).
Status AppendDataRowsFromChunk(
    std::string* wire_out, const DataChunk& chunk, size_t row_begin,
    size_t row_end, size_t max_bytes,
    const std::vector<uint16_t>& result_formats, size_t* rows_written,
    const std::vector<ColumnDescription>& columns = {});
std::string CommandComplete(std::string_view tag);
std::string NegotiateProtocolVersion(
    uint32_t newest_minor,
    const std::vector<std::string>& unsupported_parameters);

// Cap on the statements one split emits, bounding what a single 16 MiB Q
// message can make the splitter allocate (`a;a;a;...` is ~8M non-empty
// one-character statements). Overflow returns kInvalidArgument instead of
// hundreds of MB of transient strings. Passing max_statements = 0 disables
// the cap (unlimited).
inline constexpr size_t kMaxSqlStatements = 100000;

StatusOr<std::vector<std::string>> SplitSqlStatements(
    std::string_view sql, size_t max_statements = kMaxSqlStatements);
StatusOr<std::vector<SqlStatement>> SplitSqlStatementsWithPositions(
    std::string_view sql, size_t max_statements = kMaxSqlStatements);

}  // namespace tinylamb::pgwire

#endif  // TINYLAMB_POSTGRES_PROTOCOL_HPP
