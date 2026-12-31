/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "server/postgres_protocol.hpp"

#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/value_type.hpp"
#include "expression/data_chunk.hpp"
#include "gtest/gtest.h"
#include "type/date.hpp"
#include "type/interval.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb::pgwire {
namespace {

// Test-side unwrap for the capped splitter (T1664): every existing case
// asserts on the vector and must stay far below kMaxSqlStatements.
std::vector<std::string> Split(std::string_view sql) {
  auto split = SplitSqlStatements(sql);
  EXPECT_TRUE(split.HasValue()) << ToString(split.GetStatus());
  return std::move(split).MoveValue();
}

TEST(PostgresProtocolTest, ParsesStartupPacket) {
  std::string packet;
  AppendUint32(&packet, 0);
  AppendUint32(&packet, kProtocolVersion30);
  packet += "user";
  packet.push_back('\0');
  packet += "alice";
  packet.push_back('\0');
  packet += "database";
  packet.push_back('\0');
  packet += "warehouse";
  packet.push_back('\0');
  packet.push_back('\0');
  const auto size = static_cast<uint32_t>(packet.size());
  packet[0] = static_cast<char>((size >> 24U) & 0xffU);
  packet[1] = static_cast<char>((size >> 16U) & 0xffU);
  packet[2] = static_cast<char>((size >> 8U) & 0xffU);
  packet[3] = static_cast<char>(size & 0xffU);

  std::string error;
  const std::optional<StartupPacket> parsed =
      ParseStartupPacket(packet, &error);
  ASSERT_TRUE(parsed) << error;
  if (!parsed.has_value()) {
    return;
  }
  EXPECT_EQ(parsed->protocol_version, kProtocolVersion30);
  EXPECT_EQ(parsed->parameters.at("user"), "alice");
  EXPECT_EQ(parsed->parameters.at("database"), "warehouse");
}

namespace {
// Builds a startup-packet shaped blob whose 4-byte length prefix equals the
// total payload size, so the caller only controls what follows the version.
std::string StartupWithPayload(const std::string& body) {
  std::string packet;
  AppendUint32(&packet, 0);
  AppendUint32(&packet, kProtocolVersion30);
  packet.append(body);
  const auto size = static_cast<uint32_t>(packet.size());
  packet[0] = static_cast<char>((size >> 24U) & 0xffU);
  packet[1] = static_cast<char>((size >> 16U) & 0xffU);
  packet[2] = static_cast<char>((size >> 8U) & 0xffU);
  packet[3] = static_cast<char>(size & 0xffU);
  return packet;
}
}  // namespace

TEST(PostgresProtocolTest, RejectsMalformedStartupPackets) {
  {
    std::string error;
    // Act -- a packet whose declared length does not match its real size
    // Assert -- the parser reports malformed rather than reading garbage
    // (explicit length: a plain literal would truncate at the first NUL)
    std::string packet = StartupWithPayload(std::string("user\0alice\0\0", 12));
    packet[3] = static_cast<char>(packet[3] + 1);
    EXPECT_FALSE(ParseStartupPacket(packet, &error));
    EXPECT_NE(error.find("malformed"), std::string::npos);
  }
  {
    std::string error;
    // Act -- an unterminated parameter name
    EXPECT_FALSE(ParseStartupPacket(StartupWithPayload("user"), &error));
    EXPECT_NE(error.find("unterminated startup parameter name"),
              std::string::npos);
  }
  {
    std::string error;
    // Act -- a value without its terminating NUL
    EXPECT_FALSE(ParseStartupPacket(
        StartupWithPayload(std::string("user\0alice", 10)), &error));
    EXPECT_NE(error.find("unterminated startup parameter value"),
              std::string::npos);
  }
  {
    std::string error;
    // Act -- trailing garbage after the double-NUL terminator
    EXPECT_FALSE(ParseStartupPacket(
        StartupWithPayload(std::string("user\0alice\0\0junk", 16)), &error));
    EXPECT_NE(error.find("data after startup packet terminator"),
              std::string::npos);
  }
  {
    std::string error;
    // Act -- all parameters present but no empty-string terminator
    EXPECT_FALSE(ParseStartupPacket(
        StartupWithPayload(std::string("user\0alice\0", 11)), &error));
    EXPECT_NE(error.find("no terminator"), std::string::npos);
  }
  {
    std::string error;
    // Act -- a packet too short to even carry the length + version fields
    EXPECT_FALSE(ParseStartupPacket("ABCDEF", &error));
    EXPECT_NE(error.find("malformed"), std::string::npos);
  }
}

TEST(PostgresProtocolTest, ReadUintEndiannessAndBounds) {
  // Act -- read a big-endian uint16/uint32 and parse them back
  std::string bytes(6, '\0');
  bytes[0] = static_cast<char>(0x12);
  bytes[1] = static_cast<char>(0x34);
  bytes[2] = static_cast<char>(0xAB);
  bytes[3] = static_cast<char>(0xCD);
  bytes[4] = static_cast<char>(0xEF);
  bytes[5] = static_cast<char>(0x01);
  EXPECT_EQ(ReadUint16(bytes, 0).Value(), 0x1234);
  EXPECT_EQ(ReadUint32(bytes, 2).Value(), 0xABCDEF01U);

  // Assert -- out-of-range reads return kCorrupt rather than garbage
  EXPECT_FALSE(ReadUint16(bytes, 5).HasValue());
  EXPECT_FALSE(ReadUint16(bytes, 6).HasValue());
  EXPECT_FALSE(ReadUint32(bytes, 3).HasValue());
  EXPECT_FALSE(ReadUint32(bytes, 6).HasValue());
}

TEST(PostgresProtocolTest, EncodesDoubleAndDateValues) {
  // Arrange -- a row mixing a double and a date with the existing int/text/null
  const Row row({Value(3.5), Value::DateFromDays(20000), Value(int64_t{7}),
                 Value(std::string("x")), Value()});
  // Act -- encode a data row and a matching row description
  const std::string message = DataRow(row);
  const std::string description =
      RowDescription({{"d", ValueType::kDouble}, {"dt", ValueType::kDate}});

  // Assert -- the double prints with full precision
  EXPECT_NE(message.find("3.5"), std::string::npos);

  // PRODUCTION FIX: the shortest round-tripping representation must be
  // emitted (PostgreSQL behavior); max_digits10 printed 17 digits and turned
  // 0.1 into "0.10000000000000001".
  const std::string short_row = DataRow(Row({Value(0.1), Value(1e20)}));
  EXPECT_NE(short_row.find(std::string("0.1\x00", 4), 0), std::string::npos)
      << short_row;
  EXPECT_EQ(short_row.find("0.10000000000000001"), std::string::npos);

  // float8 OID 701 then date OID 1082 in the row description
  EXPECT_NE(description.find(std::string("\x00\x00\x02\xbd", 4)),
            std::string::npos);
  EXPECT_NE(description.find(std::string("\x00\x00\x04\x3a", 4)),
            std::string::npos);
}

TEST(PostgresProtocolTest, EmptyQueryAndNegotiateProtocolVersion) {
  // Assert -- an empty query response is an 'I' message
  EXPECT_EQ(EmptyQueryResponse()[0], 'I');

  // Act -- negotiate protocol version with unsupported parameters
  const std::string negotiated =
      NegotiateProtocolVersion(3, {"_pq_.foo", "_pq_.bar"});
  // Assert -- 'v' type byte, minor version, count, then the names
  EXPECT_EQ(negotiated[0], 'v');
  EXPECT_EQ(ReadUint32(negotiated, 1).Value(), negotiated.size() - 1);
  EXPECT_EQ(ReadUint32(negotiated, 5).Value(), 3U);
  EXPECT_EQ(ReadUint32(negotiated, 9).Value(), 2U);
  EXPECT_NE(negotiated.find("_pq_.foo"), std::string::npos);
  EXPECT_NE(negotiated.find("_pq_.bar"), std::string::npos);
}

TEST(PostgresProtocolTest, ErrorResponseUsesPositionInOriginalQuery) {
  const auto statements =
      SplitSqlStatementsWithPositions("SELECT '雪';\r\n \tSELECT\n\t)");
  ASSERT_TRUE(statements.HasValue());
  ASSERT_EQ(statements.Value().size(), 2U);
  const SqlStatement& statement = statements.Value().back();
  constexpr std::string_view diagnostic = "ERROR: syntax error [at 2:9]";
  const auto position = SqlErrorPosition(diagnostic, statement, 0);
  EXPECT_EQ(position, 24U);
  const std::string response =
      ErrorResponse(diagnostic, "42601", "ERROR", position);
  EXPECT_NE(response.find(std::string("P24\0", 4)), std::string::npos);
  EXPECT_EQ(response.find(std::string("L2\0", 3)), std::string::npos);

  const auto no_position = ErrorResponse(diagnostic, "42601");
  const size_t message_start = no_position.find("syntax error [at 2:9]");
  ASSERT_NE(message_start, std::string::npos);
  const size_t message_end = no_position.find('\0', message_start);
  ASSERT_NE(message_end, std::string::npos);
  // The message field and the field list each have a NUL terminator.
  EXPECT_EQ(no_position.substr(message_end), std::string(2, '\0'));
  EXPECT_EQ(SqlErrorPosition("ERROR: syntax error [at x:y]", statement, 0),
            std::nullopt);
  EXPECT_EQ(SqlErrorPosition("ERROR: syntax error [at 2:7]", statement, 0),
            std::nullopt);
}

TEST(PostgresProtocolTest, ErrorResponseSanitizesFields) {
  // Act -- build an error response whose message and SQLSTATE carry NUL bytes
  const std::string message =
      ErrorResponse(std::string("bad\0query", 9), std::string("42\0P01", 6));
  // Assert -- the type byte and severity fields are present
  EXPECT_EQ(message[0], 'E');
  EXPECT_NE(message.find("ERROR"), std::string::npos);
  // Assert -- embedded NULs were replaced by spaces
  EXPECT_NE(message.find("bad query"), std::string::npos);
  EXPECT_NE(message.find("42 P01"), std::string::npos);
  // Assert -- no raw NUL remains inside the field bodies
  EXPECT_EQ(message.find(std::string("42\0P01", 6)), std::string::npos);
}

// T692: the severity is a parameter; connection-tearing sites send FATAL so
// clients classify the frame per the PG wire spec.
TEST(PostgresProtocolTest, ErrorResponseCarriesExplicitSeverity) {
  const std::string fatal =
      ErrorResponse("too many connections", "53300", "FATAL");
  EXPECT_EQ(fatal[0], 'E');
  EXPECT_NE(fatal.find(std::string("SFATAL\0", 7)), std::string::npos);
  EXPECT_NE(fatal.find(std::string("VFATAL\0", 7)), std::string::npos);
  EXPECT_NE(fatal.find("53300"), std::string::npos);
  EXPECT_EQ(fatal.find("ERROR"), std::string::npos);
  // The default keeps the historical wording byte-identical.
  EXPECT_NE(ErrorResponse("plain", "XX000").find(std::string("SERROR\0", 7)),
            std::string::npos);
}

// T1693: NoticeResponse ('N') mirrors the ErrorResponse field layout with
// severity NOTICE.
TEST(PostgresProtocolTest, NoticeResponseEncodesNoticeFrame) {
  const std::string notice =
      NoticeResponse("there is already a transaction in progress", "25001");
  EXPECT_EQ(notice[0], 'N');
  EXPECT_NE(notice.find(std::string("SNOTICE\0", 8)), std::string::npos);
  EXPECT_NE(notice.find("25001"), std::string::npos);
  EXPECT_NE(notice.find("there is already a transaction in progress"),
            std::string::npos);
  EXPECT_EQ(notice.back(), '\0');  // field-list terminator
}

TEST(PostgresProtocolTest, SplitSqlStatementsHandlesAllQuoting) {
  // Act -- split SQL mixing single, double, and backtick quotes, plus comments
  const std::vector<std::string> statements = Split(
      "SELECT 'it''s;ok'; /* block ; comment */ UPDATE t SET a = \"x;y\" "
      "WHERE b = `s;t`; -- trailing ; comment\nSELECT 2;");

  // Assert -- each statement is trimmed and split at real semicolons only.
  // Line/block comments stay inside their statement (SplitSqlStatements only
  // uses them to decide where semicolons may split), so the trailing comment
  // remains attached to the final statement.
  ASSERT_EQ(statements.size(), 3U);
  EXPECT_EQ(statements[0], "SELECT 'it''s;ok'");
  EXPECT_EQ(statements[1],
            "/* block ; comment */ UPDATE t SET a = \"x;y\" WHERE b = `s;t`");
  EXPECT_EQ(statements[2], "-- trailing ; comment\nSELECT 2");
}

// PostgreSQL nests block comments; a `;` inside an inner comment must not
// split statements.
TEST(PostgresProtocolTest, SplitSqlStatementsHandlesNestedBlockComments) {
  const std::vector<std::string> statements = Split(
      "SELECT 1; /* outer /* inner ; comment */ still ; outer */ SELECT 2;");
  ASSERT_EQ(statements.size(), 2U);
  EXPECT_EQ(statements[0], "SELECT 1");
  EXPECT_EQ(statements[1],
            "/* outer /* inner ; comment */ still ; outer */ SELECT 2");
}

TEST(PostgresProtocolTest, SplitSqlStatementsDropsEmptyStatements) {
  // Act -- split a string of bare semicolons and whitespace
  const std::vector<std::string> statements = Split(" ; ;  ; ");
  // Assert -- empty statements are omitted entirely
  EXPECT_TRUE(statements.empty());
}

TEST(PostgresProtocolTest, SplitSqlStatementsRespectsBackslashEscapes) {
  // PRODUCTION BUG (fixed): a backslash inside a single-quoted string was a
  // normal character to the splitter, so `\'` toggled the quote state early
  // and a semicolon inside the string split statements (classic
  // statement-split injection: `SELECT 'a\', 2; DROP TABLE t; --'`).
  const std::vector<std::string> one =
      Split("SELECT 'a\\', 2; DROP TABLE t; --'");
  ASSERT_EQ(one.size(), 1U);
  EXPECT_EQ(one[0], "SELECT 'a\\', 2; DROP TABLE t; --'");

  const std::vector<std::string> two = Split("SELECT 'It\\'s'; SELECT 2;");
  ASSERT_EQ(two.size(), 2U);
  EXPECT_EQ(two[0], "SELECT 'It\\'s'");
  EXPECT_EQ(two[1], "SELECT 2");
}

// A ';' inside a dollar-quoted string ($$...$$ / $tag$...$tag$) must not
// split statements; the rest of the stack parses dollar quotes, so the
// splitter ignoring them sent valid SQL as two parse errors.
TEST(PostgresProtocolTest, SplitSqlStatementsHandlesDollarQuotes) {
  const std::vector<std::string> plain = Split("SELECT $$a;b$$;");
  ASSERT_EQ(plain.size(), 1U);
  EXPECT_EQ(plain[0], "SELECT $$a;b$$");

  const std::vector<std::string> tagged =
      Split("SELECT $fn$ a;b $$;c$fn$; SELECT 2;");
  ASSERT_EQ(tagged.size(), 2U);
  EXPECT_EQ(tagged[0], "SELECT $fn$ a;b $$;c$fn$");
  EXPECT_EQ(tagged[1], "SELECT 2");

  // A bare $1 placeholder is not a dollar quote.
  const std::vector<std::string> placeholder = Split("SELECT $1; SELECT 2;");
  ASSERT_EQ(placeholder.size(), 2U);
  EXPECT_EQ(placeholder[0], "SELECT $1");
  EXPECT_EQ(placeholder[1], "SELECT 2");
}

TEST(PostgresProtocolTest, SplitSqlStatementsHandlesTripleQuotedStrings) {
  const std::vector<std::string> single_triple =
      Split("SELECT '''a';b'''; SELECT 2;");

  ASSERT_EQ(single_triple.size(), 2U);
  EXPECT_EQ(single_triple[0], "SELECT '''a';b'''");
  EXPECT_EQ(single_triple[1], "SELECT 2");

  const std::vector<std::string> double_triple =
      Split(R"(SELECT """a";b"""; SELECT 3;)");

  ASSERT_EQ(double_triple.size(), 2U);
  EXPECT_EQ(double_triple[0], "SELECT \"\"\"a\";b\"\"\"");
  EXPECT_EQ(double_triple[1], "SELECT 3");

  // GoogleSQL raw strings still backslash-escape the following quote (and \\).
  const std::vector<std::string> raw_single =
      Split(R"(SELECT r'a\';b'; SELECT 2;)");

  ASSERT_EQ(raw_single.size(), 2U);
  EXPECT_EQ(raw_single[0], R"(SELECT r'a\';b')");
  EXPECT_EQ(raw_single[1], "SELECT 2");

  const std::vector<std::string> raw_triple_escaped =
      Split(R"(SELECT r'''a\''' ; still raw'''; SELECT 2;)");

  ASSERT_EQ(raw_triple_escaped.size(), 2U);
  EXPECT_EQ(raw_triple_escaped[0], R"(SELECT r'''a\''' ; still raw''')");
  EXPECT_EQ(raw_triple_escaped[1], "SELECT 2");

  const std::vector<std::string> raw_triple_backslash =
      Split(R"(SELECT r'''a;\\'''; SELECT 4;)");

  ASSERT_EQ(raw_triple_backslash.size(), 2U);
  EXPECT_EQ(raw_triple_backslash[0], R"(SELECT r'''a;\\''')");
  EXPECT_EQ(raw_triple_backslash[1], "SELECT 4");
}

TEST(PostgresProtocolTest, RowDescriptionDefaultNameAndTypes) {
  // Act -- describe columns with empty names and every wire type
  const std::string description = RowDescription({{"", ValueType::kVarChar},
                                                  {"i", ValueType::kInt64},
                                                  {"d", ValueType::kDouble},
                                                  {"t", ValueType::kDate},
                                                  {"n", ValueType::kNull}});
  ASSERT_TRUE(ReadUint16(description, 5).HasValue());
  EXPECT_EQ(ReadUint16(description, 5).Value(), 5);
  // Assert -- anonymous columns are labeled ?column?
  EXPECT_NE(description.find("?column?"), std::string::npos);
  // int8 OID 20
  EXPECT_NE(description.find(std::string("\x00\x00\x00\x14", 4)),
            std::string::npos);
}

}  // namespace

TEST(PostgresProtocolTest, EncodesTextAndNullDataRows) {
  const std::string message =
      DataRow(Row({Value(int64_t{42}), Value(std::string("hello")), Value()}));
  ASSERT_GE(message.size(), 5U);
  EXPECT_EQ(message[0], 'D');
  EXPECT_EQ(ReadUint32(message, 1).Value(), message.size() - 1);
  EXPECT_EQ(ReadUint16(message, 5).Value(), 3);
  EXPECT_NE(message.find("hello"), std::string::npos);
  const std::string null_length(4, static_cast<char>(0xff));
  EXPECT_NE(message.find(null_length), std::string::npos);
}

TEST(PostgresProtocolTest, EncodesUnsignedIntegersAboveTheSignedRange) {
  const std::string message =
      DataRow(Row({Value(int64_t{-1}).WithUnsigned(), Value(int64_t{-1})}));
  ASSERT_EQ(ReadUint32(message, 7).Value(), 20);
  EXPECT_EQ(message.substr(11, 20), "18446744073709551615");
  ASSERT_EQ(ReadUint32(message, 31).Value(), 2);
  EXPECT_EQ(message.substr(35), "-1");
}

TEST(PostgresProtocolTest, DiscardingWithheldReplyPreservesEarlierWireBytes) {
  const std::string previous = DataRow(Row({Value("earlier query")}));
  const std::string withheld = CommandComplete("COMMIT");
  constexpr size_t sent_prefix = 8;  // The previous DataRow is partly sent.
  const std::string prefix = previous.substr(0, sent_prefix);
  const std::string expected_pending = previous.substr(sent_prefix);

  for (const bool compacted : {false, true}) {
    std::string queued = (compacted ? expected_pending : previous) + withheld;
    const size_t offset = compacted ? 0 : sent_prefix;
    DiscardQueuedReply(queued, offset, expected_pending.size());
    EXPECT_EQ(prefix + queued.substr(offset), previous);
  }
  // The durability wait can also fail before the new query queues anything.
  std::string queued = previous;
  DiscardQueuedReply(queued, sent_prefix, expected_pending.size());
  EXPECT_EQ(queued, previous);
}

TEST(PostgresProtocolTest, SplitsOnlyUnquotedSemicolons) {
  const std::vector<std::string> statements =
      Split("SELECT 'a;b'; -- ignored ;\n INSERT INTO t VALUES (1); ");
  ASSERT_EQ(statements.size(), 2U);
  EXPECT_EQ(statements[0], "SELECT 'a;b'");
  EXPECT_EQ(statements[1], "-- ignored ;\n INSERT INTO t VALUES (1)");
}

TEST(PostgresProtocolTest, EncodesExpectedBackendMessageTypes) {
  EXPECT_EQ(AuthenticationOk()[0], 'R');
  EXPECT_EQ(ParameterStatus("client_encoding", "UTF8")[0], 'S');
  EXPECT_EQ(ReadyForQuery('I')[0], 'Z');
  EXPECT_EQ(ErrorResponse("bad SQL", "42601")[0], 'E');
  EXPECT_EQ(RowDescription({{"answer", ValueType::kInt64}})[0], 'T');
  EXPECT_EQ(CommandComplete("SELECT 1")[0], 'C');
}

// The wire format stores the column count as uint16; a silent truncation
// would desynchronize RowDescription/DataRow from the actual payload.
TEST(PostgresProtocolTest, RejectsMoreThanUint16Columns) {
  std::vector<ColumnDescription> columns(
      static_cast<size_t>(std::numeric_limits<uint16_t>::max()) + 1);
  EXPECT_DEATH(RowDescription(columns), "too many columns");
}

TEST(PostgresProtocolTest, RejectsMoreThanUint16Values) {
  Row row(std::vector<Value>(
      static_cast<size_t>(std::numeric_limits<uint16_t>::max()) + 1));
  EXPECT_DEATH(DataRow(row), "too many values");
}

// Regression from postgres_protocol_fuzzer corpus: a trailing line comment
// must not be emitted as a second "statement" (the old bug made "select 1;
// -- note" produce a bogus parse-time failure).
TEST(PostgresProtocolTest, TrailingLineCommentIsNotAStatement) {
  // Expected behaviour: the trailing comment produces no statement.
  const auto statements = Split("select 1; -- hi");
  ASSERT_EQ(statements.size(), 1U);
  EXPECT_EQ(statements[0], "select 1");
}

TEST(PostgresProtocolTest, TrailingLineCommentWithNewlineIsNotAStatement) {
  const auto statements = Split("select 1; -- hi\n");
  ASSERT_EQ(statements.size(), 1U);
  EXPECT_EQ(statements[0], "select 1");
}

TEST(PostgresProtocolTest, CommentOnlyInputYieldsNoStatements) {
  const auto statements = Split("-- just a note");
  EXPECT_TRUE(statements.empty());
}

TEST(PostgresProtocolTest, UnterminatedQuotesAndCommentsDoNotHang) {
  // Unterminated block comment is rejected cleanly instead of silently
  // truncating the trailing comment; unterminated quote stays one statement
  // for the downstream SQL parser to reject.
  EXPECT_FALSE(SplitSqlStatements("select /* 1; 2").HasValue());
  EXPECT_EQ(Split("select 'a; b").size(), 1U);
}

TEST(PostgresProtocolTest, DuplicateStartupParametersKeepLastValue) {
  // Pin (passing): insert_or_assign semantics - the last occurrence of a
  // duplicated parameter name wins.  Derived from a fuzzer-oracle lesson:
  // map range-construction keeps the FIRST duplicate instead.
  std::string body;
  body.append("user\0first\0", 11);
  body.append("user\0second\0", 12);
  body.push_back('\0');
  const std::string packet = StartupWithPayload(body);

  std::string error;
  const std::optional<StartupPacket> parsed =
      ParseStartupPacket(packet, &error);
  ASSERT_TRUE(parsed) << error;
  if (!parsed.has_value()) {
    return;
  }
  ASSERT_EQ(parsed->parameters.size(), 1U);
  EXPECT_EQ(parsed->parameters.at("user"), "second");
}

TEST(PostgresProtocolTest, SplitHandlesBacktickQuotedSemicolons) {
  // Pin (passing) from the fuzzer corpus: backticks quote like double quotes,
  // so semicolons inside them do not split.
  const auto statements = Split("select `a;b` as c; select 2");
  ASSERT_EQ(statements.size(), 2U);
  EXPECT_EQ(statements[0], "select `a;b` as c");
  EXPECT_EQ(statements[1], "select 2");
}

// DiscardQueuedReply must not wrap `output.size() - sent_prefix` through
// size_t when a caller miscomputes the prefix: a clamped call keeps the
// queued bytes instead of requesting a ~2^64 resize (bad_alloc -> abort).
TEST(PostgresProtocolTest, DiscardQueuedReplyClampsOversizedSentPrefix) {
  std::string output = "0123456789";
  DiscardQueuedReply(output, /*sent_prefix=*/16, /*earlier_pending_bytes=*/3);
  EXPECT_EQ(output, "0123456789");

  // The normal roll-back contract is unchanged: keep the sent prefix plus
  // min(pending, earlier_pending) bytes.
  std::string queued = "keepdropdata";
  DiscardQueuedReply(queued, /*sent_prefix=*/4, /*earlier_pending_bytes=*/2);
  EXPECT_EQ(queued, "keepdr");
}

// The zero-copy batch builder must produce exactly the bytes of the
// per-message builder, frame for frame.
TEST(PostgresProtocolTest, AppendParameterStatusMatchesParameterStatus) {
  std::string batch;
  AppendParameterStatus(&batch, "server_version", "16.0-tinylamb");
  AppendParameterStatus(&batch, "TimeZone", "UTC");
  EXPECT_EQ(batch, ParameterStatus("server_version", "16.0-tinylamb") +
                       ParameterStatus("TimeZone", "UTC"));
}

// T1664: a message packed with separators must not make the splitter
// allocate millions of strings; it errors out at the cap instead, and the
// cap boundary itself still splits cleanly.
TEST(PostgresProtocolTest, SplitSqlStatementsCapsStatementCount) {
  std::string at_cap;
  at_cap.reserve(kMaxSqlStatements * 2);
  for (size_t i = 0; i < kMaxSqlStatements; ++i) {
    at_cap += "a;";
  }
  const auto ok = SplitSqlStatements(at_cap);
  ASSERT_TRUE(ok.HasValue());
  EXPECT_EQ(ok.Value().size(), kMaxSqlStatements);

  const auto overflow = SplitSqlStatements(at_cap + "b;");
  ASSERT_FALSE(overflow.HasValue());
  EXPECT_NE(overflow.GetStatus().GetMessage().find("too many SQL statements"),
            std::string::npos);
}

TEST(PostgresProtocolTest, AppendDataRowFromChunkMatchesDataRow) {
  DataChunk chunk;
  chunk.Append(
      Row({Value(int64_t{42}), Value(int64_t{-1}).WithUnsigned(), Value(3.125),
           Value::DateFromDays(20000), Value("ascii"), Value()}));
  chunk.Append(Row({Value(std::numeric_limits<int64_t>::min()),
                    Value(int64_t{0}).WithUnsigned(), Value(-0.0),
                    Value::DateFromDays(0), Value("utf8-\xC3\xA9"), Value()}));
  chunk.Append(Row({Value(std::numeric_limits<int64_t>::max()),
                    Value(int64_t{123}).WithUnsigned(),
                    Value(std::numeric_limits<double>::infinity()), Value(),
                    Value(""), Value()}));
  chunk.Append(
      Row({Value(), Value(), Value(std::numeric_limits<double>::quiet_NaN()),
           Value::DateFromDays(19000), Value(), Value()}));

  std::string batched;
  std::string expected_batched;
  for (size_t r = 0; r < chunk.Size(); ++r) {
    std::string single;
    ASSERT_EQ(AppendDataRowFromChunk(&single, chunk, r), Status::kSuccess);
    const std::string row_bytes = DataRow(chunk.RowAt(r));
    EXPECT_EQ(single, row_bytes) << "mismatch at row " << r;

    ASSERT_EQ(AppendDataRowFromChunk(&batched, chunk, r), Status::kSuccess);
    expected_batched += row_bytes;
  }
  EXPECT_EQ(batched, expected_batched);
}

TEST(PostgresProtocolTest, AppendDataRowFromChunkHotIntBoundaries) {
  DataChunk chunk;
  const std::vector<int64_t> signed_vals = {-1025, -1024, -1,    0,
                                            1,     42,    65535, 65536};
  const std::vector<uint64_t> unsigned_vals = {
      0, 1, 65535, 65536, std::numeric_limits<uint64_t>::max()};
  for (size_t i = 0; i < signed_vals.size(); ++i) {
    const uint64_t uv = unsigned_vals[i % unsigned_vals.size()];
    chunk.Append(Row({Value(signed_vals[i]),
                      Value(static_cast<int64_t>(uv)).WithUnsigned()}));
  }
  for (size_t r = 0; r < chunk.Size(); ++r) {
    std::string got;
    ASSERT_EQ(AppendDataRowFromChunk(&got, chunk, r), Status::kSuccess);
    EXPECT_EQ(got, DataRow(chunk.RowAt(r))) << "row " << r;
  }
}

TEST(PostgresProtocolTest, ExtendedQueryParsersAndBinaryDataRows) {
  // Parse message with 1 int8 parameter OID (20).
  std::string parse_payload;
  parse_payload.append("s1", 3);
  parse_payload.append("SELECT $1 + 1", 14);
  AppendUint16(&parse_payload, 1);
  AppendUint32(&parse_payload, 20);
  auto parsed = ParseParseMessage(parse_payload);
  ASSERT_TRUE(parsed.HasValue());
  EXPECT_EQ(parsed.Value().statement_name, "s1");
  EXPECT_EQ(parsed.Value().query, "SELECT $1 + 1");
  ASSERT_EQ(parsed.Value().param_types.size(), 1U);
  EXPECT_EQ(parsed.Value().param_types[0], 20U);

  // Bind message with 1 text param ("41") and broadcast binary result format.
  std::string bind_payload;
  bind_payload.append("p1", 3);
  bind_payload.append("s1", 3);
  AppendUint16(&bind_payload, 1);
  AppendUint16(&bind_payload, 0);  // param format = text
  AppendUint16(&bind_payload, 1);
  AppendUint32(&bind_payload, 2);
  bind_payload.append("41", 2);
  AppendUint16(&bind_payload, 1);
  AppendUint16(&bind_payload, 1);  // result format = binary
  auto bound = ParseBindMessage(bind_payload);
  ASSERT_TRUE(bound.HasValue());
  EXPECT_EQ(bound.Value().portal_name, "p1");
  EXPECT_EQ(bound.Value().statement_name, "s1");
  ASSERT_EQ(bound.Value().result_formats.size(), 1U);
  EXPECT_EQ(bound.Value().result_formats[0], 1U);

  auto dec1 = DecodeAndValidateBoundSqlParameters(
      parsed.Value().query, parsed.Value().param_types,
      bound.Value().param_formats, bound.Value().params);
  ASSERT_TRUE(dec1.HasValue());
  ASSERT_EQ(dec1.Value().size(), 1U);
  EXPECT_EQ(dec1.Value()[0].value.int_value, 41);

  // SQL-standard doubled quotes inside string literals must not close the
  // quote and cause $N inside the literal to be scanned as a bind parameter.
  {
    const std::vector<uint32_t> types = {20};
    const std::vector<uint16_t> fmts = {0};
    const std::vector<std::optional<std::string>> params = {std::string("99")};

    for (const std::string_view q : {
             std::string_view("SELECT 'it''s $2', $1"),
             std::string_view(R"(SELECT "a""b $2", $1)"),
             std::string_view(R"(SELECT "a\"b $2", $1)"),
             std::string_view("SELECT '', $1"),
             std::string_view("SELECT '''it's $2''', $1"),
             std::string_view(R"(SELECT """a"b $2""", $1)"),
             std::string_view(R"(SELECT r'''a\''' $2''', $1)"),
             std::string_view("SELECT $$ $2 $$, $1"),
             std::string_view("SELECT $tag$ $2 $tag$, $1"),
             std::string_view("SELECT 1 # $2\n+ $1"),
             std::string_view("SELECT 1 /* outer /* inner */ $2 */ + $1"),
         }) {
      auto res = DecodeAndValidateBoundSqlParameters(q, types, fmts, params);
      ASSERT_TRUE(res.HasValue()) << q << ": " << res.GetStatus();
      ASSERT_EQ(res.Value().size(), 1U);
      EXPECT_EQ(res.Value()[0].value.int_value, 99) << q;
    }

    auto overflow_idx = DecodeAndValidateBoundSqlParameters(
        "SELECT $18446744073709551617", types, fmts, params);
    EXPECT_FALSE(overflow_idx.HasValue());
  }

  // Fixed-width binary fast path: (INT64, FLOAT64, DATE) with no NULLs.
  DataChunk fixed_chunk;
  fixed_chunk.Initialize(
      {ValueType::kInt64, ValueType::kDouble, ValueType::kDate});
  fixed_chunk.Append(
      Row({Value(int64_t{42}), Value(3.25), Value::DateFromDays(10957 + 10)}));
  fixed_chunk.Append(
      Row({Value(int64_t{-7}), Value(-0.5), Value::DateFromDays(10957 - 5)}));
  const std::vector<uint16_t> all_bin = {1};
  std::string batch_wire;
  size_t written = 0;
  ASSERT_EQ(AppendDataRowsFromChunk(&batch_wire, fixed_chunk, 0,
                                    fixed_chunk.Size(), 0, all_bin, &written),
            Status::kSuccess);
  EXPECT_EQ(written, 2U);
  std::string expected_wire;
  for (size_t r = 0; r < fixed_chunk.Size(); ++r) {
    expected_wire += DataRow(fixed_chunk.RowAt(r), all_bin);
  }
  EXPECT_EQ(batch_wire, expected_wire);

  // Mixed binary + NULL + VARCHAR + text double fast path parity.
  DataChunk mixed_chunk;
  mixed_chunk.Initialize(
      {ValueType::kInt64, ValueType::kDouble, ValueType::kVarChar});
  mixed_chunk.Append(Row({Value(int64_t{100}), Value(12.5), Value("ok")}));
  mixed_chunk.Append(Row({Value(), Value(0.0), Value()}));
  for (const auto& fmts :
       std::vector<std::vector<uint16_t>>{{}, {1}, {1, 0, 1}}) {
    std::string got;
    size_t n = 0;
    ASSERT_EQ(AppendDataRowsFromChunk(&got, mixed_chunk, 0, mixed_chunk.Size(),
                                      0, fmts, &n),
              Status::kSuccess);
    EXPECT_EQ(n, mixed_chunk.Size());
    std::string ref;
    for (size_t r = 0; r < mixed_chunk.Size(); ++r) {
      ref += DataRow(mixed_chunk.RowAt(r), fmts);
    }
    EXPECT_EQ(got, ref);
  }
}

TEST(PostgresProtocolTest, BoundSqlParametersExitsLineCommentOnCarriageReturn) {
  const std::vector<uint32_t> types = {20};
  const std::vector<uint16_t> fmts = {0};
  const std::vector<std::optional<std::string>> params = {"42"};
  const auto bound = DecodeAndValidateBoundSqlParameters(
      "-- comment with $2\rSELECT $1", types, fmts, params);
  ASSERT_TRUE(bound.HasValue());
  ASSERT_EQ(bound.Value().size(), 1U);
  EXPECT_EQ(bound.Value()[0].value.int_value, 42);
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters(
                   "-- comment with $1\rSELECT $2", types, fmts, params)
                   .HasValue());
}

TEST(PostgresProtocolTest, BoundSqlParametersTextTypedLiteralsMatchBinary) {
  const std::vector<uint32_t> types = {20, 21, 23, 701, 701, 16, 16, 1082};
  const std::vector<uint16_t> fmts(types.size(), 0);
  const std::vector<std::optional<std::string>> params = {
      "+5", "+7", "+9", "+1.5", "NaN", "t", "false", "2024-01-01"};

  const auto bound = DecodeAndValidateBoundSqlParameters(
      "SELECT $1, $2, $3, $4, $5, $6, $7, $8", types, fmts, params);

  ASSERT_TRUE(bound.HasValue());
  ASSERT_EQ(bound.Value().size(), 8U);
  EXPECT_EQ(bound.Value()[0].value.int_value, 5);
  EXPECT_EQ(bound.Value()[1].value.int_value, 7);
  EXPECT_EQ(bound.Value()[2].value.int_value, 9);
  EXPECT_DOUBLE_EQ(bound.Value()[3].value.double_value, 1.5);
  EXPECT_TRUE(std::isnan(bound.Value()[4].value.double_value));
  EXPECT_EQ(bound.Value()[5].value.int_value, 1);
  EXPECT_EQ(bound.Value()[6].value.int_value, 0);
  EXPECT_EQ(bound.Value()[7].AsString(), "2024-01-01");
}

TEST(PostgresProtocolTest, BoundSqlParametersRejectsInvalidTextBoolDateFloat) {
  const auto bad_bool =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {16}, {0}, {"maybe"});
  const auto bad_date =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {1082}, {0}, {"nope"});
  const auto bad_float =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {701}, {0}, {"1e999"});

  EXPECT_FALSE(bad_bool.HasValue());
  EXPECT_FALSE(bad_date.HasValue());
  EXPECT_FALSE(bad_float.HasValue());
}

TEST(PostgresProtocolTest, BinaryDataRowRejectsUnsignedInt64Overflow) {
  const Row overflow_row({Value(int64_t{-1}).WithUnsigned()});
  const Row max_signed_unsigned_row(
      {Value(std::numeric_limits<int64_t>::max()).WithUnsigned()});
  DataChunk chunk;
  chunk.Append(overflow_row);
  const std::vector<uint16_t> binary_fmt = {1};
  std::string single_wire = "prefix";
  std::string batch_wire = "prefix";
  size_t rows_written = 0;

  const StatusOr<std::string> row_res = TryDataRow(overflow_row, binary_fmt);
  const StatusOr<std::string> ok_res =
      TryDataRow(max_signed_unsigned_row, binary_fmt);
  const Status single_st =
      AppendDataRowFromChunk(&single_wire, chunk, 0, binary_fmt);
  const Status batch_st = AppendDataRowsFromChunk(
      &batch_wire, chunk, 0, chunk.Size(), 0, binary_fmt, &rows_written);

  EXPECT_FALSE(row_res.HasValue());
  EXPECT_EQ(row_res.GetStatus().GetCode(), StatusCode::kIsInfinity);
  EXPECT_TRUE(ok_res.HasValue());
  EXPECT_EQ(single_st.GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(single_wire, "prefix");
  EXPECT_EQ(batch_st.GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(batch_wire, "prefix");
  EXPECT_EQ(rows_written, 0U);
}

TEST(PostgresProtocolTest,
     BoundSqlParametersIntegralFloatPreservesFloat64Type) {
  const auto one_bits = std::bit_cast<uint64_t>(1.0);
  std::string bin_one(8, '\0');
  for (size_t i = 0; i < 8; ++i) {
    bin_one[i] =
        static_cast<char>((one_bits >> (56U - i * 8U)) & uint64_t{0xffU});
  }
  const std::vector<uint32_t> types = {701, 701, 700, 701, 701};
  const std::vector<uint16_t> fmts = {1, 0, 0, 0, 0};
  const std::vector<std::optional<std::string>> params = {bin_one, "0", "-5",
                                                          "3.25", "1e2"};

  const auto bound = DecodeAndValidateBoundSqlParameters(
      "SELECT $1, $2, $3, $4, $5", types, fmts, params);

  ASSERT_TRUE(bound.HasValue());
  ASSERT_EQ(bound.Value().size(), 5U);
  for (size_t i = 0; i < 5; ++i) {
    EXPECT_EQ(bound.Value()[i].type, ValueType::kDouble);
  }
  EXPECT_DOUBLE_EQ(bound.Value()[0].value.double_value, 1.0);
  EXPECT_DOUBLE_EQ(bound.Value()[1].value.double_value, 0.0);
  EXPECT_DOUBLE_EQ(bound.Value()[2].value.double_value, -5.0);
  EXPECT_DOUBLE_EQ(bound.Value()[3].value.double_value, 3.25);
  EXPECT_DOUBLE_EQ(bound.Value()[4].value.double_value, 100.0);
}

TEST(PostgresProtocolTest, ParseExecuteMessageRejectsNegativeMaxRows) {
  std::string neg_one;
  neg_one.push_back('\0');
  AppendUint32(&neg_one, 0xFFFFFFFFU);
  std::string neg_min;
  neg_min.push_back('\0');
  AppendUint32(&neg_min, 0x80000000U);
  std::string valid;
  valid.push_back('\0');
  AppendUint32(&valid, 42U);

  const auto res_neg_one = ParseExecuteMessage(neg_one);
  const auto res_neg_min = ParseExecuteMessage(neg_min);
  const auto res_valid = ParseExecuteMessage(valid);

  EXPECT_FALSE(res_neg_one.HasValue());
  EXPECT_FALSE(res_neg_min.HasValue());
  ASSERT_TRUE(res_valid.HasValue());
  EXPECT_EQ(res_valid.Value().max_rows, 42U);
}

TEST(PostgresProtocolTest, BoundSqlParametersRejectsOutOfRangeTextIntegers) {
  const auto big_pos = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {20}, {0}, {"9223372036854775808"});
  const auto big_neg = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {20}, {0}, {"-9223372036854775809"});
  const auto int4_huge = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {23}, {0}, {"99999999999999999999"});
  const auto int2_huge = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {21}, {0}, {"99999999999999999999"});
  const auto valid_max = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {20}, {0}, {"9223372036854775807"});

  EXPECT_FALSE(big_pos.HasValue());
  EXPECT_FALSE(big_neg.HasValue());
  EXPECT_FALSE(int4_huge.HasValue());
  EXPECT_FALSE(int2_huge.HasValue());
  ASSERT_TRUE(valid_max.HasValue());
  EXPECT_EQ(valid_max.Value()[0].value.int_value,
            std::numeric_limits<int64_t>::max());
}

TEST(PostgresProtocolTest, TryRowDescriptionRejectsColumnCountAboveUint16Max) {
  std::vector<ColumnDescription> too_many(
      static_cast<size_t>(std::numeric_limits<uint16_t>::max()) + 1);

  const StatusOr<std::string> res = TryRowDescription(too_many);

  EXPECT_FALSE(res.HasValue());
  EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(PostgresProtocolTest,
     TryParameterDescriptionAndAppendParameterStatusValidateBounds) {
  const std::vector<uint32_t> ok_oids{20U, 25U};
  std::vector<uint32_t> too_many(
      static_cast<size_t>(std::numeric_limits<uint16_t>::max()) + 1, 20U);
  std::string batch;

  const StatusOr<std::string> ok = TryParameterDescription(ok_oids);
  const StatusOr<std::string> bad = TryParameterDescription(too_many);
  const Status ps = TryAppendParameterStatus(&batch, "TimeZone", "UTC");

  ASSERT_TRUE(ok.HasValue());
  EXPECT_EQ(ok.Value(), ParameterDescription(ok_oids));
  EXPECT_FALSE(bad.HasValue());
  EXPECT_EQ(bad.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_EQ(ps, Status::kSuccess);
  EXPECT_EQ(batch, ParameterStatus("TimeZone", "UTC"));
}

TEST(
    PostgresProtocolTest,
    BoundSqlParametersAvoidsCommentPasteSupportsBinaryFloat4AndRejectsGarbage) {
  const auto neg_sub = DecodeAndValidateBoundSqlParameters(
      "SELECT 10-$1, -$1", {20}, {0}, {"-5"}, /*max_output_bytes=*/21);
  ASSERT_TRUE(neg_sub.HasValue()) << neg_sub.GetStatus();
  EXPECT_EQ(neg_sub.Value()[0].value.int_value, -5);
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("SELECT 10-$1, -$1", {20},
                                                   {0}, {"-5"},
                                                   /*max_output_bytes=*/20)
                   .HasValue());

  const auto trimmed = DecodeAndValidateBoundSqlParameters(
      "SELECT $1, $2", {23, 701}, {0, 0}, {" 42 ", "\t1.5\n"});
  ASSERT_TRUE(trimmed.HasValue()) << trimmed.GetStatus();
  EXPECT_EQ(trimmed.Value()[0].value.int_value, 42);
  EXPECT_DOUBLE_EQ(trimmed.Value()[1].value.double_value, 1.5);

  const auto f32_bits = std::bit_cast<uint32_t>(2.5F);
  std::string bin_f4(4, '\0');
  bin_f4[0] = static_cast<char>((f32_bits >> 24U) & 0xFFU);
  bin_f4[1] = static_cast<char>((f32_bits >> 16U) & 0xFFU);
  bin_f4[2] = static_cast<char>((f32_bits >> 8U) & 0xFFU);
  bin_f4[3] = static_cast<char>(f32_bits & 0xFFU);
  const auto f4_res =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {700}, {1}, {bin_f4});
  ASSERT_TRUE(f4_res.HasValue()) << f4_res.GetStatus();
  EXPECT_DOUBLE_EQ(f4_res.Value()[0].value.double_value, 2.5);

  const auto bad_int =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {23}, {0}, {"abc"});
  const auto bad_flt =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {701}, {0}, {"xyz"});
  EXPECT_FALSE(bad_int.HasValue());
  EXPECT_EQ(bad_int.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_FALSE(bad_flt.HasValue());
  EXPECT_EQ(bad_flt.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(PostgresProtocolTest, BinaryParamsExtendedParsersAndChunkRowErrors) {
  auto be16 = [](int16_t v) {
    const auto u = std::bit_cast<uint16_t>(v);
    std::string s(2, '\0');
    s[0] = static_cast<char>((u >> 8U) & 0xFFU);
    s[1] = static_cast<char>(u & 0xFFU);
    return s;
  };
  auto be32 = [](int32_t v) {
    const auto u = std::bit_cast<uint32_t>(v);
    std::string s(4, '\0');
    s[0] = static_cast<char>((u >> 24U) & 0xFFU);
    s[1] = static_cast<char>((u >> 16U) & 0xFFU);
    s[2] = static_cast<char>((u >> 8U) & 0xFFU);
    s[3] = static_cast<char>(u & 0xFFU);
    return s;
  };
  auto be64 = [](uint64_t u) {
    std::string s(8, '\0');
    for (int i = 0; i < 8; ++i) {
      s[static_cast<size_t>(i)] =
          static_cast<char>((u >> (56 - 8 * i)) & 0xFFU);
    }
    return s;
  };

  const auto bin_ok = DecodeAndValidateBoundSqlParameters(
      "SELECT `a\\`b`, $1, $2, $3, $4, $5, $6, $7",
      {20, 23, 21, 701, 1082, 16, 16}, {1, 1, 1, 1, 1, 1, 1},
      {be64(std::bit_cast<uint64_t>(int64_t{-42})), be32(123), be16(-7),
       be64(std::bit_cast<uint64_t>(3.5)), be32(0), std::string(1, '\x00'),
       std::string(1, '\x01')});
  ASSERT_TRUE(bin_ok.HasValue()) << bin_ok.GetStatus();
  ASSERT_EQ(bin_ok.Value().size(), 7U);
  EXPECT_EQ(bin_ok.Value()[0].value.int_value, -42);
  EXPECT_EQ(bin_ok.Value()[1].value.int_value, 123);
  EXPECT_EQ(bin_ok.Value()[2].value.int_value, -7);
  EXPECT_DOUBLE_EQ(bin_ok.Value()[3].value.double_value, 3.5);
  EXPECT_EQ(bin_ok.Value()[4].AsString(), "2000-01-01");
  EXPECT_EQ(bin_ok.Value()[5].value.int_value, 0);
  EXPECT_EQ(bin_ok.Value()[6].value.int_value, 1);

  EXPECT_FALSE(
      DecodeAndValidateBoundSqlParameters(
          "SELECT $1", {1082}, {1}, {be32(std::numeric_limits<int32_t>::max())})
          .HasValue());
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("SELECT $1", {1082}, {1},
                                                   {be32(100000000)})
                   .HasValue());
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("SELECT $1", {16}, {1},
                                                   {std::string(1, '\x02')})
                   .HasValue());
  EXPECT_FALSE(
      DecodeAndValidateBoundSqlParameters("SELECT $1", {9999}, {1}, {"x"})
          .HasValue());
  EXPECT_FALSE(
      DecodeAndValidateBoundSqlParameters("SELECT $1", {20}, {1}, {"short"})
          .HasValue());

  std::string bad_parse = std::string("s\0SELECT 1\0", 11);
  AppendUint16(&bad_parse, 2);  // Missing 8 bytes of param OIDs.
  EXPECT_FALSE(ParseParseMessage(bad_parse).HasValue());

  std::string trunc_fmt = std::string("p\0s\0", 4);
  AppendUint16(&trunc_fmt, 3);  // Missing format codes.
  EXPECT_FALSE(ParseBindMessage(trunc_fmt).HasValue());

  std::string bad_fmt = std::string("p\0s\0", 4);
  AppendUint16(&bad_fmt, 1);
  AppendUint16(&bad_fmt, 2);  // Unsupported format code 2.
  EXPECT_FALSE(ParseBindMessage(bad_fmt).HasValue());

  std::string mismatch_fmt = std::string("p\0s\0", 4);
  AppendUint16(&mismatch_fmt, 2);
  AppendUint16(&mismatch_fmt, 0);
  AppendUint16(&mismatch_fmt, 0);
  AppendUint16(&mismatch_fmt, 1);  // param_count != 2.
  EXPECT_FALSE(ParseBindMessage(mismatch_fmt).HasValue());

  std::string trunc_param = std::string("p\0s\0", 4);
  AppendUint16(&trunc_param, 0);
  AppendUint16(&trunc_param, 1);
  AppendUint32(&trunc_param, 100);
  trunc_param += "ab";
  EXPECT_FALSE(ParseBindMessage(trunc_param).HasValue());

  std::string bad_res_fmt = std::string("p\0s\0", 4);
  AppendUint16(&bad_res_fmt, 0);
  AppendUint16(&bad_res_fmt, 1);
  AppendUint32(&bad_res_fmt, std::numeric_limits<uint32_t>::max());  // NULL
  AppendUint16(&bad_res_fmt, 2);
  AppendUint16(&bad_res_fmt, 0);  // Missing second result format code.
  EXPECT_FALSE(ParseBindMessage(bad_res_fmt).HasValue());

  std::string valid_null_bind = std::string("p\0s\0", 4);
  AppendUint16(&valid_null_bind, 0);
  AppendUint16(&valid_null_bind, 1);
  AppendUint32(&valid_null_bind, std::numeric_limits<uint32_t>::max());
  AppendUint16(&valid_null_bind, 0);
  ASSERT_TRUE(ParseBindMessage(valid_null_bind).HasValue());

  DataChunk empty_chunk;
  std::string wire;
  EXPECT_EQ(AppendDataRowFromChunk(&wire, empty_chunk, 0, {}).GetCode(),
            StatusCode::kInvalidArgument);

  DataChunk chunk;
  chunk.Append(Row({Value("str")}));
  chunk.Append(Row({Value(2.5)}));
  chunk.Append(Row({Value::DateFromDays(1)}));
  chunk.Append(Row({Value(int64_t{-1}).WithUnsigned()}));
  EXPECT_EQ(AppendDataRowFromChunk(&wire, chunk, 3, {1}).GetCode(),
            StatusCode::kIsInfinity);
  EXPECT_EQ(AppendDataRowFromChunk(&wire, chunk, 0, {0, 0}).GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(AppendDataRowFromChunk(&wire, chunk, 0, {1}), Status::kSuccess);
  EXPECT_EQ(AppendDataRowFromChunk(&wire, chunk, 1, {1}), Status::kSuccess);
  EXPECT_EQ(AppendDataRowFromChunk(&wire, chunk, 2, {1}), Status::kSuccess);

  const Row arr_row({Value::Array({Value(int64_t{1})}, "INT64")});
  EXPECT_TRUE(TryDataRow(arr_row, {1}).HasValue());

  DataChunk special_chunk;
  special_chunk.Append(Row({Value(std::numeric_limits<double>::infinity()),
                            Value(std::string("a\0b", 3))}));
  special_chunk.Append(
      Row({Value(-std::numeric_limits<double>::infinity()), Value("ok")}));
  std::string special_wire;
  EXPECT_EQ(AppendDataRowFromChunk(&special_wire, special_chunk, 0, {0, 0}),
            Status::kSuccess);
  EXPECT_EQ(AppendDataRowFromChunk(&special_wire, special_chunk, 1, {0, 0}),
            Status::kSuccess);
  EXPECT_NE(special_wire.find("Infinity"), std::string::npos);
  EXPECT_NE(special_wire.find("-Infinity"), std::string::npos);
  EXPECT_NE(special_wire.find("a b"), std::string::npos);

  size_t written = 0;
  EXPECT_EQ(
      AppendDataRowsFromChunk(nullptr, special_chunk, 0, 1, 0, {}, &written)
          .GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_EQ(AppendDataRowsFromChunk(&special_wire, special_chunk, 0, 0, 0, {},
                                    &written),
            Status::kSuccess);
  EXPECT_EQ(AppendDataRowsFromChunk(&special_wire, special_chunk, 0, 1, 0,
                                    {0, 0, 0}, &written)
                .GetCode(),
            StatusCode::kInvalidArgument);

  std::string bad_res_code = std::string("p\0s\0", 4);
  AppendUint16(&bad_res_code, 0);
  AppendUint16(&bad_res_code, 0);
  AppendUint16(&bad_res_code, 1);
  AppendUint16(&bad_res_code, 2);
  EXPECT_FALSE(ParseBindMessage(bad_res_code).HasValue());

  EXPECT_FALSE(ParseDescribeMessage("S").HasValue());
  EXPECT_FALSE(ParseDescribeMessage("Xname\0").HasValue());
  EXPECT_FALSE(
      ParseDescribeMessage(std::string("Sname\0extra", 11)).HasValue());

  EXPECT_FALSE(ParseExecuteMessage(std::string("p\0ab", 4)).HasValue());

  EXPECT_FALSE(ParseCloseMessage("P").HasValue());
  EXPECT_FALSE(ParseCloseMessage("Xname\0").HasValue());
  EXPECT_FALSE(ParseCloseMessage(std::string("Pname\0extra", 11)).HasValue());

  EXPECT_EQ(
      DecodeAndValidateBoundSqlParameters("SELECT $1", {21}, {0}, {"40000"})
          .GetStatus()
          .GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_EQ(DecodeAndValidateBoundSqlParameters("SELECT $1", {23}, {0},
                                                {"3000000000"})
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(DecodeAndValidateBoundSqlParameters("SELECT $1", {20}, {0},
                                                {"999999999999999999999999"})
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(
      DecodeAndValidateBoundSqlParameters("SELECT $1", {20}, {0}, {"notnum"})
          .GetStatus()
          .GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_DOUBLE_EQ(
      DecodeAndValidateBoundSqlParameters("SELECT $1", {701}, {0}, {"+1.5"})
          .Value()[0]
          .value.double_value,
      1.5);
  EXPECT_DOUBLE_EQ(
      DecodeAndValidateBoundSqlParameters("SELECT $1", {701}, {0}, {"+.5"})
          .Value()[0]
          .value.double_value,
      0.5);
  EXPECT_EQ(DecodeAndValidateBoundSqlParameters("SELECT $1", {25}, {0},
                                                {std::string("a\0b", 3)})
                .GetStatus()
                .GetCode(),
            StatusCode::kInvalidArgument);

  EXPECT_TRUE(
      TryDataRow(Row({Value(), Value::Array({Value(1), Value(2)}, "INT64")}),
                 {1, 1})
          .HasValue());
  EXPECT_TRUE(
      TryDataRow(Row({Value::Array({Value(1)}, "INT64")}), {0}).HasValue());
  EXPECT_FALSE(
      RowDescription({{"arr", ValueType::kArray}, {"nul", ValueType::kNull}})
          .empty());
  EXPECT_EQ(AppendDataRowFromChunk(&special_wire, special_chunk, 0, {1, 1}),
            Status::kSuccess);
  std::string startup_err;
  EXPECT_FALSE(
      ParseStartupPacket(std::string("abc", 3), &startup_err).has_value());
  EXPECT_FALSE(
      ParseStartupPacket(std::string("ab", 2), &startup_err).has_value());

  const auto append_u64 = [](std::string* out, uint64_t v) {
    AppendUint32(out, static_cast<uint32_t>(v >> 32U));
    AppendUint32(out, static_cast<uint32_t>(v & 0xffffffffULL));
  };
  std::string bin_nan;
  std::string bin_inf;
  std::string bin_ninf;
  append_u64(&bin_nan,
             std::bit_cast<uint64_t>(std::numeric_limits<double>::quiet_NaN()));
  append_u64(&bin_inf,
             std::bit_cast<uint64_t>(std::numeric_limits<double>::infinity()));
  append_u64(&bin_ninf,
             std::bit_cast<uint64_t>(-std::numeric_limits<double>::infinity()));
  const auto bin_specials = DecodeAndValidateBoundSqlParameters(
      "$1,$2,$3", {701, 701, 701}, {1, 1, 1}, {bin_nan, bin_inf, bin_ninf});
  ASSERT_TRUE(bin_specials.HasValue());
  EXPECT_TRUE(std::isnan(bin_specials.Value()[0].value.double_value));
  EXPECT_TRUE(std::isinf(bin_specials.Value()[1].value.double_value) &&
              bin_specials.Value()[1].value.double_value > 0);
  EXPECT_TRUE(std::isinf(bin_specials.Value()[2].value.double_value) &&
              bin_specials.Value()[2].value.double_value < 0);
  const auto text_specials = DecodeAndValidateBoundSqlParameters(
      "$1,$2,$3", {701, 701, 25}, {0, 0, 0}, {"infinity", "-infinity", "a\\b"});
  ASSERT_TRUE(text_specials.HasValue());
  EXPECT_TRUE(std::isinf(text_specials.Value()[0].value.double_value) &&
              text_specials.Value()[0].value.double_value > 0);
  EXPECT_TRUE(std::isinf(text_specials.Value()[1].value.double_value) &&
              text_specials.Value()[1].value.double_value < 0);
  EXPECT_EQ(text_specials.Value()[2].AsStringView(), "a\\b");

  EXPECT_FALSE(ParseParseMessage("no_nul").HasValue());
  EXPECT_FALSE(ParseParseMessage(std::string("s\0no_nul", 8)).HasValue());
  EXPECT_FALSE(ParseBindMessage("no_nul").HasValue());
  EXPECT_FALSE(ParseDescribeMessage("Sno_nul").HasValue());
  EXPECT_FALSE(ParseExecuteMessage("no_nul").HasValue());
  EXPECT_FALSE(ParseCloseMessage("Sno_nul").HasValue());
  EXPECT_TRUE(SplitSqlStatements("SELECT 'a\\\\b';").HasValue());

  SqlStatement stmt{.text = "SELECT 1", .position = 1};
  EXPECT_FALSE(SqlErrorPosition("err [at 1:1", stmt, 0).has_value());
  EXPECT_FALSE(SqlErrorPosition("err [at 123]", stmt, 0).has_value());
  EXPECT_FALSE(
      SqlErrorPosition("err [at 1:1]", {.text = "\xff", .position = 1}, 0)
          .has_value());
  EXPECT_FALSE(SqlErrorPosition("err [at 5:1]", stmt, 0).has_value());

  DataChunk null_bin_chunk;
  null_bin_chunk.Append(Row({Value()}));
  EXPECT_EQ(AppendDataRowFromChunk(&special_wire, null_bin_chunk, 0, {1}),
            Status::kSuccess);
  EXPECT_EQ(
      AppendDataRowsFromChunk(&special_wire, chunk, 3, 4, 1024, {1}, &written)
          .GetCode(),
      StatusCode::kIsInfinity);
  DataChunk ninf_chunk;
  ninf_chunk.Append(Row({Value(-std::numeric_limits<double>::infinity())}));
  EXPECT_EQ(AppendDataRowFromChunk(&special_wire, ninf_chunk, 0, {0}),
            Status::kSuccess);

  EXPECT_FALSE(
      DecodeAndValidateBoundSqlParameters("$1", {700}, {1}, {"12"}).HasValue());
  EXPECT_FALSE(
      DecodeAndValidateBoundSqlParameters("$1", {21}, {1}, {"1"}).HasValue());
  EXPECT_FALSE(
      DecodeAndValidateBoundSqlParameters("$1", {23}, {1}, {"12"}).HasValue());
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("$1", {1082}, {1}, {"12"})
                   .HasValue());
  EXPECT_FALSE(ParseParseMessage(std::string("s\0q\0", 4)).HasValue());
  EXPECT_FALSE(ParseParseMessage(std::string("s\0q\0\x00\x01", 6)).HasValue());
  EXPECT_FALSE(ParseBindMessage(std::string("p\0no_nul", 8)).HasValue());
  EXPECT_FALSE(ParseBindMessage(std::string("p\0s\0", 4)).HasValue());
  EXPECT_FALSE(ParseBindMessage(std::string("p\0s\0\x00\x01", 6)).HasValue());
  EXPECT_FALSE(ParseBindMessage(std::string("p\0s\0\x00\x00", 6)).HasValue());
  EXPECT_FALSE(
      ParseBindMessage(std::string("p\0s\0\x00\x00\x00\x01", 8)).HasValue());
  EXPECT_FALSE(
      ParseBindMessage(std::string("p\0s\0\x00\x00\x00\x00", 8)).HasValue());
  EXPECT_FALSE(
      ParseBindMessage(std::string("p\0s\0\x00\x00\x00\x00\x00\x01", 10))
          .HasValue());
}

TEST(PostgresProtocolTest, BooleanBindAcceptsTrimmedUniquePrefixes) {
  const auto ok_true =
      DecodeAndValidateBoundSqlParameters("$1", {16}, {0}, {"  tru  "});
  const auto ok_yes =
      DecodeAndValidateBoundSqlParameters("$1", {16}, {0}, {"YE"});
  const auto ok_false =
      DecodeAndValidateBoundSqlParameters("$1", {16}, {0}, {" fa "});
  const auto ok_of =
      DecodeAndValidateBoundSqlParameters("$1", {16}, {0}, {"of"});
  const auto bad_o =
      DecodeAndValidateBoundSqlParameters("$1", {16}, {0}, {"o"});

  ASSERT_TRUE(ok_true.HasValue());
  EXPECT_EQ(ok_true.Value()[0].value.int_value, 1);
  ASSERT_TRUE(ok_yes.HasValue());
  EXPECT_EQ(ok_yes.Value()[0].value.int_value, 1);
  ASSERT_TRUE(ok_false.HasValue());
  EXPECT_EQ(ok_false.Value()[0].value.int_value, 0);
  ASSERT_TRUE(ok_of.HasValue());
  EXPECT_EQ(ok_of.Value()[0].value.int_value, 0);
  EXPECT_FALSE(bad_o.HasValue());
}

TEST(PostgresProtocolTest, BinaryDateBindRejectsYearZeroAndBelow) {
  std::string year_zero_bytes;
  AppendUint32(&year_zero_bytes, static_cast<uint32_t>(-730485));

  const auto res =
      DecodeAndValidateBoundSqlParameters("$1", {1082}, {1}, {year_zero_bytes});

  EXPECT_FALSE(res.HasValue());
}

TEST(PostgresProtocolTest, SplitRejectsUnterminatedBlockCommentAndRespectsCap) {
  EXPECT_FALSE(SplitSqlStatements("SELECT 1 /* unterminated").HasValue());
  EXPECT_FALSE(
      SplitSqlStatements("SELECT 1; /* unterminated ; SELECT 2;").HasValue());

  const auto limited = SplitSqlStatements("SELECT 1; SELECT 2; SELECT 3;", 2);
  const auto unlimited = SplitSqlStatements("SELECT 1; SELECT 2; SELECT 3;", 0);

  EXPECT_FALSE(limited.HasValue());
  ASSERT_TRUE(unlimited.HasValue());
  EXPECT_EQ(unlimited.Value().size(), 3U);
}

TEST(PostgresProtocolTest, BytesUsesByteaOidAndStandardHexOrBinaryEncoding) {
  const std::string desc = RowDescription({{"b", ValueType::kBytes}});
  // bytea OID is 17 (0x00000011).
  EXPECT_NE(desc.find(std::string("\x00\x00\x00\x11", 4)), std::string::npos);

  const std::string raw("\x00\x0f\xab\xff", 4);
  const std::string text_row =
      DataRow(Row({Value::Bytes(raw), Value::Bytes("")}));
  ASSERT_EQ(ReadUint16(text_row, 5).Value(), 2);
  // First column: "\\x000fabff" (10 bytes).
  ASSERT_EQ(ReadUint32(text_row, 7).Value(), 10U);
  EXPECT_EQ(text_row.substr(11, 10), "\\x000fabff");
  // Second column: empty bytea is "\\x" (2 bytes).
  ASSERT_EQ(ReadUint32(text_row, 21).Value(), 2U);
  EXPECT_EQ(text_row.substr(25, 2), "\\x");

  // Binary format (format code 1): raw bytes with 4-byte length prefix.
  const std::string bin_row = DataRow(Row({Value::Bytes(raw)}), {1});
  ASSERT_EQ(ReadUint16(bin_row, 5).Value(), 1);
  ASSERT_EQ(ReadUint32(bin_row, 7).Value(), 4U);
  EXPECT_EQ(bin_row.substr(11, 4), raw);
}

TEST(PostgresProtocolTest,
     RowDescriptionTypeParametersAndFloat4BinaryEncoding) {
  const int32_t numeric_10_2_typmod = ((10 << 16) | 2) + 4;
  const std::vector<ColumnDescription> cols = {
      {.name = "f",
       .type = ValueType::kDouble,
       .pg_type_oid = 700,
       .pg_type_length = 4,
       .pg_type_modifier = -1},
      {.name = "n",
       .type = ValueType::kDouble,
       .pg_type_oid = 1700,
       .pg_type_length = -1,
       .pg_type_modifier = numeric_10_2_typmod},
      {.name = "s",
       .type = ValueType::kVarChar,
       .pg_type_oid = 1043,
       .pg_type_length = -1,
       .pg_type_modifier = 5 + 4},
  };
  const std::string desc = RowDescription(cols, {1, 0, 0});
  ASSERT_EQ(desc[0], 'T');
  ASSERT_EQ(ReadUint16(desc, 5).Value(), 3U);

  size_t off = 7;
  auto skip_cstr = [&](std::string_view buf) {
    const size_t nul = buf.find('\0', off);
    off = nul + 1;
  };
  // Column 0: float4 (OID 700, len 4, typmod -1, format 1)
  skip_cstr(desc);
  off += 6;  // table_oid(4) + attr_num(2)
  EXPECT_EQ(ReadUint32(desc, off).Value(), 700U);
  EXPECT_EQ(std::bit_cast<int16_t>(ReadUint16(desc, off + 4).Value()), 4);
  EXPECT_EQ(std::bit_cast<int32_t>(ReadUint32(desc, off + 6).Value()), -1);
  EXPECT_EQ(ReadUint16(desc, off + 10).Value(), 1U);
  off += 12;

  // Column 1: numeric(10, 2) (OID 1700, len -1, typmod ((10<<16)|2)+4)
  skip_cstr(desc);
  off += 6;
  EXPECT_EQ(ReadUint32(desc, off).Value(), 1700U);
  EXPECT_EQ(std::bit_cast<int16_t>(ReadUint16(desc, off + 4).Value()), -1);
  EXPECT_EQ(std::bit_cast<int32_t>(ReadUint32(desc, off + 6).Value()),
            numeric_10_2_typmod);
  off += 12;

  // Column 2: varchar(5) (OID 1043, len -1, typmod 9)
  skip_cstr(desc);
  off += 6;
  EXPECT_EQ(ReadUint32(desc, off).Value(), 1043U);
  EXPECT_EQ(std::bit_cast<int16_t>(ReadUint16(desc, off + 4).Value()), -1);
  EXPECT_EQ(std::bit_cast<int32_t>(ReadUint32(desc, off + 6).Value()), 9);

  // Binary DataRow for float4 emits 4-byte IEEE-754 big-endian float.
  const float expected_f = 1.5F;
  const std::string bin_row =
      DataRow(Row({Value(static_cast<double>(expected_f))}), {1}, {cols[0]});
  ASSERT_EQ(ReadUint16(bin_row, 5).Value(), 1U);
  ASSERT_EQ(ReadUint32(bin_row, 7).Value(), 4U);
  const uint32_t bits = ReadUint32(bin_row, 11).Value();
  EXPECT_FLOAT_EQ(std::bit_cast<float>(bits), expected_f);

  // Columnar DataChunk path also emits 4-byte float4 in binary mode.
  DataChunk chunk;
  chunk.Initialize({ValueType::kDouble});
  chunk.Append(Row({Value(static_cast<double>(expected_f))}));
  std::string chunk_wire;
  size_t written = 0;
  ASSERT_EQ(AppendDataRowsFromChunk(&chunk_wire, chunk, 0, 1, 0, {1}, &written,
                                    {cols[0]}),
            Status::kSuccess);
  EXPECT_EQ(written, 1U);
  EXPECT_EQ(chunk_wire, bin_row);
}

TEST(PostgresProtocolTest, BoolOidEncodesTextAndBinaryDistinctFromInt8) {
  const std::vector<ColumnDescription> cols = {
      {.name = "id", .type = ValueType::kInt64},
      {.name = "flag",
       .type = ValueType::kInt64,
       .pg_type_oid = kPgBoolTypeOid,
       .pg_type_length = 1,
       .pg_type_modifier = -1},
  };

  const std::string desc = RowDescription(cols, {0, 1});

  ASSERT_EQ(desc[0], 'T');
  ASSERT_EQ(ReadUint16(desc, 5).Value(), 2U);
  size_t off = 7;
  off = desc.find('\0', off) + 1 + 6;
  EXPECT_EQ(ReadUint32(desc, off).Value(), 20U);
  EXPECT_EQ(std::bit_cast<int16_t>(ReadUint16(desc, off + 4).Value()), 8);
  off += 12;
  off = desc.find('\0', off) + 1 + 6;
  EXPECT_EQ(ReadUint32(desc, off).Value(), 16U);
  EXPECT_EQ(std::bit_cast<int16_t>(ReadUint16(desc, off + 4).Value()), 1);

  const std::string text_true = DataRow(Row({Value(1), Value(1)}), {0}, cols);
  const std::string text_false = DataRow(Row({Value(0), Value(0)}), {0}, cols);
  const std::string text_null = DataRow(Row({Value(2), Value()}), {0}, cols);

  EXPECT_EQ(ReadUint32(text_true, 7).Value(), 1U);
  EXPECT_EQ(text_true[11], '1');
  EXPECT_EQ(ReadUint32(text_true, 12).Value(), 1U);
  EXPECT_EQ(text_true[16], 't');

  EXPECT_EQ(ReadUint32(text_false, 7).Value(), 1U);
  EXPECT_EQ(text_false[11], '0');
  EXPECT_EQ(ReadUint32(text_false, 12).Value(), 1U);
  EXPECT_EQ(text_false[16], 'f');

  EXPECT_EQ(ReadUint32(text_null, 12).Value(),
            std::numeric_limits<uint32_t>::max());

  const std::string bin_true = DataRow(Row({Value(1), Value(1)}), {1}, cols);
  const std::string bin_false = DataRow(Row({Value(0), Value(0)}), {1}, cols);
  const std::string bin_null = DataRow(Row({Value(2), Value()}), {1}, cols);

  EXPECT_EQ(ReadUint32(bin_true, 7).Value(), 8U);
  EXPECT_EQ(ReadUint32(bin_true, 19).Value(), 1U);
  EXPECT_EQ(bin_true[23], '\x01');

  EXPECT_EQ(ReadUint32(bin_false, 7).Value(), 8U);
  EXPECT_EQ(ReadUint32(bin_false, 19).Value(), 1U);
  EXPECT_EQ(bin_false[23], '\x00');

  EXPECT_EQ(ReadUint32(bin_null, 19).Value(),
            std::numeric_limits<uint32_t>::max());

  DataChunk chunk;
  chunk.Initialize({ValueType::kInt64, ValueType::kInt64});
  chunk.Append(Row({Value(1), Value(1)}));
  chunk.Append(Row({Value(0), Value(0)}));
  std::string chunk_text;
  std::string chunk_bin;
  size_t text_written = 0;
  size_t bin_written = 0;

  ASSERT_EQ(AppendDataRowsFromChunk(&chunk_text, chunk, 0, 2, 0, {0},
                                    &text_written, cols),
            Status::kSuccess);
  ASSERT_EQ(AppendDataRowsFromChunk(&chunk_bin, chunk, 0, 2, 0, {1},
                                    &bin_written, cols),
            Status::kSuccess);

  EXPECT_EQ(text_written, 2U);
  EXPECT_EQ(chunk_text, text_true + text_false);
  EXPECT_EQ(bin_written, 2U);
  EXPECT_EQ(chunk_bin, bin_true + bin_false);
}

TEST(PostgresProtocolTest, NumericOid1700EncodesPgBase10000Binary) {
  const std::vector<ColumnDescription> cols = {
      {.name = "n", .type = ValueType::kNumeric},
  };

  const std::string desc = RowDescription(cols, {1});

  ASSERT_EQ(desc[0], 'T');
  ASSERT_EQ(ReadUint16(desc, 5).Value(), 1U);
  size_t off = desc.find('\0', 7) + 1 + 6;
  EXPECT_EQ(ReadUint32(desc, off).Value(), kPgNumericTypeOid);
  EXPECT_EQ(std::bit_cast<int16_t>(ReadUint16(desc, off + 4).Value()), -1);
  EXPECT_EQ(ReadUint16(desc, off + 10).Value(), 1U);

  const Numeric128 n_1_5 = Numeric128::Parse("1.5", 38, 1).Value();
  const Numeric128 n_neg = Numeric128::Parse("-12345.6789", 38, 4).Value();
  const Numeric128 n_zero = Numeric128::Zero(0);
  const Numeric128 n_max38 =
      Numeric128::Parse("99999999999999999999999999999999999999", 38, 0)
          .Value();

  const std::string bin_1_5 = DataRow(Row({Value::Numeric(n_1_5)}), {1}, cols);
  const std::string expected_1_5_payload(
      "\x00\x02\x00\x00\x00\x00\x00\x01\x00\x01\x13\x88", 12);

  ASSERT_EQ(ReadUint16(bin_1_5, 5).Value(), 1U);
  ASSERT_EQ(ReadUint32(bin_1_5, 7).Value(), 12U);
  EXPECT_EQ(bin_1_5.substr(11, 12), expected_1_5_payload);

  const std::string bin_neg = DataRow(Row({Value::Numeric(n_neg)}), {1}, cols);
  const uint32_t neg_len = ReadUint32(bin_neg, 7).Value();
  ASSERT_EQ(neg_len, 14U);
  const auto decoded_neg =
      Numeric128::FromPgBinary(bin_neg.substr(11, neg_len));
  ASSERT_TRUE(decoded_neg.HasValue());
  EXPECT_EQ(decoded_neg.Value(), n_neg);
  EXPECT_EQ(ReadUint16(bin_neg, 11).Value(), 3U);       // ndigits
  EXPECT_EQ(ReadUint16(bin_neg, 13).Value(), 1U);       // weight
  EXPECT_EQ(ReadUint16(bin_neg, 15).Value(), 0x4000U);  // sign (negative)
  EXPECT_EQ(ReadUint16(bin_neg, 17).Value(), 4U);       // dscale

  const std::string bin_zero =
      DataRow(Row({Value::Numeric(n_zero)}), {1}, cols);
  ASSERT_EQ(ReadUint32(bin_zero, 7).Value(), 8U);
  EXPECT_EQ(bin_zero.substr(11, 8),
            std::string("\x00\x00\x00\x00\x00\x00\x00\x00", 8));

  const std::string text_max38 =
      DataRow(Row({Value::Numeric(n_max38)}), {0}, cols);
  const std::string bin_max38 =
      DataRow(Row({Value::Numeric(n_max38)}), {1}, cols);
  ASSERT_EQ(ReadUint32(text_max38, 7).Value(), 38U);
  EXPECT_EQ(text_max38.substr(11, 38),
            "99999999999999999999999999999999999999");
  const uint32_t max38_len = ReadUint32(bin_max38, 7).Value();
  const auto decoded_max38 =
      Numeric128::FromPgBinary(bin_max38.substr(11, max38_len));
  ASSERT_TRUE(decoded_max38.HasValue());
  EXPECT_EQ(decoded_max38.Value(), n_max38);

  DataChunk chunk;
  chunk.Initialize({ValueType::kNumeric});
  chunk.Append(Row({Value::Numeric(n_1_5)}));
  chunk.Append(Row({Value::Numeric(n_neg)}));
  chunk.Append(Row({Value::Numeric(n_zero)}));
  chunk.Append(Row({Value::Numeric(n_max38)}));
  std::string chunk_bin;
  size_t written = 0;

  ASSERT_EQ(
      AppendDataRowsFromChunk(&chunk_bin, chunk, 0, 4, 0, {1}, &written, cols),
      Status::kSuccess);

  EXPECT_EQ(written, 4U);
  EXPECT_EQ(chunk_bin, bin_1_5 + bin_neg + bin_zero + bin_max38);

  const auto bound = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {kPgNumericTypeOid}, {1}, {expected_1_5_payload});
  ASSERT_TRUE(bound.HasValue());
  EXPECT_EQ(bound.Value()[0].value.numeric_value.ToString(), "1.5");
}

TEST(PostgresProtocolTest,
     ErrorResponseStripsInternalStatusPrefixesAndCacheTag) {
  const std::string bind_err =
      ErrorResponse("InvalidArgument: malformed result format codes", "08P01");
  const std::string internal_err = ErrorResponse("Internal: bad plan", "XX000");
  const std::string corrupt_err = ErrorResponse("Corrupt: bad header", "XX000");
  const std::string cached_parse_err =
      ErrorResponse("GoogleSQL parse failed (recently cached)", "42601");

  EXPECT_NE(bind_err.find("Mmalformed result format codes"), std::string::npos);
  EXPECT_EQ(bind_err.find("InvalidArgument:"), std::string::npos);
  EXPECT_NE(internal_err.find("Mbad plan"), std::string::npos);
  EXPECT_EQ(internal_err.find("Internal:"), std::string::npos);
  EXPECT_NE(corrupt_err.find("Mbad header"), std::string::npos);
  EXPECT_EQ(corrupt_err.find("Corrupt:"), std::string::npos);
  EXPECT_NE(cached_parse_err.find("MGoogleSQL parse failed"),
            std::string::npos);
  EXPECT_EQ(cached_parse_err.find("(recently cached)"), std::string::npos);
}

TEST(PostgresProtocolTest,
     IsSupportedPgTypeOidRecognizesKnownAndRejectsUnknown) {
  for (const uint32_t oid : {0U,
                             16U,
                             17U,
                             20U,
                             21U,
                             23U,
                             25U,
                             114U,
                             700U,
                             701U,
                             1042U,
                             1043U,
                             1082U,
                             kPgTimeTypeOid,
                             kPgTimestampTypeOid,
                             kPgTimestamptzTypeOid,
                             kPgIntervalTypeOid,
                             1700U,
                             3802U,
                             kPgVectorTypeOid}) {
    EXPECT_TRUE(IsSupportedPgTypeOid(oid)) << "oid=" << oid;
  }
  for (const uint32_t oid : {1U, 999U, 99999U}) {
    EXPECT_FALSE(IsSupportedPgTypeOid(oid)) << "oid=" << oid;
  }
}

TEST(PostgresProtocolTest, InferSqlParameterTypesHandlesDmlWhereAndArithmetic) {
  const TableSchemaLookup lookup =
      [](std::string_view tbl) -> std::vector<TableColumnOid> {
    if (tbl == "tn") {
      return {
          {.name = "a", .pg_type_oid = 701U},
          {.name = "b", .pg_type_oid = 20U},
          {.name = "flag", .pg_type_oid = kPgBoolTypeOid},
          {.name = "label", .pg_type_oid = 25U},
      };
    }
    return {};
  };

  std::vector<uint32_t> ins_oids;
  InferSqlParameterTypes("INSERT INTO tn VALUES ($1, $2, $3, $4)", 4, lookup,
                         &ins_oids);
  EXPECT_EQ(ins_oids, (std::vector<uint32_t>{701U, 20U, 16U, 25U}));

  std::vector<uint32_t> ins_named_oids;
  InferSqlParameterTypes("INSERT INTO tn (b, a) VALUES ($1, $2)", 2, lookup,
                         &ins_named_oids);
  EXPECT_EQ(ins_named_oids, (std::vector<uint32_t>{20U, 701U}));

  std::vector<uint32_t> upd_oids;
  InferSqlParameterTypes("UPDATE tn SET a = $1 WHERE b = $2", 2, lookup,
                         &upd_oids);
  EXPECT_EQ(upd_oids, (std::vector<uint32_t>{701U, 20U}));

  std::vector<uint32_t> where_oids;
  InferSqlParameterTypes("SELECT a FROM tn WHERE b = $1 AND flag = $2", 2,
                         lookup, &where_oids);
  EXPECT_EQ(where_oids, (std::vector<uint32_t>{20U, 16U}));

  std::vector<uint32_t> arith_oids;
  InferSqlParameterTypes("SELECT $1 + 1, $2 - 1.5", 2, lookup, &arith_oids);
  EXPECT_EQ(arith_oids, (std::vector<uint32_t>{20U, 701U}));

  std::vector<uint32_t> declared_oids = {701U};
  InferSqlParameterTypes("SELECT $1 + 1", 1, lookup, &declared_oids);
  EXPECT_EQ(declared_oids, (std::vector<uint32_t>{701U}));

  std::vector<uint32_t> unconstrained_oids;
  InferSqlParameterTypes("SELECT $1", 1, lookup, &unconstrained_oids);
  EXPECT_EQ(unconstrained_oids, (std::vector<uint32_t>{0U}));
}

TEST(PostgresProtocolTest, BoundSqlParametersHandlesByteaTextAndBinary) {
  const auto hex_bound = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {17U}, {0}, {"\\xdeadbeef"});
  const auto esc_bound =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {17U}, {0}, {"ab\\\\c"});
  const auto bin_bound = DecodeAndValidateBoundSqlParameters(
      "SELECT $1", {17U}, {1}, {std::string("\x00\xff", 2)});
  const auto bad_hex =
      DecodeAndValidateBoundSqlParameters("SELECT $1", {17U}, {0}, {"\\xzz"});

  ASSERT_TRUE(hex_bound.HasValue());
  EXPECT_EQ(hex_bound.Value()[0].value.varchar_value,
            std::string("\xde\xad\xbe\xef", 4));
  ASSERT_TRUE(esc_bound.HasValue());
  EXPECT_EQ(esc_bound.Value()[0].value.varchar_value, "ab\\c");
  ASSERT_TRUE(bin_bound.HasValue());
  EXPECT_EQ(bin_bound.Value()[0].value.varchar_value,
            std::string("\x00\xff", 2));
  EXPECT_FALSE(bad_hex.HasValue());
}

TEST(PostgresProtocolTest, BoundSqlParametersRejectsOutputExceedingMaxSize) {
  const std::string sql = "SELECT $1,$1,$1,$1,$1,$1,$1,$1,$1,$1";
  const std::vector<uint32_t> types = {25U};
  const std::vector<uint16_t> formats = {0U};
  const std::vector<std::optional<std::string>> params = {
      std::string(100, 'a')};

  const auto rejected = DecodeAndValidateBoundSqlParameters(
      sql, types, formats, params, /*max_output_bytes=*/512);
  const auto allowed = DecodeAndValidateBoundSqlParameters(
      sql, types, formats, params, /*max_output_bytes=*/2048);
  const auto unlimited = DecodeAndValidateBoundSqlParameters(
      sql, types, formats, params, /*max_output_bytes=*/0);
  const auto oversized_raw = DecodeAndValidateBoundSqlParameters(
      "SELECT 1234567890", {}, {}, {}, /*max_output_bytes=*/8);

  ASSERT_FALSE(rejected.HasValue());
  EXPECT_EQ(rejected.GetStatus().GetCode(), StatusCode::kInvalidArgument);
  EXPECT_NE(rejected.GetStatus().GetMessage().find("exceeds maximum size"),
            std::string::npos);
  ASSERT_TRUE(allowed.HasValue());
  EXPECT_EQ(allowed.Value().size(), 1U);
  EXPECT_EQ(allowed.Value()[0].AsStringView(), std::string(100, 'a'));
  ASSERT_TRUE(unlimited.HasValue());
  EXPECT_EQ(unlimited.Value().size(), 1U);
  EXPECT_EQ(unlimited.Value()[0].AsStringView(), std::string(100, 'a'));
  ASSERT_FALSE(oversized_raw.HasValue());
  EXPECT_EQ(oversized_raw.GetStatus().GetCode(), StatusCode::kInvalidArgument);
}

TEST(PostgresProtocolTest, ErrorResponseStripsDoubleErrorAndInternalPrefixes) {
  const std::string parser_err = ErrorResponse(
      "ERROR: INVALID_ARGUMENT: Syntax error: unexpected end of input",
      "42601");
  const std::string double_space_err =
      ErrorResponse("ERROR:  InvalidArgument: bad value", "42601");

  EXPECT_NE(parser_err.find(std::string_view(
                "MSyntax error: unexpected end of input\0", 39)),
            std::string::npos)
      << parser_err;
  EXPECT_EQ(parser_err.find("ERROR: INVALID_ARGUMENT:"), std::string::npos)
      << parser_err;
  EXPECT_NE(double_space_err.find(std::string_view("Mbad value\0", 11)),
            std::string::npos)
      << double_space_err;
}

TEST(PostgresProtocolTest, FourQuoteRunDoesNotTriggerTripleQuoteMode) {
  const auto split_single = SplitSqlStatements("SELECT ''''; SELECT 2;");
  const auto split_double = SplitSqlStatements(R"(SELECT """"; SELECT 2;)");
  const auto split_six = SplitSqlStatements("SELECT ''''''; SELECT 2;");
  const auto split_triple = SplitSqlStatements("SELECT '''a;b'''; SELECT 2;");

  ASSERT_TRUE(split_single.HasValue());
  ASSERT_EQ(split_single.Value().size(), 2U);
  EXPECT_EQ(split_single.Value()[0], "SELECT ''''");
  EXPECT_EQ(split_single.Value()[1], "SELECT 2");

  ASSERT_TRUE(split_double.HasValue());
  ASSERT_EQ(split_double.Value().size(), 2U);
  EXPECT_EQ(split_double.Value()[0], R"(SELECT """")");
  EXPECT_EQ(split_double.Value()[1], "SELECT 2");

  ASSERT_TRUE(split_six.HasValue());
  ASSERT_EQ(split_six.Value().size(), 2U);
  EXPECT_EQ(split_six.Value()[0], "SELECT ''''''");
  EXPECT_EQ(split_six.Value()[1], "SELECT 2");

  ASSERT_TRUE(split_triple.HasValue());
  ASSERT_EQ(split_triple.Value().size(), 2U);
  EXPECT_EQ(split_triple.Value()[0], "SELECT '''a;b'''");
  EXPECT_EQ(split_triple.Value()[1], "SELECT 2");

  const auto bound = DecodeAndValidateBoundSqlParameters("SELECT '''', $1;",
                                                         {23U}, {0U}, {"42"});
  ASSERT_TRUE(bound.HasValue()) << bound.GetStatus();
  EXPECT_EQ(bound.Value()[0].value.int_value, 42);
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("SELECT '''', $2;", {23U},
                                                   {0U}, {"42"})
                   .HasValue());

  const auto bound_double = DecodeAndValidateBoundSqlParameters(
      R"(SELECT """", $1;)", {23U}, {0U}, {"7"});
  ASSERT_TRUE(bound_double.HasValue()) << bound_double.GetStatus();
  EXPECT_EQ(bound_double.Value()[0].value.int_value, 7);
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters(R"(SELECT """", $2;)", {23U},
                                                   {0U}, {"7"})
                   .HasValue());
}

TEST(PostgresProtocolTest, Float4TextFormatUsesFloat32ShortestRepresentation) {
  const std::vector<ColumnDescription> cols = {
      ColumnDescription{.name = "f4",
                        .type = ValueType::kDouble,
                        .pg_type_oid = 700,
                        .pg_type_length = 4},
  };
  const auto widened = static_cast<double>(0.1F);
  const Row row({Value(widened)});

  const auto wire = TryDataRow(row, {0}, cols);
  ASSERT_TRUE(wire.HasValue()) << wire.GetStatus();
  const auto cell_len = ReadUint32(wire.Value(), 7);
  ASSERT_TRUE(cell_len.HasValue());
  const std::string cell = wire.Value().substr(11, cell_len.Value());

  EXPECT_EQ(cell, "0.1");

  DataChunk chunk;
  chunk.Initialize({ValueType::kDouble});
  chunk.Append(row);
  std::string chunk_wire;
  size_t rows_written = 0;
  ASSERT_EQ(AppendDataRowsFromChunk(&chunk_wire, chunk, 0, 1, 0, {0},
                                    &rows_written, cols),
            Status::kSuccess);
  ASSERT_EQ(rows_written, 1U);
  const auto chunk_cell_len = ReadUint32(chunk_wire, 7);
  ASSERT_TRUE(chunk_cell_len.HasValue());
  EXPECT_EQ(chunk_wire.substr(11, chunk_cell_len.Value()), "0.1");
}

TEST(PostgresProtocolTest, BinaryDataRowRespectsInt2AndInt4Oids) {
  const std::vector<ColumnDescription> cols = {
      ColumnDescription{
          .name = "i2", .type = ValueType::kInt64, .pg_type_oid = 21},
      ColumnDescription{
          .name = "i4", .type = ValueType::kInt64, .pg_type_oid = 23},
  };
  const Row row({Value(int64_t{42}), Value(int64_t{-7})});

  const auto wire = TryDataRow(row, {1, 1}, cols);

  ASSERT_TRUE(wire.HasValue()) << wire.GetStatus();
  const auto len0 = ReadUint32(wire.Value(), 7);
  ASSERT_TRUE(len0.HasValue());
  EXPECT_EQ(len0.Value(), 2U);
  const auto val0 = ReadUint16(wire.Value(), 11);
  ASSERT_TRUE(val0.HasValue());
  EXPECT_EQ(val0.Value(), 42U);

  const auto len1 = ReadUint32(wire.Value(), 13);
  ASSERT_TRUE(len1.HasValue());
  EXPECT_EQ(len1.Value(), 4U);
  const auto val1 = ReadUint32(wire.Value(), 17);
  ASSERT_TRUE(val1.HasValue());
  EXPECT_EQ(std::bit_cast<int32_t>(val1.Value()), -7);

  DataChunk chunk;
  chunk.Initialize({ValueType::kInt64, ValueType::kInt64});
  chunk.Append(row);
  std::string chunk_wire;
  size_t rows_written = 0;
  ASSERT_EQ(AppendDataRowsFromChunk(&chunk_wire, chunk, 0, 1, 0, {1, 1},
                                    &rows_written, cols),
            Status::kSuccess);
  EXPECT_EQ(chunk_wire, wire.Value());
}

TEST(PostgresProtocolTest,
     RowDescriptionDerivesTypeLengthFromOidWhenUnspecified) {
  const std::vector<ColumnDescription> cols = {
      ColumnDescription{
          .name = "c_i8", .type = ValueType::kInt64, .pg_type_oid = 20},
      ColumnDescription{
          .name = "c_i4", .type = ValueType::kInt64, .pg_type_oid = 23},
      ColumnDescription{
          .name = "c_txt", .type = ValueType::kVarChar, .pg_type_oid = 25},
  };

  const std::string desc = RowDescription(cols);

  size_t pos = 7;  // 'T' + uint32 len + uint16 count
  const auto read_col_len = [&]() -> int16_t {
    const size_t nul = desc.find('\0', pos);
    pos = nul + 1 + 4 + 2 + 4;  // skip name\0 + table_oid + attnum + type_oid
    const uint16_t raw = ReadUint16(desc, pos).Value();
    pos += 2 + 4 + 2;  // skip typlen + typmod + fmt
    return std::bit_cast<int16_t>(raw);
  };
  EXPECT_EQ(read_col_len(), 8);
  EXPECT_EQ(read_col_len(), 4);
  EXPECT_EQ(read_col_len(), -1);
}

TEST(PostgresProtocolTest, WireControlFieldsSanitizeEmbeddedNuls) {
  const std::string bad_sev("ERR\0OR", 6);
  const std::string bad_tag("SEL\0ECT 1", 9);
  const std::string bad_name("app\0name", 8);
  const std::string bad_val("val\0ue", 6);

  const std::string err = ErrorResponse("msg", "42601", bad_sev);
  const std::string notice = NoticeResponse("msg", "01000", bad_sev);
  const std::string cc = CommandComplete(bad_tag);
  const std::string ps = ParameterStatus(bad_name, bad_val);
  std::string ps_appended;
  AppendParameterStatus(&ps_appended, bad_name, bad_val);

  EXPECT_NE(err.find("SERR OR\0", 0, 8), std::string::npos);
  EXPECT_NE(err.find("VERR OR\0", 0, 8), std::string::npos);
  EXPECT_NE(notice.find("SERR OR\0", 0, 8), std::string::npos);
  EXPECT_NE(cc.find("SEL ECT 1\0", 0, 10), std::string::npos);
  EXPECT_EQ(ps, ps_appended);
  EXPECT_NE(ps.find("app name\0val ue\0", 0, 16), std::string::npos);
}

TEST(PostgresProtocolTest, ParseStartupPacketHandlesNullErrorOutParam) {
  const auto empty_res = ParseStartupPacket("", nullptr);
  const auto short_res = ParseStartupPacket("1234", nullptr);

  EXPECT_FALSE(empty_res.has_value());
  EXPECT_FALSE(short_res.has_value());
}

TEST(PostgresProtocolTest, TextDateBindParameterTrimsAsciiWhitespace) {
  const auto bound = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {1082U}, {0U}, {"  2020-01-15 \t"});

  ASSERT_TRUE(bound.HasValue()) << bound.GetStatus();
  EXPECT_EQ(bound.Value()[0].AsString(), "2020-01-15");
}

TEST(PostgresProtocolTest, BinaryTimestampTimestamptzJsonAndJsonbParameters) {
  auto append_be64 = [](std::string* out, int64_t val) {
    const auto u = std::bit_cast<uint64_t>(val);
    AppendUint32(out, static_cast<uint32_t>(u >> 32U));
    AppendUint32(out, static_cast<uint32_t>(u & 0xFFFFFFFFULL));
  };
  std::string ts_bytes;
  // 2000-01-01 00:00:00 + 1 day + 1.5 seconds = 86401500000 usec.
  const int64_t pg_usec = 86401500000LL;
  append_be64(&ts_bytes, pg_usec);
  std::string inf_bytes;
  append_be64(&inf_bytes, std::numeric_limits<int64_t>::max());
  const std::string json_bytes = R"({"k":"v"})";
  const std::string jsonb_bytes = std::string("\x01", 1) + R"({"a":1})";
  const std::string bad_jsonb_ver = std::string("\x02", 1) + R"({"a":1})";

  const auto ts = DecodeAndValidateBoundSqlParameters("SELECT $1;", {1114U},
                                                      {1U}, {ts_bytes});
  const auto tstz = DecodeAndValidateBoundSqlParameters("SELECT $1;", {1184U},
                                                        {1U}, {ts_bytes});
  const auto ts_inf = DecodeAndValidateBoundSqlParameters("SELECT $1;", {1114U},
                                                          {1U}, {inf_bytes});
  const auto ts_short = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {1184U}, {1U}, {std::string("1234")});
  const auto js = DecodeAndValidateBoundSqlParameters("SELECT $1;", {114U},
                                                      {1U}, {json_bytes});
  const auto jsb = DecodeAndValidateBoundSqlParameters("SELECT $1;", {3802U},
                                                       {1U}, {jsonb_bytes});
  const auto jsb_bad = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {3802U}, {1U}, {bad_jsonb_ver});

  ASSERT_TRUE(ts.HasValue()) << ts.GetStatus();
  EXPECT_EQ(ts.Value()[0].type, ValueType::kDatetime);
  EXPECT_EQ(ts.Value()[0].AsString(), "2000-01-02 00:00:01.500");
  ASSERT_TRUE(tstz.HasValue()) << tstz.GetStatus();
  EXPECT_EQ(tstz.Value()[0].type, ValueType::kTimestamp);
  EXPECT_EQ(tstz.Value()[0].AsString(), "2000-01-02 00:00:01.500+00");
  EXPECT_FALSE(ts_inf.HasValue());
  EXPECT_FALSE(ts_short.HasValue());
  ASSERT_TRUE(js.HasValue()) << js.GetStatus();
  EXPECT_EQ(js.Value()[0].AsStringView(), R"({"k":"v"})");
  ASSERT_TRUE(jsb.HasValue()) << jsb.GetStatus();
  EXPECT_EQ(jsb.Value()[0].AsStringView(), R"({"a":1})");
  EXPECT_FALSE(jsb_bad.HasValue());
}

TEST(PostgresProtocolTest, RejectsInvalidUtf8InBindParameters) {
  const std::string bad_ff("\xff", 1);
  const std::string bad_2b("\xc3\x28", 2);
  const std::string bad_jsonb("\x01\xff", 2);

  const auto text_fmt0 =
      DecodeAndValidateBoundSqlParameters("SELECT $1;", {25U}, {0U}, {bad_ff});
  const auto text_fmt1 =
      DecodeAndValidateBoundSqlParameters("SELECT $1;", {25U}, {1U}, {bad_2b});
  const auto json_fmt1 =
      DecodeAndValidateBoundSqlParameters("SELECT $1;", {114U}, {1U}, {bad_ff});
  const auto jsonb_fmt1 = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {3802U}, {1U}, {bad_jsonb});

  EXPECT_FALSE(text_fmt0.HasValue());
  EXPECT_NE(text_fmt0.GetStatus().GetMessage().find("invalid byte sequence"),
            std::string::npos);
  EXPECT_FALSE(text_fmt1.HasValue());
  EXPECT_NE(text_fmt1.GetStatus().GetMessage().find("invalid byte sequence"),
            std::string::npos);
  EXPECT_FALSE(json_fmt1.HasValue());
  EXPECT_FALSE(jsonb_fmt1.HasValue());
}

TEST(PostgresProtocolTest, RejectsFloat4TextOverflow) {
  const auto over1 =
      DecodeAndValidateBoundSqlParameters("SELECT $1;", {700U}, {0U}, {"1e40"});
  const auto over2 = DecodeAndValidateBoundSqlParameters("SELECT $1;", {700U},
                                                         {0U}, {"3.5e38"});
  const auto ok_f4 = DecodeAndValidateBoundSqlParameters("SELECT $1;", {700U},
                                                         {0U}, {"-3.4e38"});
  const auto ok_f8 =
      DecodeAndValidateBoundSqlParameters("SELECT $1;", {701U}, {0U}, {"1e40"});

  EXPECT_FALSE(over1.HasValue());
  EXPECT_NE(over1.GetStatus().GetMessage().find("out of range for type real"),
            std::string::npos);
  EXPECT_FALSE(over2.HasValue());
  EXPECT_NE(over2.GetStatus().GetMessage().find("out of range for type real"),
            std::string::npos);
  ASSERT_TRUE(ok_f4.HasValue()) << ok_f4.GetStatus();
  ASSERT_TRUE(ok_f8.HasValue()) << ok_f8.GetStatus();
}

TEST(PostgresProtocolTest,
     AppendDataRowsFromChunkRespectsBudgetRoundingNullSlicesAndDateRange) {
  DataChunk fixed_chunk;
  fixed_chunk.Initialize({ValueType::kInt64});
  for (int64_t i = 0; i < 5; ++i) {
    fixed_chunk.Append(Row({Value(i)}));
  }
  const size_t single_row_bytes = DataRow(fixed_chunk.RowAt(0), {1}).size();
  std::string wire = "HDR";
  size_t written = 0;
  ASSERT_EQ(AppendDataRowsFromChunk(&wire, fixed_chunk, 0, fixed_chunk.Size(),
                                    wire.size() + single_row_bytes + 5, {1},
                                    &written),
            Status::kSuccess);
  EXPECT_EQ(written, 1U);
  EXPECT_LE(wire.size(), 3 + single_row_bytes + 5);

  std::string generic_wire = "HDR";
  size_t generic_written = 0;
  ASSERT_EQ(
      AppendDataRowsFromChunk(
          &generic_wire, fixed_chunk, 0, fixed_chunk.Size(),
          generic_wire.size() + DataRow(fixed_chunk.RowAt(0), {0}).size() + 1,
          {0}, &generic_written),
      Status::kSuccess);
  EXPECT_EQ(generic_written, 1U);

  DataChunk sliced_null_chunk;
  sliced_null_chunk.Initialize({ValueType::kInt64});
  sliced_null_chunk.Append(Row({Value()}));
  sliced_null_chunk.Append(Row({Value(int64_t{10})}));
  sliced_null_chunk.Append(Row({Value(int64_t{20})}));
  sliced_null_chunk.Append(Row({Value()}));
  std::string slice_wire;
  size_t slice_written = 0;
  ASSERT_EQ(AppendDataRowsFromChunk(&slice_wire, sliced_null_chunk, 1, 3, 0,
                                    {1}, &slice_written),
            Status::kSuccess);
  EXPECT_EQ(slice_written, 2U);
  EXPECT_EQ(slice_wire, DataRow(sliced_null_chunk.RowAt(1), {1}) +
                            DataRow(sliced_null_chunk.RowAt(2), {1}));

  DataChunk bad_date_chunk;
  bad_date_chunk.Initialize({ValueType::kDate});
  const int64_t huge_date_days = std::numeric_limits<int64_t>::max() - 10;
  bad_date_chunk.ColumnAt(0).AppendIntBatch(ValueType::kDate, false,
                                            &huge_date_days, nullptr, 1);
  bad_date_chunk.CommitBatchAppend(1);
  std::string date_wire = "prefix";
  size_t date_written = 0;
  const Status date_st = AppendDataRowsFromChunk(&date_wire, bad_date_chunk, 0,
                                                 1, 0, {1}, &date_written);
  EXPECT_EQ(date_st.GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(date_wire, "prefix");
  EXPECT_EQ(date_written, 0U);

  DataChunk low_date_chunk;
  low_date_chunk.Initialize({ValueType::kDate});
  const int64_t low_date_days = std::numeric_limits<int64_t>::min() + 10;
  low_date_chunk.ColumnAt(0).AppendIntBatch(ValueType::kDate, false,
                                            &low_date_days, nullptr, 1);
  low_date_chunk.CommitBatchAppend(1);
  std::string low_wire = "prefix";
  size_t low_written = 0;
  const Status low_st = AppendDataRowsFromChunk(&low_wire, low_date_chunk, 0, 1,
                                                0, {1}, &low_written);
  EXPECT_EQ(low_st.GetCode(), StatusCode::kIsInfinity);
  EXPECT_EQ(low_wire, "prefix");
  EXPECT_EQ(low_written, 0U);
}

namespace {
std::string ToHex(std::span<const uint8_t> bytes) {
  static constexpr std::string_view kHex = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (const uint8_t b : bytes) {
    out.push_back(kHex[(b >> 4U) & 0x0fU]);
    out.push_back(kHex[b & 0x0fU]);
  }
  return out;
}
}  // namespace

TEST(PostgresProtocolTest, CryptoPrimitivesMatchNistAndRfcVectors) {
  const auto sha_empty = Sha256("");
  const auto sha_abc = Sha256("abc");
  const auto sha_56 =
      Sha256("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq");
  const auto hmac_rfc4231_1 = HmacSha256(std::string(20, '\x0b'), "Hi There");
  const std::string long_key(131, '\xaa');
  const auto hmac_rfc4231_6 = HmacSha256(
      long_key, "Test Using Larger Than Block-Size Key - Hash Key First");
  const std::vector<uint8_t> salt = {'s', 'a', 'l', 't'};
  const auto pbkdf2_vec = Pbkdf2HmacSha256("password", salt, 4096);

  EXPECT_EQ(ToHex(sha_empty),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  EXPECT_EQ(ToHex(sha_abc),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
  EXPECT_EQ(ToHex(sha_56),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
  EXPECT_EQ(ToHex(hmac_rfc4231_1),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7");
  EXPECT_EQ(ToHex(hmac_rfc4231_6),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
  EXPECT_EQ(ToHex(pbkdf2_vec),
            "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a");
}

TEST(PostgresProtocolTest, Base64AndScramSha256MatchRfc7677Vector) {
  const std::optional<std::vector<uint8_t>> salt =
      Base64Decode("W22ZaJ0SNY7soEsUEjb6gQ==");
  if (!salt.has_value()) {
    FAIL() << "salt decode failed";
    return;
  }
  const std::string client_first = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
  std::string initial_payload = "SCRAM-SHA-256";
  initial_payload.push_back('\0');
  AppendUint32(&initial_payload, static_cast<uint32_t>(client_first.size()));
  initial_payload.append(client_first);

  ScramSha256Session scram;
  const StatusOr<std::string> server_first = scram.HandleClientFirst(
      initial_payload, "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0", *salt, 4096);
  ASSERT_TRUE(server_first.HasValue()) << server_first.GetStatus().GetMessage();
  EXPECT_EQ(server_first.Value(),
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
            "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096");

  const std::string client_final =
      "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
      "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
  const ScramSha256Session::VerifyResult server_final =
      scram.VerifyClientFinal(client_final, "pencil");

  ASSERT_EQ(server_final.status, ScramSha256Session::VerifyStatus::kOk)
      << server_final.payload;
  EXPECT_EQ(server_final.payload,
            "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
}

TEST(PostgresProtocolTest, ScramSha256RejectsBadProofAndUnsupportedFrames) {
  const std::optional<std::vector<uint8_t>> salt =
      Base64Decode("W22ZaJ0SNY7soEsUEjb6gQ==");
  if (!salt.has_value()) {
    FAIL() << "salt decode failed";
    return;
  }
  const std::string sasl_msg = AuthenticationSASL({"SCRAM-SHA-256"});
  EXPECT_EQ(sasl_msg[0], 'R');
  EXPECT_NE(sasl_msg.find("SCRAM-SHA-256"), std::string::npos);

  const std::string client_first = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
  std::string bad_mech = "SCRAM-SHA-1";
  bad_mech.push_back('\0');
  AppendUint32(&bad_mech, static_cast<uint32_t>(client_first.size()));
  bad_mech.append(client_first);
  ScramSha256Session scram;
  EXPECT_EQ(scram.HandleClientFirst(bad_mech, "srvnonce", *salt, 4096)
                .GetStatus()
                .GetCode(),
            StatusCode::kNotImplemented);

  std::string initial_payload = "SCRAM-SHA-256";
  initial_payload.push_back('\0');
  AppendUint32(&initial_payload, static_cast<uint32_t>(client_first.size()));
  initial_payload.append(client_first);
  ASSERT_TRUE(scram
                  .HandleClientFirst(initial_payload,
                                     "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0", *salt,
                                     4096)
                  .HasValue());

  const std::string wrong_pw_final =
      "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
      "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
  EXPECT_EQ(scram.VerifyClientFinal(wrong_pw_final, "wrong-password").status,
            ScramSha256Session::VerifyStatus::kAuthFailed);

  EXPECT_FALSE(Base64Decode("ab==").has_value());
  EXPECT_FALSE(Base64Decode("ab!").has_value());
  EXPECT_FALSE(ConstantTimeBytesEqual("abc", "abd"));
  EXPECT_TRUE(ConstantTimeBytesEqual("abc", "abc"));
}

TEST(PostgresProtocolTest,
     DecodeAndValidateBoundSqlParametersProducesTypedValuesCleanly) {
  const std::vector<uint32_t> oids = {20U, 701U, 16U, 1082U, 25U, 17U, 0U};
  const std::vector<uint16_t> fmts = {0U, 0U, 0U, 0U, 0U, 0U, 0U};
  const std::vector<std::optional<std::string>> params = {
      "42", "3.5", "true", "2026-04-12", "hello", "\\xdead", std::nullopt};

  const StatusOr<std::vector<Value>> decoded =
      DecodeAndValidateBoundSqlParameters("SELECT $1,$2,$3,$4,$5,$6,$7;", oids,
                                          fmts, params);

  ASSERT_TRUE(decoded.HasValue()) << ToString(decoded.GetStatus());
  ASSERT_EQ(decoded.Value().size(), 7U);
  EXPECT_EQ(decoded.Value()[0].value.int_value, 42);
  EXPECT_DOUBLE_EQ(decoded.Value()[1].value.double_value, 3.5);
  EXPECT_EQ(decoded.Value()[2].value.int_value, 1);
  EXPECT_EQ(decoded.Value()[3].AsString(), "2026-04-12");
  EXPECT_EQ(decoded.Value()[4].AsStringView(), "hello");
  EXPECT_EQ(decoded.Value()[5].value.varchar_value, std::string("\xde\xad", 2));
  EXPECT_TRUE(decoded.Value()[6].IsNull());
  const StatusOr<std::vector<Value>> validated =
      DecodeAndValidateBoundSqlParameters("SELECT $1, $2;", {1082U, 20U},
                                          {0U, 0U}, {"2026-04-12", "7"}, 64U);
  ASSERT_TRUE(validated.HasValue()) << ToString(validated.GetStatus());
  EXPECT_EQ(validated.Value()[0].AsString(), "2026-04-12");
  EXPECT_EQ(validated.Value()[1].value.int_value, 7);
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("SELECT $1,$1,$1;", {25U},
                                                   {0U}, {"abcdefgh"}, 16U)
                   .HasValue());
}

TEST(PostgresProtocolTest,
     NativeTemporalOidsRowDescriptionTextAndBinaryEncoding) {
  EXPECT_EQ(ValueTypeToPgTypeOid(ValueType::kTime), 1083U);
  EXPECT_EQ(ValueTypeToPgTypeOid(ValueType::kDatetime), 1114U);
  EXPECT_EQ(ValueTypeToPgTypeOid(ValueType::kTimestamp), 1184U);
  EXPECT_EQ(ValueTypeToPgTypeOid(ValueType::kInterval), 1186U);

  const std::vector<ColumnDescription> cols = {
      {.name = "ts", .type = ValueType::kTimestamp},
      {.name = "dt", .type = ValueType::kDatetime},
      {.name = "tm", .type = ValueType::kTime},
      {.name = "iv", .type = ValueType::kInterval},
  };
  const std::string rd = RowDescription(cols, {1U});
  ASSERT_EQ(rd[0], 'T');
  ASSERT_EQ(ReadUint16(rd, 5).Value(), 4U);
  const std::array<std::pair<uint32_t, uint16_t>, 4> expected_meta = {{
      {1184U, 8U},
      {1114U, 8U},
      {1083U, 8U},
      {1186U, 16U},
  }};
  size_t cur = 7;
  for (size_t i = 0; i < expected_meta.size(); ++i) {
    const size_t nul = rd.find('\0', cur);
    ASSERT_NE(nul, std::string::npos);
    cur = nul + 1 + 6;  // table oid (4) + attr num (2)
    EXPECT_EQ(ReadUint32(rd, cur).Value(), expected_meta[i].first) << i;
    EXPECT_EQ(ReadUint16(rd, cur + 4).Value(), expected_meta[i].second) << i;
    EXPECT_EQ(ReadUint16(rd, cur + 10).Value(), 1U) << i;
    cur += 12;
  }

  auto read_be64 = [](std::string_view s, size_t off) -> int64_t {
    const uint64_t hi = ReadUint32(s, off).Value();
    const uint64_t lo = ReadUint32(s, off + 4).Value();
    return std::bit_cast<int64_t>((hi << 32U) | lo);
  };
  auto read_be32 = [](std::string_view s, size_t off) -> int32_t {
    return std::bit_cast<int32_t>(ReadUint32(s, off).Value());
  };
  auto parse_cells = [](std::string_view frame) {
    std::vector<std::optional<std::string>> cells;
    const uint16_t n = ReadUint16(frame, 5).Value();
    size_t pos = 7;
    for (uint16_t i = 0; i < n; ++i) {
      const uint32_t len = ReadUint32(frame, pos).Value();
      pos += 4;
      if (len == 0xFFFFFFFFU) {
        cells.emplace_back(std::nullopt);
      } else {
        cells.emplace_back(std::string(frame.substr(pos, len)));
        pos += len;
      }
    }
    return cells;
  };

  constexpr int64_t kPgEpochSec = 10957LL * 86400LL;  // 2000-01-01T00:00:00Z
  const Value ts_ns = Value::TryTimestamp(kPgEpochSec + 1, 123'456'789).Value();
  const Value dt_pre2000 =
      Value::TryDatetime(kPgEpochSec - 1, 999'999'999).Value();
  const Value tm_max = Value::TryTimeFromNanos(kTimeMaxNanos).Value();
  const Value iv_neg =
      Value::Interval(IntervalValue{.months = -14, .days = -3, .nanos = -1500});
  const Row row({ts_ns, dt_pre2000, tm_max, iv_neg});

  const auto text_frame = TryDataRow(row, {0U}, cols);
  ASSERT_TRUE(text_frame.HasValue()) << text_frame.GetStatus();
  const auto text_cells = parse_cells(text_frame.Value());
  ASSERT_EQ(text_cells.size(), 4U);
  EXPECT_EQ(text_cells[0], "2000-01-01 00:00:01.123456789+00");
  EXPECT_EQ(text_cells[1], "1999-12-31 23:59:59.999999999");
  EXPECT_EQ(text_cells[2], "23:59:59.999999999");
  EXPECT_EQ(text_cells[3], "-1-2 -3 -0:0:0.0000015");

  const auto bin_frame = TryDataRow(row, {1U}, cols);
  ASSERT_TRUE(bin_frame.HasValue()) << bin_frame.GetStatus();
  const auto bin_cells = parse_cells(bin_frame.Value());
  ASSERT_EQ(bin_cells.size(), 4U);
  ASSERT_EQ(bin_cells[0]->size(), 8U);
  EXPECT_EQ(read_be64(*bin_cells[0], 0), 1'123'456LL);
  // Pre-2000 sub-microsecond nanos floor to 1999-12-31 23:59:59.999999 (-1 us),
  // never rolling up to 2000-01-01 00:00:00 (0).
  ASSERT_EQ(bin_cells[1]->size(), 8U);
  EXPECT_EQ(read_be64(*bin_cells[1], 0), -1LL);
  ASSERT_EQ(bin_cells[2]->size(), 8U);
  EXPECT_EQ(read_be64(*bin_cells[2], 0), 86'399'999'999LL);
  ASSERT_EQ(bin_cells[3]->size(), 16U);
  EXPECT_EQ(read_be64(*bin_cells[3], 0), -1LL);
  EXPECT_EQ(read_be32(*bin_cells[3], 8), -3);
  EXPECT_EQ(read_be32(*bin_cells[3], 12), -14);

  // Pre-1970, epoch, and extreme valid TimestampValue bounds + INT32 interval
  // extremes.
  const Value ts_pre1970 = Value::TryTimestamp(-1, 1'000).Value();
  const Value ts_min = Value::TryTimestamp(kTimestampMinSeconds, 0).Value();
  const Value ts_max =
      Value::TryTimestamp(kTimestampMaxSeconds, 999'999'999).Value();
  const Value iv_lim = Value::Interval(
      IntervalValue{.months = std::numeric_limits<int32_t>::min(),
                    .days = std::numeric_limits<int32_t>::max(),
                    .nanos = std::numeric_limits<int64_t>::min()});
  const auto edge_bin =
      TryDataRow(Row({ts_pre1970, ts_min, ts_max, iv_lim}), {1U});
  ASSERT_TRUE(edge_bin.HasValue()) << edge_bin.GetStatus();
  const auto edge_cells = parse_cells(edge_bin.Value());
  EXPECT_EQ(read_be64(*edge_cells[0], 0),
            ((-1LL - kPgEpochSec) * 1'000'000LL) + 1LL);
  EXPECT_EQ(read_be64(*edge_cells[1], 0),
            (kTimestampMinSeconds - kPgEpochSec) * 1'000'000LL);
  EXPECT_EQ(read_be64(*edge_cells[2], 0),
            ((kTimestampMaxSeconds - kPgEpochSec) * 1'000'000LL) + 999'999LL);
  EXPECT_EQ(read_be64(*edge_cells[3], 0),
            std::numeric_limits<int64_t>::min() / 1'000LL);
  EXPECT_EQ(read_be32(*edge_cells[3], 8), std::numeric_limits<int32_t>::max());
  EXPECT_EQ(read_be32(*edge_cells[3], 12), std::numeric_limits<int32_t>::min());

  // Columnar fast path (non-null kTimestamp/kDatetime/kTime) matches
  // AppendDataRowFromChunk and TryDataRow byte-for-byte, including NULL/const
  // fallback with kInterval.
  DataChunk fixed_chunk;
  fixed_chunk.Initialize(
      {ValueType::kTimestamp, ValueType::kDatetime, ValueType::kTime});
  const Row r0({ts_ns, dt_pre2000, tm_max});
  const Row r1({ts_pre1970, Value::TryDatetime(kPgEpochSec, 0).Value(),
                Value::TryTimeFromNanos(0).Value()});
  fixed_chunk.Append(r0);
  fixed_chunk.Append(r1);
  std::string fast_wire;
  size_t written = 0;
  ASSERT_EQ(
      AppendDataRowsFromChunk(&fast_wire, fixed_chunk, 0, 2, 0, {1U}, &written),
      Status::kSuccess);
  EXPECT_EQ(written, 2U);
  EXPECT_EQ(fast_wire, DataRow(r0, {1U}) + DataRow(r1, {1U}));

  DataChunk mixed_chunk;
  mixed_chunk.Initialize({ValueType::kTimestamp, ValueType::kDatetime,
                          ValueType::kTime, ValueType::kInterval});
  mixed_chunk.Append(row);
  mixed_chunk.Append(Row({Value(), Value(), Value(), Value()}));
  std::string row_wire;
  ASSERT_EQ(AppendDataRowFromChunk(&row_wire, mixed_chunk, 0, {1U}, cols),
            Status::kSuccess);
  EXPECT_EQ(row_wire, bin_frame.Value());
  std::string null_wire;
  ASSERT_EQ(AppendDataRowFromChunk(&null_wire, mixed_chunk, 1, {1U}, cols),
            Status::kSuccess);
  const auto null_cells = parse_cells(null_wire);
  ASSERT_EQ(null_cells.size(), 4U);
  for (const auto& c : null_cells) {
    EXPECT_FALSE(c.has_value());
  }

  // Constant vector path (no prior materialization) in binary & text.
  std::vector<ColumnVector> const_cols(2);
  const_cols[0].SetConstant(ts_ns, 2);
  const_cols[1].SetConstant(iv_neg, 2);
  DataChunk const_chunk;
  const_chunk.AdoptColumns(std::move(const_cols), 2);
  std::string const_wire;
  ASSERT_EQ(AppendDataRowFromChunk(&const_wire, const_chunk, 1, {1U}),
            Status::kSuccess);
  EXPECT_EQ(const_wire, DataRow(Row({ts_ns, iv_neg}), {1U}));

  // Out-of-range interval months/days fail closed with kIsInfinity.
  for (const IntervalValue& bad : {
           IntervalValue{.months =
                             int64_t{std::numeric_limits<int32_t>::max()} + 1},
           IntervalValue{.months =
                             int64_t{std::numeric_limits<int32_t>::min()} - 1},
           IntervalValue{.days =
                             int64_t{std::numeric_limits<int32_t>::max()} + 1},
           IntervalValue{.days =
                             int64_t{std::numeric_limits<int32_t>::min()} - 1},
       }) {
    const auto res = TryDataRow(Row({Value::Interval(bad)}), {1U});
    EXPECT_EQ(res.GetStatus().GetCode(), StatusCode::kIsInfinity);
  }

  // Out-of-range kTime and invalid TimestampValue fail closed with kIsInfinity
  // (mutate scalar storage after construction to bypass Value/ColumnVector
  // construction-time CHECK/assert invariants in Debug builds).
  for (const int64_t bad_ns : {int64_t{-1}, kTimeMaxNanos + 1}) {
    Value bad_tm = Value::TimeFromNanos(0);
    bad_tm.value.int_value = bad_ns;
    EXPECT_EQ(TryDataRow(Row({bad_tm}), {1U}).GetStatus().GetCode(),
              StatusCode::kIsInfinity);
  }
  Value bad_ts = Value::Timestamp({});
  bad_ts.value.timestamp_value.seconds = kTimestampMaxSeconds + 1;
  EXPECT_EQ(TryDataRow(Row({bad_ts}), {1U}).GetStatus().GetCode(),
            StatusCode::kIsInfinity);
}

TEST(PostgresProtocolTest, NativeTemporalBindParameterDecodingAndInference) {
  auto be64 = [](int64_t val) {
    std::string out;
    const auto u = std::bit_cast<uint64_t>(val);
    AppendUint32(&out, static_cast<uint32_t>(u >> 32U));
    AppendUint32(&out, static_cast<uint32_t>(u & 0xFFFFFFFFULL));
    return out;
  };
  auto be_iv = [&](int64_t usec, int32_t days, int32_t months) {
    std::string out = be64(usec);
    AppendUint32(&out, std::bit_cast<uint32_t>(days));
    AppendUint32(&out, std::bit_cast<uint32_t>(months));
    return out;
  };
  constexpr int64_t kMicrosPerDay = 86400LL * 1'000'000LL;
  // 1969-12-31 23:59:59.999999 = -10957 days - 1 usec from 2000-01-01.
  constexpr int64_t kPre1970Usec = (-10957LL * kMicrosPerDay) - 1LL;

  const auto bin = DecodeAndValidateBoundSqlParameters(
      "SELECT $1, $2, $3, $4;",
      {kPgTimestamptzTypeOid, kPgTimestampTypeOid, kPgTimeTypeOid,
       kPgIntervalTypeOid},
      {1U},
      {be64(kPre1970Usec), be64(-1), be64(kMicrosPerDay - 1),
       be_iv(-((4 * 3600LL + 5 * 60 + 6) * 1'000'000LL + 123'456LL), -3, -14)});
  ASSERT_TRUE(bin.HasValue()) << bin.GetStatus();
  ASSERT_EQ(bin.Value().size(), 4U);
  EXPECT_EQ(bin.Value()[0].type, ValueType::kTimestamp);
  EXPECT_EQ(bin.Value()[0].AsString(), "1969-12-31 23:59:59.999999+00");
  EXPECT_EQ(bin.Value()[1].type, ValueType::kDatetime);
  EXPECT_EQ(bin.Value()[1].AsString(), "1999-12-31 23:59:59.999999");
  EXPECT_EQ(bin.Value()[2].type, ValueType::kTime);
  EXPECT_EQ(bin.Value()[2].AsString(), "23:59:59.999999");
  EXPECT_EQ(bin.Value()[3].type, ValueType::kInterval);
  EXPECT_EQ(bin.Value()[3].AsString(), "-1-2 -3 -4:5:6.123456");

  // Binary encode -> decode round-trip for microsecond-aligned values.
  const std::string iv_wire =
      be_iv(-((4 * 3600LL + 5 * 60 + 6) * 1'000'000LL + 123'456LL), -3, -14);
  const auto reencoded = TryDataRow(Row(bin.Value()), {1U});
  ASSERT_TRUE(reencoded.HasValue()) << reencoded.GetStatus();
  ASSERT_EQ(reencoded.Value().size(),
            1U + 4U + 2U + (4U + 8U) * 3U + (4U + 16U));
  EXPECT_EQ(reencoded.Value().substr(11, 8), be64(kPre1970Usec));
  EXPECT_EQ(reencoded.Value().substr(23, 8), be64(-1));
  EXPECT_EQ(reencoded.Value().substr(35, 8), be64(kMicrosPerDay - 1));
  EXPECT_EQ(reencoded.Value().substr(47, 16), iv_wire);

  // Binary infinities, out-of-range values, and wrong byte lengths fail closed.
  const auto ts_ninf = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {kPgTimestamptzTypeOid}, {1U},
      {be64(std::numeric_limits<int64_t>::min())});
  EXPECT_FALSE(ts_ninf.HasValue());
  EXPECT_NE(ts_ninf.GetStatus().GetMessage().find("infinite TIMESTAMP"),
            std::string::npos);
  const auto ts_oor = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {kPgTimestampTypeOid}, {1U},
      {be64(std::numeric_limits<int64_t>::max() - 1)});
  EXPECT_FALSE(ts_oor.HasValue());
  EXPECT_NE(ts_oor.GetStatus().GetMessage().find("out of range"),
            std::string::npos);
  for (const int64_t bad_tm : {int64_t{-1}, kMicrosPerDay}) {
    const auto res = DecodeAndValidateBoundSqlParameters(
        "SELECT $1;", {kPgTimeTypeOid}, {1U}, {be64(bad_tm)});
    EXPECT_FALSE(res.HasValue());
    EXPECT_NE(res.GetStatus().GetMessage().find("out of range"),
              std::string::npos);
  }
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters(
                   "SELECT $1;", {kPgTimeTypeOid}, {1U}, {std::string("1234")})
                   .HasValue());
  for (const std::string& inf_iv : {
           be_iv(std::numeric_limits<int64_t>::max(),
                 std::numeric_limits<int32_t>::max(),
                 std::numeric_limits<int32_t>::max()),
           be_iv(std::numeric_limits<int64_t>::min(),
                 std::numeric_limits<int32_t>::min(),
                 std::numeric_limits<int32_t>::min()),
       }) {
    const auto res = DecodeAndValidateBoundSqlParameters(
        "SELECT $1;", {kPgIntervalTypeOid}, {1U}, {inf_iv});
    EXPECT_FALSE(res.HasValue());
    EXPECT_NE(res.GetStatus().GetMessage().find("infinite INTERVAL"),
              std::string::npos);
  }
  const auto iv_oor = DecodeAndValidateBoundSqlParameters(
      "SELECT $1;", {kPgIntervalTypeOid}, {1U},
      {be_iv((std::numeric_limits<int64_t>::max() / 1'000LL) + 1, 0, 0)});
  EXPECT_FALSE(iv_oor.HasValue());
  EXPECT_NE(iv_oor.GetStatus().GetMessage().find("out of range"),
            std::string::npos);
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters("SELECT $1;",
                                                   {kPgIntervalTypeOid}, {1U},
                                                   {std::string(15, '\0')})
                   .HasValue());

  // Text parameters trim ASCII whitespace and preserve nanosecond precision.
  const auto txt = DecodeAndValidateBoundSqlParameters(
      "SELECT $1, $2, $3, $4;",
      {kPgTimestamptzTypeOid, kPgTimestampTypeOid, kPgTimeTypeOid,
       kPgIntervalTypeOid},
      {0U},
      {" 2026-01-01 05:00:00.123456789+02:00 ", "\t2026-01-02T03:04:05.5 ",
       " 03:04:05.123456789\t", " 1-2 3 4:5:6.789 "});
  ASSERT_TRUE(txt.HasValue()) << txt.GetStatus();
  EXPECT_EQ(txt.Value()[0].type, ValueType::kTimestamp);
  EXPECT_EQ(txt.Value()[0].AsString(), "2026-01-01 03:00:00.123456789+00");
  EXPECT_EQ(txt.Value()[1].type, ValueType::kDatetime);
  EXPECT_EQ(txt.Value()[1].AsString(), "2026-01-02 03:04:05.500");
  EXPECT_EQ(txt.Value()[2].type, ValueType::kTime);
  EXPECT_EQ(txt.Value()[2].AsString(), "03:04:05.123456789");
  EXPECT_EQ(txt.Value()[3].type, ValueType::kInterval);
  EXPECT_EQ(txt.Value()[3].AsString(), "1-2 3 4:5:6.789");

  for (const auto& [oid, bad] :
       std::initializer_list<std::pair<uint32_t, std::string>>{
           {kPgTimestamptzTypeOid, "not-a-ts"},
           {kPgTimestampTypeOid, "03:04:05"},
           {kPgTimeTypeOid, "23:59:60"},
           {kPgIntervalTypeOid, "not-an-interval"},
           {kPgIntervalTypeOid, ""},
           {kPgIntervalTypeOid, " \t "},
       }) {
    const auto res =
        DecodeAndValidateBoundSqlParameters("SELECT $1;", {oid}, {0U}, {bad});
    EXPECT_FALSE(res.HasValue()) << "oid=" << oid << " bad=" << bad;
    EXPECT_NE(res.GetStatus().GetMessage().find("invalid input syntax"),
              std::string::npos);
  }

  // max_output_bytes accounts for the typed SQL literal expansion.
  const std::string expected_iv_sql =
      "SELECT INTERVAL '1-2 3 4:5:6' YEAR TO SECOND;";
  EXPECT_TRUE(DecodeAndValidateBoundSqlParameters(
                  "SELECT $1;", {kPgIntervalTypeOid}, {0U}, {"1-2 3 4:5:6"},
                  expected_iv_sql.size())
                  .HasValue());
  EXPECT_FALSE(DecodeAndValidateBoundSqlParameters(
                   "SELECT $1;", {kPgIntervalTypeOid}, {0U}, {"1-2 3 4:5:6"},
                   expected_iv_sql.size() - 1)
                   .HasValue());

  // Parameter type inference from CAST / :: and typed literals.
  const TableSchemaLookup empty_lookup = [](std::string_view) {
    return std::vector<TableColumnOid>{};
  };
  std::vector<uint32_t> cast_oids;
  InferSqlParameterTypes(
      "SELECT CAST($1 AS TIMESTAMP), CAST($2 AS TIMESTAMPTZ), "
      "CAST($3 AS DATETIME), CAST($4 AS TIME), CAST($5 AS INTERVAL)",
      5, empty_lookup, &cast_oids);
  EXPECT_EQ(cast_oids,
            (std::vector<uint32_t>{kPgTimestamptzTypeOid, kPgTimestamptzTypeOid,
                                   kPgTimestampTypeOid, kPgTimeTypeOid,
                                   kPgIntervalTypeOid}));
  std::vector<uint32_t> lit_oids;
  InferSqlParameterTypes(
      "SELECT $1 = TIMESTAMP '2026-01-01 00:00:00+00', "
      "DATETIME '2026-01-01 00:00:00' = $2, "
      "$3 = TIME '01:02:03', "
      "$4 = INTERVAL '1-0 0 0:0:0' YEAR TO SECOND",
      4, empty_lookup, &lit_oids);
  EXPECT_EQ(lit_oids,
            (std::vector<uint32_t>{kPgTimestamptzTypeOid, kPgTimestampTypeOid,
                                   kPgTimeTypeOid, kPgIntervalTypeOid}));
}

}  // namespace tinylamb::pgwire
