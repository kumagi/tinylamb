/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#include "server/postgres_server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <pthread.h>
// NOLINTNEXTLINE(modernize-deprecated-headers) POSIX sigaction/sigemptyset
#include <signal.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/socket.hpp"
#include "common/random_string.hpp"
#include "common/test_util.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "expression/statement.hpp"
#include "gtest/gtest.h"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "server/postgres_protocol.hpp"
#include "type/row.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

bool SendAll(int fd, const std::string& bytes) {
  size_t offset = 0;
  while (offset < bytes.size()) {
    const ssize_t sent = platform::SendNoSignal(fd, bytes.data() + offset,
                                                bytes.size() - offset);
    if (sent <= 0) {
      return false;
    }
    offset += static_cast<size_t>(sent);
  }
  return true;
}

std::string ReadUntilReady(int fd, int timeout_ms = 5000) {
  std::string result;
  while (true) {
    pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
    if (poll(&descriptor, 1, timeout_ms) <= 0) {
      return {};
    }
    std::array<char, 4096> buffer{};
    const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
    if (received <= 0) {
      return {};
    }
    result.append(buffer.data(), static_cast<size_t>(received));

    size_t cursor = 0;
    while (cursor + 5 <= result.size()) {
      const uint32_t length = pgwire::ReadUint32(result, cursor + 1).Value();
      if (length < 4 || cursor + 1 + length > result.size()) {
        break;
      }
      if (result[cursor] == 'Z') {
        return result;
      }
      cursor += 1 + length;
    }
  }
}

std::string StartupMessage() {
  std::string message;
  pgwire::AppendUint32(&message, 0);
  pgwire::AppendUint32(&message, pgwire::kProtocolVersion30);
  message.append("user\0test\0database\0test\0\0", 25);
  const auto size = static_cast<uint32_t>(message.size());
  message[0] = static_cast<char>((size >> 24U) & 0xffU);
  message[1] = static_cast<char>((size >> 16U) & 0xffU);
  message[2] = static_cast<char>((size >> 8U) & 0xffU);
  message[3] = static_cast<char>(size & 0xffU);
  return message;
}

std::string QueryMessage(const std::string& sql) {
  std::string message(1, 'Q');
  pgwire::AppendUint32(&message, static_cast<uint32_t>(sql.size() + 5));
  message += sql;
  message.push_back('\0');
  return message;
}

// Concatenate the payloads of every ErrorResponse in a captured reply.
// Substrings like "SELECT" contain the letter 'E', so negative assertions
// must walk the frame headers instead of searching raw bytes.
std::string ErrorPayloads(const std::string& bytes) {
  std::string errors;
  size_t cursor = 0;
  while (cursor + 5 <= bytes.size()) {
    const StatusOr<uint32_t> length = pgwire::ReadUint32(bytes, cursor + 1);
    if (!length.HasValue() || length.Value() < 4 ||
        cursor + 1 + length.Value() > bytes.size()) {
      break;
    }
    if (bytes[cursor] == 'E') {
      errors.append(bytes, cursor + 5, length.Value() - 4);
    }
    cursor += 1 + length.Value();
  }
  return errors;
}

// Count ReadyForQuery ('Z') frames by walking wire frames: 'Z' appears in
// data payloads too, so raw substring counts are unreliable.
size_t CountReadyFrames(const std::string& bytes) {
  size_t count = 0;
  size_t cursor = 0;
  while (cursor + 5 <= bytes.size()) {
    const StatusOr<uint32_t> length = pgwire::ReadUint32(bytes, cursor + 1);
    if (!length.HasValue() || length.Value() < 4 ||
        cursor + 1 + length.Value() > bytes.size()) {
      break;
    }
    if (bytes[cursor] == 'Z') {
      ++count;
    }
    cursor += 1 + length.Value();
  }
  return count;
}

int ConnectClient(uint16_t port) {
  const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
  if (client < 0) {
    return -1;
  }
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
      connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
          0 ||
      !SendAll(client, StartupMessage()) || ReadUntilReady(client).empty()) {
    close(client);
    return -1;
  }
  return client;
}

// Requests a clean server shutdown on scope exit. Copy/move are deleted so
// exactly one guard owns the shutdown of a given server instance.
class StopGuard {
 public:
  explicit StopGuard(PostgresServer* server) : server_(server) {}
  ~StopGuard() { server_->RequestStop(); }

  StopGuard(const StopGuard&) = delete;
  StopGuard& operator=(const StopGuard&) = delete;
  StopGuard(StopGuard&&) = delete;
  StopGuard& operator=(StopGuard&&) = delete;

 private:
  PostgresServer* server_;
};

class LateFailureExecutor final : public ExecutorBase {
 public:
  size_t NextBatch(DataChunk* dst, size_t /*max_rows*/) override {
    dst->Reset();
    ++next_calls;
    if (next_calls == 1) {
      dst->Append(Row({Value("Insert Rows"), Value(int64_t{7})}));
      return 1;
    }
    FailWith(StatusError(StatusCode::kRuntimeError, "late executor failure"));
    return 0;
  }

  void Dump(std::ostream& output, int /*indent*/) const override {
    output << "LateFailureExecutor";
  }

  int next_calls{0};
};

TEST(PostgresServerTest, NonSelectCommandDrainRejectsLateFailure) {
  auto executor = std::make_shared<LateFailureExecutor>();
  QueryResult result(executor, StatementType::kInsert, {});
  int64_t affected_rows = 0;
  EXPECT_EQ(DrainCommandResult(result, &affected_rows), Status::kRuntimeError);
  EXPECT_EQ(affected_rows, 7);
  EXPECT_EQ(executor->next_calls, 2);
}

TEST(PostgresServerTest, ExecutesQueriesOverTcpProtocol) {
  const std::string path = "postgres_server_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);

    ASSERT_TRUE(SendAll(client, StartupMessage()));
    const std::string startup = ReadUntilReady(client);
    ASSERT_FALSE(startup.empty());
    EXPECT_NE(startup.find('R'), std::string::npos);
    EXPECT_NE(startup.find('Z'), std::string::npos);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE messages (id INT64, body "
                                     "STRING(32));")));
    const std::string created = ReadUntilReady(client);
    ASSERT_FALSE(created.empty());
    EXPECT_NE(created.find("CREATE TABLE"), std::string::npos);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("INSERT INTO messages VALUES (1, 'hello');")));
    const std::string inserted = ReadUntilReady(client);
    ASSERT_FALSE(inserted.empty());
    EXPECT_NE(inserted.find("INSERT 0 1"), std::string::npos);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT id, body FROM messages WHERE id = 1;")));
    const std::string selected = ReadUntilReady(client);
    ASSERT_FALSE(selected.empty());
    EXPECT_NE(selected.find('T'), std::string::npos);
    EXPECT_NE(selected.find('D'), std::string::npos);
    EXPECT_NE(selected.find("hello"), std::string::npos);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("EXPLAIN SELECT id FROM messages WHERE id = 1;")));
    const std::string explained = ReadUntilReady(client);
    ASSERT_FALSE(explained.empty());
    EXPECT_NE(explained.find("QUERY PLAN"), std::string::npos);
    EXPECT_NE(explained.find("Planning Time:"), std::string::npos);
    EXPECT_NE(explained.find("FullScan"), std::string::npos) << explained;

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ExecutesIndependentReadsConcurrently) {
  const std::string path = "postgres_server_parallel_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(
        SendAll(setup, QueryMessage("CREATE TABLE parallel_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    std::string insert = "INSERT INTO parallel_rows VALUES ";
    for (int64_t value = 1; value <= 200; ++value) {
      if (value != 1) {
        insert += ',';
      }
      insert += '(' + std::to_string(value) + ')';
    }
    insert += ';';
    ASSERT_TRUE(SendAll(setup, QueryMessage(insert)));
    const std::string inserted = ReadUntilReady(setup);
    ASSERT_FALSE(inserted.empty());
    EXPECT_NE(inserted.find("INSERT 0 200"), std::string::npos);
    close(setup);

    std::vector<int> clients;
    clients.reserve(8);
    for (size_t i = 0; i < 8; ++i) {
      const int client = ConnectClient(server.BoundPort());
      ASSERT_GE(client, 0);
      clients.push_back(client);
    }
    for (const int client : clients) {
      ASSERT_TRUE(
          SendAll(client, QueryMessage("SELECT SUM(id) FROM parallel_rows;")));
    }
    for (const int client : clients) {
      const std::string response = ReadUntilReady(client);
      ASSERT_FALSE(response.empty());
      EXPECT_NE(response.find("20100"), std::string::npos);
      close(client);
    }
    EXPECT_GE(server.PeakConcurrentReadQueries(), 2U);
    EXPECT_EQ(server.ReadWorkerCount(), 4U);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, TransactionsOverTcpProtocol) {
  const std::string path = "postgres_server_txn_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- create a table
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE txns (id INT64, body STRING(32));")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    // Act -- open a transaction, insert, and roll back
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO txns VALUES (1, 'a');")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find("ROLLBACK"), std::string::npos);

    // Assert -- the rolled-back row is invisible
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM txns;")));
    const std::string after_rollback = ReadUntilReady(client);
    EXPECT_NE(after_rollback.find('T'), std::string::npos);
    EXPECT_NE(after_rollback.find("SELECT 0"), std::string::npos);
    EXPECT_EQ(after_rollback.find('D'), std::string::npos);

    // Act -- open a transaction, insert, and commit
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO txns VALUES (2, 'b');")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    EXPECT_NE(ReadUntilReady(client).find("COMMIT"), std::string::npos);

    // Assert -- the committed row is visible
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id, body FROM txns;")));
    const std::string after_commit = ReadUntilReady(client);
    EXPECT_NE(after_commit.find("SELECT 1"), std::string::npos);
    EXPECT_NE(after_commit.find('D'), std::string::npos);
    EXPECT_NE(after_commit.find('2'), std::string::npos);

    // Act -- a SET command is accepted as a no-op
    ASSERT_TRUE(SendAll(client, QueryMessage("SET search_path TO public;")));
    EXPECT_NE(ReadUntilReady(client).find("SET"), std::string::npos);

    // Act -- UPDATE and DELETE produce their command tags
    ASSERT_TRUE(
        SendAll(client, QueryMessage("UPDATE txns SET id = 3 WHERE id = 2;")));
    EXPECT_NE(ReadUntilReady(client).find("UPDATE 1"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("DELETE FROM txns;")));
    EXPECT_NE(ReadUntilReady(client).find("DELETE 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, SingleMessageImplicitBlockRollsBackWithControl) {
  const std::string path =
      "postgres_server_implicit_txn_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    ASSERT_TRUE(SendAll(
        client, QueryMessage(
                    "CREATE TABLE implicit_txn (id INT64, body STRING(32));")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    // Act -- UPDATE followed by ROLLBACK in ONE Query message: PostgreSQL
    // runs the statement inside an implicit block that the ROLLBACK undoes
    // (the legacy per-statement commit made this a silent no-op).
    ASSERT_TRUE(SendAll(client, QueryMessage("INSERT INTO implicit_txn VALUES "
                                             "(1, 'keep');"
                                             "UPDATE implicit_txn SET body = "
                                             "'lost' WHERE id = 1;"
                                             "ROLLBACK;")));
    const std::string rollback_reply = ReadUntilReady(client);
    EXPECT_NE(rollback_reply.find("INSERT 0 1"), std::string::npos);
    EXPECT_NE(rollback_reply.find("UPDATE 1"), std::string::npos);
    EXPECT_NE(rollback_reply.find("ROLLBACK"), std::string::npos);

    // Assert -- the WHOLE implicit block is undone (PostgreSQL treats the
    // single Query message as one implicit transaction), so neither the
    // INSERT nor the UPDATE survived.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id, body FROM implicit_txn;")));
    const std::string after_rollback = ReadUntilReady(client);
    EXPECT_NE(after_rollback.find("SELECT 0"), std::string::npos);
    EXPECT_EQ(after_rollback.find("keep"), std::string::npos);
    EXPECT_EQ(after_rollback.find("lost"), std::string::npos);

    // Act -- INSERT followed by COMMIT in one message persists the row
    ASSERT_TRUE(SendAll(client, QueryMessage("INSERT INTO implicit_txn VALUES "
                                             "(2, 'kept');"
                                             "COMMIT;")));
    const std::string commit_reply = ReadUntilReady(client);
    EXPECT_NE(commit_reply.find("INSERT 0 1"), std::string::npos);
    EXPECT_NE(commit_reply.find("COMMIT"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id, body FROM implicit_txn;")));
    const std::string after_commit = ReadUntilReady(client);
    EXPECT_NE(after_commit.find("kept"), std::string::npos);

    // Act -- BEGIN adopts the implicit block: statements before BEGIN and
    // after it share one transaction that ROLLBACK undoes.
    ASSERT_TRUE(SendAll(client, QueryMessage("UPDATE implicit_txn SET body = "
                                             "'gone' WHERE id = 1;"
                                             "BEGIN;"
                                             "UPDATE implicit_txn SET body = "
                                             "'also-gone' WHERE id = 2;"
                                             "ROLLBACK;")));
    const std::string begin_rollback = ReadUntilReady(client);
    EXPECT_NE(begin_rollback.find("BEGIN"), std::string::npos);
    EXPECT_NE(begin_rollback.find("ROLLBACK"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id, body FROM implicit_txn;")));
    const std::string after_begin_rollback = ReadUntilReady(client);
    EXPECT_NE(after_begin_rollback.find("kept"), std::string::npos);
    EXPECT_EQ(after_begin_rollback.find("gone"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ServerProtocolErrorResponses) {
  const std::string path = "postgres_server_errors_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- send an unsupported frontend message type followed by Sync;
    // the error is answered immediately but ReadyForQuery is owed by Sync
    // (one Sync must close with exactly one RFQ).
    ASSERT_TRUE(SendAll(
        client, std::string("F\0\0\0\4", 5) + std::string("S\0\0\0\4", 5)));
    const std::string unsupported = ReadUntilReady(client);
    // Assert -- the server replies with an error and a ReadyForQuery
    EXPECT_NE(unsupported.find('E'), std::string::npos);
    EXPECT_NE(unsupported.find('Z'), std::string::npos);
    EXPECT_NE(unsupported.find("not supported"), std::string::npos);

    // Positions refer to the full Query message, including earlier SQL,
    // UTF-8 characters, CRLFs and leading whitespace removed by the splitter.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT '雪';\r\n \tSELECT\n\t)")));
    const std::string multiline = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(multiline.find(std::string("P24\0", 4)), std::string::npos)
        << multiline;

    // EXPLAIN sends only its wrapped query to the parser.
    ASSERT_TRUE(SendAll(client, QueryMessage(" \tEXPLAIN SELECT '雪', )")));
    const std::string explain = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(explain.find(std::string("P23\0", 4)), std::string::npos)
        << explain;

    // Act -- send a simple query whose payload lacks the terminating NUL
    ASSERT_TRUE(SendAll(client, std::string("Q\0\0\0\7", 5) + "SEL"));
    const std::string unterminated = ReadUntilReady(client);
    EXPECT_NE(unterminated.find('E'), std::string::npos);
    EXPECT_NE(unterminated.find("unterminated"), std::string::npos);

    // Act -- send a message with an implausible length (< 4)
    ASSERT_TRUE(SendAll(client, std::string("Q\0\0\0\3", 5)));
    // Assert -- the server reports the invalid length and closes the client
    // without a ReadyForQuery
    std::string response;
    while (true) {
      pollfd descriptor{.fd = client, .events = POLLIN, .revents = 0};
      if (poll(&descriptor, 1, 5000) <= 0) {
        break;
      }
      std::array<char, 4096> buffer{};
      const ssize_t received = recv(client, buffer.data(), buffer.size(), 0);
      if (received <= 0) {
        break;
      }
      response.append(buffer.data(), static_cast<size_t>(received));
    }
    EXPECT_NE(response.find('E'), std::string::npos);
    EXPECT_NE(response.find("invalid frontend message length"),
              std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ReadWorkerReportsPrepareErrors) {
  const std::string path = "postgres_server_readerr_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- a read-only statement that fails to prepare (unknown table) is
    // routed to a read worker
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT * FROM does_not_exist;")));
    const std::string response = ReadUntilReady(client);
    // Assert -- the worker returns an ErrorResponse plus ReadyForQuery
    EXPECT_NE(response.find('E'), std::string::npos);
    EXPECT_NE(response.find('Z'), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, EmptyQueryResponseOverTcp) {
  const std::string path = "postgres_server_empty_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- send a query that contains only whitespace and semicolons
    ASSERT_TRUE(SendAll(client, QueryMessage("   ; ;  ")));
    const std::string response = ReadUntilReady(client);
    // Assert -- the server answers with an EmptyQueryResponse ('I') message
    EXPECT_NE(response.find('I'), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, StartupPacketVariants) {
  const std::string path = "postgres_server_startup_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    auto ConnectRaw = [&]() {
      const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (client < 0) {
        return -1;
      }
      sockaddr_in address{};
      address.sin_family = AF_INET;
      address.sin_port = htons(server.BoundPort());
      if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
          connect(client, reinterpret_cast<sockaddr*>(&address),
                  sizeof(address)) != 0) {
        close(client);
        return -1;
      }
      return client;
    };
    auto MakeStartup = [](uint32_t version, const std::string& body) {
      std::string packet;
      pgwire::AppendUint32(&packet, 0);
      pgwire::AppendUint32(&packet, version);
      packet.append(body);
      const auto size = static_cast<uint32_t>(packet.size());
      packet[0] = static_cast<char>((size >> 24U) & 0xffU);
      packet[1] = static_cast<char>((size >> 16U) & 0xffU);
      packet[2] = static_cast<char>((size >> 8U) & 0xffU);
      packet[3] = static_cast<char>(size & 0xffU);
      return packet;
    };
    auto ReadAll = [](int fd) {
      std::string result;
      while (true) {
        pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
        if (poll(&descriptor, 1, 5000) <= 0) {
          break;
        }
        std::array<char, 4096> buffer{};
        const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
        if (received <= 0) {
          break;
        }
        result.append(buffer.data(), static_cast<size_t>(received));
      }
      return result;
    };

    // Act -- an SSLRequest is declined with a bare 'N' byte, then the same
    // connection may complete a normal startup.
    {
      const int client = ConnectRaw();
      ASSERT_GE(client, 0);
      std::string ssl_request;
      pgwire::AppendUint32(&ssl_request, 8);
      pgwire::AppendUint32(&ssl_request, pgwire::kSSLRequestCode);
      ASSERT_TRUE(SendAll(client, ssl_request));
      std::array<char, 4> ssl_reply{};
      const ssize_t received =
          recv(client, ssl_reply.data(), ssl_reply.size(), 0);
      ASSERT_EQ(received, 1);
      EXPECT_EQ(ssl_reply[0], 'N');
      ASSERT_TRUE(SendAll(client, StartupMessage()));
      const std::string startup = ReadUntilReady(client);
      EXPECT_NE(startup.find('R'), std::string::npos);
      EXPECT_NE(startup.find('Z'), std::string::npos);
      close(client);
    }

    // Act -- a CancelRequest on a fresh connection is acknowledged by closing
    // the socket without sending any message.
    {
      const int client = ConnectRaw();
      ASSERT_GE(client, 0);
      std::string cancel_request;
      pgwire::AppendUint32(&cancel_request, 16);
      pgwire::AppendUint32(&cancel_request, pgwire::kCancelRequestCode);
      pgwire::AppendUint32(&cancel_request, 1234);
      pgwire::AppendUint32(&cancel_request, 5678);
      ASSERT_TRUE(SendAll(client, cancel_request));
      EXPECT_TRUE(ReadAll(client).empty());
      close(client);
    }

    // Act -- an unsupported protocol version is rejected with SQLSTATE 0A000.
    {
      const int client = ConnectRaw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(SendAll(
          client,
          MakeStartup(0x00040000U,
                      std::string("user\0test\0database\0test\0\0", 25))));
      const std::string reply = ReadAll(client);
      EXPECT_NE(reply.find('E'), std::string::npos);
      EXPECT_NE(reply.find("only PostgreSQL protocol v3 is supported"),
                std::string::npos);
      close(client);
    }

    // Act -- a startup without a user parameter is rejected with 28000.
    {
      const int client = ConnectRaw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(
          SendAll(client, MakeStartup(pgwire::kProtocolVersion30,
                                      std::string("database\0test\0\0", 15))));
      const std::string reply = ReadAll(client);
      EXPECT_NE(reply.find('E'), std::string::npos);
      EXPECT_NE(reply.find("startup packet must include a user"),
                std::string::npos);
      close(client);
    }

    // Act -- a protocol 3.1 startup carrying _pq_ parameters negotiates them.
    {
      const int client = ConnectRaw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(SendAll(
          client,
          MakeStartup(0x00030001U,
                      std::string("user\0test\0_pq_.foo\0bar\0\0", 24))));
      const std::string reply = ReadUntilReady(client);
      EXPECT_NE(reply.find('v'), std::string::npos);
      EXPECT_NE(reply.find("_pq_.foo"), std::string::npos);
      EXPECT_NE(reply.find('Z'), std::string::npos);
      close(client);
    }

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, TransactionAbortErrorState) {
  const std::string path = "postgres_server_abort_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE abort_state (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO abort_state VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- a failing statement inside the transaction aborts it ('E' status).
    ASSERT_TRUE(SendAll(client, QueryMessage("THIS IS NOT VALID SQL;")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find('E'), std::string::npos);
    EXPECT_NE(failed.find("42601"), std::string::npos);
    EXPECT_NE(failed.find(std::string("Z\0\0\0\5E", 6)), std::string::npos);

    // Act -- a subsequent statement is rejected while the state is aborted.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1;")));
    const std::string aborted = ReadUntilReady(client);
    EXPECT_NE(aborted.find('E'), std::string::npos);
    EXPECT_NE(aborted.find("current transaction is aborted, commands ignored "
                           "until end of transaction block"),
              std::string::npos);

    // T1129/T1697: a BEGIN in the aborted state is NOT the 25P02 rejection
    // path any more -- PostgreSQL answers a NOTICE (25001) plus the BEGIN
    // tag and keeps the aborted state. The generic rejection wording stays
    // pinned through the SELECT above.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    const std::string begin_notice = ReadUntilReady(client);
    EXPECT_NE(begin_notice.find("there is already a transaction in progress"),
              std::string::npos);
    EXPECT_NE(begin_notice.find("25001"), std::string::npos);
    EXPECT_EQ(begin_notice.find("25P02"), std::string::npos);
    EXPECT_EQ(begin_notice.find("issue ROLLBACK"), std::string::npos);
    // The block stays aborted: the next real command still gets 25P02.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 2;")));
    EXPECT_NE(ReadUntilReady(client).find("25P02"), std::string::npos);

    // Act -- COMMIT in the aborted state rolls back and clears the status.
    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    const std::string committed = ReadUntilReady(client);
    EXPECT_NE(committed.find("ROLLBACK"), std::string::npos);
    EXPECT_NE(committed.find(std::string("Z\0\0\0\5I", 6)), std::string::npos);

    // Assert -- the session is usable again after the rollback.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM abort_state;")));
    const std::string again = ReadUntilReady(client);
    EXPECT_NE(again.find("SELECT 0"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, OversizedMessageLimit) {
  const std::string path = "postgres_server_limit_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.max_message_bytes = 1024;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- send a simple query whose payload far exceeds the limit
    const std::string long_sql =
        "SELECT * FROM long_table WHERE id = " + std::string(8192, '1');
    ASSERT_TRUE(SendAll(client, QueryMessage(long_sql)));
    std::string reply;
    while (true) {
      pollfd descriptor{.fd = client, .events = POLLIN, .revents = 0};
      if (poll(&descriptor, 1, 5000) <= 0) {
        break;
      }
      std::array<char, 4096> buffer{};
      const ssize_t received = recv(client, buffer.data(), buffer.size(), 0);
      if (received <= 0) {
        break;
      }
      reply.append(buffer.data(), static_cast<size_t>(received));
    }
    EXPECT_NE(reply.find('E'), std::string::npos);
    EXPECT_NE(reply.find("exceeds server limit"), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, SyncAndFlushMessages) {
  const std::string path = "postgres_server_sync_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE sync_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO sync_rows VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- a Sync message elicits an immediate ReadyForQuery
    ASSERT_TRUE(SendAll(client, std::string("S\0\0\0\4", 5)));
    const std::string synced = ReadUntilReady(client);
    EXPECT_NE(synced.find('Z'), std::string::npos);

    // Act -- a Flush message produces no reply but later queries still run
    ASSERT_TRUE(SendAll(client, std::string("H\0\0\0\4", 5)));
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM sync_rows;")));
    const std::string flushed = ReadUntilReady(client);
    EXPECT_NE(flushed.find("SELECT 1"), std::string::npos);
    EXPECT_NE(flushed.find('Z'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ViewCommandTagsOverTcp) {
  const std::string path = "postgres_server_view_tag_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};
    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    for (const auto& [sql, tag] :
         std::vector<std::pair<std::string, std::string>>{
             {"CREATE VIEW protocol_view AS SELECT 1 AS id", "CREATE VIEW"},
             {"DROP VIEW protocol_view", "DROP VIEW"}}) {
      ASSERT_TRUE(SendAll(client, QueryMessage(sql)));
      const std::string response = ReadUntilReady(client);
      EXPECT_NE(response.find(tag), std::string::npos) << sql;
    }
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database = Database::Create(path).MoveValue();
  database->DeleteAll();
}

TEST(PostgresServerTest, DropTableCommandTagOverTcp) {
  const std::string path = "postgres_server_drop_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE drop_me (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO drop_me VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- drop the table; the command tag must be reported to the client
    ASSERT_TRUE(SendAll(client, QueryMessage("DROP TABLE drop_me;")));
    const std::string dropped = ReadUntilReady(client);
    EXPECT_NE(dropped.find("DROP TABLE"), std::string::npos);
    EXPECT_NE(dropped.find('Z'), std::string::npos);

    // Act -- querying the dropped table now fails
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT * FROM drop_me;")));
    const std::string after = ReadUntilReady(client);
    EXPECT_NE(after.find('E'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, SelectInsideExplicitTransaction) {
  const std::string path = "postgres_server_txnselect_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE txn_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO txn_rows VALUES (7);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- a SELECT inside a transaction goes through the main statement
    // executor rather than a read worker
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM txn_rows;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find('T'), std::string::npos);
    EXPECT_NE(selected.find('D'), std::string::npos);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    EXPECT_NE(ReadUntilReady(client).find("COMMIT"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, InvalidStartupPacketLength) {
  const std::string path = "postgres_server_startuplen_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);

    // Act -- a startup packet whose declared length is below the 8-byte
    // minimum is rejected before any parsing
    ASSERT_TRUE(SendAll(client, std::string("\0\0\0\4", 4)));
    std::string reply;
    while (true) {
      pollfd descriptor{.fd = client, .events = POLLIN, .revents = 0};
      if (poll(&descriptor, 1, 5000) <= 0) {
        break;
      }
      std::array<char, 4096> buffer{};
      const ssize_t received = recv(client, buffer.data(), buffer.size(), 0);
      if (received <= 0) {
        break;
      }
      reply.append(buffer.data(), static_cast<size_t>(received));
    }
    // Assert -- the server reports the invalid packet and drops the client
    EXPECT_NE(reply.find('E'), std::string::npos);
    EXPECT_NE(reply.find("invalid startup packet"), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, MalformedStartupPacketWithoutTerminator) {
  const std::string path = "postgres_server_startuperr_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);

    // Act -- a startup packet with a well-formed length but no double-NUL
    // terminator fails to parse
    std::string packet;
    pgwire::AppendUint32(&packet, 0);
    pgwire::AppendUint32(&packet, pgwire::kProtocolVersion30);
    packet.append(std::string("user\0test\0", 10));
    const auto size = static_cast<uint32_t>(packet.size());
    packet[0] = static_cast<char>((size >> 24U) & 0xffU);
    packet[1] = static_cast<char>((size >> 16U) & 0xffU);
    packet[2] = static_cast<char>((size >> 8U) & 0xffU);
    packet[3] = static_cast<char>(size & 0xffU);
    ASSERT_TRUE(SendAll(client, packet));
    std::string reply;
    while (true) {
      pollfd descriptor{.fd = client, .events = POLLIN, .revents = 0};
      if (poll(&descriptor, 1, 5000) <= 0) {
        break;
      }
      std::array<char, 4096> buffer{};
      const ssize_t received = recv(client, buffer.data(), buffer.size(), 0);
      if (received <= 0) {
        break;
      }
      reply.append(buffer.data(), static_cast<size_t>(received));
    }
    // Assert -- the parse failure surfaces as an 08P01 protocol error
    EXPECT_NE(reply.find('E'), std::string::npos);
    EXPECT_NE(reply.find("terminator"), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ServerDestructorClosesLiveClients) {
  const std::string path = "postgres_server_dtor_test-" + RandomString();
  int client = -1;
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    // Act -- a client completes startup but is never closed by the test;
    // the server is stopped and destroyed while the client is still connected
    client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  // Assert -- the destructor closed the still-registered client socket
  // (the server reaches the connection and the peer observes EOF).
  ASSERT_GE(client, 0);
  // POLLIN only proves the socket is readable; the peer may have queued reply
  // bytes before closing, so drain until recv reports the EOF itself (0)
  // instead of treating the first chunk as the whole story.
  ssize_t received = -1;
  for (int attempt = 0; attempt < 8; ++attempt) {
    pollfd descriptor{.fd = client, .events = POLLIN, .revents = 0};
    if (poll(&descriptor, 1, 5000) <= 0) {
      break;
    }
    std::array<char, 4096> buffer{};
    received = recv(client, buffer.data(), buffer.size(), 0);
    if (received <= 0) {
      break;
    }
  }
  close(client);
  ASSERT_NE(received, -1);
  EXPECT_EQ(received, 0);
  {
    auto database_holder = Database::Create(path).MoveValue();
    CHECK(database_holder != nullptr);
    Database& database = *database_holder;
    database.DeleteAll();
  }
}

TEST(PostgresServerTest, ListenFailsWhenPortAlreadyInUse) {
  const std::string path = "postgres_server_bindfail_test-" + RandomString();
  const int conflict = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
  ASSERT_GE(conflict, 0);
  const int enabled = 1;
  setsockopt(conflict, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled));
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(0);
  ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
  ASSERT_EQ(
      bind(conflict, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
      0);
  ASSERT_EQ(listen(conflict, 1), 0);
  sockaddr_in bound{};
  socklen_t bound_size = sizeof(bound);
  ASSERT_EQ(
      getsockname(conflict, reinterpret_cast<sockaddr*>(&bound), &bound_size),
      0);

  {
    PostgresServerOptions options;
    options.listen_address = "127.0.0.1";
    options.port = ntohs(bound.sin_port);
    PostgresServer server(path, options);
    std::string listen_error;
    // Act -- binding the same address:port must fail cleanly
    EXPECT_FALSE(server.Listen(&listen_error)) << listen_error;
    // Assert -- the error names the bind step
    EXPECT_NE(listen_error.find("could not bind"), std::string::npos);
  }

  close(conflict);
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ListenOnIpv6Loopback) {
  const std::string path = "postgres_server_ipv6_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.listen_address = "::1";
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    // Act -- bind to the IPv6 loopback (skips when IPv6 is unavailable)
    if (!server.Listen(&listen_error)) {
      GTEST_SKIP() << listen_error;
    }
    EXPECT_NE(server.BoundPort(), 0);
    server.RequestStop();
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, FailedAutomaticTransactionRecoversSession) {
  const std::string path = "postgres_server_autotxn_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- a non-read-only statement that fails to prepare aborts its
    // automatic transaction and reports an error plus ReadyForQuery
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO missing_table VALUES (1);")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find('E'), std::string::npos);
    EXPECT_NE(failed.find('Z'), std::string::npos);

    // Assert -- the session is usable again afterwards
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE ok_now (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ListenFailsOnUnresolvableListenAddress) {
  const std::string path = "postgres_server_badaddr_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.listen_address = "256.256.256.256";
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    // Act -- name resolution for the invalid address must fail up front
    EXPECT_FALSE(server.Listen(&listen_error));
    // Assert -- the error names the getaddrinfo step
    EXPECT_NE(listen_error.find("getaddrinfo"), std::string::npos);
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, StartTransactionAndEndAliases) {
  const std::string path = "postgres_server_alias_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE alias_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    // Act -- START TRANSACTION is treated as BEGIN
    ASSERT_TRUE(SendAll(client, QueryMessage("START TRANSACTION;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO alias_rows VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- END is treated as COMMIT
    ASSERT_TRUE(SendAll(client, QueryMessage("END;")));
    EXPECT_NE(ReadUntilReady(client).find("COMMIT"), std::string::npos);

    // Assert -- the committed row is visible
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM alias_rows;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);

    // Act -- BEGIN while already inside a transaction still reports BEGIN
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find("ROLLBACK"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// Multi-statement simple query: exercises sequential DDL/DML/SELECT in one
// message.
TEST(PostgresServerTest, MultiStatementSimpleQueryMessage) {
  const std::string path = "postgres_server_multistmt_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE multi_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    // Act -- a mixed write + read message runs every statement in order
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO multi_rows VALUES (1); "
                                     "SELECT id FROM multi_rows;")));
    const std::string mixed = ReadUntilReady(client);
    EXPECT_NE(mixed.find("INSERT 0 1"), std::string::npos);
    EXPECT_NE(mixed.find("SELECT 1"), std::string::npos);
    EXPECT_NE(mixed.find('Z'), std::string::npos);

    // Act -- an all-read-only multi-statement message uses a read worker
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM multi_rows; "
                                             "SELECT id FROM multi_rows;")));
    const std::string read_only = ReadUntilReady(client);
    EXPECT_NE(read_only.find("SELECT 1"), std::string::npos);
    EXPECT_NE(read_only.find('Z'), std::string::npos);

    // Act -- a multi-statement message with a failing statement stops the
    // remaining statements from executing
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO missing_table VALUES (1); "
                                     "INSERT INTO multi_rows VALUES (2);")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find('E'), std::string::npos);
    EXPECT_EQ(failed.find("INSERT 0 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// §7.3: all statements of one Query message form a single implicit
// transaction -- a failing statement must roll back the successful ones.
TEST(PostgresServerTest, MultiStatementImplicitTransactionIsAtomic) {
  const std::string path = "postgres_server_atomic_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE atomic_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    // Act -- the first INSERT succeeds and reports its tag, then the second
    // statement fails; the whole implicit transaction must roll back.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO atomic_rows VALUES (1); "
                                     "INSERT INTO missing_table VALUES (2);")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find("ERROR"), std::string::npos);

    // Assert -- nothing from the failed message is durable.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM atomic_rows;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find("SELECT 0"), std::string::npos);
    EXPECT_EQ(selected.find('D'), std::string::npos);

    // Act -- a fully successful multi-statement message commits everything.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO atomic_rows VALUES (10); "
                                     "INSERT INTO atomic_rows VALUES (20);")));
    const std::string committed = ReadUntilReady(client);
    EXPECT_EQ(committed.find("ERROR"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT COUNT(*) FROM atomic_rows;")));
    const std::string counted = ReadUntilReady(client);
    EXPECT_NE(counted.find("SELECT 1"), std::string::npos);
    EXPECT_NE(counted.find('2'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ReadCompletionAfterClientCloseIsIgnored) {
  const std::string path = "postgres_server_stale_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 1;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(
        SendAll(setup, QueryMessage("CREATE TABLE stale_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    for (int64_t batch = 0; batch < 3; ++batch) {
      std::string insert = "INSERT INTO stale_rows VALUES ";
      for (int64_t offset = 0; offset < 10000; ++offset) {
        if (offset != 0) {
          insert += ',';
        }
        const int64_t value = (batch * 10000) + offset + 1;
        insert += "(" + std::to_string(value) + ")";
      }
      insert += ';';
      ASSERT_TRUE(SendAll(setup, QueryMessage(insert)));
      ASSERT_FALSE(ReadUntilReady(setup).empty());
    }
    close(setup);

    // Act -- client A occupies the single read worker with an expensive sort
    // of the whole table, so client B's read is queued behind it. B
    // disconnects immediately; its completion can only arrive after the
    // close has been processed, so the server must drop the stale completion
    // without crashing or hanging.
    const int client_a = ConnectClient(server.BoundPort());
    ASSERT_GE(client_a, 0);
    ASSERT_TRUE(
        SendAll(client_a, QueryMessage("SELECT * FROM stale_rows ORDER BY id "
                                       "DESC;")));
    const int client_b = ConnectClient(server.BoundPort());
    ASSERT_GE(client_b, 0);
    ASSERT_TRUE(SendAll(client_b, QueryMessage("SELECT * FROM stale_rows;")));
    close(client_b);

    EXPECT_NE(ReadUntilReady(client_a).find("SELECT 30000"), std::string::npos);
    close(client_a);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, QueueAppendsAfterPartialWrite) {
  const std::string path = "postgres_server_queue_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    // Connect with a tiny receive window so the server cannot write a large
    // reply in one pass and must keep output pending.
    auto ConnectSmallWindow = [&]() {
      const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (client < 0) {
        return -1;
      }
      const int receive_buffer = 4096;
      setsockopt(client, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
                 sizeof(receive_buffer));
      sockaddr_in address{};
      address.sin_family = AF_INET;
      address.sin_port = htons(server.BoundPort());
      if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
          connect(client, reinterpret_cast<sockaddr*>(&address),
                  sizeof(address)) != 0 ||
          !SendAll(client, StartupMessage()) ||
          ReadUntilReady(client).empty()) {
        close(client);
        return -1;
      }
      return client;
    };

    const int client = ConnectSmallWindow();
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE queue_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    for (int64_t batch = 0; batch < 5; ++batch) {
      std::string insert = "INSERT INTO queue_rows VALUES ";
      for (int64_t offset = 0; offset < 10000; ++offset) {
        if (offset != 0) {
          insert += ',';
        }
        const int64_t value = (batch * 10000) + offset + 1;
        insert += "(" + std::to_string(value) + ")";
      }
      insert += ';';
      ASSERT_TRUE(SendAll(client, QueryMessage(insert)));
      ASSERT_FALSE(ReadUntilReady(client).empty());
    }

    // Act -- inside a transaction a wide projection of the table runs
    // synchronously. Its reply (about 18 MB) exceeds the server's send
    // buffer, so the write stalls part-way and the next message is processed
    // while earlier output is still pending and must be prepended.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    std::string projection = "SELECT id, id + 1";
    for (int column = 2; column < 40; ++column) {
      projection += ", id + " + std::to_string(column);
    }
    projection += " FROM queue_rows;";
    ASSERT_TRUE(SendAll(client, QueryMessage(projection)));
    // Wait until the server has begun writing the large reply: the client's
    // tiny receive window then stalls the write part-way through the response.
    {
      // Sanitizer builds on loaded CI runners can spend over a minute
      // computing the projection before the first reply byte moves; a fixed
      // window here gave up (and pipelined the COUNT below) far too early.
      const auto first_byte_deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(60);
      while (std::chrono::steady_clock::now() < first_byte_deadline) {
        struct pollfd ready{.fd = client, .events = POLLIN, .revents = 0};
        if (poll(&ready, 1, 100) > 0 && (ready.revents & POLLIN) != 0) {
          break;
        }
      }
    }
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT COUNT(*) FROM queue_rows;")));

    auto ReadUntil = [](int fd, const std::string& needle) {
      std::string result;
      // Sanitizer builds serialize the 18 MB projection slowly enough to
      // open minute-long no-data windows on loaded CI runners; a fixed 30 s
      // gap there aborted the read before the queued replies arrived even
      // though the server was still flushing. A generous overall deadline
      // keeps the queueing assertions, not the machine speed, under test.
      const auto deadline =
          std::chrono::steady_clock::now() + std::chrono::seconds(180);
      while (result.find(needle) == std::string::npos &&
             std::chrono::steady_clock::now() < deadline) {
        pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
        if (poll(&descriptor, 1, 30000) <= 0) {
          continue;
        }
        std::array<char, 4096> buffer{};
        const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
        if (received <= 0) {
          break;
        }
        result.append(buffer.data(), static_cast<size_t>(received));
      }
      return result;
    };
    const std::string response = ReadUntil(client, "SELECT 1");
    EXPECT_NE(response.find("SELECT 50000"), std::string::npos);
    EXPECT_NE(response.find("SELECT 1"), std::string::npos);
    EXPECT_NE(response.find('Z'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, DropAndRecreateTableOverTcp) {
  const std::string path = "postgres_server_recreate_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE cycle_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO cycle_rows VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- drop the table, verify it is gone, then recreate it under the
    // same name with a different shape.
    ASSERT_TRUE(SendAll(client, QueryMessage("DROP TABLE cycle_rows;")));
    const std::string dropped = ReadUntilReady(client);
    EXPECT_NE(dropped.find("DROP TABLE"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT * FROM cycle_rows;")));
    EXPECT_NE(ReadUntilReady(client).find('E'), std::string::npos);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE cycle_rows (id INT64, body "
                                     "STRING(16));")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(SendAll(
        client, QueryMessage("INSERT INTO cycle_rows VALUES (2, 'two');")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id, body FROM cycle_rows;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);
    EXPECT_NE(selected.find("two"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ConcurrentWriteTransactionsOverTcp) {
  const std::string path = "postgres_server_concurrent_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(
        SendAll(setup, QueryMessage("CREATE TABLE conc_writes (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    close(setup);

    // Act -- four sessions each hold an open write transaction at the same
    // time and commit after all of them have inserted.
    std::vector<int> clients;
    clients.reserve(4);
    for (size_t i = 0; i < 4; ++i) {
      const int client = ConnectClient(server.BoundPort());
      ASSERT_GE(client, 0);
      clients.push_back(client);
    }
    for (size_t i = 0; i < clients.size(); ++i) {
      const std::string value = std::to_string(i + 1);
      ASSERT_TRUE(SendAll(clients[i], QueryMessage("BEGIN;")));
      EXPECT_NE(ReadUntilReady(clients[i]).find("BEGIN"), std::string::npos);
      ASSERT_TRUE(SendAll(clients[i], QueryMessage("INSERT INTO conc_writes "
                                                   "VALUES (" +
                                                   value + ");")));
      EXPECT_NE(ReadUntilReady(clients[i]).find("INSERT 0 1"),
                std::string::npos);
    }
    for (const int client : clients) {
      ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
      EXPECT_NE(ReadUntilReady(client).find("COMMIT"), std::string::npos);
      close(client);
    }

    // Assert -- every transaction committed and all rows are visible.
    const int verify = ConnectClient(server.BoundPort());
    ASSERT_GE(verify, 0);
    ASSERT_TRUE(SendAll(verify, QueryMessage("SELECT COUNT(*) FROM "
                                             "conc_writes;")));
    const std::string counted = ReadUntilReady(verify);
    EXPECT_NE(counted.find("SELECT 1"), std::string::npos);
    EXPECT_NE(counted.find('4'), std::string::npos);
    close(verify);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// PostgresServer enables NoWait deadlock policy so a bounded worker pool (or
// the event loop when read_worker_threads == 0) cannot fill with writers
// waiting for another session's write intent while the holder's COMMIT is
// queued behind them. The conflicting statement must fail at once instead of
// stalling for the 5 s write-intent wait cap, and the holder must commit
// normally.
TEST(PostgresServerTest, RowConflictFailsFastInsteadOfStallingTheLoop) {
  const std::string path = "postgres_server_conflict_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int holder = ConnectClient(server.BoundPort());
    const int waiter = ConnectClient(server.BoundPort());
    ASSERT_GE(holder, 0);
    ASSERT_GE(waiter, 0);
    ASSERT_TRUE(SendAll(
        holder, QueryMessage("CREATE TABLE hot (id INT64 PRIMARY KEY, v "
                             "INT64);")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(
        SendAll(holder, QueryMessage("INSERT INTO hot VALUES (1, 0);")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());

    ASSERT_TRUE(SendAll(holder, QueryMessage("BEGIN;")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(SendAll(
        holder, QueryMessage("UPDATE hot SET v = v + 1 WHERE id = 1;")));
    EXPECT_NE(ReadUntilReady(holder).find("UPDATE 1"), std::string::npos);

    // Act -- a second session updates the same row while the intent is held.
    const auto begin = std::chrono::steady_clock::now();
    ASSERT_TRUE(SendAll(
        waiter, QueryMessage("UPDATE hot SET v = v + 10 WHERE id = 1;")));
    const std::string conflicted = ReadUntilReady(waiter);
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    // Assert -- the conflict is reported promptly (no multi-second stall)...
    EXPECT_NE(conflicted.find('E'), std::string::npos);
    EXPECT_LT(elapsed, std::chrono::seconds(10));
    // ...and the holder still commits its own update.
    ASSERT_TRUE(SendAll(holder, QueryMessage("COMMIT;")));
    EXPECT_NE(ReadUntilReady(holder).find("COMMIT"), std::string::npos);
    ASSERT_TRUE(
        SendAll(waiter, QueryMessage("SELECT v FROM hot WHERE id = 1;")));
    const std::string selected = ReadUntilReady(waiter);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);
    // DataRow cell: 4-byte length 1 followed by the text "1" (v = 0 + 1).
    EXPECT_NE(selected.find(std::string("\0\0\0\x01"
                                        "1",
                                        5)),
              std::string::npos);
    close(holder);
    close(waiter);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  database_holder->DeleteAll();
}

TEST(PostgresServerTest, ReadWorkerRejectsDataModifyingWith) {
  const std::string path = "postgres_server_with_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE with_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO with_rows VALUES (1);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- the frontend accepts a read-only WITH query.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("WITH x AS (SELECT 1) SELECT * FROM x;")));
    const std::string with_select = ReadUntilReady(client);
    EXPECT_NE(with_select.find('T'), std::string::npos);
    EXPECT_NE(with_select.find('D'), std::string::npos);
    EXPECT_NE(with_select.find("SELECT 1"), std::string::npos);

    // Act -- ANALYZE produces its own command tag.
    ASSERT_TRUE(SendAll(client, QueryMessage("ANALYZE with_rows;")));
    const std::string analyzed = ReadUntilReady(client);
    EXPECT_NE(analyzed.find("ANALYZE"), std::string::npos);
    EXPECT_NE(analyzed.find('Z'), std::string::npos);

    // Act -- a different WITH spelling has no SELECT classification proof.
    // The normal frontend rejects this data-modifying form.
    ASSERT_TRUE(SendAll(
        client, QueryMessage("WITH x AS (SELECT 1) DELETE FROM with_rows;")));
    const std::string response = ReadUntilReady(client);
    EXPECT_NE(response.find('E'), std::string::npos);
    EXPECT_NE(response.find('Z'), std::string::npos);

    // Assert -- the rejected statement did not delete the row.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT COUNT(*) FROM with_rows;")));
    const std::string counted = ReadUntilReady(client);
    EXPECT_NE(counted.find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, SelectConstantExpressionNoTable) {
  const std::string path = "postgres_server_constexpr_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- a constant expression with no FROM clause executes through the
    // one-row DummyScan path and returns its value without touching a table.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1 + 1;")));
    const std::string summed = ReadUntilReady(client);
    ASSERT_FALSE(summed.empty());
    EXPECT_EQ(summed.find("SERROR"), std::string::npos) << summed;
    EXPECT_NE(summed.find('D'), std::string::npos) << summed;
    EXPECT_NE(summed.find("SELECT 1"), std::string::npos) << summed;

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT NULL;")));
    const std::string nulled = ReadUntilReady(client);
    ASSERT_FALSE(nulled.empty());
    EXPECT_EQ(nulled.find("SERROR"), std::string::npos) << nulled;
    EXPECT_NE(nulled.find('D'), std::string::npos) << nulled;

    // Assert -- the session stays usable after the constant queries.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE const_rows (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ExtendedQueryMessagesRejectedKeepSessionAlive) {
  const std::string path = "postgres_server_extended_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE ext_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- Extended Query Protocol: Parse + Bind (binary result format) +
    // Describe + Execute + Sync executes cleanly and returns binary-encoded
    // DataRow frames; malformed Bind/Execute return protocol errors and keep
    // the session alive across Sync.
    const std::string parse =
        std::string("P\0\0\0\21", 5) + std::string("\0", 1) +
        std::string("SELECT 1;\0", 10) + std::string("\0\0", 2) +
        std::string("S\0\0\0\4", 5);
    ASSERT_TRUE(SendAll(client, parse));
    const std::string parsed = ReadUntilReady(client);
    EXPECT_NE(parsed.find('1'), std::string::npos);  // ParseComplete
    EXPECT_NE(parsed.find('Z'), std::string::npos);

    // Malformed Bind / Execute frames produce 08P01 and keep session alive.
    ASSERT_TRUE(SendAll(client, std::string("B\0\0\0\5", 5) + '\0' +
                                    std::string("S\0\0\0\4", 5)));
    const std::string bound = ReadUntilReady(client);
    EXPECT_NE(bound.find('E'), std::string::npos);
    EXPECT_NE(bound.find('Z'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("E\0\0\0\5", 5) + '\0' +
                                    std::string("S\0\0\0\4", 5)));
    const std::string executed = ReadUntilReady(client);
    EXPECT_NE(executed.find('E'), std::string::npos);
    EXPECT_NE(executed.find('Z'), std::string::npos);

    // Assert -- the session remains usable after the extended-query rejections.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM ext_rows;")));
    const std::string after = ReadUntilReady(client);
    EXPECT_NE(after.find("SELECT 0"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, DisconnectDuringLargeResponse) {
  const std::string path = "postgres_server_disconnect_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(SendAll(
        setup, QueryMessage("CREATE TABLE disconnect_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    for (int64_t batch = 0; batch < 2; ++batch) {
      std::string insert = "INSERT INTO disconnect_rows VALUES ";
      for (int64_t offset = 0; offset < 10000; ++offset) {
        if (offset != 0) {
          insert += ',';
        }
        insert += "(" + std::to_string((batch * 10000) + offset + 1) + ")";
      }
      insert += ';';
      ASSERT_TRUE(SendAll(setup, QueryMessage(insert)));
      ASSERT_FALSE(ReadUntilReady(setup).empty());
    }
    close(setup);

    // Act -- a client with a tiny receive buffer asks for a wide projection of
    // the whole table (several MB) and then disconnects before reading.  The
    // server's send must fail cleanly instead of crashing or hanging.
    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    const int receive_buffer = 4096;
    setsockopt(client, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
               sizeof(receive_buffer));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    std::string projection = "SELECT id, id + 1";
    for (int column = 2; column < 30; ++column) {
      projection += ", id + " + std::to_string(column);
    }
    projection += " FROM disconnect_rows;";
    ASSERT_TRUE(SendAll(client, QueryMessage(projection)));
    // Wait until the server has begun streaming the large reply, then
    // disconnect mid-write so the server's next send() must fail.
    {
      struct pollfd ready{.fd = client, .events = POLLIN, .revents = 0};
      for (int attempt = 0; attempt < 100; ++attempt) {
        if (poll(&ready, 1, 100) > 0 && (ready.revents & POLLIN) != 0) {
          break;
        }
      }
    }
    close(client);

    // Assert -- the server survives the failed write and stops cleanly.
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ClientResetForcesRecvError) {
  const std::string path = "postgres_server_reset_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    // Act -- a client declares a startup packet larger than it sends and then
    // closes with SO_LINGER, forcing an RST.  The server's next recv fails
    // with ECONNRESET and must drop the client without taking the server down.
    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    linger reset{.l_onoff = 1, .l_linger = 0};
    setsockopt(client, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    ASSERT_TRUE(SendAll(client, std::string("\0\0\0\100", 4)));
    close(client);

    // A healthy second client still completes a normal startup.
    const int healthy = ConnectClient(server.BoundPort());
    ASSERT_GE(healthy, 0);
    ASSERT_TRUE(
        SendAll(healthy, QueryMessage("CREATE TABLE reset_ok (id INT64);")));
    EXPECT_NE(ReadUntilReady(healthy).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(SendAll(healthy, std::string("X\0\0\0\4", 5)));
    close(healthy);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, SignalInterruptsEpollWaitAndServerSurvives) {
  const std::string path = "postgres_server_signal_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    // Install a no-op SIGUSR1 handler without SA_RESTART so the server's
    // blocking epoll_wait returns EINTR when the signal is delivered.
    struct sigaction action{};
    action.sa_handler = [](int) {};
    sigemptyset(&action.sa_mask);
    action.sa_flags = 0;
    struct sigaction old_action{};
    ASSERT_EQ(sigaction(SIGUSR1, &action, &old_action), 0);

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE signal_rows (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- deliver SIGUSR1 straight to the epoll thread several times while
    // it sits in epoll_wait; each interruption must be handled as EINTR and
    // the event loop must keep running.
    const pthread_t epoll_thread = server_thread.native_handle();
    for (int i = 0; i < 4; ++i) {
      ASSERT_EQ(pthread_kill(epoll_thread, SIGUSR1), 0);
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Assert -- the server still processes requests after the interruptions.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO signal_rows VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM signal_rows;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    ASSERT_EQ(sigaction(SIGUSR1, &old_action, nullptr), 0);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, GssEncRequestDeclinedThenNormalStartup) {
  const std::string path = "postgres_server_gss_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);

    // Act -- a GSSENCRequest is declined with a bare 'N' byte, then the same
    // connection may complete a normal startup.
    std::string gss_request;
    pgwire::AppendUint32(&gss_request, 8);
    pgwire::AppendUint32(&gss_request, pgwire::kGSSEncRequestCode);
    ASSERT_TRUE(SendAll(client, gss_request));
    std::array<char, 4> gss_reply{};
    const ssize_t received =
        recv(client, gss_reply.data(), gss_reply.size(), 0);
    ASSERT_EQ(received, 1);
    EXPECT_EQ(gss_reply[0], 'N');
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    const std::string startup = ReadUntilReady(client);
    EXPECT_NE(startup.find('R'), std::string::npos);
    EXPECT_NE(startup.find('Z'), std::string::npos);
    close(client);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, OnlyDdlOwnerCanWriteWhileItsBlockIsOpen) {
  const std::string path = "postgres_ddl_owner-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};
    const int owner = ConnectClient(server.BoundPort());
    const int other = ConnectClient(server.BoundPort());
    ASSERT_GE(owner, 0);
    ASSERT_GE(other, 0);
    const auto query = [&](int fd, const std::string& sql) {
      EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
      return ReadUntilReady(fd);
    };
    ASSERT_NE(
        query(owner, "CREATE TABLE ddl_target (k INT64)").find("CREATE TABLE"),
        std::string::npos);
    ASSERT_NE(query(owner, "BEGIN; CREATE INDEX ddl_idx ON ddl_target(k)")
                  .find("CREATE INDEX"),
              std::string::npos);
    EXPECT_NE(
        query(owner, "INSERT INTO ddl_target VALUES (1)").find("INSERT 0 1"),
        std::string::npos);
    ASSERT_NE(query(other, "BEGIN").find("BEGIN"), std::string::npos);
    EXPECT_NE(query(other, "INSERT INTO ddl_target VALUES (2)").find("55006"),
              std::string::npos);
    EXPECT_NE(query(other, "ROLLBACK").find("ROLLBACK"), std::string::npos);
    EXPECT_NE(query(owner, "COMMIT").find("COMMIT"), std::string::npos);
    EXPECT_NE(
        query(other, "INSERT INTO ddl_target VALUES (2)").find("INSERT 0 1"),
        std::string::npos);
    close(owner);
    close(other);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, DisconnectReleasesOpenDdlBlock) {
  const std::string path = "postgres_server_ddl_disconnect-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};
    const int first = ConnectClient(server.BoundPort());
    ASSERT_GE(first, 0);
    ASSERT_TRUE(SendAll(first, QueryMessage("BEGIN")));
    ASSERT_NE(ReadUntilReady(first).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(first, QueryMessage("CREATE TABLE abandoned (k INT64)")));
    ASSERT_NE(ReadUntilReady(first).find("CREATE TABLE"), std::string::npos);
    close(first);
    const int next = ConnectClient(server.BoundPort());
    ASSERT_GE(next, 0);
    std::string reply;
    for (int attempt = 0; attempt < 50; ++attempt) {
      ASSERT_TRUE(
          SendAll(next, QueryMessage("CREATE TABLE after_close (k INT64)")));
      reply = ReadUntilReady(next);
      if (reply.find("55006") == std::string::npos) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_NE(reply.find("CREATE TABLE"), std::string::npos);
    close(next);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, MultiStatementDdlInsertSelectOverTcp) {
  const std::string path = "postgres_server_multiflow_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // Act -- a single message carrying CREATE + INSERT + SELECT runs every
    // statement in order through the synchronous executor.
    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TABLE multi_flow (id INT64); "
                             "INSERT INTO multi_flow VALUES (1); "
                             "INSERT INTO multi_flow VALUES (2); "
                             "SELECT id FROM multi_flow ORDER BY id;")));
    const std::string response = ReadUntilReady(client);
    EXPECT_NE(response.find("CREATE TABLE"), std::string::npos);
    EXPECT_NE(response.find("INSERT 0 1"), std::string::npos);
    EXPECT_NE(response.find("SELECT 2"), std::string::npos);
    EXPECT_NE(response.find('D'), std::string::npos);
    EXPECT_NE(response.find('Z'), std::string::npos);

    // Assert -- the table created by the batch is visible to later messages.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO multi_flow VALUES (3);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, RollbackAfterStatementErrorClearsAbortedState) {
  const std::string path = "postgres_server_rberr_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE rb_abort (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO rb_abort VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- a failing statement aborts the transaction into the 'E' state.
    ASSERT_TRUE(SendAll(client, QueryMessage("THIS IS NOT VALID SQL;")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find('E'), std::string::npos);
    EXPECT_NE(failed.find("42601"), std::string::npos);
    EXPECT_NE(failed.find(std::string("Z\0\0\0\5E", 6)), std::string::npos);

    // Act -- ROLLBACK (rather than COMMIT) clears the aborted state.
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    const std::string rolled_back = ReadUntilReady(client);
    EXPECT_NE(rolled_back.find("ROLLBACK"), std::string::npos);
    EXPECT_NE(rolled_back.find(std::string("Z\0\0\0\5I", 6)),
              std::string::npos);

    // Assert -- the rolled-back row is invisible and the session is usable.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM rb_abort;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find("SELECT 0"), std::string::npos);
    EXPECT_EQ(selected.find('D'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ReadWorkerCompletionForDisconnectedClientIsDropped) {
  const std::string path = "postgres_server_stale2_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 1;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(
        SendAll(setup, QueryMessage("CREATE TABLE stale_rows2 (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    for (int64_t batch = 0; batch < 4; ++batch) {
      std::string insert = "INSERT INTO stale_rows2 VALUES ";
      for (int64_t offset = 0; offset < 10000; ++offset) {
        if (offset != 0) {
          insert += ',';
        }
        const int64_t value = (batch * 10000) + offset + 1;
        insert += "(" + std::to_string(value) + ")";
      }
      insert += ';';
      ASSERT_TRUE(SendAll(setup, QueryMessage(insert)));
      ASSERT_FALSE(ReadUntilReady(setup).empty());
    }
    close(setup);

    // Act -- client A occupies the single read worker with an expensive sort
    // of the whole table, so client B's read is queued behind it. B sends its
    // query, terminates with 'X', and disconnects immediately; its completion
    // can only arrive after the close has been processed, so the server must
    // drop the stale completion without crashing or hanging.
    const int client_a = ConnectClient(server.BoundPort());
    ASSERT_GE(client_a, 0);
    ASSERT_TRUE(
        SendAll(client_a, QueryMessage("SELECT * FROM stale_rows2 ORDER BY id "
                                       "DESC;")));
    const int client_b = ConnectClient(server.BoundPort());
    ASSERT_GE(client_b, 0);
    ASSERT_TRUE(SendAll(client_b, QueryMessage("SELECT * FROM stale_rows2;")));
    ASSERT_TRUE(SendAll(client_b, std::string("X\0\0\0\4", 5)));
    close(client_b);

    EXPECT_NE(ReadUntilReady(client_a).find("SELECT 40000"), std::string::npos);
    close(client_a);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, DropTableInsideExplicitTransactionCommits) {
  const std::string path = "postgres_server_droptxn_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE drop_txn (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO drop_txn VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- drop the table inside an explicit transaction and commit.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("DROP TABLE drop_txn;")));
    EXPECT_NE(ReadUntilReady(client).find("DROP TABLE"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    EXPECT_NE(ReadUntilReady(client).find("COMMIT"), std::string::npos);

    // Assert -- the drop is durable: the table is gone afterwards.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT * FROM drop_txn;")));
    EXPECT_NE(ReadUntilReady(client).find('E'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, RuntimeErrorInSynchronousTransaction) {
  const std::string path = "postgres_server_runtime_sync-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE runtime_sync (id INT64, "
                                     "body STRING(16));")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    ASSERT_TRUE(SendAll(client, QueryMessage("INSERT INTO runtime_sync VALUES "
                                             "(1, 'abc');")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- a type error that is only detectable at execution time (adding
    // INT64 + VARCHAR) is raised inside an explicit transaction, so it must
    // travel through the synchronous executor and abort the transaction.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id + body FROM runtime_sync;")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find('E'), std::string::npos);
    EXPECT_NE(failed.find("type mismatch"), std::string::npos);
    // P2838: the runtime type error carries kInvalidArgument, which now maps
    // to 42601 identically at Prepare-phase and execution-phase sites.
    EXPECT_NE(failed.find("42601"), std::string::npos);
    EXPECT_NE(failed.find(std::string("Z\0\0\0\5E", 6)), std::string::npos);

    // Assert -- ROLLBACK clears the aborted state and the session stays usable.
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find("ROLLBACK"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM runtime_sync;")));
    const std::string recovered = ReadUntilReady(client);
    EXPECT_NE(recovered.find("SELECT 1"), std::string::npos);
    EXPECT_NE(recovered.find('D'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, RuntimeErrorInReadWorker) {
  const std::string path = "postgres_server_runtime_rw-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE runtime_rw (id INT64, body "
                                     "STRING(16));")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    ASSERT_TRUE(SendAll(client, QueryMessage("INSERT INTO runtime_rw VALUES "
                                             "(1, 'abc');")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- the same type error in a read-only statement is routed to a read
    // worker, which must surface it as an ErrorResponse plus ReadyForQuery.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id + body FROM runtime_rw;")));
    const std::string failed = ReadUntilReady(client);
    EXPECT_NE(failed.find('E'), std::string::npos);
    EXPECT_NE(failed.find("type mismatch"), std::string::npos);
    EXPECT_NE(failed.find('Z'), std::string::npos);

    // Assert -- the session remains usable afterwards.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM runtime_rw;")));
    const std::string recovered = ReadUntilReady(client);
    EXPECT_NE(recovered.find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, MultiStatementReadWorkerRuntimeErrorStopsBatch) {
  const std::string path = "postgres_server_runtime_multi-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 1;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE runtime_multi (id INT64, "
                                     "body STRING(16));")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    ASSERT_TRUE(SendAll(client, QueryMessage("INSERT INTO runtime_multi VALUES "
                                             "(1, 'abc');")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Act -- a single message with three read-only statements sharing one
    // read-only snapshot (§7.3): the first streams its rows, the second
    // throws at execution time. The worker aborts the shared snapshot,
    // stops at the failing statement, and still answers ReadyForQuery.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id FROM runtime_multi; "
                                     "SELECT id + body FROM runtime_multi; "
                                     "SELECT id FROM runtime_multi;")));
    const std::string response = ReadUntilReady(client);
    EXPECT_NE(response.find('D'), std::string::npos);
    EXPECT_NE(response.find("SELECT 1"), std::string::npos);
    EXPECT_NE(response.find('E'), std::string::npos);
    EXPECT_NE(response.find("type mismatch"), std::string::npos);
    EXPECT_NE(response.find('Z'), std::string::npos);
    // The second statement fails, so the third must never execute: no
    // "SELECT 1" CommandComplete may follow the ErrorResponse.
    EXPECT_EQ(response.find("SELECT 1", response.find('E')), std::string::npos);

    // Assert -- the session is still usable.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM runtime_multi;")));
    EXPECT_NE(ReadUntilReady(client).find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, StaleReadCompletionDroppedAfterFdReuse) {
  const std::string path = "postgres_server_stalefd_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 1;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(
        SendAll(setup, QueryMessage("CREATE TABLE stale_fd (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    for (int64_t batch = 0; batch < 4; ++batch) {
      std::string insert = "INSERT INTO stale_fd VALUES ";
      for (int64_t offset = 0; offset < 10000; ++offset) {
        if (offset != 0) {
          insert += ',';
        }
        insert += "(" + std::to_string((batch * 10000) + offset + 1) + ")";
      }
      insert += ';';
      ASSERT_TRUE(SendAll(setup, QueryMessage(insert)));
      ASSERT_FALSE(ReadUntilReady(setup).empty());
    }
    close(setup);

    // Act -- client A occupies the single read worker with an expensive sort;
    // client B queues a read behind A, then terminates and disconnects. The
    // event loop closes B while A is still running, so the server-side
    // descriptor is freed and reused by client C before B's read completion
    // can arrive. The stale completion must be dropped via the client-id
    // mismatch instead of being written to C.
    const int client_a = ConnectClient(server.BoundPort());
    ASSERT_GE(client_a, 0);
    ASSERT_TRUE(
        SendAll(client_a, QueryMessage("SELECT * FROM stale_fd ORDER BY id "
                                       "DESC;")));
    const int client_b = ConnectClient(server.BoundPort());
    ASSERT_GE(client_b, 0);
    ASSERT_TRUE(SendAll(client_b, QueryMessage("SELECT * FROM stale_fd;")));
    // Let the event loop read and schedule B's query (and hit EAGAIN) before
    // B closes; otherwise the EOF and the payload arrive in one recv and the
    // query is never scheduled, producing no stale completion at all.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_TRUE(SendAll(client_b, std::string("X\0\0\0\4", 5)));
    close(client_b);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    const int client_c = ConnectClient(server.BoundPort());
    ASSERT_GE(client_c, 0);

    EXPECT_NE(ReadUntilReady(client_a).find("SELECT 40000"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client_c, QueryMessage("SELECT COUNT(*) FROM stale_fd;")));
    const std::string counted = ReadUntilReady(client_c);
    EXPECT_NE(counted.find("SELECT 1"), std::string::npos);
    EXPECT_NE(counted.find("40000"), std::string::npos);

    close(client_a);
    close(client_c);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, DropTableInsideAbortedTransaction) {
  const std::string path = "postgres_server_dropabort_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE drop_abort (id INT64);")));
    EXPECT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO drop_abort VALUES (1);")));
    EXPECT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    // Act -- drop the table inside an explicit transaction and roll back.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("DROP TABLE drop_abort;")));
    EXPECT_NE(ReadUntilReady(client).find("DROP TABLE"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find("ROLLBACK"), std::string::npos);

    // Assert -- the rolled-back drop is not durable: the table still exists
    // and its row is visible.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM drop_abort;")));
    const std::string selected = ReadUntilReady(client);
    EXPECT_NE(selected.find("SELECT 1"), std::string::npos);
    EXPECT_NE(selected.find('D'), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest,
     StreamsLargeResultBeyondOldRowAndBufferCapsOverSlowClient) {
  const std::string path = "postgres_server_stream_large-" + RandomString();
  const size_t floor_before =
      ProcessMemoryBudget::Global().ServerBufferFloorBytes();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.max_connections = 64;
    PostgresServer server(path, options);
    EXPECT_GT(ProcessMemoryBudget::Global().ServerBufferFloorBytes(),
              floor_before);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    const int receive_buffer = 4096;
    setsockopt(client, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
               sizeof(receive_buffer));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE stream_a (id INT64, pad STRING(64)); "
                     "CREATE TABLE stream_b (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // Insert 1,050 rows into stream_a (50B pad) and 1,000 rows into stream_b
    // so SELECT produces 1,050,000 rows (> old kMaxServerResultRows=1,000,000)
    // and > 75 MiB wire output (> old kMaxQueuedOutputBytes=64 MiB).
    const std::string pad(50, 'S');
    {
      std::string ins_a = "INSERT INTO stream_a VALUES ";
      for (int i = 0; i < 1050; ++i) {
        if (i > 0) {
          ins_a += ',';
        }
        ins_a += "(" + std::to_string(i) + ",'" + pad + "')";
      }
      ASSERT_TRUE(SendAll(client, QueryMessage(ins_a + ";")));
      ASSERT_FALSE(ReadUntilReady(client).empty());

      std::string ins_b = "INSERT INTO stream_b VALUES ";
      for (int i = 0; i < 1000; ++i) {
        if (i > 0) {
          ins_b += ',';
        }
        ins_b += "(" + std::to_string(i) + ")";
      }
      ASSERT_TRUE(SendAll(client, QueryMessage(ins_b + ";")));
      ASSERT_FALSE(ReadUntilReady(client).empty());
    }

    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT a.id, a.pad FROM stream_a a CROSS JOIN "
                             "stream_b b;")));

    // Incrementally frame PG wire messages without materializing 75 MiB in RAM;
    // sleep briefly on the first few reads to force socket backpressure.
    std::string tail;
    tail.reserve(65536);
    size_t data_rows = 0;
    size_t total_wire_bytes = 0;
    std::string command_tag;
    std::string error_msg;
    bool got_ready = false;
    int slow_polls = 0;
    std::array<char, 16384> buf{};
    size_t cursor = 0;

    while (!got_ready) {
      pollfd pfd{.fd = client, .events = POLLIN, .revents = 0};
      ASSERT_GT(poll(&pfd, 1, 30000), 0);
      if (slow_polls < 5) {
        ++slow_polls;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
      }
      const ssize_t n = recv(client, buf.data(), buf.size(), 0);
      ASSERT_GT(n, 0);
      total_wire_bytes += static_cast<size_t>(n);
      tail.append(buf.data(), static_cast<size_t>(n));

      while (cursor + 5 <= tail.size()) {
        const uint32_t len = pgwire::ReadUint32(tail, cursor + 1).Value();
        ASSERT_GE(len, 4U);
        const size_t total = static_cast<size_t>(len) + 1;
        if (cursor + total > tail.size()) {
          break;
        }
        const char type = tail[cursor];
        if (type == 'D') {
          ++data_rows;
        } else if (type == 'C') {
          command_tag.assign(tail.data() + cursor + 5, total - 6);
        } else if (type == 'E') {
          error_msg.assign(tail.data() + cursor + 5, total - 6);
        } else if (type == 'Z') {
          got_ready = true;
        }
        cursor += total;
      }
      if (cursor > 0) {
        tail.erase(0, cursor);
        cursor = 0;
      }
    }

    EXPECT_TRUE(error_msg.empty()) << error_msg;
    EXPECT_EQ(data_rows, 1'050'000U);
    EXPECT_GT(total_wire_bytes, size_t{64} << 20);
    EXPECT_EQ(command_tag, "SELECT 1050000");

    // Verify a subsequent pipelined query runs cleanly after streaming EOF.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT COUNT(*) FROM stream_a;")));
    const std::string follow = ReadUntilReady(client);
    EXPECT_NE(follow.find("1050"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  EXPECT_EQ(ProcessMemoryBudget::Global().ServerBufferFloorBytes(),
            floor_before);
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, PropagatesResourceLimitSqlStates53200And53100) {
  const std::string path = "postgres_server_sqlstate-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TABLE rlim (k INT64, pad STRING(256));")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    const std::string pad(200, 'R');
    std::string ins = "INSERT INTO rlim VALUES ";
    for (int i = 0; i < 600; ++i) {
      if (i > 0) {
        ins += ',';
      }
      ins += "(" + std::to_string(600 - i) + ",'" + pad + "')";
    }
    ASSERT_TRUE(SendAll(client, QueryMessage(ins + ";")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    // 1. Force kNoSpace during spill -> PG SQLSTATE 53100.
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(32ULL << 10);
    ProcessMemoryBudget::Global().SetTestTempLimitBytes(1);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT k, pad FROM rlim ORDER BY k;")));
    const std::string err_nospace = ReadUntilReady(client);
    ProcessMemoryBudget::Global().ResetTestKnobs();
    EXPECT_NE(err_nospace.find('E'), std::string::npos);
    EXPECT_NE(err_nospace.find("53100"), std::string::npos) << err_nospace;

    // 2. Trigger kMemoryLimitExceeded (sliding ARRAY_AGG window whose frame
    //    deque exceeds the operator memory budget) -> PG SQLSTATE 53200.
    // Reference `pad` so column pruning keeps the wide column inside Window.
    ProcessMemoryBudget::Global().SetTestOpMemoryBytes(32ULL << 10);
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("SELECT ARRAY_AGG(pad) OVER (ORDER BY k ROWS BETWEEN "
                     "200 PRECEDING AND 200 FOLLOWING) "
                     "FROM rlim;")));
    const std::string err_mem = ReadUntilReady(client);
    ProcessMemoryBudget::Global().ResetTestKnobs();
    EXPECT_NE(err_mem.find('E'), std::string::npos);
    EXPECT_NE(err_mem.find("53200"), std::string::npos) << err_mem;

    // Connection stays usable afterwards.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT COUNT(*) FROM rlim;")));
    const std::string ok_after = ReadUntilReady(client);
    EXPECT_NE(ok_after.find("600"), std::string::npos);

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  ProcessMemoryBudget::Global().ResetTestKnobs();
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// SSLRequest / GSSENCRequest are fixed 8-byte frames. A broken driver that
// lies in the length field must still only consume those 8 bytes: the old
// code consumed the claimed length, ate the start of the following
// StartupMessage, and answered a perfectly legal startup with
// "invalid startup packet".
TEST(PostgresServerTest, SslRequestWithBadLengthKeepsFrameAlignment) {
  const std::string path = "postgres_server_ssl_len_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    // Pre-auth probes must precede the startup handshake, so connect raw.
    const int client = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(client, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(client, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    std::string probe;
    pgwire::AppendUint32(&probe, 12);  // lies about the frame size
    pgwire::AppendUint32(&probe, pgwire::kSSLRequestCode);
    // The frame is only 8 bytes on the wire; the lie must not make the
    // server nibble into the StartupMessage that follows immediately.
    probe += StartupMessage();
    ASSERT_TRUE(SendAll(client, probe));
    std::array<char, 1> first{};
    const ssize_t declined = recv(client, first.data(), first.size(), 0);
    ASSERT_EQ(declined, 1);
    // The SSL negotiation is declined with a bare 'N'…
    EXPECT_EQ(first[0], 'N');
    // …and the startup that follows completes instead of erroring.
    const std::string reply = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(reply).empty()) << ErrorPayloads(reply);
    EXPECT_NE(reply.find('R'), std::string::npos);
    EXPECT_NE(reply.find('Z'), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1;")));
    const std::string query = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(query).empty()) << ErrorPayloads(query);
    EXPECT_NE(query.find("SELECT 1"), std::string::npos);
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// An explicit zero-worker pool is the same degraded state that all worker
// spawns failing produces. Every scheduler branch must then run the work
// inline on the event loop: reads, DML, and explicit transactions all stay
// correct, and EnqueueSqlTask's modulo cannot SIGFPE.
TEST(PostgresServerTest, ZeroReadWorkerPoolServesInline) {
  const std::string path = "postgres_server_zero_pool_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    PostgresServer server(path, options);
    EXPECT_EQ(server.ReadWorkerCount(), 0U);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    // ConnectClient already performs the startup handshake.
    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE zero_pool (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO zero_pool VALUES (1);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM zero_pool;")));
    const std::string read = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(read).empty()) << ErrorPayloads(read);
    EXPECT_NE(read.find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("BEGIN; INSERT INTO zero_pool VALUES (2);"
                                     " COMMIT;")));
    const std::string txn = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(txn).empty()) << ErrorPayloads(txn);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT id FROM zero_pool ORDER BY id;")));
    const std::string after = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(after).empty()) << ErrorPayloads(after);
    EXPECT_NE(after.find("SELECT 2"), std::string::npos);
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// An idle COMMIT / ROLLBACK must stay a tag-carrying no-op. Before the
// gate in ExecuteStatements, each such message opened an empty implicit
// transaction (allocating a txn id, snapshot, and commit round-trip); the
// observable contract is PostgreSQL's: warning-class no-op with the plain
// command tag and an 'I' status.
TEST(PostgresServerTest, TransactionControlNoopWithoutOpenBlock) {
  const std::string path = "postgres_server_noop_txn_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE noop_txn (id INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    const std::string commit = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(commit).empty()) << ErrorPayloads(commit);
    EXPECT_NE(commit.find("COMMIT"), std::string::npos);
    EXPECT_NE(commit.find(std::string("Z\0\0\0\5I", 6)), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    const std::string rollback = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(rollback).empty()) << ErrorPayloads(rollback);
    EXPECT_NE(rollback.find("ROLLBACK"), std::string::npos);

    // A stray COMMIT as the first statement of a multi-statement message
    // must not swallow the statements that follow it.
    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT; INSERT INTO noop_txn "
                                             "VALUES (7);")));
    const std::string mixed = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(mixed).empty()) << ErrorPayloads(mixed);
    EXPECT_NE(mixed.find("COMMIT"), std::string::npos);
    EXPECT_NE(mixed.find("INSERT 0 1"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT id FROM noop_txn;")));
    const std::string read = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(read).empty()) << ErrorPayloads(read);
    EXPECT_NE(read.find("SELECT 1"), std::string::npos);
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// ProcessInput consumes pipelined frames by offset and compacts the buffer
// once per burst (T1659): every frame must still be answered exactly once,
// with one ReadyForQuery per Query message.
TEST(PostgresServerTest, PipelinedQueriesInOneWriteGetOneReplyEach) {
  const std::string path = "postgres_server_pipeline_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    std::string burst = QueryMessage("SELECT 101;");
    burst += QueryMessage("SELECT 202;");
    ASSERT_TRUE(SendAll(client, burst));
    std::string total;
    for (int i = 0; i < 4 && CountReadyFrames(total) < 2; ++i) {
      total += ReadUntilReady(client);
    }
    ASSERT_EQ(CountReadyFrames(total), 2U);
    EXPECT_TRUE(ErrorPayloads(total).empty()) << ErrorPayloads(total);
    EXPECT_NE(total.find("101"), std::string::npos);
    EXPECT_NE(total.find("202"), std::string::npos);

    // A frame split across writes must be processed after the earlier
    // frames are compacted out of the buffer.
    const std::string a = QueryMessage("SELECT 100;");
    const std::string b = QueryMessage("SELECT 200;");
    ASSERT_TRUE(SendAll(client, a + b.substr(0, b.size() - 4)));
    const std::string first = ReadUntilReady(client);
    EXPECT_NE(first.find("100"), std::string::npos);
    ASSERT_EQ(CountReadyFrames(first), 1U);
    ASSERT_TRUE(SendAll(client, b.substr(b.size() - 4)));
    const std::string second = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(second).empty()) << ErrorPayloads(second);
    EXPECT_NE(second.find("200"), std::string::npos);
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// T1713: an explicit LIMIT 0 lowers the query normally and publishes the
// declared column types, so RowDescription must carry the int8 OID (20),
// not the text (25) fallback that an untyped empty result would produce.
// T1664 additionally pins that a statement burst over the splitter cap is
// rejected with 54000 while the connection stays usable.
TEST(PostgresServerTest, LimitZeroKeepsColumnTypesAndBurstCapRejects) {
  const std::string path = "postgres_server_limit0_types-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT CAST(1 AS INT64) AS k LIMIT 0;")));
    const std::string zero = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(zero).empty()) << ErrorPayloads(zero);

    bool found_column = false;
    uint32_t column_oid = 0;
    size_t cursor = 0;
    while (cursor + 5 <= zero.size() && !found_column) {
      const StatusOr<uint32_t> length = pgwire::ReadUint32(zero, cursor + 1);
      if (!length.HasValue() || length.Value() < 4 ||
          cursor + 1 + length.Value() > zero.size()) {
        break;
      }
      if (zero[cursor] == 'T') {
        // RowDescription: header, int16 field count, then per field
        // name(cstr) tableOID(int32) attnum(int16) typeOID(int32) ...
        size_t name = cursor + 7;
        size_t end = name;
        while (end < zero.size() && zero[end] != '\0') {
          ++end;
        }
        ASSERT_EQ(std::string(zero.data() + name, end - name), "k");
        const StatusOr<uint32_t> oid = pgwire::ReadUint32(zero, end + 1 + 6);
        ASSERT_TRUE(oid.HasValue());
        column_oid = oid.Value();
        found_column = true;
      }
      cursor += 1 + length.Value();
    }
    ASSERT_TRUE(found_column);
    EXPECT_EQ(column_oid, 20U);  // INT8OID, not TEXTOID (25)

    std::string many = "a;";
    for (size_t i = 0; i < pgwire::kMaxSqlStatements; ++i) {
      many += "a;";
    }
    ASSERT_TRUE(SendAll(client, QueryMessage(many)));
    const std::string capped = ReadUntilReady(client);
    EXPECT_NE(capped.find("54000"), std::string::npos);
    EXPECT_NE(capped.find("too many SQL statements"), std::string::npos);

    // The rejection is per-message: the session stays usable afterwards.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 7;")));
    const std::string after = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(after).empty()) << ErrorPayloads(after);
    EXPECT_NE(after.find('7'), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// T4601: a single row larger than the 4 MiB queued-output cap used to make
// Queue() drop the stream bytes and tear the connection down without any
// ErrorResponse or ReadyForQuery. The server now answers a clean limit
// error and keeps the session.
TEST(PostgresServerTest, OversizedResultRowAnswersLimitError) {
  const std::string path = "postgres_server_oversize_row-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    // A single varchar cell is capped at 64 KiB by the value codec
    // (bin_size_t = uint16), so an over-cap result row is built from 66
    // REPEAT columns (per-call output cap is 1 MiB). The Q message stays
    // tiny -- the ROW exceeds the 4 MiB queued-output limit, not the
    // input -- keeping the test fast under parallel ctest load.
    std::string projection;
    for (int col = 0; col < 66; ++col) {
      if (col != 0) {
        projection += ", ";
      }
      projection += "REPEAT('x', 65535) AS c" + std::to_string(col);
    }
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT " + projection + ";")));
    const std::string reply = ReadUntilReady(client);
    const bool saw_error_frame = reply.find('E') != std::string::npos;
    EXPECT_NE(reply.find("53200"), std::string::npos) << saw_error_frame;
    EXPECT_NE(reply.find("queued-output limit"), std::string::npos);
    EXPECT_NE(reply.find(std::string("Z\0\0\0\5I", 6)), std::string::npos);

    // The rejection is per-statement: the session stays usable.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 9;")));
    const std::string after = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(after).empty()) << ErrorPayloads(after);
    EXPECT_NE(after.find('9'), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// T1657/T1658: SET is a fixed no-op reply. It must work standalone (no
// implicit transaction round-trip behind it) and inside a mixed message
// that now gets worker-offloaded instead of pinning the event loop.
TEST(PostgresServerTest, SetNoopAnswersStandaloneAndMixed) {
  const std::string path = "postgres_server_set_noop-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(client, QueryMessage("SET application_name = 'x';")));
    const std::string solo = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(solo).empty()) << ErrorPayloads(solo);
    EXPECT_NE(solo.find("SET"), std::string::npos);
    EXPECT_NE(solo.find(std::string("Z\0\0\0\5I", 6)), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("SET x = 1; SELECT 42;")));
    const std::string mixed = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(mixed).empty()) << ErrorPayloads(mixed);
    EXPECT_NE(mixed.find("SELECT 1"), std::string::npos);
    EXPECT_NE(mixed.find("42"), std::string::npos);

    // SET inside an aborted block still gets rejected like any command.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('T'));
    ASSERT_TRUE(SendAll(client, QueryMessage("THIS IS NOT SQL;")));
    EXPECT_NE(ReadUntilReady(client).find("42601"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SET x = 2;")));
    EXPECT_NE(ReadUntilReady(client).find("25P02"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find("ROLLBACK"), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// T1693: transaction-state PG notices. A nested BEGIN and a lone
// COMMIT/ROLLBACK must reach the client as NoticeResponse ('N') frames, the
// way psql VERBOSITY and JDBC NoticeListeners expect them.
TEST(PostgresServerTest, TransactionStateNoticesMatchPostgres) {
  const std::string path = "postgres_server_notices-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find("BEGIN"), std::string::npos);

    // Nested BEGIN: NOTICE 25001 + BEGIN tag, block stays open ('T').
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    const std::string nested = ReadUntilReady(client);
    EXPECT_NE(nested.find(std::string("N\0\0", 3)), std::string::npos);
    EXPECT_NE(nested.find("there is already a transaction in progress"),
              std::string::npos);
    EXPECT_NE(nested.find("25001"), std::string::npos);
    EXPECT_NE(nested.find("BEGIN"), std::string::npos);
    EXPECT_NE(nested.find(std::string("Z\0\0\0\5T", 6)), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find(std::string("Z\0\0\0\5I", 6)),
              std::string::npos);

    // Lone COMMIT / lone ROLLBACK on an idle session: 25P01 notices.
    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    const std::string lone_commit = ReadUntilReady(client);
    EXPECT_NE(lone_commit.find("there is no transaction in progress"),
              std::string::npos);
    EXPECT_NE(lone_commit.find("25P01"), std::string::npos);
    EXPECT_NE(lone_commit.find("COMMIT"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    const std::string lone_rollback = ReadUntilReady(client);
    EXPECT_NE(lone_rollback.find("there is no transaction in progress"),
              std::string::npos);
    EXPECT_NE(lone_rollback.find("25P01"), std::string::npos);
    EXPECT_NE(lone_rollback.find("ROLLBACK"), std::string::npos);

    // A COMMIT closing a real in-message block must NOT warn (PG treats the
    // implicit block as a live transaction).
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1; COMMIT;")));
    const std::string block_commit = ReadUntilReady(client);
    EXPECT_EQ(block_commit.find("25P01"), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

// T1660: a protocol violation (unterminated Q, extended-protocol message)
// must abort an open explicit block instead of letting it ride to COMMIT at
// status 'T'.
TEST(PostgresServerTest, ProtocolViolationAbortsExplicitBlock) {
  const std::string path = "postgres_server_proto_abort-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find(std::string("Z\0\0\0\5T", 6)),
              std::string::npos);

    // A Q frame whose payload lacks the terminating NUL.
    const std::string sql = "SELECT 1";
    const uint32_t len = 4U + static_cast<uint32_t>(sql.size());
    std::string unterminated;
    unterminated.push_back('Q');
    unterminated.push_back(static_cast<char>((len >> 24U) & 0xffU));
    unterminated.push_back(static_cast<char>((len >> 16U) & 0xffU));
    unterminated.push_back(static_cast<char>((len >> 8U) & 0xffU));
    unterminated.push_back(static_cast<char>(len & 0xffU));
    unterminated += sql;
    ASSERT_TRUE(SendAll(client, unterminated));
    const std::string violation = ReadUntilReady(client);
    EXPECT_NE(violation.find("08P01"), std::string::npos);
    EXPECT_NE(violation.find(std::string("Z\0\0\0\5E", 6)), std::string::npos)
        << violation;

    // The block is aborted: normal commands are gated until recovery.
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1;")));
    EXPECT_NE(ReadUntilReady(client).find("25P02"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find(std::string("Z\0\0\0\5I", 6)),
              std::string::npos);

    // And again with a malformed extended-protocol message: truncated Parse
    // gets 08P01 and Sync's RFQ must report the aborted state.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    EXPECT_NE(ReadUntilReady(client).find(std::string("Z\0\0\0\5T", 6)),
              std::string::npos);
    ASSERT_TRUE(SendAll(client, std::string("P\0\0\0\4", 5)));
    ASSERT_TRUE(SendAll(client, std::string("S\0\0\0\4", 5)));
    const std::string extended = ReadUntilReady(client);
    EXPECT_NE(extended.find("08P01"), std::string::npos);
    EXPECT_NE(extended.find(std::string("Z\0\0\0\5E", 6)), std::string::npos)
        << extended;

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    EXPECT_NE(ReadUntilReady(client).find("ROLLBACK"), std::string::npos);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 7;")));
    EXPECT_NE(ReadUntilReady(client).find('7'),
              std::string::npos);  // NOLINT(performance-faster-string-find)

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ExtendedQueryBinaryFormatEndToEnd) {
  const std::string path = "postgres_server_ext_bin_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE ext_bin (k INT64, v FLOAT64); "
                     "INSERT INTO ext_bin VALUES (10, 2.5), (20, 7.25);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    std::string parse_body;
    parse_body.append("q1", 3);
    const std::string sql = "SELECT k, v FROM ext_bin WHERE k >= $1 ORDER BY k";
    parse_body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 1);
    pgwire::AppendUint32(&parse_body, 20);  // int8

    std::string bind_body;
    bind_body.append("p1", 3);
    bind_body.append("q1", 3);
    pgwire::AppendUint16(&bind_body, 1);
    pgwire::AppendUint16(&bind_body, 0);  // param text
    pgwire::AppendUint16(&bind_body, 1);
    pgwire::AppendUint32(&bind_body, 2);
    bind_body.append("10", 2);
    pgwire::AppendUint16(&bind_body, 1);
    pgwire::AppendUint16(&bind_body, 1);  // all columns binary

    std::string desc_body;
    desc_body.push_back('P');
    desc_body.append("p1", 3);

    std::string exec_body;
    exec_body.append("p1", 3);
    pgwire::AppendUint32(&exec_body, 0);  // unlimited

    std::string close_body;
    close_body.push_back('S');
    close_body.append("q1", 3);

    const std::string pipeline =
        frame('P', parse_body) + frame('B', bind_body) + frame('D', desc_body) +
        frame('E', exec_body) + frame('C', close_body) + frame('S', {});
    ASSERT_TRUE(SendAll(client, pipeline));
    const std::string reply = ReadUntilReady(client);

    size_t pos = 0;
    std::string tags;
    std::vector<std::string> data_rows;
    while (pos + 5 <= reply.size()) {
      const char tag = reply[pos];
      auto len_or = pgwire::ReadUint32(reply, pos + 1);
      ASSERT_TRUE(len_or.HasValue());
      const size_t body_len = len_or.Value() - 4;
      ASSERT_LE(pos + 5 + body_len, reply.size());
      tags.push_back(tag);
      if (tag == 'D') {
        data_rows.emplace_back(reply.substr(pos + 5, body_len));
      }
      pos += 5 + body_len;
    }
    EXPECT_EQ(tags, "12TDDC3Z");
    ASSERT_EQ(data_rows.size(), 2U);
    EXPECT_EQ(data_rows[0].size(), 26U);
    EXPECT_EQ(data_rows[1].size(), 26U);
    EXPECT_EQ(pgwire::ReadUint32(data_rows[0], 2).Value(), 8U);
    EXPECT_EQ(pgwire::ReadUint32(data_rows[0], 14).Value(), 8U);

    std::string cte_parse(1, '\0');
    cte_parse +=
        "WITH t AS (SELECT SUM(v) AS amount FROM ext_bin) "
        "SELECT COALESCE(amount, 0) + COALESCE(amount, 0) AS cost FROM t";
    cte_parse.push_back('\0');
    pgwire::AppendUint16(&cte_parse, 0);
    std::string cte_bind(6, '\0');
    pgwire::AppendUint16(&cte_bind, 1);
    pgwire::AppendUint16(&cte_bind, 1);

    ASSERT_TRUE(SendAll(client, frame('P', cte_parse) + frame('B', cte_bind) +
                                    frame('E', std::string(5, '\0')) +
                                    frame('S', {})));
    const std::string cte_reply = ReadUntilReady(client);

    ASSERT_GT(cte_reply.size(), 32U);
    ASSERT_EQ(cte_reply[10], 'T');
    // RowDescription header, field count, "cost", relation OID and attnum.
    EXPECT_EQ(pgwire::ReadUint32(cte_reply, 10 + 5 + 2 + 5 + 4 + 2).Value(),
              701U);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ExtendedQueryExecuteErrorMarksPortalCompleted) {
  const std::string path = "postgres_server_ext_err_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    std::string parse_body;
    parse_body.append("q_err", 6);
    const std::string sql = "SELECT DIV(10, 0)";
    parse_body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.append("p_err", 6);
    bind_body.append("q_err", 6);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    std::string exec_body;
    exec_body.append("p_err", 6);
    pgwire::AppendUint32(&exec_body, 0);

    ASSERT_TRUE(SendAll(client, frame('P', parse_body) + frame('B', bind_body) +
                                    frame('E', exec_body) + frame('S', {})));
    const std::string first_reply = ReadUntilReady(client);

    EXPECT_NE(first_reply.find('E'), std::string::npos) << first_reply;
    EXPECT_EQ(first_reply.find("55000"), std::string::npos) << first_reply;

    // Sync closes implicit-transaction portals, so a subsequent Execute must
    // fail with 34000 rather than re-running the portal from scratch.
    ASSERT_TRUE(SendAll(client, frame('E', exec_body) + frame('S', {})));
    const std::string second_reply = ReadUntilReady(client);

    EXPECT_NE(second_reply.find("34000"), std::string::npos) << second_reply;

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, ExtendedQueryHandlesTransactionControlAndSet) {
  const std::string path =
      "postgres_server_ext_txn_control_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE ext_tx (k INT64);")));
    ASSERT_FALSE(ReadUntilReady(client).empty());

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    auto ext_run = [&](const std::string& sql,
                       const std::vector<uint16_t>& result_fmts = {}) {
      std::string parse_body;
      parse_body.push_back('\0');
      parse_body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&parse_body, 0);

      std::string bind_body;
      bind_body.push_back('\0');
      bind_body.push_back('\0');
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body,
                           static_cast<uint16_t>(result_fmts.size()));
      for (const uint16_t f : result_fmts) {
        pgwire::AppendUint16(&bind_body, f);
      }

      std::string exec_body;
      exec_body.push_back('\0');
      pgwire::AppendUint32(&exec_body, 0);

      EXPECT_TRUE(SendAll(client, frame('P', parse_body) +
                                      frame('B', bind_body) +
                                      frame('E', exec_body) + frame('S', {})));
      return ReadUntilReady(client);
    };

    const std::string set_reply = ext_run("SET application_name = 'test'");
    const std::string begin1 = ext_run("BEGIN");
    const std::string ins1 = ext_run("INSERT INTO ext_tx VALUES (1)");
    const std::string rollback1 = ext_run("ROLLBACK");
    const std::string begin2 = ext_run("START TRANSACTION");
    const std::string ins2 = ext_run("INSERT INTO ext_tx VALUES (2)");
    const std::string commit2 = ext_run("COMMIT");
    const std::string begin3 = ext_run("BEGIN");
    const std::string bad3 = ext_run("SELECT * FROM no_such_table_ext_tx");
    const std::string recover3 = ext_run("ROLLBACK");
    const std::string uint64_bin_err =
        ext_run("SELECT CAST(18446744073709551615 AS UINT64)", {1});

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT COUNT(*) FROM ext_tx;")));
    const std::string count_reply = ReadUntilReady(client);

    auto expect_ready_status = [](const std::string& reply, char expected) {
      ASSERT_FALSE(reply.empty())
          << "empty reply (expected ready status '" << expected << "')";
      EXPECT_EQ(reply.back(), expected) << reply;
    };

    EXPECT_NE(set_reply.find("SET"), std::string::npos) << set_reply;
    expect_ready_status(set_reply, 'I');
    EXPECT_NE(begin1.find("BEGIN"), std::string::npos) << begin1;
    expect_ready_status(begin1, 'T');
    expect_ready_status(ins1, 'T');
    EXPECT_NE(rollback1.find("ROLLBACK"), std::string::npos) << rollback1;
    expect_ready_status(rollback1, 'I');
    EXPECT_NE(begin2.find("BEGIN"), std::string::npos) << begin2;
    expect_ready_status(begin2, 'T');
    expect_ready_status(ins2, 'T');
    EXPECT_NE(commit2.find("COMMIT"), std::string::npos) << commit2;
    expect_ready_status(commit2, 'I');
    expect_ready_status(begin3, 'T');
    expect_ready_status(bad3, 'E');
    EXPECT_NE(recover3.find("ROLLBACK"), std::string::npos) << recover3;
    expect_ready_status(recover3, 'I');
    EXPECT_NE(uint64_bin_err.find("22003"), std::string::npos)
        << uint64_bin_err;
    EXPECT_NE(count_reply.find("SELECT 1"), std::string::npos) << count_reply;
    // DataRow frame: 'D', length=11, 1 column, 4-byte length=1, ASCII "1".
    EXPECT_NE(count_reply.find(std::string("D\0\0\0\x0b\0\x01\0\0\0\x01"
                                           "1",
                                           12)),
              std::string::npos)
        << count_reply;

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  Database& database = *database_holder;
  database.DeleteAll();
}

TEST(PostgresServerTest, FailedDdlInBlockReleasesGlobalDdlGate) {
  const std::string path = "postgres_server_failed_ddl_gate-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};
    const int owner = ConnectClient(server.BoundPort());
    const int other = ConnectClient(server.BoundPort());
    ASSERT_GE(owner, 0);
    ASSERT_GE(other, 0);
    const auto query = [&](int fd, const std::string& sql) {
      EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
      return ReadUntilReady(fd);
    };
    ASSERT_NE(
        query(owner, "CREATE TABLE ddl_gate_t (k INT64)").find("CREATE TABLE"),
        std::string::npos);

    const std::string failed_ddl =
        query(owner, "BEGIN; CREATE INDEX bad_idx ON no_such_table(k)");
    const std::string other_insert =
        query(other, "INSERT INTO ddl_gate_t VALUES (1)");
    const std::string rollback_owner = query(owner, "ROLLBACK");
    const std::string other_ddl =
        query(other, "CREATE TABLE ddl_gate_other (k INT64)");

    ASSERT_FALSE(failed_ddl.empty());
    EXPECT_EQ(failed_ddl.back(), 'E') << failed_ddl;
    EXPECT_EQ(other_insert.find("55006"), std::string::npos) << other_insert;
    EXPECT_NE(other_insert.find("INSERT 0 1"), std::string::npos)
        << other_insert;
    ASSERT_FALSE(rollback_owner.empty());
    EXPECT_EQ(rollback_owner.back(), 'I') << rollback_owner;
    EXPECT_EQ(other_ddl.find("55006"), std::string::npos) << other_ddl;
    EXPECT_NE(other_ddl.find("CREATE TABLE"), std::string::npos) << other_ddl;

    close(owner);
    close(other);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     AbortedBlockReturns25P02BeforeMissingObjectInDescribeAndExecute) {
  const std::string path =
      "postgres_server_aborted_25p02_order-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};
    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    ASSERT_TRUE(SendAll(
        client, QueryMessage("BEGIN; SELECT * FROM no_such_table_25p02;")));
    const std::string aborted = ReadUntilReady(client);
    ASSERT_EQ(aborted.back(), 'E') << aborted;

    std::string desc_stmt;
    desc_stmt.push_back('S');
    desc_stmt.append("no_such_stmt", 13);
    ASSERT_TRUE(
        SendAll(client, frame('D', desc_stmt) + frame('S', std::string{})));
    const std::string desc_stmt_reply = ReadUntilReady(client);

    std::string desc_portal;
    desc_portal.push_back('P');
    desc_portal.append("no_such_portal", 15);
    ASSERT_TRUE(
        SendAll(client, frame('D', desc_portal) + frame('S', std::string{})));
    const std::string desc_portal_reply = ReadUntilReady(client);

    std::string exec_portal;
    exec_portal.append("no_such_portal", 15);
    pgwire::AppendUint32(&exec_portal, 0);
    ASSERT_TRUE(
        SendAll(client, frame('E', exec_portal) + frame('S', std::string{})));
    const std::string exec_portal_reply = ReadUntilReady(client);

    EXPECT_NE(desc_stmt_reply.find("25P02"), std::string::npos)
        << desc_stmt_reply;
    EXPECT_EQ(desc_stmt_reply.find("26000"), std::string::npos)
        << desc_stmt_reply;
    EXPECT_NE(desc_portal_reply.find("25P02"), std::string::npos)
        << desc_portal_reply;
    EXPECT_EQ(desc_portal_reply.find("34000"), std::string::npos)
        << desc_portal_reply;
    EXPECT_NE(exec_portal_reply.find("25P02"), std::string::npos)
        << exec_portal_reply;
    EXPECT_EQ(exec_portal_reply.find("34000"), std::string::npos)
        << exec_portal_reply;

    close(client);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ExtendedQueryDescribeAndExecuteSupportsExplainAndWith) {
  const std::string path =
      "postgres_server_ext_explain_with_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE t (k INT64); INSERT INTO t VALUES (1);")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_EQ(setup_reply.find("ERROR"), std::string::npos) << setup_reply;

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    auto run_describe_execute = [&](const std::string& sql,
                                    const std::string& expected_row_desc) {
      std::string parse_body;
      parse_body.push_back('\0');
      parse_body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&parse_body, 0);

      std::string bind_body;
      bind_body.push_back('\0');
      bind_body.push_back('\0');
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);

      std::string desc_body;
      desc_body.push_back('P');
      desc_body.push_back('\0');

      std::string exec_body;
      exec_body.push_back('\0');
      pgwire::AppendUint32(&exec_body, 0);

      ASSERT_TRUE(SendAll(client, frame('P', parse_body) +
                                      frame('B', bind_body) +
                                      frame('D', desc_body) +
                                      frame('E', exec_body) + frame('S', {})));
      const std::string reply = ReadUntilReady(client);

      size_t pos = 0;
      std::string tags;
      std::string row_desc_body;
      size_t data_row_count = 0;
      while (pos + 5 <= reply.size()) {
        const char tag = reply[pos];
        auto len_or = pgwire::ReadUint32(reply, pos + 1);
        ASSERT_TRUE(len_or.HasValue());
        const size_t body_len = len_or.Value() - 4;
        ASSERT_LE(pos + 5 + body_len, reply.size());
        tags.push_back(tag);
        if (tag == 'T') {
          row_desc_body = reply.substr(pos + 5, body_len);
        } else if (tag == 'D') {
          ++data_row_count;
        }
        pos += 5 + body_len;
      }
      EXPECT_EQ(tags.substr(0, 3), "12T") << "sql=" << sql << " tags=" << tags;
      EXPECT_EQ(tags.find('n'), std::string::npos)
          << "sql=" << sql << " tags=" << tags;
      EXPECT_EQ(tags.find('E'), std::string::npos)
          << "sql=" << sql << " tags=" << tags;
      EXPECT_GE(data_row_count, 1U) << "sql=" << sql;
      EXPECT_EQ(tags.substr(tags.size() - 2), "CZ")
          << "sql=" << sql << " tags=" << tags;
      EXPECT_NE(row_desc_body.find(expected_row_desc), std::string::npos)
          << "sql=" << sql;
    };

    run_describe_execute("EXPLAIN SELECT k FROM t", "QUERY PLAN");
    run_describe_execute("EXPLAIN ANALYZE SELECT k FROM t", "QUERY PLAN");
    run_describe_execute("WITH cte AS (SELECT k FROM t) SELECT k FROM cte",
                         "k");

    close(client);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     CatalogChangeRejectedWhileSuspendedPortalHoldsImplicitTransaction) {
  const std::string path =
      "postgres_server_ddl_portal_quiescence-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage(
            "CREATE TABLE t (k INT64); INSERT INTO t VALUES (1), (2);")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_EQ(setup_reply.find("ERROR"), std::string::npos) << setup_reply;

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    std::string parse_body;
    parse_body.append("q_hold", 7);
    const std::string hold_sql = "SELECT k FROM t";
    parse_body.append(hold_sql.c_str(), hold_sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.append("p_hold", 7);
    bind_body.append("q_hold", 7);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    std::string exec_one;
    exec_one.append("p_hold", 7);
    pgwire::AppendUint32(&exec_one, 1);

    // Suspend the portal inside an implicit transaction using Flush (before
    // Sync closes it), then verify another session's catalog change is
    // rejected with 55006 until Sync ends the implicit transaction.
    ASSERT_TRUE(SendAll(client, frame('P', parse_body) + frame('B', bind_body) +
                                    frame('E', exec_one) + frame('H', {})));
    std::string suspend_reply;
    for (int i = 0; i < 40 && suspend_reply.find('s') == std::string::npos;
         ++i) {
      pollfd pfd{.fd = client, .events = POLLIN, .revents = 0};
      if (poll(&pfd, 1, 1000) <= 0) {
        break;
      }
      std::array<char, 4096> buf{};
      const ssize_t n = recv(client, buf.data(), buf.size(), 0);
      if (n <= 0) {
        break;
      }
      suspend_reply.append(buf.data(), static_cast<size_t>(n));
    }
    ASSERT_NE(suspend_reply.find('s'), std::string::npos) << suspend_reply;

    const int ddl_client = ConnectClient(server.BoundPort());
    ASSERT_GE(ddl_client, 0);

    ASSERT_TRUE(
        SendAll(ddl_client, QueryMessage("CREATE INDEX idx_t_k ON t(k);")));
    const std::string simple_ddl_reply = ReadUntilReady(ddl_client);

    EXPECT_NE(simple_ddl_reply.find("55006"), std::string::npos)
        << simple_ddl_reply;

    std::string ddl_parse;
    ddl_parse.push_back('\0');
    const std::string ddl_sql = "CREATE INDEX idx_t_k ON t(k)";
    ddl_parse.append(ddl_sql.c_str(), ddl_sql.size() + 1);
    pgwire::AppendUint16(&ddl_parse, 0);

    std::string ddl_bind;
    ddl_bind.push_back('\0');
    ddl_bind.push_back('\0');
    pgwire::AppendUint16(&ddl_bind, 0);
    pgwire::AppendUint16(&ddl_bind, 0);
    pgwire::AppendUint16(&ddl_bind, 0);

    std::string ddl_exec;
    ddl_exec.push_back('\0');
    pgwire::AppendUint32(&ddl_exec, 0);

    ASSERT_TRUE(SendAll(ddl_client, frame('P', ddl_parse) +
                                        frame('B', ddl_bind) +
                                        frame('E', ddl_exec) + frame('S', {})));
    const std::string ext_ddl_reply = ReadUntilReady(ddl_client);

    EXPECT_NE(ext_ddl_reply.find("55006"), std::string::npos) << ext_ddl_reply;

    // Sync closes the implicit transaction and its suspended portal.
    ASSERT_TRUE(SendAll(client, frame('S', {})));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('I'));

    ASSERT_TRUE(
        SendAll(ddl_client, QueryMessage("CREATE INDEX idx_t_k ON t(k);")));
    const std::string ok_ddl_reply = ReadUntilReady(ddl_client);

    EXPECT_EQ(ok_ddl_reply.find("55006"), std::string::npos) << ok_ddl_reply;
    EXPECT_NE(ok_ddl_reply.find("CREATE INDEX"), std::string::npos)
        << ok_ddl_reply;

    close(ddl_client);
    close(client);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, SetTransactionModeSwapClosesSuspendedPortals) {
  const std::string path =
      "postgres_server_set_txn_portal_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage(
            "CREATE TABLE t (k INT64); INSERT INTO t VALUES (1), (2);")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_EQ(setup_reply.find("ERROR"), std::string::npos) << setup_reply;

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('T'));

    std::string parse_body;
    parse_body.append("q_ro", 5);
    const std::string select_sql = "SELECT k FROM t ORDER BY k";
    parse_body.append(select_sql.c_str(), select_sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.append("p_ro", 5);
    bind_body.append("q_ro", 5);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    std::string exec_one;
    exec_one.append("p_ro", 5);
    pgwire::AppendUint32(&exec_one, 1);

    ASSERT_TRUE(SendAll(client, frame('P', parse_body) + frame('B', bind_body) +
                                    frame('E', exec_one) + frame('S', {})));
    const std::string suspend_ro = ReadUntilReady(client);
    ASSERT_NE(suspend_ro.find('s'), std::string::npos) << suspend_ro;
    ASSERT_EQ(suspend_ro.back(), 'T') << suspend_ro;

    ASSERT_TRUE(SendAll(client, QueryMessage("SET TRANSACTION READ ONLY;")));
    const std::string set_ro_reply = ReadUntilReady(client);
    ASSERT_NE(set_ro_reply.find("SET"), std::string::npos) << set_ro_reply;
    ASSERT_EQ(set_ro_reply.back(), 'T') << set_ro_reply;

    std::string exec_rest;
    exec_rest.append("p_ro", 5);
    pgwire::AppendUint32(&exec_rest, 0);
    ASSERT_TRUE(SendAll(client, frame('E', exec_rest) + frame('S', {})));
    const std::string after_ro_reply = ReadUntilReady(client);

    EXPECT_NE(after_ro_reply.find("SELECT 1"), std::string::npos)
        << after_ro_reply;
    EXPECT_EQ(after_ro_reply.back(), 'T') << after_ro_reply;

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('I'));

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN READ ONLY;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('T'));

    std::string bind_rw;
    bind_rw.append("p_rw", 5);
    bind_rw.append("q_ro", 5);
    pgwire::AppendUint16(&bind_rw, 0);
    pgwire::AppendUint16(&bind_rw, 0);
    pgwire::AppendUint16(&bind_rw, 0);

    std::string exec_rw_one;
    exec_rw_one.append("p_rw", 5);
    pgwire::AppendUint32(&exec_rw_one, 1);

    ASSERT_TRUE(SendAll(client, frame('B', bind_rw) + frame('E', exec_rw_one) +
                                    frame('S', {})));
    const std::string suspend_rw = ReadUntilReady(client);
    ASSERT_NE(suspend_rw.find('s'), std::string::npos) << suspend_rw;
    ASSERT_EQ(suspend_rw.back(), 'T') << suspend_rw;

    std::string set_parse;
    set_parse.append("q_set", 6);
    const std::string set_sql = "SET TRANSACTION READ WRITE";
    set_parse.append(set_sql.c_str(), set_sql.size() + 1);
    pgwire::AppendUint16(&set_parse, 0);

    std::string set_bind;
    set_bind.append("p_set", 6);
    set_bind.append("q_set", 6);
    pgwire::AppendUint16(&set_bind, 0);
    pgwire::AppendUint16(&set_bind, 0);
    pgwire::AppendUint16(&set_bind, 0);

    std::string set_exec;
    set_exec.append("p_set", 6);
    pgwire::AppendUint32(&set_exec, 0);

    ASSERT_TRUE(SendAll(client, frame('P', set_parse) + frame('B', set_bind) +
                                    frame('E', set_exec) + frame('S', {})));
    const std::string set_rw_reply = ReadUntilReady(client);
    ASSERT_NE(set_rw_reply.find("25001"), std::string::npos) << set_rw_reply;
    ASSERT_EQ(set_rw_reply.back(), 'E') << set_rw_reply;

    std::string exec_rw_rest;
    exec_rw_rest.append("p_rw", 5);
    pgwire::AppendUint32(&exec_rw_rest, 0);
    ASSERT_TRUE(SendAll(client, frame('E', exec_rw_rest) + frame('S', {})));
    const std::string after_rw_reply = ReadUntilReady(client);

    EXPECT_NE(after_rw_reply.find("25P02"), std::string::npos)
        << after_rw_reply;

    close(client);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, SimpleQueryDestroysUnnamedStatementAndPortal) {
  const std::string path =
      "postgres_server_simple_destroys_unnamed-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    auto make_parse = [](const std::string& name, const std::string& sql) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_bind = [](const std::string& portal, const std::string& stmt) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      body.append(stmt.c_str(), stmt.size() + 1);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_describe = [](char target, const std::string& name) {
      std::string body;
      body.push_back(target);
      body.append(name.c_str(), name.size() + 1);
      return body;
    };
    auto make_exec = [](const std::string& portal) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      pgwire::AppendUint32(&body, 0);
      return body;
    };

    // Wrap in an explicit transaction so named portals survive Sync;
    // named statement & portal should still survive a Simple Query.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('T'));

    ASSERT_TRUE(SendAll(client, frame('P', make_parse("named", "SELECT 9")) +
                                    frame('B', make_bind("p_named", "named")) +
                                    frame('P', make_parse("", "SELECT 1")) +
                                    frame('B', make_bind("", "")) +
                                    frame('D', make_describe('P', "")) +
                                    frame('S', {})));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_EQ(setup_reply.find("ERROR"), std::string::npos) << setup_reply;

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 2")));
    const std::string simple_reply = ReadUntilReady(client);
    ASSERT_NE(simple_reply.find("SELECT 1"), std::string::npos) << simple_reply;

    // Unnamed portal and unnamed statement must be gone.
    ASSERT_TRUE(SendAll(client, frame('E', make_exec("")) + frame('S', {})));
    const std::string exec_unnamed = ReadUntilReady(client);
    EXPECT_NE(exec_unnamed.find("34000"), std::string::npos) << exec_unnamed;

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK; BEGIN;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('T'));

    ASSERT_TRUE(SendAll(client, frame('B', make_bind("p_named", "named")) +
                                    frame('P', make_parse("", "SELECT 1")) +
                                    frame('S', {})));
    ASSERT_EQ(ReadUntilReady(client).find("ERROR"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 2")));
    ASSERT_NE(ReadUntilReady(client).find("SELECT 1"), std::string::npos);

    // Unnamed statement must be gone; named portal survives.
    ASSERT_TRUE(
        SendAll(client, frame('E', make_exec("p_named")) + frame('S', {})));
    const std::string exec_named = ReadUntilReady(client);
    EXPECT_NE(exec_named.find(std::string("D\0\0\0\x0b\0\x01\0\0\0\x01"
                                          "9",
                                          12)),
              std::string::npos)
        << exec_named;

    ASSERT_TRUE(
        SendAll(client, frame('D', make_describe('S', "")) + frame('S', {})));
    const std::string desc_unnamed = ReadUntilReady(client);
    EXPECT_NE(desc_unnamed.find("26000"), std::string::npos) << desc_unnamed;

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('I'));

    // Cached literal Simple Query path must also destroy unnamed statement.
    ASSERT_TRUE(SendAll(
        client, frame('P', make_parse("", "SELECT 7")) + frame('S', {})));
    ASSERT_EQ(ReadUntilReady(client).find("ERROR"), std::string::npos);

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 2")));
    ASSERT_NE(ReadUntilReady(client).find("SELECT 1"), std::string::npos);

    ASSERT_TRUE(
        SendAll(client, frame('D', make_describe('S', "")) + frame('S', {})));
    const std::string desc_after_cached = ReadUntilReady(client);
    EXPECT_NE(desc_after_cached.find("26000"), std::string::npos)
        << desc_after_cached;

    close(client);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, CloseStatementImplicitlyClosesDerivedPortals) {
  const std::string path =
      "postgres_server_close_stmt_closes_portals-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    auto make_parse = [](const std::string& name, const std::string& sql) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_bind = [](const std::string& portal, const std::string& stmt) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      body.append(stmt.c_str(), stmt.size() + 1);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_close = [](char target, const std::string& name) {
      std::string body;
      body.push_back(target);
      body.append(name.c_str(), name.size() + 1);
      return body;
    };
    auto make_exec = [](const std::string& portal) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      pgwire::AppendUint32(&body, 0);
      return body;
    };

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('T'));

    ASSERT_TRUE(SendAll(
        client, frame('P', make_parse("stmt", "SELECT 3")) +
                    frame('B', make_bind("port", "stmt")) +
                    frame('P', make_parse("other", "SELECT 4")) +
                    frame('B', make_bind("other_port", "other")) +
                    frame('C', make_close('S', "stmt")) + frame('S', {})));
    const std::string close_reply = ReadUntilReady(client);
    ASSERT_NE(close_reply.find('3'), std::string::npos) << close_reply;
    ASSERT_EQ(close_reply.find("ERROR"), std::string::npos) << close_reply;

    ASSERT_TRUE(
        SendAll(client, frame('E', make_exec("other_port")) + frame('S', {})));
    const std::string exec_other = ReadUntilReady(client);
    EXPECT_NE(exec_other.find(std::string("D\0\0\0\x0b\0\x01\0\0\0\x01"
                                          "4",
                                          12)),
              std::string::npos)
        << exec_other;

    ASSERT_TRUE(
        SendAll(client, frame('E', make_exec("port")) + frame('S', {})));
    const std::string exec_closed = ReadUntilReady(client);
    EXPECT_NE(exec_closed.find("34000"), std::string::npos) << exec_closed;

    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_TRUE(ReadUntilReady(client).ends_with('I'));

    close(client);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, DisconnectCancelsInFlightQueryAndReleasesWriteIntent) {
  const std::string path =
      "postgres_server_disconnect_cancel_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 1;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int setup = ConnectClient(server.BoundPort());
    ASSERT_GE(setup, 0);
    ASSERT_TRUE(SendAll(
        setup,
        QueryMessage(
            "CREATE TABLE cancel_on_disconnect (id INT64, val INT64);")));
    ASSERT_FALSE(ReadUntilReady(setup).empty());
    for (int64_t batch = 0; batch < 4; ++batch) {
      std::string insert = "INSERT INTO cancel_on_disconnect VALUES ";
      for (int64_t offset = 0; offset < 500; ++offset) {
        if (offset != 0) {
          insert += ',';
        }
        const int64_t id = (batch * 500) + offset + 1;
        insert += "(" + std::to_string(id) + ", " + std::to_string(id) + ")";
      }
      insert += ';';
      ASSERT_TRUE(SendAll(setup, QueryMessage(insert)));
      ASSERT_FALSE(ReadUntilReady(setup).empty());
    }
    close(setup);

    const int client_a = ConnectClient(server.BoundPort());
    ASSERT_GE(client_a, 0);
    const int client_b = ConnectClient(server.BoundPort());
    ASSERT_GE(client_b, 0);

    ASSERT_TRUE(SendAll(client_a, QueryMessage("BEGIN;")));
    ASSERT_TRUE(ReadUntilReady(client_a).ends_with('T'));
    ASSERT_TRUE(SendAll(
        client_a,
        QueryMessage(
            "UPDATE cancel_on_disconnect SET val = 999 WHERE id = 1;")));
    const std::string update_a = ReadUntilReady(client_a);
    ASSERT_NE(update_a.find("UPDATE 1"), std::string::npos) << update_a;
    ASSERT_EQ(update_a.back(), 'T');

    std::string long_query;
    for (int i = 0; i < 200; ++i) {
      long_query += "SELECT SUM(val) FROM cancel_on_disconnect WHERE val > 0; ";
    }

    ASSERT_TRUE(SendAll(client_a, QueryMessage(long_query)));
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    linger abortive_close{};
    abortive_close.l_onoff = 1;
    abortive_close.l_linger = 0;
    ASSERT_EQ(setsockopt(client_a, SOL_SOCKET, SO_LINGER, &abortive_close,
                         sizeof(abortive_close)),
              0);
    close(client_a);

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    std::string update_b;
    bool updated = false;
    while (std::chrono::steady_clock::now() < deadline) {
      ASSERT_TRUE(SendAll(
          client_b,
          QueryMessage(
              "UPDATE cancel_on_disconnect SET val = 42 WHERE id = 1;")));
      update_b = ReadUntilReady(client_b);
      if (update_b.find("UPDATE 1") != std::string::npos) {
        updated = true;
        break;
      }
      ASSERT_NE(update_b.find("40001"), std::string::npos) << update_b;
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    EXPECT_TRUE(updated) << "write-intent lock was not released promptly: "
                         << update_b;
    ASSERT_TRUE(SendAll(
        client_b,
        QueryMessage("SELECT val FROM cancel_on_disconnect WHERE id = 1;")));
    const std::string verify = ReadUntilReady(client_b);
    EXPECT_NE(verify.find("42"), std::string::npos) << verify;
    EXPECT_EQ(verify.find("999"), std::string::npos) << verify;
    close(client_b);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, NegotiateProtocolVersionSendsFullProtocolVersion30) {
  const std::string path = "pg_negotiate_v32_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::thread server_thread([&]() { run_result = server.Run(&run_error); });

    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(fd, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)), 0);

    std::string startup;
    pgwire::AppendUint32(&startup, 0);
    pgwire::AppendUint32(&startup, pgwire::kProtocolVersion30 + 2U);
    startup.append("user\0test\0database\0test\0_pq_.foo\0bar\0\0", 38);
    const auto startup_size = static_cast<uint32_t>(startup.size());
    startup[0] = static_cast<char>((startup_size >> 24U) & 0xffU);
    startup[1] = static_cast<char>((startup_size >> 16U) & 0xffU);
    startup[2] = static_cast<char>((startup_size >> 8U) & 0xffU);
    startup[3] = static_cast<char>(startup_size & 0xffU);

    ASSERT_TRUE(SendAll(fd, startup));
    const std::string handshake = ReadUntilReady(fd);
    ASSERT_FALSE(handshake.empty());

    bool found_negotiate = false;
    size_t cursor = 0;
    while (cursor + 5 <= handshake.size()) {
      const StatusOr<uint32_t> len = pgwire::ReadUint32(handshake, cursor + 1);
      ASSERT_TRUE(len.HasValue());
      ASSERT_LE(cursor + 1 + len.Value(), handshake.size());
      if (handshake[cursor] == 'v') {
        found_negotiate = true;
        const StatusOr<uint32_t> newest_minor =
            pgwire::ReadUint32(handshake, cursor + 5);
        ASSERT_TRUE(newest_minor.HasValue());
        EXPECT_EQ(newest_minor.Value(), pgwire::kProtocolVersion30);
        const StatusOr<uint32_t> opt_count =
            pgwire::ReadUint32(handshake, cursor + 9);
        ASSERT_TRUE(opt_count.HasValue());
        EXPECT_EQ(opt_count.Value(), 1U);
        EXPECT_NE(handshake.find("_pq_.foo", cursor), std::string::npos);
        break;
      }
      cursor += 1 + len.Value();
    }
    EXPECT_TRUE(found_negotiate);

    ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 1;")));
    const std::string reply = ReadUntilReady(fd);
    EXPECT_TRUE(ErrorPayloads(reply).empty()) << ErrorPayloads(reply);
    EXPECT_NE(reply.find("SELECT 1"), std::string::npos);

    close(fd);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, MapsUnknownColumnNotNullAndUnknownFunctionSqlStates) {
  const std::string path = "pg_sqlstate_map_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::thread server_thread([&]() { run_result = server.Run(&run_error); });

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TABLE sqlstate_t (a INT64 NOT NULL);")));
    EXPECT_TRUE(ErrorPayloads(ReadUntilReady(client)).empty());
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO sqlstate_t VALUES (1);")));
    EXPECT_TRUE(ErrorPayloads(ReadUntilReady(client)).empty());

    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT missing_col FROM sqlstate_t;")));
    const std::string unknown_col = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(unknown_col.find("42703"), std::string::npos) << unknown_col;

    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT a FROM missing_table_xyz;")));
    const std::string unknown_tbl = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(unknown_tbl.find("42P01"), std::string::npos) << unknown_tbl;

    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO sqlstate_t VALUES (NULL);")));
    const std::string not_null_ins = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(not_null_ins.find("23502"), std::string::npos) << not_null_ins;

    ASSERT_TRUE(
        SendAll(client, QueryMessage("UPDATE sqlstate_t SET a = NULL;")));
    const std::string not_null_upd = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(not_null_upd.find("23502"), std::string::npos) << not_null_upd;

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT no_such_func_xyz(1);")));
    const std::string unknown_fn = ErrorPayloads(ReadUntilReady(client));
    EXPECT_NE(unknown_fn.find("42883"), std::string::npos) << unknown_fn;

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, ExtendedQueryParseAndExecuteWithVectorNParam) {
  const std::string path = "pg_vec_param_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage(
            "CREATE TABLE ext_vec3 (id INT64, v VECTOR(3)); "
            "INSERT INTO ext_vec3 VALUES (1, CAST('[1,0,0]' AS VECTOR(3))), "
            "(2, CAST('[0,1,0]' AS VECTOR(3)));")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client)).empty());

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    std::string parse_body;
    parse_body.append("vq1", 4);
    const std::string sql =
        "SELECT id FROM ext_vec3 WHERE cosine_distance(v, $1) < 0.5 ORDER BY "
        "id";
    parse_body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 1);
    pgwire::AppendUint32(&parse_body, pgwire::kPgVectorTypeOid);

    std::string desc_stmt_body;
    desc_stmt_body.push_back('S');
    desc_stmt_body.append("vq1", 4);

    std::string bind_body;
    bind_body.append("vp1", 4);
    bind_body.append("vq1", 4);
    pgwire::AppendUint16(&bind_body, 1);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 1);
    const std::string vec_text = "[1,0,0]";
    pgwire::AppendUint32(&bind_body, static_cast<uint32_t>(vec_text.size()));
    bind_body.append(vec_text);
    pgwire::AppendUint16(&bind_body, 0);

    std::string exec_body;
    exec_body.append("vp1", 4);
    pgwire::AppendUint32(&exec_body, 0);

    const std::string pipeline =
        frame('P', parse_body) + frame('D', desc_stmt_body) +
        frame('B', bind_body) + frame('E', exec_body) + frame('S', {});
    ASSERT_TRUE(SendAll(client, pipeline));
    const std::string reply = ReadUntilReady(client);

    EXPECT_TRUE(ErrorPayloads(reply).empty()) << ErrorPayloads(reply);
    EXPECT_NE(reply.find("SELECT 1"), std::string::npos);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     DescribeAndExecuteEmitMatchingOidsForExpressionsAndTypedParams) {
  const std::string path = "pg_desc_oids_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    struct DescribedField {
      std::string name;
      uint32_t oid{0};
      uint16_t format{0};
    };
    auto extract_row_descriptions =
        [](const std::string& wire) -> std::vector<DescribedField> {
      std::vector<DescribedField> out;
      size_t cursor = 0;
      while (cursor + 5 <= wire.size()) {
        const auto len = pgwire::ReadUint32(wire, cursor + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            cursor + 1 + len.Value() > wire.size()) {
          break;
        }
        if (wire[cursor] == 'T') {
          size_t name_pos = cursor + 7;
          size_t name_end = name_pos;
          while (name_end < cursor + 1 + len.Value() &&
                 wire[name_end] != '\0') {
            ++name_end;
          }
          const auto oid = pgwire::ReadUint32(wire, name_end + 1 + 6);
          const auto fmt = pgwire::ReadUint16(wire, name_end + 1 + 16);
          if (oid.HasValue() && fmt.HasValue()) {
            out.push_back(DescribedField{
                .name =
                    std::string(wire.data() + name_pos, name_end - name_pos),
                .oid = oid.Value(),
                .format = fmt.Value(),
            });
          }
        }
        cursor += 1 + len.Value();
      }
      return out;
    };
    auto extract_first_datarow_cell =
        [](const std::string& wire) -> std::optional<std::string> {
      size_t cursor = 0;
      while (cursor + 5 <= wire.size()) {
        const auto len = pgwire::ReadUint32(wire, cursor + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            cursor + 1 + len.Value() > wire.size()) {
          break;
        }
        if (wire[cursor] == 'D' && len.Value() >= 10) {
          const auto cell_len = pgwire::ReadUint32(wire, cursor + 7);
          if (cell_len.HasValue() &&
              cursor + 11 + cell_len.Value() <= cursor + 1 + len.Value()) {
            return std::string(wire.data() + cursor + 11, cell_len.Value());
          }
        }
        cursor += 1 + len.Value();
      }
      return std::nullopt;
    };
    auto make_parse = [&](const std::string& name, const std::string& sql,
                          const std::vector<uint32_t>& oids) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, static_cast<uint16_t>(oids.size()));
      for (const uint32_t oid : oids) {
        pgwire::AppendUint32(&body, oid);
      }
      return frame('P', body);
    };
    auto make_desc = [&](char target, const std::string& name) {
      std::string body;
      body.push_back(target);
      body.append(name.c_str(), name.size() + 1);
      return frame('D', body);
    };
    auto make_bind = [&](const std::string& portal, const std::string& stmt,
                         const std::vector<uint16_t>& pfmts,
                         const std::vector<std::string>& params,
                         const std::vector<uint16_t>& rfmts) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      body.append(stmt.c_str(), stmt.size() + 1);
      pgwire::AppendUint16(&body, static_cast<uint16_t>(pfmts.size()));
      for (const uint16_t f : pfmts) {
        pgwire::AppendUint16(&body, f);
      }
      pgwire::AppendUint16(&body, static_cast<uint16_t>(params.size()));
      for (const std::string& p : params) {
        pgwire::AppendUint32(&body, static_cast<uint32_t>(p.size()));
        body.append(p);
      }
      pgwire::AppendUint16(&body, static_cast<uint16_t>(rfmts.size()));
      for (const uint16_t f : rfmts) {
        pgwire::AppendUint16(&body, f);
      }
      return frame('B', body);
    };
    auto make_exec = [&](const std::string& portal) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      pgwire::AppendUint32(&body, 0);
      return frame('E', body);
    };

    // 1) Expression column: SELECT 1+1 AS x -> Describe(S), Describe(P), and
    // Execute all emit INT8 OID (20), both text and binary.
    ASSERT_TRUE(
        SendAll(client, make_parse("s_expr", "SELECT 1+1 AS x", {}) +
                            make_desc('S', "s_expr") +
                            make_bind("p_expr_t", "s_expr", {}, {}, {}) +
                            make_exec("p_expr_t") + frame('S', {})));
    const std::string expr_text_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(expr_text_reply).empty())
        << ErrorPayloads(expr_text_reply);
    const auto expr_text_fields = extract_row_descriptions(expr_text_reply);
    ASSERT_EQ(expr_text_fields.size(), 2U);
    EXPECT_EQ(expr_text_fields[0].name, "x");
    EXPECT_EQ(expr_text_fields[0].oid, 20U);
    EXPECT_EQ(expr_text_fields[0].format, 0U);
    EXPECT_EQ(expr_text_fields[1].name, "x");
    EXPECT_EQ(expr_text_fields[1].oid, 20U);
    EXPECT_EQ(expr_text_fields[1].format, 0U);
    EXPECT_EQ(extract_first_datarow_cell(expr_text_reply), "2");

    ASSERT_TRUE(SendAll(client, make_bind("p_expr_b", "s_expr", {}, {}, {1}) +
                                    make_desc('P', "p_expr_b") +
                                    make_exec("p_expr_b") + frame('S', {})));
    const std::string expr_bin_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(expr_bin_reply).empty())
        << ErrorPayloads(expr_bin_reply);
    const auto expr_bin_fields = extract_row_descriptions(expr_bin_reply);
    ASSERT_EQ(expr_bin_fields.size(), 1U);
    EXPECT_EQ(expr_bin_fields[0].name, "x");
    EXPECT_EQ(expr_bin_fields[0].oid, 20U);
    EXPECT_EQ(expr_bin_fields[0].format, 1U);
    auto append_be64 = [](std::string* out, uint64_t val) {
      pgwire::AppendUint32(out, static_cast<uint32_t>(val >> 32U));
      pgwire::AppendUint32(out, static_cast<uint32_t>(val & 0xFFFFFFFFULL));
    };
    std::string expected_two_be;
    append_be64(&expected_two_be, 2ULL);
    EXPECT_EQ(extract_first_datarow_cell(expr_bin_reply), expected_two_be);

    // 2) Typed parameter: SELECT $1 AS p (paramTypes=int8) -> Describe(S),
    // Describe(P), and Execute all emit INT8 OID (20) in text and binary modes.
    ASSERT_TRUE(SendAll(
        client, make_parse("s_param", "SELECT $1 AS p", {20U}) +
                    make_desc('S', "s_param") +
                    make_bind("p_param_t", "s_param", {0}, {"41"}, {0}) +
                    make_exec("p_param_t") + frame('S', {})));
    const std::string param_text_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(param_text_reply).empty())
        << ErrorPayloads(param_text_reply);
    const auto param_text_fields = extract_row_descriptions(param_text_reply);
    ASSERT_EQ(param_text_fields.size(), 2U);
    EXPECT_EQ(param_text_fields[0].name, "p");
    EXPECT_EQ(param_text_fields[0].oid, 20U);
    EXPECT_EQ(param_text_fields[1].name, "p");
    EXPECT_EQ(param_text_fields[1].oid, 20U);
    EXPECT_EQ(extract_first_datarow_cell(param_text_reply), "41");

    std::string bin_41;
    append_be64(&bin_41, 41ULL);
    ASSERT_TRUE(
        SendAll(client, make_bind("p_param_b", "s_param", {1}, {bin_41}, {1}) +
                            make_desc('P', "p_param_b") +
                            make_exec("p_param_b") + frame('S', {})));
    const std::string param_bin_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(param_bin_reply).empty())
        << ErrorPayloads(param_bin_reply);
    const auto param_bin_fields = extract_row_descriptions(param_bin_reply);
    ASSERT_EQ(param_bin_fields.size(), 1U);
    EXPECT_EQ(param_bin_fields[0].name, "p");
    EXPECT_EQ(param_bin_fields[0].oid, 20U);
    EXPECT_EQ(param_bin_fields[0].format, 1U);
    EXPECT_EQ(extract_first_datarow_cell(param_bin_reply), bin_41);

    // 3) Unaliased parameter: dummy/bound literals must not leak into column
    // names in Describe(S) or Describe(P).
    ASSERT_TRUE(SendAll(
        client, make_parse("s_unaliased", "SELECT $1", {20U}) +
                    make_desc('S', "s_unaliased") +
                    make_bind("p_unaliased", "s_unaliased", {0}, {"77"}, {0}) +
                    make_desc('P', "p_unaliased") + make_exec("p_unaliased") +
                    frame('S', {})));
    const std::string unaliased_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(unaliased_reply).empty())
        << ErrorPayloads(unaliased_reply);
    const auto unaliased_fields = extract_row_descriptions(unaliased_reply);
    ASSERT_EQ(unaliased_fields.size(), 2U);
    EXPECT_EQ(unaliased_fields[0].name, "?column?");
    EXPECT_EQ(unaliased_fields[0].oid, 20U);
    EXPECT_EQ(unaliased_fields[1].name, "?column?");
    EXPECT_EQ(unaliased_fields[1].oid, 20U);

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ReExecuteCompletedPortalInTransactionReturnsEmptyAndKeepsTxnOpen) {
  const std::string path = "pg_reexec_portal_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE completed_portal_t (id INT64); "
                     "INSERT INTO completed_portal_t VALUES (1), (2);")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client)).empty());

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    auto count_tag = [](const std::string& wire, char want_tag) -> size_t {
      size_t count = 0;
      size_t cursor = 0;
      while (cursor + 5 <= wire.size()) {
        const auto len = pgwire::ReadUint32(wire, cursor + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            cursor + 1 + len.Value() > wire.size()) {
          break;
        }
        if (wire[cursor] == want_tag) {
          ++count;
        }
        cursor += 1 + len.Value();
      }
      return count;
    };
    auto ready_status = [](const std::string& wire) -> char {
      size_t cursor = 0;
      char status = '\0';
      while (cursor + 5 <= wire.size()) {
        const auto len = pgwire::ReadUint32(wire, cursor + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            cursor + 1 + len.Value() > wire.size()) {
          break;
        }
        if (wire[cursor] == 'Z' && len.Value() == 5) {
          status = wire[cursor + 5];
        }
        cursor += 1 + len.Value();
      }
      return status;
    };

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    const std::string begin_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(begin_reply).empty())
        << ErrorPayloads(begin_reply);
    ASSERT_EQ(ready_status(begin_reply), 'T');

    std::string parse_body;
    parse_body.append("s_pt2", 6);
    const std::string sql = "SELECT id FROM completed_portal_t ORDER BY id";
    parse_body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.append("pt2", 4);
    bind_body.append("s_pt2", 6);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    std::string exec_body;
    exec_body.append("pt2", 4);
    pgwire::AppendUint32(&exec_body, 0);

    ASSERT_TRUE(SendAll(client, frame('P', parse_body) + frame('B', bind_body) +
                                    frame('E', exec_body) + frame('S', {})));
    const std::string first_exec = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(first_exec).empty()) << ErrorPayloads(first_exec);
    EXPECT_EQ(count_tag(first_exec, 'D'), 2U);
    EXPECT_NE(first_exec.find("SELECT 2"), std::string::npos);
    EXPECT_EQ(ready_status(first_exec), 'T');

    ASSERT_TRUE(SendAll(client, frame('E', exec_body) + frame('S', {})));
    const std::string reexec = ReadUntilReady(client);

    EXPECT_TRUE(ErrorPayloads(reexec).empty()) << ErrorPayloads(reexec);
    EXPECT_EQ(count_tag(reexec, 'D'), 0U);
    EXPECT_NE(reexec.find("SELECT 0"), std::string::npos) << reexec;
    EXPECT_EQ(ready_status(reexec), 'T');

    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO completed_portal_t VALUES "
                                     "(3);")));
    const std::string insert_reply = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(insert_reply).empty())
        << ErrorPayloads(insert_reply);
    EXPECT_EQ(ready_status(insert_reply), 'T');

    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    const std::string commit_reply = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(commit_reply).empty())
        << ErrorPayloads(commit_reply);
    EXPECT_NE(commit_reply.find("COMMIT"), std::string::npos) << commit_reply;
    EXPECT_EQ(commit_reply.find("ROLLBACK"), std::string::npos) << commit_reply;
    EXPECT_EQ(ready_status(commit_reply), 'I');

    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT COUNT(*) FROM completed_portal_t;")));
    const std::string count_reply = ReadUntilReady(client);
    EXPECT_TRUE(ErrorPayloads(count_reply).empty())
        << ErrorPayloads(count_reply);
    EXPECT_NE(count_reply.find('3'), std::string::npos) << count_reply;

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, BoolColumnsAndExpressionsUseBoolOidAndWireFormat) {
  const std::string path = "postgres_server_bool_wire-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    struct WireCol {
      std::string name;
      uint32_t oid{0};
      int16_t len{0};
      uint16_t format{0};
    };
    auto parse_row_descs = [](std::string_view wire) {
      std::vector<std::vector<WireCol>> descs;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const auto len = pgwire::ReadUint32(wire, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > wire.size()) {
          break;
        }
        if (tag == 'T') {
          const std::string_view msg = wire.substr(pos, 1 + len.Value());
          const uint16_t count = pgwire::ReadUint16(msg, 5).Value();
          size_t off = 7;
          std::vector<WireCol> cols;
          cols.reserve(count);
          for (uint16_t i = 0; i < count; ++i) {
            const size_t nul = msg.find('\0', off);
            WireCol col;
            col.name = std::string(msg.substr(off, nul - off));
            off = nul + 1 + 6;  // skip NUL + table_oid(4) + attr_num(2)
            col.oid = pgwire::ReadUint32(msg, off).Value();
            col.len = std::bit_cast<int16_t>(
                pgwire::ReadUint16(msg, off + 4).Value());
            col.format = pgwire::ReadUint16(msg, off + 10).Value();
            off += 12;
            cols.push_back(std::move(col));
          }
          descs.push_back(std::move(cols));
        }
        pos += 1 + len.Value();
      }
      return descs;
    };
    auto parse_data_rows = [](std::string_view wire) {
      std::vector<std::vector<std::optional<std::string>>> rows;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const auto len = pgwire::ReadUint32(wire, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > wire.size()) {
          break;
        }
        if (tag == 'D') {
          const std::string_view msg = wire.substr(pos, 1 + len.Value());
          const uint16_t count = pgwire::ReadUint16(msg, 5).Value();
          size_t off = 7;
          std::vector<std::optional<std::string>> row;
          row.reserve(count);
          for (uint16_t i = 0; i < count; ++i) {
            const auto cell_len =
                std::bit_cast<int32_t>(pgwire::ReadUint32(msg, off).Value());
            off += 4;
            if (cell_len == -1) {
              row.emplace_back(std::nullopt);
            } else {
              row.emplace_back(
                  std::string(msg.substr(off, static_cast<size_t>(cell_len))));
              off += static_cast<size_t>(cell_len);
            }
          }
          rows.push_back(std::move(row));
        }
        pos += 1 + len.Value();
      }
      return rows;
    };
    auto frame = [](char type, const std::string& body) {
      std::string out;
      out.push_back(type);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE b_tbl (id INT64, flag BOOL);"
                                     "INSERT INTO b_tbl VALUES "
                                     "(1, TRUE), (2, FALSE), (3, NULL);")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(setup_reply).empty())
        << ErrorPayloads(setup_reply);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT id, flag FROM b_tbl ORDER BY id;")));
    const std::string simple_reply = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(simple_reply).empty())
        << ErrorPayloads(simple_reply);
    const auto simple_descs = parse_row_descs(simple_reply);
    ASSERT_EQ(simple_descs.size(), 1U);
    ASSERT_EQ(simple_descs[0].size(), 2U);
    EXPECT_EQ(simple_descs[0][0].name, "id");
    EXPECT_EQ(simple_descs[0][0].oid, 20U);
    EXPECT_EQ(simple_descs[0][0].len, 8);
    EXPECT_EQ(simple_descs[0][1].name, "flag");
    EXPECT_EQ(simple_descs[0][1].oid, 16U);
    EXPECT_EQ(simple_descs[0][1].len, 1);

    const auto simple_rows = parse_data_rows(simple_reply);
    ASSERT_EQ(simple_rows.size(), 3U);
    EXPECT_EQ(simple_rows[0][0], "1");
    EXPECT_EQ(simple_rows[0][1], "t");
    EXPECT_EQ(simple_rows[1][0], "2");
    EXPECT_EQ(simple_rows[1][1], "f");
    EXPECT_EQ(simple_rows[2][0], "3");
    EXPECT_FALSE(simple_rows[2][1].has_value());

    std::string parse_body;
    parse_body.append("s_bool", 7);
    const std::string sel_sql = "SELECT id, flag FROM b_tbl ORDER BY id";
    parse_body.append(sel_sql.c_str(), sel_sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string desc_stmt_body;
    desc_stmt_body.push_back('S');
    desc_stmt_body.append("s_bool", 7);

    std::string bind_body;
    bind_body.append("p_bool", 7);
    bind_body.append("s_bool", 7);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 1);
    pgwire::AppendUint16(&bind_body, 1);  // binary result format for all cols

    std::string exec_body;
    exec_body.append("p_bool", 7);
    pgwire::AppendUint32(&exec_body, 0);

    ASSERT_TRUE(SendAll(client, frame('P', parse_body) +
                                    frame('D', desc_stmt_body) +
                                    frame('B', bind_body) +
                                    frame('E', exec_body) + frame('S', {})));
    const std::string ext_reply = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(ext_reply).empty()) << ErrorPayloads(ext_reply);
    const auto ext_descs = parse_row_descs(ext_reply);
    ASSERT_EQ(ext_descs.size(), 2U);
    for (const auto& cols : ext_descs) {
      ASSERT_EQ(cols.size(), 2U);
      EXPECT_EQ(cols[0].oid, 20U);
      EXPECT_EQ(cols[0].len, 8);
      EXPECT_EQ(cols[1].oid, 16U);
      EXPECT_EQ(cols[1].len, 1);
    }
    EXPECT_EQ(ext_descs[1][0].format, 1U);
    EXPECT_EQ(ext_descs[1][1].format, 1U);

    const auto ext_rows = parse_data_rows(ext_reply);
    ASSERT_EQ(ext_rows.size(), 3U);
    for (const auto& row : ext_rows) {
      ASSERT_EQ(row.size(), 2U);
      const auto& id = row[0];
      if (!id.has_value()) {
        FAIL() << "Expected non-NULL binary result";
      }
      EXPECT_EQ(id->size(), 8U);
    }
    EXPECT_EQ(ext_rows[0][1], std::string("\x01", 1));
    EXPECT_EQ(ext_rows[1][1], std::string("\x00", 1));
    EXPECT_FALSE(ext_rows[2][1].has_value());

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("SELECT 1 = 1 AS eq, TRUE AS lit, FALSE AS fls;")));
    const std::string expr_reply = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(expr_reply).empty()) << ErrorPayloads(expr_reply);
    const auto expr_descs = parse_row_descs(expr_reply);
    ASSERT_EQ(expr_descs.size(), 1U);
    ASSERT_EQ(expr_descs[0].size(), 3U);
    EXPECT_EQ(expr_descs[0][0].name, "eq");
    EXPECT_EQ(expr_descs[0][0].oid, 16U);
    EXPECT_EQ(expr_descs[0][0].len, 1);
    EXPECT_EQ(expr_descs[0][1].name, "lit");
    EXPECT_EQ(expr_descs[0][1].oid, 16U);
    EXPECT_EQ(expr_descs[0][1].len, 1);
    EXPECT_EQ(expr_descs[0][2].name, "fls");
    EXPECT_EQ(expr_descs[0][2].oid, 16U);
    EXPECT_EQ(expr_descs[0][2].len, 1);

    const auto expr_rows = parse_data_rows(expr_reply);
    ASSERT_EQ(expr_rows.size(), 1U);
    EXPECT_EQ(expr_rows[0][0], "t");
    EXPECT_EQ(expr_rows[0][1], "t");
    EXPECT_EQ(expr_rows[0][2], "f");

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, NumericColumnReturnsExactTextAndPgBinaryOid1700) {
  const std::string path = "postgres_server_numeric_wire-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    struct WireCol {
      std::string name;
      uint32_t oid{0};
      int16_t len{0};
      uint16_t format{0};
    };
    auto parse_row_descs = [](std::string_view wire) {
      std::vector<std::vector<WireCol>> descs;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const auto len = pgwire::ReadUint32(wire, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > wire.size()) {
          break;
        }
        if (tag == 'T') {
          const std::string_view msg = wire.substr(pos, 1 + len.Value());
          const uint16_t count = pgwire::ReadUint16(msg, 5).Value();
          size_t off = 7;
          std::vector<WireCol> cols;
          cols.reserve(count);
          for (uint16_t i = 0; i < count; ++i) {
            const size_t nul = msg.find('\0', off);
            WireCol col;
            col.name = std::string(msg.substr(off, nul - off));
            off = nul + 1 + 6;
            col.oid = pgwire::ReadUint32(msg, off).Value();
            col.len = std::bit_cast<int16_t>(
                pgwire::ReadUint16(msg, off + 4).Value());
            col.format = pgwire::ReadUint16(msg, off + 10).Value();
            off += 12;
            cols.push_back(std::move(col));
          }
          descs.push_back(std::move(cols));
        }
        pos += 1 + len.Value();
      }
      return descs;
    };
    auto parse_data_rows = [](std::string_view wire) {
      std::vector<std::vector<std::optional<std::string>>> rows;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const auto len = pgwire::ReadUint32(wire, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > wire.size()) {
          break;
        }
        if (tag == 'D') {
          const std::string_view msg = wire.substr(pos, 1 + len.Value());
          const uint16_t count = pgwire::ReadUint16(msg, 5).Value();
          size_t off = 7;
          std::vector<std::optional<std::string>> row;
          row.reserve(count);
          for (uint16_t i = 0; i < count; ++i) {
            const auto cell_len =
                std::bit_cast<int32_t>(pgwire::ReadUint32(msg, off).Value());
            off += 4;
            if (cell_len == -1) {
              row.emplace_back(std::nullopt);
            } else {
              row.emplace_back(
                  std::string(msg.substr(off, static_cast<size_t>(cell_len))));
              off += static_cast<size_t>(cell_len);
            }
          }
          rows.push_back(std::move(row));
        }
        pos += 1 + len.Value();
      }
      return rows;
    };
    auto frame = [](char type, const std::string& body) {
      std::string out;
      out.push_back(type);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };

    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TABLE num_wire (n NUMERIC(10, 2));"
                             "INSERT INTO num_wire VALUES (1.5), (1.005);")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_TRUE(ErrorPayloads(setup_reply).empty())
        << ErrorPayloads(setup_reply);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT n FROM num_wire ORDER BY n;")));
    const std::string simple_reply = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(simple_reply).empty())
        << ErrorPayloads(simple_reply);
    const auto simple_descs = parse_row_descs(simple_reply);
    ASSERT_EQ(simple_descs.size(), 1U);
    ASSERT_EQ(simple_descs[0].size(), 1U);
    EXPECT_EQ(simple_descs[0][0].name, "n");
    EXPECT_EQ(simple_descs[0][0].oid, pgwire::kPgNumericTypeOid);
    EXPECT_EQ(simple_descs[0][0].len, -1);

    const auto simple_rows = parse_data_rows(simple_reply);
    ASSERT_EQ(simple_rows.size(), 2U);
    EXPECT_EQ(simple_rows[0][0], "1.01");
    EXPECT_EQ(simple_rows[1][0], "1.50");

    std::string parse_body;
    parse_body.append("s_num", 6);
    const std::string sel_sql = "SELECT n FROM num_wire ORDER BY n";
    parse_body.append(sel_sql.c_str(), sel_sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string desc_stmt_body;
    desc_stmt_body.push_back('S');
    desc_stmt_body.append("s_num", 6);

    std::string bind_body;
    bind_body.append("p_num", 6);
    bind_body.append("s_num", 6);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 1);
    pgwire::AppendUint16(&bind_body, 1);  // binary result format

    std::string exec_body;
    exec_body.append("p_num", 6);
    pgwire::AppendUint32(&exec_body, 0);

    ASSERT_TRUE(SendAll(client, frame('P', parse_body) +
                                    frame('D', desc_stmt_body) +
                                    frame('B', bind_body) +
                                    frame('E', exec_body) + frame('S', {})));
    const std::string ext_reply = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(ext_reply).empty()) << ErrorPayloads(ext_reply);
    const auto ext_descs = parse_row_descs(ext_reply);
    ASSERT_EQ(ext_descs.size(), 2U);
    for (const auto& cols : ext_descs) {
      ASSERT_EQ(cols.size(), 1U);
      EXPECT_EQ(cols[0].oid, pgwire::kPgNumericTypeOid);
      EXPECT_EQ(cols[0].len, -1);
    }
    EXPECT_EQ(ext_descs[1][0].format, 1U);

    const auto ext_rows = parse_data_rows(ext_reply);
    ASSERT_EQ(ext_rows.size(), 2U);
    ASSERT_EQ(ext_rows[0].size(), 1U);
    ASSERT_EQ(ext_rows[1].size(), 1U);
    const auto& first_numeric = ext_rows[0][0];
    const auto& second_numeric = ext_rows[1][0];
    if (!first_numeric.has_value() || !second_numeric.has_value()) {
      FAIL() << "Expected non-NULL binary result";
    }
    const auto d0 = Numeric128::FromPgBinary(*first_numeric);
    const auto d1 = Numeric128::FromPgBinary(*second_numeric);
    ASSERT_TRUE(d0.HasValue());
    ASSERT_TRUE(d1.HasValue());
    EXPECT_EQ(d0.Value().ToString(), "1.01");
    EXPECT_EQ(d1.Value().ToString(), "1.5");
    EXPECT_EQ(
        *second_numeric,
        std::string("\x00\x02\x00\x00\x00\x00\x00\x02\x00\x01\x13\x88", 12));

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     SuspendedPortalReleasesIndexMutationGateForConcurrentDml) {
  const std::string path = "pg_server_suspended_portal_gate_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client_a = ConnectClient(server.BoundPort());
    ASSERT_GE(client_a, 0);
    const int client_b = ConnectClient(server.BoundPort());
    ASSERT_GE(client_b, 0);

    ASSERT_TRUE(
        SendAll(client_a, QueryMessage("CREATE TABLE t (k INT, v INT);"
                                       "CREATE INDEX idx_t_k ON t (k);")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client_a)).empty());

    std::string insert_sql = "INSERT INTO t VALUES ";
    for (int i = 0; i < 2000; ++i) {
      if (i > 0) {
        insert_sql += ',';
      }
      insert_sql +=
          "(" + std::to_string(i) + "," + std::to_string(i * 10) + ")";
    }
    insert_sql += ';';
    ASSERT_TRUE(SendAll(client_a, QueryMessage(insert_sql)));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client_a)).empty());

    auto frame = [](char tag, std::string_view body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body.data(), body.size());
      return out;
    };

    ASSERT_TRUE(SendAll(client_a, QueryMessage("BEGIN;")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client_a)).empty());

    std::string parse_body;
    parse_body.append("s_idx", 6);
    const std::string sel_sql = "SELECT k, v FROM t WHERE k >= 0";
    parse_body.append(sel_sql.c_str(), sel_sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.append("p_idx", 6);
    bind_body.append("s_idx", 6);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    std::string exec_2_body;
    exec_2_body.append("p_idx", 6);
    pgwire::AppendUint32(&exec_2_body, 2);

    ASSERT_TRUE(
        SendAll(client_a, frame('P', parse_body) + frame('B', bind_body) +
                              frame('E', exec_2_body) + frame('S', {})));
    const std::string suspend_reply = ReadUntilReady(client_a);

    ASSERT_TRUE(ErrorPayloads(suspend_reply).empty())
        << ErrorPayloads(suspend_reply);
    EXPECT_NE(suspend_reply.find('s'), std::string::npos);

    ASSERT_TRUE(
        SendAll(client_b, QueryMessage("DELETE FROM t WHERE k = 1999;")));
    const std::string delete_reply = ReadUntilReady(client_b);

    ASSERT_TRUE(ErrorPayloads(delete_reply).empty())
        << ErrorPayloads(delete_reply);
    EXPECT_NE(delete_reply.find("DELETE 1"), std::string::npos);

    std::string exec_rest_body;
    exec_rest_body.append("p_idx", 6);
    pgwire::AppendUint32(&exec_rest_body, 0);
    ASSERT_TRUE(SendAll(client_a, frame('E', exec_rest_body) + frame('S', {})));
    const std::string rest_reply = ReadUntilReady(client_a);

    ASSERT_TRUE(ErrorPayloads(rest_reply).empty()) << ErrorPayloads(rest_reply);
    EXPECT_NE(rest_reply.find("SELECT 1998"), std::string::npos);

    ASSERT_TRUE(SendAll(client_a, QueryMessage("COMMIT;")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client_a)).empty());

    close(client_b);
    close(client_a);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, SelectStarFromDerivedTableCteAndViewRowDescription) {
  const std::string path = "pg_server_select_star_meta_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto parse_col_names = [](const std::string& wire) {
      std::vector<std::string> names;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const uint32_t len = pgwire::ReadUint32(wire, pos + 1).Value();
        const size_t body_end = pos + 1 + len;
        if (tag == 'T') {
          size_t off = pos + 5;
          const uint16_t ncols = pgwire::ReadUint16(wire, off).Value();
          off += 2;
          for (uint16_t i = 0; i < ncols; ++i) {
            const size_t nul = wire.find('\0', off);
            names.push_back(wire.substr(off, nul - off));
            off = nul + 1 + 18;
          }
        }
        pos = body_end;
      }
      return names;
    };

    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT * FROM (SELECT 1 AS a, 2 AS b) d;")));
    const std::string derived2 = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(derived2).empty()) << ErrorPayloads(derived2);
    EXPECT_EQ(parse_col_names(derived2), (std::vector<std::string>{"a", "b"}));

    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT * FROM (SELECT 1 AS a) d;")));
    const std::string derived1 = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(derived1).empty()) << ErrorPayloads(derived1);
    EXPECT_EQ(parse_col_names(derived1), (std::vector<std::string>{"a"}));

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("WITH c AS (SELECT 1 AS a, 2 AS b) SELECT * FROM c;")));
    const std::string cte2 = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(cte2).empty()) << ErrorPayloads(cte2);
    EXPECT_EQ(parse_col_names(cte2), (std::vector<std::string>{"a", "b"}));

    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE VIEW v1 AS SELECT 1 AS a, 2 AS b;")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client)).empty());

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT * FROM v1;")));
    const std::string view2 = ReadUntilReady(client);

    ASSERT_TRUE(ErrorPayloads(view2).empty()) << ErrorPayloads(view2);
    EXPECT_EQ(parse_col_names(view2), (std::vector<std::string>{"a", "b"}));

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ClientErrorMessagesHideInternalPrefixesAndIncludeUnknownColumn) {
  const std::string path = "pg_server_error_messages_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(client, QueryMessage("CREATE TABLE tn (id INT);")));
    ASSERT_TRUE(ErrorPayloads(ReadUntilReady(client)).empty());

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT nosuch FROM tn;")));
    const std::string unknown_col_reply = ReadUntilReady(client);
    const std::string unknown_col_err = ErrorPayloads(unknown_col_reply);

    EXPECT_NE(unknown_col_err.find("C42703"), std::string::npos)
        << unknown_col_err;
    EXPECT_NE(unknown_col_err.find("nosuch"), std::string::npos)
        << unknown_col_err;
    EXPECT_EQ(unknown_col_err.find("MNotExists"), std::string::npos)
        << unknown_col_err;
    EXPECT_NE(unknown_col_err.find("P8"), std::string::npos) << unknown_col_err;

    auto frame = [](char tag, std::string_view body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body.data(), body.size());
      return out;
    };

    std::string bad_bind;
    bad_bind.push_back('\0');
    bad_bind.push_back('\0');
    pgwire::AppendUint16(&bad_bind, 0);
    pgwire::AppendUint16(&bad_bind, 0);
    pgwire::AppendUint16(&bad_bind,
                         2);  // claims 2 result format codes, none follow
    ASSERT_TRUE(SendAll(client, frame('B', bad_bind) + frame('S', {})));
    const std::string bad_bind_err = ErrorPayloads(ReadUntilReady(client));

    EXPECT_NE(bad_bind_err.find("C08P01"), std::string::npos) << bad_bind_err;
    EXPECT_EQ(bad_bind_err.find("InvalidArgument:"), std::string::npos)
        << bad_bind_err;

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT FROM;")));
    ASSERT_FALSE(ErrorPayloads(ReadUntilReady(client)).empty());
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT FROM;")));
    const std::string cached_parse_err = ErrorPayloads(ReadUntilReady(client));

    EXPECT_NE(cached_parse_err.find("C42601"), std::string::npos)
        << cached_parse_err;
    EXPECT_EQ(cached_parse_err.find("(recently cached)"), std::string::npos)
        << cached_parse_err;

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, WriteIntentWaitLimitRespectsEnvVar) {
  const ScopedEnvVar env_guard("TINYLAMB_WRITE_INTENT_WAIT_MS", "300");
  const std::string path = "postgres_server_wait_env_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 3;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int holder = ConnectClient(server.BoundPort());
    const int waiter = ConnectClient(server.BoundPort());
    ASSERT_GE(holder, 0);
    ASSERT_GE(waiter, 0);
    ASSERT_TRUE(SendAll(
        holder,
        QueryMessage("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64);")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(SendAll(holder, QueryMessage("INSERT INTO t VALUES (1, 0);")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());

    ASSERT_TRUE(SendAll(holder, QueryMessage("BEGIN;")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(
        SendAll(holder, QueryMessage("UPDATE t SET v = v + 1 WHERE id = 1;")));
    ASSERT_NE(ReadUntilReady(holder).find("UPDATE 1"), std::string::npos);

    const auto begin = std::chrono::steady_clock::now();
    ASSERT_TRUE(
        SendAll(waiter, QueryMessage("UPDATE t SET v = v + 10 WHERE id = 1;")));
    const std::string conflicted = ReadUntilReady(waiter, 10000);
    const auto elapsed = std::chrono::steady_clock::now() - begin;

    EXPECT_NE(conflicted.find("40001"), std::string::npos) << conflicted;
    EXPECT_GE(elapsed, std::chrono::milliseconds(200));
    EXPECT_LT(elapsed, std::chrono::seconds(3));

    ASSERT_TRUE(SendAll(holder, QueryMessage("COMMIT;")));
    EXPECT_NE(ReadUntilReady(holder).find("COMMIT"), std::string::npos);
    close(holder);
    close(waiter);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, WriteIntentWaitDefaultMatchesLockTimeoutDoc) {
  const ScopedEnvVar env_guard("TINYLAMB_WRITE_INTENT_WAIT_MS", nullptr);
  const std::string path =
      "postgres_server_wait_default_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 3;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int holder = ConnectClient(server.BoundPort());
    const int waiter = ConnectClient(server.BoundPort());
    ASSERT_GE(holder, 0);
    ASSERT_GE(waiter, 0);
    ASSERT_TRUE(SendAll(
        holder,
        QueryMessage("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64);")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(SendAll(holder, QueryMessage("INSERT INTO t VALUES (1, 0);")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());

    ASSERT_TRUE(SendAll(holder, QueryMessage("BEGIN;")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(
        SendAll(holder, QueryMessage("UPDATE t SET v = v + 1 WHERE id = 1;")));
    ASSERT_NE(ReadUntilReady(holder).find("UPDATE 1"), std::string::npos);

    std::string waiter_reply;
    std::chrono::steady_clock::duration handover_elapsed{};
    std::jthread waiter_thread([&] {
      const auto t0 = std::chrono::steady_clock::now();
      ASSERT_TRUE(SendAll(
          waiter, QueryMessage("UPDATE t SET v = v + 10 WHERE id = 1;")));
      waiter_reply = ReadUntilReady(waiter, 10000);
      handover_elapsed = std::chrono::steady_clock::now() - t0;
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    ASSERT_TRUE(SendAll(holder, QueryMessage("COMMIT;")));
    ASSERT_NE(ReadUntilReady(holder).find("COMMIT"), std::string::npos);
    waiter_thread.join();

    EXPECT_NE(waiter_reply.find("UPDATE 1"), std::string::npos) << waiter_reply;
    EXPECT_GE(handover_elapsed, std::chrono::milliseconds(100));

    ASSERT_TRUE(SendAll(holder, QueryMessage("BEGIN;")));
    ASSERT_FALSE(ReadUntilReady(holder).empty());
    ASSERT_TRUE(
        SendAll(holder, QueryMessage("UPDATE t SET v = v + 1 WHERE id = 1;")));
    ASSERT_NE(ReadUntilReady(holder).find("UPDATE 1"), std::string::npos);

    const auto timeout_begin = std::chrono::steady_clock::now();
    ASSERT_TRUE(
        SendAll(waiter, QueryMessage("UPDATE t SET v = v + 10 WHERE id = 1;")));
    const std::string timed_out = ReadUntilReady(waiter, 10000);
    const auto timeout_elapsed =
        std::chrono::steady_clock::now() - timeout_begin;

    EXPECT_NE(timed_out.find("40001"), std::string::npos) << timed_out;
    EXPECT_GE(timeout_elapsed, std::chrono::milliseconds(4000));
    EXPECT_LT(timeout_elapsed, std::chrono::seconds(10));

    ASSERT_TRUE(SendAll(holder, QueryMessage("COMMIT;")));
    EXPECT_NE(ReadUntilReady(holder).find("COMMIT"), std::string::npos);
    close(holder);
    close(waiter);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, ParseAndDescribeSetOperationDoesNotEagerlyExecute) {
  const std::string path =
      "postgres_server_setop_describe_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE t (k INT64); INSERT INTO t VALUES (1);")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_EQ(setup_reply.find("ERROR"), std::string::npos) << setup_reply;

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    const std::string sql = "SELECT k FROM t UNION ALL SELECT 1/0";
    std::string parse_body;
    parse_body.push_back('\0');
    parse_body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.push_back('\0');
    bind_body.push_back('\0');
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    std::string desc_body;
    desc_body.push_back('P');
    desc_body.push_back('\0');

    ASSERT_TRUE(SendAll(client, frame('P', parse_body) + frame('B', bind_body) +
                                    frame('D', desc_body) + frame('S', {})));
    const std::string describe_reply = ReadUntilReady(client);

    EXPECT_EQ(describe_reply.find("ERROR"), std::string::npos)
        << describe_reply;
    EXPECT_NE(describe_reply.find('T'), std::string::npos) << describe_reply;
    EXPECT_NE(describe_reply.find('k'), std::string::npos) << describe_reply;

    std::string exec_body;
    exec_body.push_back('\0');
    pgwire::AppendUint32(&exec_body, 0);
    ASSERT_TRUE(SendAll(client, frame('E', exec_body) + frame('S', {})));
    const std::string exec_reply = ReadUntilReady(client);

    EXPECT_NE(exec_reply.find("ERROR"), std::string::npos) << exec_reply;

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, CancelRaceWithCommittedWriteMatchesDatabaseState) {
  const std::string path =
      "postgres_server_cancel_commit_race_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const uint16_t port = server.BoundPort();
    auto connect_raw = [port]() -> int {
      const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (fd < 0) {
        return -1;
      }
      sockaddr_in address{};
      address.sin_family = AF_INET;
      address.sin_port = htons(port);
      if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
          connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
              0) {
        close(fd);
        return -1;
      }
      return fd;
    };

    const int client = connect_raw();
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    const std::string startup = ReadUntilReady(client);
    uint32_t backend_pid = 0;
    uint32_t backend_secret = 0;
    bool found_key_data = false;
    size_t pos = 0;
    while (pos + 5 <= startup.size()) {
      const char tag = startup[pos];
      uint32_t len = 0;
      for (int i = 0; i < 4; ++i) {
        len = (len << 8) | static_cast<uint8_t>(startup[pos + 1 + i]);
      }
      if (len < 4 || pos + 1 + len > startup.size()) {
        break;
      }
      if (tag == 'K' && len == 12) {
        const size_t body = pos + 5;
        for (int i = 0; i < 4; ++i) {
          backend_pid =
              (backend_pid << 8) | static_cast<uint8_t>(startup[body + i]);
          backend_secret = (backend_secret << 8) |
                           static_cast<uint8_t>(startup[body + 4 + i]);
        }
        found_key_data = true;
      }
      pos += 1 + len;
    }
    ASSERT_TRUE(found_key_data);

    ASSERT_TRUE(SendAll(client, QueryMessage("CREATE TABLE t (id INT64);")));
    ASSERT_EQ(ReadUntilReady(client).find("ERROR"), std::string::npos);

    std::vector<int> reported_committed;
    std::vector<int> reported_cancelled;
    for (int i = 1; i <= 20; ++i) {
      std::jthread canceller([&connect_raw, backend_pid, backend_secret, i] {
        if ((i % 3) != 0) {
          std::this_thread::sleep_for(std::chrono::microseconds(200 * (i % 5)));
        }
        const int cancel_fd = connect_raw();
        if (cancel_fd < 0) {
          return;
        }
        std::string cancel_request;
        pgwire::AppendUint32(&cancel_request, 16);
        pgwire::AppendUint32(&cancel_request, pgwire::kCancelRequestCode);
        pgwire::AppendUint32(&cancel_request, backend_pid);
        pgwire::AppendUint32(&cancel_request, backend_secret);
        static_cast<void>(SendAll(cancel_fd, cancel_request));
        std::array<char, 64> drain{};
        while (recv(cancel_fd, drain.data(), drain.size(), 0) > 0) {
        }
        close(cancel_fd);
      });

      ASSERT_TRUE(SendAll(client, QueryMessage("INSERT INTO t VALUES (" +
                                               std::to_string(i) + ");")));
      const std::string reply = ReadUntilReady(client);
      canceller.join();

      const bool is_committed = reply.find("INSERT 0 1") != std::string::npos;
      const bool is_cancelled = reply.find("57014") != std::string::npos;
      ASSERT_NE(is_committed, is_cancelled)
          << "iteration " << i << " reply: " << reply;
      if (is_committed) {
        reported_committed.push_back(i);
      } else {
        reported_cancelled.push_back(i);
      }
    }

    for (const int id : reported_committed) {
      ASSERT_TRUE(
          SendAll(client, QueryMessage("SELECT COUNT(*) FROM t WHERE id = " +
                                       std::to_string(id) + ";")));
      const std::string check = ReadUntilReady(client);
      EXPECT_NE(check.find('1'), std::string::npos)
          << "committed row " << id << " missing: " << check;
    }
    for (const int id : reported_cancelled) {
      ASSERT_TRUE(
          SendAll(client, QueryMessage("SELECT COUNT(*) FROM t WHERE id = " +
                                       std::to_string(id) + ";")));
      const std::string check = ReadUntilReady(client);
      EXPECT_NE(check.find('0'), std::string::npos)
          << "cancelled row " << id << " was actually committed: " << check;
    }

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, BindRejectsAmplifiedParameterSubstitutionWith54000) {
  const std::string path =
      "postgres_server_bind_amplification_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.max_message_bytes = 1024;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    auto make_parse = [](const std::string& name, const std::string& sql) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 1);
      pgwire::AppendUint32(&body, 25U);
      return body;
    };
    auto make_bind = [](const std::string& portal, const std::string& stmt,
                        const std::string& param) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      body.append(stmt.c_str(), stmt.size() + 1);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 1);
      pgwire::AppendUint32(&body, static_cast<uint32_t>(param.size()));
      body.append(param);
      pgwire::AppendUint16(&body, 0);
      return body;
    };

    const std::string sql = "SELECT $1,$1,$1,$1,$1,$1,$1,$1,$1,$1";
    const std::string large_param(300, 'x');
    ASSERT_TRUE(
        SendAll(client, frame('P', make_parse("amp", sql)) +
                            frame('B', make_bind("", "amp", large_param)) +
                            frame('S', {})));
    const std::string reply = ReadUntilReady(client);

    EXPECT_NE(reply.find("54000"), std::string::npos) << reply;
    EXPECT_NE(reply.find("exceeds maximum size"), std::string::npos) << reply;
    EXPECT_EQ(reply.back(), 'I');

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, ExtendedQueryTripleQuotedLiteralsMatchBindParamCount) {
  const std::string path =
      "postgres_server_triple_quote_param_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    auto make_parse = [](const std::string& name, const std::string& sql) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_bind = [](const std::string& portal, const std::string& stmt,
                        const std::vector<std::string>& params) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      body.append(stmt.c_str(), stmt.size() + 1);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, static_cast<uint16_t>(params.size()));
      for (const std::string& p : params) {
        pgwire::AppendUint32(&body, static_cast<uint32_t>(p.size()));
        body.append(p);
      }
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_exec = [](const std::string& portal) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      pgwire::AppendUint32(&body, 0);
      return body;
    };

    ASSERT_TRUE(
        SendAll(client, frame('P', make_parse("tq0", "SELECT '''it's $1'''")) +
                            frame('B', make_bind("", "tq0", {})) +
                            frame('E', make_exec("")) + frame('S', {})));
    const std::string reply0 = ReadUntilReady(client);

    EXPECT_EQ(reply0.find("ERROR"), std::string::npos) << reply0;
    EXPECT_NE(reply0.find("it's $1"), std::string::npos) << reply0;

    ASSERT_TRUE(
        SendAll(client, frame('P', make_parse("tq1", "SELECT '''it's''', $1")) +
                            frame('B', make_bind("", "tq1", {"42"})) +
                            frame('E', make_exec("")) + frame('S', {})));
    const std::string reply1 = ReadUntilReady(client);

    EXPECT_EQ(reply1.find("ERROR"), std::string::npos) << reply1;
    EXPECT_NE(reply1.find("it's"), std::string::npos) << reply1;
    EXPECT_NE(reply1.find("42"), std::string::npos) << reply1;

    ASSERT_TRUE(SendAll(
        client, frame('P', make_parse("tq2", R"(SELECT """a"b $1""", $1)")) +
                    frame('B', make_bind("", "tq2", {"7"})) +
                    frame('E', make_exec("")) + frame('S', {})));
    const std::string reply2 = ReadUntilReady(client);

    EXPECT_EQ(reply2.find("ERROR"), std::string::npos) << reply2;
    EXPECT_NE(reply2.find(R"(a"b $1)"), std::string::npos) << reply2;
    EXPECT_NE(reply2.find('7'), std::string::npos) << reply2;

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     DescribeParenthesizedSelectSetOperationReturnsRowDescription) {
  const std::string path =
      "postgres_server_paren_setop_describe_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out += body;
      return out;
    };
    auto make_parse = [](const std::string& name, const std::string& sql) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_describe = [](char target, const std::string& name) {
      std::string body;
      body.push_back(target);
      body.append(name.c_str(), name.size() + 1);
      return body;
    };
    auto make_bind = [](const std::string& portal, const std::string& stmt,
                        const std::vector<uint16_t>& result_formats) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      body.append(stmt.c_str(), stmt.size() + 1);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, static_cast<uint16_t>(result_formats.size()));
      for (const uint16_t fmt : result_formats) {
        pgwire::AppendUint16(&body, fmt);
      }
      return body;
    };
    auto make_exec = [](const std::string& portal) {
      std::string body;
      body.append(portal.c_str(), portal.size() + 1);
      pgwire::AppendUint32(&body, 0);
      return body;
    };
    auto collect_tags = [](const std::string& wire) {
      std::string tags;
      size_t offset = 0;
      while (offset + 5 <= wire.size()) {
        tags.push_back(wire[offset]);
        const auto len = pgwire::ReadUint32(wire, offset + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            offset + 1 + len.Value() > wire.size()) {
          break;
        }
        offset += 1 + len.Value();
      }
      return tags;
    };

    const std::string sql = "(SELECT 1 AS a) UNION ALL (SELECT 2 AS a)";
    ASSERT_TRUE(SendAll(client, frame('P', make_parse("u", sql)) +
                                    frame('D', make_describe('S', "u")) +
                                    frame('S', {})));
    const std::string desc_stmt = ReadUntilReady(client);

    EXPECT_EQ(collect_tags(desc_stmt), "1tTZ") << desc_stmt;

    ASSERT_TRUE(SendAll(
        client, frame('B', make_bind("bad", "u", {0, 0})) + frame('S', {})));
    const std::string bad_bind = ReadUntilReady(client);

    EXPECT_NE(bad_bind.find("08P01"), std::string::npos) << bad_bind;

    ASSERT_TRUE(SendAll(client, frame('B', make_bind("p", "u", {})) +
                                    frame('D', make_describe('P', "p")) +
                                    frame('E', make_exec("p")) +
                                    frame('S', {})));
    const std::string exec_reply = ReadUntilReady(client);

    EXPECT_EQ(collect_tags(exec_reply), "2TDDCZ") << exec_reply;

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, CopyRejectedWith0A000AndCopyMessagesReturn08P01) {
  const std::string path = "pg_copy_reject_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto make_parse = [](const std::string& name, const std::string& sql) {
      std::string body;
      body.append(name.c_str(), name.size() + 1);
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };

    ASSERT_TRUE(SendAll(client, QueryMessage("COPY t FROM STDIN;")));
    const std::string simple_copy = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(
        client,
        frame('P', make_parse("", "COPY t FROM STDIN")) + frame('S', {})));
    const std::string parse_copy = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(
        client, frame('d', "1\t2\n") + frame('c', {}) + frame('S', {})));
    const std::string copy_data_err = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1;")));
    const std::string followup = ReadUntilReady(client);

    EXPECT_NE(simple_copy.find("0A000"), std::string::npos) << simple_copy;
    EXPECT_NE(parse_copy.find("0A000"), std::string::npos) << parse_copy;
    EXPECT_NE(copy_data_err.find("08P01"), std::string::npos) << copy_data_err;
    EXPECT_TRUE(ErrorPayloads(followup).empty()) << followup;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, ReParseUnnamedStatementDestroysUnnamedPortal) {
  const std::string path = "pg_reparse_unnamed_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto make_parse = [](const std::string& sql) {
      std::string body;
      body.push_back('\0');
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_bind = []() {
      std::string body;
      body.push_back('\0');
      body.push_back('\0');
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_exec = [](uint32_t max_rows) {
      std::string body;
      body.push_back('\0');
      pgwire::AppendUint32(&body, max_rows);
      return body;
    };

    ASSERT_TRUE(
        SendAll(client, frame('P', make_parse("SELECT 1 UNION ALL SELECT 2")) +
                            frame('B', make_bind()) + frame('E', make_exec(1)) +
                            frame('S', {})));
    const std::string first_reply = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(client, frame('P', make_parse("SELECT 99")) +
                                    frame('E', make_exec(0)) + frame('S', {})));
    const std::string second_reply = ReadUntilReady(client);

    EXPECT_TRUE(ErrorPayloads(first_reply).empty()) << first_reply;
    EXPECT_NE(second_reply.find("34000"), std::string::npos) << second_reply;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, PaddedFlushAndSyncKeepSessionAlive) {
  const std::string path = "pg_padded_flush_sync_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };

    ASSERT_TRUE(SendAll(client, frame('H', std::string(4, '\0')) +
                                    frame('S', std::string(4, '\0'))));
    const std::string sync_reply = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 42;")));
    const std::string query_reply = ReadUntilReady(client);

    EXPECT_TRUE(ErrorPayloads(sync_reply).empty()) << sync_reply;
    EXPECT_TRUE(ErrorPayloads(query_reply).empty()) << query_reply;
    EXPECT_NE(query_reply.find("42"), std::string::npos) << query_reply;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, UnknownFunction42883AndSanitizedParserError) {
  const std::string path = "pg_42883_sanitize_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto make_parse = [](const std::string& sql) {
      std::string body;
      body.push_back('\0');
      body.append(sql.c_str(), sql.size() + 1);
      pgwire::AppendUint16(&body, 0);
      return body;
    };

    auto make_bind = []() {
      std::string body;
      body.push_back('\0');
      body.push_back('\0');
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      return body;
    };
    auto make_exec = []() {
      std::string body;
      body.push_back('\0');
      pgwire::AppendUint32(&body, 0);
      return body;
    };

    ASSERT_TRUE(SendAll(client, frame('P', make_parse("SELECT nosuchfn(1)")) +
                                    frame('B', make_bind()) +
                                    frame('E', make_exec()) + frame('S', {})));
    const std::string ext_unknown_fn = ErrorPayloads(ReadUntilReady(client));

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT FROM;")));
    const std::string syntax_err = ErrorPayloads(ReadUntilReady(client));

    EXPECT_NE(ext_unknown_fn.find("42883"), std::string::npos)
        << ext_unknown_fn;
    EXPECT_NE(syntax_err.find("42601"), std::string::npos) << syntax_err;
    EXPECT_EQ(syntax_err.find("ERROR: INVALID_ARGUMENT:"), std::string::npos)
        << syntax_err;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, PreAuthSlowDripHitsAuthenticationTimeout) {
  const std::string path = "postgres_server_auth_timeout-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    options.max_connections = 1;
    options.idle_timeout = std::chrono::seconds(0);
    options.authentication_timeout = std::chrono::milliseconds(250);
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int slow_fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(slow_fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr), 1);
    ASSERT_EQ(
        connect(slow_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);

    // Trickle 1 byte of a StartupMessage length prefix every 40ms to keep
    // refreshing last_activity; the absolute authentication_timeout must still
    // disconnect the pre-auth peer and release the sole connection slot.
    const std::string partial_startup = StartupMessage();
    std::string fatal_reply;
    bool closed = false;
    for (size_t i = 0; i < 20 && !closed; ++i) {
      if (i < partial_startup.size() - 1) {
        const ssize_t sent =
            send(slow_fd, &partial_startup[i], 1, MSG_NOSIGNAL);
        if (sent <= 0) {
          closed = true;
          break;
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(40));
      std::array<char, 512> buf{};
      const ssize_t n = recv(slow_fd, buf.data(), buf.size(), MSG_DONTWAIT);
      if (n > 0) {
        fatal_reply.append(buf.data(), static_cast<size_t>(n));
      } else if (n == 0) {
        closed = true;
      }
    }
    if (!closed) {
      std::array<char, 512> buf{};
      while (true) {
        const ssize_t n = recv(slow_fd, buf.data(), buf.size(), 0);
        if (n > 0) {
          fatal_reply.append(buf.data(), static_cast<size_t>(n));
        } else {
          closed = true;
          break;
        }
      }
    }
    close(slow_fd);

    EXPECT_TRUE(closed);
    EXPECT_NE(fatal_reply.find("57014"), std::string::npos) << fatal_reply;

    // Verify the connection slot was freed for a legitimate client.
    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1;")));
    EXPECT_NE(ReadUntilReady(client).find("SELECT 1"), std::string::npos);
    close(client);

    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, PgTypeRewriteHandlesCommaJoinAndVectorNamespace) {
  const std::string path = "postgres_server_pg_type_comma-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE my_oids (id INT64);")));
    ASSERT_NE(ReadUntilReady(client).find("CREATE TABLE"), std::string::npos);
    ASSERT_TRUE(SendAll(
        client, QueryMessage("INSERT INTO my_oids VALUES (" +
                             std::to_string(pgwire::kPgVectorTypeOid) + ");")));
    ASSERT_NE(ReadUntilReady(client).find("INSERT 0 1"), std::string::npos);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT pg_type.typname, pg_type.typnamespace "
                             "FROM my_oids, pg_type "
                             "WHERE my_oids.id = pg_type.oid AND "
                             "pg_type.typnamespace = 11;")));
    const std::string comma_reply = ReadUntilReady(client);

    EXPECT_EQ(ErrorPayloads(comma_reply), "");
    EXPECT_NE(comma_reply.find("vector"), std::string::npos) << comma_reply;
    EXPECT_NE(comma_reply.find("SELECT 1"), std::string::npos) << comma_reply;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, CancelRequestAbortsNonStreamingLongQueryPromptly) {
  const std::string path = "postgres_server_cancel_nonstream-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const auto connect_raw = [&] {
      const int fd = socket(AF_INET, SOCK_STREAM, 0);
      if (fd < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
      }
      return fd;
    };

    const int client = connect_raw();
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    const std::string startup = ReadUntilReady(client);
    uint32_t backend_pid = 0;
    uint32_t backend_secret = 0;
    bool found_key_data = false;
    for (size_t pos = 0; pos + 5 <= startup.size();) {
      const char type = startup[pos];
      const uint32_t len =
          (static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 1]))
           << 24) |
          (static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 2]))
           << 16) |
          (static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 3])) << 8) |
          static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 4]));
      if (type == 'K' && len == 12 && pos + 13 <= startup.size()) {
        const size_t body = pos + 5;
        for (int i = 0; i < 4; ++i) {
          backend_pid =
              (backend_pid << 8) | static_cast<uint8_t>(startup[body + i]);
          backend_secret = (backend_secret << 8) |
                           static_cast<uint8_t>(startup[body + 4 + i]);
        }
        found_key_data = true;
      }
      pos += 1 + len;
    }
    ASSERT_TRUE(found_key_data);

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE t_cancel (id INT64);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("INSERT INTO t_cancel "
                     "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 2000)) AS x;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    const auto start = std::chrono::steady_clock::now();
    std::jthread canceller([&connect_raw, backend_pid, backend_secret] {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      const int cancel_fd = connect_raw();
      if (cancel_fd < 0) {
        return;
      }
      std::string cancel_request;
      pgwire::AppendUint32(&cancel_request, 16);
      pgwire::AppendUint32(&cancel_request, pgwire::kCancelRequestCode);
      pgwire::AppendUint32(&cancel_request, backend_pid);
      pgwire::AppendUint32(&cancel_request, backend_secret);
      static_cast<void>(SendAll(cancel_fd, cancel_request));
      std::array<char, 64> drain{};
      while (recv(cancel_fd, drain.data(), drain.size(), 0) > 0) {
      }
      close(cancel_fd);
    });

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("SELECT a.id FROM t_cancel a CROSS JOIN t_cancel b "
                     "CROSS JOIN t_cancel c WHERE a.id + b.id + c.id < 0;")));
    const std::string reply = ReadUntilReady(client);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    canceller.join();

    EXPECT_NE(reply.find("57014"), std::string::npos) << reply;
    EXPECT_NE(reply.find("canceling statement due to user request"),
              std::string::npos)
        << reply;
    EXPECT_LT(elapsed, std::chrono::seconds(5));

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 42;")));
    const std::string followup = ReadUntilReady(client);
    EXPECT_EQ(ErrorPayloads(followup), "");
    EXPECT_NE(followup.find("42"), std::string::npos) << followup;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ShutdownDrainClosesListenerAndSendsFatal57P01ToActiveClients) {
  const std::string path = "postgres_server_sigterm_drain-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    const uint16_t port = server.BoundPort();
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(port);
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 1;")));
    ASSERT_NE(ReadUntilReady(client).find("SELECT 1"), std::string::npos);

    server.RequestStopFromSignal();

    std::string received;
    bool got_eof = false;
    timeval tv{};
    tv.tv_sec = 5;
    setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    std::array<char, 512> buf{};
    for (;;) {
      const ssize_t n = recv(client, buf.data(), buf.size(), 0);
      if (n > 0) {
        received.append(buf.data(), static_cast<size_t>(n));
      } else {
        got_eof = (n == 0);
        break;
      }
    }
    close(client);

    EXPECT_TRUE(got_eof);
    EXPECT_NE(received.find("FATAL"), std::string::npos) << received;
    EXPECT_NE(received.find("57P01"), std::string::npos) << received;

    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;

    const int late_fd = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(late_fd, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    EXPECT_NE(
        connect(late_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    close(late_fd);
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, StartupGucParameterValidation) {
  const std::string path = "postgres_server_startup_guc-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    const uint16_t port = server.BoundPort();
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    auto connect_raw = [port]() -> int {
      const int fd = socket(AF_INET, SOCK_STREAM, 0);
      if (fd < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(port);
      addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
      }
      return fd;
    };
    auto make_startup =
        [](const std::vector<std::pair<std::string, std::string>>& params) {
          std::string body;
          for (const auto& [k, v] : params) {
            body.append(k);
            body.push_back('\0');
            body.append(v);
            body.push_back('\0');
          }
          body.push_back('\0');
          std::string packet;
          pgwire::AppendUint32(&packet, static_cast<uint32_t>(8 + body.size()));
          pgwire::AppendUint32(&packet, pgwire::kProtocolVersion30);
          packet.append(body);
          return packet;
        };

    auto read_all = [](int fd) {
      std::string result;
      while (true) {
        pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
        if (poll(&descriptor, 1, 5000) <= 0) {
          break;
        }
        std::array<char, 4096> buffer{};
        const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
        if (received <= 0) {
          break;
        }
        result.append(buffer.data(), static_cast<size_t>(received));
      }
      return result;
    };

    const std::vector<std::pair<std::string, std::string>> rejected_0a000 = {
        {"default_transaction_read_only", "on"},
        {"TimeZone", "Asia/Tokyo"},
        {"timezone", "America/New_York"},
        {"DateStyle", "Postgres, MDY"},
        {"options", "-c work_mem=64MB"},
        {"standard_conforming_strings", "on"},
    };
    for (const auto& [key, value] : rejected_0a000) {
      const int client = connect_raw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(SendAll(
          client, make_startup(
                      {{"user", "test"}, {"database", "test"}, {key, value}})));
      const std::string reply = read_all(client);
      close(client);

      EXPECT_NE(reply.find('E'), std::string::npos) << key << "=" << value;
      EXPECT_NE(reply.find("FATAL"), std::string::npos) << reply;
      EXPECT_NE(reply.find("0A000"), std::string::npos) << reply;
    }

    {
      const int client = connect_raw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(
          SendAll(client, make_startup({{"user", "test"},
                                        {"database", "test"},
                                        {"client_encoding", "LATIN1"}})));
      const std::string reply = read_all(client);
      close(client);

      EXPECT_NE(reply.find("FATAL"), std::string::npos) << reply;
      EXPECT_NE(reply.find("28000"), std::string::npos) << reply;
    }

    {
      const int client = connect_raw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(SendAll(
          client, make_startup({{"user", "test"},
                                {"database", "test"},
                                {"application_name", "psql"},
                                {"extra_float_digits", "3"},
                                {"TimeZone", "UTC"},
                                {"DateStyle", "ISO, MDY"},
                                {"default_transaction_read_only", "off"},
                                {"standard_conforming_strings", "off"},
                                {"client_min_messages", "warning"},
                                {"search_path", "public"}})));
      const std::string reply = ReadUntilReady(client);
      close(client);

      EXPECT_EQ(ErrorPayloads(reply), "") << reply;
      EXPECT_NE(reply.find('Z'), std::string::npos) << reply;
    }

    {
      const int client = connect_raw();
      ASSERT_GE(client, 0);
      ASSERT_TRUE(SendAll(client, make_startup({{"user", "test"},
                                                {"timezone", "etc/utc"},
                                                {"DateStyle", "ISO"}})));
      const std::string reply = ReadUntilReady(client);
      close(client);

      EXPECT_EQ(ErrorPayloads(reply), "") << reply;
      EXPECT_NE(reply.find('Z'), std::string::npos) << reply;
    }

    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, SimpleQueryPreValidationRejectsTrailingBadExplain) {
  const std::string path = "postgres_server_explain_preval-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE t_exp (id INT64);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    ASSERT_TRUE(
        SendAll(client, QueryMessage("BEGIN; INSERT INTO t_exp VALUES (1); "
                                     "COMMIT; EXPLAIN SELECT * FROM;")));
    const std::string err_reply = ReadUntilReady(client);

    EXPECT_NE(err_reply.find("42601"), std::string::npos) << err_reply;

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT COUNT(*) FROM t_exp;")));
    const std::string count_reply = ReadUntilReady(client);

    EXPECT_EQ(ErrorPayloads(count_reply), "");
    EXPECT_NE(count_reply.find(std::string("\x00\x00\x00\x01"
                                           "0",
                                           5)),
              std::string::npos)
        << count_reply;

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, OutputOverflowStopsSubsequentInsertAndCommit) {
  const std::string path = "postgres_server_overflow_stop-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE t_ovf (id INT64);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    // 25 x ~200 KiB exceeds the 4 MiB queued-output cap before the trailing
    // INSERT; the server must latch output_overflow, stop executing, and NOT
    // commit the INSERT.
    std::string big_query;
    for (int i = 0; i < 25; ++i) {
      big_query += "SELECT REPEAT('x', 200000); ";
    }
    big_query += "INSERT INTO t_ovf VALUES (1);";
    ASSERT_TRUE(SendAll(client, QueryMessage(big_query)));

    // Drain until the server closes the overflowing connection.
    timeval tv{};
    tv.tv_sec = 5;
    setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    std::array<char, 4096> buf{};
    std::string received;
    while (true) {
      const ssize_t n = recv(client, buf.data(), buf.size(), 0);
      if (n <= 0) {
        break;
      }
      received.append(buf.data(), static_cast<size_t>(n));
    }
    close(client);

    EXPECT_NE(received.find("53200"), std::string::npos) << received;

    const int verifier = ConnectClient(server.BoundPort());
    ASSERT_GE(verifier, 0);
    ASSERT_TRUE(SendAll(verifier, QueryMessage("SELECT COUNT(*) FROM t_ovf;")));
    const std::string count_reply = ReadUntilReady(verifier);

    EXPECT_EQ(ErrorPayloads(count_reply), "");
    EXPECT_NE(count_reply.find(std::string("\x00\x00\x00\x01"
                                           "0",
                                           5)),
              std::string::npos)
        << count_reply;

    close(verifier);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, CancelRequestAbortsStreamingCrossJoinPromptly) {
  const std::string path = "postgres_server_cancel_crossjoin-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    int run_result = -1;
    std::jthread worker([&] { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const auto connect_raw = [&] {
      const int fd = socket(AF_INET, SOCK_STREAM, 0);
      if (fd < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
      }
      return fd;
    };

    const int client = connect_raw();
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(client, StartupMessage()));
    const std::string startup = ReadUntilReady(client);
    uint32_t backend_pid = 0;
    uint32_t backend_secret = 0;
    bool found_key_data = false;
    for (size_t pos = 0; pos + 5 <= startup.size();) {
      const char type = startup[pos];
      const uint32_t len =
          (static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 1]))
           << 24) |
          (static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 2]))
           << 16) |
          (static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 3])) << 8) |
          static_cast<uint32_t>(static_cast<uint8_t>(startup[pos + 4]));
      if (type == 'K' && len == 12 && pos + 13 <= startup.size()) {
        const size_t body = pos + 5;
        for (int i = 0; i < 4; ++i) {
          backend_pid =
              (backend_pid << 8) | static_cast<uint8_t>(startup[body + i]);
          backend_secret = (backend_secret << 8) |
                           static_cast<uint8_t>(startup[body + 4 + i]);
        }
        found_key_data = true;
      }
      pos += 1 + len;
    }
    ASSERT_TRUE(found_key_data);

    ASSERT_TRUE(SendAll(client, QueryMessage("CREATE TABLE pcx (id INT64);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("INSERT INTO pcx "
                     "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 2000)) AS x;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    const auto start = std::chrono::steady_clock::now();
    std::jthread canceller([&connect_raw, backend_pid, backend_secret] {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
      const int cancel_fd = connect_raw();
      if (cancel_fd < 0) {
        return;
      }
      std::string cancel_request;
      pgwire::AppendUint32(&cancel_request, 16);
      pgwire::AppendUint32(&cancel_request, pgwire::kCancelRequestCode);
      pgwire::AppendUint32(&cancel_request, backend_pid);
      pgwire::AppendUint32(&cancel_request, backend_secret);
      static_cast<void>(SendAll(cancel_fd, cancel_request));
      std::array<char, 64> drain{};
      static_cast<void>(recv(cancel_fd, drain.data(), drain.size(), 0));
      close(cancel_fd);
    });

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("SELECT a.id FROM pcx a CROSS JOIN pcx b CROSS JOIN pcx c "
                     "WHERE a.id + b.id + c.id < 0;")));
    const std::string reply = ReadUntilReady(client);
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start)
            .count();
    canceller.join();

    EXPECT_NE(reply.find("57014"), std::string::npos) << reply;
    EXPECT_LT(elapsed_ms, 5000);

    close(client);
    server.RequestStop();
    worker.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest, PgWireR8UnionAllBindAndDescribeProbeComparison) {
  const std::string path = "postgres_server_r8_probe_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE r8pg (k INT64, s VARCHAR COLLATE 'und:ci');"
                     "INSERT INTO r8pg VALUES (1, 'Alpha'), (2, 'Beta');")));
    const std::string setup_reply = ReadUntilReady(client);
    ASSERT_EQ(ErrorPayloads(setup_reply), "") << setup_reply;

    auto frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + body.size()));
      out.append(body);
      return out;
    };
    auto count_data_rows = [](const std::string& bytes) {
      size_t data_rows = 0;
      size_t pos = 0;
      while (pos + 5 <= bytes.size()) {
        const char tag = bytes[pos];
        const StatusOr<uint32_t> len = pgwire::ReadUint32(bytes, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > bytes.size()) {
          break;
        }
        if (tag == 'D') {
          ++data_rows;
        }
        pos += 1 + len.Value();
      }
      return data_rows;
    };
    auto exec_union_bind = [&](const std::string& stmt_name,
                               const std::string& sql, const std::string& p1,
                               const std::string& p2, bool do_parse) {
      std::string msgs;
      if (do_parse) {
        std::string parse_body = stmt_name;
        parse_body.push_back('\0');
        parse_body.append(sql);
        parse_body.push_back('\0');
        pgwire::AppendUint16(&parse_body, 0);

        std::string desc_body;
        desc_body.push_back('S');
        desc_body.append(stmt_name);
        desc_body.push_back('\0');

        msgs += frame('P', parse_body) + frame('D', desc_body);
      }

      std::string bind_body;
      bind_body.push_back('\0');
      bind_body.append(stmt_name);
      bind_body.push_back('\0');
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 2);
      pgwire::AppendUint32(&bind_body, static_cast<uint32_t>(p1.size()));
      bind_body.append(p1);
      pgwire::AppendUint32(&bind_body, static_cast<uint32_t>(p2.size()));
      bind_body.append(p2);
      pgwire::AppendUint16(&bind_body, 0);

      std::string exec_body;
      exec_body.push_back('\0');
      pgwire::AppendUint32(&exec_body, 0);

      msgs += frame('B', bind_body) + frame('E', exec_body) + frame('S', "");
      EXPECT_TRUE(SendAll(client, msgs));
      return ReadUntilReady(client);
    };

    const std::string kIntUnionSql =
        "SELECT k FROM r8pg WHERE k = $1 UNION ALL "
        "SELECT k FROM r8pg WHERE k = $2";
    const std::string kCiUnionSql =
        "SELECT s FROM r8pg WHERE s = $1 UNION ALL "
        "SELECT s FROM r8pg WHERE s = $2";

    const uint64_t probes_before =
        PlanCacheStats().pgwire_probe_executions.load(
            std::memory_order_relaxed);
    // R8: distinct literals (1, 2) then identical literals (1, 1) via Bind.
    const std::string r1 =
        exec_union_bind("s_r8_fwd", kIntUnionSql, "1", "2", true);
    const std::string r2 =
        exec_union_bind("s_r8_fwd", kIntUnionSql, "1", "1", false);
    // Reverse order: identical (2, 2) then distinct (1, 2).
    const std::string r3 =
        exec_union_bind("s_r8_rev", kIntUnionSql, "2", "2", true);
    const std::string r4 =
        exec_union_bind("s_r8_rev", kIntUnionSql, "1", "2", false);
    // und:ci collation: distinct ('alpha', 'BETA') then case-folded identical.
    const std::string r5 =
        exec_union_bind("s_r8_ci", kCiUnionSql, "alpha", "BETA", true);
    const std::string r6 =
        exec_union_bind("s_r8_ci", kCiUnionSql, "ALPHA", "alpha", false);
    const uint64_t probes_after = PlanCacheStats().pgwire_probe_executions.load(
        std::memory_order_relaxed);

    EXPECT_EQ(ErrorPayloads(r1), "") << r1;
    EXPECT_EQ(ErrorPayloads(r2), "") << r2;
    EXPECT_EQ(ErrorPayloads(r3), "") << r3;
    EXPECT_EQ(ErrorPayloads(r4), "") << r4;
    EXPECT_EQ(ErrorPayloads(r5), "") << r5;
    EXPECT_EQ(ErrorPayloads(r6), "") << r6;
    EXPECT_GT(probes_after, probes_before);
    EXPECT_EQ(count_data_rows(r1), 2U);
    EXPECT_EQ(count_data_rows(r2), 2U);
    EXPECT_EQ(count_data_rows(r3), 2U);
    EXPECT_EQ(count_data_rows(r4), 2U);
    EXPECT_EQ(count_data_rows(r5), 2U);
    EXPECT_EQ(count_data_rows(r6), 2U);
    EXPECT_NE(r1.find('T'), std::string::npos);
    EXPECT_NE(r5.find('T'), std::string::npos);

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ExtendedQueryParseReusesTemplateCacheAcrossRotatingLiterals) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  const std::string path = "pg_ext_parse_tpl_cache-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { (void)server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage(
            "CREATE TABLE ext_tpl_qr (batch_id INT64, sym INT64, n INT64, "
            "total INT64, tag VARCHAR);"
            "INSERT INTO ext_tpl_qr VALUES "
            "(1, 0, 2, 20, 'alpha'), (2, 1, 3, 30, 'beta'), "
            "(3, 2, 4, 40, 'gamma'), (4, 3, 5, 50, 'delta'), "
            "(5, 4, 6, 60, 'epsilon');")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto exec_ext = [&](const std::string& sql) {
      std::string parse_body(1, '\0');
      parse_body.append(sql);
      parse_body.push_back('\0');
      pgwire::AppendUint16(&parse_body, 0);

      std::string bind_body(2, '\0');
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);

      std::string exec_body(1, '\0');
      pgwire::AppendUint32(&exec_body, 0);

      EXPECT_TRUE(SendAll(client, frame('P', parse_body) +
                                      frame('B', bind_body) +
                                      frame('E', exec_body) + frame('S', {})));
      return ReadUntilReady(client);
    };

    ASSERT_EQ(
        ErrorPayloads(exec_ext("SELECT SUM(n), SUM(total) FROM ext_tpl_qr "
                               "WHERE batch_id < 6 AND sym = 0")),
        "");
    ASSERT_EQ(ErrorPayloads(
                  exec_ext("SELECT sym FROM ext_tpl_qr WHERE tag = 'alpha'")),
              "");
    const size_t cached_before =
        GoogleSqlFrontend::CachedStatementCountForTest();

    std::vector<std::string> agg_replies;
    for (int sym = 1; sym <= 4; ++sym) {
      agg_replies.push_back(exec_ext(
          "SELECT SUM(n), SUM(total) FROM ext_tpl_qr WHERE batch_id < 10 "
          "AND sym = " +
          std::to_string(sym)));
    }
    std::vector<std::string> str_replies;
    for (const char* tag : {"beta", "gamma", "delta", "epsilon"}) {
      str_replies.push_back(exec_ext(
          std::string("SELECT sym FROM ext_tpl_qr WHERE tag = '") + tag + "'"));
    }
    const size_t cached_after =
        GoogleSqlFrontend::CachedStatementCountForTest();

    EXPECT_EQ(cached_after, cached_before);
    for (int sym = 1; sym <= 4; ++sym) {
      const std::string& reply = agg_replies[static_cast<size_t>(sym - 1)];
      EXPECT_EQ(ErrorPayloads(reply), "") << reply;
      EXPECT_NE(
          reply.find(pgwire::DataRow(
              Row({Value(int64_t{sym + 2}), Value(int64_t{(sym + 2) * 10})}))),
          std::string::npos)
          << reply;
    }
    for (int sym = 1; sym <= 4; ++sym) {
      const std::string& reply = str_replies[static_cast<size_t>(sym - 1)];
      EXPECT_EQ(ErrorPayloads(reply), "") << reply;
      EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(int64_t{sym})}))),
                std::string::npos)
          << reply;
    }

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ExtendedQueryParseFailsClosedOnInvalidAndUnsafeTemplateSyntax) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  const std::string path = "pg_ext_parse_unsafe_tpl-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { (void)server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE ext_unsafe_t (k INT64, s VARCHAR);"
                     "INSERT INTO ext_unsafe_t VALUES (1, 'ok_val');")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto parse_only = [&](const std::string& sql) {
      std::string parse_body(1, '\0');
      parse_body.append(sql);
      parse_body.push_back('\0');
      pgwire::AppendUint16(&parse_body, 0);
      EXPECT_TRUE(SendAll(client, frame('P', parse_body) + frame('S', {})));
      return ReadUntilReady(client);
    };

    ASSERT_EQ(ErrorPayloads(parse_only("SELECT 'ok'")), "");
    ASSERT_EQ(ErrorPayloads(parse_only("SELECT r'ok'")), "");
    ASSERT_EQ(ErrorPayloads(parse_only("SELECT ''")), "");
    ASSERT_EQ(ErrorPayloads(parse_only("SELECT 1 # 'a'")), "");
    ASSERT_EQ(ErrorPayloads(
                  parse_only("SELECT k FROM ext_unsafe_t WHERE s LIKE 'ok%'")),
              "");
    const size_t before_safe_like =
        GoogleSqlFrontend::CachedStatementCountForTest();
    ASSERT_EQ(ErrorPayloads(parse_only(
                  "SELECT k FROM ext_unsafe_t WHERE s LIKE 'other%'")),
              "");
    const size_t after_safe_like =
        GoogleSqlFrontend::CachedStatementCountForTest();

    const std::string like_bad_backslash =
        parse_only("SELECT k FROM ext_unsafe_t WHERE s LIKE 'bad\\\\'");
    const size_t after_unsafe_like =
        GoogleSqlFrontend::CachedStatementCountForTest();

    const std::vector<std::string> invalid_sqls = {
        "SELECT FROM",       "SELECT s LIKE 'bad\\' FROM ext_unsafe_t",
        "SELECT 'a\nb'",     "SELECT 'a\\z'",
        "SELECT 'a\\uzzzz'", "SELECT ''''",
        "SELECT r'ab\\'",    "SELECT 1 # '\nINVALID '",
        "SELECT 1e",         "SELECT 'a\rb'",
    };
    std::vector<std::string> invalid_errors;
    for (const std::string& sql : invalid_sqls) {
      invalid_errors.push_back(ErrorPayloads(parse_only(sql)));
    }
    const std::string unclosed_comment_err =
        ErrorPayloads(parse_only("SELECT 1 /* unclosed"));

    EXPECT_EQ(after_safe_like, before_safe_like);
    EXPECT_GT(after_unsafe_like, after_safe_like) << like_bad_backslash;
    for (size_t i = 0; i < invalid_sqls.size(); ++i) {
      EXPECT_NE(invalid_errors[i].find("42601"), std::string::npos)
          << "sql=" << invalid_sqls[i] << " err=" << invalid_errors[i];
    }
    EXPECT_NE(unclosed_comment_err.find("54000"), std::string::npos)
        << unclosed_comment_err;

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ExtendedQueryParseSkipsEagerProbeAndCachesDescribeAcrossCalls) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  const std::string path = "pg_ext_lazy_describe-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { (void)server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TABLE ext_lazy_t (k INT64, label VARCHAR);"
                             "INSERT INTO ext_lazy_t VALUES (7, 'seven'), "
                             "(42, 'forty-two');")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto parse_msg = [&](const std::string& name, const std::string& sql,
                         const std::vector<uint32_t>& oids = {}) {
      std::string body = name;
      body.push_back('\0');
      body.append(sql);
      body.push_back('\0');
      pgwire::AppendUint16(&body, static_cast<uint16_t>(oids.size()));
      for (const uint32_t oid : oids) {
        pgwire::AppendUint32(&body, oid);
      }
      return frame('P', body);
    };
    auto bind_msg = [&](const std::string& portal, const std::string& stmt,
                        const std::vector<std::string>& params,
                        const std::vector<uint16_t>& rfmts) {
      std::string body = portal;
      body.push_back('\0');
      body.append(stmt);
      body.push_back('\0');
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, static_cast<uint16_t>(params.size()));
      for (const std::string& p : params) {
        pgwire::AppendUint32(&body, static_cast<uint32_t>(p.size()));
        body.append(p);
      }
      pgwire::AppendUint16(&body, static_cast<uint16_t>(rfmts.size()));
      for (const uint16_t fmt : rfmts) {
        pgwire::AppendUint16(&body, fmt);
      }
      return frame('B', body);
    };
    auto desc_msg = [&](char target, const std::string& name) {
      std::string body(1, target);
      body.append(name);
      body.push_back('\0');
      return frame('D', body);
    };
    auto exec_msg = [&](const std::string& portal) {
      std::string body = portal;
      body.push_back('\0');
      pgwire::AppendUint32(&body, 0);
      return frame('E', body);
    };
    auto parse_frames = [](const std::string& wire) {
      std::vector<std::pair<char, std::string>> out;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const auto len = pgwire::ReadUint32(wire, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > wire.size()) {
          break;
        }
        out.emplace_back(tag, wire.substr(pos + 5, len.Value() - 4));
        pos += 1 + len.Value();
      }
      return out;
    };
    auto probes = []() {
      return PlanCacheStats().pgwire_probe_executions.load(
          std::memory_order_relaxed);
    };

    const uint64_t p0 = probes();
    ASSERT_TRUE(SendAll(
        client,
        parse_msg("", "SELECT k, label FROM ext_lazy_t WHERE k = 42") +
            bind_msg("", "", {}, {0}) + exec_msg("") +
            parse_msg("", "SELECT k, label FROM ext_lazy_t WHERE k = 42") +
            bind_msg("", "", {}, {1}) + exec_msg("") +
            parse_msg("s_param",
                      "SELECT k, label FROM ext_lazy_t WHERE k = $1") +
            parse_msg("s_noparam",
                      "SELECT k, label FROM ext_lazy_t WHERE k = 7") +
            parse_msg("s_explain", "EXPLAIN SELECT k FROM ext_lazy_t") +
            frame('S', {})));
    const std::string no_desc_reply = ReadUntilReady(client);
    const uint64_t p1 = probes();

    ASSERT_EQ(ErrorPayloads(no_desc_reply), "") << no_desc_reply;
    EXPECT_EQ(p1, p0);
    const auto nd_frames = parse_frames(no_desc_reply);
    std::vector<std::string> data_rows;
    for (const auto& [tag, body] : nd_frames) {
      if (tag == 'D') {
        data_rows.push_back(body);
      }
    }
    ASSERT_EQ(data_rows.size(), 2U);
    EXPECT_NE(no_desc_reply.find(pgwire::DataRow(
                  Row({Value(int64_t{42}), Value(std::string("forty-two"))}))),
              std::string::npos);
    EXPECT_EQ(pgwire::ReadUint32(data_rows[1], 2).Value(), 8U);
    EXPECT_EQ(pgwire::ReadUint32(data_rows[1], 10).Value(), 42U);
    EXPECT_EQ(pgwire::ReadUint32(data_rows[1], 14).Value(), 9U);
    EXPECT_EQ(data_rows[1].substr(18, 9), "forty-two");

    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_param") + frame('S', {})));
    const std::string desc_param_1 = ReadUntilReady(client);
    const uint64_t p2 = probes();
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_param") + frame('S', {})));
    const std::string desc_param_2 = ReadUntilReady(client);
    const uint64_t p3 = probes();

    ASSERT_EQ(ErrorPayloads(desc_param_1), "") << desc_param_1;
    EXPECT_EQ(desc_param_2, desc_param_1);
    EXPECT_EQ(p2, p1 + 1U);
    EXPECT_EQ(p3, p2);
    const auto dp_frames = parse_frames(desc_param_1);
    ASSERT_GE(dp_frames.size(), 3U);
    EXPECT_EQ(dp_frames[0].first, 't');
    EXPECT_EQ(pgwire::ReadUint16(dp_frames[0].second, 0).Value(), 1U);
    EXPECT_EQ(pgwire::ReadUint32(dp_frames[0].second, 2).Value(), 20U);
    EXPECT_EQ(dp_frames[1].first, 'T');

    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_noparam") + frame('S', {})));
    const std::string desc_np = ReadUntilReady(client);
    const uint64_t p4 = probes();
    ASSERT_TRUE(SendAll(client, bind_msg("p_ok", "s_noparam", {}, {1, 0}) +
                                    desc_msg('P', "p_ok") + exec_msg("p_ok") +
                                    frame('S', {})));
    const std::string cached_portal_reply = ReadUntilReady(client);
    const uint64_t p5 = probes();
    ASSERT_TRUE(SendAll(client, bind_msg("p_bad", "s_noparam", {}, {0, 0, 0}) +
                                    frame('S', {})));
    const std::string bad_rfmt_reply = ReadUntilReady(client);
    const uint64_t p6 = probes();

    ASSERT_EQ(ErrorPayloads(desc_np), "") << desc_np;
    ASSERT_EQ(ErrorPayloads(cached_portal_reply), "") << cached_portal_reply;
    EXPECT_EQ(p4, p3 + 1U);
    EXPECT_EQ(p5, p4);
    EXPECT_EQ(p6, p5);
    std::string cp_tags;
    for (const auto& [tag, _] : parse_frames(cached_portal_reply)) {
      cp_tags.push_back(tag);
    }
    EXPECT_EQ(cp_tags, "2TDCZ");
    EXPECT_NE(ErrorPayloads(bad_rfmt_reply).find("08P01"), std::string::npos)
        << bad_rfmt_reply;

    ASSERT_TRUE(SendAll(
        client,
        parse_msg("s_bad_exp1", "EXPLAIN (BOGUS) SELECT 1") + frame('S', {})));
    const std::string bad_exp1 = ErrorPayloads(ReadUntilReady(client));
    ASSERT_TRUE(SendAll(client, parse_msg("s_bad_exp2", "EXPLAIN SELECT FROM") +
                                    frame('S', {})));
    const std::string bad_exp2 = ErrorPayloads(ReadUntilReady(client));

    EXPECT_NE(bad_exp1.find("42601"), std::string::npos) << bad_exp1;
    EXPECT_NE(bad_exp2.find("42601"), std::string::npos) << bad_exp2;

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ExtendedQueryDescribeCacheInvalidatesOnDdlAndRespectsAbortedTxn) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  const std::string path = "pg_ext_desc_ddl_inv-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread worker([&] { (void)server.Run(&error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE ext_ddl_inv (a INT64);"
                                     "INSERT INTO ext_ddl_inv VALUES (7);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    auto frame = [](char tag, const std::string& body) {
      std::string out(1, tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };
    auto parse_msg = [&](const std::string& name, const std::string& sql) {
      std::string body = name;
      body.push_back('\0');
      body.append(sql);
      body.push_back('\0');
      pgwire::AppendUint16(&body, 0);
      return frame('P', body);
    };
    auto bind_msg = [&](const std::string& portal, const std::string& stmt) {
      std::string body = portal;
      body.push_back('\0');
      body.append(stmt);
      body.push_back('\0');
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 0);
      return frame('B', body);
    };
    auto desc_msg = [&](char target, const std::string& name) {
      std::string body(1, target);
      body.append(name);
      body.push_back('\0');
      return frame('D', body);
    };
    auto exec_msg = [&](const std::string& portal) {
      std::string body = portal;
      body.push_back('\0');
      pgwire::AppendUint32(&body, 0);
      return frame('E', body);
    };
    auto close_msg = [&](char target, const std::string& name) {
      std::string body(1, target);
      body.append(name);
      body.push_back('\0');
      return frame('C', body);
    };
    auto row_desc_cols = [](const std::string& wire)
        -> std::vector<std::pair<std::string, uint32_t>> {
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const auto len = pgwire::ReadUint32(wire, pos + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            pos + 1 + len.Value() > wire.size()) {
          break;
        }
        const size_t body_start = pos + 5;
        const size_t body_end = pos + 1 + len.Value();
        if (tag == 'T') {
          const uint16_t ncols = pgwire::ReadUint16(wire, body_start).Value();
          size_t off = body_start + 2;
          std::vector<std::pair<std::string, uint32_t>> cols;
          for (uint16_t i = 0; i < ncols && off < body_end; ++i) {
            const size_t nul = wire.find('\0', off);
            const std::string name = wire.substr(off, nul - off);
            const uint32_t oid = pgwire::ReadUint32(wire, nul + 1 + 6).Value();
            cols.emplace_back(name, oid);
            off = nul + 1 + 18;
          }
          return cols;
        }
        pos = body_end;
      }
      return {};
    };
    auto probes = []() {
      return PlanCacheStats().pgwire_probe_executions.load(
          std::memory_order_relaxed);
    };

    const uint64_t p0 = probes();
    ASSERT_TRUE(SendAll(
        client,
        parse_msg("s_star", "SELECT * FROM ext_ddl_inv") + frame('S', {})));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    const uint64_t p_after_parse = probes();
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string d1 = ReadUntilReady(client);
    const uint64_t p1 = probes();
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string d2 = ReadUntilReady(client);
    const uint64_t p2 = probes();

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("ALTER TABLE ext_ddl_inv RENAME COLUMN a TO a_renamed;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") +
                                    bind_msg("", "s_star") + exec_msg("") +
                                    frame('S', {})));
    const std::string after_alter = ReadUntilReady(client);
    const uint64_t p3 = probes();

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN; SELECT 1 / 0;")));
    ASSERT_FALSE(ErrorPayloads(ReadUntilReady(client)).empty());
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string aborted_desc = ErrorPayloads(ReadUntilReady(client));
    const uint64_t p4 = probes();
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("BEGIN; ALTER TABLE ext_ddl_inv RENAME COLUMN a_renamed "
                     "TO a_tx;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string in_txn_alter_desc = ReadUntilReady(client);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string after_rb_desc = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(client, QueryMessage("DROP TABLE ext_ddl_inv;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string after_drop = ErrorPayloads(ReadUntilReady(client));

    ASSERT_TRUE(SendAll(
        client,
        QueryMessage("CREATE TABLE ext_ddl_inv (a VARCHAR, b INT64);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_star") + frame('S', {})));
    const std::string after_recreate = ReadUntilReady(client);

    ASSERT_TRUE(SendAll(client, close_msg('S', "s_star") +
                                    desc_msg('S', "s_star") + frame('S', {})));
    const std::string after_close = ErrorPayloads(ReadUntilReady(client));

    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client, parse_msg("", "SELECT 1 AS c1") + bind_msg("p_named_keep", "") +
                    parse_msg("", "SELECT 1 AS x, 2 AS y") + desc_msg('S', "") +
                    desc_msg('P', "p_named_keep") + frame('S', {})));
    const std::string reparse_reply = ReadUntilReady(client);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

    EXPECT_EQ(p_after_parse, p0);
    EXPECT_EQ(row_desc_cols(d1).size(), 1U);
    EXPECT_EQ(d2, d1);
    EXPECT_EQ(p1, p0 + 1U);
    EXPECT_EQ(p2, p1);
    ASSERT_EQ(ErrorPayloads(after_alter), "") << after_alter;
    EXPECT_EQ(p3, p2 + 1U);
    const auto alter_cols = row_desc_cols(after_alter);
    ASSERT_EQ(alter_cols.size(), 1U);
    EXPECT_EQ(alter_cols[0].first, "a_renamed");
    EXPECT_NE(after_alter.find(pgwire::DataRow(Row({Value(int64_t{7})}))),
              std::string::npos);
    EXPECT_NE(aborted_desc.find("25P02"), std::string::npos) << aborted_desc;
    EXPECT_EQ(p4, p3);
    ASSERT_EQ(ErrorPayloads(in_txn_alter_desc), "") << in_txn_alter_desc;
    ASSERT_EQ(row_desc_cols(in_txn_alter_desc).size(), 1U);
    EXPECT_EQ(row_desc_cols(in_txn_alter_desc)[0].first, "a_tx");
    ASSERT_EQ(ErrorPayloads(after_rb_desc), "") << after_rb_desc;
    ASSERT_EQ(row_desc_cols(after_rb_desc).size(), 1U);
    EXPECT_EQ(row_desc_cols(after_rb_desc)[0].first, "a_renamed");
    EXPECT_NE(after_drop.find("42P01"), std::string::npos) << after_drop;
    ASSERT_EQ(ErrorPayloads(after_recreate), "") << after_recreate;
    const auto rec_cols = row_desc_cols(after_recreate);
    ASSERT_EQ(rec_cols.size(), 2U);
    EXPECT_EQ(rec_cols[0].second,
              pgwire::ValueTypeToPgTypeOid(ValueType::kVarChar));
    EXPECT_EQ(rec_cols[1].second, 20U);
    EXPECT_NE(after_close.find("26000"), std::string::npos) << after_close;
    ASSERT_EQ(ErrorPayloads(reparse_reply), "") << reparse_reply;
    std::string second_t_suffix;
    for (size_t pos = 0, seen_t = 0; pos + 5 <= reparse_reply.size();) {
      const char tag = reparse_reply[pos];
      const uint32_t len = pgwire::ReadUint32(reparse_reply, pos + 1).Value();
      if (tag == 'T' && ++seen_t == 2U) {
        second_t_suffix = reparse_reply.substr(pos);
        break;
      }
      pos += 1U + len;
    }
    const auto kept_cols = row_desc_cols(second_t_suffix);
    ASSERT_EQ(kept_cols.size(), 1U);
    EXPECT_EQ(kept_cols[0].first, "c1");

    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE ext_rb_type (a INT64);"
                                     "INSERT INTO ext_rb_type VALUES (42);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client,
        parse_msg("s_rb_type", "SELECT a FROM ext_rb_type") + frame('S', {})));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(
        SendAll(client, QueryMessage("BEGIN; DROP TABLE ext_rb_type;"
                                     "CREATE TABLE ext_rb_type (a VARCHAR);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(client, desc_msg('S', "s_rb_type") + frame('S', {})));
    const std::string rb_in_txn_desc = ReadUntilReady(client);
    ASSERT_TRUE(SendAll(client, QueryMessage("ROLLBACK;")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client, bind_msg("", "s_rb_type") + exec_msg("") + frame('S', {})));
    const std::string rb_after_exec = ReadUntilReady(client);

    ASSERT_EQ(ErrorPayloads(rb_in_txn_desc), "") << rb_in_txn_desc;
    ASSERT_EQ(row_desc_cols(rb_in_txn_desc).size(), 1U);
    EXPECT_EQ(row_desc_cols(rb_in_txn_desc)[0].second,
              pgwire::ValueTypeToPgTypeOid(ValueType::kVarChar));
    ASSERT_EQ(ErrorPayloads(rb_after_exec), "") << rb_after_exec;
    EXPECT_NE(rb_after_exec.find(pgwire::DataRow(Row({Value(int64_t{42})}))),
              std::string::npos);

    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TEMP TABLE ext_tmp_type (a INT64);")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(
        SendAll(client, parse_msg("s_tmp_type", "SELECT a FROM ext_tmp_type") +
                            desc_msg('S', "s_tmp_type") + frame('S', {})));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client, QueryMessage("DROP TABLE ext_tmp_type;"
                             "CREATE TEMP TABLE ext_tmp_type (a VARCHAR);"
                             "INSERT INTO ext_tmp_type VALUES ('hi');")));
    ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");
    ASSERT_TRUE(SendAll(
        client, bind_msg("", "s_tmp_type") + exec_msg("") + frame('S', {})));
    const std::string tmp_after_exec = ReadUntilReady(client);

    ASSERT_EQ(ErrorPayloads(tmp_after_exec), "") << tmp_after_exec;
    EXPECT_NE(
        tmp_after_exec.find(pgwire::DataRow(Row({Value(std::string("hi"))}))),
        std::string::npos);

    close(client);
    server.RequestStop();
    worker.join();
  }
  Database::Create(path).MoveValue()->DeleteAll();
}

TEST(PostgresServerTest,
     ExtendedQueryImplicitTxnSafetyForPipelinedFlushAndMutations) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  auto frame = [](char tag, const std::string& body) {
    std::string out(1, tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out.append(body);
    return out;
  };
  auto parse_msg = [&](const std::string& name, const std::string& sql) {
    std::string body = name;
    body.push_back('\0');
    body.append(sql);
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  auto bind_msg = [&](const std::string& portal, const std::string& stmt) {
    std::string body = portal;
    body.push_back('\0');
    body.append(stmt);
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return frame('B', body);
  };
  auto exec_msg = [&](const std::string& portal, uint32_t max_rows = 0) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };
  auto close_msg = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name);
    body.push_back('\0');
    return frame('C', body);
  };
  auto read_until_tag = [](int fd, char target_tag, int timeout_ms = 5000) {
    std::string result;
    while (true) {
      pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
      if (poll(&pfd, 1, timeout_ms) <= 0) {
        return std::string();
      }
      std::array<char, 4096> buf{};
      const ssize_t n = recv(fd, buf.data(), buf.size(), 0);
      if (n <= 0) {
        return std::string();
      }
      result.append(buf.data(), static_cast<size_t>(n));
      size_t cursor = 0;
      while (cursor + 5 <= result.size()) {
        const auto len = pgwire::ReadUint32(result, cursor + 1);
        if (!len.HasValue() || len.Value() < 4 ||
            cursor + 1 + len.Value() > result.size()) {
          break;
        }
        if (result[cursor] == target_tag || result[cursor] == 'E' ||
            result[cursor] == 'Z') {
          return result;
        }
        cursor += 1 + len.Value();
      }
    }
  };
  auto has_tag = [](const std::string& bytes, char tag) {
    size_t cursor = 0;
    while (cursor + 5 <= bytes.size()) {
      const auto len = pgwire::ReadUint32(bytes, cursor + 1);
      if (!len.HasValue() || len.Value() < 4 ||
          cursor + 1 + len.Value() > bytes.size()) {
        break;
      }
      if (bytes[cursor] == tag) {
        return true;
      }
      cursor += 1 + len.Value();
    }
    return false;
  };
  auto ready_status = [](const std::string& bytes) -> char {
    char status = '\0';
    size_t cursor = 0;
    while (cursor + 5 <= bytes.size()) {
      const auto len = pgwire::ReadUint32(bytes, cursor + 1);
      if (!len.HasValue() || len.Value() < 4 ||
          cursor + 1 + len.Value() > bytes.size()) {
        break;
      }
      if (bytes[cursor] == 'Z' && len.Value() == 5) {
        status = bytes[cursor + 5];
      }
      cursor += 1 + len.Value();
    }
    return status;
  };

  for (const size_t workers : {size_t{2}, size_t{0}}) {
    SCOPED_TRACE(workers);
    const std::string path = "pg_ext_ro_safety-" + RandomString();
    {
      PostgresServerOptions options;
      options.port = 0;
      options.read_worker_threads = workers;
      PostgresServer server(path, options);
      std::string error;
      ASSERT_TRUE(server.Listen(&error)) << error;
      std::jthread worker([&] { (void)server.Run(&error); });
      StopGuard stop_guard{&server};

      const int client = ConnectClient(server.BoundPort());
      ASSERT_GE(client, 0);
      ASSERT_TRUE(
          SendAll(client, QueryMessage("CREATE TABLE t (id INT64, v INT64);"
                                       "INSERT INTO t VALUES (1, 10), (2, 20);"
                                       "SELECT COUNT(*) FROM t;")));
      ASSERT_EQ(ErrorPayloads(ReadUntilReady(client)), "");

      ASSERT_TRUE(SendAll(
          client, parse_msg("", "SELECT v FROM t WHERE id = 1") +
                      bind_msg("", "") + exec_msg("") +
                      parse_msg("", "INSERT INTO t VALUES (3, 30)") +
                      bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string pipe_ok = ReadUntilReady(client);

      ASSERT_EQ(ErrorPayloads(pipe_ok), "") << pipe_ok;
      EXPECT_EQ(ready_status(pipe_ok), 'I');
      EXPECT_NE(pipe_ok.find(pgwire::DataRow(Row({Value(int64_t{10})}))),
                std::string::npos);

      ASSERT_TRUE(SendAll(
          client,
          parse_msg("", "SELECT v FROM t WHERE id = 1") + bind_msg("", "") +
              exec_msg("") + parse_msg("", "INSERT INTO t VALUES (99, 990)") +
              bind_msg("", "") + exec_msg("") + parse_msg("", "SELECT 1 / 0") +
              bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string pipe_rb = ReadUntilReady(client);
      ASSERT_TRUE(SendAll(
          client, QueryMessage("SELECT COUNT(*) FROM t WHERE id = 99;")));
      const std::string check_rb = ReadUntilReady(client);

      EXPECT_FALSE(ErrorPayloads(pipe_rb).empty());
      EXPECT_EQ(ready_status(pipe_rb), 'I');
      EXPECT_EQ(ErrorPayloads(check_rb), "");
      EXPECT_NE(check_rb.find(pgwire::DataRow(Row({Value(int64_t{0})}))),
                std::string::npos);

      ASSERT_TRUE(SendAll(
          client, parse_msg("", "SELECT v FROM t WHERE id = 2") +
                      bind_msg("", "") + exec_msg("") + frame('H', {})));
      const std::string flush_sel = read_until_tag(client, 'C');
      ASSERT_TRUE(has_tag(flush_sel, 'C')) << flush_sel;
      ASSERT_EQ(ErrorPayloads(flush_sel), "") << flush_sel;
      ASSERT_TRUE(SendAll(
          client, parse_msg("", "INSERT INTO t VALUES (4, 40)") +
                      bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string flush_ins = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(flush_ins), "") << flush_ins;
      EXPECT_EQ(ready_status(flush_ins), 'I');

      ASSERT_TRUE(SendAll(
          client, parse_msg("", "SELECT v FROM t WHERE id = 1") +
                      bind_msg("", "") + exec_msg("") + frame('H', {})));
      const std::string flush_sel2 = read_until_tag(client, 'C');
      ASSERT_TRUE(has_tag(flush_sel2, 'C')) << flush_sel2;
      ASSERT_TRUE(SendAll(
          client, parse_msg("", "BEGIN") + bind_msg("", "") + exec_msg("") +
                      parse_msg("", "INSERT INTO t VALUES (5, 50)") +
                      bind_msg("", "") + exec_msg("") +
                      parse_msg("", "COMMIT") + bind_msg("", "") +
                      exec_msg("") + frame('S', {})));
      const std::string flush_begin_ins = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(flush_begin_ins), "") << flush_begin_ins;
      EXPECT_EQ(ready_status(flush_begin_ins), 'I');

      ASSERT_TRUE(SendAll(
          client, parse_msg("", "SELECT v FROM t WHERE id = 1") +
                      bind_msg("", "") + exec_msg("") + frame('H', {}) +
                      parse_msg("", "INSERT INTO t VALUES (6, 60)") +
                      bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string same_buf_flush = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(same_buf_flush), "") << same_buf_flush;
      EXPECT_EQ(ready_status(same_buf_flush), 'I');

      ASSERT_TRUE(SendAll(
          client, parse_msg("", "SELECT v FROM t WHERE id = 1 FOR UPDATE") +
                      bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string for_update = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(for_update), "") << for_update;
      EXPECT_EQ(ready_status(for_update), 'I');

      ASSERT_TRUE(SendAll(
          client,
          parse_msg("", "EXPLAIN ANALYZE INSERT INTO t VALUES (7, 70)") +
              bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string ea_ins = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(ea_ins), "") << ea_ins;
      EXPECT_EQ(ready_status(ea_ins), 'I');

      ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN;")));
      ASSERT_EQ(ready_status(ReadUntilReady(client)), 'T');
      ASSERT_TRUE(SendAll(client, parse_msg("", "SELECT COUNT(*) FROM t") +
                                      bind_msg("", "") + exec_msg("") +
                                      frame('S', {})));
      const std::string blk_sel = ReadUntilReady(client);
      ASSERT_EQ(ErrorPayloads(blk_sel), "") << blk_sel;
      ASSERT_EQ(ready_status(blk_sel), 'T');
      ASSERT_TRUE(SendAll(
          client, parse_msg("", "INSERT INTO t VALUES (8, 80)") +
                      bind_msg("", "") + exec_msg("") + frame('S', {})));
      const std::string blk_ins = ReadUntilReady(client);
      ASSERT_EQ(ErrorPayloads(blk_ins), "") << blk_ins;
      ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
      ASSERT_EQ(ready_status(ReadUntilReady(client)), 'I');

      ASSERT_TRUE(
          SendAll(client, parse_msg("s_susp", "SELECT id FROM t ORDER BY id") +
                              bind_msg("p_susp", "s_susp") +
                              exec_msg("p_susp", 1) + frame('H', {})));
      const std::string susp = read_until_tag(client, 's');
      ASSERT_TRUE(has_tag(susp, 's')) << susp;
      ASSERT_EQ(ErrorPayloads(susp), "") << susp;
      ASSERT_TRUE(
          SendAll(client, parse_msg("s_ins", "INSERT INTO t VALUES (9, 90)") +
                              bind_msg("p_ins", "s_ins") + exec_msg("p_ins") +
                              frame('S', {})));
      const std::string susp_ins = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(susp_ins), "") << susp_ins;
      EXPECT_EQ(ready_status(susp_ins), 'I');

      ASSERT_TRUE(
          SendAll(client, parse_msg("s_max", "SELECT id FROM t ORDER BY id") +
                              bind_msg("p_max", "s_max") +
                              exec_msg("p_max", 1) + frame('S', {})));
      const std::string susp_sync = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(susp_sync), "") << susp_sync;
      EXPECT_TRUE(has_tag(susp_sync, 's')) << susp_sync;
      EXPECT_EQ(ready_status(susp_sync), 'I');

      ASSERT_TRUE(
          SendAll(client, parse_msg("s_cls", "SELECT COUNT(*) FROM t") +
                              bind_msg("p_cls", "s_cls") + exec_msg("p_cls") +
                              close_msg('P', "p_cls") +
                              close_msg('S', "s_cls") + frame('S', {})));
      const std::string with_close = ReadUntilReady(client);

      EXPECT_EQ(ErrorPayloads(with_close), "") << with_close;
      EXPECT_NE(with_close.find(pgwire::DataRow(Row({Value(int64_t{9})}))),
                std::string::npos);
      EXPECT_EQ(ready_status(with_close), 'I');

      close(client);
      server.RequestStop();
      worker.join();
    }
    Database::Create(path).MoveValue()->DeleteAll();
  }
}

TEST(PostgresServerTest,
     ExtendedQuerySingleSelectSyncSurvivesConcurrentInsertMidScan) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  auto frame = [](char tag, const std::string& body) {
    std::string out(1, tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out.append(body);
    return out;
  };
  auto parse_msg = [&](const std::string& name, const std::string& sql) {
    std::string body = name;
    body.push_back('\0');
    body.append(sql);
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  auto bind_msg = [&](const std::string& portal, const std::string& stmt) {
    std::string body = portal;
    body.push_back('\0');
    body.append(stmt);
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return frame('B', body);
  };
  auto exec_msg = [&](const std::string& portal) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, 0);
    return frame('E', body);
  };
  auto close_msg = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name);
    body.push_back('\0');
    return frame('C', body);
  };

  for (const size_t workers : {size_t{2}, size_t{0}}) {
    SCOPED_TRACE(workers);
    const std::string path = "pg_ext_ro_midscan-" + RandomString();
    {
      PostgresServerOptions options;
      options.port = 0;
      options.read_worker_threads = workers;
      PostgresServer server(path, options);
      std::string error;
      ASSERT_TRUE(server.Listen(&error)) << error;
      std::jthread worker([&] { (void)server.Run(&error); });
      StopGuard stop_guard{&server};

      const int writer = ConnectClient(server.BoundPort());
      ASSERT_GE(writer, 0);
      ASSERT_TRUE(SendAll(
          writer, QueryMessage("CREATE TABLE big_ro (id INT64, v INT64);")));
      ASSERT_EQ(ErrorPayloads(ReadUntilReady(writer)), "");
      constexpr int64_t kInitialRows = 16000;
      for (int64_t base = 0; base < kInitialRows; base += 1000) {
        std::string sql = "INSERT INTO big_ro VALUES ";
        for (int64_t i = 0; i < 1000; ++i) {
          if (i != 0) {
            sql.push_back(',');
          }
          sql += "(" + std::to_string(base + i) + "," +
                 std::to_string((base + i) * 3) + ")";
        }
        sql.push_back(';');
        ASSERT_TRUE(SendAll(writer, QueryMessage(sql)));
        ASSERT_EQ(ErrorPayloads(ReadUntilReady(writer, 15000)), "");
      }
      ASSERT_TRUE(
          SendAll(writer, QueryMessage("SELECT COUNT(*) FROM big_ro;")));
      ASSERT_EQ(ErrorPayloads(ReadUntilReady(writer, 15000)), "");

      const int reader = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      ASSERT_GE(reader, 0);
      const int rcvbuf = 4096;
      setsockopt(reader, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr), 1);
      ASSERT_EQ(
          connect(reader, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
      ASSERT_TRUE(SendAll(reader, StartupMessage()));
      ASSERT_FALSE(ReadUntilReady(reader).empty());

      std::string wide_sql = "SELECT id, v";
      for (int c = 0; c < 12; ++c) {
        wide_sql += ", id + " + std::to_string(c);
      }
      wide_sql += " FROM big_ro";
      ASSERT_TRUE(SendAll(reader, parse_msg("s_ro", wide_sql) +
                                      bind_msg("p_ro", "s_ro") +
                                      exec_msg("p_ro") +
                                      close_msg('S', "s_ro") + frame('S', {})));
      ASSERT_TRUE(SendAll(
          reader, parse_msg("", "INSERT INTO big_ro VALUES (1000000, 888)") +
                      bind_msg("", "") + exec_msg("") + frame('S', {})));

      std::string buf;
      size_t cursor = 0;
      bool saw_data_row = false;
      bool saw_ready = false;
      while (!saw_data_row && !saw_ready) {
        pollfd pfd{.fd = reader, .events = POLLIN, .revents = 0};
        ASSERT_GT(poll(&pfd, 1, 15000), 0);
        std::array<char, 512> chunk{};
        const ssize_t n = recv(reader, chunk.data(), chunk.size(), 0);
        ASSERT_GT(n, 0);
        buf.append(chunk.data(), static_cast<size_t>(n));
        while (cursor + 5 <= buf.size()) {
          const auto len = pgwire::ReadUint32(buf, cursor + 1);
          if (!len.HasValue() || len.Value() < 4 ||
              cursor + 1 + len.Value() > buf.size()) {
            break;
          }
          if (buf[cursor] == 'D') {
            saw_data_row = true;
          } else if (buf[cursor] == 'Z') {
            saw_ready = true;
          }
          cursor += 1 + len.Value();
        }
      }
      ASSERT_TRUE(saw_data_row);
      ASSERT_FALSE(saw_ready);

      ASSERT_TRUE(SendAll(
          writer, QueryMessage("INSERT INTO big_ro VALUES (999999, 777);")));
      ASSERT_EQ(ErrorPayloads(ReadUntilReady(writer, 15000)), "");

      while (!saw_ready) {
        pollfd pfd{.fd = reader, .events = POLLIN, .revents = 0};
        ASSERT_GT(poll(&pfd, 1, 15000), 0);
        std::array<char, 65536> chunk{};
        const ssize_t n = recv(reader, chunk.data(), chunk.size(), 0);
        ASSERT_GT(n, 0);
        buf.append(chunk.data(), static_cast<size_t>(n));
        while (cursor + 5 <= buf.size()) {
          const auto len = pgwire::ReadUint32(buf, cursor + 1);
          if (!len.HasValue() || len.Value() < 4 ||
              cursor + 1 + len.Value() > buf.size()) {
            break;
          }
          if (buf[cursor] == 'Z') {
            saw_ready = true;
          }
          cursor += 1 + len.Value();
        }
      }

      ASSERT_EQ(ErrorPayloads(buf), "") << ErrorPayloads(buf);
      size_t data_rows = 0;
      size_t ready_count = 0;
      size_t pos = 0;
      while (pos + 5 <= buf.size()) {
        const auto len = pgwire::ReadUint32(buf, pos + 1);
        ASSERT_TRUE(len.HasValue());
        ASSERT_GE(len.Value(), 4U);
        if (pos + 1 + len.Value() > buf.size()) {
          break;
        }
        if (buf[pos] == 'D') {
          ++data_rows;
        } else if (buf[pos] == 'Z') {
          ++ready_count;
        }
        pos += 1 + len.Value();
      }
      while (ready_count < 2) {
        pollfd pfd{.fd = reader, .events = POLLIN, .revents = 0};
        ASSERT_GT(poll(&pfd, 1, 15000), 0);
        std::array<char, 4096> chunk{};
        const ssize_t n = recv(reader, chunk.data(), chunk.size(), 0);
        ASSERT_GT(n, 0);
        buf.append(chunk.data(), static_cast<size_t>(n));
        while (pos + 5 <= buf.size()) {
          const auto len = pgwire::ReadUint32(buf, pos + 1);
          ASSERT_TRUE(len.HasValue());
          ASSERT_GE(len.Value(), 4U);
          if (pos + 1 + len.Value() > buf.size()) {
            break;
          }
          if (buf[pos] == 'Z') {
            ++ready_count;
          }
          pos += 1 + len.Value();
        }
      }
      ASSERT_EQ(ErrorPayloads(buf), "") << ErrorPayloads(buf);
      EXPECT_EQ(data_rows, static_cast<size_t>(kInitialRows));

      ASSERT_TRUE(
          SendAll(reader, QueryMessage("SELECT COUNT(*) FROM big_ro;")));
      const std::string after = ReadUntilReady(reader, 15000);
      EXPECT_EQ(ErrorPayloads(after), "");
      EXPECT_NE(after.find(pgwire::DataRow(Row({Value(kInitialRows + 2)}))),
                std::string::npos);

      close(reader);
      close(writer);
      server.RequestStop();
      worker.join();
    }
    Database::Create(path).MoveValue()->DeleteAll();
  }
}

TEST(PostgresServerTest,
     ExtendedQueryLiteralCacheRespectsFormatDescribeAndTxnState) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "GoogleSQL parser unavailable";
  }
  auto frame = [](char tag, const std::string& body) {
    std::string out(1, tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out.append(body);
    return out;
  };
  auto parse_msg = [&](const std::string& name, const std::string& sql) {
    std::string body = name;
    body.push_back('\0');
    body.append(sql);
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  auto bind_msg = [&](const std::string& portal, const std::string& stmt,
                      const std::vector<uint16_t>& fmts) {
    std::string body = portal;
    body.push_back('\0');
    body.append(stmt);
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, static_cast<uint16_t>(fmts.size()));
    for (const uint16_t f : fmts) {
      pgwire::AppendUint16(&body, f);
    }
    return frame('B', body);
  };
  auto desc_msg = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name);
    body.push_back('\0');
    return frame('D', body);
  };
  auto exec_msg = [&](const std::string& portal, uint32_t max_rows = 0) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };
  auto count_tag = [](const std::string& bytes, char tag) {
    size_t n = 0;
    size_t cursor = 0;
    while (cursor + 5 <= bytes.size()) {
      const auto len = pgwire::ReadUint32(bytes, cursor + 1);
      if (!len.HasValue() || len.Value() < 4 ||
          cursor + 1 + len.Value() > bytes.size()) {
        break;
      }
      if (bytes[cursor] == tag) {
        ++n;
      }
      cursor += 1 + len.Value();
    }
    return n;
  };
  auto ready_status = [](const std::string& bytes) -> char {
    char status = '\0';
    size_t cursor = 0;
    while (cursor + 5 <= bytes.size()) {
      const auto len = pgwire::ReadUint32(bytes, cursor + 1);
      if (!len.HasValue() || len.Value() < 4 ||
          cursor + 1 + len.Value() > bytes.size()) {
        break;
      }
      if (bytes[cursor] == 'Z' && len.Value() == 5) {
        status = bytes[cursor + 5];
      }
      cursor += 1 + len.Value();
    }
    return status;
  };

  for (const size_t workers : {size_t{2}, size_t{0}}) {
    SCOPED_TRACE(workers);
    const std::string path = "pg_ext_lit_cache-" + RandomString();
    {
      PostgresServerOptions options;
      options.port = 0;
      options.read_worker_threads = workers;
      PostgresServer server(path, options);
      std::string error;
      ASSERT_TRUE(server.Listen(&error)) << error;
      std::jthread worker([&] { (void)server.Run(&error); });
      StopGuard stop_guard{&server};

      const int c1 = ConnectClient(server.BoundPort());
      const int c2 = ConnectClient(server.BoundPort());
      ASSERT_GE(c1, 0);
      ASSERT_GE(c2, 0);

      auto run_ext = [&](int fd, const std::string& sql,
                         const std::vector<uint16_t>& fmts, bool describe) {
        std::string msg = parse_msg("", sql) + bind_msg("", "", fmts);
        if (describe) {
          msg += desc_msg('P', "");
        }
        msg += exec_msg("") + frame('S', {});
        EXPECT_TRUE(SendAll(fd, msg));
        return ReadUntilReady(fd);
      };

      const std::string sql = "SELECT 1 AS a, 'hi' AS b";
      const uint64_t h0 = server.CachedLiteralReplyCount();
      const std::string text_cold = run_ext(c1, sql, {0}, false);
      ASSERT_EQ(ErrorPayloads(text_cold), "") << text_cold;
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0);
      const std::string text_warm = run_ext(c1, sql, {0}, false);
      EXPECT_EQ(text_warm, text_cold);
      EXPECT_EQ(count_tag(text_warm, 'T'), 1U);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 1);

      const std::string bin_cold = run_ext(c1, sql, {1}, false);
      ASSERT_EQ(ErrorPayloads(bin_cold), "") << bin_cold;
      EXPECT_NE(bin_cold, text_cold);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 1);
      const std::string bin_warm = run_ext(c1, sql, {1}, false);
      EXPECT_EQ(bin_warm, bin_cold);
      EXPECT_EQ(count_tag(bin_warm, 'T'), 1U);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 2);

      const std::string desc_cold = run_ext(c1, sql, {1}, true);
      ASSERT_EQ(ErrorPayloads(desc_cold), "") << desc_cold;
      EXPECT_EQ(count_tag(desc_cold, 'T'), 1U);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 2);
      const std::string desc_warm = run_ext(c1, sql, {1}, true);
      EXPECT_EQ(desc_warm, desc_cold);
      EXPECT_EQ(count_tag(desc_warm, 'T'), 1U);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 3);

      const std::string mixed_cold = run_ext(c1, sql, {1, 0}, false);
      ASSERT_EQ(ErrorPayloads(mixed_cold), "") << mixed_cold;
      EXPECT_NE(mixed_cold, bin_cold);
      const std::string mixed_warm = run_ext(c1, sql, {1, 0}, false);
      EXPECT_EQ(mixed_warm, mixed_cold);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 4);

      const std::string bad_fmt = run_ext(c1, sql, {0, 1, 0}, false);
      EXPECT_NE(ErrorPayloads(bad_fmt).find("08P01"), std::string::npos);

      const std::string c2_cold = run_ext(c2, sql, {1}, false);
      EXPECT_EQ(c2_cold, bin_cold);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 4);

      std::string nul_q(1, 'Q');
      std::string nul_payload;
      nul_payload.push_back('\0');
      nul_payload.append("E1");
      pgwire::AppendUint16(&nul_payload, 1);
      pgwire::AppendUint16(&nul_payload, 1);
      nul_payload.append(sql);
      nul_payload.push_back('\0');
      pgwire::AppendUint32(&nul_q,
                           static_cast<uint32_t>(4 + nul_payload.size()));
      nul_q.append(nul_payload);
      ASSERT_TRUE(SendAll(c1, nul_q));
      const std::string nul_reply = ReadUntilReady(c1);
      EXPECT_EQ(ready_status(nul_reply), 'I');
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 4);

      ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
      ASSERT_EQ(ready_status(ReadUntilReady(c1)), 'T');
      const std::string in_blk = run_ext(c1, sql, {1}, false);
      EXPECT_EQ(ErrorPayloads(in_blk), "");
      EXPECT_EQ(ready_status(in_blk), 'T');
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 4);
      ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT missing_col;")));
      ASSERT_EQ(ready_status(ReadUntilReady(c1)), 'E');
      const std::string aborted = run_ext(c1, sql, {1}, false);
      EXPECT_NE(ErrorPayloads(aborted).find("25P02"), std::string::npos);
      EXPECT_EQ(ready_status(aborted), 'E');
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 4);
      ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
      ASSERT_EQ(ready_status(ReadUntilReady(c1)), 'I');

      const std::string after_rb = run_ext(c1, sql, {1}, false);
      EXPECT_EQ(after_rb, bin_cold);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 5);

      const std::string r1 = run_ext(c1, "SELECT RAND()", {0}, false);
      const std::string r2 = run_ext(c1, "SELECT RAND()", {0}, false);
      EXPECT_NE(r1, r2);
      const std::string e1 = run_ext(c1, "SELECT 1 / 0", {0}, false);
      const std::string e2 = run_ext(c1, "SELECT 1 / 0", {0}, false);
      EXPECT_FALSE(ErrorPayloads(e1).empty());
      EXPECT_EQ(e1, e2);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 5);

      auto run_param = [&](const std::string& val) {
        std::string bbody(2, '\0');
        pgwire::AppendUint16(&bbody, 0);
        pgwire::AppendUint16(&bbody, 1);
        pgwire::AppendUint32(&bbody, static_cast<uint32_t>(val.size()));
        bbody.append(val);
        pgwire::AppendUint16(&bbody, 0);
        EXPECT_TRUE(SendAll(c1, parse_msg("", "SELECT $1") + frame('B', bbody) +
                                    exec_msg("") + frame('S', {})));
        return ReadUntilReady(c1);
      };
      const std::string p1 = run_param("42");
      const std::string p2 = run_param("99");
      EXPECT_EQ(ErrorPayloads(p1), "");
      EXPECT_EQ(ErrorPayloads(p2), "");
      EXPECT_NE(p1, p2);
      EXPECT_EQ(server.CachedLiteralReplyCount(), h0 + 5);

      close(c1);
      close(c2);
      server.RequestStop();
      worker.join();
    }
    Database::Create(path).MoveValue()->DeleteAll();
  }
}

}  // namespace
}  // namespace tinylamb
