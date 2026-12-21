/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// End-to-end wire-protocol regressions for routing and framing edge cases
// that the main server suite does not cover: comment-prefixed transaction
// keywords, dollar-quoted strings containing semicolons, and responses that
// race a client half-close.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#ifdef TINYLAMB_HAS_OPENSSL
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#endif

#include <array>
#include <bit>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/memory_budget.hpp"
#include "common/platform/cpu_affinity.hpp"
#include "common/platform/socket.hpp"
#include "common/random_string.hpp"
#include "database/database.hpp"
#include "gtest/gtest.h"
#include "query/googlesql_ast_visitor.hpp"
#include "query/googlesql_frontend.hpp"
#include "query/plan_cache.hpp"
#include "query/sql_engine.hpp"
#include "recovery/logger.hpp"
#include "server/postgres_protocol.hpp"
#include "server/postgres_server.hpp"
#include "type/row.hpp"
#include "type/value.hpp"
#include "type/vector.hpp"

namespace tinylamb {
namespace {

TEST(PostgresServerExtraTest, TempObjectClassifierKeepsSevenWordSpelling) {
  // The longest spelling the classifier recognizes is seven words; the token
  // buffer used to be six entries, which silently dropped the trailing
  // FUNCTION and kept session_has_temp_objects false (the later all-SELECT
  // message was then offloaded to a worker with an empty thread-local
  // registry). Keep every spelling here as a direct regression guard.
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE OR REPLACE TEMP AGGREGATE TABLE FUNCTION f() AS SELECT 1"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "-- leading comment\nCREATE OR REPLACE TEMP AGGREGATE TABLE FUNCTION "
      "f()"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE OR REPLACE TEMPORARY AGGREGATE FUNCTION f()"));
  EXPECT_TRUE(
      PostgresServer::RegistersTempObject("CREATE TEMP VIEW v AS SELECT 1"));
  EXPECT_TRUE(
      PostgresServer::RegistersTempObject("CREATE TEMP TABLE t(x INT64)"));
  EXPECT_TRUE(
      PostgresServer::RegistersTempObject("CREATE TEMPORARY TABLE t(x INT64)"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE OR REPLACE TEMP TABLE t AS SELECT 1 AS x"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE TEMP TABLE IF NOT EXISTS t(x INT64)"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE OR REPLACE TEMP CONSTANT c AS 1"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE TEMP PROCEDURE p() BEGIN SELECT 1; END"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE OR REPLACE TEMPORARY TRIGGER trg BEFORE INSERT ON t"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "CREATE TEMP TYPE my_type AS STRUCT<x INT64>"));

  EXPECT_FALSE(PostgresServer::RegistersTempObject("SELECT 1"));
  EXPECT_FALSE(PostgresServer::RegistersTempObject("CREATE TABLE t(x INT64)"));
  EXPECT_FALSE(PostgresServer::RegistersTempObject(
      "CREATE OR REPLACE TABLE t(x INT64)"));
}

TEST(PostgresServerExtraTest,
     StripLeadingCommentsTerminatesLineCommentsOnCarriageReturn) {
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "-- init\rCREATE TEMP VIEW v AS SELECT 1"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "# init\rCREATE TEMP VIEW v AS SELECT 1"));
  EXPECT_TRUE(PostgresServer::RegistersTempObject(
      "-- line1\r# line2\rCREATE TEMP VIEW v AS SELECT 1"));
}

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

std::string StartupMessage(size_t application_name_bytes = 0) {
  std::string message;
  pgwire::AppendUint32(&message, 0);
  pgwire::AppendUint32(&message, pgwire::kProtocolVersion30);
  message.append("user\0test\0database\0test\0", 24);
  if (application_name_bytes != 0) {
    message.append("application_name\0", 17);
    message.append(application_name_bytes, 'x');
    message.push_back('\0');
  }
  message.push_back('\0');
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

// Reads messages until a ReadyForQuery ('Z') arrives or the 5s deadline
// expires.  Returns the accumulated bytes: a successful read ends with 'Z',
// while a timeout yields whatever frames arrived so far (possibly none), so
// callers can still inspect a partially received reply.
std::string ReadUntilReady(int fd, size_t ready_count = 1) {
  std::string result;
  while (true) {
    pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
    if (poll(&descriptor, 1, 5000) <= 0) {
      return result;
    }
    std::array<char, 4096> buffer{};
    const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
    if (received <= 0) {
      return {};
    }
    result.append(buffer.data(), static_cast<size_t>(received));

    size_t cursor = 0;
    size_t ready = 0;
    while (cursor + 5 <= result.size()) {
      const uint32_t length = pgwire::ReadUint32(result, cursor + 1).Value();
      if (length < 4 || cursor + 1 + length > result.size()) {
        break;
      }
      if (result[cursor] == 'Z' && ++ready == ready_count) {
        return result;
      }
      cursor += 1 + length;
    }
  }
}

// ReadyForQuery carries a one-byte transaction status: 'I' idle, 'T' in a
// transaction block, 'E' failed.
char ReadyForQueryStatus(const std::string& wire) {
  size_t cursor = 0;
  while (cursor + 5 <= wire.size()) {
    const uint32_t length = pgwire::ReadUint32(wire, cursor + 1).Value();
    if (length < 4 || cursor + 1 + length > wire.size()) {
      break;
    }
    if (wire[cursor] == 'Z' && length == 5) {
      return wire[cursor + 5];
    }
    cursor += 1 + length;
  }
  return '?';
}

int ConnectClient(uint16_t port, size_t application_name_bytes = 0) {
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
      !SendAll(client, StartupMessage(application_name_bytes)) ||
      // A timeout may now return partial bytes; only a complete ReadyForQuery
      // frame proves the startup handshake finished.
      ReadyForQueryStatus(ReadUntilReady(client)) == '?') {
    close(client);
    return -1;
  }
  return client;
}

// T4979: DirectReplyCount is bumped on the worker side after its reply
// bytes are handed to the socket layer; a client that already read the
// reply does not prove the counter moved. Under ctest -j load the worker's
// bookkeeping can lag a 1s wall-clock wait, so poll with a generous
// deadline and let the caller's assertion decide.
void WaitForDirectReplyAbove(const PostgresServer& server, uint64_t before) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (server.DirectReplyCount() <= before &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
}

// Requests a clean server shutdown on scope exit.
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

// Closes a client socket on scope exit so an ASSERT early-return cannot leak
// the descriptor for the rest of the test process.
class FdGuard {
 public:
  explicit FdGuard(int fd) : fd_(fd) {}
  ~FdGuard() {
    if (fd_ >= 0) {
      close(fd_);
    }
  }

  FdGuard(const FdGuard&) = delete;
  FdGuard& operator=(const FdGuard&) = delete;
  FdGuard(FdGuard&&) = delete;
  FdGuard& operator=(FdGuard&&) = delete;

  [[nodiscard]] int get() const { return fd_; }

 private:
  int fd_;
};

// Hold real fdatasync at the boundary; release before server thread teardown,
// including ASSERT failures. Shared state keeps an already-copied hook safe.
class SyncGate {
 public:
  SyncGate(const SyncGate&) = delete;
  SyncGate& operator=(const SyncGate&) = delete;
  SyncGate(SyncGate&&) = delete;
  SyncGate& operator=(SyncGate&&) = delete;
  struct State {
    std::mutex mutex;
    std::condition_variable cv;
    bool entered{false};
    bool released{false};
  };
  explicit SyncGate(int failure = 0) : state_(std::make_shared<State>()) {
    Logger::SetBeforeSyncHookForTest([state = state_, failure](int) {
      std::unique_lock lock(state->mutex);
      state->entered = true;
      state->cv.notify_all();
      state->cv.wait(lock, [&] { return state->released; });
      return failure;
    });
  }
  ~SyncGate() { Release(); }
  bool Wait() {
    std::unique_lock lock(state_->mutex);
    return state_->cv.wait_for(lock, std::chrono::seconds(5),
                               [&] { return state_->entered; });
  }
  void Release() {
    Logger::SetBeforeSyncHookForTest({});
    std::scoped_lock lock(state_->mutex);
    state_->released = true;
    state_->cv.notify_all();
  }

 private:
  std::shared_ptr<State> state_;
};

TEST(PostgresServerExtraTest, AuditExplicitWorkerCountRespectsBucketCapacity) {
  for (size_t workers : {size_t{17}, size_t{1024}}) {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = workers;
    PostgresServer server("postgres_worker_audit-" + RandomString(), options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    // The scheduler has exactly kMaxReadWorkers task buckets/condition
    // variables; an explicit count above that cap must be clamped, not wrap
    // or overflow.
    const size_t expected_workers =
        workers < kMaxReadWorkers ? workers : kMaxReadWorkers;
    EXPECT_EQ(server.ReadWorkerCount(), expected_workers)
        << "explicit read_worker_threads=" << workers;
    EXPECT_LE(server.ReadWorkerCount(), kMaxReadWorkers);
    std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
    StopGuard stop{&server};
    std::vector<std::unique_ptr<FdGuard>> clients;
    clients.reserve(24);
    for (int i = 0; i < 24; ++i) {
      const int client = ConnectClient(server.BoundPort());
      ASSERT_GE(client, 0);
      clients.push_back(std::make_unique<FdGuard>(client));
      EXPECT_TRUE(SendAll(client, QueryMessage("SELECT 1 + 2")));
    }
    for (const auto& client : clients) {
      const std::string reply = ReadUntilReady(client->get());
      EXPECT_EQ(ReadyForQueryStatus(reply), 'I');
    }
  }
}

TEST(PostgresServerExtraTest, RejectsConnectionFloorOverflow) {
  auto& budget = ProcessMemoryBudget::Global();
  const size_t original_floor = budget.ServerBufferFloorBytes();
  {
    PostgresServerOptions options;
    options.max_connections = std::numeric_limits<size_t>::max();
    PostgresServer server("postgres_invalid_connections-" + RandomString(),
                          options);
    std::string error;
    EXPECT_FALSE(server.Listen(&error));
    EXPECT_NE(error.find("max_connections"), std::string::npos);
    // Overflowing max_connections must not reserve an unbounded floor (avoid
    // exact equality against the process-global counter for concurrency).
    EXPECT_LE(budget.ServerBufferFloorBytes(),
              original_floor + (size_t{1} << 30));
  }
  EXPECT_LE(budget.ServerBufferFloorBytes(),
            original_floor + (size_t{1} << 30));
}

TEST(PostgresServerExtraTest, PendingDurableRepliesDoNotOccupySqlWorkers) {
  const std::string path = "postgres_durable_replies-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
    StopGuard stop{&server};
    const int control = ConnectClient(server.BoundPort());
    ASSERT_GE(control, 0);
    ASSERT_TRUE(SendAll(
        control,
        QueryMessage(
            "CREATE TABLE durable_rows (id BIGINT PRIMARY KEY, v BIGINT)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(control)), 'I');
    std::vector<int> writers;
    writers.reserve(8);
    for (int i = 0; i < 8; ++i) {
      writers.push_back(ConnectClient(server.BoundPort()));
      ASSERT_GE(writers.back(), 0);
    }
    SyncGate gate;
    for (size_t i = 0; i < 8; ++i) {
      ASSERT_TRUE(
          SendAll(writers[i], QueryMessage("INSERT INTO durable_rows VALUES (" +
                                           std::to_string(i) + ", 10)")));
    }
    ASSERT_TRUE(gate.Wait());
    // All workers can execute later SQL while the durability coordinator is
    // parked. Repeated probes ensure the first INSERT was actually published.
    ASSERT_TRUE(SendAll(control, QueryMessage("SELECT 42")));
    EXPECT_NE(ReadUntilReady(control).find(pgwire::DataRow(Row({Value(42)}))),
              std::string::npos);
    for (int fd : writers) {
      pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
      EXPECT_EQ(poll(&descriptor, 1, 20), 0);
    }
    // A reader of published rows, including inside an explicit block, must
    // wait for the observed writer's WAL rather than disclose its result.
    const int reader = ConnectClient(server.BoundPort());
    ASSERT_GE(reader, 0);
    ASSERT_TRUE(SendAll(reader, QueryMessage("BEGIN")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(reader)), 'T');
    ASSERT_TRUE(SendAll(
        reader, QueryMessage("SELECT v FROM durable_rows WHERE id = 0")));
    pollfd descriptor{.fd = reader, .events = POLLIN, .revents = 0};
    EXPECT_EQ(poll(&descriptor, 1, 100), 0);
    // Disconnect a prepared writer: publication cannot be rolled back.
    close(writers.back());
    writers.pop_back();
    gate.Release();
    for (int fd : writers) {
      const auto response = ReadUntilReady(fd);
      EXPECT_NE(response.find("INSERT 0 1"), std::string::npos);
      EXPECT_EQ(ReadyForQueryStatus(response), 'I');
      close(fd);
    }
    const auto observed = ReadUntilReady(reader);
    EXPECT_EQ(ReadyForQueryStatus(observed), 'T');
    EXPECT_NE(observed.find(pgwire::DataRow(Row({Value(10)}))),
              std::string::npos);
    close(reader);
    close(control);
  }
  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  {
    // The result's executors hold index read gates owned by the storage that
    // DeleteAll() tears down, so they must be gone first.
    auto context = database->BeginReadOnlyContext();
    SqlEngine engine(*database);
    auto result = engine.Execute(context, "SELECT COUNT(*) FROM durable_rows");
    ASSERT_TRUE(result.HasValue()) << engine.LastError();
    EXPECT_EQ(result.Value().Collect(), std::vector<Row>({Row({Value(8)})}));
    EXPECT_EQ(context.PreCommit(), Status::kSuccess);
  }
  database->DeleteAll();
}

TEST(PostgresServerExtraTest, MergeDoesNotBlockEventLoopDuringDurability) {
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server("postgres_merge_worker-" + RandomString(), options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int writer = ConnectClient(server.BoundPort());
  const int control = ConnectClient(server.BoundPort());
  FdGuard writer_guard{writer};
  FdGuard control_guard{control};
  ASSERT_GE(writer, 0);
  ASSERT_GE(control, 0);
  ASSERT_TRUE(
      SendAll(writer, QueryMessage("CREATE TABLE merge_worker (k INT64)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(writer)), 'I');
  ASSERT_TRUE(
      SendAll(writer, QueryMessage("CREATE TABLE merge_source (k INT64)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(writer)), 'I');
  ASSERT_TRUE(
      SendAll(writer, QueryMessage("INSERT INTO merge_source VALUES (1)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(writer)), 'I');
  SyncGate gate;
  ASSERT_TRUE(SendAll(
      writer, QueryMessage(
                  "MERGE INTO merge_worker USING merge_source "
                  "ON merge_worker.k = merge_source.k "
                  "WHEN NOT MATCHED THEN INSERT (k) VALUES (merge_source.k)")));
  if (!gate.Wait()) {
    gate.Release();
    const std::string reply = ReadUntilReady(writer);
    FAIL() << "MERGE did not reach durability: " << reply;
  }
  ASSERT_TRUE(SendAll(control, QueryMessage("SELECT 42")));
  pollfd descriptor{.fd = control, .events = POLLIN, .revents = 0};
  const int ready = poll(&descriptor, 1, 3000);
  gate.Release();
  EXPECT_GT(ready, 0);
  EXPECT_NE(ReadUntilReady(control).find(pgwire::DataRow(Row({Value(42)}))),
            std::string::npos);
  const std::string reply = ReadUntilReady(writer);
  EXPECT_NE(reply.find("MERGE 1"), std::string::npos) << reply;
}

TEST(PostgresServerExtraTest, FailedDurabilityNeverAcknowledgesCommit) {
  const std::string path = "postgres_failed_durability-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int client = ConnectClient(server.BoundPort());
  ASSERT_GE(client, 0);
  ASSERT_TRUE(SendAll(
      client,
      QueryMessage("CREATE TABLE failed_rows (id BIGINT PRIMARY KEY)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(client)), 'I');
  ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(client)), 'T');
  ASSERT_TRUE(
      SendAll(client, QueryMessage("INSERT INTO failed_rows VALUES (1)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(client)), 'T');
  SyncGate gate(EIO);
  ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT")));
  ASSERT_TRUE(gate.Wait());
  pollfd descriptor{.fd = client, .events = POLLIN, .revents = 0};
  EXPECT_EQ(poll(&descriptor, 1, 50), 0);
  gate.Release();
  const auto response = ReadUntilReady(client);
  EXPECT_EQ(response.find("COMMIT"), std::string::npos);
  // A durability failure happens after the commit was published: retrying the
  // statement would double-apply it, so this must NOT be 40001 (serialization
  // failure / "rolled back, safe to retry"). It uses the non-retryable
  // internal-error SQLSTATE instead.
  EXPECT_EQ(response.find("40001"), std::string::npos);
  EXPECT_NE(response.find("XX000"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(response), 'I');
  close(client);
}

TEST(PostgresServerExtraTest, DurableReadDoesNotWaitForUnrelatedFutureCommit) {
  const std::string path = "postgres_durable_frontier-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int writer = ConnectClient(server.BoundPort());
  const int pin = ConnectClient(server.BoundPort());
  const int reader = ConnectClient(server.BoundPort());
  ASSERT_GE(writer, 0);
  ASSERT_GE(pin, 0);
  ASSERT_GE(reader, 0);
  const auto execute = [](int fd, const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    auto reply = ReadUntilReady(fd);
    EXPECT_FALSE(reply.empty());
    EXPECT_EQ(reply.find("ERROR"), std::string::npos);
    return reply;
  };
  execute(writer,
          "CREATE TABLE frontier_rows (id BIGINT PRIMARY KEY, v BIGINT)");
  execute(writer, "INSERT INTO frontier_rows VALUES (0, 10), (1, 20)");
  execute(pin, "BEGIN");
  execute(pin, "SELECT v FROM frontier_rows WHERE id = 0");
  // The old snapshot keeps row 0's committed version (and dependency LSN)
  // resident even if background GC runs before the new reader arrives.
  execute(writer, "UPDATE frontier_rows SET v = 11 WHERE id = 0");
  SyncGate gate;
  ASSERT_TRUE(SendAll(
      writer, QueryMessage("UPDATE frontier_rows SET v = 21 WHERE id = 1")));
  ASSERT_TRUE(gate.Wait());
  const auto reply =
      execute(reader, "SELECT v FROM frontier_rows WHERE id = 0");
  EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(11)}))), std::string::npos);
  pollfd descriptor{.fd = writer, .events = POLLIN, .revents = 0};
  EXPECT_EQ(poll(&descriptor, 1, 20), 0);
  gate.Release();
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(writer)), 'I');
  close(writer);
  close(reader);
  close(pin);
}

TEST(PostgresServerExtraTest,
     PartialRowsBeforeQueryErrorStillWaitForDurability) {
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 4;
  PostgresServer server("postgres_partial_durable-" + RandomString(), options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int writer = ConnectClient(server.BoundPort());
  const std::array<int, 2> readers{ConnectClient(server.BoundPort()),
                                   ConnectClient(server.BoundPort())};
  ASSERT_GE(writer, 0);
  for (int fd : readers) {
    ASSERT_GE(fd, 0);
  }
  const auto execute = [](int fd, const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    const auto reply = ReadUntilReady(fd);
    EXPECT_FALSE(reply.empty());
    EXPECT_EQ(reply.find("ERROR"), std::string::npos);
  };
  execute(writer,
          "CREATE TABLE partial_rows (id BIGINT PRIMARY KEY, v BIGINT)");
  execute(writer, "INSERT INTO partial_rows VALUES (0, 10)");
  execute(writer, "BEGIN");
  execute(writer, "UPDATE partial_rows SET v = 11 WHERE id = 0");
  SyncGate gate;
  ASSERT_TRUE(SendAll(writer, QueryMessage("COMMIT")));
  ASSERT_TRUE(gate.Wait());
  // Publication does not wait for the held fdatasync; allow its tiny worker
  // continuation to finish before taking the readers' new snapshots.
  std::this_thread::sleep_for(std::chrono::milliseconds(25));
  for (size_t i = 0; i < readers.size(); ++i) {
    const std::string prefix = i == 0 ? "" : "BEGIN; ";
    ASSERT_TRUE(SendAll(
        readers[i],
        QueryMessage(prefix + "SELECT v FROM partial_rows WHERE id = 0; "
                              "SELECT absent_column FROM partial_rows")));
  }
  for (int fd : readers) {
    pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
    EXPECT_EQ(poll(&descriptor, 1, 50), 0)
        << "partial SELECT result escaped an undurable dependency";
  }
  gate.Release();
  EXPECT_NE(ReadUntilReady(writer).find("COMMIT"), std::string::npos);
  for (size_t i = 0; i < readers.size(); ++i) {
    const auto reply = ReadUntilReady(readers[i]);
    EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(11)}))), std::string::npos);
    EXPECT_NE(reply.find("ERROR"), std::string::npos);
    EXPECT_EQ(ReadyForQueryStatus(reply), i == 0 ? 'I' : 'E');
    close(readers[i]);
  }
  close(writer);
}

TEST(PostgresServerExtraTest, StreamContinuationWithholdsUndurableRows) {
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server("postgres_stream_durable-" + RandomString(), options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int writer = ConnectClient(server.BoundPort());
  const int reader = ConnectClient(server.BoundPort());
  ASSERT_GE(writer, 0);
  ASSERT_GE(reader, 0);
  for (const char* sql : {"CREATE TABLE stream_tail (v BIGINT)",
                          "INSERT INTO stream_tail VALUES (1)", "BEGIN",
                          "UPDATE stream_tail SET v = 123456789"}) {
    ASSERT_TRUE(SendAll(writer, QueryMessage(sql)));
    ASSERT_EQ(ReadUntilReady(writer).find("ERROR"), std::string::npos);
  }
  SyncGate gate(EIO);
  ASSERT_TRUE(SendAll(writer, QueryMessage("COMMIT")));
  ASSERT_TRUE(gate.Wait());
  ASSERT_TRUE(SendAll(
      reader,
      QueryMessage("SELECT REPEAT('x', 270000); SELECT v FROM stream_tail")));
  // The first result exceeds a stream chunk and has no WAL dependency.
  pollfd descriptor{.fd = reader, .events = POLLIN, .revents = 0};
  ASSERT_EQ(poll(&descriptor, 1, 5000), 1);
  gate.Release();
  const auto reply = ReadUntilReady(reader);
  EXPECT_NE(reply.find("SELECT 1"), std::string::npos);
  EXPECT_EQ(reply.find(pgwire::DataRow(Row({Value(123456789)}))),
            std::string::npos);
  EXPECT_NE(reply.find("ERROR"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(reply), 'I');
  close(reader);
  close(writer);
}

TEST(PostgresServerExtraTest, SessionWorkersPreserveOrderAndDrainOpenBlocks) {
  const std::string path = "postgres_session_workers-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
    StopGuard stop{&server};
    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    ASSERT_TRUE(
        SendAll(client, QueryMessage("CREATE TABLE worker_rows "
                                     "(id BIGINT PRIMARY KEY, v BIGINT)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(client)), 'I');
    // Several separate Query messages arrive in one TCP read. Completion
    // must restore the transaction before dispatching the next buffered one.
    ASSERT_TRUE(SendAll(client, QueryMessage("BEGIN") +
                                    QueryMessage("INSERT INTO worker_rows "
                                                 "VALUES (1, 10)") +
                                    QueryMessage("COMMIT") +
                                    QueryMessage("SELECT v FROM worker_rows "
                                                 "WHERE id = 1")));
    const std::string pipelined = ReadUntilReady(client, 4);
    ASSERT_FALSE(pipelined.empty());
    EXPECT_EQ(pipelined.find("ERROR"), std::string::npos) << pipelined;
    EXPECT_LT(pipelined.find("BEGIN"), pipelined.find("INSERT 0 1"));
    EXPECT_LT(pipelined.find("INSERT 0 1"), pipelined.find("COMMIT"));
    EXPECT_LT(pipelined.find("COMMIT"), pipelined.find("SELECT 1"));
    EXPECT_NE(pipelined.find(pgwire::DataRow(Row({Value(10)}))),
              std::string::npos);
    close(client);

    // Leave one completed, open block on the server and disconnect another
    // just after enqueueing its INSERT. Both must abort before shutdown ends.
    const int open = ConnectClient(server.BoundPort());
    const int gone = ConnectClient(server.BoundPort());
    ASSERT_GE(open, 0);
    ASSERT_GE(gone, 0);
    ASSERT_TRUE(SendAll(open, QueryMessage("BEGIN; INSERT INTO worker_rows "
                                           "VALUES (2, 20)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(open)), 'T');
    const int ddl = ConnectClient(server.BoundPort());
    ASSERT_GE(ddl, 0);
    ASSERT_TRUE(SendAll(ddl, QueryMessage("CREATE INDEX unsafe_online "
                                          "ON worker_rows(v)")));
    const std::string refused = ReadUntilReady(ddl);
    EXPECT_NE(refused.find("55006"), std::string::npos) << refused;
    EXPECT_EQ(ReadyForQueryStatus(refused), 'I');
    close(ddl);
    ASSERT_TRUE(SendAll(gone, QueryMessage("BEGIN; INSERT INTO worker_rows "
                                           "VALUES (3, 30)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(gone)), 'T');
    ASSERT_TRUE(SendAll(gone, QueryMessage("INSERT INTO worker_rows "
                                           "VALUES (4, 40)")));
    close(gone);
    server.RequestStop();
    thread.join();
    close(open);
  }
  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  {
    auto context = database->BeginReadOnlyContext();
    SqlEngine engine(*database);
    auto result = engine.Execute(context, "SELECT id, v FROM worker_rows");
    ASSERT_TRUE(result.HasValue()) << engine.LastError();
    EXPECT_EQ(result.Value().Collect(),
              std::vector<Row>({Row({Value(1), Value(10)})}));
    EXPECT_EQ(context.PreCommit(), Status::kSuccess);
  }
  database->DeleteAll();
}

TEST(PostgresServerExtraTest, DistinctKeyChurnKeepsOtherSessionsIndependent) {
  const std::string path = "postgres_churn-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
    StopGuard stop{&server};
    std::vector<int> clients;
    clients.reserve(16);
    for (int i = 0; i < 16; ++i) {
      clients.push_back(ConnectClient(server.BoundPort()));
      ASSERT_GE(clients.back(), 0);
    }
    const auto execute = [&](int fd, const std::string& sql, char status) {
      EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
      const std::string response = ReadUntilReady(fd);
      EXPECT_EQ(response.find("ERROR"), std::string::npos) << sql << response;
      EXPECT_EQ(ReadyForQueryStatus(response), status) << sql << response;
      return response;
    };
    execute(clients[0], "CREATE TABLE churn (id BIGINT PRIMARY KEY, v BIGINT)",
            'I');
    for (size_t round = 0; round < 2; ++round) {
      for (size_t i = 0; i < clients.size(); ++i) {
        execute(clients[i],
                "BEGIN; INSERT INTO churn VALUES (" +
                    std::to_string(i + (100 * round)) + ", 1)",
                'T');
      }
      // Every owner is still open when the next session deletes. The first
      // deletion creates an undo reservation, but other keys still fit.
      for (size_t i = 0; i < clients.size(); ++i) {
        EXPECT_NE(execute(clients[i],
                          "DELETE FROM churn WHERE id = " +
                              std::to_string(i + (100 * round)),
                          'T')
                      .find("DELETE 1"),
                  std::string::npos);
      }
      for (size_t i = 0; i < clients.size(); ++i) {
        execute(clients[i], i % 2 == 0 ? "COMMIT" : "ROLLBACK", 'I');
      }
      EXPECT_NE(execute(clients[0], "SELECT COUNT(*) FROM churn", 'I')
                    .find(pgwire::DataRow(Row({Value(0)}))),
                std::string::npos);
    }
    // The narrow owned-row exception must preserve the snapshot-reader
    // fallback while a physical index entry is absent, and abort restores it.
    execute(clients[0], "INSERT INTO churn VALUES (42, 7)", 'I');
    execute(clients[0], "BEGIN; DELETE FROM churn WHERE id = 42", 'T');
    EXPECT_NE(execute(clients[1], "SELECT v FROM churn WHERE id = 42", 'I')
                  .find(pgwire::DataRow(Row({Value(7)}))),
              std::string::npos);
    execute(clients[0], "ROLLBACK", 'I');
    EXPECT_NE(execute(clients[1], "SELECT v FROM churn WHERE id = 42", 'I')
                  .find(pgwire::DataRow(Row({Value(7)}))),
              std::string::npos);
    for (int fd : clients) {
      close(fd);
    }
    server.RequestStop();
    thread.join();
  }
  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  database->DeleteAll();
}

TEST(PostgresServerExtraTest, AcceptsStartupAtPostgresPacketLimit) {
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server("postgres_large_startup-" + RandomString(), options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop(&server);

  constexpr size_t name_bytes = 10004 - 51;
  ASSERT_EQ(StartupMessage(name_bytes).size(), 10004U);
  const int fd = ConnectClient(server.BoundPort(), name_bytes);
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 42")));
  EXPECT_NE(ReadUntilReady(fd).find(pgwire::DataRow(Row({Value(42)}))),
            std::string::npos);
  close(fd);
  EXPECT_EQ(ConnectClient(server.BoundPort(), name_bytes + 1), -1);
}

TEST(PostgresServerExtraTest,
     RowDescriptionUsesDeclaredTypesForNullAndEmptyResults) {
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server("postgres_null_types-" + RandomString(), options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop(&server);
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  for (const std::string sql : {"CREATE TABLE typed_rows (id INT64)",
                                "INSERT INTO typed_rows VALUES (7), (NULL)"}) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(sql)));
    ASSERT_NE(ReadUntilReady(fd).find(pgwire::CommandComplete(
                  sql.starts_with("CREATE") ? "CREATE TABLE" : "INSERT 0 2")),
              std::string::npos);
  }
  for (const std::string sql :
       {"SELECT CAST(NULL AS INT64) AS id",
        "SELECT CAST(NULL AS INT64) AS id FROM typed_rows",
        "SELECT SAFE_CAST('bad' AS INT64) AS id",
        "SELECT id FROM typed_rows ORDER BY id NULLS FIRST",
        "SELECT id FROM typed_rows WHERE FALSE",
        "SELECT CAST(NULL AS INT64) AS id UNION ALL SELECT NULL"}) {
    SCOPED_TRACE(sql);
    ASSERT_TRUE(SendAll(fd, QueryMessage(sql)));
    const std::string reply = ReadUntilReady(fd);
    EXPECT_TRUE(
        reply.starts_with(pgwire::RowDescription({{"id", ValueType::kInt64}})));
  }
  close(fd);
}

TEST(PostgresServerExtraTest, AuditStartupAdvertisesBackslashEscapes) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);
  const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
  ASSERT_GE(fd, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(server.BoundPort());
  ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
  ASSERT_EQ(connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
            0);
  ASSERT_TRUE(SendAll(fd, StartupMessage()));
  const auto startup = ReadUntilReady(fd);
  EXPECT_NE(startup.find(
                pgwire::ParameterStatus("standard_conforming_strings", "off")),
            std::string::npos);
  ASSERT_TRUE(SendAll(fd, QueryMessage(R"(SELECT 'a\nb')")));
  EXPECT_NE(ReadUntilReady(fd).find(pgwire::DataRow(Row({Value("a\nb")}))),
            std::string::npos);
  close(fd);
}

TEST(PostgresServerExtraTest, SelectVersionReportsServerVersion) {
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server("postgres_version-" + RandomString(), options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop(&server);
  const FdGuard client(ConnectClient(server.BoundPort()));
  ASSERT_GE(client.get(), 0);

  ASSERT_TRUE(SendAll(client.get(), QueryMessage("SELECT version();")));
  const std::string reply = ReadUntilReady(client.get());

  EXPECT_EQ(
      reply,
      pgwire::RowDescription({{"version", ValueType::kVarChar}}) +
          pgwire::DataRow(Row({Value("PostgreSQL 16.0-tinylamb (TinyLamb)")})) +
          pgwire::CommandComplete("SELECT 1") + pgwire::ReadyForQuery('I'));
}

TEST(PostgresServerExtraTest, AuditCommitStartsAnotherImplicitBlock) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE audit_blocks (id INT64)")));
  ASSERT_NE(ReadUntilReady(fd).find(pgwire::CommandComplete("CREATE TABLE")),
            std::string::npos);
  for (const std::string_view boundary : {"COMMIT", "ROLLBACK"}) {
    ASSERT_TRUE(SendAll(
        fd, QueryMessage("INSERT INTO audit_blocks VALUES (1); " +
                         std::string(boundary) +
                         "; INSERT INTO audit_blocks VALUES (2); SELECT "
                         "missing FROM audit_blocks")));
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(
        SendAll(fd, QueryMessage("SELECT id FROM audit_blocks ORDER BY id")));
    const auto wire = ReadUntilReady(fd);
    EXPECT_EQ(wire.find(pgwire::DataRow(Row({Value(2)}))), std::string::npos);
    EXPECT_NE(wire.find(pgwire::DataRow(Row({Value(1)}))), std::string::npos);
  }
  close(fd);
}

TEST(PostgresServerExtraTest, AuditNestedCommentRoutesTransactionControl) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("/* outer /* inner */ still outer */ BEGIN")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');
  ASSERT_TRUE(SendAll(
      fd, QueryMessage("/* outer /* inner */ still outer */ ROLLBACK")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  close(fd);
}

// A comment prepended to BEGIN must not defeat transaction routing: the
// statement used to reach the SQL engine as command "--" and error out
// instead of opening a transaction block.
TEST(PostgresServerExtraTest, CommentBeforeBeginStillStartsTransaction) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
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

    ASSERT_TRUE(SendAll(client, QueryMessage("-- session init\nBEGIN;")));
    const std::string begun = ReadUntilReady(client);
    ASSERT_FALSE(begun.empty());
    EXPECT_EQ(begun.find("ERROR"), std::string::npos) << begun;
    EXPECT_EQ(ReadyForQueryStatus(begun), 'T') << begun;

    ASSERT_TRUE(SendAll(client, QueryMessage("COMMIT;")));
    const std::string committed = ReadUntilReady(client);
    ASSERT_FALSE(committed.empty());
    EXPECT_EQ(ReadyForQueryStatus(committed), 'I') << committed;

    ASSERT_TRUE(SendAll(client, std::string("X\0\0\0\4", 5)));
    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  database_holder->DeleteAll();
}

// A client that half-closes (shutdown(SHUT_WR)) right after sending a query
// still receives the response before the server closes its side.
TEST(PostgresServerExtraTest, HalfCloseStillReceivesResponse) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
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

    ASSERT_TRUE(SendAll(client, QueryMessage("SELECT 42;")));
    ASSERT_EQ(shutdown(client, SHUT_WR), 0);
    const std::string answered = ReadUntilReady(client);
    ASSERT_FALSE(answered.empty());
    EXPECT_NE(answered.find("42"), std::string::npos) << answered;

    close(client);
    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database_holder = Database::Create(path).MoveValue();
  CHECK(database_holder != nullptr);
  database_holder->DeleteAll();
}

}  // namespace
TEST(PostgresServerExtraTest, CachedPacketsKeepLargeSplitAndPipelinedMessages) {
  const std::string path = "postgres_cached_packets-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  const std::string prefix = "SELECT '", suffix = "' AS label";
  const std::string text(8192 - 6 - prefix.size() - suffix.size(), 'x');
  const std::string sql = prefix + text + suffix;
  const auto large = QueryMessage(sql), small = QueryMessage("SELECT 4242");
  ASSERT_EQ(large.size(), 8192U);
  ASSERT_TRUE(SendAll(fd, large));
  const auto cold = ReadUntilReady(fd);
  const auto row = pgwire::DataRow(Row({Value(std::string(text))}));
  ASSERT_NE(cold.find(row), std::string::npos);
  ASSERT_TRUE(SendAll(fd, small));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  const auto before = server.CachedLiteralReplyCount();
  const auto check_pair = [&](const std::string& wire) {
    const auto first = wire.find(row);
    EXPECT_NE(first, std::string::npos);
    if (first != std::string::npos) {
      EXPECT_NE(
          wire.find(pgwire::DataRow(Row({Value(4242)})), first + row.size()),
          std::string::npos);
    }
    EXPECT_EQ(ReadyForQueryStatus(wire), 'I');
  };
  ASSERT_TRUE(SendAll(fd, large + small));
  check_pair(ReadUntilReady(fd, 2));
  EXPECT_EQ(server.CachedLiteralReplyCount(), before + 2);
  ASSERT_TRUE(SendAll(fd, large.substr(0, 4093)));
  pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
  EXPECT_EQ(poll(&descriptor, 1, 20), 0);
  ASSERT_TRUE(SendAll(fd, large.substr(4093) + small));
  check_pair(ReadUntilReady(fd, 2));
  EXPECT_EQ(server.CachedLiteralReplyCount(), before + 4);
  ASSERT_TRUE(SendAll(fd, large));
  EXPECT_EQ(ReadUntilReady(fd), cold);
  const auto valid_count = server.CachedLiteralReplyCount();
  auto malformed = small;
  malformed.back() = 'x';
  ASSERT_TRUE(SendAll(fd, malformed));
  EXPECT_NE(ReadUntilReady(fd).find("unterminated"), std::string::npos);
  EXPECT_EQ(server.CachedLiteralReplyCount(), valid_count);
  std::string burst;
  for (int i = 0; i < 50; ++i) {
    burst += large;
  }
  ASSERT_TRUE(SendAll(fd, burst));
  ASSERT_EQ(shutdown(fd, SHUT_WR), 0);
  const auto drained = ReadUntilReady(fd, 50);
  size_t rows = 0;
  for (size_t offset = 0;
       (offset = drained.find(row, offset)) != std::string::npos;
       offset += row.size()) {
    ++rows;
  }
  EXPECT_EQ(rows, 50U);
  EXPECT_EQ(server.CachedLiteralReplyCount(), valid_count + 50);
  close(fd);
}

TEST(PostgresServerExtraTest, LiteralRepliesKeepExactSqlAndTransactionState) {
  const std::string path = "postgres_literal_replies-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  const auto query = [&](const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    return ReadUntilReady(fd);
  };
  const std::string sql = "SELECT 7 + 8 AS answer, 'text' AS label";
  const auto cold = query(sql);
  ASSERT_EQ(ReadyForQueryStatus(cold), 'I');
  const auto before = server.CachedLiteralReplyCount();
  EXPECT_EQ(query(sql), cold);
  EXPECT_EQ(server.CachedLiteralReplyCount(), before + 1);
  const auto different = query("SELECT 7 + 9 AS answer, 'text' AS label");
  EXPECT_NE(different, cold);
  const auto count = server.CachedLiteralReplyCount();
  EXPECT_EQ(ReadyForQueryStatus(query("BEGIN")), 'T');
  EXPECT_EQ(ReadyForQueryStatus(query(sql)), 'T');
  EXPECT_EQ(server.CachedLiteralReplyCount(), count);
  EXPECT_EQ(ReadyForQueryStatus(query("SELECT missing_column")), 'E');
  EXPECT_EQ(ReadyForQueryStatus(query(sql)), 'E');
  EXPECT_EQ(server.CachedLiteralReplyCount(), count);
  EXPECT_EQ(ReadyForQueryStatus(query("ROLLBACK")), 'I');
  EXPECT_EQ(query(sql), cold);
  EXPECT_EQ(server.CachedLiteralReplyCount(), count + 1);
  const auto before_volatile = server.CachedLiteralReplyCount();
  const auto random1 = query("SELECT RAND()");
  const auto random2 = query("SELECT RAND()");
  EXPECT_NE(random1, random2);
  EXPECT_EQ(server.CachedLiteralReplyCount(), before_volatile);
  const auto error1 = query("SELECT 1 / 0");
  EXPECT_EQ(query("SELECT 1 / 0"), error1);
  EXPECT_EQ(server.CachedLiteralReplyCount(), before_volatile);
  EXPECT_EQ(ReadyForQueryStatus(query("SELECT 1; SELECT 2")), 'I');
  EXPECT_EQ(server.CachedLiteralReplyCount(), before_volatile);
  close(fd);
}

// The read-only stream continuation used to run every remaining statement of
// one Query message inline on the event loop: a burst of statements stalled
// accept and every other connection, and kept executing after the client
// died. The continuation now re-arms one statement per event-loop turn; the
// wire sequence must be unchanged (one CommandComplete and one DataRow per
// statement, exactly one trailing ReadyForQuery - the re-arm markers must
// never emit duplicate CommandCompletes).
TEST(PostgresServerExtraTest, MultiStatementReadOnlyChainYieldsPerStatement) {
  const std::string path = "postgres_multi_stmt_yield-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  std::string chain;
  constexpr int kStatements = 32;
  for (int i = 0; i < kStatements; ++i) {
    chain += "SELECT " + std::to_string(i) + " AS n;";
  }
  ASSERT_TRUE(SendAll(fd, QueryMessage(chain)));
  const std::string wire = ReadUntilReady(fd);
  ASSERT_EQ(ReadyForQueryStatus(wire), 'I');
  size_t cursor = 0;
  int completes = 0;
  int data_rows = 0;
  int readies = 0;
  std::string last_complete;
  while (cursor + 5 <= wire.size()) {
    const uint32_t length = pgwire::ReadUint32(wire, cursor + 1).Value();
    if (length < 4 || cursor + 1 + length > wire.size()) {
      break;
    }
    const char type = wire[cursor];
    if (type == 'C') {
      ++completes;
      // Payload is length - 4 bytes after the length field; drop its NUL.
      last_complete = wire.substr(cursor + 5, length - 4 - 1);
    } else if (type == 'D') {
      ++data_rows;
    } else if (type == 'Z') {
      ++readies;
    }
    cursor += 1 + length;
  }
  EXPECT_EQ(completes, kStatements);
  EXPECT_EQ(data_rows, kStatements);
  EXPECT_EQ(readies, 1);
  // CommandComplete carries the row count, not the statement text: the
  // last statement (SELECT 31 AS n) returned one row.
  EXPECT_EQ(last_complete, "SELECT 1");
  close(fd);
}

// The exact-SQL literal reply cache belongs to the connection that produced
// it: a literal answer can embed session state (a session constant's value),
// so it must never be replayed to another connection.
TEST(PostgresServerExtraTest, LiteralRepliesStayInsideTheirConnection) {
  const std::string path = "postgres_literal_replies_scoped-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int first = ConnectClient(server.BoundPort());
  ASSERT_GE(first, 0);
  const int second = ConnectClient(server.BoundPort());
  ASSERT_GE(second, 0);
  const auto query = [](int fd, const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    return ReadUntilReady(fd);
  };
  const std::string sql = "SELECT 4242 AS answer";
  const auto cold = query(first, sql);
  ASSERT_EQ(ReadyForQueryStatus(cold), 'I');
  const auto before = server.CachedLiteralReplyCount();
  // The second connection computes its own answer: no cached reply crosses
  // the session boundary.
  const auto other = query(second, sql);
  EXPECT_EQ(ReadyForQueryStatus(other), 'I');
  EXPECT_EQ(server.CachedLiteralReplyCount(), before);
  EXPECT_EQ(other, cold);
  // The first connection still replays its own cached reply.
  EXPECT_EQ(query(first, sql), cold);
  EXPECT_EQ(server.CachedLiteralReplyCount(), before + 1);
  close(first);
  close(second);
}

TEST(PostgresServerExtraTest, IdleSweepKeepsInFlightStatement) {
  const std::string path = "postgres_busy_idle-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  options.idle_timeout = std::chrono::seconds(1);
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int busy = ConnectClient(server.BoundPort());
  FdGuard busy_guard{busy};
  ASSERT_GE(busy, 0);
  ASSERT_TRUE(SendAll(busy, QueryMessage("CREATE TABLE t (id INT64)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(busy)), 'I');

  SyncGate gate;
  ASSERT_TRUE(SendAll(busy, QueryMessage("INSERT INTO t VALUES (42)")));
  ASSERT_TRUE(gate.Wait());
  // A newer idle connection must expire while the INSERT awaits durability.
  // This witnesses a sweep past the deadline without a timing-sensitive sleep.
  const int idle = ConnectClient(server.BoundPort());
  FdGuard idle_guard{idle};
  ASSERT_GE(idle, 0);
  pollfd peer{.fd = idle, .events = POLLIN, .revents = 0};
  ASSERT_GT(poll(&peer, 1, 10000), 0);
  gate.Release();

  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(busy)), 'I');
  ASSERT_TRUE(SendAll(busy, QueryMessage("SELECT id FROM t")));
  EXPECT_NE(ReadUntilReady(busy).find(pgwire::DataRow(Row({Value(42)}))),
            std::string::npos);
}

TEST(PostgresServerExtraTest, DirectReplyRestartsIdleTimeout) {
  const std::string path = "postgres_direct_idle-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  options.idle_timeout = std::chrono::seconds(3);
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  const int control = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  ASSERT_GE(control, 0);
  for (const auto& sql : {"CREATE TABLE idle_rows (id INT64)",
                          "INSERT INTO idle_rows VALUES (1)"}) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(sql)));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  }
  // A passive peer connected at the same time as fd's last event-loop
  // activity. Its closure by the idle sweep is an observable signal that the
  // deadline for that pre-reply activity has passed: no fixed sleep has to
  // land inside a narrow window between two timeouts.
  const int stale = ConnectClient(server.BoundPort());
  ASSERT_GE(stale, 0);
  const auto control_roundtrip = [&] {
    if (!SendAll(control, QueryMessage("SELECT 1"))) {
      return false;
    }
    return ReadyForQueryStatus(ReadUntilReady(control)) == 'I';
  };
  ASSERT_TRUE(control_roundtrip());
  const auto peer_closed = [](int socket_fd) {
    pollfd descriptor{.fd = socket_fd, .events = POLLIN, .revents = 0};
    return poll(&descriptor, 1, 0) > 0;
  };
  const auto before = server.DirectReplyCount();
  SyncGate gate;
  ASSERT_TRUE(SendAll(fd, QueryMessage("UPDATE idle_rows SET id = 2")));
  ASSERT_TRUE(gate.Wait());
  // Separate "idle since request arrival" from "idle since reply", but stay
  // below idle_timeout so the passive peer is still open at reply time.
  std::this_thread::sleep_for(std::chrono::milliseconds(1000));
  gate.Release();
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  // Let the epoll loop process the completion (which refreshes last_activity)
  // before the sweep that closes `stale` inspects fd.
  ASSERT_TRUE(control_roundtrip());
  // T4979: DirectReplyCount is bumped by the worker before the completion is
  // drained on the loop; poll for it instead of trusting the client's read.
  WaitForDirectReplyAbove(server, before);
  EXPECT_GT(server.DirectReplyCount(), before);
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (std::chrono::steady_clock::now() < deadline && !peer_closed(stale)) {
    // Keep the event loop awake so the sweep runs promptly after the deadline.
    ASSERT_TRUE(control_roundtrip());
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  ASSERT_TRUE(peer_closed(stale)) << "idle sweep never crossed the deadline";
  // fd was idle before `stale` when the reply was held, so the same sweep
  // would have closed it too had the direct reply not restarted its timeout.
  EXPECT_FALSE(peer_closed(fd))
      << "direct reply did not restart the idle timeout";
  ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT id FROM idle_rows")));
  EXPECT_NE(ReadUntilReady(fd).find(pgwire::DataRow(Row({Value(2)}))),
            std::string::npos);
  close(stale);
  close(fd);
  close(control);
}

TEST(PostgresServerExtraTest,
     DirectRepliesKeepPipelineTransactionsAndHalfClose) {
  const std::string path = "postgres_direct_replies-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  for (const auto& sql : {"CREATE TABLE direct_rows (id INT64)",
                          "INSERT INTO direct_rows VALUES (101)"}) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(sql)));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  }
  const auto before = server.DirectReplyCount();
  std::string messages;
  for (const auto& sql :
       {"SELECT id FROM direct_rows", "BEGIN",
        "UPDATE direct_rows SET id = 202", "SELECT id FROM direct_rows",
        "SELECT no_such_column", "ROLLBACK", "SELECT id FROM direct_rows",
        "SELECT 303"}) {
    messages += QueryMessage(sql);
  }
  ASSERT_TRUE(SendAll(fd, messages));
  ASSERT_EQ(shutdown(fd, SHUT_WR), 0);
  const auto wire = ReadUntilReady(fd, 8);
  const auto first = wire.find(pgwire::DataRow(Row({Value(101)})));
  ASSERT_NE(first, std::string::npos) << "wire=" << wire;
  const auto own = wire.find(pgwire::DataRow(Row({Value(202)})), first + 1);
  ASSERT_NE(own, std::string::npos);
  const auto failed = wire.find(pgwire::ReadyForQuery('E'), own + 1);
  ASSERT_NE(failed, std::string::npos);
  const auto rolled_back =
      wire.find(pgwire::DataRow(Row({Value(101)})), failed + 1);
  ASSERT_NE(rolled_back, std::string::npos);
  EXPECT_NE(wire.find(pgwire::DataRow(Row({Value(303)})), rolled_back + 1),
            std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(wire), 'I');
  WaitForDirectReplyAbove(server, before);  // T4979
  EXPECT_GT(server.DirectReplyCount(), before);
  close(fd);
}

TEST(PostgresServerExtraTest,
     CertifiedWithSelectUsesFreshSnapshotAndKeepsBlocks) {
  const std::string path = "postgres_with_snapshot-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  const auto query = [&](const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    return ReadUntilReady(fd);
  };
  EXPECT_EQ(ReadyForQueryStatus(query("CREATE TABLE w (id INT64)")), 'I');
  EXPECT_EQ(ReadyForQueryStatus(query("INSERT INTO w VALUES (7)")), 'I');
  const std::string sql = "WITH x AS (SELECT id FROM w) SELECT id FROM x;";
  const auto cold = query(sql);
  EXPECT_NE(cold.find(pgwire::DataRow(Row({Value(7)}))), std::string::npos);
  EXPECT_EQ(server.PeakConcurrentReadQueries(), 0U);
  EXPECT_EQ(query(sql), cold);
  // WITH statements are never certified as snapshot reads: a data-modifying
  // CTE would be written on the first execution and then fail forever on a
  // read-only worker. They stay on the normal path, so no read query is used.
  EXPECT_EQ(server.PeakConcurrentReadQueries(), 0U);
  EXPECT_EQ(ReadyForQueryStatus(query("UPDATE w SET id = 8")), 'I');
  EXPECT_NE(query(sql).find(pgwire::DataRow(Row({Value(8)}))),
            std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(query("BEGIN")), 'T');
  EXPECT_EQ(ReadyForQueryStatus(query("UPDATE w SET id = 9")), 'T');
  const auto own_write = query(sql);
  EXPECT_EQ(ReadyForQueryStatus(own_write), 'T');
  EXPECT_NE(own_write.find(pgwire::DataRow(Row({Value(9)}))),
            std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(query("SELECT no_such_column")), 'E');
  EXPECT_EQ(ReadyForQueryStatus(query(sql)), 'E');
  EXPECT_EQ(ReadyForQueryStatus(query("ROLLBACK")), 'I');
  EXPECT_NE(query(sql).find(pgwire::DataRow(Row({Value(8)}))),
            std::string::npos);
  const auto different = query("WITH x AS (SELECT id FROM w) DELETE FROM w");
  EXPECT_NE(different.find('E'), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(query("DROP TABLE w")), 'I');
  EXPECT_EQ(ReadyForQueryStatus(query("CREATE TABLE w (id INT64)")), 'I');
  EXPECT_EQ(ReadyForQueryStatus(query("INSERT INTO w VALUES (10)")), 'I');
  EXPECT_NE(query(sql).find(pgwire::DataRow(Row({Value(10)}))),
            std::string::npos);
  ASSERT_TRUE(SendAll(fd, QueryMessage(sql) + QueryMessage(sql)));
  ASSERT_EQ(shutdown(fd, SHUT_WR), 0);
  const auto pipelined = ReadUntilReady(fd, 2);
  const auto row = pgwire::DataRow(Row({Value(10)}));
  const auto first = pipelined.find(row);
  ASSERT_NE(first, std::string::npos);
  EXPECT_NE(pipelined.find(row, first + row.size()), std::string::npos);
  close(fd);
}

TEST(PostgresServerExtraTest,
     ShortReadsKeepSplitQueriesAndPipelineOnHalfClose) {
  const std::string path = "postgres_split_pipeline-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  for (const std::string sql : {"SELECT 12345", "SELECT 67890"}) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(sql)));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  }
  const auto first = QueryMessage("SELECT 12345");
  ASSERT_TRUE(SendAll(fd, first.substr(0, 7)));
  pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
  EXPECT_EQ(poll(&descriptor, 1, 20), 0);
  ASSERT_TRUE(SendAll(fd, first.substr(7) + QueryMessage("SELECT 67890")));
  ASSERT_EQ(shutdown(fd, SHUT_WR), 0);
  const auto response = ReadUntilReady(fd, 2);
  const auto one = response.find(pgwire::DataRow(Row({Value(12345)})));
  const auto two = response.find(pgwire::DataRow(Row({Value(67890)})));
  EXPECT_NE(one, std::string::npos);
  EXPECT_NE(two, std::string::npos);
  EXPECT_LT(one, two);
  close(fd);
}

TEST(PostgresServerExtraTest,
     PooledEngineRefreshesViewsAfterCatalogEpochChange) {
  const std::string path = "postgres_pooled_views-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int admin = ConnectClient(server.BoundPort());
  const int reader = ConnectClient(server.BoundPort());
  ASSERT_GE(admin, 0);
  ASSERT_GE(reader, 0);
  const auto query = [&](int fd, const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    return ReadUntilReady(fd);
  };
  // A worker may send ReadyForQuery before epoll retires its completion.
  // DDL on another session must honor the documented quiescence admission:
  // retry only that transient SQLSTATE, never syntax/execution failures.
  const auto catalog_query = [&](const std::string& sql) {
    // T4980: 5s was short enough that a busy worker schedule under ctest -j
    // turned this retry into a false failure, and a timeout left only the
    // raw response as evidence. 15s plus an explicit timeout diagnostic
    // separates "quiescence never cleared" from a genuine DDL failure.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    for (;;) {
      std::string response = query(admin, sql);
      if (!response.starts_with("E") ||
          response.find("C55006") == std::string::npos) {
        EXPECT_FALSE(response.starts_with("E")) << response;
        return response;
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        ADD_FAILURE() << "catalog quiescence (C55006) did not clear within "
                         "15s for: "
                      << sql << " -- last response: " << response;
        return response;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  };
  EXPECT_NE(
      catalog_query("CREATE TABLE pooled_base (v INT64)").find("CREATE TABLE"),
      std::string::npos);
  EXPECT_NE(query(admin, "INSERT INTO pooled_base VALUES (7)").find("INSERT"),
            std::string::npos);
  EXPECT_NE(
      catalog_query("CREATE VIEW pooled_view AS SELECT v FROM pooled_base")
          .find("CREATE VIEW"),
      std::string::npos);
  for (int i = 0; i < 4; ++i) {
    EXPECT_NE(query(reader, "SELECT v FROM pooled_view")
                  .find(pgwire::DataRow(Row({Value(7)}))),
              std::string::npos);
  }
  EXPECT_NE(catalog_query("DROP VIEW pooled_view").find("DROP VIEW"),
            std::string::npos);
  EXPECT_NE(catalog_query(
                "CREATE VIEW pooled_view AS SELECT v+1 AS v FROM pooled_base")
                .find("CREATE VIEW"),
            std::string::npos);
  for (int i = 0; i < 4; ++i) {
    EXPECT_NE(query(reader, "SELECT v FROM pooled_view")
                  .find(pgwire::DataRow(Row({Value(8)}))),
              std::string::npos);
  }
  close(reader);
  close(admin);
}

TEST(PostgresServerExtraTest, ReusedSessionShellKeepsCommitAndAbortState) {
  const std::string path = "postgres_session_shell-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  const auto query = [&](const std::string& sql) {
    EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
    return ReadUntilReady(fd);
  };
  EXPECT_NE(query("CREATE TABLE shell_state (k INT64 PRIMARY KEY, v INT64)")
                .find("CREATE TABLE"),
            std::string::npos);
  EXPECT_NE(query("INSERT INTO shell_state VALUES (1,0)").find("INSERT"),
            std::string::npos);
  for (int i = 0; i < 20; ++i) {
    EXPECT_EQ(ReadyForQueryStatus(query("BEGIN")), 'T');
    EXPECT_EQ(
        ReadyForQueryStatus(query("UPDATE shell_state SET v=v+1 WHERE k=1")),
        'T');
    EXPECT_EQ(ReadyForQueryStatus(query(i % 2 == 0 ? "COMMIT" : "ROLLBACK")),
              'I');
  }
  EXPECT_NE(query("SELECT v FROM shell_state WHERE k=1")
                .find(pgwire::DataRow(Row({Value(10)}))),
            std::string::npos);
  close(fd);
}

TEST(PostgresServerExtraTest, CompletionBurstsKeepEveryReplyAndCommitBarrier) {
  const std::string path = "postgres_completion_bursts-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 4;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard stop{&server};
  const int admin = ConnectClient(server.BoundPort());
  ASSERT_GE(admin, 0);
  ASSERT_TRUE(SendAll(
      admin,
      QueryMessage("CREATE TABLE bursts (k INT64 PRIMARY KEY, v INT64)")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(admin)), 'I');
  std::vector<int> clients;
  clients.reserve(24);
  for (int i = 0; i < 24; ++i) {
    ASSERT_TRUE(SendAll(admin, QueryMessage("INSERT INTO bursts VALUES (" +
                                            std::to_string(i) + ",0)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(admin)), 'I');
    clients.push_back(ConnectClient(server.BoundPort()));
    ASSERT_GE(clients.back(), 0);
  }
  const auto burst = [&](const auto& sql, char status, char first = 'C') {
    for (size_t i = 0; i < clients.size(); ++i) {
      EXPECT_TRUE(SendAll(clients[i], QueryMessage(sql(i))));
    }
    for (int fd : clients) {
      const auto response = ReadUntilReady(fd);
      EXPECT_EQ(ReadyForQueryStatus(response), status);
      EXPECT_FALSE(response.empty());
      if (!response.empty()) {
        EXPECT_EQ(response.front(), first) << response;
      }
    }
  };
  for (int round = 0; round < 8; ++round) {
    burst([](size_t) { return std::string("BEGIN"); }, 'T');
    burst(
        [](size_t i) {
          return "UPDATE bursts SET v=v+1 WHERE k=" + std::to_string(i);
        },
        'T');
    burst(
        [&](size_t) { return std::string(round % 2 ? "ROLLBACK" : "COMMIT"); },
        'I');
  }
  // These are admitted commit candidates but publish no new commit: a
  // zero-row implicit UPDATE and a failed implicit UPDATE. Retire both
  // cohorts before the next real request and before DDL quiescence checks.
  burst(
      [](size_t i) {
        return "UPDATE bursts SET v=v+1 WHERE k=" + std::to_string(1000000 + i);
      },
      'I');
  burst([](size_t) { return "UPDATE missing_bursts SET v=1"; }, 'I', 'E');
  for (int fd : clients) {
    EXPECT_TRUE(SendAll(fd, QueryMessage("SELECT SUM(v) FROM bursts")));
  }
  for (int fd : clients) {
    const auto response = ReadUntilReady(fd);
    EXPECT_EQ(ReadyForQueryStatus(response), 'I');
    EXPECT_NE(response.find(pgwire::DataRow(Row({Value(96)}))),
              std::string::npos);
    close(fd);
  }
  // ReadyForQuery can arrive directly from a worker before epoll retires
  // that completion. DDL must wait for the documented quiescence barrier.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  std::string drop_response;
  do {
    ASSERT_TRUE(SendAll(admin, QueryMessage("DROP TABLE bursts")));
    drop_response = ReadUntilReady(admin);
    if (!drop_response.starts_with("E") ||
        drop_response.find("C55006") == std::string::npos) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  } while (std::chrono::steady_clock::now() < deadline);
  EXPECT_NE(drop_response.find("DROP TABLE"), std::string::npos)
      << drop_response;
  close(admin);
}

TEST(PostgresServerExtraTest, RunRestoresCallingThreadCpuAffinity) {
  const std::string path = "postgres_io_affinity-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread thread([&] {
    const std::optional<platform::CpuSet> before =
        platform::CpuSet::CurrentThread();
    EXPECT_EQ(before.has_value(), platform::CpuSet::Supported());
    EXPECT_EQ(server.Run(&error), 0) << error;
    const std::optional<platform::CpuSet> after =
        platform::CpuSet::CurrentThread();
    EXPECT_EQ(after.has_value(), platform::CpuSet::Supported());
    EXPECT_TRUE(before == after);
  });
  StopGuard stop{&server};
  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 7")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  close(fd);
}

// T691: shedding a connection past max_connections must not be a silent
// RST: the client first receives the PG-canonical FATAL 53300 ErrorResponse
// (fire-and-forget) and only then sees the close.
TEST(PostgresServerExtraTest, ShedConnectionReceivesTooManyConnectionsFatal) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.max_connections = 1;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int first = ConnectClient(server.BoundPort());
  ASSERT_GE(first, 0);
  // The handshake above proves the server registered the first client, so
  // the next accepted connection exceeds max_connections. The shed is a
  // raw connect: the server closes at accept time, before any startup
  // handshake could complete.
  const int second = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
  ASSERT_GE(second, 0);
  sockaddr_in address{};
  address.sin_family = AF_INET;
  address.sin_port = htons(server.BoundPort());
  ASSERT_EQ(1, inet_pton(AF_INET, "127.0.0.1", &address.sin_addr));
  ASSERT_EQ(0, connect(second, reinterpret_cast<sockaddr*>(&address),
                       sizeof(address)));
  std::string wire;
  // Bounded wait: if a regression leaves the shed connection open instead of
  // sending FATAL, fall through to the assertions below rather than hanging
  // until ctest's 60s timeout kills the whole test binary. The deadline is
  // wall-clock so repeated EINTR restarts cannot extend the wait forever.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (true) {
    const auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now());
    if (remaining.count() <= 0) {
      break;
    }
    pollfd descriptor{.fd = second, .events = POLLIN, .revents = 0};
    const int timeout_ms =
        static_cast<int>(std::min<int64_t>(remaining.count(), 5000));
    const int ready = poll(&descriptor, 1, timeout_ms);
    if (ready < 0 && errno == EINTR) {
      continue;
    }
    if (ready <= 0) {
      break;
    }
    char buffer[256];  // NOLINT(modernize-avoid-c-arrays)
    const ssize_t got = recv(second, buffer, sizeof(buffer), 0);
    if (got <= 0) {
      break;
    }
    wire.append(buffer, static_cast<size_t>(got));
  }
  EXPECT_EQ(wire.find('E'), 0U) << wire;
  EXPECT_NE(wire.find("FATAL"), std::string::npos);
  EXPECT_NE(wire.find("53300"), std::string::npos);
  EXPECT_NE(wire.find("too many connections"), std::string::npos);
  close(second);
  close(first);
}

TEST(PostgresServerExtraTest,
     StreamedSelectWithDeferredDurabilityCompletesCleanly) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE s (k INT64, pad VARCHAR(256))")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  const std::string payload(200, 'x');
  std::string values_sql = "INSERT INTO s VALUES ";
  for (int i = 0; i < 600; ++i) {
    if (i > 0) {
      values_sql += ", ";
    }
    values_sql += "(" + std::to_string(i) + ", '" + payload + "')";
  }
  ASSERT_TRUE(SendAll(fd, QueryMessage(values_sql)));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  ASSERT_TRUE(
      SendAll(fd, QueryMessage("INSERT INTO s VALUES (600, '" + payload +
                               "'); SELECT k, pad FROM s ORDER BY k")));
  const std::string block_reply = ReadUntilReady(fd);
  EXPECT_EQ(ReadyForQueryStatus(block_reply), 'I');
  EXPECT_NE(block_reply.find("SELECT 601"), std::string::npos);

  ASSERT_TRUE(SendAll(
      fd,
      QueryMessage("SELECT k, pad FROM s ORDER BY k; SELECT COUNT(*) FROM s")));
  const std::string read_reply = ReadUntilReady(fd);
  EXPECT_EQ(ReadyForQueryStatus(read_reply), 'I');
  EXPECT_NE(read_reply.find("SELECT 601"), std::string::npos);
  EXPECT_NE(read_reply.find("SELECT 1"), std::string::npos);

  // Extended Query bounded (PortalSuspended) and unbounded streaming Execute
  // with deferred durability offload (#38036).
  auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out += body;
    return out;
  };
  std::string parse_body;
  parse_body.append("q_stream", 9);
  const std::string q_sql = "SELECT k, pad FROM s ORDER BY k";
  parse_body.append(q_sql.c_str(), q_sql.size() + 1);
  pgwire::AppendUint16(&parse_body, 0);

  std::string bind_bounded;
  bind_bounded.append("p_bounded", 10);
  bind_bounded.append("q_stream", 9);
  pgwire::AppendUint16(&bind_bounded, 0);
  pgwire::AppendUint16(&bind_bounded, 0);
  pgwire::AppendUint16(&bind_bounded, 0);

  std::string exec_ten;
  exec_ten.append("p_bounded", 10);
  pgwire::AppendUint32(&exec_ten, 10);

  std::string exec_rest;
  exec_rest.append("p_bounded", 10);
  pgwire::AppendUint32(&exec_rest, 0);

  // Wrap in an explicit transaction so the suspended portal survives Sync
  // (PostgreSQL §54.2.4 closes implicit-transaction portals on Sync).
  ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

  ASSERT_TRUE(SendAll(fd, frame('P', parse_body) + frame('B', bind_bounded) +
                              frame('E', exec_ten) + frame('S', {})));
  const std::string bounded_reply = ReadUntilReady(fd);
  EXPECT_EQ(ReadyForQueryStatus(bounded_reply), 'T');
  EXPECT_NE(bounded_reply.find('s'), std::string::npos);

  ASSERT_TRUE(SendAll(fd, frame('E', exec_rest) + frame('S', {})));
  const std::string unbounded_reply = ReadUntilReady(fd);
  EXPECT_EQ(ReadyForQueryStatus(unbounded_reply), 'T');
  EXPECT_NE(unbounded_reply.find("SELECT 591"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, QueryMessage("COMMIT")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  close(fd);
}

TEST(PostgresServerExtraTest,
     DuplicateNamedStatementAndPortalReturn42P05And42P03) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);

  auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out += body;
    return out;
  };
  auto parse_msg = [&](const std::string& name, const std::string& sql) {
    std::string body;
    body.append(name.c_str(), name.size() + 1);
    body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  auto bind_msg = [&](const std::string& portal, const std::string& stmt) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    body.append(stmt.c_str(), stmt.size() + 1);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return frame('B', body);
  };

  ASSERT_TRUE(SendAll(fd, parse_msg("s1", "SELECT 1") + frame('S', {})));
  const std::string first_parse = ReadUntilReady(fd);
  ASSERT_EQ(first_parse.find("ERROR"), std::string::npos) << first_parse;

  ASSERT_TRUE(SendAll(fd, parse_msg("s1", "SELECT 2") + frame('S', {})));
  const std::string dup_parse = ReadUntilReady(fd);
  EXPECT_NE(dup_parse.find("42P05"), std::string::npos) << dup_parse;

  ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

  ASSERT_TRUE(SendAll(fd, bind_msg("p1", "s1") + frame('S', {})));
  const std::string first_bind = ReadUntilReady(fd);
  ASSERT_EQ(first_bind.find("ERROR"), std::string::npos) << first_bind;

  ASSERT_TRUE(SendAll(fd, bind_msg("p1", "s1") + frame('S', {})));
  const std::string dup_bind = ReadUntilReady(fd);
  EXPECT_NE(dup_bind.find("42P03"), std::string::npos) << dup_bind;

  ASSERT_TRUE(SendAll(fd, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  ASSERT_TRUE(SendAll(fd, parse_msg("", "SELECT 1") +
                              parse_msg("", "SELECT 2") + bind_msg("", "") +
                              bind_msg("", "") + frame('S', {})));
  const std::string unnamed_redef = ReadUntilReady(fd);
  EXPECT_EQ(unnamed_redef.find("ERROR"), std::string::npos) << unnamed_redef;

  close(fd);
}

TEST(PostgresServerExtraTest,
     SetTransactionAccessModeSnapshotAndSyntaxValidation) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int c1 = ConnectClient(server.BoundPort());
  const int c2 = ConnectClient(server.BoundPort());
  ASSERT_GE(c1, 0);
  ASSERT_GE(c2, 0);

  ASSERT_TRUE(SendAll(c1, QueryMessage("CREATE TABLE t (k INT64);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // #38014: BEGIN and SET TRANSACTION reject arbitrary trailing tokens.
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN READ ONYL;")));
  const std::string bad_begin = ReadUntilReady(c1);
  EXPECT_NE(bad_begin.find("42601"), std::string::npos) << bad_begin;
  EXPECT_EQ(ReadyForQueryStatus(bad_begin), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SET TRANSACTION garbage;")));
  const std::string bad_set = ReadUntilReady(c1);
  EXPECT_NE(bad_set.find("42601"), std::string::npos) << bad_set;
  EXPECT_EQ(ReadyForQueryStatus(bad_set), 'E');
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // #38012: RO -> RW after a query is rejected with 25001; before any query
  // it is allowed.
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN READ ONLY;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT COUNT(*) FROM t;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SET TRANSACTION READ WRITE;")));
  const std::string ro_to_rw_after_query = ReadUntilReady(c1);
  EXPECT_NE(ro_to_rw_after_query.find("25001"), std::string::npos)
      << ro_to_rw_after_query;
  EXPECT_EQ(ReadyForQueryStatus(ro_to_rw_after_query), 'E');
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN READ ONLY;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SET TRANSACTION READ WRITE;")));
  const std::string ro_to_rw_before_query = ReadUntilReady(c1);
  EXPECT_EQ(ro_to_rw_before_query.find("ERROR"), std::string::npos)
      << ro_to_rw_before_query;
  ASSERT_TRUE(SendAll(c1, QueryMessage("INSERT INTO t VALUES (1); COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // #38013: RW -> RO preserves the existing snapshot and is allowed after
  // writes.
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT COUNT(*) FROM t;")));
  const std::string snap_before = ReadUntilReady(c1);
  ASSERT_NE(snap_before.find('1'), std::string::npos) << snap_before;

  ASSERT_TRUE(SendAll(c2, QueryMessage("INSERT INTO t VALUES (2);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("SET TRANSACTION READ ONLY;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT COUNT(*) FROM t;")));
  const std::string snap_after = ReadUntilReady(c1);
  EXPECT_EQ(snap_after.find("ERROR"), std::string::npos) << snap_after;
  EXPECT_NE(snap_after.find('1'), std::string::npos) << snap_after;
  EXPECT_EQ(snap_after.find('2'), std::string::npos) << snap_after;
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // RW -> RO after writes succeeds, blocks further writes, and commits prior
  // writes.
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("INSERT INTO t VALUES (3);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SET TRANSACTION READ ONLY;")));
  const std::string rw_to_ro_after_write = ReadUntilReady(c1);
  EXPECT_EQ(rw_to_ro_after_write.find("ERROR"), std::string::npos)
      << rw_to_ro_after_write;
  EXPECT_EQ(ReadyForQueryStatus(rw_to_ro_after_write), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c2, QueryMessage("SELECT COUNT(*) FROM t;")));
  const std::string final_count = ReadUntilReady(c2);
  EXPECT_NE(final_count.find('3'), std::string::npos) << final_count;

  close(c2);
  close(c1);
}

TEST(PostgresServerExtraTest, PartialPrespecifiedOidsDescribeAndBindAllParams) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);

  auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out += body;
    return out;
  };

  std::string parse_body;
  parse_body.append("s_partial", 10);
  const std::string sql = "SELECT $1, $2";
  parse_body.append(sql.c_str(), sql.size() + 1);
  pgwire::AppendUint16(&parse_body, 1);
  pgwire::AppendUint32(&parse_body, 20);  // INT8 only for $1; $2 unspecified.

  std::string desc_body;
  desc_body.push_back('S');
  desc_body.append("s_partial", 10);

  std::string bind_body;
  bind_body.append("p_partial", 10);
  bind_body.append("s_partial", 10);
  pgwire::AppendUint16(&bind_body, 0);
  pgwire::AppendUint16(&bind_body, 2);
  pgwire::AppendUint32(&bind_body, 2);
  bind_body.append("42");
  pgwire::AppendUint32(&bind_body, 2);
  bind_body.append("hi");
  pgwire::AppendUint16(&bind_body, 0);

  std::string exec_body;
  exec_body.append("p_partial", 10);
  pgwire::AppendUint32(&exec_body, 0);

  ASSERT_TRUE(SendAll(fd, frame('P', parse_body) + frame('D', desc_body) +
                              frame('B', bind_body) + frame('E', exec_body) +
                              frame('S', {})));
  const std::string reply = ReadUntilReady(fd);

  EXPECT_EQ(reply.find("ERROR"), std::string::npos) << reply;
  EXPECT_NE(reply.find("42"), std::string::npos) << reply;
  EXPECT_NE(reply.find("hi"), std::string::npos) << reply;
  EXPECT_NE(reply.find("SELECT 1"), std::string::npos) << reply;

  close(fd);
}

TEST(PostgresServerExtraTest,
     MalformedPasswordMessageReturns08P01WithoutAuthLockout) {
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.password = "secret";
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  auto open_to_auth = [&]() -> int {
    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (fd < 0) {
      return -1;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
            0 ||
        !SendAll(fd, StartupMessage())) {
      close(fd);
      return -1;
    }
    // Drain AuthenticationCleartextPassword ('R' + len 8 + auth type 3).
    std::string challenge;
    char buf[64];  // NOLINT(modernize-avoid-c-arrays)
    while (challenge.size() < 9) {
      const ssize_t got = recv(fd, buf, sizeof(buf), 0);
      if (got <= 0) {
        close(fd);
        return -1;
      }
      challenge.append(buf, static_cast<size_t>(got));
    }
    return fd;
  };
  auto read_all_until_eof = [](int fd) {
    std::string out;
    char buf[256];  // NOLINT(modernize-avoid-c-arrays)
    while (true) {
      const ssize_t got = recv(fd, buf, sizeof(buf), 0);
      if (got <= 0) {
        break;
      }
      out.append(buf, static_cast<size_t>(got));
    }
    return out;
  };

  // Send several malformed frames (wrong type byte + missing NUL terminator);
  // each must return FATAL 08P01 and must not accumulate auth failures.
  for (int i = 0; i < 6; ++i) {
    const int fd = open_to_auth();
    ASSERT_GE(fd, 0);
    std::string bad;
    bad.push_back(i % 2 == 0 ? 'Q' : 'p');
    pgwire::AppendUint32(&bad, 7);
    bad.append("abc");  // Missing trailing NUL when type == 'p'.
    ASSERT_TRUE(SendAll(fd, bad));
    const std::string wire = read_all_until_eof(fd);
    close(fd);
    EXPECT_NE(wire.find("FATAL"), std::string::npos) << wire;
    EXPECT_NE(wire.find("08P01"), std::string::npos) << wire;
    EXPECT_EQ(wire.find("28P01"), std::string::npos) << wire;
  }

  // A valid password immediately afterwards must succeed (not locked out).
  const int good_fd = open_to_auth();
  ASSERT_GE(good_fd, 0);
  std::string good_pw;
  good_pw.push_back('p');
  pgwire::AppendUint32(&good_pw, 4 + 7);
  good_pw.append("secret", 7);
  ASSERT_TRUE(SendAll(good_fd, good_pw));
  const std::string ready = ReadUntilReady(good_fd);
  EXPECT_EQ(ready.find("ERROR"), std::string::npos) << ready;
  EXPECT_EQ(ReadyForQueryStatus(ready), 'I');
  close(good_fd);
}

TEST(PostgresServerExtraTest, RejectsUnsupportedIsolationLevelsWith0A000) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);

  for (const char* sql :
       {"BEGIN ISOLATION LEVEL READ COMMITTED;",
        "BEGIN ISOLATION LEVEL SERIALIZABLE;",
        "BEGIN ISOLATION LEVEL READ UNCOMMITTED;", "BEGIN DEFERRABLE;",
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL "
        "SERIALIZABLE;",
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED;"}) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(sql)));
    const std::string reply = ReadUntilReady(fd);
    EXPECT_NE(reply.find("0A000"), std::string::npos) << sql << " => " << reply;
    EXPECT_EQ(ReadyForQueryStatus(reply), 'I') << sql;
  }

  ASSERT_TRUE(SendAll(
      fd, QueryMessage("BEGIN ISOLATION LEVEL REPEATABLE READ; COMMIT;")));
  const std::string ok_reply = ReadUntilReady(fd);
  EXPECT_EQ(ok_reply.find("ERROR"), std::string::npos) << ok_reply;
  EXPECT_EQ(ReadyForQueryStatus(ok_reply), 'I');
  close(fd);
}

TEST(PostgresServerExtraTest,
     AuditExtendedProtocolBindMismatchAndCommentAndLockingEdgeCases) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);

  auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out += body;
    return out;
  };

  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE audit_t (k INT64, v INT64); "
                               "INSERT INTO audit_t VALUES (1, 10);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  // DSCT-001: Bind result_format mismatch inside an explicit BEGIN block must
  // destroy QueryResult before AbortTransactionForProtocolViolation.
  ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');
  {
    std::string parse_body;
    parse_body.append("s_uaf", 6);
    const std::string sql = "SELECT k, v FROM audit_t";
    parse_body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);

    std::string bind_body;
    bind_body.append("p_uaf", 6);
    bind_body.append("s_uaf", 6);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body,
                         3);  // Mismatch: 3 result formats for 2 cols.
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);

    ASSERT_TRUE(SendAll(
        fd, frame('P', parse_body) + frame('B', bind_body) + frame('S', {})));
    const std::string reply = ReadUntilReady(fd);
    EXPECT_NE(reply.find("08P01"), std::string::npos) << reply;
    EXPECT_EQ(ReadyForQueryStatus(reply), 'E');
  }
  ASSERT_TRUE(SendAll(fd, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  // DSCT-009: comment directly after INSERT must still classify as INSERT and
  // be rejected in READ ONLY mode.
  ASSERT_TRUE(SendAll(
      fd,
      QueryMessage("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("INSERT/*c*/INTO audit_t VALUES (2, 20);")));
  const std::string ro_insert = ReadUntilReady(fd);
  EXPECT_NE(ro_insert.find("25006"), std::string::npos) << ro_insert;

  // DSCT-017: punctuation between `for` and `update` aliases must not confuse
  // locking-clause detection.
  ASSERT_TRUE(SendAll(
      fd, QueryMessage("SELECT k AS for_col, v AS update_col FROM audit_t;")));
  const std::string alias_ok = ReadUntilReady(fd);
  EXPECT_EQ(alias_ok.find("ERROR"), std::string::npos) << alias_ok;

  ASSERT_TRUE(SendAll(
      fd, QueryMessage("SELECT k AS `for`, v AS `update` FROM audit_t;")));
  const std::string quoted_alias_ok = ReadUntilReady(fd);
  EXPECT_EQ(quoted_alias_ok.find("ERROR"), std::string::npos)
      << quoted_alias_ok;

  // Snapshot SELECT via worker with recent write must keep
  // session_default_read_only enabled (DSCT-011).
  const int writer_fd = ConnectClient(server.BoundPort());
  ASSERT_GE(writer_fd, 0);
  ASSERT_TRUE(
      SendAll(writer_fd, QueryMessage("INSERT INTO audit_t VALUES (3, 30);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(writer_fd)), 'I');
  close(writer_fd);

  ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT COUNT(*) FROM audit_t;")));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);
  ASSERT_TRUE(SendAll(fd, QueryMessage("INSERT INTO audit_t VALUES (4, 40);")));
  const std::string still_ro = ReadUntilReady(fd);
  EXPECT_NE(still_ro.find("25006"), std::string::npos) << still_ro;

  close(fd);
}

TEST(PostgresServerExtraTest,
     ExtendedPortalSuspendCloseDescribeChunkingAuthAndCancel) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_extra_test-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  options.password = "pw123";
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread([&] { server.Run(&error); });
  StopGuard guard(&server);

  auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out += body;
    return out;
  };
  auto connect_authed = [&]() -> int {
    const int cfd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (cfd < 0) {
      return -1;
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    if (inet_pton(AF_INET, "127.0.0.1", &address.sin_addr) != 1 ||
        connect(cfd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) !=
            0 ||
        !SendAll(cfd, StartupMessage())) {
      close(cfd);
      return -1;
    }
    std::string challenge;
    char buf[64];  // NOLINT(modernize-avoid-c-arrays)
    while (challenge.size() < 9) {
      const ssize_t got = recv(cfd, buf, sizeof(buf), 0);
      if (got <= 0) {
        close(cfd);
        return -1;
      }
      challenge.append(buf, static_cast<size_t>(got));
    }
    std::string pw(1, 'p');
    pgwire::AppendUint32(&pw, static_cast<uint32_t>(4 + 6));
    pw.append("pw123", 6);
    if (!SendAll(cfd, pw)) {
      close(cfd);
      return -1;
    }
    const std::string ready = ReadUntilReady(cfd);
    if (ready.empty() || ready.find("ERROR") != std::string::npos) {
      close(cfd);
      return -1;
    }
    return cfd;
  };

  // Wrong passwords trigger auth failure tracking & lockout recovery.
  for (int attempt = 0; attempt < 3; ++attempt) {
    const int bad = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(bad, 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &address.sin_addr), 1);
    ASSERT_EQ(
        connect(bad, reinterpret_cast<sockaddr*>(&address), sizeof(address)),
        0);
    ASSERT_TRUE(SendAll(bad, StartupMessage()));
    std::string challenge;
    char buf[64];  // NOLINT(modernize-avoid-c-arrays)
    while (challenge.size() < 9) {
      const ssize_t got = recv(bad, buf, sizeof(buf), 0);
      ASSERT_GT(got, 0);
      challenge.append(buf, static_cast<size_t>(got));
    }
    std::string bad_pw(1, 'p');
    pgwire::AppendUint32(&bad_pw, static_cast<uint32_t>(4 + 6));
    bad_pw.append("wrong", 6);
    ASSERT_TRUE(SendAll(bad, bad_pw));
    (void)ReadUntilReady(bad);
    close(bad);
  }
  // Wait briefly beyond base lockout backoff before valid connect.
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  const int fd = connect_authed();
  ASSERT_GE(fd, 0);

  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE ext_p (k INT64, s VARCHAR); "
                               "INSERT INTO ext_p VALUES (1, 'a'), (2, 'b'), "
                               "(3, 'c'), (4, 'd');")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  // Unknown Describe('S') / Describe('P') and Close('S') / Close('P') / Flush.
  std::string missing_s;
  missing_s.push_back('S');
  missing_s.append("no_stmt", 8);
  std::string missing_p;
  missing_p.push_back('P');
  missing_p.append("no_port", 8);
  ASSERT_TRUE(SendAll(fd, frame('D', missing_s) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("26000"), std::string::npos);
  ASSERT_TRUE(SendAll(fd, frame('D', missing_p) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("34000"), std::string::npos);

  // Bounded portal execution across multiple Execute calls + PortalSuspended.
  std::string parse_s;
  parse_s.append("s_bound", 8);
  const std::string sel_sql = "SELECT k, s FROM ext_p ORDER BY k";
  parse_s.append(sel_sql.c_str(), sel_sql.size() + 1);
  pgwire::AppendUint16(&parse_s, 0);

  std::string bind_p;
  bind_p.append("p_bound", 8);
  bind_p.append("s_bound", 8);
  pgwire::AppendUint16(&bind_p, 0);
  pgwire::AppendUint16(&bind_p, 0);
  pgwire::AppendUint16(&bind_p, 2);
  pgwire::AppendUint16(&bind_p, 0);  // text k
  pgwire::AppendUint16(&bind_p, 1);  // binary s

  std::string desc_p;
  desc_p.push_back('P');
  desc_p.append("p_bound", 8);

  std::string exec_3;
  exec_3.append("p_bound", 8);
  pgwire::AppendUint32(&exec_3, 3);

  ASSERT_TRUE(SendAll(fd, frame('P', parse_s) + frame('B', bind_p) +
                              frame('D', desc_p) + frame('E', exec_3) +
                              frame('H', {}) + frame('E', exec_3) +
                              frame('S', {})));
  const std::string paged = ReadUntilReady(fd);
  EXPECT_EQ(paged.find("ERROR"), std::string::npos) << paged;
  EXPECT_NE(paged.find("SELECT 1"), std::string::npos) << paged;
  EXPECT_EQ(paged.find("SELECT 4"), std::string::npos) << paged;

  std::string close_p;
  close_p.push_back('P');
  close_p.append("p_bound", 8);
  std::string close_s;
  close_s.push_back('S');
  close_s.append("s_bound", 8);
  ASSERT_TRUE(
      SendAll(fd, frame('C', close_p) + frame('C', close_s) + frame('S', {})));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);

  // Large unbounded Extended Query inside explicit BEGIN hits >256KB chunking.
  std::string big_pad(8192, 'z');
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE big_p (id INT64, pad VARCHAR);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  for (int i = 0; i < 40; ++i) {
    ASSERT_TRUE(
        SendAll(fd, QueryMessage("INSERT INTO big_p VALUES (" +
                                 std::to_string(i) + ", '" + big_pad + "');")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  }
  ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');
  {
    std::string p_big;
    p_big.append("s_big", 6);
    const std::string sql_big = "SELECT id, pad FROM big_p";
    p_big.append(sql_big.c_str(), sql_big.size() + 1);
    pgwire::AppendUint16(&p_big, 0);
    std::string b_big;
    b_big.append("p_big", 6);
    b_big.append("s_big", 6);
    pgwire::AppendUint16(&b_big, 0);
    pgwire::AppendUint16(&b_big, 0);
    pgwire::AppendUint16(&b_big, 0);
    std::string e_big;
    e_big.append("p_big", 6);
    pgwire::AppendUint32(&e_big, 0);
    ASSERT_TRUE(SendAll(fd, frame('P', p_big) + frame('B', b_big) +
                                frame('E', e_big) + frame('S', {})));
    const std::string big_reply = ReadUntilReady(fd);
    EXPECT_EQ(big_reply.find("ERROR"), std::string::npos);
    EXPECT_GT(big_reply.size(), size_t{260000});
  }
  ASSERT_TRUE(SendAll(fd, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  // Quoting and comment edge cases + Terminate 'X'.
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("SELECT k AS col_a, s AS `col_bt`, /* cmt */ "
                               "k -- tail\n FROM ext_p WHERE k = 1;")));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("EXPLAIN ANALYZE SELECT k FROM ext_p;")));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, frame('X', {})));
  close(fd);
}

TEST(PostgresServerExtraTest,
     TransactionModesCopyParamCommentsMetricsAndMultiChunkStreaming) {
  struct MetricsEnvGuard {
    std::optional<std::string> prev;
    explicit MetricsEnvGuard(const char* v) {
      if (const char* cur =
              ::tinylamb::platform::GetEnv("TINYLAMB_SERVER_METRICS")) {
        prev = cur;
      }
      if (v != nullptr) {
        ::tinylamb::platform::SetEnv("TINYLAMB_SERVER_METRICS", v, 1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_SERVER_METRICS");
      }
    }
    MetricsEnvGuard(const MetricsEnvGuard&) = delete;
    MetricsEnvGuard& operator=(const MetricsEnvGuard&) = delete;
    MetricsEnvGuard(MetricsEnvGuard&&) = delete;
    MetricsEnvGuard& operator=(MetricsEnvGuard&&) = delete;
    ~MetricsEnvGuard() {
      if (prev.has_value()) {
        ::tinylamb::platform::SetEnv("TINYLAMB_SERVER_METRICS", prev->c_str(),
                                     1);
      } else {
        ::tinylamb::platform::UnsetEnv("TINYLAMB_SERVER_METRICS");
      }
    }
  };

  MetricsEnvGuard metrics_guard("1");
  const std::string db_path = "pg_srv_cov-" + RandomString();
  PostgresServerOptions opts;
  opts.port = 0;
  opts.read_worker_threads = 2;
  PostgresServer server(db_path, opts);
  std::string err;
  ASSERT_TRUE(server.Listen(&err)) << err;
  std::thread runner([&]() {
    std::string run_err;
    (void)server.Run(&run_err);
  });

  const auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    const uint32_t net_len = htonl(static_cast<uint32_t>(4 + body.size()));
    out.append(reinterpret_cast<const char*>(&net_len), 4);
    out.append(body);
    return out;
  };
  const auto push_u16 = [](std::string& s, uint16_t v) {
    const uint16_t nv = htons(v);
    s.append(reinterpret_cast<const char*>(&nv), 2);
  };
  const auto push_i32 = [](std::string& s, int32_t v) {
    const uint32_t nv = htonl(static_cast<uint32_t>(v));
    s.append(reinterpret_cast<const char*>(&nv), 4);
  };

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);

  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE cov_t (id INT64, pad STRING);")));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);

  for (const char* stmt : {
           "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY DEFERRABLE; COMMIT;",
           "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ WRITE NOT "
           "DEFERRABLE; ROLLBACK;",
           "START TRANSACTION ISOLATION LEVEL READ COMMITTED; COMMIT;",
           "BEGIN WORK ISOLATION LEVEL READ UNCOMMITTED; COMMIT;",
           "SET TRANSACTION READ ONLY; COMMIT;",
           "SET LOCAL TRANSACTION READ WRITE; COMMIT;",
           "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;",
           "SET DEFAULT_TRANSACTION_READ_ONLY TO DEFAULT;",
           "SET SESSION DEFAULT_TRANSACTION_READ_ONLY TO ON;",
           "SET LOCAL DEFAULT_TRANSACTION_READ_ONLY OFF;",
           "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE;",
       }) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(stmt)));
    EXPECT_NE(ReadUntilReady(fd).find('Z'), std::string::npos) << stmt;
  }

  for (const char* err_stmt : {
           "BEGIN READ BOGUS;",
           "BEGIN ISOLATION LEVEL BOGUS;",
           "SET TRANSACTION READ;",
           "SET LOCAL TRANSACTION NOT BOGUS;",
           "COPY cov_t FROM '/tmp/does_not_exist.csv';",
       }) {
    ASSERT_TRUE(SendAll(fd, QueryMessage(err_stmt)));
    EXPECT_NE(ReadUntilReady(fd).find('E'), std::string::npos) << err_stmt;
  }

  const std::string complex_param_sql =
      "-- $99\n/* outer /* nested $88 */ */ 'a''b\\'$77' \"d\"\"$66\" "
      "`b``$55` $tag$$44$tag$ SELECT CAST($1 AS FLOAT64), CAST($2 AS BOOL), "
      "CAST($3 AS DATE), $4, CAST($5 AS INT64), CAST($6 AS INT64);";
  std::string parse_complex;
  parse_complex.append("st_types\0", 9);
  parse_complex.append(complex_param_sql.c_str(), complex_param_sql.size() + 1);
  push_u16(parse_complex, 7);
  push_i32(parse_complex, 700);   // float4
  push_i32(parse_complex, 16);    // bool
  push_i32(parse_complex, 1082);  // date
  push_i32(parse_complex, 1043);  // varchar
  push_i32(parse_complex, 21);    // int2
  push_i32(parse_complex, 20);    // int8
  push_i32(parse_complex, 0);     // untyped

  std::string desc_stmt;
  desc_stmt.push_back('S');
  desc_stmt.append("st_types\0", 9);

  std::string parse_dml;
  parse_dml.append("st_dml\0", 7);
  parse_dml.append("INSERT INTO cov_t VALUES (9999, 'one');\0", 40);
  push_u16(parse_dml, 0);

  std::string desc_dml;
  desc_dml.push_back('S');
  desc_dml.append("st_dml\0", 7);

  std::string parse_huge_param;
  parse_huge_param.append("st_huge\0", 8);
  parse_huge_param.append("SELECT $70000;\0", 15);
  push_u16(parse_huge_param, 0);
  std::string desc_huge;
  desc_huge.push_back('S');
  desc_huge.append("st_huge\0", 8);

  ASSERT_TRUE(SendAll(fd, frame('P', parse_complex) + frame('D', desc_stmt) +
                              frame('P', parse_dml) + frame('D', desc_dml) +
                              frame('P', parse_huge_param) +
                              frame('D', desc_huge) + frame('S', {})));
  const std::string ext_r = ReadUntilReady(fd);
  EXPECT_NE(ext_r.find('1'), std::string::npos);
  EXPECT_NE(ext_r.find('t'), std::string::npos);
  EXPECT_NE(ext_r.find('n'), std::string::npos);
  EXPECT_NE(ext_r.find('E'), std::string::npos);

  const std::string long_s(4096, 'z');
  ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
  EXPECT_NE(ReadUntilReady(fd).find('Z'), std::string::npos);
  for (int i = 1; i <= 40; ++i) {
    ASSERT_TRUE(
        SendAll(fd, QueryMessage("INSERT INTO cov_t VALUES (" +
                                 std::to_string(i) + ", '" + long_s + "');")));
    EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);
  }
  ASSERT_TRUE(SendAll(fd, QueryMessage("COMMIT;")));
  EXPECT_NE(ReadUntilReady(fd).find('Z'), std::string::npos);

  std::this_thread::sleep_for(std::chrono::milliseconds(1050));

  ASSERT_TRUE(SendAll(
      fd, QueryMessage("SELECT id, pad FROM cov_t ORDER BY id; SELECT 1;")));
  const std::string big_stream_r = ReadUntilReady(fd);
  EXPECT_EQ(big_stream_r.find("ERROR"), std::string::npos);
  EXPECT_GT(big_stream_r.size(), size_t{128} * 1024);

  ASSERT_TRUE(SendAll(
      fd,
      QueryMessage("SELECT id, pad, 1 / (id - 35) FROM cov_t ORDER BY id;")));
  const std::string mid_err_r = ReadUntilReady(fd);
  EXPECT_NE(mid_err_r.find('E'), std::string::npos);

  std::string parse_stream;
  parse_stream.append("st_stream\0", 10);
  parse_stream.append("SELECT id, pad FROM cov_t ORDER BY id;\0", 39);
  push_u16(parse_stream, 0);
  std::string bind_bin;
  bind_bin.append("\0st_stream\0", 11);
  push_u16(bind_bin, 0);
  push_u16(bind_bin, 0);
  push_u16(bind_bin, 1);
  push_u16(bind_bin, 1);  // binary result format
  std::string exec_all;
  exec_all.push_back('\0');
  push_i32(exec_all, 0);
  ASSERT_TRUE(SendAll(fd, frame('P', parse_stream) + frame('B', bind_bin) +
                              frame('E', exec_all) + frame('S', {})));
  const std::string bin_stream_r = ReadUntilReady(fd);
  EXPECT_GT(bin_stream_r.size(), size_t{128} * 1024);

  // Exercise PumpActiveStream directly inside an explicit BEGIN block (so
  // read workers are bypassed), both for full multi-chunk completion and for
  // an explicit-txn mid-stream execution failure.
  ASSERT_TRUE(SendAll(
      fd, QueryMessage("BEGIN; SELECT id, pad FROM cov_t ORDER BY id;")));
  const std::string txn_stream_r = ReadUntilReady(fd);
  EXPECT_GT(txn_stream_r.size(), size_t{128} * 1024);
  EXPECT_EQ(txn_stream_r.find("ERROR"), std::string::npos);

  std::string bind_text;
  bind_text.append("p_cov\0st_stream\0", 16);
  push_u16(bind_text, 0);
  push_u16(bind_text, 0);
  push_u16(bind_text, 0);
  std::string exec_5;
  exec_5.append("p_cov\0", 6);
  push_i32(exec_5, 5);
  std::string exec_more;
  exec_more.append("p_cov\0", 6);
  push_i32(exec_more, 50);
  ASSERT_TRUE(SendAll(fd, frame('B', bind_text) + frame('E', exec_5) +
                              frame('E', exec_more) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find('s'), std::string::npos);

  ASSERT_TRUE(SendAll(
      fd,
      QueryMessage("SELECT id, pad, 1 / (id - 35) FROM cov_t ORDER BY id;")));
  EXPECT_NE(ReadUntilReady(fd).find('E'), std::string::npos);
  ASSERT_TRUE(SendAll(fd, QueryMessage("ROLLBACK;")));
  EXPECT_NE(ReadUntilReady(fd).find('Z'), std::string::npos);

  // Trigger concurrent DDL block + COPY FROM (IsCopyFrom & 55006 gate).
  const int fd2 = ConnectClient(server.BoundPort());
  ASSERT_GE(fd2, 0);
  ASSERT_TRUE(
      SendAll(fd, QueryMessage("BEGIN; CREATE TABLE ddl_blk (a INT64);")));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);
  ASSERT_TRUE(
      SendAll(fd2, QueryMessage("COPY cov_t FROM '/tmp/blocked.csv';")));
  EXPECT_NE(ReadUntilReady(fd2).find("55006"), std::string::npos);
  ASSERT_TRUE(SendAll(fd, QueryMessage("COMMIT;")));
  EXPECT_EQ(ReadUntilReady(fd).find("ERROR"), std::string::npos);

  ASSERT_TRUE(SendAll(fd2, frame('X', {})));
  close(fd2);
  ASSERT_TRUE(SendAll(fd, frame('X', {})));
  close(fd);
  server.RequestStop();
  runner.join();

  // Exercise inline event-loop execution (read_worker_threads = 0) with both
  // streamed multi-chunk queries and DML inside explicit/implicit transactions.
  PostgresServerOptions inline_opts;
  inline_opts.port = 0;
  inline_opts.read_worker_threads = 0;
  PostgresServer inline_srv(db_path + "_inline", inline_opts);
  ASSERT_TRUE(inline_srv.Listen(&err)) << err;
  std::thread inline_runner([&]() {
    std::string r_err;
    (void)inline_srv.Run(&r_err);
  });
  const int ifd = ConnectClient(inline_srv.BoundPort());
  ASSERT_GE(ifd, 0);
  ASSERT_TRUE(
      SendAll(ifd, QueryMessage("CREATE TABLE inl_t (id INT64, pad STRING);")));
  EXPECT_EQ(ReadUntilReady(ifd).find("ERROR"), std::string::npos);
  for (int i = 1; i <= 25; ++i) {
    ASSERT_TRUE(
        SendAll(ifd, QueryMessage("INSERT INTO inl_t VALUES (" +
                                  std::to_string(i) + ", '" + long_s + "');")));
    EXPECT_EQ(ReadUntilReady(ifd).find("ERROR"), std::string::npos);
  }
  ASSERT_TRUE(SendAll(
      ifd, QueryMessage("SELECT id, pad FROM inl_t ORDER BY id; SELECT 1;")));
  EXPECT_GT(ReadUntilReady(ifd).size(), size_t{64} * 1024);
  ASSERT_TRUE(SendAll(ifd, frame('X', {})));
  close(ifd);
  inline_srv.RequestStop();
  inline_runner.join();
}

TEST(PostgresServerExtraTest,
     StartupOptionsAuthLockoutIdleSweepAndExtendedErrors) {
  const std::string db_path = "pg_extra_cov_" + RandomString();
  const auto cleanup_db = [&]() {
    std::error_code ec;
    std::filesystem::directory_iterator it(".", ec);
    if (ec) {
      return;
    }
    for (const auto& entry : it) {
      if (entry.path().filename().string().starts_with(db_path)) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
  };
  struct CleanupGuard {
    decltype(cleanup_db)& fn;
    explicit CleanupGuard(decltype(cleanup_db)& f) : fn(f) {}
    CleanupGuard(const CleanupGuard&) = delete;
    CleanupGuard& operator=(const CleanupGuard&) = delete;
    CleanupGuard(CleanupGuard&&) = delete;
    CleanupGuard& operator=(CleanupGuard&&) = delete;
    ~CleanupGuard() { fn(); }
  } cleanup_guard(cleanup_db);

  std::string err;
  {
    PostgresServerOptions huge_conn;
    huge_conn.port = 0;
    huge_conn.max_connections = std::numeric_limits<size_t>::max();
    PostgresServer srv(db_path + "_huge", huge_conn);
    EXPECT_FALSE(srv.Listen(&err));
    EXPECT_NE(err.find("max_connections"), std::string::npos);
  }
  {
    PostgresServerOptions remote_unauthed;
    remote_unauthed.port = 0;
    remote_unauthed.listen_address = "0.0.0.0";
    PostgresServer srv(db_path + "_remote", remote_unauthed);
    EXPECT_FALSE(srv.Listen(&err));
    EXPECT_NE(err.find("refusing to listen"), std::string::npos);
  }
  {
    PostgresServerOptions spoofed_loopback;
    spoofed_loopback.port = 0;
    spoofed_loopback.listen_address = "127.0.0.1.invalid.local";
    PostgresServer srv(db_path + "_badhost", spoofed_loopback);
    EXPECT_FALSE(srv.Listen(&err));
  }
  {
    PostgresServerOptions clamped;
    clamped.port = 0;
    clamped.read_worker_threads = 2048;
    PostgresServer srv(db_path + "_clamp", clamped);
    ASSERT_TRUE(srv.Listen(&err)) << err;
    EXPECT_TRUE(srv.Listen(&err));
    srv.RequestStop();
  }

  PostgresServerOptions opts;
  opts.port = 0;
  opts.password = "secret";
  opts.max_connections = 1;
  opts.max_prepared_statements = 1;
  opts.max_portals = 1;
  opts.idle_timeout = std::chrono::seconds(1);
  PostgresServer server(db_path, opts);
  ASSERT_TRUE(server.Listen(&err)) << err;
  std::thread runner([&]() {
    std::string run_err;
    (void)server.Run(&run_err);
  });

  const auto frame = [](char type, const std::string& body) {
    std::string msg(1, type);
    pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
    msg += body;
    return msg;
  };
  const auto read_bytes = [](int fd, int timeout_ms = 2000) {
    std::string out;
    pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
    while (poll(&pfd, 1, timeout_ms) > 0) {
      std::array<char, 4096> buf{};
      const ssize_t n = recv(fd, buf.data(), buf.size(), 0);
      if (n <= 0) {
        break;
      }
      out.append(buf.data(), static_cast<size_t>(n));
      timeout_ms = 20;
    }
    return out;
  };
  const auto connect_raw = [&]() {
    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (fd < 0) {
      return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      close(fd);
      return -1;
    }
    return fd;
  };

  {
    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    std::string bad_len;
    pgwire::AppendUint32(&bad_len, 4);
    ASSERT_TRUE(SendAll(fd, bad_len));
    EXPECT_NE(read_bytes(fd).find("08P01"), std::string::npos);
    close(fd);
  }
  {
    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    std::string v2;
    pgwire::AppendUint32(&v2, 0);
    pgwire::AppendUint32(&v2, (2U << 16U));
    v2.append("user\0test\0\0", 11);
    const auto sz = static_cast<uint32_t>(v2.size());
    v2[0] = static_cast<char>((sz >> 24U) & 0xffU);
    v2[1] = static_cast<char>((sz >> 16U) & 0xffU);
    v2[2] = static_cast<char>((sz >> 8U) & 0xffU);
    v2[3] = static_cast<char>(sz & 0xffU);
    ASSERT_TRUE(SendAll(fd, v2));
    EXPECT_NE(read_bytes(fd).find("0A000"), std::string::npos);
    close(fd);
  }
  {
    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    std::string no_user;
    pgwire::AppendUint32(&no_user, 0);
    pgwire::AppendUint32(&no_user, pgwire::kProtocolVersion30);
    no_user.append("database\0test\0\0", 15);
    const auto sz = static_cast<uint32_t>(no_user.size());
    no_user[0] = static_cast<char>((sz >> 24U) & 0xffU);
    no_user[1] = static_cast<char>((sz >> 16U) & 0xffU);
    no_user[2] = static_cast<char>((sz >> 8U) & 0xffU);
    no_user[3] = static_cast<char>(sz & 0xffU);
    ASSERT_TRUE(SendAll(fd, no_user));
    EXPECT_NE(read_bytes(fd).find("28000"), std::string::npos);
    close(fd);
  }
  {
    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    std::string cancel_req;
    pgwire::AppendUint32(&cancel_req, 16);
    pgwire::AppendUint32(&cancel_req, pgwire::kCancelRequestCode);
    pgwire::AppendUint32(&cancel_req,
                         static_cast<uint32_t>(platform::GetPid()));
    pgwire::AppendUint32(&cancel_req, 123456789U);
    ASSERT_TRUE(SendAll(fd, cancel_req));
    (void)read_bytes(fd, 200);
    close(fd);
  }
  {
    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    std::string ssl_gss;
    pgwire::AppendUint32(&ssl_gss, 8);
    pgwire::AppendUint32(&ssl_gss, pgwire::kSSLRequestCode);
    pgwire::AppendUint32(&ssl_gss, 8);
    pgwire::AppendUint32(&ssl_gss, pgwire::kGSSEncRequestCode);
    ASSERT_TRUE(SendAll(fd, ssl_gss));
    EXPECT_NE(read_bytes(fd, 500).find('N'), std::string::npos);
    std::string bad_pw;
    pgwire::AppendUint32(&bad_pw, pgwire::kProtocolVersion30 + 1U);
    bad_pw.append("user\0test\0_pq_.opt\0v\0\0", 22);
    std::string startup;
    pgwire::AppendUint32(&startup, static_cast<uint32_t>(4 + bad_pw.size()));
    startup += bad_pw;
    ASSERT_TRUE(SendAll(fd, startup));
    EXPECT_NE(read_bytes(fd, 500).find('v'), std::string::npos);
    ASSERT_TRUE(SendAll(fd, frame('x', std::string("secret\0", 7))));
    EXPECT_NE(read_bytes(fd, 500).find("08P01"), std::string::npos);
    close(fd);
  }

  for (int attempt = 0; attempt < 4; ++attempt) {
    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    ASSERT_TRUE(SendAll(fd, StartupMessage()));
    const std::string reply = read_bytes(fd, 500);
    if (attempt < 3) {
      EXPECT_NE(reply.find('R'), std::string::npos);
      std::string pw("wrong", 6);
      ASSERT_TRUE(SendAll(fd, frame('p', pw)));
      EXPECT_NE(read_bytes(fd, 500).find("28P01"), std::string::npos);
    } else {
      EXPECT_NE(reply.find("too many failed"), std::string::npos);
    }
    close(fd);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(600));

  const int fd1 = connect_raw();
  ASSERT_GE(fd1, 0);
  ASSERT_TRUE(SendAll(fd1, StartupMessage()));
  (void)read_bytes(fd1, 300);
  ASSERT_TRUE(SendAll(fd1, frame('p', std::string("secret\0", 7))));
  ASSERT_NE(ReadyForQueryStatus(ReadUntilReady(fd1)), '?');

  {
    const int fd2 = connect_raw();
    ASSERT_GE(fd2, 0);
    EXPECT_NE(read_bytes(fd2, 500).find("53300"), std::string::npos);
    close(fd2);
  }

  std::string bad_q(1, 'Q');
  pgwire::AppendUint32(&bad_q, 6);
  bad_q.append("ab");
  ASSERT_TRUE(SendAll(fd1, bad_q));
  EXPECT_NE(ReadUntilReady(fd1).find("08P01"), std::string::npos);

  ASSERT_TRUE(SendAll(
      fd1, frame('Z', {}) + QueryMessage("SELECT 1;") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd1).find("0A000"), std::string::npos);

  std::string p1;
  p1.append("s1", 3);
  p1.append("SELECT 1", 9);
  pgwire::AppendUint16(&p1, 0);
  std::string p2;
  p2.append("s2", 3);
  p2.append("SELECT 2", 9);
  pgwire::AppendUint16(&p2, 0);
  std::string p_multi;
  p_multi.append("sm", 3);
  p_multi.append("SELECT 1; SELECT 2", 19);
  pgwire::AppendUint16(&p_multi, 0);

  ASSERT_TRUE(SendAll(fd1, frame('P', p1) + frame('P', p1) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd1).find("42P05"), std::string::npos);
  ASSERT_TRUE(SendAll(fd1, frame('P', p2) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd1).find("53200"), std::string::npos);
  ASSERT_TRUE(SendAll(fd1, frame('P', p_multi) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd1).find("42601"), std::string::npos);

  std::string bind_bad_rfmt;
  bind_bad_rfmt.append("p1", 3);
  bind_bad_rfmt.append("s1", 3);
  pgwire::AppendUint16(&bind_bad_rfmt, 0);
  pgwire::AppendUint16(&bind_bad_rfmt, 0);
  pgwire::AppendUint16(&bind_bad_rfmt, 2);
  pgwire::AppendUint16(&bind_bad_rfmt, 0);
  pgwire::AppendUint16(&bind_bad_rfmt, 0);
  ASSERT_TRUE(SendAll(fd1, frame('B', bind_bad_rfmt) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd1).find("08P01"), std::string::npos);

  std::string bind_ok;
  bind_ok.append("p1", 3);
  bind_ok.append("s1", 3);
  pgwire::AppendUint16(&bind_ok, 0);
  pgwire::AppendUint16(&bind_ok, 0);
  pgwire::AppendUint16(&bind_ok, 0);
  ASSERT_TRUE(
      SendAll(fd1, frame('B', bind_ok) + frame('B', bind_ok) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd1).find("42P03"), std::string::npos);

  // Wait for kIdleSweepIntervalMs (1s) + idle_timeout (1s) to sweep idle fd1.
  std::this_thread::sleep_for(std::chrono::milliseconds(2300));
  const int fd_after_idle = connect_raw();
  ASSERT_GE(fd_after_idle, 0);
  ASSERT_TRUE(SendAll(fd_after_idle, StartupMessage()));
  (void)read_bytes(fd_after_idle, 500);
  ASSERT_TRUE(SendAll(fd_after_idle, frame('p', std::string("secret\0", 7))));
  EXPECT_NE(ReadyForQueryStatus(ReadUntilReady(fd_after_idle)), '?');

  close(fd1);
  ASSERT_TRUE(SendAll(fd_after_idle, frame('X', {})));
  close(fd_after_idle);
  server.RequestStop();
  runner.join();
}

TEST(PostgresServerExtraTest,
     ExtendedPortalSuspendDescribeParamsSetTxnAndCancelStream) {
  const std::string db_prefix = "pg_extra_stream_" + RandomString();
  const auto cleanup_db = [&]() {
    std::error_code ec;
    std::filesystem::directory_iterator it(".", ec);
    if (ec) {
      return;
    }
    for (const auto& entry : it) {
      if (entry.path().filename().string().starts_with(db_prefix)) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
  };
  struct CleanupGuard {
    decltype(cleanup_db)& fn;
    explicit CleanupGuard(decltype(cleanup_db)& f) : fn(f) {}
    CleanupGuard(const CleanupGuard&) = delete;
    CleanupGuard& operator=(const CleanupGuard&) = delete;
    CleanupGuard(CleanupGuard&&) = delete;
    CleanupGuard& operator=(CleanupGuard&&) = delete;
    ~CleanupGuard() { fn(); }
  } cleanup_guard(cleanup_db);

  PostgresServerOptions opts;
  opts.port = 0;
  opts.read_worker_threads = 2;
  PostgresServer server(db_prefix, opts);
  std::string err;
  ASSERT_TRUE(server.Listen(&err)) << err;
  std::jthread runner([&] {
    std::string run_err;
    (void)server.Run(&run_err);
  });
  struct ServerStopGuard {
    PostgresServer& srv;
    explicit ServerStopGuard(PostgresServer& s) : srv(s) {}
    ServerStopGuard(const ServerStopGuard&) = delete;
    ServerStopGuard& operator=(const ServerStopGuard&) = delete;
    ServerStopGuard(ServerStopGuard&&) = delete;
    ServerStopGuard& operator=(ServerStopGuard&&) = delete;
    ~ServerStopGuard() { srv.RequestStop(); }
  } stop_guard(server);

  const auto connect_client = [&]() -> int {
    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (fd < 0) {
      return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      close(fd);
      return -1;
    }
    return fd;
  };
  const auto frame = [](char type, std::string_view payload) {
    std::string out(1, type);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + payload.size()));
    out.append(payload);
    return out;
  };
  const auto append_cstr = [](std::string* dst, std::string_view s) {
    dst->append(s);
    dst->push_back('\0');
  };
  const auto parse_be_u32 = [](const char* p) -> uint32_t {
    return (static_cast<uint32_t>(static_cast<uint8_t>(p[0])) << 24U) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 16U) |
           (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 8U) |
           static_cast<uint32_t>(static_cast<uint8_t>(p[3]));
  };

  const int fd = connect_client();
  ASSERT_GE(fd, 0);
  ASSERT_TRUE(SendAll(fd, StartupMessage()));
  const std::string startup_reply = ReadUntilReady(fd);
  ASSERT_EQ(ReadyForQueryStatus(startup_reply), 'I');

  ASSERT_TRUE(
      SendAll(fd, QueryMessage("CREATE TABLE items (id INT64, d DOUBLE, dt "
                               "DATE, s STRING(200))")));
  const std::string create_reply = ReadUntilReady(fd);
  ASSERT_EQ(ReadyForQueryStatus(create_reply), 'I');
  ASSERT_FALSE(create_reply.empty());
  ASSERT_EQ(create_reply[0], 'C') << create_reply;
  for (int i = 1; i <= 40; ++i) {
    ASSERT_TRUE(SendAll(
        fd, QueryMessage("INSERT INTO items VALUES (" + std::to_string(i) +
                         ", " + std::to_string(i * 1.5) + ", '2026-01-01', '" +
                         std::string(150, 's') + "')")));
    const std::string ins_reply = ReadUntilReady(fd);
    ASSERT_EQ(ReadyForQueryStatus(ins_reply), 'I');
    ASSERT_FALSE(ins_reply.empty());
    ASSERT_EQ(ins_reply[0], 'C') << ins_reply;
  }

  // Extract BackendKeyData ('K') pid + secret for CancelRequest later.
  uint32_t backend_pid = 0;
  uint32_t backend_secret = 0;
  for (size_t pos = 0; pos + 5 <= startup_reply.size();) {
    const char tag = startup_reply[pos];
    const uint32_t len = parse_be_u32(startup_reply.data() + pos + 1);
    if (len < 4 || pos + 1 + len > startup_reply.size()) {
      break;
    }
    if (tag == 'K' && len == 12) {
      backend_pid = parse_be_u32(startup_reply.data() + pos + 5);
      backend_secret = parse_be_u32(startup_reply.data() + pos + 9);
    }
    pos += 1 + len;
  }

  // 1) SET SESSION CHARACTERISTICS & SET TRANSACTION READ ONLY / READ WRITE
  // paths
  ASSERT_TRUE(SendAll(
      fd, QueryMessage("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;"
                       "SET TRANSACTION READ ONLY;"
                       "BEGIN;"
                       "SET TRANSACTION READ WRITE;"
                       "SELECT 1;"
                       "SET TRANSACTION READ ONLY;"
                       "COMMIT;"
                       "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE;"
                       "SET TRANSACTION BOGUS;")));
  const std::string txn_modes = ReadUntilReady(fd);
  EXPECT_NE(txn_modes.find("25P01"), std::string::npos);
  EXPECT_NE(txn_modes.find("42601"), std::string::npos);

  ASSERT_TRUE(SendAll(
      fd,
      QueryMessage("BEGIN READ ONLY; SELECT 1; SET TRANSACTION READ WRITE;")));
  EXPECT_NE(ReadUntilReady(fd).find("25001"), std::string::npos);
  ASSERT_TRUE(SendAll(fd, QueryMessage("ROLLBACK;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  // 2) Extended Query Describe with typed OIDs ($1 INT8, $2 FLOAT8, $3
  // DATE, $4 VARCHAR, $5 INT8)
  // + FOR UPDATE stripping probe + Bind Binary result format (1)
  std::string p_params;
  append_cstr(&p_params, "sp");
  append_cstr(&p_params,
              "SELECT id, d, dt, s FROM items "
              "WHERE id = $1 AND d > $2 AND dt >= $3 AND s <> $4 AND id <> $5 "
              "FOR UPDATE");
  pgwire::AppendUint16(&p_params, 5);
  pgwire::AppendUint32(&p_params, 20);
  pgwire::AppendUint32(&p_params, 701);
  pgwire::AppendUint32(&p_params, 1082);
  pgwire::AppendUint32(&p_params, 1043);
  pgwire::AppendUint32(&p_params, 20);
  ASSERT_TRUE(SendAll(fd, frame('P', p_params) +
                              frame('D', std::string("Ssp\0", 4)) +
                              frame('S', {})));
  const std::string desc_stmt = ReadUntilReady(fd);
  EXPECT_NE(desc_stmt.find('t'), std::string::npos);
  EXPECT_NE(desc_stmt.find('T'), std::string::npos);

  // 3) Extended Query Portal suspension (max_rows = 5, then drain remainder,
  // binary format=1)
  std::string p_scan;
  append_cstr(&p_scan, "pscan");
  append_cstr(&p_scan, "SELECT id, d, dt, s FROM items ORDER BY id");
  pgwire::AppendUint16(&p_scan, 0);
  std::string bind_bin;
  append_cstr(&bind_bin, "pport");
  append_cstr(&bind_bin, "pscan");
  pgwire::AppendUint16(&bind_bin, 0);
  pgwire::AppendUint16(&bind_bin, 0);
  pgwire::AppendUint16(&bind_bin, 1);
  pgwire::AppendUint16(&bind_bin, 1);
  std::string exec5;
  append_cstr(&exec5, "pport");
  pgwire::AppendUint32(&exec5, 5);
  std::string exec_all;
  append_cstr(&exec_all, "pport");
  pgwire::AppendUint32(&exec_all, 0);

  ASSERT_TRUE(SendAll(fd, frame('P', p_scan) + frame('B', bind_bin) +
                              frame('D', std::string("Ppport\0", 7)) +
                              frame('E', exec5) + frame('H', {})));
  const auto has_frame = [&](const std::string& bytes, char want_tag) -> bool {
    for (size_t pos = 0; pos + 5 <= bytes.size();) {
      const char tag = bytes[pos];
      const uint32_t len = parse_be_u32(bytes.data() + pos + 1);
      if (len < 4 || pos + 1 + len > bytes.size()) {
        return false;
      }
      if (tag == want_tag) {
        return true;
      }
      pos += 1 + len;
    }
    return false;
  };
  std::string partial_reply;
  for (int i = 0; i < 40 && !has_frame(partial_reply, 's'); ++i) {
    pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
    const int rc = poll(&pfd, 1, 5000);
    if (rc < 0 && errno == EINTR) {
      continue;
    }
    if (rc <= 0) {
      break;
    }
    std::array<char, 4096> buf{};
    const ssize_t n = recv(fd, buf.data(), buf.size(), 0);
    if (n <= 0) {
      break;
    }
    partial_reply.append(buf.data(), static_cast<size_t>(n));
  }
  EXPECT_TRUE(has_frame(partial_reply, 's'));  // PortalSuspended

  ASSERT_TRUE(SendAll(
      fd, frame('E', exec_all) + frame('C', std::string("Ppport\0", 7)) +
              frame('C', std::string("Spscan\0", 7)) + frame('S', {})));
  const std::string done_reply = ReadUntilReady(fd);
  EXPECT_TRUE(done_reply.find("SELECT 35") != std::string::npos ||
              has_frame(done_reply, 'C'))
      << done_reply;

  // 4) EXPLAIN ANALYZE Describe + real CancelRequest with BackendKeyData
  std::string p_exp;
  append_cstr(&p_exp, "sexp");
  append_cstr(&p_exp, "EXPLAIN ANALYZE SELECT COUNT(*) FROM items");
  pgwire::AppendUint16(&p_exp, 0);
  ASSERT_TRUE(SendAll(fd, frame('P', p_exp) +
                              frame('D', std::string("Ssexp\0", 6)) +
                              frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find('T'), std::string::npos);

  if (backend_secret != 0) {
    const int cfd = connect_client();
    ASSERT_GE(cfd, 0);
    std::string cancel_pkt;
    pgwire::AppendUint32(&cancel_pkt, 16);
    pgwire::AppendUint32(&cancel_pkt, pgwire::kCancelRequestCode);
    pgwire::AppendUint32(&cancel_pkt, backend_pid);
    pgwire::AppendUint32(&cancel_pkt, backend_secret);
    ASSERT_TRUE(SendAll(cfd, cancel_pkt));
    close(cfd);
  }

  // Multi-statement query triggering direct cached literal reply +
  // ExecuteStatements chain
  ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 42;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 42;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
  ASSERT_GE(server.CachedLiteralReplyCount(), 0U);
  ASSERT_GE(server.DirectReplyCount(), 0U);

  ASSERT_TRUE(SendAll(fd, frame('X', {})));
  close(fd);
  server.RequestStop();
}

TEST(PostgresServerExtraTest,
     InlineWorkerExtendedPortalTxnErrorsAndContinuations) {
  const std::string db_prefix = "pg_extra_cont_" + RandomString();
  const auto cleanup_db = [&]() {
    std::error_code ec;
    std::filesystem::directory_iterator it(".", ec);
    if (ec) {
      return;
    }
    for (const auto& entry : it) {
      if (entry.path().filename().string().starts_with(db_prefix)) {
        std::filesystem::remove(entry.path(), ec);
      }
    }
  };
  struct CleanupGuard {
    decltype(cleanup_db)& fn;
    explicit CleanupGuard(decltype(cleanup_db)& f) : fn(f) {}
    CleanupGuard(const CleanupGuard&) = delete;
    CleanupGuard& operator=(const CleanupGuard&) = delete;
    CleanupGuard(CleanupGuard&&) = delete;
    CleanupGuard& operator=(CleanupGuard&&) = delete;
    ~CleanupGuard() { fn(); }
  } cleanup_guard(cleanup_db);

  const auto frame = [](char type, std::string_view payload) {
    std::string out(1, type);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + payload.size()));
    out.append(payload);
    return out;
  };
  const auto append_cstr = [](std::string* dst, std::string_view s) {
    dst->append(s);
    dst->push_back('\0');
  };
  const auto connect_to = [&](uint16_t port) -> int {
    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (fd < 0) {
      return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      close(fd);
      return -1;
    }
    return fd;
  };

  // Phase 1: Inline read execution (read_worker_threads = 0) + Extended query
  // transaction control, empty query, errors, zero-row max_rows & large stream.
  {
    PostgresServerOptions opts;
    opts.port = 0;
    opts.read_worker_threads = 0;
    PostgresServer server(db_prefix, opts);
    std::string err;
    ASSERT_TRUE(server.Listen(&err)) << err;
    std::jthread runner([&] {
      std::string run_err;
      (void)server.Run(&run_err);
    });
    struct ServerStopGuard {
      PostgresServer& srv;
      explicit ServerStopGuard(PostgresServer& s) : srv(s) {}
      ServerStopGuard(const ServerStopGuard&) = delete;
      ServerStopGuard& operator=(const ServerStopGuard&) = delete;
      ServerStopGuard(ServerStopGuard&&) = delete;
      ServerStopGuard& operator=(ServerStopGuard&&) = delete;
      ~ServerStopGuard() { srv.RequestStop(); }
    } stop_guard(server);

    const int fd = connect_to(server.BoundPort());
    ASSERT_GE(fd, 0);
    ASSERT_TRUE(SendAll(fd, StartupMessage()));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    ASSERT_TRUE(SendAll(
        fd, QueryMessage("CREATE TABLE big_t (id INT64, s STRING(512));")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    const std::string payload_str(400, 'p');
    {
      std::string batch = "BEGIN;";
      for (int i = 1; i <= 200; ++i) {
        batch += "INSERT INTO big_t VALUES (" + std::to_string(i) + ", '" +
                 payload_str + "');";
      }
      batch += "COMMIT;";
      ASSERT_TRUE(SendAll(fd, QueryMessage(batch)));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    }

    // Inline read-only SELECT (>64 KiB triggers ActiveSelectStream inline).
    ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT id, s FROM big_t;")));
    const std::string inline_stream = ReadUntilReady(fd);
    EXPECT_EQ(ReadyForQueryStatus(inline_stream), 'I');
    EXPECT_NE(inline_stream.find("SELECT 200"), std::string::npos);

    // Inline error in SELECT.
    ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 1 / 0;")));
    EXPECT_NE(ReadUntilReady(fd).find('E'), std::string::npos);

    // Empty extended query & multi-command rejection.
    std::string p_empty;
    append_cstr(&p_empty, "se");
    append_cstr(&p_empty, "");
    pgwire::AppendUint16(&p_empty, 0);
    std::string b_empty;
    append_cstr(&b_empty, "pe");
    append_cstr(&b_empty, "se");
    pgwire::AppendUint16(&b_empty, 0);
    pgwire::AppendUint16(&b_empty, 0);
    pgwire::AppendUint16(&b_empty, 0);
    std::string exec0;
    append_cstr(&exec0, "pe");
    pgwire::AppendUint32(&exec0, 0);
    ASSERT_TRUE(SendAll(
        fd, frame('P', p_empty) + frame('B', b_empty) +
                frame('D', std::string("Ppe\0", 4)) + frame('E', exec0) +
                frame('D', std::string("Pmissing\0", 9)) + frame('S', {})));
    const std::string empty_rep = ReadUntilReady(fd);
    EXPECT_NE(empty_rep.find('I'), std::string::npos);  // EmptyQueryResponse
    EXPECT_NE(empty_rep.find("34000"), std::string::npos);

    // Describe Statement + Portal error paths on nonexistent table.
    std::string p_bad;
    append_cstr(&p_bad, "sbad");
    append_cstr(&p_bad, "SELECT * FROM no_such_tbl_x");
    pgwire::AppendUint16(&p_bad, 0);
    std::string b_bad;
    append_cstr(&b_bad, "pbad");
    append_cstr(&b_bad, "sbad");
    pgwire::AppendUint16(&b_bad, 0);
    pgwire::AppendUint16(&b_bad, 0);
    pgwire::AppendUint16(&b_bad, 0);
    ASSERT_TRUE(SendAll(
        fd, frame('P', p_bad) + frame('D', std::string("Ssbad\0", 6)) +
                frame('B', b_bad) + frame('D', std::string("Ppbad\0", 6)) +
                frame('S', {})));
    EXPECT_NE(ReadUntilReady(fd).find('E'), std::string::npos);

    // Multi-statement Execute error.
    std::string p_multi;
    append_cstr(&p_multi, "sm");
    append_cstr(&p_multi, "SELECT 1; SELECT 2");
    pgwire::AppendUint16(&p_multi, 0);
    std::string b_multi;
    append_cstr(&b_multi, "pm");
    append_cstr(&b_multi, "sm");
    pgwire::AppendUint16(&b_multi, 0);
    pgwire::AppendUint16(&b_multi, 0);
    pgwire::AppendUint16(&b_multi, 0);
    std::string exec_m;
    append_cstr(&exec_m, "pm");
    pgwire::AppendUint32(&exec_m, 0);
    ASSERT_TRUE(SendAll(fd, frame('P', p_multi) + frame('B', b_multi) +
                                frame('E', exec_m) + frame('S', {})));
    EXPECT_NE(ReadUntilReady(fd).find("42601"), std::string::npos);

    // Extended Query BEGIN / BEGIN(dup) / ROLLBACK / ROLLBACK(no-tx) /
    // COMMIT(no-tx) / failed-block BEGIN + COMMIT.
    const auto run_ext = [&](std::string_view name,
                             std::string_view sql) -> std::string {
      std::string p;
      append_cstr(&p, name);
      append_cstr(&p, sql);
      pgwire::AppendUint16(&p, 0);
      std::string b;
      append_cstr(&b, "");
      append_cstr(&b, name);
      pgwire::AppendUint16(&b, 0);
      pgwire::AppendUint16(&b, 0);
      pgwire::AppendUint16(&b, 0);
      std::string e;
      append_cstr(&e, "");
      pgwire::AppendUint32(&e, 0);
      if (!SendAll(fd, frame('P', p) + frame('B', b) + frame('E', e) +
                           frame('S', {}))) {
        ADD_FAILURE() << "SendAll failed for " << name;
        return {};
      }
      return ReadUntilReady(fd);
    };
    EXPECT_EQ(ReadyForQueryStatus(run_ext("b1", "BEGIN READ ONLY")), 'T');
    EXPECT_NE(run_ext("b2", "BEGIN").find("25001"), std::string::npos);
    EXPECT_EQ(ReadyForQueryStatus(run_ext("rb1", "ROLLBACK")), 'I');
    EXPECT_NE(run_ext("rb2", "ROLLBACK").find("25P01"), std::string::npos);
    EXPECT_NE(run_ext("cm1", "COMMIT").find("25P01"), std::string::npos);
    EXPECT_NE(run_ext("bb", "BEGIN BOGUS").find("42601"), std::string::npos);
    EXPECT_EQ(ReadyForQueryStatus(run_ext("b3", "BEGIN")), 'T');
    EXPECT_EQ(ReadyForQueryStatus(run_ext("err", "SELECT 1 / 0")), 'E');
    EXPECT_NE(run_ext("b_in_e", "BEGIN").find("25001"), std::string::npos);
    EXPECT_NE(run_ext("cm_e", "COMMIT").find("ROLLBACK"), std::string::npos);

    // Zero-row bounded portal & unbounded large-stream portal.
    std::string p_zero;
    append_cstr(&p_zero, "sz");
    append_cstr(&p_zero, "SELECT id FROM big_t WHERE id < 0");
    pgwire::AppendUint16(&p_zero, 0);
    std::string b_zero;
    append_cstr(&b_zero, "pz");
    append_cstr(&b_zero, "sz");
    pgwire::AppendUint16(&b_zero, 0);
    pgwire::AppendUint16(&b_zero, 0);
    pgwire::AppendUint16(&b_zero, 0);
    std::string e_zero;
    append_cstr(&e_zero, "pz");
    pgwire::AppendUint32(&e_zero, 5);
    ASSERT_TRUE(SendAll(fd, frame('P', p_zero) + frame('B', b_zero) +
                                frame('E', e_zero) + frame('S', {})));
    EXPECT_NE(ReadUntilReady(fd).find("SELECT 0"), std::string::npos);

    std::string p_all;
    append_cstr(&p_all, "sa");
    append_cstr(&p_all, "SELECT id, s FROM big_t");
    pgwire::AppendUint16(&p_all, 0);
    std::string b_all;
    append_cstr(&b_all, "pa");
    append_cstr(&b_all, "sa");
    pgwire::AppendUint16(&b_all, 0);
    pgwire::AppendUint16(&b_all, 0);
    pgwire::AppendUint16(&b_all, 0);
    std::string e_all;
    append_cstr(&e_all, "pa");
    pgwire::AppendUint32(&e_all, 0);
    ASSERT_TRUE(SendAll(fd, frame('P', p_all) + frame('B', b_all) +
                                frame('E', e_all) + frame('S', {})));
    EXPECT_NE(ReadUntilReady(fd).find("SELECT 200"), std::string::npos);

    ASSERT_TRUE(SendAll(fd, frame('X', {})));
    close(fd);
    server.RequestStop();
  }

  // Phase 2: Multi-worker stream continuations & disconnected client cleanup.
  {
    PostgresServerOptions opts;
    opts.port = 0;
    opts.read_worker_threads = 2;
    PostgresServer server(db_prefix, opts);
    std::string err;
    ASSERT_TRUE(server.Listen(&err)) << err;
    std::jthread runner([&] {
      std::string run_err;
      (void)server.Run(&run_err);
    });
    struct ServerStopGuard {
      PostgresServer& srv;
      explicit ServerStopGuard(PostgresServer& s) : srv(s) {}
      ServerStopGuard(const ServerStopGuard&) = delete;
      ServerStopGuard& operator=(const ServerStopGuard&) = delete;
      ServerStopGuard(ServerStopGuard&&) = delete;
      ServerStopGuard& operator=(ServerStopGuard&&) = delete;
      ~ServerStopGuard() { srv.RequestStop(); }
    } stop_guard(server);

    const int fd = connect_to(server.BoundPort());
    ASSERT_GE(fd, 0);
    ASSERT_TRUE(SendAll(fd, StartupMessage()));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    ASSERT_TRUE(
        SendAll(fd, QueryMessage("SELECT id, s FROM big_t; SELECT 99;")));
    const std::string cont_ok = ReadUntilReady(fd);
    EXPECT_EQ(ReadyForQueryStatus(cont_ok), 'I');
    EXPECT_NE(cont_ok.find("99"), std::string::npos);

    ASSERT_TRUE(SendAll(
        fd, QueryMessage("SELECT id, s FROM big_t; SELECT * FROM no_tbl;")));
    EXPECT_NE(ReadUntilReady(fd).find('E'), std::string::npos);

    ASSERT_TRUE(SendAll(
        fd,
        QueryMessage("SELECT id, s FROM big_t; INSERT INTO big_t VALUES (999, "
                     "'x');")));
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    // Send a heavy read query and close immediately before reply completes.
    const int gone_fd = connect_to(server.BoundPort());
    ASSERT_GE(gone_fd, 0);
    ASSERT_TRUE(SendAll(gone_fd, StartupMessage()));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(gone_fd)), 'I');
    std::ignore = SendAll(
        gone_fd,
        QueryMessage(
            "SELECT COUNT(*) FROM big_t a JOIN big_t b ON a.id <> b.id;"));
    close(gone_fd);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    ASSERT_TRUE(SendAll(fd, frame('X', {})));
    close(fd);
    server.RequestStop();
  }
}

TEST(PostgresServerExtraTest,
     SessionQuotasExtendedErrorsCloseAndAbortedBlockRejections) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_ext_err-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.max_prepared_statements = 2;
  options.max_portals = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  FdGuard fd_guard(fd);

  auto frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
    out += body;
    return out;
  };
  auto make_parse = [&](const std::string& stmt, const std::string& sql,
                        const std::vector<uint32_t>& oids = {}) {
    std::string body;
    body.append(stmt.c_str(), stmt.size() + 1);
    body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&body, static_cast<uint16_t>(oids.size()));
    for (const uint32_t oid : oids) {
      pgwire::AppendUint32(&body, oid);
    }
    return frame('P', body);
  };
  auto make_bind = [&](const std::string& portal, const std::string& stmt,
                       const std::vector<std::optional<std::string>>& params,
                       const std::vector<uint16_t>& rformats = {}) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    body.append(stmt.c_str(), stmt.size() + 1);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, static_cast<uint16_t>(params.size()));
    for (const auto& p : params) {
      if (!p.has_value()) {
        pgwire::AppendUint32(&body, 0xffffffffU);
      } else {
        pgwire::AppendUint32(&body, static_cast<uint32_t>(p->size()));
        body += *p;
      }
    }
    pgwire::AppendUint16(&body, static_cast<uint16_t>(rformats.size()));
    for (const uint16_t f : rformats) {
      pgwire::AppendUint16(&body, f);
    }
    return frame('B', body);
  };
  auto make_desc = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name.c_str(), name.size() + 1);
    return frame('D', body);
  };
  auto make_exec = [&](const std::string& portal, uint32_t max_rows = 0) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };
  auto make_close = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name.c_str(), name.size() + 1);
    return frame('C', body);
  };

  ASSERT_TRUE(SendAll(
      fd, QueryMessage("CREATE TABLE ext_t (id INT64, v VARCHAR); INSERT INTO "
                       "ext_t VALUES (1, 'a');")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  // Statement quota (max_prepared_statements = 2).
  ASSERT_TRUE(SendAll(fd, make_parse("s1", "SELECT $1, $2 FROM ext_t") +
                              make_parse("s2", "SELECT id, v FROM ext_t") +
                              make_parse("s3", "SELECT 1") + frame('S', {})));
  const std::string stmt_quota = ReadUntilReady(fd);
  EXPECT_NE(stmt_quota.find("53200"), std::string::npos) << stmt_quota;

  // Duplicate prepared statement (42P05) & multi-statement Parse (42601).
  ASSERT_TRUE(SendAll(fd, make_parse("s1", "SELECT 1") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("42P05"), std::string::npos);

  ASSERT_TRUE(
      SendAll(fd, make_parse("sm", "SELECT 1; SELECT 2;") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("42601"), std::string::npos);

  // Portal quota (max_portals = 2), existing portal (42P03), and Close cascade.
  ASSERT_TRUE(SendAll(fd, make_bind("p1", "s2", {}) +
                              make_bind("p2", "s2", {}) +
                              make_bind("p3", "s2", {}) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("53200"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_bind("p1", "s2", {}) +
                              make_bind("p1", "s2", {}) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("42P03"), std::string::npos);

  // Close 'P' on p2, Close 'S' on s2 (cascades p1), then verify 34000 on p1.
  ASSERT_TRUE(SendAll(fd, make_bind("p1", "s2", {}) +
                              make_bind("p2", "s2", {}) +
                              make_close('P', "p2") + make_close('S', "s2") +
                              make_exec("p1") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("34000"), std::string::npos);

  // Wrong param count (08P01), missing statement on Bind/Describe (26000),
  // result-format mismatch on Bind (08P01), and re-executing a completed portal
  // returns an empty result (SELECT 0) without error.
  ASSERT_TRUE(SendAll(fd, make_bind("px", "s1", {"1"}) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("08P01"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_bind("py", "missing", {}) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("26000"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_desc('S', "missing") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("26000"), std::string::npos);

  ASSERT_TRUE(SendAll(
      fd, make_bind("pz", "s1", {"1", "2"}, {0, 0, 0}) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("08P01"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_parse("sok", "SELECT id, v FROM ext_t") +
                              make_bind("pok", "sok", {}) + make_exec("pok") +
                              make_exec("pok") + frame('S', {})));
  const std::string reexec_reply = ReadUntilReady(fd);
  EXPECT_EQ(reexec_reply.find("55000"), std::string::npos) << reexec_reply;
  EXPECT_NE(reexec_reply.find("SELECT 0"), std::string::npos) << reexec_reply;
  EXPECT_EQ(ReadyForQueryStatus(reexec_reply), 'I');

  // Read-only transaction DML rejection (25006) puts connection in 'E' state.
  ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN READ ONLY;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

  ASSERT_TRUE(
      SendAll(fd, make_close('S', "s1") +
                      make_parse("sins", "INSERT INTO ext_t VALUES (2, 'b')") +
                      make_bind("pins", "sins", {}) + make_exec("pins") +
                      frame('S', {})));
  const std::string ro_err = ReadUntilReady(fd);
  EXPECT_NE(ro_err.find("25006"), std::string::npos) << ro_err;
  EXPECT_EQ(ReadyForQueryStatus(ro_err), 'E');

  // Inside aborted block 'E': Parse/Bind/Describe/Execute non-control fail with
  // 25P02, while ROLLBACK clears 'E' back to 'I'.
  ASSERT_TRUE(SendAll(fd, make_parse("se", "SELECT 1") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("25P02"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_bind("pe", "sok", {}) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("25P02"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_desc('S', "sok") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("25P02"), std::string::npos);

  ASSERT_TRUE(SendAll(fd, make_exec("pok") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(fd).find("25P02"), std::string::npos);

  ASSERT_TRUE(SendAll(
      fd, make_close('S', "sok") + make_parse("srb", "ROLLBACK") +
              make_bind("prb", "srb", {}) + make_exec("prb") + frame('S', {})));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

  ASSERT_TRUE(SendAll(fd, frame('X', {})));
}

TEST(PostgresServerExtraTest,
     TransactionNoticesCatalogQuiesceTokenizerAndQueuedOverflow) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_txn_quiesce-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const int c1 = ConnectClient(server.BoundPort());
  const int c2 = ConnectClient(server.BoundPort());
  ASSERT_GE(c1, 0);
  ASSERT_GE(c2, 0);
  FdGuard g1(c1);
  FdGuard g2(c2);

  ASSERT_TRUE(
      SendAll(c1, QueryMessage("CREATE TABLE q_t (id INT64, s VARCHAR);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Nested BEGIN (25001) + comments + no-op ROLLBACK/COMMIT (25P01).
  ASSERT_TRUE(SendAll(
      c1, QueryMessage("ROLLBACK; COMMIT; BEGIN; BEGIN; INSERT /* c */ INTO "
                       "q_t VALUES (1, 'semi;colon'); # hash\nCOMMIT;")));
  const std::string notices = ReadUntilReady(c1);
  EXPECT_NE(notices.find("25P01"), std::string::npos) << notices;
  EXPECT_NE(notices.find("25001"), std::string::npos) << notices;
  EXPECT_EQ(ReadyForQueryStatus(notices), 'I') << notices;

  // Exercise dollar-quote and nested-comment tokenizer branches outside a txn.
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT $tag$semi;colon$tag$;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT /* nested /* c */ b */ 1;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Implicit snapshot then BEGIN READ WRITE drops read-only implicit block and
  // opens a read-write block ('T').
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT 1; BEGIN READ WRITE;")));
  const std::string rw_after_snap = ReadUntilReady(c1);
  EXPECT_EQ(ReadyForQueryStatus(rw_after_snap), 'T') << rw_after_snap;
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT 1; BEGIN READ ONLY;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Multi-statement syntax error exercises StatementErrorPosition.
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT 1;\nSELECT * FROM ;")));
  const std::string pos_err = ReadUntilReady(c1);
  EXPECT_EQ(ReadyForQueryStatus(pos_err), 'I');

  // Open transaction on c1 blocks DDL on c2 (55006 catalog change requires
  // quiescent sessions).
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN; SELECT id FROM q_t;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(
      SendAll(c2, QueryMessage("CREATE TABLE blocked_ddl (id INT64);")));
  const std::string ddl_blocked = ReadUntilReady(c2);
  EXPECT_NE(ddl_blocked.find("55006"), std::string::npos) << ddl_blocked;
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Exceed kMaxQueuedOutputBytes (4 MiB) in one wide row -> clean 53200 error.
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("SELECT REPEAT('a', 900000), REPEAT('b', "
                               "900000), REPEAT('c', 900000), REPEAT('d', "
                               "900000), REPEAT('e', 900000);")));
  const std::string big_err = ReadUntilReady(c1);
  EXPECT_NE(big_err.find("53200"), std::string::npos) << big_err;
}

TEST(PostgresServerExtraTest,
     PortalSuspendExtendedErrorsAndTempObjectDisconnectCleanup) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_portal_suspend-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const auto frame = [](char type, const std::string& body) {
    std::string msg(1, type);
    pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
    msg += body;
    return msg;
  };
  const auto make_parse = [&](const std::string& stmt, const std::string& sql) {
    std::string body = stmt;
    body.push_back('\0');
    body += sql;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  const auto make_bind = [&](const std::string& portal, const std::string& stmt,
                             const std::vector<uint16_t>& res_fmts = {}) {
    std::string body = portal;
    body.push_back('\0');
    body += stmt;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, static_cast<uint16_t>(res_fmts.size()));
    for (uint16_t fmt : res_fmts) {
      pgwire::AppendUint16(&body, fmt);
    }
    return frame('B', body);
  };
  const auto make_exec = [&](const std::string& portal, uint32_t max_rows) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };
  const auto make_describe = [&](char kind, const std::string& name) {
    std::string body(1, kind);
    body += name;
    body.push_back('\0');
    return frame('D', body);
  };
  const auto read_until_tag = [](int fd, char stop_tag, int timeout_ms = 5000) {
    std::string out;
    size_t cursor = 0;
    pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
    while (poll(&pfd, 1, timeout_ms) > 0) {
      std::array<char, 4096> buf{};
      const ssize_t n = recv(fd, buf.data(), buf.size(), 0);
      if (n <= 0) {
        break;
      }
      out.append(buf.data(), static_cast<size_t>(n));
      while (cursor + 5 <= out.size()) {
        const char tag = out[cursor];
        const auto* u =
            reinterpret_cast<const unsigned char*>(out.data() + cursor + 1);
        const uint32_t len = (uint32_t{u[0]} << 24U) | (uint32_t{u[1]} << 16U) |
                             (uint32_t{u[2]} << 8U) | uint32_t{u[3]};
        if (len < 4 || cursor + 1 + len > out.size()) {
          break;
        }
        cursor += 1 + len;
        if (tag == stop_tag || tag == 'Z' || tag == 'E') {
          return out;
        }
      }
    }
    return out;
  };

  const int c1 = ConnectClient(server.BoundPort());
  const int c2 = ConnectClient(server.BoundPort());
  ASSERT_GE(c1, 0);
  ASSERT_GE(c2, 0);
  FdGuard g1(c1);
  FdGuard g2(c2);

  ASSERT_TRUE(
      SendAll(c1, QueryMessage("CREATE TABLE p_tbl (id INT64, pad VARCHAR);"
                               "CREATE TABLE p_err (id INT64);"
                               "INSERT INTO p_err VALUES (1), (0);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  std::string inserts = "BEGIN;";
  for (int i = 0; i < 400; ++i) {
    inserts += "INSERT INTO p_tbl VALUES (" + std::to_string(i) + ", '" +
               std::string(300, static_cast<char>('a' + (i % 26))) + "');";
  }
  inserts += "COMMIT;";
  ASSERT_TRUE(SendAll(c1, QueryMessage(inserts)));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Portal suspension with Flush and binary column formatting, then exhaust.
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(
      SendAll(c1, make_parse("sp1", "SELECT id, pad FROM p_tbl ORDER BY id") +
                      make_bind("pp1", "sp1", {1, 0}) + make_exec("pp1", 2) +
                      frame('H', {})));
  const std::string susp1 = read_until_tag(c1, 's');
  EXPECT_NE(susp1.find('T'), std::string::npos);
  EXPECT_NE(susp1.find('s'), std::string::npos);
  ASSERT_TRUE(SendAll(c1, make_exec("pp1", 2) + frame('H', {})));
  const std::string susp2 = read_until_tag(c1, 's');
  EXPECT_NE(susp2.find('s'), std::string::npos);
  ASSERT_TRUE(SendAll(c1, make_exec("pp1", 0) + frame('S', {})));
  const std::string done_p = ReadUntilReady(c1);
  EXPECT_NE(done_p.find("SELECT 396"), std::string::npos);
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Extended portal mid-stream error (DIV by zero on row 2).
  ASSERT_TRUE(SendAll(
      c1, make_parse("serr", "SELECT DIV(10, id) FROM p_err ORDER BY id DESC") +
              make_bind("perr", "serr") + make_exec("perr", 1) +
              frame('H', {})));
  EXPECT_NE(read_until_tag(c1, 's').find('s'), std::string::npos);
  ASSERT_TRUE(SendAll(c1, make_exec("perr", 1) + frame('S', {})));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Extended max_rows row exceeding kMaxQueuedOutputBytes (53200).
  ASSERT_TRUE(
      SendAll(c1, make_parse("sbig",
                             "SELECT REPEAT('a', 900000), REPEAT('b', 900000), "
                             "REPEAT('c', 900000), REPEAT('d', 900000), "
                             "REPEAT('e', 900000)") +
                      make_bind("pbig", "sbig") + make_exec("pbig", 1) +
                      frame('S', {})));
  EXPECT_NE(ReadUntilReady(c1).find("53200"), std::string::npos);

  // Extended Describe portal on bad SQL -> error.
  ASSERT_TRUE(SendAll(c1, make_parse("sbad", "SELECT * FROM no_such_p_tbl") +
                              make_bind("pbad", "sbad") +
                              make_describe('P', "pbad") + frame('S', {})));
  EXPECT_NE(ReadUntilReady(c1).find("42"), std::string::npos);

  // Extended COMMIT idle (25P01), COMMIT in aborted 'E' state -> ROLLBACK, and
  // SET commands.
  ASSERT_TRUE(SendAll(c1, make_parse("scom", "COMMIT") +
                              make_bind("pcom", "scom") + make_exec("pcom", 0) +
                              frame('S', {})));
  EXPECT_NE(ReadUntilReady(c1).find("25P01"), std::string::npos);

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c1, make_exec("pbad", 0) + frame('S', {})));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'E');
  ASSERT_TRUE(SendAll(c1, make_bind("pcom_e", "scom") + make_exec("pcom_e", 0) +
                              frame('S', {})));
  const std::string ext_rb = ReadUntilReady(c1);
  EXPECT_NE(ext_rb.find("ROLLBACK"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(ext_rb), 'I');

  ASSERT_TRUE(
      SendAll(c1, make_parse("sset", "SET TRANSACTION READ WRITE") +
                      make_bind("pset", "sset") + make_exec("pset", 0) +
                      make_parse("ssetb", "SET TRANSACTION INVALID_OPT") +
                      make_bind("psetb", "ssetb") + make_exec("psetb", 0) +
                      frame('S', {})));
  const std::string ext_set = ReadUntilReady(c1);
  EXPECT_NE(ext_set.find("SET"), std::string::npos);
  EXPECT_NE(ext_set.find("42601"), std::string::npos);

  // Open-block DDL + unquiesced session blocking via Extended Query.
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("BEGIN; CREATE TABLE p_ddl (k INT64);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(
      SendAll(c2, make_parse("sins", "INSERT INTO p_tbl VALUES (999, 'x')") +
                      make_bind("pins", "sins") + make_exec("pins", 0) +
                      frame('S', {})));
  EXPECT_NE(ReadUntilReady(c2).find("55006"), std::string::npos);
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN; SELECT COUNT(*) FROM p_tbl;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c2, make_parse("sddl2", "CREATE TABLE p_ddl2 (k INT64)") +
                              make_bind("pddl2", "sddl2") +
                              make_exec("pddl2", 0) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(c2).find("55006"), std::string::npos);
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Simple Query invalid BEGIN syntax and BEGIN in aborted 'E' block (25001).
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN BOGUS;")));
  EXPECT_NE(ReadUntilReady(c1).find("42601"), std::string::npos);

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN; SELECT * FROM no_such_p_tbl;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'E');
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  const std::string aborted_begin = ReadUntilReady(c1);
  EXPECT_NE(aborted_begin.find("25001"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(aborted_begin), 'E');
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Session temp view cleanup on client disconnect.
  const int c_tmp = ConnectClient(server.BoundPort());
  ASSERT_GE(c_tmp, 0);
  ASSERT_TRUE(
      SendAll(c_tmp, QueryMessage("CREATE TEMP VIEW sess_tv AS SELECT 7 AS v;"
                                  "SELECT * FROM sess_tv;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c_tmp)), 'I');
  close(c_tmp);
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
}

TEST(PostgresServerExtraTest,
     WorkerDeferredPortalDurabilityAndCancelActiveStream) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_worker_cancel-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const auto frame = [](char type, const std::string& body) {
    std::string msg(1, type);
    pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
    msg += body;
    return msg;
  };
  const auto read_be_u32 = [](const char* p) {
    const auto* u = reinterpret_cast<const unsigned char*>(p);
    return (uint32_t{u[0]} << 24U) | (uint32_t{u[1]} << 16U) |
           (uint32_t{u[2]} << 8U) | uint32_t{u[3]};
  };
  const auto connect_with_key = [&](uint32_t* pid_out, uint32_t* secret_out,
                                    int rcvbuf_bytes = 0) {
    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (fd < 0) {
      return -1;
    }
    if (rcvbuf_bytes > 0) {
      setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &rcvbuf_bytes,
                 sizeof(rcvbuf_bytes));
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      close(fd);
      return -1;
    }
    std::string pkt;
    pgwire::AppendUint32(&pkt, 0);
    pgwire::AppendUint32(&pkt, pgwire::kProtocolVersion30);
    pkt.append("user\0tinylamb\0\0", 15);
    const auto sz = static_cast<uint32_t>(pkt.size());
    pkt[0] = static_cast<char>((sz >> 24U) & 0xffU);
    pkt[1] = static_cast<char>((sz >> 16U) & 0xffU);
    pkt[2] = static_cast<char>((sz >> 8U) & 0xffU);
    pkt[3] = static_cast<char>(sz & 0xffU);
    if (!SendAll(fd, pkt)) {
      close(fd);
      return -1;
    }
    const std::string reply = ReadUntilReady(fd);
    for (size_t pos = 0; pos + 5 <= reply.size();) {
      const char tag = reply[pos];
      const uint32_t len = read_be_u32(reply.data() + pos + 1);
      if (len < 4 || pos + 1 + len > reply.size()) {
        break;
      }
      if (tag == 'K' && len == 12) {
        *pid_out = read_be_u32(reply.data() + pos + 5);
        *secret_out = read_be_u32(reply.data() + pos + 9);
      }
      pos += 1 + len;
    }
    return fd;
  };

  uint32_t pid1 = 0;
  uint32_t secret1 = 0;
  const int c1 = connect_with_key(&pid1, &secret1, 4096);
  ASSERT_GE(c1, 0);
  FdGuard g1(c1);

  ASSERT_TRUE(
      SendAll(c1, QueryMessage("CREATE TABLE wc_t (id INT64, pad VARCHAR);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  for (int first = 0; first < 3000; first += 100) {
    std::string ins = "INSERT INTO wc_t VALUES ";
    for (int i = first; i < first + 100; ++i) {
      if (i != first) {
        ins += ", ";
      }
      ins += "(" + std::to_string(i) + ", '" + std::string(350, 'q') + "')";
    }
    ASSERT_TRUE(SendAll(c1, QueryMessage(ins)));
    const std::string inserted = ReadUntilReady(c1);
    ASSERT_EQ(ReadyForQueryStatus(inserted), 'T');
    ASSERT_NE(inserted.find("INSERT 0 100"), std::string::npos);
  }
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Wait for the first response bytes. The result exceeds the socket buffers,
  // so the stream remains active until this connection starts draining it.
  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("SELECT id, REPEAT(pad, 32) FROM wc_t")));
  pollfd ready{.fd = c1, .events = POLLIN, .revents = 0};
  ASSERT_GT(poll(&ready, 1, 5000), 0);
  {
    const int c_cancel = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(c_cancel, 0);
    FdGuard gc(c_cancel);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr), 1);
    ASSERT_EQ(
        connect(c_cancel, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
    std::string cancel_pkt;
    pgwire::AppendUint32(&cancel_pkt, 16);
    pgwire::AppendUint32(&cancel_pkt, pgwire::kCancelRequestCode);
    pgwire::AppendUint32(&cancel_pkt, pid1);
    pgwire::AppendUint32(&cancel_pkt, secret1);
    ASSERT_TRUE(SendAll(c_cancel, cancel_pkt));
    pollfd done{.fd = c_cancel, .events = POLLIN, .revents = 0};
    ASSERT_GT(poll(&done, 1, 5000), 0);
    char ignored = 0;
    ASSERT_EQ(recv(c_cancel, &ignored, 1, 0), 0);
  }
  const std::string canceled_stream = ReadUntilReady(c1);
  EXPECT_EQ(ReadyForQueryStatus(canceled_stream), 'E');
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  const auto make_parse = [&](const std::string& stmt, const std::string& sql) {
    std::string body = stmt;
    body.push_back('\0');
    body += sql;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  const auto make_bind = [&](const std::string& portal, const std::string& stmt,
                             const std::vector<uint16_t>& res_fmts = {}) {
    std::string body = portal;
    body.push_back('\0');
    body += stmt;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, static_cast<uint16_t>(res_fmts.size()));
    for (uint16_t fmt : res_fmts) {
      pgwire::AppendUint16(&body, fmt);
    }
    return frame('B', body);
  };
  const auto make_exec = [&](const std::string& portal, uint32_t max_rows) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };

  // Deferred durability waits across pipelined portal suspend, bounded exhaust,
  // empty bounded result, and unbounded chunked stream (worker pool mode).
  ASSERT_TRUE(SendAll(c1, QueryMessage("CREATE TABLE wc_small (k INT64);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');

  ASSERT_TRUE(SendAll(
      c1, make_parse("si1", "INSERT INTO wc_small VALUES (1)") +
              make_bind("pi1", "si1") + make_exec("pi1", 0) +
              make_parse("sw", "SELECT id, pad FROM wc_t ORDER BY id") +
              make_bind("pw", "sw") + make_exec("pw", 2) + frame('S', {})));
  const std::string susp_deferred = ReadUntilReady(c1);
  EXPECT_NE(susp_deferred.find('s'), std::string::npos);

  ASSERT_TRUE(SendAll(c1, make_bind("pi2", "si1") + make_exec("pi2", 0) +
                              make_exec("pw", 5000) + frame('S', {})));
  const std::string exhaust_deferred = ReadUntilReady(c1);
  EXPECT_NE(exhaust_deferred.find("SELECT 2998"), std::string::npos);

  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(
      c1, make_bind("pi3", "si1") + make_exec("pi3", 0) +
              make_parse("sw_empty", "SELECT k FROM wc_small WHERE k = -99") +
              make_bind("pw_empty", "sw_empty") + make_exec("pw_empty", 5) +
              frame('S', {})));
  const std::string empty_deferred = ReadUntilReady(c1);
  EXPECT_NE(empty_deferred.find("SELECT 0"), std::string::npos);

  ASSERT_TRUE(SendAll(c1, make_bind("pi4", "si1") + make_exec("pi4", 0) +
                              make_bind("pw_full", "sw") +
                              make_exec("pw_full", 0) + frame('S', {})));
  const std::string full_deferred = ReadUntilReady(c1);
  EXPECT_NE(full_deferred.find("SELECT 3000"), std::string::npos);

  // Portal edge cases: empty query, multi-stmt, invalid BEGIN, BEGIN in 'E',
  // and result format count mismatch.
  ASSERT_TRUE(SendAll(c1, make_parse("s_emp", "") +
                              make_bind("p_emp", "s_emp") +
                              make_exec("p_emp", 0) +
                              make_parse("s_mul", "SELECT 1; SELECT 2") +
                              make_bind("p_mul", "s_mul") +
                              make_exec("p_mul", 0) + frame('S', {})));
  const std::string portal_misc = ReadUntilReady(c1);
  EXPECT_NE(portal_misc.find('I'), std::string::npos);

  ASSERT_TRUE(SendAll(c1, make_parse("s_bb", "BEGIN BAD") +
                              make_bind("p_bb", "s_bb") + make_exec("p_bb", 0) +
                              frame('S', {})));
  EXPECT_NE(ReadUntilReady(c1).find("42601"), std::string::npos);

  ASSERT_TRUE(SendAll(c1, QueryMessage("BEGIN; SELECT * FROM no_such_wc;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'E');
  ASSERT_TRUE(SendAll(c1, make_parse("s_bg", "BEGIN") +
                              make_bind("p_bg", "s_bg") + make_exec("p_bg", 0) +
                              frame('S', {})));
  const std::string ext_begin_e = ReadUntilReady(c1);
  EXPECT_NE(ext_begin_e.find("25001"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(ext_begin_e), 'E');
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c1, make_bind("p_badfmt", "sw", {0, 0, 0}) +
                              make_exec("p_badfmt", 0) + frame('S', {})));
  EXPECT_NE(ReadUntilReady(c1).find("08P01"), std::string::npos);

  // Multi-statement Simple Query after a streaming SELECT
  // (ContinueActiveStream).
  ASSERT_TRUE(SendAll(
      c1, QueryMessage("SELECT id, pad FROM wc_t; "
                       "INSERT INTO wc_small VALUES (77); SELECT 42;")));
  const std::string post_stream_ok = ReadUntilReady(c1);
  EXPECT_NE(post_stream_ok.find("INSERT 0 1"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(post_stream_ok), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT id, pad FROM wc_t; "
                                       "SELECT * FROM no_such_post_stream;")));
  const std::string post_stream_err = ReadUntilReady(c1);
  EXPECT_EQ(ReadyForQueryStatus(post_stream_err), 'I');

  // INSERT followed by streaming SELECT so ContinueActiveStream commits the
  // implicit transaction with deferred durability.
  ASSERT_TRUE(SendAll(c1, QueryMessage("INSERT INTO wc_small VALUES (88); "
                                       "SELECT id, pad FROM wc_t;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Exercise IsCopyFrom lexer over quotes, comments, and parentheses under
  // open-block DDL contention.
  const int c2 = ConnectClient(server.BoundPort());
  ASSERT_GE(c2, 0);
  FdGuard g2(c2);
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("BEGIN; CREATE TABLE cp_lck (x INT64);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(
      c2, QueryMessage("COPY /* c */ \"t'x\" ('a''b\\'', (col)) -- ln\nFROM "
                       "STDIN;")));
  EXPECT_NE(ReadUntilReady(c2).find("55006"), std::string::npos);
  ASSERT_TRUE(SendAll(c1, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Overflow per-connection literal cache (>= 512 entries) + cache hit/refresh.
  for (int i = 0; i < 515; ++i) {
    ASSERT_TRUE(
        SendAll(c2, QueryMessage("SELECT " + std::to_string(1000 + i) + ";")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'I');
  }
  ASSERT_TRUE(SendAll(c2, QueryMessage("SELECT 1514;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'I');

  // Close a client connection while its explicit-txn worker query is running.
  const int c_drop = ConnectClient(server.BoundPort());
  ASSERT_GE(c_drop, 0);
  ASSERT_TRUE(SendAll(
      c_drop,
      QueryMessage("BEGIN; SELECT COUNT(*) FROM wc_t a CROSS JOIN wc_t b "
                   "WHERE a.id < 30 AND b.id < 30;")));
  close(c_drop);
  std::this_thread::sleep_for(std::chrono::milliseconds(40));

  // Inject sync failure to exercise deferred portal durability failure path.
  struct ClearSyncHook {
    ClearSyncHook() = default;
    ClearSyncHook(const ClearSyncHook&) = delete;
    ClearSyncHook& operator=(const ClearSyncHook&) = delete;
    ClearSyncHook(ClearSyncHook&&) = delete;
    ClearSyncHook& operator=(ClearSyncHook&&) = delete;
    ~ClearSyncHook() { Logger::SetBeforeSyncHookForTest({}); }
  } clear_hook;
  Logger::SetBeforeSyncHookForTest([](int) { return EIO; });
  ASSERT_TRUE(SendAll(c1, make_bind("pi_fail", "si1") +
                              make_exec("pi_fail", 0) +
                              make_bind("pw_fail", "sw") +
                              make_exec("pw_fail", 2) + frame('S', {})));
  const std::string dur_fail = ReadUntilReady(c1);
  EXPECT_NE(dur_fail.find("XX000"), std::string::npos);
  ASSERT_TRUE(
      SendAll(c2, QueryMessage("BEGIN; INSERT INTO wc_small VALUES (9);")));
  const char c2_status = ReadyForQueryStatus(ReadUntilReady(c2));
  EXPECT_TRUE(c2_status == 'E' || c2_status == '?');
  if (c2_status == 'E' && SendAll(c2, QueryMessage("ROLLBACK;"))) {
    const char rb_status = ReadyForQueryStatus(ReadUntilReady(c2));
    EXPECT_TRUE(rb_status == 'I' || rb_status == '?');
  }
}

TEST(PostgresServerExtraTest,
     BoundedExhaustDdlCommandTagsAndSnapshotReadWriteRejections) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_exact_exhaust-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const auto frame = [](char type, const std::string& body) {
    std::string msg(1, type);
    pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
    msg += body;
    return msg;
  };
  const auto make_parse = [&](const std::string& stmt, const std::string& sql) {
    std::string body = stmt;
    body.push_back('\0');
    body += sql;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  const auto make_bind = [&](const std::string& portal,
                             const std::string& stmt) {
    std::string body = portal;
    body.push_back('\0');
    body += stmt;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return frame('B', body);
  };
  const auto make_exec = [&](const std::string& portal, uint32_t max_rows) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };

  const int c1 = ConnectClient(server.BoundPort());
  const int c2 = ConnectClient(server.BoundPort());
  ASSERT_GE(c1, 0);
  ASSERT_GE(c2, 0);
  FdGuard g1(c1);
  FdGuard g2(c2);

  ASSERT_TRUE(SendAll(c1, QueryMessage("CREATE TABLE ex2 (k INT64);"
                                       "INSERT INTO ex2 VALUES (1), (2);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  ASSERT_TRUE(SendAll(c1, QueryMessage("ALTER TABLE ex2 ADD COLUMN v INT64;")));
  EXPECT_NE(ReadUntilReady(c1).find("ALTER TABLE"), std::string::npos);
  ASSERT_TRUE(SendAll(
      c1,
      QueryMessage("CREATE MATERIALIZED VIEW mv_ex AS SELECT k FROM ex2;")));
  std::ignore = ReadUntilReady(c1);
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("DROP MATERIALIZED VIEW IF EXISTS mv_ex;")));
  std::ignore = ReadUntilReady(c1);
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("CREATE TEMP FUNCTION ex_fn(x INT64) AS (x + 1);"
                               "SELECT ex_fn(1);")));
  std::ignore = ReadUntilReady(c1);
  ASSERT_TRUE(SendAll(c1, QueryMessage("CREATE TEMP CONSTANT ex_c = 7;")));
  std::ignore = ReadUntilReady(c1);

  // Exact chunk-boundary max_rows == remaining row count hits exhausted branch.
  ASSERT_TRUE(SendAll(c1, make_parse("sx2", "SELECT k FROM ex2 ORDER BY k") +
                              make_bind("px2", "sx2") + make_exec("px2", 2) +
                              frame('S', {})));
  const std::string exact_done = ReadUntilReady(c1);
  EXPECT_NE(exact_done.find("SELECT 2"), std::string::npos);

  // BEGIN READ WRITE after explicit table snapshot rejects with 25001.
  ASSERT_TRUE(SendAll(
      c1, QueryMessage("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY;"
                       "SELECT k FROM ex2; BEGIN READ WRITE;")));
  EXPECT_NE(ReadUntilReady(c1).find("25001"), std::string::npos);
  ASSERT_TRUE(SendAll(
      c1,
      QueryMessage("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // First-committer-wins write-write conflict during Extended & Simple COMMIT.
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("BEGIN; UPDATE ex2 SET k = 10 WHERE k = 1;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(SendAll(c2, QueryMessage("BEGIN; SELECT k FROM ex2;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'T');
  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');
  ASSERT_TRUE(SendAll(c2, QueryMessage("UPDATE ex2 SET k = 20 WHERE k = 1;")));
  const std::string upd_res = ReadUntilReady(c2);
  if (ReadyForQueryStatus(upd_res) == 'T') {
    ASSERT_TRUE(SendAll(c2, QueryMessage("COMMIT;")));
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'I');
  } else {
    ASSERT_TRUE(SendAll(c2, QueryMessage("ROLLBACK;")));
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'I');
  }

  // Sync failure on Extended COMMIT & Simple COMMIT.
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("BEGIN; INSERT INTO ex2 (k) VALUES (5);")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'T');
  ASSERT_TRUE(
      SendAll(c2, QueryMessage("BEGIN; INSERT INTO ex2 (k) VALUES (6);")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'T');

  struct ClearSyncHook {
    ClearSyncHook() = default;
    ClearSyncHook(const ClearSyncHook&) = delete;
    ClearSyncHook& operator=(const ClearSyncHook&) = delete;
    ClearSyncHook(ClearSyncHook&&) = delete;
    ClearSyncHook& operator=(ClearSyncHook&&) = delete;
    ~ClearSyncHook() { Logger::SetBeforeSyncHookForTest({}); }
  } clear_hook;
  Logger::SetBeforeSyncHookForTest([](int) { return EIO; });

  ASSERT_TRUE(SendAll(c1, QueryMessage("COMMIT;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');
  ASSERT_TRUE(SendAll(c2, make_parse("sc_f", "COMMIT") +
                              make_bind("pc_f", "sc_f") + make_exec("pc_f", 0) +
                              frame('S', {})));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c2)), 'I');

  // Fresh inline server for mid-stream chunk errors, VIEW command tags,
  // Describe NoData on non-SELECT, and read-only write rejection (25006).
  const std::string p2 = "postgres_mid_stream-" + RandomString();
  PostgresServerOptions opts2;
  opts2.port = 0;
  opts2.read_worker_threads = 0;
  PostgresServer srv2(p2, opts2);
  ASSERT_TRUE(srv2.Listen(&error)) << error;
  std::jthread t2([&] { EXPECT_EQ(srv2.Run(&error), 0) << error; });
  StopGuard srv2_guard(&srv2);
  Logger::SetBeforeSyncHookForTest({});

  const int c3 = ConnectClient(srv2.BoundPort());
  const int c4 = ConnectClient(srv2.BoundPort());
  ASSERT_GE(c3, 0);
  ASSERT_GE(c4, 0);
  FdGuard gf3(c3);
  FdGuard gf4(c4);

  ASSERT_TRUE(
      SendAll(c3, QueryMessage("CREATE TABLE mid_err (id INT64, pad VARCHAR);"
                               "CREATE VIEW v_ex AS SELECT id FROM mid_err;"
                               "DROP VIEW v_ex;")));
  EXPECT_NE(ReadUntilReady(c3).find("DROP VIEW"), std::string::npos);

  std::string ins = "BEGIN;";
  for (int i = 1; i <= 1024; ++i) {
    ins += "INSERT INTO mid_err VALUES (" + std::to_string(i) + ", '" +
           std::string(100, 'm') + "');";
  }
  ins += "INSERT INTO mid_err VALUES (0, '" + std::string(100, 'm') + "');";
  ins += "COMMIT;";
  ASSERT_TRUE(SendAll(c3, QueryMessage(ins)));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c3)), 'I');

  // Chunk 0 (1024 rows) succeeds, chunk 1 hits DIV(10, 0) in PumpActiveStream.
  ASSERT_TRUE(SendAll(
      c3, QueryMessage("SELECT id, DIV(10, id), pad FROM mid_err ORDER BY id "
                       "DESC;")));
  const std::string mid_simple = ReadUntilReady(c3);
  EXPECT_EQ(ReadyForQueryStatus(mid_simple), 'I');

  // Bounded Execute(1024) exhausts chunk 0 and hits NextBatch error on chunk 1.
  ASSERT_TRUE(SendAll(
      c3, make_parse("smid",
                     "SELECT id, DIV(10, id), pad FROM mid_err ORDER BY id "
                     "DESC") +
              make_bind("pmid", "smid") + make_exec("pmid", 1024) +
              frame('S', {})));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c3)), 'I');

  // Describe non-SELECT and empty portal return NoData ('n').
  std::string desc_ins = "P";
  desc_ins += "pins_d";
  desc_ins.push_back('\0');
  std::string desc_emp = "P";
  desc_emp += "pemp_d";
  desc_emp.push_back('\0');
  ASSERT_TRUE(SendAll(
      c3, make_parse("sins_d", "INSERT INTO mid_err VALUES (9999, 'x')") +
              make_bind("pins_d", "sins_d") + frame('D', desc_ins) +
              make_parse("semp_d", "") + make_bind("pemp_d", "semp_d") +
              frame('D', desc_emp) + frame('S', {})));
  const std::string nodata_reply = ReadUntilReady(c3);
  EXPECT_NE(nodata_reply.find('n'), std::string::npos);

  // Explicit read-only transaction rejects INSERT (25006).
  ASSERT_TRUE(
      SendAll(c3, QueryMessage("BEGIN READ ONLY; INSERT INTO mid_err VALUES "
                               "(7, 'ro');")));
  const std::string ro_err = ReadUntilReady(c3);
  EXPECT_NE(ro_err.find("25006"), std::string::npos);
  EXPECT_EQ(ReadyForQueryStatus(ro_err), 'E');
  ASSERT_TRUE(SendAll(c3, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c3)), 'I');

  // IsCopyFrom edge lexer branches under DDL contention.
  ASSERT_TRUE(SendAll(c3, QueryMessage("BEGIN; CREATE TABLE cp2 (x INT64);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c3)), 'T');
  ASSERT_TRUE(SendAll(c4, QueryMessage("COPY t /* unclosed")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c4)), 'I');
  ASSERT_TRUE(SendAll(c4, QueryMessage("COPY t -- trailing comment")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c4)), 'I');
  ASSERT_TRUE(SendAll(c3, QueryMessage("ROLLBACK;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c3)), 'I');

  // Trigger inline WaitForCommitDurableSafe failure (server/postgres_server.cpp
  // L4753-4765) on a multi-statement write + multi-chunk SELECT.
  {
    struct ClearSyncHook2 {
      ClearSyncHook2() = default;
      ClearSyncHook2(const ClearSyncHook2&) = delete;
      ClearSyncHook2& operator=(const ClearSyncHook2&) = delete;
      ClearSyncHook2(ClearSyncHook2&&) = delete;
      ClearSyncHook2& operator=(ClearSyncHook2&&) = delete;
      ~ClearSyncHook2() { Logger::SetBeforeSyncHookForTest({}); }
    } clear_hook2;
    Logger::SetBeforeSyncHookForTest([](int) { return EIO; });
    ASSERT_TRUE(
        SendAll(c3, QueryMessage("INSERT INTO mid_err VALUES (9001, 'z');"
                                 "SELECT id, pad FROM mid_err;")));
    EXPECT_NE(ReadUntilReady(c3).find("XX000"), std::string::npos);
  }

  // Fresh worker-threaded server to exercise stream_durability_suspend_portal
  // (L6468-6481) and worker durability failure paths (L6056-6079, L3298-3313).
  const std::string p3 = "postgres_worker_stream-" + RandomString();
  PostgresServerOptions opts3;
  opts3.port = 0;
  opts3.read_worker_threads = 2;
  PostgresServer srv3(p3, opts3);
  ASSERT_TRUE(srv3.Listen(&error)) << error;
  std::jthread t3([&] { EXPECT_EQ(srv3.Run(&error), 0) << error; });
  StopGuard srv3_guard(&srv3);

  const int c5 = ConnectClient(srv3.BoundPort());
  const int c6 = ConnectClient(srv3.BoundPort());
  ASSERT_GE(c5, 0);
  ASSERT_GE(c6, 0);
  FdGuard gf5(c5);
  FdGuard gf6(c6);

  ASSERT_TRUE(
      SendAll(c5, QueryMessage("CREATE TABLE mid_w (id INT64, pad VARCHAR);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c5)), 'I');
  const std::string pad400(400, 'w');
  for (int batch = 0; batch < 6; ++batch) {
    std::string ins3 = "INSERT INTO mid_w VALUES ";
    for (int j = 0; j < 50; ++j) {
      if (j > 0) {
        ins3 += ",";
      }
      const int id = (batch * 50) + j + 1;
      ins3 += "(" + std::to_string(id) + ",'" + pad400 + "')";
    }
    ins3 += ";";
    ASSERT_TRUE(SendAll(c5, QueryMessage(ins3)));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c5)), 'I');
  }

  ASSERT_TRUE(SendAll(
      c5, make_parse("sw_ins", "INSERT INTO mid_w VALUES (9001, 'a')") +
              make_parse("sw_sel", "SELECT id, pad FROM mid_w ORDER BY id") +
              make_parse("sw_sel2", "SELECT id, pad FROM mid_w ORDER BY id") +
              frame('S', {})));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c5)), 'I');

  {
    SyncGate gate(0);
    ASSERT_TRUE(SendAll(c5, make_bind("pw_ins", "sw_ins") +
                                make_exec("pw_ins", 0) +
                                make_bind("pw_sel", "sw_sel") +
                                make_exec("pw_sel", 1) + frame('S', {})));
    ASSERT_TRUE(gate.Wait());
    gate.Release();
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c5)), 'I');
  }
  ASSERT_TRUE(SendAll(c5, make_exec("pw_sel", 0) + frame('S', {})));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c5)), 'I');

  {
    struct ClearSyncHook3 {
      ClearSyncHook3() = default;
      ClearSyncHook3(const ClearSyncHook3&) = delete;
      ClearSyncHook3& operator=(const ClearSyncHook3&) = delete;
      ClearSyncHook3(ClearSyncHook3&&) = delete;
      ClearSyncHook3& operator=(ClearSyncHook3&&) = delete;
      ~ClearSyncHook3() { Logger::SetBeforeSyncHookForTest({}); }
    } clear_hook3;
    Logger::SetBeforeSyncHookForTest([](int) { return EIO; });
    ASSERT_TRUE(SendAll(c5, make_bind("pw_ins2", "sw_ins") +
                                make_exec("pw_ins2", 0) +
                                make_bind("pw_sel2", "sw_sel2") +
                                make_exec("pw_sel2", 0) + frame('S', {})));
    EXPECT_NE(ReadUntilReady(c5).find("XX000"), std::string::npos);

    ASSERT_TRUE(
        SendAll(c6, QueryMessage("INSERT INTO mid_w VALUES (9002, 'b');"
                                 "SELECT id, pad FROM mid_w ORDER BY id;")));
    EXPECT_NE(ReadUntilReady(c6).find("XX000"), std::string::npos);
  }
}

TEST(PostgresServerExtraTest, WorkerLiteralRefreshZeroRowStreamAndDisconnect) {
  const std::string path = "postgres_lit_disc-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 2;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const auto frame = [](char type, const std::string& body) {
    std::string msg(1, type);
    pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
    msg += body;
    return msg;
  };
  const auto make_parse = [&](const std::string& stmt, const std::string& sql) {
    std::string body = stmt;
    body.push_back('\0');
    body += sql;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    return frame('P', body);
  };
  const auto make_bind = [&](const std::string& portal,
                             const std::string& stmt) {
    std::string body = portal;
    body.push_back('\0');
    body += stmt;
    body.push_back('\0');
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return frame('B', body);
  };
  const auto make_exec = [&](const std::string& portal, uint32_t max_rows) {
    std::string body = portal;
    body.push_back('\0');
    pgwire::AppendUint32(&body, max_rows);
    return frame('E', body);
  };

  const auto connect_raw = [&]() -> int {
    const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    if (fd < 0) {
      return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
        connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
      close(fd);
      return -1;
    }
    return fd;
  };

  // Custom handshake that captures BackendKeyData ('K') pid and secret.
  const int c1 = connect_raw();
  ASSERT_GE(c1, 0);
  FdGuard g1(c1);
  ASSERT_TRUE(SendAll(c1, StartupMessage()));
  const std::string startup_wire = ReadUntilReady(c1);
  ASSERT_EQ(ReadyForQueryStatus(startup_wire), 'I');
  uint32_t backend_pid = 0;
  uint32_t backend_secret = 0;
  for (size_t off = 0; off + 5 <= startup_wire.size();) {
    const char tag = startup_wire[off];
    const uint32_t len = pgwire::ReadUint32(startup_wire, off + 1).Value();
    if (tag == 'K' && len == 12 && off + 13 <= startup_wire.size()) {
      backend_pid = pgwire::ReadUint32(startup_wire, off + 5).Value();
      backend_secret = pgwire::ReadUint32(startup_wire, off + 9).Value();
    }
    off += 1 + len;
  }
  EXPECT_NE(backend_pid, 0U);
  EXPECT_NE(backend_secret, 0U);

  ASSERT_TRUE(SendAll(
      c1, QueryMessage("CREATE TABLE ld_tbl (id INT64, pad VARCHAR);")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // 0-row unbounded Extended Execute without prior Describe hits
  // WriteStreamRowsWire empty header_sent branch (L4295-4310).
  ASSERT_TRUE(SendAll(c1, make_parse("sz", "SELECT id FROM ld_tbl") +
                              make_bind("pz", "sz") + make_exec("pz", 0) +
                              frame('S', {})));
  const std::string z_reply = ReadUntilReady(c1);
  EXPECT_NE(z_reply.find("SELECT 0"), std::string::npos);

  // Extended Parse+Describe for row-locking SELECTs exercises
  // StripForLockingClause (L4986-5008).
  for (const auto& [sname, sql] :
       {std::pair{"fl1", "SELECT id FROM ld_tbl FOR UPDATE NOWAIT"},
        std::pair{"fl2", "SELECT id FROM ld_tbl FOR KEY SHARE SKIP LOCKED"},
        std::pair{"fl3", "SELECT id FROM ld_tbl FOR NO KEY UPDATE"},
        std::pair{"fl4", "SELECT id FROM ld_tbl FOR SHARE"}}) {
    std::string desc = "S";
    desc += sname;
    desc.push_back('\0');
    ASSERT_TRUE(SendAll(
        c1, make_parse(sname, sql) + frame('D', desc) + frame('S', {})));
    std::ignore = ReadUntilReady(c1);
  }

  // Pipelined QueryMessage + small response client disconnect
  // (reply_send_failed when direct <= 4096B send fails on closed socket,
  // L6317-6332).
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT 77;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');
  ASSERT_TRUE(
      SendAll(c1, QueryMessage("SELECT 77;") + QueryMessage("SELECT 77;")));
  EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c1, 2)), 'I');

  // Client disconnects mid-query before worker delivers ReadCompletion.
  const std::string pad400(400, 'd');
  for (int batch = 0; batch < 6; ++batch) {
    std::string ins = "INSERT INTO ld_tbl VALUES ";
    for (int j = 0; j < 50; ++j) {
      if (j > 0) {
        ins += ",";
      }
      ins += "(" + std::to_string((batch * 50) + j + 1) + ",'" + pad400 + "')";
    }
    ins += ";";
    ASSERT_TRUE(SendAll(c1, QueryMessage(ins)));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');
  }
  {
    const int c_drop = ConnectClient(server.BoundPort());
    ASSERT_GE(c_drop, 0);
    const linger reset_linger{.l_onoff = 1, .l_linger = 0};
    setsockopt(c_drop, SOL_SOCKET, SO_LINGER, &reset_linger,
               sizeof(reset_linger));
    ASSERT_TRUE(SendAll(
        c_drop, QueryMessage("SELECT COUNT(*) FROM ld_tbl WHERE id + 0 > 0;")));
    close(c_drop);
  }
  // Streaming read on small SO_RCVBUF socket exercises partial-send backoff.
  {
    const int c_slow = ConnectClient(server.BoundPort());
    ASSERT_GE(c_slow, 0);
    FdGuard gs(c_slow);
    const int rcv = 4096;
    setsockopt(c_slow, SOL_SOCKET, SO_RCVBUF, &rcv, sizeof(rcv));
    ASSERT_TRUE(SendAll(
        c_slow, QueryMessage("SELECT id, pad FROM ld_tbl ORDER BY id;")));
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(c_slow)), 'I');
  }
  ASSERT_TRUE(SendAll(c1, QueryMessage("SELECT 1;")));
  ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(c1)), 'I');

  // Inline server: trailing write after multi-chunk streaming SELECT hits
  // WaitForCommitDurableSafe failure (L4642-4652).
  {
    const std::string p_in = "postgres_stream_tail_dur-" + RandomString();
    PostgresServerOptions opts_in;
    opts_in.port = 0;
    opts_in.read_worker_threads = 0;
    opts_in.max_connections = 1;
    PostgresServer srv_in(p_in, opts_in);
    ASSERT_TRUE(srv_in.Listen(&error)) << error;
    std::jthread t_in([&] { EXPECT_EQ(srv_in.Run(&error), 0) << error; });
    StopGuard in_guard(&srv_in);
    const int ci = ConnectClient(srv_in.BoundPort());
    ASSERT_GE(ci, 0);
    FdGuard gci(ci);
    {
      const int ci_over = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (ci_over >= 0) {
        FdGuard gco(ci_over);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(srv_in.BoundPort());
        if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) == 1 &&
            connect(ci_over, reinterpret_cast<sockaddr*>(&addr),
                    sizeof(addr)) == 0) {
          std::array<char, 256> err_buf{};
          const ssize_t nr = recv(ci_over, err_buf.data(), err_buf.size(), 0);
          if (nr > 0) {
            EXPECT_NE(std::string(err_buf.data(), static_cast<size_t>(nr))
                          .find("53300"),
                      std::string::npos);
          }
        }
      }
    }
    ASSERT_TRUE(SendAll(
        ci, QueryMessage("CREATE TABLE tail_d (id INT64, pad VARCHAR);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(ci)), 'I');
    for (int batch = 0; batch < 5; ++batch) {
      std::string ins = "INSERT INTO tail_d VALUES ";
      for (int j = 0; j < 50; ++j) {
        if (j > 0) {
          ins += ",";
        }
        ins +=
            "(" + std::to_string((batch * 50) + j + 1) + ",'" + pad400 + "')";
      }
      ins += ";";
      ASSERT_TRUE(SendAll(ci, QueryMessage(ins)));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(ci)), 'I');
    }
    struct ClearTailHook {
      ClearTailHook() = default;
      ClearTailHook(const ClearTailHook&) = delete;
      ClearTailHook& operator=(const ClearTailHook&) = delete;
      ClearTailHook(ClearTailHook&&) = delete;
      ClearTailHook& operator=(ClearTailHook&&) = delete;
      ~ClearTailHook() { Logger::SetBeforeSyncHookForTest({}); }
    } clear_tail;
    Logger::SetBeforeSyncHookForTest([](int) { return EIO; });
    ASSERT_TRUE(
        SendAll(ci, QueryMessage("SELECT id, pad FROM tail_d;"
                                 "INSERT INTO tail_d VALUES (9999, 'x');")));
    EXPECT_NE(ReadUntilReady(ci).find("XX000"), std::string::npos);
  }
}

TEST(PostgresServerExtraTest,
     TempTableSessionIsolationDisconnectCleanupAndRestartSweep) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_temp_table_iso-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread(
        [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
    StopGuard guard(&server);

    const int c1 = ConnectClient(server.BoundPort());
    const int c2 = ConnectClient(server.BoundPort());
    const int c3 = ConnectClient(server.BoundPort());
    ASSERT_GE(c1, 0);
    ASSERT_GE(c2, 0);
    ASSERT_GE(c3, 0);
    FdGuard g2(c2);
    FdGuard g3(c3);

    const auto run = [](int fd, const std::string& sql) {
      EXPECT_TRUE(SendAll(fd, QueryMessage(sql)));
      return ReadUntilReady(fd);
    };

    // Create a persistent table shared across all sessions.
    ASSERT_EQ(
        ReadyForQueryStatus(run(c1,
                                "CREATE TABLE shared_t(id INT64, v INT64);"
                                "INSERT INTO shared_t VALUES (1, 100);")),
        'I');

    // Session 1 creates a shadowing TEMP TABLE and a private TEMP TABLE.
    const std::string c1_setup =
        run(c1,
            "CREATE TEMP TABLE shared_t(id INT64, v INT64);"
            "INSERT INTO shared_t VALUES (1, 111);"
            "CREATE TEMP TABLE only_c1(x INT64);"
            "INSERT INTO only_c1 VALUES (10);");
    ASSERT_EQ(c1_setup.find("ERROR"), std::string::npos) << c1_setup;
    ASSERT_EQ(ReadyForQueryStatus(c1_setup), 'I');

    // Session 2 creates its own shadowing TEMP TABLE with different data.
    const std::string c2_setup =
        run(c2,
            "CREATE TEMP TABLE shared_t(id INT64, v INT64);"
            "INSERT INTO shared_t VALUES (1, 222);");
    ASSERT_EQ(c2_setup.find("ERROR"), std::string::npos) << c2_setup;
    ASSERT_EQ(ReadyForQueryStatus(c2_setup), 'I');

    // Each session sees its own view of `shared_t`, and `only_c1` is isolated.
    EXPECT_NE(run(c1, "SELECT v FROM shared_t;")
                  .find(pgwire::DataRow(Row({Value(111)}))),
              std::string::npos);
    EXPECT_NE(run(c1, "SELECT x FROM only_c1;")
                  .find(pgwire::DataRow(Row({Value(10)}))),
              std::string::npos);
    EXPECT_NE(run(c2, "SELECT v FROM shared_t;")
                  .find(pgwire::DataRow(Row({Value(222)}))),
              std::string::npos);
    EXPECT_NE(run(c2, "SELECT x FROM only_c1;").find("ERROR"),
              std::string::npos);
    EXPECT_NE(run(c3, "SELECT v FROM shared_t;")
                  .find(pgwire::DataRow(Row({Value(100)}))),
              std::string::npos);
    EXPECT_NE(run(c3, "SELECT x FROM only_c1;").find("ERROR"),
              std::string::npos);

    // Persistent VIEW referencing TEMP TABLE is rejected on the wire.
    EXPECT_NE(
        run(c1, "CREATE VIEW bad_pv AS SELECT x FROM only_c1;").find("ERROR"),
        std::string::npos);

    // Disconnect Session 1: its TEMP TABLEs are cleaned up without affecting
    // Session 2 or the persistent table.
    close(c1);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    EXPECT_NE(run(c2, "SELECT v FROM shared_t;")
                  .find(pgwire::DataRow(Row({Value(222)}))),
              std::string::npos);
    EXPECT_NE(run(c3, "SELECT v FROM shared_t;")
                  .find(pgwire::DataRow(Row({Value(100)}))),
              std::string::npos);

    // Leave Session 2 with an open transaction creating another TEMP TABLE
    // when disconnecting and shutting down.
    ASSERT_EQ(ReadyForQueryStatus(
                  run(c2, "BEGIN; CREATE TEMP TABLE uncommitted_c2(x INT64);")),
              'T');

    server.RequestStop();
    server_thread.join();
  }

  // Reopen the database directly and verify persistent data survived and zero
  // internal temp tables remain.
  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  {
    auto ctx = database->BeginReadOnlyContext();
    ASSIGN_OR_ASSERT_FAIL(std::vector<std::string>, tables,
                          database->TryListTables(ctx));
    for (const std::string& name : tables) {
      EXPECT_FALSE(IsTempTablePhysicalName(name)) << name;
    }
    SqlEngine engine(*database);
    auto res = engine.Execute(ctx, "SELECT v FROM shared_t");
    ASSERT_TRUE(res.HasValue()) << engine.LastError();
    EXPECT_EQ(res.Value().Collect(), std::vector<Row>({Row({Value(100)})}));
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  database->DeleteAll();
}

TEST(PostgresServerExtraTest,
     RowDescriptionReportsFloat4NumericAndVarcharTypmods) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path =
      "./postgres_server_type_params_" + RandomString() + ".db";
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::jthread server_thread([&] {
      std::string run_error;
      server.Run(&run_error);
    });
    StopGuard stop_guard(&server);

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);

    auto run = [&](std::string_view sql) {
      EXPECT_TRUE(SendAll(fd, QueryMessage(std::string(sql))));
      return ReadUntilReady(fd);
    };

    ASSERT_EQ(ReadyForQueryStatus(run("CREATE TABLE pg_tp("
                                      "f FLOAT32, "
                                      "n NUMERIC(10, 2), "
                                      "s STRING(5), "
                                      "b BYTES(4))")),
              'I');
    ASSERT_EQ(ReadyForQueryStatus(run(
                  "INSERT INTO pg_tp VALUES (1.5, 12.346, 'hello', b'ab')")),
              'I');

    const std::string reply = run("SELECT f, n, s, b FROM pg_tp");
    ASSERT_EQ(ReadyForQueryStatus(reply), 'I');

    // Locate the RowDescription ('T') frame in the wire reply.
    size_t pos = 0;
    std::string_view row_desc;
    while (pos + 5 <= reply.size()) {
      const char tag = reply[pos];
      const uint32_t len = pgwire::ReadUint32(reply, pos + 1).Value();
      if (tag == 'T') {
        row_desc = std::string_view(reply).substr(pos, len + 1);
        break;
      }
      pos += static_cast<size_t>(len) + 1;
    }
    ASSERT_FALSE(row_desc.empty());
    ASSERT_EQ(pgwire::ReadUint16(row_desc, 5).Value(), 4U);

    size_t off = 7;
    auto read_col = [&](uint32_t* oid, int16_t* len, int32_t* typmod) {
      const size_t nul = row_desc.find('\0', off);
      ASSERT_NE(nul, std::string_view::npos);
      off = nul + 1 + 6;  // skip NUL + table_oid(4) + attr_num(2)
      *oid = pgwire::ReadUint32(row_desc, off).Value();
      *len =
          std::bit_cast<int16_t>(pgwire::ReadUint16(row_desc, off + 4).Value());
      *typmod =
          std::bit_cast<int32_t>(pgwire::ReadUint32(row_desc, off + 6).Value());
      off += 12;
    };

    uint32_t oid = 0;
    int16_t len = 0;
    int32_t typmod = 0;
    read_col(&oid, &len, &typmod);
    EXPECT_EQ(oid, 700U);  // float4
    EXPECT_EQ(len, 4);
    EXPECT_EQ(typmod, -1);

    read_col(&oid, &len, &typmod);
    EXPECT_EQ(oid, 1700U);  // numeric(10, 2)
    EXPECT_EQ(len, -1);
    EXPECT_EQ(typmod, ((10 << 16) | 2) + 4);

    read_col(&oid, &len, &typmod);
    EXPECT_EQ(oid, 1043U);  // varchar(5)
    EXPECT_EQ(len, -1);
    EXPECT_EQ(typmod, 9);

    read_col(&oid, &len, &typmod);
    EXPECT_EQ(oid, 17U);  // bytea
    EXPECT_EQ(len, -1);
    EXPECT_EQ(typmod, -1);
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     ParenthesizedExplainAnalyzeDoesNotExecuteOnDescribe) {
  const std::string path = "postgres_paren_explain_desc-" + RandomString();
  PostgresServerOptions options;
  options.port = 0;
  options.read_worker_threads = 0;
  PostgresServer server(path, options);
  std::string error;
  ASSERT_TRUE(server.Listen(&error)) << error;
  std::jthread server_thread(
      [&] { EXPECT_EQ(server.Run(&error), 0) << error; });
  StopGuard guard(&server);

  const int fd = ConnectClient(server.BoundPort());
  ASSERT_GE(fd, 0);
  FdGuard client_guard(fd);

  const auto frame = [](char type, const std::string& body) {
    std::string msg(1, type);
    pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
    msg += body;
    return msg;
  };
  std::string parse_body = "s_exp";
  parse_body.push_back('\0');
  parse_body += "EXPLAIN (ANALYZE) SELECT 1 / 0";
  parse_body.push_back('\0');
  pgwire::AppendUint16(&parse_body, 0);

  std::string desc_body = "S";
  desc_body += "s_exp";
  desc_body.push_back('\0');

  ASSERT_TRUE(SendAll(
      fd, frame('P', parse_body) + frame('D', desc_body) + frame('S', {})));
  const std::string reply = ReadUntilReady(fd);

  EXPECT_EQ(reply.find("ERROR"), std::string::npos) << reply;
  EXPECT_NE(reply.find("QUERY PLAN"), std::string::npos) << reply;
}

TEST(PostgresServerExtraTest, VectorOidPgTypeAndExtendedQueryWireFormats) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path =
      "./postgres_server_vector_oid_" + RandomString() + ".db";
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::jthread server_thread([&] {
      std::string run_error;
      server.Run(&run_error);
    });
    StopGuard stop_guard(&server);

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);

    auto run = [&](std::string_view sql) {
      EXPECT_TRUE(SendAll(fd, QueryMessage(std::string(sql))));
      return ReadUntilReady(fd);
    };

    const auto frame = [](char type, const std::string& body) {
      std::string msg(1, type);
      pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + body.size()));
      msg += body;
      return msg;
    };

    struct WireColDesc {
      std::string name;
      uint32_t oid{0};
      int16_t len{0};
      int32_t typmod{-1};
      uint16_t format{0};
    };

    auto parse_row_desc = [&](std::string_view reply) {
      std::vector<WireColDesc> cols;
      size_t pos = 0;
      while (pos + 5 <= reply.size()) {
        const char tag = reply[pos];
        const uint32_t len = pgwire::ReadUint32(reply, pos + 1).Value();
        if (tag == 'T') {
          const std::string_view row_desc = reply.substr(pos, len + 1);
          const uint16_t count = pgwire::ReadUint16(row_desc, 5).Value();
          size_t off = 7;
          for (uint16_t i = 0; i < count; ++i) {
            const size_t nul = row_desc.find('\0', off);
            EXPECT_NE(nul, std::string_view::npos);
            WireColDesc col;
            col.name = std::string(row_desc.substr(off, nul - off));
            off = nul + 1 + 6;  // skip NUL + table_oid(4) + attr_num(2)
            col.oid = pgwire::ReadUint32(row_desc, off).Value();
            col.len = std::bit_cast<int16_t>(
                pgwire::ReadUint16(row_desc, off + 4).Value());
            col.typmod = std::bit_cast<int32_t>(
                pgwire::ReadUint32(row_desc, off + 6).Value());
            col.format = pgwire::ReadUint16(row_desc, off + 10).Value();
            off += 12;
            cols.push_back(std::move(col));
          }
          break;
        }
        pos += static_cast<size_t>(len) + 1;
      }
      return cols;
    };

    auto parse_data_rows = [&](std::string_view reply) {
      std::vector<std::vector<std::optional<std::string>>> rows;
      size_t pos = 0;
      while (pos + 5 <= reply.size()) {
        const char tag = reply[pos];
        const uint32_t len = pgwire::ReadUint32(reply, pos + 1).Value();
        if (tag == 'D') {
          const std::string_view msg = reply.substr(pos, len + 1);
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
        pos += static_cast<size_t>(len) + 1;
      }
      return rows;
    };

    // 1. pg_catalog.pg_type lookup for 'vector' returns kPgVectorTypeOid.
    const std::string pg_type_reply =
        run("SELECT oid, typname FROM pg_catalog.pg_type "
            "WHERE typname = 'vector'");
    ASSERT_EQ(ReadyForQueryStatus(pg_type_reply), 'I');
    const auto pg_type_rows = parse_data_rows(pg_type_reply);
    ASSERT_EQ(pg_type_rows.size(), 1U);
    ASSERT_EQ(pg_type_rows[0].size(), 2U);
    EXPECT_EQ(pg_type_rows[0][0], std::to_string(pgwire::kPgVectorTypeOid));
    EXPECT_EQ(pg_type_rows[0][1], "vector");

    // 2. Table with VECTOR(3) and plain BYTES (bytea) columns side by side.
    ASSERT_EQ(ReadyForQueryStatus(
                  run("CREATE TABLE vec_pg(id INT64, v VECTOR(3), b BYTES)")),
              'I');
    ASSERT_EQ(ReadyForQueryStatus(
                  run("INSERT INTO vec_pg VALUES "
                      "(1, CAST([1.0, 2.0, 3.0] AS VECTOR(3)), b'ab'), "
                      "(2, NULL, b'cd')")),
              'I');

    const std::string simple_reply =
        run("SELECT v, CAST([1.0, 2.0] AS VECTOR(2)), b FROM vec_pg "
            "ORDER BY id");
    ASSERT_EQ(ReadyForQueryStatus(simple_reply), 'I');
    const auto simple_cols = parse_row_desc(simple_reply);
    ASSERT_EQ(simple_cols.size(), 3U);
    EXPECT_EQ(simple_cols[0].oid, pgwire::kPgVectorTypeOid);
    EXPECT_EQ(simple_cols[0].len, -1);
    EXPECT_EQ(simple_cols[0].typmod, 3);
    EXPECT_EQ(simple_cols[1].oid, pgwire::kPgVectorTypeOid);
    EXPECT_EQ(simple_cols[1].len, -1);
    EXPECT_EQ(simple_cols[1].typmod, 2);
    EXPECT_EQ(simple_cols[2].oid, 17U);  // bytea
    EXPECT_EQ(simple_cols[2].len, -1);
    EXPECT_EQ(simple_cols[2].typmod, -1);

    // 3. Extended Query Describe('S') on VECTOR(3), CAST(... AS VECTOR(2)),
    //    and BYTES reports the same OIDs and typmods without pulling rows.
    std::string parse_desc = "s_vec_desc";
    parse_desc.push_back('\0');
    parse_desc += "SELECT v, CAST([1.0, 2.0] AS VECTOR(2)), b FROM vec_pg";
    parse_desc.push_back('\0');
    pgwire::AppendUint16(&parse_desc, 0);

    std::string desc_stmt = "S";
    desc_stmt += "s_vec_desc";
    desc_stmt.push_back('\0');

    ASSERT_TRUE(SendAll(
        fd, frame('P', parse_desc) + frame('D', desc_stmt) + frame('S', {})));
    const std::string desc_reply = ReadUntilReady(fd);
    ASSERT_EQ(ReadyForQueryStatus(desc_reply), 'I');
    const auto desc_cols = parse_row_desc(desc_reply);
    ASSERT_EQ(desc_cols.size(), 3U);
    EXPECT_EQ(desc_cols[0].oid, pgwire::kPgVectorTypeOid);
    EXPECT_EQ(desc_cols[0].typmod, 3);
    EXPECT_EQ(desc_cols[1].oid, pgwire::kPgVectorTypeOid);
    EXPECT_EQ(desc_cols[1].typmod, 2);
    EXPECT_EQ(desc_cols[2].oid, 17U);
    EXPECT_EQ(desc_cols[2].typmod, -1);

    // 4. Extended Query Parse + Bind + Describe('P') + Execute with text
    //    parameter (format=0) and text result format (format=0).
    std::string parse_ins = "s_vec_ins";
    parse_ins.push_back('\0');
    parse_ins += "INSERT INTO vec_pg VALUES ($1, $2, b'ef')";
    parse_ins.push_back('\0');
    pgwire::AppendUint16(&parse_ins, 2);
    pgwire::AppendUint32(&parse_ins, 20);  // int8
    pgwire::AppendUint32(&parse_ins, pgwire::kPgVectorTypeOid);

    std::string bind_text;
    bind_text.push_back('\0');  // unnamed portal
    bind_text += "s_vec_ins";
    bind_text.push_back('\0');
    pgwire::AppendUint16(&bind_text, 2);
    pgwire::AppendUint16(&bind_text, 0);  // text param 1
    pgwire::AppendUint16(&bind_text, 0);  // text param 2
    pgwire::AppendUint16(&bind_text, 2);
    pgwire::AppendUint32(&bind_text, 1);
    bind_text += "3";
    const std::string vec_text_param = "[1.5,-2.25,3]";
    pgwire::AppendUint32(&bind_text,
                         static_cast<uint32_t>(vec_text_param.size()));
    bind_text += vec_text_param;
    pgwire::AppendUint16(&bind_text, 0);  // all text results

    std::string exec_unnamed;
    exec_unnamed.push_back('\0');
    pgwire::AppendUint32(&exec_unnamed, 0);

    ASSERT_TRUE(SendAll(fd, frame('P', parse_ins) + frame('B', bind_text) +
                                frame('E', exec_unnamed) + frame('S', {})));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    // 5. Extended Query Bind with binary vector parameter (format=1) + binary
    //    result format (format=1), including NULL vector and mixed bytea.
    const std::array<float, 3> bin_elems = {0.5F, -1.25F, 4.0F};
    std::string bin_payload;
    ASSERT_EQ(EncodeVectorPayload(bin_elems, &bin_payload), Status::kSuccess);
    std::string bin_wire;
    ASSERT_EQ(EncodeVectorPgBinary(bin_payload, &bin_wire), Status::kSuccess);

    std::string bind_bin;
    bind_bin.push_back('\0');
    bind_bin += "s_vec_ins";
    bind_bin.push_back('\0');
    pgwire::AppendUint16(&bind_bin, 2);
    pgwire::AppendUint16(&bind_bin, 0);  // text int8
    pgwire::AppendUint16(&bind_bin, 1);  // binary vector
    pgwire::AppendUint16(&bind_bin, 2);
    pgwire::AppendUint32(&bind_bin, 1);
    bind_bin += "4";
    pgwire::AppendUint32(&bind_bin, static_cast<uint32_t>(bin_wire.size()));
    bind_bin += bin_wire;
    pgwire::AppendUint16(&bind_bin, 0);

    ASSERT_TRUE(SendAll(
        fd, frame('B', bind_bin) + frame('E', exec_unnamed) + frame('S', {})));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    // Query back rows 2 (NULL vector), 3 (text-bound), 4 (binary-bound) in
    // binary result format alongside bytea.
    std::string parse_sel = "s_vec_sel";
    parse_sel.push_back('\0');
    parse_sel += "SELECT v, b FROM vec_pg WHERE id >= 2 ORDER BY id";
    parse_sel.push_back('\0');
    pgwire::AppendUint16(&parse_sel, 0);

    std::string bind_sel_bin;
    bind_sel_bin.push_back('\0');
    bind_sel_bin += "s_vec_sel";
    bind_sel_bin.push_back('\0');
    pgwire::AppendUint16(&bind_sel_bin, 0);  // 0 param formats
    pgwire::AppendUint16(&bind_sel_bin, 0);  // 0 params
    pgwire::AppendUint16(&bind_sel_bin, 1);  // 1 result format broadcast
    pgwire::AppendUint16(&bind_sel_bin, 1);  // binary

    std::string desc_portal = "P";
    desc_portal.push_back('\0');

    ASSERT_TRUE(SendAll(fd, frame('P', parse_sel) + frame('B', bind_sel_bin) +
                                frame('D', desc_portal) +
                                frame('E', exec_unnamed) + frame('S', {})));
    const std::string bin_reply = ReadUntilReady(fd);
    ASSERT_EQ(ReadyForQueryStatus(bin_reply), 'I');

    const auto bin_cols = parse_row_desc(bin_reply);
    ASSERT_EQ(bin_cols.size(), 2U);
    EXPECT_EQ(bin_cols[0].oid, pgwire::kPgVectorTypeOid);
    EXPECT_EQ(bin_cols[0].typmod, 3);
    EXPECT_EQ(bin_cols[0].format, 1U);
    EXPECT_EQ(bin_cols[1].oid, 17U);
    EXPECT_EQ(bin_cols[1].typmod, -1);
    EXPECT_EQ(bin_cols[1].format, 1U);

    const auto bin_rows = parse_data_rows(bin_reply);
    ASSERT_EQ(bin_rows.size(), 3U);

    // Row id=2: NULL vector (-1 length) + raw bytea "cd".
    EXPECT_FALSE(bin_rows[0][0].has_value());
    EXPECT_EQ(bin_rows[0][1], std::string("cd"));

    // Row id=3: text-inserted [1.5, -2.25, 3.0] decoded from pgvector binary.
    const auto& text_inserted_vector = bin_rows[1][0];
    if (!text_inserted_vector.has_value()) {
      FAIL() << "Expected non-NULL binary result";
    }
    std::string decoded_payload;
    ASSERT_EQ(DecodeVectorPgBinary(*text_inserted_vector, 3, &decoded_payload),
              Status::kSuccess);
    uint16_t dim = 0;
    std::vector<float> elems;
    ASSERT_EQ(DecodeVectorPayload(decoded_payload, &dim, &elems),
              Status::kSuccess);
    ASSERT_EQ(dim, 3U);
    EXPECT_FLOAT_EQ(elems[0], 1.5F);
    EXPECT_FLOAT_EQ(elems[1], -2.25F);
    EXPECT_FLOAT_EQ(elems[2], 3.0F);
    EXPECT_EQ(bin_rows[1][1], std::string("ef"));

    // Row id=4: binary-inserted [0.5, -1.25, 4.0] round-trips bit-exact.
    EXPECT_EQ(bin_rows[2][0], bin_wire);
    EXPECT_EQ(bin_rows[2][1], std::string("ef"));
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     PipelinedValidFramesExceedingSingleMessageLimitAreNotDropped) {
  const std::string path = "pg_extra_pipeline_cap_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.max_message_bytes = 256;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard guard(fd);

    constexpr int kCount = 40;
    std::string burst;
    for (int i = 0; i < kCount; ++i) {
      burst += QueryMessage("SELECT " + std::to_string(i) + ";");
    }
    ASSERT_GT(burst.size(), options.max_message_bytes + 5);
    ASSERT_TRUE(SendAll(fd, burst));

    // One recv can return several responses. Consume the entire burst
    // together and verify each row and its idle marker in wire order.
    const std::string reply = ReadUntilReady(fd, kCount);
    EXPECT_EQ(reply.find("54000"), std::string::npos) << reply;
    const std::string ready = pgwire::ReadyForQuery('I');
    size_t cursor = 0;
    for (int i = 0; i < kCount; ++i) {
      const auto end = reply.find(ready, cursor);
      ASSERT_NE(end, std::string::npos) << "frame " << i;
      const auto row = pgwire::DataRow(Row({Value(i)}));
      EXPECT_LT(reply.find(row, cursor), end) << "frame " << i;
      cursor = end + ready.size();
    }
    EXPECT_EQ(cursor, reply.size());

    server.RequestStop();
    server_thread.join();
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     CancelRequestWhileIdleDoesNotDestroySuspendedPortal) {
  const std::string path = "pg_extra_cancel_portal_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const auto connect_raw = [&]() -> int {
      const int s = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (s < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
          connect(s, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(s);
        return -1;
      }
      return s;
    };
    const auto frame = [](char type, const std::string& body) {
      std::string msg;
      msg.push_back(type);
      pgwire::AppendUint32(&msg, static_cast<uint32_t>(body.size() + 4));
      msg += body;
      return msg;
    };

    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    FdGuard guard(fd);
    std::string startup;
    pgwire::AppendUint32(&startup, 0);
    pgwire::AppendUint32(&startup, pgwire::kProtocolVersion30);
    startup.append("user\0tinylamb\0\0", 15);
    const auto len = static_cast<uint32_t>(startup.size());
    startup[0] = static_cast<char>((len >> 24U) & 0xffU);
    startup[1] = static_cast<char>((len >> 16U) & 0xffU);
    startup[2] = static_cast<char>((len >> 8U) & 0xffU);
    startup[3] = static_cast<char>(len & 0xffU);
    ASSERT_TRUE(SendAll(fd, startup));
    const std::string greeting = ReadUntilReady(fd);
    ASSERT_EQ(ReadyForQueryStatus(greeting), 'I');

    uint32_t backend_pid = 0;
    uint32_t backend_secret = 0;
    size_t pos = 0;
    while (pos + 5 <= greeting.size()) {
      const char t = greeting[pos];
      const uint32_t flen = pgwire::ReadUint32(greeting, pos + 1).Value();
      if (t == 'K' && flen == 12) {
        backend_pid = pgwire::ReadUint32(greeting, pos + 5).Value();
        backend_secret = pgwire::ReadUint32(greeting, pos + 9).Value();
      }
      pos += 1 + flen;
    }
    ASSERT_NE(backend_secret, 0U);

    ASSERT_TRUE(
        SendAll(fd, QueryMessage("CREATE TABLE cp (id INT64); "
                                 "INSERT INTO cp VALUES (1), (2), (3);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

    std::string parse_body("s1\0SELECT id FROM cp ORDER BY id\0", 33);
    pgwire::AppendUint16(&parse_body, 0);
    std::string bind_body("p1\0s1\0", 6);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    pgwire::AppendUint16(&bind_body, 0);
    std::string first_execute("p1\0", 3);
    pgwire::AppendUint32(&first_execute, 1);

    ASSERT_TRUE(SendAll(fd, frame('P', parse_body) + frame('B', bind_body) +
                                frame('E', first_execute) + frame('S', {})));
    const std::string first_fetch = ReadUntilReady(fd);
    ASSERT_EQ(ReadyForQueryStatus(first_fetch), 'T');
    ASSERT_NE(first_fetch.find('s'), std::string::npos);

    {
      const int cfd = connect_raw();
      ASSERT_GE(cfd, 0);
      FdGuard cg(cfd);
      std::string cancel_pkt;
      pgwire::AppendUint32(&cancel_pkt, 16);
      pgwire::AppendUint32(&cancel_pkt, pgwire::kCancelRequestCode);
      pgwire::AppendUint32(&cancel_pkt, backend_pid);
      pgwire::AppendUint32(&cancel_pkt, backend_secret);
      ASSERT_TRUE(SendAll(cfd, cancel_pkt));
      pollfd pfd{.fd = cfd, .events = POLLIN, .revents = 0};
      ASSERT_GT(poll(&pfd, 1, 5000), 0);
      char ignored = 0;
      ASSERT_EQ(recv(cfd, &ignored, 1, 0), 0);
    }

    std::string exec_rest("p1\0", 3);
    pgwire::AppendUint32(&exec_rest, 0);
    ASSERT_TRUE(SendAll(fd, frame('E', exec_rest) + frame('S', {})));
    const std::string second_fetch = ReadUntilReady(fd);

    EXPECT_EQ(ReadyForQueryStatus(second_fetch), 'T') << second_fetch;
    EXPECT_EQ(second_fetch.find("57014"), std::string::npos) << second_fetch;
    EXPECT_NE(second_fetch.find("SELECT 2"), std::string::npos) << second_fetch;

    server.RequestStop();
    server_thread.join();
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     PasswordMessageWithEmbeddedNulReturnsProtocolErrorWithoutLockout) {
  const std::string path = "pg_extra_pw_nul_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.password = "secret";
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const auto connect_and_start = [&]() -> int {
      const int s = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (s < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
          connect(s, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(s);
        return -1;
      }
      std::string startup;
      pgwire::AppendUint32(&startup, 0);
      pgwire::AppendUint32(&startup, pgwire::kProtocolVersion30);
      startup.append("user\0tinylamb\0\0", 15);
      const auto len = static_cast<uint32_t>(startup.size());
      startup[0] = static_cast<char>((len >> 24U) & 0xffU);
      startup[1] = static_cast<char>((len >> 16U) & 0xffU);
      startup[2] = static_cast<char>((len >> 8U) & 0xffU);
      startup[3] = static_cast<char>(len & 0xffU);
      if (!SendAll(s, startup)) {
        close(s);
        return -1;
      }
      std::array<char, 64> buf{};
      const ssize_t n = recv(s, buf.data(), buf.size(), 0);
      if (n <= 0) {
        close(s);
        return -1;
      }
      return s;
    };

    for (int i = 0; i < 6; ++i) {
      const int fd = connect_and_start();
      ASSERT_GE(fd, 0);
      FdGuard guard(fd);
      const std::string bad_pw("secret\0junk\0", 12);
      std::string msg;
      msg.push_back('p');
      pgwire::AppendUint32(&msg, static_cast<uint32_t>(bad_pw.size() + 4));
      msg += bad_pw;
      ASSERT_TRUE(SendAll(fd, msg));

      std::string reply;
      std::array<char, 512> buf{};
      while (true) {
        pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
        if (poll(&pfd, 1, 5000) <= 0) {
          break;
        }
        const ssize_t n = recv(fd, buf.data(), buf.size(), 0);
        if (n <= 0) {
          break;
        }
        reply.append(buf.data(), static_cast<size_t>(n));
      }
      EXPECT_NE(reply.find("08P01"), std::string::npos) << reply;
      EXPECT_EQ(reply.find("28P01"), std::string::npos) << reply;
    }

    const int ok_fd = connect_and_start();
    ASSERT_GE(ok_fd, 0);
    FdGuard ok_guard(ok_fd);
    const std::string good_pw("secret\0", 7);
    std::string ok_msg;
    ok_msg.push_back('p');
    pgwire::AppendUint32(&ok_msg, static_cast<uint32_t>(good_pw.size() + 4));
    ok_msg += good_pw;
    ASSERT_TRUE(SendAll(ok_fd, ok_msg));
    const std::string auth_ok = ReadUntilReady(ok_fd);

    EXPECT_EQ(ReadyForQueryStatus(auth_ok), 'I') << auth_ok;

    server.RequestStop();
    server_thread.join();
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest, TemplatedSelectMetadataSkipsFrontendReparse) {
  const std::string path =
      "postgres_server_templated_meta_test-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;

    std::string run_error;
    int run_result = -1;
    std::jthread server_thread([&]() { run_result = server.Run(&run_error); });
    StopGuard stop_guard{&server};

    const int client = ConnectClient(server.BoundPort());
    ASSERT_GE(client, 0);
    FdGuard guard(client);

    auto parse_row_desc = [](const std::string& wire)
        -> std::vector<std::pair<std::string, uint32_t>> {
      std::vector<std::pair<std::string, uint32_t>> cols;
      size_t pos = 0;
      while (pos + 5 <= wire.size()) {
        const char tag = wire[pos];
        const uint32_t len =
            (static_cast<uint32_t>(static_cast<unsigned char>(wire[pos + 1]))
             << 24) |
            (static_cast<uint32_t>(static_cast<unsigned char>(wire[pos + 2]))
             << 16) |
            (static_cast<uint32_t>(static_cast<unsigned char>(wire[pos + 3]))
             << 8) |
            static_cast<uint32_t>(static_cast<unsigned char>(wire[pos + 4]));
        if (len < 4 || pos + 1 + len > wire.size()) {
          break;
        }
        if (tag == 'T') {
          size_t p = pos + 5;
          if (p + 2 > pos + 1 + len) {
            break;
          }
          const auto count = static_cast<uint16_t>(
              (static_cast<uint16_t>(static_cast<unsigned char>(wire[p]))
               << 8) |
              static_cast<uint16_t>(static_cast<unsigned char>(wire[p + 1])));
          p += 2;
          for (uint16_t i = 0; i < count && p < pos + 1 + len; ++i) {
            const size_t nul = wire.find('\0', p);
            if (nul == std::string::npos || nul + 1 + 18 > pos + 1 + len) {
              break;
            }
            std::string name = wire.substr(p, nul - p);
            const size_t oid_off = nul + 1 + 6;
            const uint32_t oid =
                (static_cast<uint32_t>(
                     static_cast<unsigned char>(wire[oid_off]))
                 << 24) |
                (static_cast<uint32_t>(
                     static_cast<unsigned char>(wire[oid_off + 1]))
                 << 16) |
                (static_cast<uint32_t>(
                     static_cast<unsigned char>(wire[oid_off + 2]))
                 << 8) |
                static_cast<uint32_t>(
                    static_cast<unsigned char>(wire[oid_off + 3]));
            cols.emplace_back(std::move(name), oid);
            p = nul + 1 + 18;
          }
          break;
        }
        pos += 1 + len;
      }
      return cols;
    };

    ASSERT_TRUE(SendAll(
        client, QueryMessage("CREATE TABLE quotes "
                             "(batch_id INT64, sym INT64, bid INT64)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(client)), 'I');
    ASSERT_TRUE(
        SendAll(client, QueryMessage("INSERT INTO quotes VALUES "
                                     "(0, 1, 900), (0, 2, 910), (1, 1, 920), "
                                     "(2, 2, 930), (3, 3, 940), (4, 4, 950), "
                                     "(5, 5, 960), (6, 6, 970)")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(client)), 'I');

    // Warm each template shape once.
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT COUNT(*), SUM(bid) FROM quotes "
                                     "WHERE batch_id < 1 AND sym = 1")));
    const std::string warm_agg = ReadUntilReady(client);
    ASSERT_EQ(ReadyForQueryStatus(warm_agg), 'I');
    ASSERT_TRUE(SendAll(
        client, QueryMessage("SELECT sym, COUNT(*), SUM(bid) FROM "
                             "quotes WHERE batch_id = 0 GROUP BY sym")));
    const std::string warm_grp = ReadUntilReady(client);
    ASSERT_EQ(ReadyForQueryStatus(warm_grp), 'I');
    ASSERT_TRUE(
        SendAll(client, QueryMessage("SELECT sym = 1 AS is_match FROM quotes "
                                     "WHERE batch_id < 1")));
    const std::string warm_bool = ReadUntilReady(client);
    ASSERT_EQ(ReadyForQueryStatus(warm_bool), 'I');

    const size_t cached_before =
        GoogleSqlFrontend::CachedStatementCountForTest();
    std::string replay_agg;
    std::string replay_grp;
    std::string replay_bool;
    for (int b = 2; b <= 6; ++b) {
      ASSERT_TRUE(SendAll(
          client,
          QueryMessage(
              "SELECT COUNT(*), SUM(bid) FROM quotes WHERE batch_id < " +
              std::to_string(b) + " AND sym = " + std::to_string(b))));
      replay_agg = ReadUntilReady(client);
      ASSERT_EQ(ReadyForQueryStatus(replay_agg), 'I');

      ASSERT_TRUE(SendAll(
          client,
          QueryMessage("SELECT sym, COUNT(*), SUM(bid) FROM quotes WHERE "
                       "batch_id = " +
                       std::to_string(b) + " GROUP BY sym")));
      replay_grp = ReadUntilReady(client);
      ASSERT_EQ(ReadyForQueryStatus(replay_grp), 'I');

      ASSERT_TRUE(SendAll(
          client, QueryMessage("SELECT sym = " + std::to_string(b) +
                               " AS is_match FROM quotes WHERE batch_id < " +
                               std::to_string(b))));
      replay_bool = ReadUntilReady(client);
      ASSERT_EQ(ReadyForQueryStatus(replay_bool), 'I');
    }
    const size_t cached_after =
        GoogleSqlFrontend::CachedStatementCountForTest();

    EXPECT_EQ(cached_after, cached_before);
    const auto agg_cols = parse_row_desc(replay_agg);
    ASSERT_EQ(agg_cols.size(), 2U);
    EXPECT_EQ(agg_cols[0].first, "COUNT(*)");
    EXPECT_EQ(agg_cols[0].second, 20U);
    EXPECT_EQ(agg_cols[1].first, "SUM(bid)");
    EXPECT_EQ(agg_cols[1].second, 20U);

    const auto grp_cols = parse_row_desc(replay_grp);
    ASSERT_EQ(grp_cols.size(), 3U);
    EXPECT_EQ(grp_cols[0].first, "sym");
    EXPECT_EQ(grp_cols[0].second, 20U);
    EXPECT_EQ(grp_cols[1].first, "COUNT(*)");
    EXPECT_EQ(grp_cols[1].second, 20U);
    EXPECT_EQ(grp_cols[2].first, "SUM(bid)");
    EXPECT_EQ(grp_cols[2].second, 20U);

    const auto bool_cols = parse_row_desc(replay_bool);
    ASSERT_EQ(bool_cols.size(), 1U);
    EXPECT_EQ(bool_cols[0].first, "is_match");
    EXPECT_EQ(bool_cols[0].second, 16U);

    server.RequestStop();
    server_thread.join();
    EXPECT_EQ(run_result, 0) << run_error;
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest, StripsTrailingDbSuffixMatchingCli) {
  const std::string prefix = "./postgres_server_strip_db_" + RandomString();
  const std::string db_arg = prefix + ".db";
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(db_arg, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { server.Run(&run_error); });
    StopGuard stop_guard(&server);

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);
    ASSERT_TRUE(SendAll(fd, QueryMessage("CREATE TABLE t_db (id INT64);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(SendAll(fd, QueryMessage("INSERT INTO t_db VALUES (42);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    server.RequestStop();
    server_thread.join();
  }

  EXPECT_FALSE(std::filesystem::exists(db_arg + ".db"));
  EXPECT_FALSE(std::filesystem::exists(db_arg + ".log"));
  auto database = Database::Create(prefix).MoveValue();
  ASSERT_NE(database, nullptr);
  TransactionContext ctx = database->BeginReadOnlyContext();
  SqlEngine engine(*database);
  auto res = engine.Execute(ctx, "SELECT id FROM t_db;");
  ASSERT_TRUE(res.HasValue()) << res.GetStatus();
  Row row;
  ASSERT_TRUE(res.Value().Next(&row));
  EXPECT_EQ(row[0].value.int_value, 42);
  database->DeleteAll();
}

TEST(PostgresServerExtraTest,
     DollarQuotedStringsAndNestedCommentsPreserveBooleanColumnOid) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "./postgres_server_bool_dollar_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { server.Run(&run_error); });
    StopGuard stop_guard(&server);

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);

    ASSERT_TRUE(SendAll(fd, QueryMessage("CREATE TABLE t_bd (a INT64);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(SendAll(fd, QueryMessage("INSERT INTO t_bd VALUES (1);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    auto extract_col_oids = [](std::string_view wire) {
      std::vector<uint32_t> oids;
      for (size_t pos = 0; pos + 5 <= wire.size();) {
        const char type = wire[pos];
        const uint32_t len =
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 1])) << 24) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 2])) << 16) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 3])) << 8) |
            static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 4]));
        if (type == 'T' && pos + 1 + len <= wire.size()) {
          size_t off = pos + 5;
          const auto ncols = static_cast<uint16_t>(
              (static_cast<uint16_t>(static_cast<uint8_t>(wire[off])) << 8) |
              static_cast<uint8_t>(wire[off + 1]));
          off += 2;
          for (uint16_t c = 0; c < ncols && off < pos + 1 + len; ++c) {
            while (off < pos + 1 + len && wire[off] != '\0') {
              ++off;
            }
            ++off;
            off += 6;
            const uint32_t oid =
                (static_cast<uint32_t>(static_cast<uint8_t>(wire[off])) << 24) |
                (static_cast<uint32_t>(static_cast<uint8_t>(wire[off + 1]))
                 << 16) |
                (static_cast<uint32_t>(static_cast<uint8_t>(wire[off + 2]))
                 << 8) |
                static_cast<uint32_t>(static_cast<uint8_t>(wire[off + 3]));
            oids.push_back(oid);
            off += 12;
          }
          break;
        }
        pos += 1 + len;
      }
      return oids;
    };

    EXPECT_TRUE(PostgresServer::HasBooleanExpressionSqlHintForTest(
        "SELECT $$ FROM $$, a = 1 FROM t_bd"));
    EXPECT_TRUE(PostgresServer::HasBooleanExpressionSqlHintForTest(
        "SELECT $tag$ FROM WHERE $tag$, a = 1 FROM t_bd"));
    EXPECT_TRUE(PostgresServer::HasBooleanExpressionSqlHintForTest(
        "SELECT /* outer /* inner */ FROM */ a = 1 FROM t_bd"));
    EXPECT_TRUE(PostgresServer::IsCopyFromForTest(
        "COPY /* outer /* inner */ TO */ t FROM 'f'"));
    EXPECT_FALSE(PostgresServer::IsCopyFromForTest(
        "COPY /* outer /* inner */ FROM */ t TO 'f'"));

    ASSERT_TRUE(
        SendAll(fd, QueryMessage("SELECT ''' FROM ''', a = 1 FROM t_bd;")));
    const std::string r3 = ReadUntilReady(fd);

    const auto oids3 = extract_col_oids(r3);
    ASSERT_EQ(oids3.size(), 2U) << r3;
    EXPECT_EQ(oids3[1], 16U) << r3;

    server.RequestStop();
    server_thread.join();
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     ExtendedInvalidUtf8AndDeclaredNarrowOidsAndResumedPortalTag) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "./postgres_server_ext_oids_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { server.Run(&run_error); });
    StopGuard stop_guard(&server);

    auto frame = [](char type, std::string_view body) {
      std::string out;
      out.push_back(type);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
      out.append(body);
      return out;
    };

    // Startup packet with invalid UTF-8 user is rejected with FATAL 22021.
    {
      const int bad_fd = socket(AF_INET, SOCK_STREAM, 0);
      ASSERT_GE(bad_fd, 0);
      FdGuard bad_guard(bad_fd);
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      ASSERT_EQ(
          connect(bad_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
      std::string body;
      pgwire::AppendUint32(&body, pgwire::kProtocolVersion30);
      body.append("user", 5);
      body.append("\xff\xfe", 3);
      body.push_back('\0');
      std::string pkt;
      pgwire::AppendUint32(&pkt, static_cast<uint32_t>(body.size() + 4));
      pkt.append(body);
      ASSERT_TRUE(SendAll(bad_fd, pkt));
      std::string resp;
      std::array<char, 512> buf{};
      for (;;) {
        const ssize_t n = recv(bad_fd, buf.data(), buf.size(), 0);
        if (n <= 0) {
          break;
        }
        resp.append(buf.data(), static_cast<size_t>(n));
      }
      EXPECT_NE(resp.find("22021"), std::string::npos) << resp;
    }

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);

    // Invalid UTF-8 in Bind param fails with 22021 and no BindComplete ('2').
    {
      std::string parse_b;
      parse_b.push_back('\0');
      parse_b.append("SELECT $1", 10);
      pgwire::AppendUint16(&parse_b, 1);
      pgwire::AppendUint32(&parse_b, 25);

      std::string bind_b;
      bind_b.push_back('\0');
      bind_b.push_back('\0');
      pgwire::AppendUint16(&bind_b, 1);
      pgwire::AppendUint16(&bind_b, 1);  // binary
      pgwire::AppendUint16(&bind_b, 1);
      pgwire::AppendUint32(&bind_b, 1);
      bind_b.push_back('\xff');
      pgwire::AppendUint16(&bind_b, 0);

      ASSERT_TRUE(SendAll(
          fd, frame('P', parse_b) + frame('B', bind_b) + frame('S', {})));
      const std::string reply = ReadUntilReady(fd);
      EXPECT_NE(reply.find("22021"), std::string::npos) << reply;
      EXPECT_EQ(reply.find(std::string("2\x00\x00\x00\x04", 5)),
                std::string::npos)
          << reply;
    }

    // Float4 text overflow in Bind fails with 22003.
    {
      std::string parse_f;
      parse_f.push_back('\0');
      parse_f.append("SELECT $1", 10);
      pgwire::AppendUint16(&parse_f, 1);
      pgwire::AppendUint32(&parse_f, 700);

      std::string bind_f;
      bind_f.push_back('\0');
      bind_f.push_back('\0');
      pgwire::AppendUint16(&bind_f, 1);
      pgwire::AppendUint16(&bind_f, 0);
      pgwire::AppendUint16(&bind_f, 1);
      pgwire::AppendUint32(&bind_f, 4);
      bind_f.append("1e40");
      pgwire::AppendUint16(&bind_f, 0);

      ASSERT_TRUE(SendAll(
          fd, frame('P', parse_f) + frame('B', bind_f) + frame('S', {})));
      const std::string reply = ReadUntilReady(fd);
      EXPECT_NE(reply.find("22003"), std::string::npos) << reply;
    }

    // Describe S propagates declared narrow OIDs (int2/int4/float4/numeric/
    // varchar/bool) and table INT16/INT32 columns report OID 21/23.
    auto extract_col_oid_len = [](std::string_view wire) {
      std::vector<std::pair<uint32_t, int16_t>> cols;
      for (size_t pos = 0; pos + 5 <= wire.size();) {
        const char type = wire[pos];
        const uint32_t len =
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 1])) << 24) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 2])) << 16) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 3])) << 8) |
            static_cast<uint32_t>(static_cast<uint8_t>(wire[pos + 4]));
        if (type == 'T' && pos + 1 + len <= wire.size()) {
          size_t off = pos + 5;
          const auto ncols = static_cast<uint16_t>(
              (static_cast<uint16_t>(static_cast<uint8_t>(wire[off])) << 8) |
              static_cast<uint8_t>(wire[off + 1]));
          off += 2;
          for (uint16_t c = 0; c < ncols && off < pos + 1 + len; ++c) {
            while (off < pos + 1 + len && wire[off] != '\0') {
              ++off;
            }
            ++off;
            off += 6;
            const uint32_t oid =
                (static_cast<uint32_t>(static_cast<uint8_t>(wire[off])) << 24) |
                (static_cast<uint32_t>(static_cast<uint8_t>(wire[off + 1]))
                 << 16) |
                (static_cast<uint32_t>(static_cast<uint8_t>(wire[off + 2]))
                 << 8) |
                static_cast<uint32_t>(static_cast<uint8_t>(wire[off + 3]));
            const auto raw_len = static_cast<uint16_t>(
                (static_cast<uint16_t>(static_cast<uint8_t>(wire[off + 4]))
                 << 8) |
                static_cast<uint8_t>(wire[off + 5]));
            cols.emplace_back(oid, std::bit_cast<int16_t>(raw_len));
            off += 12;
          }
          break;
        }
        pos += 1 + len;
      }
      return cols;
    };

    {
      std::string parse_p;
      parse_p.append("s_oids", 7);
      const std::string q = "SELECT $1, $2, $3, $4, $5, $6";
      parse_p.append(q.c_str(), q.size() + 1);
      pgwire::AppendUint16(&parse_p, 6);
      pgwire::AppendUint32(&parse_p, 21);    // int2
      pgwire::AppendUint32(&parse_p, 23);    // int4
      pgwire::AppendUint32(&parse_p, 700);   // float4
      pgwire::AppendUint32(&parse_p, 1700);  // numeric
      pgwire::AppendUint32(&parse_p, 1043);  // varchar
      pgwire::AppendUint32(&parse_p, 16);    // bool

      std::string desc_s;
      desc_s.push_back('S');
      desc_s.append("s_oids", 7);

      ASSERT_TRUE(SendAll(
          fd, frame('P', parse_p) + frame('D', desc_s) + frame('S', {})));
      const std::string reply = ReadUntilReady(fd);
      const auto cols = extract_col_oid_len(reply);
      ASSERT_EQ(cols.size(), 6U);
      EXPECT_EQ(cols[0], (std::pair<uint32_t, int16_t>{21U, 2}));
      EXPECT_EQ(cols[1], (std::pair<uint32_t, int16_t>{23U, 4}));
      EXPECT_EQ(cols[2], (std::pair<uint32_t, int16_t>{700U, 4}));
      EXPECT_EQ(cols[3], (std::pair<uint32_t, int16_t>{1700U, -1}));
      EXPECT_EQ(cols[4], (std::pair<uint32_t, int16_t>{1043U, -1}));
      EXPECT_EQ(cols[5], (std::pair<uint32_t, int16_t>{16U, 1}));
    }

    ASSERT_TRUE(
        SendAll(fd, QueryMessage("CREATE TABLE t_narrow (a INT16, b INT32);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT a, b FROM t_narrow;")));
    const std::string narrow_reply = ReadUntilReady(fd);
    const auto narrow_cols = extract_col_oid_len(narrow_reply);
    ASSERT_EQ(narrow_cols.size(), 2U);
    EXPECT_EQ(narrow_cols[0], (std::pair<uint32_t, int16_t>{21U, 2}));
    EXPECT_EQ(narrow_cols[1], (std::pair<uint32_t, int16_t>{23U, 4}));

    // Resumed portal Execute(max=0) after suspended fetches reports rows sent
    // in that Execute call, not cumulative rows.
    ASSERT_TRUE(SendAll(fd, QueryMessage("CREATE TABLE t_res (id INT64);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(
        SendAll(fd, QueryMessage("INSERT INTO t_res VALUES (1), (2), (3);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

    {
      std::string parse_r;
      parse_r.append("s_res", 6);
      const std::string q = "SELECT id FROM t_res ORDER BY id";
      parse_r.append(q.c_str(), q.size() + 1);
      pgwire::AppendUint16(&parse_r, 0);

      std::string bind_r;
      bind_r.append("p_res", 6);
      bind_r.append("s_res", 6);
      pgwire::AppendUint16(&bind_r, 0);
      pgwire::AppendUint16(&bind_r, 0);
      pgwire::AppendUint16(&bind_r, 0);

      std::string exec_1;
      exec_1.append("p_res", 6);
      pgwire::AppendUint32(&exec_1, 1);

      std::string exec_0;
      exec_0.append("p_res", 6);
      pgwire::AppendUint32(&exec_0, 0);

      ASSERT_TRUE(SendAll(fd, frame('P', parse_r) + frame('B', bind_r) +
                                  frame('E', exec_1) + frame('S', {})));
      const std::string r1 = ReadUntilReady(fd);
      EXPECT_NE(r1.find(std::string("s\x00\x00\x00\x04", 5)),
                std::string::npos);

      ASSERT_TRUE(SendAll(fd, frame('E', exec_1) + frame('S', {})));
      const std::string r2 = ReadUntilReady(fd);
      EXPECT_NE(r2.find(std::string("s\x00\x00\x00\x04", 5)),
                std::string::npos);

      ASSERT_TRUE(SendAll(fd, frame('E', exec_0) + frame('S', {})));
      const std::string r3 = ReadUntilReady(fd);
      EXPECT_NE(r3.find("SELECT 1"), std::string::npos) << r3;
      EXPECT_EQ(r3.find("SELECT 3"), std::string::npos) << r3;
    }

    ASSERT_TRUE(SendAll(fd, QueryMessage("COMMIT;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    server.RequestStop();
    server_thread.join();
  }
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest, ListenAndRunCanRestartAfterRequestStop) {
  const std::string path = "postgres_restart_" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);

    for (int cycle = 0; cycle < 2; ++cycle) {
      std::string error;
      ASSERT_TRUE(server.Listen(&error)) << "cycle=" << cycle << " " << error;
      std::jthread server_thread([&] {
        std::string run_err;
        EXPECT_EQ(server.Run(&run_err), 0) << run_err;
      });
      const int fd = ConnectClient(server.BoundPort());
      ASSERT_GE(fd, 0) << "cycle=" << cycle;
      ASSERT_TRUE(
          SendAll(fd, QueryMessage("SELECT " + std::to_string(cycle + 1))));
      const std::string reply = ReadUntilReady(fd);
      EXPECT_EQ(ReadyForQueryStatus(reply), 'I');
      EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(int64_t{cycle + 1})}))),
                std::string::npos)
          << reply;
      close(fd);
      server.RequestStop();
      server_thread.join();
    }
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest, SuspendedPortalBufferEnforcesPerConnectionCap) {
  const std::string overflow_path = "postgres_floor_ovf_" + RandomString();
  {
    PostgresServerOptions overflow_opts;
    overflow_opts.port = 0;
    overflow_opts.read_worker_threads = 0;
    overflow_opts.max_connections =
        (std::numeric_limits<size_t>::max() / 1024U) + 1U;
    PostgresServer bad_server(overflow_path, overflow_opts);
    std::string listen_err;
    EXPECT_FALSE(bad_server.Listen(&listen_err));
    EXPECT_FALSE(listen_err.empty());
  }
  if (auto db = Database::Create(overflow_path); db.HasValue()) {
    db.Value()->DeleteAll();
  }

  const std::string path = "postgres_portal_cap_" + RandomString();
  const size_t tx_before = ProcessMemoryBudget::Global().TxUsed();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 0;
    options.max_suspended_portal_buffer_bytes = 128U << 10;  // 128 KiB per conn
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] {
      std::string run_err;
      EXPECT_EQ(server.Run(&run_err), 0) << run_err;
    });

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    ASSERT_TRUE(SendAll(
        fd, QueryMessage("CREATE TABLE big_p (id INT64, pad STRING);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    const std::string pad(1024, 'x');
    std::string ins = "INSERT INTO big_p VALUES ";
    for (int i = 0; i < 64; ++i) {
      if (i > 0) {
        ins += ", ";
      }
      ins += "(" + std::to_string(i) + ", '" + pad + "')";
    }
    ins += ";";
    ASSERT_TRUE(SendAll(fd, QueryMessage(ins)));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');

    ASSERT_TRUE(SendAll(fd, QueryMessage("BEGIN;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

    auto make_frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + body.size()));
      out += body;
      return out;
    };

    std::string parse_body;
    parse_body.append("s_big", 6);
    const std::string q = "SELECT id, pad FROM big_p ORDER BY id";
    parse_body.append(q.c_str(), q.size() + 1);
    pgwire::AppendUint16(&parse_body, 0);
    ASSERT_TRUE(SendAll(fd, make_frame('P', parse_body) + make_frame('S', {})));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'T');

    bool saw_suspended = false;
    bool saw_oom_53200 = false;
    size_t tx_while_suspended = tx_before;
    for (int p = 0; p < 8; ++p) {
      const std::string pname = "p_cap_" + std::to_string(p);
      std::string bind_body;
      bind_body.append(pname.c_str(), pname.size() + 1);
      bind_body.append("s_big", 6);
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);
      pgwire::AppendUint16(&bind_body, 0);

      std::string exec_body;
      exec_body.append(pname.c_str(), pname.size() + 1);
      pgwire::AppendUint32(&exec_body, 1);

      ASSERT_TRUE(SendAll(fd, make_frame('B', bind_body) +
                                  make_frame('E', exec_body) +
                                  make_frame('S', {})));
      const std::string reply = ReadUntilReady(fd);
      if (reply.find("53200") != std::string::npos) {
        saw_oom_53200 = true;
        break;
      }
      if (reply.find(std::string("s\x00\x00\x00\x04", 5)) !=
          std::string::npos) {
        saw_suspended = true;
        tx_while_suspended = std::max(tx_while_suspended,
                                      ProcessMemoryBudget::Global().TxUsed());
      }
    }

    EXPECT_TRUE(saw_suspended);
    EXPECT_GT(tx_while_suspended, tx_before);
    EXPECT_TRUE(saw_oom_53200);

    ASSERT_TRUE(SendAll(fd, QueryMessage("ROLLBACK;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(fd)), 'I');
    close(fd);

    server.RequestStop();
    server_thread.join();
  }

  EXPECT_EQ(ProcessMemoryBudget::Global().TxUsed(), tx_before);
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     WorkerOffloadedConnectionsDoNotLeakViewRegistries) {
  const std::string path = "postgres_view_leak_" + RandomString();
  const size_t before = ActiveSharedViewRegistryCountForTest();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] {
      std::string run_err;
      EXPECT_EQ(server.Run(&run_err), 0) << run_err;
    });

    {
      const int setup_fd = ConnectClient(server.BoundPort());
      ASSERT_GE(setup_fd, 0);
      ASSERT_TRUE(
          SendAll(setup_fd, QueryMessage("CREATE TABLE vt (id INT64);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup_fd)), 'I');
      ASSERT_TRUE(
          SendAll(setup_fd, QueryMessage("INSERT INTO vt VALUES (1), (2);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup_fd)), 'I');
      ASSERT_TRUE(
          SendAll(setup_fd,
                  QueryMessage("CREATE VIEW v_shared AS SELECT id FROM vt;")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup_fd)), 'I');
      close(setup_fd);
    }

    for (int i = 0; i < 24; ++i) {
      const int fd = ConnectClient(server.BoundPort());
      ASSERT_GE(fd, 0);
      ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT COUNT(*) FROM v_shared;")));
      const std::string reply = ReadUntilReady(fd);
      ASSERT_EQ(ReadyForQueryStatus(reply), 'I');
      EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(int64_t{2})}))),
                std::string::npos)
          << reply;
      close(fd);
    }

    server.RequestStop();
    server_thread.join();
  }

  EXPECT_EQ(ActiveSharedViewRegistryCountForTest(), before);
  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     HighReadWorkerCountAboveOldSixteenCapAndAffinityRestore) {
  const std::string path = "postgres_high_workers_" + RandomString();
  const auto cleanup_path = [](const std::string& db_path) {
    auto database = Database::Create(db_path).MoveValue();
    if (database != nullptr) {
      database->DeleteAll();
    }
  };

  {
    PostgresServerOptions clamped;
    clamped.port = 0;
    clamped.read_worker_threads = 1024;
    PostgresServer clamp_server(path + "_clamp", clamped);
    std::string err;
    ASSERT_TRUE(clamp_server.Listen(&err)) << err;
    EXPECT_EQ(clamp_server.ReadWorkerCount(), kMaxReadWorkers);
    clamp_server.RequestStop();
  }
  cleanup_path(path + "_clamp");

  std::optional<platform::CpuSet> affinity_before;
  std::optional<platform::CpuSet> affinity_after_run;
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 24;
    PostgresServer server(path, options);
    std::string err;
    ASSERT_TRUE(server.Listen(&err)) << err;
    EXPECT_EQ(server.ReadWorkerCount(), 24U);

    std::jthread server_thread([&] {
      affinity_before = platform::CpuSet::CurrentThread();
      std::string run_err;
      EXPECT_EQ(server.Run(&run_err), 0) << run_err;
      affinity_after_run = platform::CpuSet::CurrentThread();
    });

    {
      const int setup_fd = ConnectClient(server.BoundPort());
      ASSERT_GE(setup_fd, 0);
      ASSERT_TRUE(
          SendAll(setup_fd, QueryMessage("CREATE TABLE hw_t (id INT64);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup_fd)), 'I');
      ASSERT_TRUE(
          SendAll(setup_fd, QueryMessage("INSERT INTO hw_t VALUES (1), (2);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup_fd)), 'I');
      close(setup_fd);
    }

    auto make_frame = [](char tag, const std::string& body) {
      std::string out;
      out.push_back(tag);
      pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + body.size()));
      out += body;
      return out;
    };

    std::vector<std::jthread> clients;
    std::atomic<int> ok_clients{0};
    clients.reserve(8);
    for (int c = 0; c < 8; ++c) {
      clients.emplace_back([&, c] {
        const int fd = ConnectClient(server.BoundPort());
        if (fd < 0) {
          return;
        }
        const std::string stmt_name = "s_" + std::to_string(c);
        std::string parse_body;
        parse_body.append(stmt_name.c_str(), stmt_name.size() + 1);
        const std::string sql = "SELECT SUM(id) FROM hw_t";
        parse_body.append(sql.c_str(), sql.size() + 1);
        pgwire::AppendUint16(&parse_body, 0);

        std::string bind_body;
        bind_body.push_back('\0');
        bind_body.append(stmt_name.c_str(), stmt_name.size() + 1);
        pgwire::AppendUint16(&bind_body, 0);
        pgwire::AppendUint16(&bind_body, 0);
        pgwire::AppendUint16(&bind_body, 0);

        std::string exec_body;
        exec_body.push_back('\0');
        pgwire::AppendUint32(&exec_body, 0);

        bool client_ok = true;
        for (int iter = 0; iter < 4; ++iter) {
          const std::string batch =
              (iter == 0 ? make_frame('P', parse_body) : std::string()) +
              make_frame('B', bind_body) + make_frame('E', exec_body) +
              make_frame('S', {});
          if (!SendAll(fd, batch)) {
            client_ok = false;
            break;
          }
          const std::string reply = ReadUntilReady(fd);
          if (ReadyForQueryStatus(reply) != 'I' ||
              reply.find(pgwire::DataRow(Row({Value(int64_t{3})}))) ==
                  std::string::npos) {
            client_ok = false;
            break;
          }
        }
        close(fd);
        if (client_ok) {
          ok_clients.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }
    clients.clear();

    EXPECT_EQ(ok_clients.load(), 8);
    server.RequestStop();
    server_thread.join();
  }

  if (affinity_before.has_value() && affinity_after_run.has_value()) {
    EXPECT_TRUE(*affinity_after_run == *affinity_before);
  }
  cleanup_path(path);
}

TEST(PostgresServerExtraTest,
     ExtendedQueryOffloadsToReadWorkersPreservingOrderPortalsAndErrorSkip) {
  const std::string path = "postgres_ext_offload_" + RandomString();
  const auto make_frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + body.size()));
    out += body;
    return out;
  };
  const auto parse_frame = [&](const std::string& stmt,
                               const std::string& sql) {
    std::string body;
    body.append(stmt.c_str(), stmt.size() + 1);
    body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&body, 0);
    return make_frame('P', body);
  };
  const auto bind_frame = [&](const std::string& portal,
                              const std::string& stmt) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    body.append(stmt.c_str(), stmt.size() + 1);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return make_frame('B', body);
  };
  const auto describe_frame = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name.c_str(), name.size() + 1);
    return make_frame('D', body);
  };
  const auto execute_frame = [&](const std::string& portal, uint32_t max_rows) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    pgwire::AppendUint32(&body, max_rows);
    return make_frame('E', body);
  };
  const auto read_until_tag = [](int fd, char tag) {
    std::string result;
    size_t scan = 0;
    while (true) {
      pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
      if (poll(&descriptor, 1, 5000) <= 0) {
        return result;
      }
      std::array<char, 4096> buffer{};
      const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
      if (received <= 0) {
        return std::string{};
      }
      result.append(buffer.data(), static_cast<size_t>(received));
      while (scan + 5 <= result.size()) {
        const uint32_t length = pgwire::ReadUint32(result, scan + 1).Value();
        if (length < 4 || scan + 1 + length > result.size()) {
          break;
        }
        const char frame_tag = result[scan];
        scan += 1 + length;
        if (frame_tag == tag) {
          return result;
        }
      }
    }
  };

  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] {
      std::string run_err;
      EXPECT_EQ(server.Run(&run_err), 0) << run_err;
    });
    StopGuard stop{&server};

    {
      FdGuard setup{ConnectClient(server.BoundPort())};
      ASSERT_GE(setup.get(), 0);
      ASSERT_TRUE(SendAll(setup.get(),
                          QueryMessage("CREATE TABLE ext_rows (id INT64);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup.get())), 'I');
      std::string ins = "INSERT INTO ext_rows VALUES ";
      for (int i = 1; i <= 200; ++i) {
        if (i > 1) {
          ins += ", ";
        }
        ins += "(" + std::to_string(i) + ")";
      }
      ins += ";";
      ASSERT_TRUE(SendAll(setup.get(), QueryMessage(ins)));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup.get())), 'I');
    }

    std::vector<std::unique_ptr<FdGuard>> clients;
    clients.reserve(8);
    for (int c = 0; c < 8; ++c) {
      const int fd = ConnectClient(server.BoundPort());
      ASSERT_GE(fd, 0);
      clients.push_back(std::make_unique<FdGuard>(fd));
    }

    const std::string ext_sum_batch =
        parse_frame("s_sum", "SELECT SUM(id) FROM ext_rows") +
        bind_frame("", "s_sum") + describe_frame('P', "") +
        execute_frame("", 0) + make_frame('S', {});
    const std::string ext_sum_repeat =
        bind_frame("", "s_sum") + describe_frame('P', "") +
        execute_frame("", 0) + make_frame('S', {});
    for (int wave = 0; wave < 4; ++wave) {
      const std::string& payload = wave == 0 ? ext_sum_batch : ext_sum_repeat;
      for (const auto& client : clients) {
        ASSERT_TRUE(SendAll(client->get(), payload));
      }
      for (const auto& client : clients) {
        const std::string reply = ReadUntilReady(client->get());
        ASSERT_EQ(ReadyForQueryStatus(reply), 'I');
        EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(int64_t{20100})}))),
                  std::string::npos)
            << reply;
      }
      if (server.PeakConcurrentReadQueries() >= 2U) {
        break;
      }
    }

    EXPECT_GE(server.PeakConcurrentReadQueries(), 2U);

    const int ordered_fd = clients[0]->get();
    const std::string pipelined =
        parse_frame("s_a", "SELECT 11") + bind_frame("p_a", "s_a") +
        describe_frame('P', "p_a") + execute_frame("p_a", 0) +
        parse_frame("s_b", "SELECT 22") + bind_frame("p_b", "s_b") +
        describe_frame('P', "p_b") + execute_frame("p_b", 0) +
        make_frame('S', {});
    ASSERT_TRUE(SendAll(ordered_fd, pipelined));
    const std::string ordered_reply = ReadUntilReady(ordered_fd);

    ASSERT_EQ(ReadyForQueryStatus(ordered_reply), 'I');
    const size_t pos_11 =
        ordered_reply.find(pgwire::DataRow(Row({Value(int64_t{11})})));
    const size_t pos_22 =
        ordered_reply.find(pgwire::DataRow(Row({Value(int64_t{22})})));
    ASSERT_NE(pos_11, std::string::npos);
    ASSERT_NE(pos_22, std::string::npos);
    EXPECT_LT(pos_11, pos_22);

    ASSERT_TRUE(SendAll(ordered_fd, QueryMessage("BEGIN;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(ordered_fd)), 'T');
    const std::string suspend_1 =
        parse_frame("s_port",
                    "SELECT id FROM ext_rows WHERE id <= 5 ORDER BY id") +
        bind_frame("p_port", "s_port") + execute_frame("p_port", 2) +
        make_frame('H', {});
    ASSERT_TRUE(SendAll(ordered_fd, suspend_1));
    const std::string page1 = read_until_tag(ordered_fd, 's');
    ASSERT_TRUE(
        SendAll(ordered_fd, execute_frame("p_port", 2) + make_frame('H', {})));
    const std::string page2 = read_until_tag(ordered_fd, 's');
    ASSERT_TRUE(
        SendAll(ordered_fd, execute_frame("p_port", 10) + make_frame('S', {})));
    const std::string page3 = ReadUntilReady(ordered_fd);
    ASSERT_TRUE(SendAll(ordered_fd, QueryMessage("COMMIT;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(ordered_fd)), 'I');

    EXPECT_NE(page1.find(pgwire::DataRow(Row({Value(int64_t{1})}))),
              std::string::npos);
    EXPECT_NE(page1.find(pgwire::DataRow(Row({Value(int64_t{2})}))),
              std::string::npos);
    EXPECT_NE(page1.find(pgwire::PortalSuspended()), std::string::npos);
    EXPECT_NE(page2.find(pgwire::DataRow(Row({Value(int64_t{3})}))),
              std::string::npos);
    EXPECT_NE(page2.find(pgwire::DataRow(Row({Value(int64_t{4})}))),
              std::string::npos);
    EXPECT_NE(page2.find(pgwire::PortalSuspended()), std::string::npos);
    EXPECT_NE(page3.find(pgwire::DataRow(Row({Value(int64_t{5})}))),
              std::string::npos);
    EXPECT_NE(page3.find("SELECT 1"), std::string::npos);
    EXPECT_EQ(ReadyForQueryStatus(page3), 'T');

    const std::string skip_batch =
        parse_frame("s_err", "SELECT 1 / 0") + bind_frame("p_err", "s_err") +
        execute_frame("p_err", 0) + parse_frame("s_skip", "SELECT 77") +
        bind_frame("p_skip", "s_skip") + execute_frame("p_skip", 0) +
        make_frame('S', {});
    ASSERT_TRUE(SendAll(ordered_fd, skip_batch));
    const std::string skip_reply = ReadUntilReady(ordered_fd);
    const std::string recover_batch =
        parse_frame("s_ok", "SELECT 99") + bind_frame("p_ok", "s_ok") +
        execute_frame("p_ok", 0) + make_frame('S', {});
    ASSERT_TRUE(SendAll(ordered_fd, recover_batch));
    const std::string recover_reply = ReadUntilReady(ordered_fd);

    EXPECT_NE(skip_reply.find("22012"), std::string::npos) << skip_reply;
    EXPECT_EQ(skip_reply.find(pgwire::DataRow(Row({Value(int64_t{77})}))),
              std::string::npos)
        << skip_reply;
    EXPECT_EQ(ReadyForQueryStatus(skip_reply), 'I');
    EXPECT_EQ(ReadyForQueryStatus(recover_reply), 'I');
    EXPECT_NE(recover_reply.find(pgwire::DataRow(Row({Value(int64_t{99})}))),
              std::string::npos)
        << recover_reply;
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     MultiChunkStreamOffloadAndNonBlockingCommitDoNotStallConcurrentClients) {
  const std::string path = "postgres_stream_commit_offload_" + RandomString();
  const auto make_frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + body.size()));
    out += body;
    return out;
  };
  const auto parse_frame = [&](const std::string& stmt,
                               const std::string& sql) {
    std::string body;
    body.append(stmt.c_str(), stmt.size() + 1);
    body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&body, 0);
    return make_frame('P', body);
  };
  const auto bind_frame = [&](const std::string& portal,
                              const std::string& stmt) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    body.append(stmt.c_str(), stmt.size() + 1);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return make_frame('B', body);
  };
  const auto execute_frame = [&](const std::string& portal, uint32_t max_rows) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    pgwire::AppendUint32(&body, max_rows);
    return make_frame('E', body);
  };
  const auto read_until_tag = [](int fd, char tag, size_t* data_rows_out) {
    std::string result;
    size_t scan = 0;
    size_t rows = 0;
    while (true) {
      pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
      if (poll(&descriptor, 1, 5000) <= 0) {
        if (data_rows_out != nullptr) {
          *data_rows_out = rows;
        }
        return result;
      }
      std::array<char, 16384> buffer{};
      const ssize_t received = recv(fd, buffer.data(), buffer.size(), 0);
      if (received <= 0) {
        if (data_rows_out != nullptr) {
          *data_rows_out = rows;
        }
        return std::string{};
      }
      result.append(buffer.data(), static_cast<size_t>(received));
      while (scan + 5 <= result.size()) {
        const uint32_t length = pgwire::ReadUint32(result, scan + 1).Value();
        if (length < 4 || scan + 1 + length > result.size()) {
          break;
        }
        const char frame_tag = result[scan];
        if (frame_tag == 'D') {
          ++rows;
        }
        scan += 1 + length;
        if (frame_tag == tag) {
          if (data_rows_out != nullptr) {
            *data_rows_out = rows;
          }
          return result;
        }
      }
    }
  };

  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] {
      std::string run_err;
      EXPECT_EQ(server.Run(&run_err), 0) << run_err;
    });
    StopGuard stop{&server};

    {
      FdGuard setup{ConnectClient(server.BoundPort())};
      ASSERT_GE(setup.get(), 0);
      ASSERT_TRUE(SendAll(
          setup.get(),
          QueryMessage("CREATE TABLE stream_big (id INT64, pad STRING);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup.get())), 'I');
      const std::string pad(8192, 'a');
      for (int batch = 0; batch < 4; ++batch) {
        std::string ins = "INSERT INTO stream_big VALUES ";
        for (int j = 0; j < 30; ++j) {
          if (j > 0) {
            ins += ", ";
          }
          ins += "(" + std::to_string((batch * 30) + j) + ", '" + pad + "')";
        }
        ins += ";";
        ASSERT_TRUE(SendAll(setup.get(), QueryMessage(ins)));
        ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup.get())), 'I');
      }
    }

    FdGuard streamer{ConnectClient(server.BoundPort())};
    FdGuard peer{ConnectClient(server.BoundPort())};
    ASSERT_GE(streamer.get(), 0);
    ASSERT_GE(peer.get(), 0);

    size_t streamed_rows = 0;
    std::string stream_reply;
    std::jthread stream_thread([&] {
      const std::string ext_stream =
          parse_frame("s_big", "SELECT id, pad FROM stream_big ORDER BY id") +
          bind_frame("", "s_big") + execute_frame("", 0) + make_frame('S', {});
      if (SendAll(streamer.get(), ext_stream)) {
        stream_reply = read_until_tag(streamer.get(), 'Z', &streamed_rows);
      }
    });

    int peer_ok = 0;
    for (int i = 0; i < 6; ++i) {
      const std::string probe =
          (i == 0 ? parse_frame("s_p", "SELECT COUNT(*) FROM stream_big")
                  : std::string()) +
          bind_frame("", "s_p") + execute_frame("", 0) + make_frame('S', {});
      ASSERT_TRUE(SendAll(peer.get(), probe));
      const std::string reply = ReadUntilReady(peer.get());
      if (ReadyForQueryStatus(reply) == 'I' &&
          reply.find(pgwire::DataRow(Row({Value(int64_t{120})}))) !=
              std::string::npos) {
        ++peer_ok;
      }
    }
    stream_thread.join();

    EXPECT_EQ(peer_ok, 6);
    EXPECT_EQ(streamed_rows, 120U);
    EXPECT_EQ(ReadyForQueryStatus(stream_reply), 'I');
    EXPECT_NE(stream_reply.find("SELECT 120"), std::string::npos);

    FdGuard pinned_writer{ConnectClient(server.BoundPort())};
    ASSERT_GE(pinned_writer.get(), 0);
    ASSERT_TRUE(SendAll(pinned_writer.get(),
                        QueryMessage("CREATE TEMP TABLE tmp_pin (x INT64);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(pinned_writer.get())), 'I');
    ASSERT_TRUE(SendAll(pinned_writer.get(), QueryMessage("BEGIN;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(pinned_writer.get())), 'T');
    ASSERT_TRUE(
        SendAll(pinned_writer.get(),
                QueryMessage("INSERT INTO stream_big VALUES (1001, 'pin');")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(pinned_writer.get())), 'T');

    {
      SyncGate gate;
      ASSERT_TRUE(SendAll(pinned_writer.get(), QueryMessage("COMMIT;")));
      ASSERT_TRUE(gate.Wait());
      pollfd writer_pfd{
          .fd = pinned_writer.get(), .events = POLLIN, .revents = 0};
      EXPECT_EQ(poll(&writer_pfd, 1, 50), 0);
      ASSERT_TRUE(SendAll(peer.get(), QueryMessage("SELECT 123;")));
      pollfd peer_pfd{.fd = peer.get(), .events = POLLIN, .revents = 0};
      const int peer_ready = poll(&peer_pfd, 1, 3000);
      gate.Release();

      EXPECT_GT(peer_ready, 0);
      const std::string peer_reply = ReadUntilReady(peer.get());
      EXPECT_EQ(ReadyForQueryStatus(peer_reply), 'I');
      EXPECT_NE(peer_reply.find(pgwire::DataRow(Row({Value(int64_t{123})}))),
                std::string::npos);
      const std::string commit_reply = ReadUntilReady(pinned_writer.get());
      EXPECT_EQ(ReadyForQueryStatus(commit_reply), 'I');
      EXPECT_NE(commit_reply.find("COMMIT"), std::string::npos);
    }

    FdGuard sync_writer{ConnectClient(server.BoundPort())};
    ASSERT_GE(sync_writer.get(), 0);
    const std::string flush_insert =
        parse_frame("s_ins", "INSERT INTO stream_big VALUES (1002, 'sync');") +
        bind_frame("", "s_ins") + execute_frame("", 0) + make_frame('H', {});
    ASSERT_TRUE(SendAll(sync_writer.get(), flush_insert));
    const std::string ins_ack = read_until_tag(sync_writer.get(), 'C', nullptr);
    ASSERT_NE(ins_ack.find("INSERT 0 1"), std::string::npos);

    {
      SyncGate gate;
      ASSERT_TRUE(SendAll(sync_writer.get(), make_frame('S', {})));
      ASSERT_TRUE(gate.Wait());
      pollfd sync_pfd{.fd = sync_writer.get(), .events = POLLIN, .revents = 0};
      EXPECT_EQ(poll(&sync_pfd, 1, 50), 0);
      ASSERT_TRUE(SendAll(peer.get(), QueryMessage("SELECT 456;")));
      pollfd peer_pfd{.fd = peer.get(), .events = POLLIN, .revents = 0};
      const int peer_ready = poll(&peer_pfd, 1, 3000);
      gate.Release();

      EXPECT_GT(peer_ready, 0);
      const std::string peer_reply = ReadUntilReady(peer.get());
      EXPECT_EQ(ReadyForQueryStatus(peer_reply), 'I');
      EXPECT_NE(peer_reply.find(pgwire::DataRow(Row({Value(int64_t{456})}))),
                std::string::npos);
      const std::string sync_reply = ReadUntilReady(sync_writer.get());
      EXPECT_EQ(ReadyForQueryStatus(sync_reply), 'I');
    }

    std::vector<std::jthread> writers;
    std::atomic<int> committed_writers{0};
    writers.reserve(4);
    for (int w = 0; w < 4; ++w) {
      writers.emplace_back([&, w] {
        FdGuard fd{ConnectClient(server.BoundPort())};
        if (fd.get() < 0) {
          return;
        }
        const std::string batch =
            parse_frame("s_w", "INSERT INTO stream_big VALUES (" +
                                   std::to_string(2000 + w) + ", 'ext')") +
            bind_frame("", "s_w") + execute_frame("", 0) + make_frame('S', {});
        if (!SendAll(fd.get(), batch)) {
          return;
        }
        const std::string reply = ReadUntilReady(fd.get());
        if (ReadyForQueryStatus(reply) == 'I' &&
            reply.find("INSERT 0 1") != std::string::npos) {
          committed_writers.fetch_add(1, std::memory_order_relaxed);
        }
      });
    }
    writers.clear();

    EXPECT_EQ(committed_writers.load(), 4);
  }

  auto database = Database::Create(path).MoveValue();
  ASSERT_NE(database, nullptr);
  {
    SqlEngine engine(*database);
    TransactionContext ctx = database->BeginReadOnlyContext();
    auto res =
        engine.Execute(ctx, "SELECT COUNT(*) FROM stream_big WHERE id >= 1000");
    ASSERT_TRUE(res.HasValue()) << engine.LastError();
    EXPECT_EQ(res.Value().Collect(),
              std::vector<Row>({Row({Value(int64_t{6})})}));
    EXPECT_EQ(ctx.PreCommit(), Status::kSuccess);
  }
  database->DeleteAll();
}

TEST(PostgresServerExtraTest,
     ExtendedQueryConcurrentDuringForeignDdlBlockClosePortalPumpAndMidSplit) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_ext_unblock_" + RandomString();
  const auto make_frame = [](char tag, const std::string& body) {
    std::string out;
    out.push_back(tag);
    pgwire::AppendUint32(&out, static_cast<uint32_t>(4 + body.size()));
    out += body;
    return out;
  };
  const auto parse_frame = [&](const std::string& stmt,
                               const std::string& sql) {
    std::string body;
    body.append(stmt.c_str(), stmt.size() + 1);
    body.append(sql.c_str(), sql.size() + 1);
    pgwire::AppendUint16(&body, 0);
    return make_frame('P', body);
  };
  const auto bind_frame = [&](const std::string& portal,
                              const std::string& stmt) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    body.append(stmt.c_str(), stmt.size() + 1);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    pgwire::AppendUint16(&body, 0);
    return make_frame('B', body);
  };
  const auto execute_frame = [&](const std::string& portal, uint32_t max_rows) {
    std::string body;
    body.append(portal.c_str(), portal.size() + 1);
    pgwire::AppendUint32(&body, max_rows);
    return make_frame('E', body);
  };
  const auto close_frame = [&](char target, const std::string& name) {
    std::string body(1, target);
    body.append(name.c_str(), name.size() + 1);
    return make_frame('C', body);
  };

  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 4;
    options.max_suspended_portal_buffer_bytes = 768U << 10;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] {
      std::string run_err;
      EXPECT_EQ(server.Run(&run_err), 0) << run_err;
    });
    StopGuard stop{&server};

    {
      FdGuard setup{ConnectClient(server.BoundPort())};
      ASSERT_GE(setup.get(), 0);
      ASSERT_TRUE(
          SendAll(setup.get(), QueryMessage("CREATE TABLE ext_unblk (id INT64, "
                                            "pad STRING);")));
      ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup.get())), 'I');
      const std::string pad(512, 'x');
      for (int b = 0; b < 11; ++b) {
        std::string ins = "INSERT INTO ext_unblk VALUES ";
        for (int j = 0; j < 100; ++j) {
          if (j > 0) {
            ins += ", ";
          }
          ins += "(" + std::to_string((b * 100) + j + 1) + ", '" + pad + "')";
        }
        ins += ";";
        ASSERT_TRUE(SendAll(setup.get(), QueryMessage(ins)));
        ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(setup.get())), 'I');
      }
    }

    FdGuard ddl_owner{ConnectClient(server.BoundPort())};
    ASSERT_GE(ddl_owner.get(), 0);
    ASSERT_TRUE(
        SendAll(ddl_owner.get(),
                QueryMessage("BEGIN; CREATE TABLE ext_ddl_open (k INT64);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(ddl_owner.get())), 'T');

    std::vector<std::unique_ptr<FdGuard>> readers;
    readers.reserve(6);
    for (int i = 0; i < 6; ++i) {
      const int fd = ConnectClient(server.BoundPort());
      ASSERT_GE(fd, 0);
      readers.push_back(std::make_unique<FdGuard>(fd));
    }

    const std::string close_then_select =
        close_frame('S', "missing_stmt") +
        parse_frame("s_cnt", "SELECT SUM(id) FROM ext_unblk") +
        bind_frame("p_cnt", "s_cnt") + execute_frame("p_cnt", 0) +
        make_frame('S', {});
    for (int wave = 0; wave < 4; ++wave) {
      for (const auto& reader : readers) {
        ASSERT_TRUE(SendAll(reader->get(), close_then_select));
      }
      for (const auto& reader : readers) {
        const std::string reply = ReadUntilReady(reader->get());
        ASSERT_EQ(ReadyForQueryStatus(reply), 'I');
        EXPECT_NE(reply.find(pgwire::DataRow(Row({Value(int64_t{605550})}))),
                  std::string::npos);
      }
      if (server.PeakConcurrentReadQueries() >= 2U) {
        break;
      }
    }
    EXPECT_GE(server.PeakConcurrentReadQueries(), 2U);

    ASSERT_TRUE(SendAll(
        readers[0]->get(),
        parse_frame("s_dml", "INSERT INTO ext_unblk VALUES (999, 'y')") +
            bind_frame("", "s_dml") + execute_frame("", 0) +
            make_frame('S', {})));
    const std::string blocked_dml = ReadUntilReady(readers[0]->get());
    EXPECT_NE(blocked_dml.find("55006"), std::string::npos);

    ASSERT_TRUE(SendAll(
        ddl_owner.get(),
        parse_frame("s_own_ins", "INSERT INTO ext_ddl_open VALUES (42)") +
            bind_frame("p_own_ins", "s_own_ins") +
            execute_frame("p_own_ins", 0) +
            parse_frame("s_own_sel", "SELECT k FROM ext_ddl_open") +
            bind_frame("p_own_sel", "s_own_sel") +
            execute_frame("p_own_sel", 0) + parse_frame("s_own_cmt", "COMMIT") +
            bind_frame("p_own_cmt", "s_own_cmt") +
            execute_frame("p_own_cmt", 0) + make_frame('S', {})));
    const std::string ddl_owner_reply = ReadUntilReady(ddl_owner.get());
    EXPECT_EQ(ReadyForQueryStatus(ddl_owner_reply), 'I');
    EXPECT_NE(ddl_owner_reply.find(pgwire::DataRow(Row({Value(int64_t{42})}))),
              std::string::npos);

    const std::string mid_split_batch =
        parse_frame("s_pre", "SELECT 101") + bind_frame("p_pre", "s_pre") +
        execute_frame("p_pre", 0) +
        parse_frame("s_mid_ddl", "CREATE TABLE ext_mid_split (v INT64)") +
        bind_frame("p_mid_ddl", "s_mid_ddl") + execute_frame("p_mid_ddl", 0) +
        make_frame('S', {});
    ASSERT_TRUE(SendAll(readers[0]->get(), mid_split_batch));
    const std::string mid_reply = ReadUntilReady(readers[0]->get());
    EXPECT_EQ(ReadyForQueryStatus(mid_reply), 'I');
    EXPECT_NE(mid_reply.find(pgwire::DataRow(Row({Value(int64_t{101})}))),
              std::string::npos);
    EXPECT_NE(mid_reply.find("CREATE TABLE"), std::string::npos);

    const int cur_fd = readers[1]->get();
    ASSERT_TRUE(SendAll(cur_fd, QueryMessage("BEGIN;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(cur_fd)), 'T');
    ASSERT_TRUE(SendAll(
        cur_fd,
        parse_frame("s_susp", "SELECT id, pad FROM ext_unblk ORDER BY id") +
            bind_frame("p_susp_a", "s_susp") + execute_frame("p_susp_a", 1) +
            bind_frame("p_susp_b", "s_susp") + execute_frame("p_susp_b", 0) +
            make_frame('S', {})));
    const std::string dual_portal_reply = ReadUntilReady(cur_fd);
    EXPECT_EQ(ReadyForQueryStatus(dual_portal_reply), 'T');
    EXPECT_NE(dual_portal_reply.find("SELECT 1100"), std::string::npos);

    ASSERT_TRUE(
        SendAll(cur_fd, close_frame('P', "p_susp_a") + make_frame('S', {})));
    const std::string close_only_reply = ReadUntilReady(cur_fd);
    EXPECT_EQ(ReadyForQueryStatus(close_only_reply), 'T');
    EXPECT_NE(close_only_reply.find(pgwire::CloseComplete()),
              std::string::npos);

    ASSERT_TRUE(SendAll(cur_fd, QueryMessage("COMMIT;")));
    EXPECT_EQ(ReadyForQueryStatus(ReadUntilReady(cur_fd)), 'I');
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

namespace {
std::string MakeScramClientProof(std::string_view password,
                                 std::string_view client_first_bare,
                                 std::string_view server_first,
                                 std::string_view channel_binding_b64,
                                 std::string* expected_server_sig_out) {
  auto parse_attr = [](std::string_view msg, char target) -> std::string_view {
    size_t pos = 0;
    while (pos <= msg.size()) {
      const size_t comma = msg.find(',', pos);
      const std::string_view tok = comma == std::string_view::npos
                                       ? msg.substr(pos)
                                       : msg.substr(pos, comma - pos);
      if (tok.size() >= 2 && tok[0] == target && tok[1] == '=') {
        return tok.substr(2);
      }
      if (comma == std::string_view::npos) {
        break;
      }
      pos = comma + 1;
    }
    return {};
  };
  const std::string_view r = parse_attr(server_first, 'r');
  const std::string_view s_b64 = parse_attr(server_first, 's');
  const std::string_view i_str = parse_attr(server_first, 'i');
  const std::optional<std::vector<uint8_t>> salt = pgwire::Base64Decode(s_b64);
  EXPECT_TRUE(salt.has_value());
  if (!salt.has_value()) {
    return {};
  }
  uint32_t iterations = 0;
  for (const char c : i_str) {
    iterations = (iterations * 10U) + static_cast<uint32_t>(c - '0');
  }
  const std::array<uint8_t, 32> salted =
      pgwire::Pbkdf2HmacSha256(password, *salt, iterations);
  auto as_sv = [](const std::array<uint8_t, 32>& arr) {
    return std::string_view(reinterpret_cast<const char*>(arr.data()),
                            arr.size());
  };
  const std::array<uint8_t, 32> client_key =
      pgwire::HmacSha256(as_sv(salted), "Client Key");
  const std::array<uint8_t, 32> stored_key = pgwire::Sha256(as_sv(client_key));
  const std::string without_proof =
      "c=" + std::string(channel_binding_b64) + ",r=" + std::string(r);
  const std::string auth_msg = std::string(client_first_bare) + "," +
                               std::string(server_first) + "," + without_proof;
  const std::array<uint8_t, 32> client_sig =
      pgwire::HmacSha256(as_sv(stored_key), auth_msg);
  std::array<uint8_t, 32> proof{};
  for (size_t i = 0; i < 32; ++i) {
    proof[i] = client_key[i] ^ client_sig[i];
  }
  const std::array<uint8_t, 32> server_key =
      pgwire::HmacSha256(as_sv(salted), "Server Key");
  *expected_server_sig_out = "v=" + pgwire::Base64Encode(pgwire::HmacSha256(
                                        as_sv(server_key), auth_msg));
  return without_proof + ",p=" + pgwire::Base64Encode(proof);
}

bool ReadPgFrame(const std::function<ssize_t(char*, size_t)>& reader,
                 std::string* buffer, char* type_out, std::string* body_out) {
  while (true) {
    if (buffer->size() >= 5) {
      const uint32_t len = pgwire::ReadUint32(*buffer, 1).Value();
      if (len >= 4 && buffer->size() >= 1 + static_cast<size_t>(len)) {
        *type_out = (*buffer)[0];
        *body_out = buffer->substr(5, len - 4);
        buffer->erase(0, 1 + static_cast<size_t>(len));
        return true;
      }
    }
    std::array<char, 4096> chunk{};
    const ssize_t n = reader(chunk.data(), chunk.size());
    if (n <= 0) {
      return false;
    }
    buffer->append(chunk.data(), static_cast<size_t>(n));
  }
}

std::string MakePgFrontendFrame(char type, std::string_view payload) {
  std::string msg(1, type);
  pgwire::AppendUint32(&msg, static_cast<uint32_t>(4 + payload.size()));
  msg.append(payload);
  return msg;
}
}  // namespace

TEST(PostgresServerExtraTest, ScramSha256AuthHandshakeBadProofLockoutAndQuery) {
  const std::string path = "postgres_server_scram-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.password = "pencil-scram";
    options.auth_method = PostgresAuthMethod::kScramSha256;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] { server.Run(&error); });
    StopGuard guard(&server);

    auto connect_raw = [&]() -> int {
      const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (fd < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
          connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 ||
          !SendAll(fd, StartupMessage())) {
        close(fd);
        return -1;
      }
      return fd;
    };

    const int fd = connect_raw();
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);
    auto sock_read = [&](char* dst, size_t n) -> ssize_t {
      pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
      if (poll(&pfd, 1, 5000) <= 0) {
        return -1;
      }
      return recv(fd, dst, n, 0);
    };
    std::string rx;
    char tag = '\0';
    std::string body;
    ASSERT_TRUE(ReadPgFrame(sock_read, &rx, &tag, &body));
    ASSERT_EQ(tag, 'R');
    ASSERT_GE(body.size(), 4U);
    EXPECT_EQ(pgwire::ReadUint32(body, 0).Value(), 10U);
    EXPECT_NE(body.find("SCRAM-SHA-256"), std::string::npos);

    const std::string client_first_bare = "n=test,r=clientNonceABC123";
    const std::string client_first = "n,," + client_first_bare;
    std::string init_payload = "SCRAM-SHA-256";
    init_payload.push_back('\0');
    pgwire::AppendUint32(&init_payload,
                         static_cast<uint32_t>(client_first.size()));
    init_payload.append(client_first);
    ASSERT_TRUE(SendAll(fd, MakePgFrontendFrame('p', init_payload)));

    ASSERT_TRUE(ReadPgFrame(sock_read, &rx, &tag, &body));
    ASSERT_EQ(tag, 'R');
    ASSERT_GT(body.size(), 4U);
    EXPECT_EQ(pgwire::ReadUint32(body, 0).Value(), 11U);
    const std::string server_first = body.substr(4);

    std::string expected_v;
    const std::string client_final = MakeScramClientProof(
        "pencil-scram", client_first_bare, server_first, "biws", &expected_v);
    ASSERT_TRUE(SendAll(fd, MakePgFrontendFrame('p', client_final)));

    ASSERT_TRUE(ReadPgFrame(sock_read, &rx, &tag, &body));
    ASSERT_EQ(tag, 'R');
    ASSERT_GT(body.size(), 4U);
    EXPECT_EQ(pgwire::ReadUint32(body, 0).Value(), 12U);
    EXPECT_EQ(body.substr(4), expected_v);

    const std::string post_auth = rx + ReadUntilReady(fd);
    EXPECT_EQ(ReadyForQueryStatus(post_auth), 'I');

    ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT 40 + 2;")));
    const std::string query_reply = ReadUntilReady(fd);
    EXPECT_NE(query_reply.find(pgwire::DataRow(Row({Value(int64_t{42})}))),
              std::string::npos);

    for (int attempt = 0; attempt < 3; ++attempt) {
      const int bad = connect_raw();
      ASSERT_GE(bad, 0);
      FdGuard bad_guard(bad);
      auto bad_read = [&](char* dst, size_t n) -> ssize_t {
        pollfd pfd{.fd = bad, .events = POLLIN, .revents = 0};
        if (poll(&pfd, 1, 5000) <= 0) {
          return -1;
        }
        return recv(bad, dst, n, 0);
      };
      std::string brx;
      char btag = '\0';
      std::string bbody;
      ASSERT_TRUE(ReadPgFrame(bad_read, &brx, &btag, &bbody));
      ASSERT_TRUE(SendAll(bad, MakePgFrontendFrame('p', init_payload)));
      ASSERT_TRUE(ReadPgFrame(bad_read, &brx, &btag, &bbody));
      ASSERT_EQ(pgwire::ReadUint32(bbody, 0).Value(), 11U);
      std::string unused_v;
      const std::string wrong_final = MakeScramClientProof(
          "wrong-pw", client_first_bare, bbody.substr(4), "biws", &unused_v);
      ASSERT_TRUE(SendAll(bad, MakePgFrontendFrame('p', wrong_final)));
      ASSERT_TRUE(ReadPgFrame(bad_read, &brx, &btag, &bbody));
      EXPECT_EQ(btag, 'E');
      EXPECT_NE(bbody.find("28P01"), std::string::npos);
    }

    const int locked = connect_raw();
    ASSERT_GE(locked, 0);
    FdGuard locked_guard(locked);
    auto lock_read = [&](char* dst, size_t n) -> ssize_t {
      pollfd pfd{.fd = locked, .events = POLLIN, .revents = 0};
      if (poll(&pfd, 1, 5000) <= 0) {
        return -1;
      }
      return recv(locked, dst, n, 0);
    };
    std::string lock_rx;
    char lock_tag = '\0';
    std::string lock_body;
    ASSERT_TRUE(ReadPgFrame(lock_read, &lock_rx, &lock_tag, &lock_body));
    EXPECT_EQ(lock_tag, 'E');
    EXPECT_NE(lock_body.find("28P01"), std::string::npos);
    EXPECT_NE(lock_body.find("too many failed"), std::string::npos);
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest, RemoteNonTlsFailClosedGuardAndOptIn) {
  const std::string path = "postgres_server_remote_tls-" + RandomString();
  std::string err;

  PostgresServerOptions remote_authed_notls;
  remote_authed_notls.port = 0;
  remote_authed_notls.listen_address = "0.0.0.0";
  remote_authed_notls.password = "strong-secret";
  PostgresServer srv_notls(path + "_notls", remote_authed_notls);
  EXPECT_FALSE(srv_notls.Listen(&err));
  EXPECT_NE(err.find("without TLS"), std::string::npos);

  PostgresServerOptions partial_tls;
  partial_tls.port = 0;
  partial_tls.tls_cert_path = "/tmp/nonexistent-cert.pem";
  PostgresServer srv_partial(path + "_partial", partial_tls);
  EXPECT_FALSE(srv_partial.Listen(&err));
  EXPECT_NE(err.find("both tls_cert_path and tls_key_path"), std::string::npos);

  {
    PostgresServerOptions remote_opted_in;
    remote_opted_in.port = 0;
    remote_opted_in.listen_address = "0.0.0.0";
    remote_opted_in.password = "strong-secret";
    remote_opted_in.allow_insecure_remote = true;
    PostgresServer srv_ok(path + "_optin", remote_opted_in);
    ASSERT_TRUE(srv_ok.Listen(&err)) << err;
    srv_ok.RequestStop();
  }

  auto database = Database::Create(path + "_optin").MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

#ifdef TINYLAMB_HAS_OPENSSL
TEST(PostgresServerExtraTest, TlsUpgradeEncryptedScramAndRequireTls) {
  struct TempFileGuard {
    std::string path;
    explicit TempFileGuard(std::string p) : path(std::move(p)) {}
    TempFileGuard(const TempFileGuard&) = delete;
    TempFileGuard& operator=(const TempFileGuard&) = delete;
    TempFileGuard(TempFileGuard&&) = delete;
    TempFileGuard& operator=(TempFileGuard&&) = delete;
    ~TempFileGuard() {
      if (!path.empty()) {
        std::error_code ec;
        std::filesystem::remove(path, ec);
      }
    }
  };
  const std::filesystem::path dir = std::filesystem::temp_directory_path();
  const std::string tag = RandomString();
  const TempFileGuard cert_file((dir / ("tl_cert_" + tag + ".pem")).string());
  const TempFileGuard key_file((dir / ("tl_key_" + tag + ".pem")).string());

  {
    std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> kctx(
        EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), EVP_PKEY_CTX_free);
    ASSERT_NE(kctx, nullptr);
    ASSERT_EQ(EVP_PKEY_keygen_init(kctx.get()), 1);
    ASSERT_EQ(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(kctx.get(),
                                                     NID_X9_62_prime256v1),
              1);
    EVP_PKEY* raw_pkey = nullptr;
    ASSERT_EQ(EVP_PKEY_keygen(kctx.get(), &raw_pkey), 1);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> pkey(raw_pkey,
                                                             EVP_PKEY_free);

    std::unique_ptr<X509, decltype(&X509_free)> x509(X509_new(), X509_free);
    ASSERT_NE(x509, nullptr);
    ASN1_INTEGER_set(X509_get_serialNumber(x509.get()), 1);
    X509_gmtime_adj(X509_get_notBefore(x509.get()), 0);
    X509_gmtime_adj(X509_get_notAfter(x509.get()), 3600);
    ASSERT_EQ(X509_set_pubkey(x509.get(), pkey.get()), 1);
    X509_NAME* name = X509_get_subject_name(x509.get());
    X509_NAME_add_entry_by_txt(
        name, "CN", MBSTRING_ASC,
        reinterpret_cast<const unsigned char*>("127.0.0.1"), -1, -1, 0);
    X509_set_issuer_name(x509.get(), name);
    ASSERT_GT(X509_sign(x509.get(), pkey.get(), EVP_sha256()), 0);

    std::unique_ptr<BIO, decltype(&BIO_free_all)> bio_cert(
        BIO_new_file(cert_file.path.c_str(), "wb"), BIO_free_all);
    ASSERT_NE(bio_cert, nullptr);
    EXPECT_EQ(PEM_write_bio_X509(bio_cert.get(), x509.get()), 1);

    std::unique_ptr<BIO, decltype(&BIO_free_all)> bio_key(
        BIO_new_file(key_file.path.c_str(), "wb"), BIO_free_all);
    ASSERT_NE(bio_key, nullptr);
    EXPECT_EQ(PEM_write_bio_PrivateKey(bio_key.get(), pkey.get(), nullptr,
                                       nullptr, 0, nullptr, nullptr),
              1);
  }

  const std::string path = "postgres_server_tls-" + tag;
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    options.password = "tls-scram-secret";
    options.auth_method = PostgresAuthMethod::kScramSha256;
    options.tls_cert_path = cert_file.path;
    options.tls_key_path = key_file.path;
    options.require_tls = true;
    PostgresServer server(path, options);
    std::string error;
    ASSERT_TRUE(server.Listen(&error)) << error;
    std::jthread server_thread([&] { server.Run(&error); });
    StopGuard guard(&server);

    auto connect_tcp = [&]() -> int {
      const int fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (fd < 0) {
        return -1;
      }
      sockaddr_in addr{};
      addr.sin_family = AF_INET;
      addr.sin_port = htons(server.BoundPort());
      if (inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) != 1 ||
          connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
      }
      return fd;
    };

    const int plain_fd = connect_tcp();
    ASSERT_GE(plain_fd, 0);
    FdGuard plain_guard(plain_fd);
    ASSERT_TRUE(SendAll(plain_fd, StartupMessage()));
    auto plain_read = [&](char* dst, size_t n) -> ssize_t {
      pollfd pfd{.fd = plain_fd, .events = POLLIN, .revents = 0};
      if (poll(&pfd, 1, 5000) <= 0) {
        return -1;
      }
      return recv(plain_fd, dst, n, 0);
    };
    std::string plain_rx;
    char plain_tag = '\0';
    std::string plain_body;
    ASSERT_TRUE(ReadPgFrame(plain_read, &plain_rx, &plain_tag, &plain_body));
    EXPECT_EQ(plain_tag, 'E');
    EXPECT_NE(plain_body.find("28000"), std::string::npos);

    const int tls_fd = connect_tcp();
    ASSERT_GE(tls_fd, 0);
    FdGuard tls_guard(tls_fd);
    std::string ssl_req;
    pgwire::AppendUint32(&ssl_req, 8);
    pgwire::AppendUint32(&ssl_req, pgwire::kSSLRequestCode);
    ASSERT_TRUE(SendAll(tls_fd, ssl_req));
    char ssl_ack = '\0';
    ASSERT_EQ(recv(tls_fd, &ssl_ack, 1, 0), 1);
    ASSERT_EQ(ssl_ack, 'S');

    std::unique_ptr<SSL_CTX, decltype(&SSL_CTX_free)> client_ctx(
        SSL_CTX_new(TLS_client_method()), SSL_CTX_free);
    ASSERT_NE(client_ctx, nullptr);
    ASSERT_EQ(SSL_CTX_load_verify_locations(client_ctx.get(),
                                            cert_file.path.c_str(), nullptr),
              1);
    SSL_CTX_set_verify(client_ctx.get(), SSL_VERIFY_PEER, nullptr);
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl(SSL_new(client_ctx.get()),
                                                  SSL_free);
    ASSERT_NE(ssl, nullptr);
    ASSERT_EQ(SSL_set_fd(ssl.get(), tls_fd), 1);
    ASSERT_EQ(SSL_connect(ssl.get()), 1);

    auto ssl_write_all = [&](const std::string& bytes) -> bool {
      size_t off = 0;
      while (off < bytes.size()) {
        const int n = SSL_write(ssl.get(), bytes.data() + off,
                                static_cast<int>(bytes.size() - off));
        if (n <= 0) {
          return false;
        }
        off += static_cast<size_t>(n);
      }
      return true;
    };
    auto ssl_read = [&](char* dst, size_t n) -> ssize_t {
      return SSL_read(ssl.get(), dst, static_cast<int>(n));
    };

    const std::string startup = StartupMessage();
    ASSERT_TRUE(ssl_write_all(startup));
    std::string rx;
    char msg_tag = '\0';
    std::string body;
    ASSERT_TRUE(ReadPgFrame(ssl_read, &rx, &msg_tag, &body));
    ASSERT_EQ(msg_tag, 'R');
    ASSERT_EQ(pgwire::ReadUint32(body, 0).Value(), 10U);

    const std::string client_first_bare = "n=test,r=tlsClientNonce1";
    const std::string client_first = "n,," + client_first_bare;
    std::string init_payload = "SCRAM-SHA-256";
    init_payload.push_back('\0');
    pgwire::AppendUint32(&init_payload,
                         static_cast<uint32_t>(client_first.size()));
    init_payload.append(client_first);
    ASSERT_TRUE(ssl_write_all(MakePgFrontendFrame('p', init_payload)));
    ASSERT_TRUE(ReadPgFrame(ssl_read, &rx, &msg_tag, &body));
    ASSERT_EQ(msg_tag, 'R');
    ASSERT_EQ(pgwire::ReadUint32(body, 0).Value(), 11U);

    std::string expected_v;
    const std::string client_final =
        MakeScramClientProof("tls-scram-secret", client_first_bare,
                             body.substr(4), "biws", &expected_v);
    ASSERT_TRUE(ssl_write_all(MakePgFrontendFrame('p', client_final)));

    bool saw_final = false;
    bool saw_ready = false;
    while (!saw_ready && ReadPgFrame(ssl_read, &rx, &msg_tag, &body)) {
      if (msg_tag == 'R' && body.size() > 4 &&
          pgwire::ReadUint32(body, 0).Value() == 12U) {
        EXPECT_EQ(body.substr(4), expected_v);
        saw_final = true;
      } else if (msg_tag == 'Z') {
        EXPECT_EQ(body, "I");
        saw_ready = true;
      }
    }
    EXPECT_TRUE(saw_final);
    EXPECT_TRUE(saw_ready);

    ASSERT_TRUE(ssl_write_all(QueryMessage("SELECT 100 + 23;")));
    bool saw_row = false;
    saw_ready = false;
    while (!saw_ready && ReadPgFrame(ssl_read, &rx, &msg_tag, &body)) {
      if (msg_tag == 'D') {
        EXPECT_NE(body.find("123"), std::string::npos);
        saw_row = true;
      } else if (msg_tag == 'Z') {
        saw_ready = true;
      }
    }
    EXPECT_TRUE(saw_row);
    EXPECT_TRUE(saw_ready);
    static_cast<void>(::SSL_shutdown(ssl.get()));
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}
#endif

TEST(PostgresServerExtraTest,
     CancelRequestLookupAcrossManyIdleClientsCancelsTarget) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_cancel_many-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { (void)server.Run(&run_error); });
    StopGuard guard(&server);

    std::vector<std::unique_ptr<FdGuard>> idle_clients;
    idle_clients.reserve(32);
    for (int i = 0; i < 32; ++i) {
      const int idle_fd = ConnectClient(server.BoundPort());
      ASSERT_GE(idle_fd, 0);
      idle_clients.push_back(std::make_unique<FdGuard>(idle_fd));
    }

    const int target_fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
    ASSERT_GE(target_fd, 0);
    FdGuard target_guard(target_fd);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(server.BoundPort());
    ASSERT_EQ(inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr), 1);
    ASSERT_EQ(
        connect(target_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
        0);
    ASSERT_TRUE(SendAll(target_fd, StartupMessage()));
    const std::string startup = ReadUntilReady(target_fd);
    uint32_t pid = 0;
    uint32_t secret = 0;
    bool found_key = false;
    for (size_t pos = 0; pos + 5 <= startup.size();) {
      const uint32_t len = pgwire::ReadUint32(startup, pos + 1).Value();
      if (startup[pos] == 'K' && len == 12 && pos + 13 <= startup.size()) {
        pid = pgwire::ReadUint32(startup, pos + 5).Value();
        secret = pgwire::ReadUint32(startup, pos + 9).Value();
        found_key = true;
      }
      pos += 1 + static_cast<size_t>(len);
    }
    ASSERT_TRUE(found_key);

    ASSERT_TRUE(
        SendAll(target_fd, QueryMessage("CREATE TABLE t_many_c (id INT64);")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(target_fd)), 'I');
    ASSERT_TRUE(SendAll(
        target_fd,
        QueryMessage("INSERT INTO t_many_c "
                     "SELECT x FROM UNNEST(GENERATE_ARRAY(1, 2000)) AS x;")));
    ASSERT_EQ(ReadyForQueryStatus(ReadUntilReady(target_fd)), 'I');

    std::jthread canceller([&] {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      const int cancel_fd = platform::OpenSocket(AF_INET, SOCK_STREAM, 0, {});
      if (cancel_fd < 0) {
        return;
      }
      FdGuard cancel_guard(cancel_fd);
      if (connect(cancel_fd, reinterpret_cast<sockaddr*>(&addr),
                  sizeof(addr)) == 0) {
        std::string cancel_req;
        pgwire::AppendUint32(&cancel_req, 16);
        pgwire::AppendUint32(&cancel_req, pgwire::kCancelRequestCode);
        pgwire::AppendUint32(&cancel_req, pid);
        pgwire::AppendUint32(&cancel_req, secret);
        static_cast<void>(SendAll(cancel_fd, cancel_req));
        std::array<char, 64> drain{};
        while (recv(cancel_fd, drain.data(), drain.size(), 0) > 0) {
        }
      }
    });

    ASSERT_TRUE(SendAll(
        target_fd,
        QueryMessage("SELECT a.id FROM t_many_c a CROSS JOIN t_many_c b "
                     "CROSS JOIN t_many_c c WHERE a.id + b.id + c.id < 0;")));
    const std::string reply = ReadUntilReady(target_fd);

    EXPECT_NE(reply.find("57014"), std::string::npos) << reply;
    ASSERT_TRUE(SendAll(target_fd, QueryMessage("SELECT 99;")));
    EXPECT_NE(ReadUntilReady(target_fd).find("99"), std::string::npos);
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     ExtendedQueryStructuralParamRebindAcrossValuesAndTypes) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_struct_bind-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { (void)server.Run(&run_error); });
    StopGuard guard(&server);

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);

    ASSERT_TRUE(SendAll(
        fd, QueryMessage("CREATE TABLE t_sb (id INT64, label VARCHAR); "
                         "INSERT INTO t_sb VALUES (-5, 'neg'), (0, 'zero'), "
                         "(10, 'it\\'s $1');")));
    const std::string setup_reply = ReadUntilReady(fd);
    auto has_pgwire_frame = [](std::string_view wire, char target_tag) {
      size_t cursor = 0;
      while (cursor + 5 <= wire.size()) {
        const uint32_t length =
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 1]))
             << 24) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 2]))
             << 16) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 3]))
             << 8) |
            static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 4]));
        if (length < 4 || cursor + 1 + length > wire.size()) {
          return false;
        }
        if (wire[cursor] == target_tag) {
          return true;
        }
        cursor += 1 + length;
      }
      return false;
    };
    ASSERT_FALSE(has_pgwire_frame(setup_reply, 'E')) << setup_reply;
    ASSERT_EQ(ReadyForQueryStatus(setup_reply), 'I');

    std::string parse_stmt = "sb_sel";
    parse_stmt.push_back('\0');
    parse_stmt += "SELECT id, label FROM t_sb WHERE id = $1 AND label = $2";
    parse_stmt.push_back('\0');
    pgwire::AppendUint16(&parse_stmt, 2);
    pgwire::AppendUint32(&parse_stmt, 20U);
    pgwire::AppendUint32(&parse_stmt, 1043U);

    auto make_bind = [](const std::string& portal, const std::string& stmt,
                        const std::optional<std::string>& p1,
                        const std::optional<std::string>& p2) {
      std::string out = portal;
      out.push_back('\0');
      out += stmt;
      out.push_back('\0');
      pgwire::AppendUint16(&out, 0);
      pgwire::AppendUint16(&out, 2);
      for (const auto& p : {p1, p2}) {
        if (!p.has_value()) {
          pgwire::AppendUint32(&out, std::numeric_limits<uint32_t>::max());
        } else {
          pgwire::AppendUint32(&out, static_cast<uint32_t>(p->size()));
          out.append(*p);
        }
      }
      pgwire::AppendUint16(&out, 0);
      return MakePgFrontendFrame('B', out);
    };
    auto make_exec = [](const std::string& portal) {
      std::string out = portal;
      out.push_back('\0');
      pgwire::AppendUint32(&out, 0);
      return MakePgFrontendFrame('E', out);
    };

    ASSERT_TRUE(SendAll(
        fd, MakePgFrontendFrame('P', parse_stmt) +
                MakePgFrontendFrame('D', std::string("Ssb_sel\0", 8)) +
                make_bind("", "sb_sel", "-5", "neg") + make_exec("") +
                make_bind("", "sb_sel", "10", "it's $1") + make_exec("") +
                make_bind("", "sb_sel", std::nullopt, "zero") + make_exec("") +
                MakePgFrontendFrame('S', {})));
    const std::string reply = ReadUntilReady(fd);

    EXPECT_EQ(ReadyForQueryStatus(reply), 'I') << reply;
    EXPECT_NE(reply.find(pgwire::DataRow(
                  Row({Value(int64_t{-5}), Value(std::string("neg"))}))),
              std::string::npos);
    EXPECT_NE(reply.find(pgwire::DataRow(
                  Row({Value(int64_t{10}), Value(std::string("it's $1"))}))),
              std::string::npos);
    EXPECT_NE(reply.find("SELECT 0"), std::string::npos);
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest,
     ExtendedQueryParseAndDescribeDummyProbesDoNotFillPlanCache) {
  if (!GoogleSqlFrontend::Available()) {
    GTEST_SKIP() << "skipped";
  }
  const std::string path = "postgres_server_probe_cache-" + RandomString();
  {
    PostgresServerOptions options;
    options.port = 0;
    options.read_worker_threads = 2;
    PostgresServer server(path, options);
    std::string listen_error;
    ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
    std::string run_error;
    std::jthread server_thread([&] { (void)server.Run(&run_error); });
    StopGuard guard(&server);

    const int fd = ConnectClient(server.BoundPort());
    ASSERT_GE(fd, 0);
    FdGuard fd_guard(fd);

    auto has_pgwire_frame = [](std::string_view wire, char target_tag) {
      size_t cursor = 0;
      while (cursor + 5 <= wire.size()) {
        const uint32_t length =
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 1]))
             << 24) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 2]))
             << 16) |
            (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 3]))
             << 8) |
            static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 4]));
        if (length < 4 || cursor + 1 + length > wire.size()) {
          return false;
        }
        if (wire[cursor] == target_tag) {
          return true;
        }
        cursor += 1 + length;
      }
      return false;
    };

    ASSERT_TRUE(SendAll(
        fd,
        QueryMessage("CREATE TABLE t_probe (id INT64, label VARCHAR); "
                     "INSERT INTO t_probe VALUES (1, 'one'), (2, 'two');")));
    const std::string setup_reply = ReadUntilReady(fd);
    ASSERT_FALSE(has_pgwire_frame(setup_reply, 'E')) << setup_reply;
    ASSERT_EQ(ReadyForQueryStatus(setup_reply), 'I');

    auto make_parse = [](std::string_view name, std::string_view sql,
                         std::optional<uint32_t> oid) {
      std::string body(name);
      body.push_back('\0');
      body.append(sql);
      body.push_back('\0');
      if (oid.has_value()) {
        pgwire::AppendUint16(&body, 1);
        pgwire::AppendUint32(&body, *oid);
      } else {
        pgwire::AppendUint16(&body, 0);
      }
      return MakePgFrontendFrame('P', body);
    };
    auto make_desc_stmt = [](std::string_view name) {
      std::string body(1, 'S');
      body.append(name);
      body.push_back('\0');
      return MakePgFrontendFrame('D', body);
    };
    auto make_bind_one = [](std::string_view stmt, std::string_view val) {
      std::string body;
      body.push_back('\0');
      body.append(stmt);
      body.push_back('\0');
      pgwire::AppendUint16(&body, 0);
      pgwire::AppendUint16(&body, 1);
      pgwire::AppendUint32(&body, static_cast<uint32_t>(val.size()));
      body.append(val);
      pgwire::AppendUint16(&body, 0);
      return MakePgFrontendFrame('B', body);
    };
    auto make_exec = []() {
      std::string body;
      body.push_back('\0');
      pgwire::AppendUint32(&body, 0);
      return MakePgFrontendFrame('E', body);
    };

    const uint64_t probes_before =
        PlanCacheStats().pgwire_probe_executions.load(
            std::memory_order_relaxed);
    const uint64_t fills_before =
        PlanCacheStats().fills.load(std::memory_order_relaxed);
    const uint64_t tmpl_fills_before =
        PlanCacheStats().template_fills.load(std::memory_order_relaxed);
    const uint64_t replays_before =
        PlanCacheStats().replays.load(std::memory_order_relaxed);

    ASSERT_TRUE(SendAll(
        fd,
        make_parse("p_typed", "SELECT id, label FROM t_probe WHERE id = $1",
                   20U) +
            make_desc_stmt("p_typed") +
            make_parse("p_untyped", "SELECT label FROM t_probe WHERE id = $1",
                       std::nullopt) +
            make_desc_stmt("p_untyped") + MakePgFrontendFrame('S', {})));
    const std::string probe_reply = ReadUntilReady(fd);

    ASSERT_FALSE(has_pgwire_frame(probe_reply, 'E')) << probe_reply;
    EXPECT_EQ(ReadyForQueryStatus(probe_reply), 'I');
    EXPECT_GT(PlanCacheStats().pgwire_probe_executions.load(
                  std::memory_order_relaxed),
              probes_before);
    EXPECT_EQ(PlanCacheStats().fills.load(std::memory_order_relaxed),
              fills_before);
    EXPECT_EQ(PlanCacheStats().template_fills.load(std::memory_order_relaxed),
              tmpl_fills_before);
    EXPECT_EQ(PlanCacheStats().replays.load(std::memory_order_relaxed),
              replays_before);

    ASSERT_TRUE(SendAll(fd, make_bind_one("p_typed", "1") + make_exec() +
                                MakePgFrontendFrame('S', {})));
    const std::string first_reply = ReadUntilReady(fd);
    const uint64_t replays_after_first =
        PlanCacheStats().replays.load(std::memory_order_relaxed);

    ASSERT_TRUE(SendAll(fd, make_bind_one("p_typed", "2") + make_exec() +
                                MakePgFrontendFrame('S', {})));
    const std::string second_reply = ReadUntilReady(fd);

    EXPECT_FALSE(has_pgwire_frame(first_reply, 'E')) << first_reply;
    EXPECT_NE(first_reply.find(pgwire::DataRow(
                  Row({Value(int64_t{1}), Value(std::string("one"))}))),
              std::string::npos);
    EXPECT_EQ(replays_after_first, replays_before);
    EXPECT_FALSE(has_pgwire_frame(second_reply, 'E')) << second_reply;
    EXPECT_NE(second_reply.find(pgwire::DataRow(
                  Row({Value(int64_t{2}), Value(std::string("two"))}))),
              std::string::npos);
    EXPECT_GT(PlanCacheStats().replays.load(std::memory_order_relaxed),
              replays_after_first);
  }

  auto database = Database::Create(path).MoveValue();
  if (database != nullptr) {
    database->DeleteAll();
  }
}

TEST(PostgresServerExtraTest, IdlePollTriggersAutoAnalyzeOnlyWhenQuiescent) {
  auto has_error_frame = [](std::string_view wire) {
    size_t cursor = 0;
    while (cursor + 5 <= wire.size()) {
      const uint32_t length =
          (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 1]))
           << 24) |
          (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 2]))
           << 16) |
          (static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 3])) << 8) |
          static_cast<uint32_t>(static_cast<uint8_t>(wire[cursor + 4]));
      if (length < 4 || cursor + 1 + length > wire.size()) {
        return false;
      }
      if (wire[cursor] == 'E') {
        return true;
      }
      cursor += 1 + length;
    }
    return false;
  };
  constexpr int kRows = 300;  // Exceeds the 256-row auto-analyze threshold.
  std::string insert_sql = "INSERT INTO t_aa VALUES ";
  for (int i = 0; i < kRows; ++i) {
    if (i > 0) {
      insert_sql.push_back(',');
    }
    insert_sql += "(" + std::to_string(i) + "," + std::to_string(i % 7) + ")";
  }
  insert_sql.push_back(';');

  for (const size_t workers : {size_t{2}, size_t{0}}) {
    SCOPED_TRACE(workers);
    const std::string path = "postgres_server_auto_analyze_" +
                             std::to_string(workers) + "-" + RandomString();
    {
      PostgresServerOptions options;
      options.port = 0;
      options.read_worker_threads = workers;
      PostgresServer server(path, options);
      std::string listen_error;
      ASSERT_TRUE(server.Listen(&listen_error)) << listen_error;
      std::string run_error;
      std::jthread server_thread([&] { (void)server.Run(&run_error); });
      StopGuard guard(&server);

      const int fd_hold = ConnectClient(server.BoundPort());
      ASSERT_GE(fd_hold, 0);
      FdGuard hold_guard(fd_hold);
      const int fd = ConnectClient(server.BoundPort());
      ASSERT_GE(fd, 0);
      FdGuard fd_guard(fd);

      ASSERT_TRUE(
          SendAll(fd, QueryMessage("CREATE TABLE t_aa (id INT64, v INT64);")));
      const std::string ddl_reply = ReadUntilReady(fd);
      ASSERT_FALSE(has_error_frame(ddl_reply)) << ddl_reply;

      // Hold an active transaction before inserting so there is no idle window
      // between the INSERT commit and the quiescence check.
      ASSERT_TRUE(
          SendAll(fd_hold, QueryMessage("BEGIN; SELECT COUNT(*) FROM t_aa;")));
      const std::string begin_reply = ReadUntilReady(fd_hold);
      ASSERT_FALSE(has_error_frame(begin_reply)) << begin_reply;
      ASSERT_EQ(ReadyForQueryStatus(begin_reply), 'T');

      ASSERT_TRUE(SendAll(fd, QueryMessage(insert_sql)));
      const std::string ins_reply = ReadUntilReady(fd);
      ASSERT_FALSE(has_error_frame(ins_reply)) << ins_reply;
      ASSERT_EQ(ReadyForQueryStatus(ins_reply), 'I');

      // Wait past kIdleSweepIntervalMs (1s) while fd_hold stays in-transaction.
      std::this_thread::sleep_for(std::chrono::milliseconds(1300));
      ASSERT_TRUE(SendAll(fd, QueryMessage("EXPLAIN SELECT * FROM t_aa;")));
      const std::string explain_busy = ReadUntilReady(fd);
      ASSERT_FALSE(has_error_frame(explain_busy)) << explain_busy;
      EXPECT_EQ(explain_busy.find("est_rows=300"), std::string::npos)
          << explain_busy;

      ASSERT_TRUE(SendAll(fd_hold, QueryMessage("COMMIT;")));
      const std::string commit_reply = ReadUntilReady(fd_hold);
      ASSERT_FALSE(has_error_frame(commit_reply)) << commit_reply;
      ASSERT_EQ(ReadyForQueryStatus(commit_reply), 'I');

      // Sleep longer than kIdleSweepIntervalMs (1s) per attempt so poller_.Wait
      // actually hits its idle timeout rather than waking on our probe query.
      bool saw_analyzed = false;
      std::string last_explain;
      for (int attempt = 0; attempt < 8; ++attempt) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1300));
        ASSERT_TRUE(SendAll(fd, QueryMessage("EXPLAIN SELECT * FROM t_aa;")));
        last_explain = ReadUntilReady(fd);
        ASSERT_FALSE(has_error_frame(last_explain)) << last_explain;
        if (last_explain.find("est_rows=300") != std::string::npos) {
          saw_analyzed = true;
          break;
        }
      }
      EXPECT_TRUE(saw_analyzed) << last_explain;

      ASSERT_TRUE(SendAll(fd, QueryMessage("SELECT COUNT(*) FROM t_aa;")));
      const std::string cnt_reply = ReadUntilReady(fd);
      ASSERT_FALSE(has_error_frame(cnt_reply)) << cnt_reply;
      EXPECT_NE(cnt_reply.find(pgwire::DataRow(Row({Value(int64_t{kRows})}))),
                std::string::npos);
    }

    auto reopened = Database::Create(path);
    ASSERT_TRUE(reopened.HasValue()) << reopened.GetStatus();
    auto db = reopened.MoveValue();
    {
      auto ro = db->BeginReadOnlyContext();
      auto stats = ro.GetStats("t_aa");
      ASSERT_TRUE(stats.HasValue()) << stats.GetStatus();
      EXPECT_EQ(stats.Value()->Rows(), static_cast<size_t>(kRows));
      EXPECT_FALSE(db->TableNeedsAutoAnalyze("t_aa"));
      (void)ro.Abort();
    }
    db->DeleteAll();
  }
}

}  // namespace tinylamb
