/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_POSTGRES_SERVER_HPP
#define TINYLAMB_POSTGRES_SERVER_HPP

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "common/constants.hpp"

namespace tinylamb {

class QueryResult;

Status DrainCommandResult(QueryResult& result, int64_t* affected_rows);

enum class PostgresAuthMethod {
  kCleartext,
  kScramSha256,
};

struct PostgresServerOptions {
  std::string listen_address{"127.0.0.1"};
  uint16_t port{54321};
  int backlog{128};
  size_t max_message_bytes{static_cast<size_t>(16U * 1024U * 1024U)};
  // Shared pool for snapshot reads, ordinary DML/transaction messages,
  // Extended Query batches, and multi-chunk result streaming. One task per
  // session is in flight. TEMP/UDF sessions and DDL retain the frontend's
  // thread-local affinity on the event loop.
  // Unset selects available CPU concurrency (clamped to 1..kMaxReadWorkers); an
  // explicit 0 starts no worker threads (reads, DML/transactions, and cleanup
  // tasks all run inline on the event loop; SQLSTATE 53000 is only returned if
  // a worker-dispatched task races with server shutdown).
  std::optional<size_t> read_worker_threads{};
  // Connections beyond this limit are rejected with FATAL SQLSTATE 53300
  // ("too many connections") before closing the socket.
  size_t max_connections{1024};
  // Per-session caps on extended-query prepared statements and portals.
  // Zero disables the cap (unlimited; unlike max_connections=0, which rejects
  // all connections).
  size_t max_prepared_statements{1024};
  size_t max_portals{1024};
  // Per-connection byte cap across all suspended Extended Query portals
  // (charged against ProcessMemoryBudget's kTx pool). Prevents a single
  // connection from accumulating unbounded memory across many PortalSuspended
  // cursors; zero disables prefetch buffering beyond the active batch.
  size_t max_suspended_portal_buffer_bytes{static_cast<size_t>(64U << 20)};
  // Truncate a torn/unparsable WAL tail to its intact prefix at boot instead
  // of treating the corruption as fatal (see RecoveryManager).
  bool force_recovery{false};
  // Disconnect idle clients and peers that stop reading queued results.
  // Time spent executing a statement or waiting for durability is excluded.
  // Zero disables the idle sweep.
  std::chrono::seconds idle_timeout{3600};
  // Absolute deadline for completing pre-auth startup and password exchange
  // (PostgreSQL authentication_timeout). Enforced even when idle_timeout is 0
  // or the peer trickles bytes to refresh last_activity. Zero disables it.
  std::chrono::milliseconds authentication_timeout{std::chrono::seconds(60)};
  // Optional override for MVCC write-intent wait limit when using multiple
  // worker threads (kDeadlockDetect). When unset, the database uses
  // TransactionManager's startup setting (TINYLAMB_WRITE_INTENT_WAIT_MS,
  // defaulting to 5 seconds per docs/lock_timeout.md).
  std::optional<std::chrono::milliseconds> write_intent_wait_limit{};
  // Optional shared password enforced via PostgreSQL v3
  // AuthenticationCleartextPassword or SCRAM-SHA-256 (`auth_method`). When
  // empty, loopback listeners accept connections without a password;
  // non-loopback listeners fail closed unless password is set (or
  // allow_unauthenticated_remote is true) AND TLS cert/key are configured (or
  // allow_insecure_remote is true).
  std::string password{};
  PostgresAuthMethod auth_method{PostgresAuthMethod::kCleartext};
  bool allow_unauthenticated_remote{false};
  // Optional PEM certificate chain and private key paths for OpenSSL TLS
  // (`SSLRequest` -> `'S'`, when built with `TINYLAMB_HAS_OPENSSL`).
  std::string tls_cert_path{};
  std::string tls_key_path{};
  bool allow_insecure_remote{false};
  bool require_tls{false};
};

// Upper bound on the shared read/DML worker pool regardless of the requested
// read_worker_threads value.
inline constexpr size_t kMaxReadWorkers = 128;

class PostgresServer {
 public:
  PostgresServer(PostgresServer&&) = delete;
  PostgresServer& operator=(PostgresServer&&) = delete;
  PostgresServer(const std::string& database_path,
                 PostgresServerOptions options);
  ~PostgresServer();

  PostgresServer(const PostgresServer&) = delete;
  PostgresServer& operator=(const PostgresServer&) = delete;

  // Classifies the statement spellings that populate the thread-local TEMP
  // object registries. Exposed so the word-boundary handling (including the
  // seven-word "CREATE OR REPLACE TEMP AGGREGATE TABLE FUNCTION" spelling) has
  // a direct regression test instead of relying on an end-to-end worker test.
  static bool RegistersTempObject(std::string_view sql);
  static bool HasBooleanExpressionSqlHintForTest(std::string_view sql);
  static bool IsCopyFromForTest(std::string_view sql);

  bool Listen(std::string* error);
  int Run(std::string* error);
  // Thread-safe stop serialized with direct reply publishing.
  void RequestStop();
  // Async-signal-safe stop for SIGINT/SIGTERM handlers (no mutex locks).
  void RequestStopFromSignal() noexcept;
  [[nodiscard]] uint16_t BoundPort() const;
  [[nodiscard]] size_t ReadWorkerCount() const;
  [[nodiscard]] size_t PeakConcurrentReadQueries() const;
  [[nodiscard]] uint64_t CachedLiteralReplyCount() const;
  [[nodiscard]] uint64_t DirectReplyCount() const;

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace tinylamb

#endif  // TINYLAMB_POSTGRES_SERVER_HPP
