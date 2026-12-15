/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
//
// Session-level pgwire fuzzer.  The startup-packet fuzzer only exercises the
// handshake parser; this harness connects to a live PostgresServer over the
// loopback and replays a fuzzed message script (valid 'Q' statements from a
// menu, extended-protocol messages, Flush/Sync, malformed frames, abrupt
// disconnects), asserting the server contract after every exchange:
//   * every reply is a well-framed sequence of backend messages,
//   * every Q/S exchange ends with exactly one ReadyForQuery,
//   * the ReadyForQuery transaction status tracks the BEGIN/COMMIT/ROLLBACK
//     /error history of the session (state machine oracle),
//   * unsupported (extended-protocol) message types answer with
//     ErrorResponse only, leaving the status unchanged,
//   * a rejected message never kills the server: a fresh connection's
//     sanity query ("SELECT 1") must still return exactly one row.
#include "server/postgres_session_fuzzer.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/byte_stream_fuzzer_util.hpp"
#include "common/platform/socket.hpp"
#include "query/scoped_db_fuzzer_util.hpp"
#include "server/postgres_protocol.hpp"
#include "server/postgres_server.hpp"

namespace tinylamb {
namespace {

// ---------------------------------------------------------------------------
// Minimal blocking client
// ---------------------------------------------------------------------------

class Conn {
 public:
  explicit Conn(int fd) : fd_(fd) {}
  ~Conn() {
    if (fd_ >= 0) {
      close(fd_);
    }
  }
  Conn(Conn&& other) noexcept
      : fd_(other.fd_),
        peer_closed_(other.peer_closed_),
        buf_(std::move(other.buf_)) {
    other.fd_ = -1;
    other.peer_closed_ = false;
  }
  Conn& operator=(Conn&&) = delete;
  Conn(const Conn&) = delete;
  Conn& operator=(const Conn&) = delete;

  [[nodiscard]] bool Send(std::string_view bytes) const {
    size_t sent = 0;
    while (sent < bytes.size()) {
      // send()+MSG_NOSIGNAL (via the platform wrapper): a bare write() on a
      // socket delivers EPIPE as SIGPIPE and kills the fuzzer on peer close.
      const ssize_t n =
          platform::SendNoSignal(fd_, bytes.data() + sent, bytes.size() - sent);
      if (n < 0 && errno == EINTR) {
        continue;
      }
      if (n <= 0) {
        return false;
      }
      sent += static_cast<size_t>(n);
    }
    return true;
  }

  [[nodiscard]] bool IsPeerClosed() const noexcept { return peer_closed_; }

  // Read backend messages until the deadline. `stop_on_ready` returns after
  // the first ReadyForQuery, preserving any already-read bytes for subsequent
  // calls (required for pipelined replies coalesced in one read()). Returns
  // false on EOF/protocol violation; on a timeout or read error it returns
  // whether any message was parsed.
  bool ReadMessages(int timeout_ms, bool stop_on_ready,
                    std::vector<std::pair<char, std::string>>* out) {
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (true) {
      while (buf_.size() >= 5) {
        const StatusOr<uint32_t> len = pgwire::ReadUint32(buf_, 1);
        if (!len.HasValue()) {
          return false;  // Cannot read the message length: protocol violation.
        }
        if (len.Value() < 4) {
          return false;
        }
        const size_t total = static_cast<size_t>(len.Value()) + 1;
        if (buf_.size() < total) {
          break;
        }
        const char type = buf_[0];
        out->emplace_back(type, buf_.substr(5, len.Value() - 4));
        buf_.erase(0, total);
        if (stop_on_ready && type == 'Z') {
          return true;
        }
      }
      if (peer_closed_) {
        return false;
      }
      const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                            deadline - std::chrono::steady_clock::now())
                            .count();
      if (left <= 0) {
        return !out->empty();
      }
      struct pollfd pfd{.fd = fd_, .events = POLLIN, .revents = 0};
      const int pr = poll(&pfd, 1, static_cast<int>(left));
      if (pr < 0 && errno == EINTR) {
        continue;
      }
      if (pr <= 0) {
        return !out->empty();
      }
      std::array<char, 16384> chunk{};
      const ssize_t n = read(fd_, chunk.data(), chunk.size());
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        peer_closed_ = true;
        return !out->empty();
      }
      if (n == 0) {
        peer_closed_ = true;
        return false;  // EOF
      }
      buf_.append(chunk.data(), static_cast<size_t>(n));
    }
  }

  void Close() {
    if (fd_ >= 0) {
      close(fd_);
      fd_ = -1;
    }
    buf_.clear();
  }

 private:
  int fd_;
  bool peer_closed_{false};
  std::string buf_;
};

std::string Frame(char type, std::string_view body) {
  std::string out(1, type);
  pgwire::AppendUint32(&out, static_cast<uint32_t>(body.size() + 4));
  out.append(body);
  return out;
}

std::string QueryMessage(std::string_view sql) {
  std::string body(sql);
  body.push_back('\0');  // the payload is a NUL-terminated string
  return Frame('Q', body);
}

std::string StartupMessage() {
  std::string payload;
  pgwire::AppendUint32(&payload, pgwire::kProtocolVersion30);
  payload += "user";
  payload.push_back('\0');
  payload += "fuzz";
  payload.push_back('\0');
  payload += "database";
  payload.push_back('\0');
  payload += "postgres";
  payload.push_back('\0');
  payload.push_back('\0');
  std::string out;
  pgwire::AppendUint32(&out, static_cast<uint32_t>(payload.size() + 4));
  out += payload;
  return out;
}

int Connect(uint16_t port) {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  struct sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  int connected =
      connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
  if (connected != 0 && errno == EINTR) {
    struct pollfd pfd{.fd = fd, .events = POLLOUT, .revents = 0};
    if (poll(&pfd, 1, -1) > 0) {
      int socket_error = 0;
      socklen_t socket_error_size = sizeof(socket_error);
      if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socket_error,
                     &socket_error_size) == 0 &&
          socket_error == 0) {
        connected = 0;
      }
    }
  }
  if (connected != 0) {
    close(fd);
    return -1;
  }
  return fd;
}

// ---------------------------------------------------------------------------
// Server singleton (one boot per fuzzer process)
// ---------------------------------------------------------------------------

struct ServerEnv {
  tinylamb::ScopedDb db;
  std::unique_ptr<PostgresServer> server;
  std::thread runner;
  uint16_t port{0};
  std::mutex race_mutex;
  bool race_table_ready{false};
  // Run() writes poller errors into this string from the runner thread,
  // which lives until the destructor's join -- it must be a member, not a
  // constructor local captured by reference (dangling-stack UAF).
  std::string run_error;
  std::atomic<int> run_status{0};
  std::atomic<bool> run_exited{false};

  ServerEnv() : db("pgwire_session_fuzz") {
    if (!db) {
      return;
    }
    db.Reset();
    PostgresServerOptions options;
    options.port = 0;
    options.idle_timeout = std::chrono::seconds(30);
    server = std::make_unique<PostgresServer>(db.name(), options);
    if (!server->Listen(&run_error)) {
      server.reset();
      return;
    }
    port = server->BoundPort();
    runner = std::thread([this] {
      const int rc = server->Run(&run_error);
      run_status.store(rc, std::memory_order_relaxed);
      run_exited.store(true, std::memory_order_release);
    });
    // Wait until the sanity query answers on a real connection.
    for (int attempt = 0; attempt < 200; ++attempt) {
      if (SanityCheck()) {
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    if (run_exited.load(std::memory_order_acquire)) {
      const int rc = run_status.load(std::memory_order_relaxed);
      (void)fprintf(stderr, "PostgresServer::Run exited (%d): %s\n", rc,
                    run_error.c_str());
    }
  }

  ServerEnv(const ServerEnv&) = delete;
  ServerEnv& operator=(const ServerEnv&) = delete;
  ServerEnv(ServerEnv&&) = delete;
  ServerEnv& operator=(ServerEnv&&) = delete;

  ~ServerEnv() {
    // Run() executes on `runner` and uses the server object itself:
    // destroying it while the thread is still inside the epilogue frees
    // state the loop unwinds through (heap-UAF found by this very
    // harness).  Hold a reference alive until the runner has fully
    // returned.
    std::unique_ptr<PostgresServer> keeper = std::move(server);
    if (keeper) {
      keeper->RequestStop();
    }
    if (runner.joinable()) {
      runner.join();
    }
    // The server owns a Database holding the .db flock. Cleanup() must run
    // only after that handle is gone, otherwise it cannot reopen the file to
    // DeleteAll() and leaves .db/.log/.tlcs.* artifacts behind.
    keeper.reset();
    db.Cleanup();
  }

  [[nodiscard]] bool SanityCheck() const {
    if (run_exited.load(std::memory_order_acquire)) {
      return false;
    }
    const int fd = Connect(port);
    if (fd < 0) {
      return false;
    }
    Conn conn(fd);
    if (!conn.Send(StartupMessage())) {
      return false;
    }
    std::vector<std::pair<char, std::string>> reply;
    if (!conn.ReadMessages(1000, true, &reply)) {
      return false;
    }
    if (!conn.Send(QueryMessage("SELECT 1;"))) {
      return false;
    }
    reply.clear();
    if (!conn.ReadMessages(1000, true, &reply)) {
      return false;
    }
    int data_rows = 0;
    bool ready = false;
    for (const auto& [type, body] : reply) {
      (void)body;
      if (type == 'D') {
        ++data_rows;
      } else if (type == 'Z') {
        ready = true;
      }
    }
    return ready && data_rows == 1;
  }
};

ServerEnv* Env() {
  // Intentionally process-lifetime: the runner thread must outlive every
  // fuzz iteration and is joined by the static destructor at exit.
  static ServerEnv env;
  return &env;
}

// ---------------------------------------------------------------------------
// Transaction-status state machine (server contract, AGENTS.md invariant 9)
// ---------------------------------------------------------------------------

char ExpectedStatus(char current, std::string_view sql, bool error_seen) {
  // One 'Q' payload may hold several ';'-separated statements; the status
  // reflects the last one.  The menu guarantees that a failing statement is
  // always the payload's last one, so earlier statements are applied as
  // successes and only the final statement consults *error_seen.
  std::vector<std::string> statements;
  size_t pos = 0;
  while (pos <= sql.size()) {
    const size_t semi = sql.find(';', pos);
    std::string stmt(sql.substr(pos, semi == std::string_view::npos
                                         ? std::string_view::npos
                                         : semi - pos));
    auto trim = [](std::string* text) {
      while (!text->empty() &&
             (text->front() == ' ' || text->front() == '\t')) {
        text->erase(text->begin());
      }
      while (!text->empty() && (text->back() == ' ' || text->back() == '\t')) {
        text->pop_back();
      }
    };
    trim(&stmt);
    if (!stmt.empty()) {
      statements.push_back(std::move(stmt));
    }
    if (semi == std::string_view::npos) {
      break;
    }
    pos = semi + 1;
  }
  char status = current;
  for (size_t i = 0; i < statements.size(); ++i) {
    std::string head = statements[i];
    for (char& ch : head) {
      if (ch >= 'a' && ch <= 'z') {
        ch = static_cast<char>(ch - 'a' + 'A');
      }
    }
    const bool last = i + 1 == statements.size();
    if (last && error_seen) {
      // Failed statement: inside a transaction block the session enters
      // the failed-transaction state; outside one the status is unchanged.
      if (status == 'T') {
        status = 'E';
      }
      continue;
    }
    if (head.starts_with("BEGIN") || head.starts_with("START TRANSACTION")) {
      // P1697: BEGIN inside an aborted transaction block ('E') emits a 25001
      // WARNING notice + CommandComplete("BEGIN") and stays in 'E'; only
      // COMMIT/END/ROLLBACK/ABORT clear the aborted state.
      if (status != 'E') {
        status = 'T';
      }
    } else if (head.starts_with("COMMIT") || head.starts_with("END") ||
               head.starts_with("ROLLBACK") || head.starts_with("ABORT")) {
      status = 'I';
    }
  }
  return status;
}

// ---------------------------------------------------------------------------
// Script generation
// ---------------------------------------------------------------------------

const std::vector<std::string>& SqlMenu() {
  static const std::vector<std::string> kMenu = {
      "SELECT 1;",
      "SELECT u FROM pg_missing_table;",
      "SELECT bad syntax !!!;",
      "CREATE TABLE pgfuzz (u INT64, s VARCHAR(16));",
      "DROP TABLE IF EXISTS pgfuzz_nope;",
      "INSERT INTO pgfuzz VALUES (1, 'a');",
      "INSERT INTO pgfuzz VALUES (2, 'bb'), (3, NULL);",
      "SELECT * FROM pgfuzz ORDER BY u;",
      "UPDATE pgfuzz SET s = 'cc' WHERE u = 1;",
      "DELETE FROM pgfuzz WHERE u = 3;",
      "BEGIN;",
      "COMMIT;",
      "ROLLBACK;",
      "BEGIN; SELECT 1;",
      "BEGIN; SELECT * FROM pg_missing;",
      "SELECT 'unterminated",
      "SELECT CASE WHEN 1 < 2 THEN 'y' ELSE 'n' END;",
      "WITH c AS (SELECT 1 AS x) SELECT x FROM c;",
      "SELECT CAST(NULL AS INT64);",
      "SELECT 1 / 0;",
      "SELECT CAST('abc' AS INT64);",
      "SELECT CAST('2024-02-30' AS DATE);",
      "SELECT ARRAY_LENGTH([1, 2, 3]);",
      "EXPLAIN SELECT u FROM pgfuzz;",
      "EXPLAIN ANALYZE SELECT 1;",
      "DROP TABLE pgfuzz;",
      "CREATE TABLE pgfuzz (u INT64, s VARCHAR(16));",
      "SELECT u FROM pgfuzz WHERE s LIKE 'a%';",
      "SELECT COUNT(*) FROM pgfuzz;",
      // Prepare-time DML subquery folds (Bugs 48/55/57) over the wire.
      "CREATE TABLE pgsrc (k INT64);",
      "INSERT INTO pgsrc VALUES (1), (2);",
      "UPDATE pgfuzz SET s = 'zz' WHERE u = ANY (SELECT k FROM pgsrc);",
      "UPDATE pgfuzz SET s = CAST((SELECT MAX(k) FROM pgsrc) AS VARCHAR(16)) "
      "WHERE u = 1;",
      "DELETE FROM pgfuzz WHERE EXISTS (SELECT 1 FROM pgsrc WHERE pgsrc.k = "
      "pgfuzz.u);",
      "INSERT INTO pgfuzz VALUES (9, 'nine');",
      "UPDATE pgfuzz SET u = u + (SELECT MIN(k) FROM pgsrc) WHERE u = 9;",
      "DROP TABLE IF EXISTS pgsrc;",
  };
  return kMenu;
}

// Parse the message bodies of one exchange and enforce framing/contract
// rules. Returns the transaction status of the trailing ReadyForQuery, or
// ~0 when the exchange never reached one.  Aborts (trap) on contract
// violations.
char CheckExchange(const std::vector<std::pair<char, std::string>>& msgs,
                   bool* error_seen, size_t* ready_count) {
  char status = 0;
  *ready_count = 0;
  for (const auto& [type, body] : msgs) {
    switch (type) {
      case 'R':
      case 'S':
      case 'K':
      case 'T':
      case 'D':
      case 'C':
      case 'N':
      case 'A':
      case 'I':
      case '1':
      case '2':
      case '3':
      case 'G':
      case 'H':
      case 'W':
        break;  // legal backend tags (Simple Query surface)
      case 'E': {
        *error_seen = true;
        // ErrorResponse body: NUL-separated k/v pairs terminated by an
        // empty string; at minimum a severity ('S') field must exist.
        bool has_severity = false;
        size_t pos = 0;
        while (pos < body.size()) {
          const char field = body[pos++];
          if (field == '\0') {
            break;
          }
          const size_t end = body.find('\0', pos);
          if (end == std::string::npos) {
            __builtin_trap();  // unterminated field
          }
          if (field == 'S') {
            has_severity = true;
          }
          pos = end + 1;
        }
        if (!has_severity) {
          __builtin_trap();
        }
        break;
      }
      case 'Z': {
        if (body.size() != 1 ||
            (body[0] != 'I' && body[0] != 'T' && body[0] != 'E')) {
          __builtin_trap();  // bogus transaction status
        }
        status = body[0];
        ++*ready_count;
        break;
      }
      default:
        __builtin_trap();  // unknown backend message tag
    }
  }
  return status == 0 ? '~' : status;
}

// Pipelining mode: fire several valid 'Q' messages back-to-back without
// waiting for replies (the spec allows it; the server must queue and answer
// all of them in order — exactly one ReadyForQuery per query — never drop a
// reply or close the connection early on a valid pipeline).
bool TryPipelining(ByteStream& stream) {
  ServerEnv* env = Env();
  const int fd = Connect(env->port);
  if (fd < 0) {
    return false;
  }
  Conn conn(fd);
  if (!conn.Send(StartupMessage())) {
    return false;
  }
  std::vector<std::pair<char, std::string>> reply;
  if (!conn.ReadMessages(2000, true, &reply)) {
    return false;
  }
  const int count = 2 + static_cast<int>(stream.Pick(5));
  std::string batch;
  std::vector<std::string> statements;
  statements.reserve(static_cast<size_t>(count));
  for (int i = 0; i < count; ++i) {
    const std::string& sql =
        SqlMenu()[static_cast<size_t>(stream.U8()) % SqlMenu().size()];
    statements.push_back(sql);
    batch += QueryMessage(sql);
  }
  if (!conn.Send(batch)) {
    (void)fprintf(stderr, "pipeline send failed for %d queries\n", count);
    return false;
  }
  int z_count = 0;
  bool first_errored = false;
  for (int i = 0; i < count; ++i) {
    std::vector<std::pair<char, std::string>> exchange;
    if (!conn.ReadMessages(5000, true, &exchange)) {
      (void)fprintf(stderr,
                    "pipeline reply %d of %d truncated or timed out "
                    "(received=%d, peer_closed=%d)\n",
                    i, count, z_count, conn.IsPeerClosed() ? 1 : 0);
      return false;
    }
    bool err = false;
    size_t ready = 0;
    const char status = CheckExchange(exchange, &err, &ready);
    if (status == '~' || ready != 1) {
      (void)fprintf(stderr, "pipeline reply %d of %d lacks exactly one Z\n", i,
                    count);
      return false;
    }
    ++z_count;
    if (i == 0) {
      first_errored = err;
    }
  }
  if (z_count != count) {
    (void)fprintf(stderr, "pipeline got %d ReadyForQuery messages, want %d\n",
                  z_count, count);
    return false;
  }
  // State-dependent menu entries (CREATE/DROP/SELECT on pgfuzz) may fail
  // after a previous iteration dropped the table, so the guarantee only
  // applies to statements that cannot fail on any server state.
  static const std::vector<std::string> kAlwaysOk = {
      "SELECT 1;",
      "SELECT CASE WHEN 1 < 2 THEN 'y' ELSE 'n' END;",
      "WITH c AS (SELECT 1 AS x) SELECT x FROM c;",
      "SELECT CAST(NULL AS INT64);",
      "SELECT ARRAY_LENGTH([1, 2, 3]);",
  };
  const bool first_always_ok = std::find(kAlwaysOk.begin(), kAlwaysOk.end(),
                                         statements[0]) != kAlwaysOk.end();
  if (first_always_ok && first_errored) {
    (void)fprintf(stderr, "always-valid statement errored: %s\n",
                  statements[0].c_str());
    return false;
  }
  conn.Close();
  if (!env->SanityCheck()) {
    (void)fprintf(stderr, "sanity failed after pipeline\n");
    return false;
  }
  return true;
}

// Two-connection write race on one hot row: both writers UPDATE the same
// committed row in a loop.  Conflicts must surface as framed ErrorResponses
// (never hangs, never torn state); the committed value afterwards must be
// one of the writers' legal values.
void TryWriteRace(ByteStream& stream) {
  ServerEnv* env = Env();
  // Serialize independent runs that reset the same fixture. The two sessions
  // inside each run still race each other on the hot row.
  const std::scoped_lock race_lock(env->race_mutex);
  const int reset_fd = Connect(env->port);
  if (reset_fd < 0) {
    abort();
  }
  Conn reset(reset_fd);
  if (!reset.Send(StartupMessage())) {
    abort();
  }
  std::vector<std::pair<char, std::string>> reply;
  if (!reset.ReadMessages(2000, true, &reply)) {
    abort();
  }
  bool err = false;
  size_t ready = 0;
  (void)CheckExchange(reply, &err, &ready);
  static const std::string race_table =
      "pgw_race_" + std::to_string(static_cast<long>(::getpid()));
  std::vector<std::string> setup;
  if (!env->race_table_ready) {
    setup.push_back("CREATE TABLE " + race_table + " (u INT64, v INT64);");
  }
  setup.push_back("DELETE FROM " + race_table + ";");
  setup.push_back("INSERT INTO " + race_table + " VALUES (1, 0);");
  for (const std::string& sql : setup) {
    if (!reset.Send(QueryMessage(sql))) {
      abort();
    }
    reply.clear();
    if (!reset.ReadMessages(3000, true, &reply)) {
      abort();  // DDL/DML over Simple Query must never be rejected outright
    }
    bool setup_err = false;
    if (CheckExchange(reply, &setup_err, &ready) == '~' || setup_err) {
      (void)fprintf(stderr, "race setup failed: %s\n", sql.c_str());
      __builtin_trap();
    }
  }
  env->race_table_ready = true;
  reset.Close();

  const int rounds = 3 + static_cast<int>(stream.Pick(10));
  const int fd0 = Connect(env->port);
  const int fd1 = Connect(env->port);
  if (fd0 < 0 || fd1 < 0) {
    abort();
  }
  Conn w0(fd0);
  Conn w1(fd1);
  for (Conn* w : {&w0, &w1}) {
    if (!w->Send(StartupMessage())) {
      abort();
    }
    std::vector<std::pair<char, std::string>> hello;
    if (!w->ReadMessages(2000, true, &hello)) {
      abort();
    }
  }
  int committed0 = 0;
  int committed1 = 0;
  for (int k = 0; k < rounds; ++k) {
    const int base = k % 2;  // vary the writer order each round
    Conn* first = base == 0 ? &w0 : &w1;
    Conn* second = base == 0 ? &w1 : &w0;
    int& committed_first = base == 0 ? committed0 : committed1;
    int& committed_second = base == 0 ? committed1 : committed0;
    const int first_id = base;
    const int second_id = 1 - base;
    struct Writer {
      Conn* conn;
      int id;
      int* committed;
    };
    const std::array<Writer, 2> writers = {
        Writer{.conn = first, .id = first_id, .committed = &committed_first},
        Writer{
            .conn = second, .id = second_id, .committed = &committed_second}};
    // Prepare both statements, then send BOTH before reading either reply:
    // a write race requires the two UPDATEs to be in flight concurrently.
    // Reading after each Send would serialize them and defeat the conflict
    // oracle this test is meant to exercise.
    std::array<std::string, 2> sqls;
    for (size_t wi = 0; wi < writers.size(); ++wi) {
      const Writer& wr = writers[wi];
      const int64_t value = (wr.id * 1000) + k;
      // Half the rounds carry a prepare-time-foldable predicate, racing
      // two concurrent folds of the same fingerprint (Bugs 48/57/60).
      std::string sql = "UPDATE " + race_table +
                        " SET v = " + std::to_string(value) + " WHERE u = 1";
      if ((k & 3) == 0) {
        sql += " AND 1 = ANY (SELECT u FROM " + race_table + " WHERE u = 1)";
      } else if ((k & 3) == 2) {
        sql += " AND EXISTS (SELECT 1 FROM ";
        sql += race_table;
        sql += " r2 WHERE r2.u = ";
        sql += race_table;
        sql += ".u)";
      }
      sql += ";";
      sqls[wi] = std::move(sql);
    }
    for (size_t wi = 0; wi < writers.size(); ++wi) {
      if (!writers[wi].conn->Send(QueryMessage(sqls[wi]))) {
        abort();
      }
    }
    for (const Writer& wr : writers) {
      std::vector<std::pair<char, std::string>> exchange;
      if (!wr.conn->ReadMessages(5000, true, &exchange)) {
        (void)fprintf(stderr, "writer %d stalled on its UPDATE\n", wr.id);
        __builtin_trap();
      }
      bool wrote_error = false;
      bool completed = false;
      if (CheckExchange(exchange, &wrote_error, &ready) == '~') {
        __builtin_trap();
      }
      for (const auto& [t, b] : exchange) {
        (void)b;
        completed |= (t == 'C');
      }
      if (completed && wrote_error) {
        __builtin_trap();  // both CommandComplete and ErrorResponse
      }
      if (completed) {
        ++*wr.committed;
      }
    }
  }
  (void)w0.Send(Frame('X', ""));
  (void)w1.Send(Frame('X', ""));
  w0.Close();
  w1.Close();

  // The committed value must be exactly one writer's last legal store: a
  // writer with id `w` writes (w * 1000) + k for some k < rounds.
  const int read_fd = Connect(env->port);
  if (read_fd < 0) {
    abort();
  }
  Conn reader(read_fd);
  if (!reader.Send(StartupMessage())) {
    abort();
  }
  reply.clear();
  if (!reader.ReadMessages(2000, true, &reply)) {
    abort();
  }
  if (!reader.Send(
          QueryMessage("SELECT v FROM " + race_table + " WHERE u = 1;"))) {
    abort();
  }
  reply.clear();
  if (!reader.ReadMessages(3000, true, &reply)) {
    abort();
  }
  int rows = 0;
  int64_t value = -1;
  for (const auto& [t, b] : reply) {
    if (t == 'D') {
      ++rows;
      // A one-column DataRow starts with a two-byte count and a four-byte
      // length, followed by the column's text bytes.
      const auto count = pgwire::ReadUint16(b, 0);
      constexpr size_t kDataOffset = sizeof(uint16_t) + sizeof(uint32_t);
      const auto length = pgwire::ReadUint32(b, sizeof(uint16_t));
      if (b.size() < kDataOffset || !count.HasValue() || count.Value() != 1 ||
          !length.HasValue() || length.Value() != b.size() - kDataOffset) {
        __builtin_trap();
      }
      const auto [end, error] =
          std::from_chars(b.data() + kDataOffset, b.data() + b.size(), value);
      if (error != std::errc{} || end != b.data() + b.size()) {
        (void)fprintf(stderr, "post-race DataRow value is not an integer\n");
        __builtin_trap();
      }
    }
  }
  const int64_t writer_id = value / 1000;
  const int64_t store_round = value % 1000;
  const bool legal_value = value >= 0 && (writer_id == 0 || writer_id == 1) &&
                           store_round < static_cast<int64_t>(rounds);
  if (rows != 1 || !legal_value) {
    (void)fprintf(stderr, "post-race row corrupt: rows=%d value=%lld\n", rows,
                  static_cast<long long>(value));
    __builtin_trap();
  }
  if (committed0 + committed1 == 0) {
    __builtin_trap();  // every single writer statement conflicted
  }
  if (!env->SanityCheck()) {
    __builtin_trap();
  }
}

}  // namespace

// T4876: reports whether the session replayed to a clean end. The
// fuzz entry aborts on false (libFuzzer still sees a crash); the replay
// tests assert the value, so a harness regression that only *reports*
// an illegal state instead of trapping can no longer stay green.
bool TryPostgresSession(const uint8_t* data, size_t size, bool verbose) {
  ServerEnv* env = Env();
  if (env->port == 0) {
    (void)fprintf(stderr, "server boot failed\n");
    return false;
  }
  ByteStream stream(data, size);

  if (stream.Pick(6) == 0) {
    TryWriteRace(stream);
    if (verbose) {
      (void)fprintf(stderr, "race ok\n");
    }
    return true;
  }
  if (stream.Pick(6) == 0) {
    if (!TryPipelining(stream)) {
      return false;
    }
    if (verbose) {
      (void)fprintf(stderr, "pipeline ok\n");
    }
    return true;
  }

  const int fd = Connect(env->port);
  if (fd < 0) {
    return false;  // server refused a connection
  }
  Conn conn(fd);

  // Optional SSL request negotiation byte stream before the startup packet.
  if (stream.Pick(4) == 0) {
    std::string sslreq;
    pgwire::AppendUint32(&sslreq, 8);
    pgwire::AppendUint32(&sslreq, pgwire::kSSLRequestCode);
    if (!conn.Send(sslreq)) {
      return false;
    }
    char reply = 0;
    while (true) {
      const ssize_t n = read(fd, &reply, 1);
      if (n < 0 && errno == EINTR) {
        continue;
      }
      if (n != 1) {
        return false;
      }
      break;
    }
    if (reply != 'N' && reply != 'S') {
      return false;
    }
  }
  if (!conn.Send(StartupMessage())) {
    return false;
  }
  std::vector<std::pair<char, std::string>> reply;
  if (!conn.ReadMessages(2000, true, &reply)) {
    return false;
  }
  reply.shrink_to_fit();
  bool error_seen = false;
  size_t ready_count = 0;
  char status = CheckExchange(reply, &error_seen, &ready_count);
  if (status != 'I') {
    return false;  // fresh session must start idle
  }

  const int actions = static_cast<int>(stream.Pick(12)) + 1;
  for (int action = 0; action < actions; ++action) {
    const int kind = static_cast<int>(stream.Pick(10));
    if (kind < 6) {
      const size_t pick = static_cast<size_t>(stream.U8()) % SqlMenu().size();
      const std::string& statement = SqlMenu()[pick];
      error_seen = false;
      std::vector<std::pair<char, std::string>> exchange;
      if (!conn.Send(QueryMessage(statement))) {
        break;  // connection died (server chose to close): acceptable
      }
      if (!conn.ReadMessages(3000, true, &exchange)) {
        break;
      }
      const char next = CheckExchange(exchange, &error_seen, &ready_count);
      if (next == '~') {
        (void)fprintf(stderr, "query never reached ReadyForQuery: %s\n",
                      statement.c_str());
        return false;
      }
      const char want = ExpectedStatus(status, statement, error_seen);
      if (next != want) {
        (void)fprintf(stderr,
                      "transaction status after '%s': got '%c' want '%c'\n",
                      statement.c_str(), next, want);
        return false;
      }
      status = next;
    } else if (kind == 6) {
      // Sync must answer with exactly one ReadyForQuery, any status.
      std::vector<std::pair<char, std::string>> exchange;
      if (!conn.Send(Frame('S', ""))) {
        break;
      }
      if (!conn.ReadMessages(2000, true, &exchange)) {
        break;
      }
      error_seen = false;
      const char next = CheckExchange(exchange, &error_seen, &ready_count);
      if (next == '~') {
        return false;
      }
      status = next;
    } else if (kind == 7) {
      // Flush must be silent (no bytes) when nothing is queued.
      if (!conn.Send(Frame('H', ""))) {
        break;
      }
      std::vector<std::pair<char, std::string>> exchange;
      (void)conn.ReadMessages(150, false, &exchange);
      if (!exchange.empty() || conn.IsPeerClosed()) {
        return false;  // Flush answered
      }
    } else if (kind == 8) {
      // Unsupported frontend message types (outside Simple Query 'Q',
      // Extended Query 'P'/'B'/'D'/'E'/'C', Sync 'S', Flush 'H', Terminate 'X')
      // must be rejected with 0A000 and must not change the transaction status.
      static constexpr std::array<char, 4> kUnsupported = {'F', 'f', 'p', 'd'};
      const char type = kUnsupported[stream.U8() % 4U];
      const std::string body;
      std::vector<std::pair<char, std::string>> exchange;
      // Unsupported frontend messages are answered with ErrorResponse only;
      // ReadyForQuery is owed by the closing Sync.
      if (!conn.Send(Frame(type, body) + Frame('S', ""))) {
        break;
      }
      if (!conn.ReadMessages(2000, true, &exchange)) {
        break;
      }
      error_seen = false;
      const char next = CheckExchange(exchange, &error_seen, &ready_count);
      // P1660: an unsupported message inside an explicit block aborts the
      // block ('T' -> 'E'); outside one the status is unchanged ('I' / 'E').
      const char expected_next = (status == 'T') ? 'E' : status;
      if (next != expected_next || ready_count != 1) {
        (void)fprintf(stderr,
                      "unsupported message '%c' changed status %c -> %c "
                      "(expected %c, ready=%zu)\n",
                      type, status, next, expected_next, ready_count);
        return false;
      }
      status = next;
      bool saw_error = false;
      for (const auto& [t, b] : exchange) {
        (void)b;
        saw_error |= t == 'E';
      }
      if (!saw_error) {
        return false;  // unsupported message silently accepted
      }
    } else {
      // Malformed frame: bogus length (<4 or > limit).  The server must
      // answer 08P01 and close.
      std::string junk;
      junk.push_back('Q');
      const uint32_t extra = stream.U8();
      const uint32_t bad_len =
          extra % 2 == 0 ? 1U + (extra % 3U) : 0xFFFF0000U + extra;
      pgwire::AppendUint32(&junk, bad_len);
      junk += "junk";
      if (!conn.Send(junk)) {
        return false;
      }
      std::vector<std::pair<char, std::string>> exchange;
      (void)conn.ReadMessages(2000, false, &exchange);
      bool malformed_error_seen = false;
      size_t malformed_ready_count = 0;
      (void)CheckExchange(exchange, &malformed_error_seen,
                          &malformed_ready_count);
      bool saw_protocol_error = false;
      for (const auto& [type, body] : exchange) {
        if (type != 'E') {
          continue;
        }
        size_t pos = 0;
        while (pos < body.size()) {
          const char field = body[pos++];
          if (field == '\0') {
            break;
          }
          const size_t end = body.find('\0', pos);
          if (end == std::string::npos) {
            break;  // CheckExchange already reports malformed fields.
          }
          if (field == 'C' && body.compare(pos, end - pos, "08P01") == 0) {
            saw_protocol_error = true;
          }
          pos = end + 1;
        }
      }
      if (!malformed_error_seen || !saw_protocol_error ||
          malformed_ready_count != 0 || !conn.IsPeerClosed()) {
        (void)fprintf(stderr,
                      "malformed frame contract failed (error=%d, 08P01=%d, "
                      "ready=%zu, closed=%d)\n",
                      static_cast<int>(malformed_error_seen),
                      static_cast<int>(saw_protocol_error),
                      malformed_ready_count,
                      static_cast<int>(conn.IsPeerClosed()));
        return false;
      }
      conn.Close();
      return true;
    }
  }
  conn.Close();

  if (!env->SanityCheck()) {
    (void)fprintf(stderr, "sanity query failed after %d actions\n", actions);
    return false;
  }
  if (verbose) {
    (void)fprintf(stderr, "session ok (%d actions)\n", actions);
  }
  return true;
}

}  // namespace tinylamb

extern "C" [[maybe_unused]] int LLVMFuzzerTestOneInput(const uint8_t* data,
                                                       size_t size) {
  if (!tinylamb::TryPostgresSession(data, size, false)) {
    abort();  // libFuzzer still needs the crash signal (T4876)
  }
  return 0;
}
