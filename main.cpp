/**
 * Copyright 2023 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef _WIN32
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <csignal>
#include <exception>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "query/sql_engine.hpp"
#include "recovery/recovery_manager.hpp"
#include "server/postgres_protocol.hpp"
#include "type/row.hpp"

namespace {
// T2799: the server installs SIGINT/SIGTERM handlers; the CLI had none, so
// Ctrl-C during a long script died by default disposition without ever
// calling context.Abort(), leaving the transaction's tail for the next
// recovery. The handler sets a flag (checked between statements, where the
// abort must run) and a SECOND interrupt restores the default disposition
// and re-raises, so an unresponsive run can always be killed outright.
std::atomic<bool> g_interrupted{false};
std::atomic<int> g_interrupt_signal{SIGINT};

void HandleInterrupt(int signo) {
  g_interrupt_signal.store(signo, std::memory_order_seq_cst);
  if (g_interrupted.exchange(true)) {
    std::signal(SIGINT, SIG_DFL);   // NOLINT(cert-err33-c)
    std::signal(SIGTERM, SIG_DFL);  // NOLINT(cert-err33-c)
    std::raise(signo);              // NOLINT(cert-err33-c)
  }
}

// SplitSqlStatements bounds the statement COUNT but not input BYTES, so an
// unbounded istreambuf_iterator read let a huge redirect (or an endless
// stream) exhaust memory before the splitter ever ran. Read in bounded
// chunks and cap the total at the same 16 MiB the server's default
// max_message_bytes gives a single Q message -- the envelope the splitter
// was designed around.
constexpr size_t kMaxSqlInputBytes = static_cast<size_t>(16U * 1024U * 1024U);

tinylamb::StatusOr<std::string> ReadStandardInput(bool* interrupted_out) {
  std::string sql;
  std::array<char, 65536> buffer{};
#ifndef _WIN32
  for (;;) {
    if (g_interrupted.load(std::memory_order_acquire)) {
      *interrupted_out = true;
      return sql;
    }
    const ssize_t got = ::read(STDIN_FILENO, buffer.data(), buffer.size());
    if (got > 0) {
      if (sql.size() + static_cast<size_t>(got) > kMaxSqlInputBytes) {
        return tinylamb::StatusError(
            tinylamb::StatusCode::kTooBigData,
            "standard input exceeds the " + std::to_string(kMaxSqlInputBytes) +
                "-byte SQL input limit; split the script into smaller "
                "inputs");
      }
      sql.append(buffer.data(), static_cast<size_t>(got));
      continue;
    }
    if (got == 0) {
      break;
    }
    if (errno == EINTR) {
      if (g_interrupted.load(std::memory_order_acquire)) {
        *interrupted_out = true;
        return sql;
      }
      continue;
    }
    return tinylamb::StatusError(tinylamb::StatusCode::kIOError,
                                 "failed to read standard input");
  }
#else
  for (;;) {
    if (g_interrupted.load(std::memory_order_acquire)) {
      *interrupted_out = true;
      return sql;
    }
    std::cin.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
    const std::streamsize got = std::cin.gcount();
    if (got > 0) {
      if (sql.size() + static_cast<size_t>(got) > kMaxSqlInputBytes) {
        return tinylamb::StatusError(
            tinylamb::StatusCode::kTooBigData,
            "standard input exceeds the " + std::to_string(kMaxSqlInputBytes) +
                "-byte SQL input limit; split the script into smaller "
                "inputs");
      }
      sql.append(buffer.data(), static_cast<size_t>(got));
    }
    if (!std::cin) {
      break;
    }
  }
  if (std::cin.bad()) {
    return tinylamb::StatusError(tinylamb::StatusCode::kIOError,
                                 "failed to read standard input");
  }
#endif
  return sql;
}

enum class TxnControlKind {
  kNone,
  kBegin,
  kBeginReadOnly,
  kCommit,
  kRollback,
};

TxnControlKind ClassifyTransactionControl(std::string_view sql) {
  std::vector<std::string> tokens;
  size_t i = 0;
  while (i < sql.size()) {
    while (i < sql.size() &&
           std::isspace(static_cast<unsigned char>(sql[i])) != 0) {
      ++i;
    }
    if (i >= sql.size()) {
      break;
    }
    if (sql[i] == '-' && i + 1 < sql.size() && sql[i + 1] == '-') {
      i += 2;
      while (i < sql.size() && sql[i] != '\n' && sql[i] != '\r') {
        ++i;
      }
      continue;
    }
    if (sql[i] == '#') {
      ++i;
      while (i < sql.size() && sql[i] != '\n' && sql[i] != '\r') {
        ++i;
      }
      continue;
    }
    if (sql[i] == '/' && i + 1 < sql.size() && sql[i + 1] == '*') {
      i += 2;
      int depth = 1;
      while (i + 1 < sql.size() && depth > 0) {
        if (sql[i] == '/' && sql[i + 1] == '*') {
          ++depth;
          i += 2;
        } else if (sql[i] == '*' && sql[i + 1] == '/') {
          --depth;
          i += 2;
        } else {
          ++i;
        }
      }
      if (depth > 0) {
        i = sql.size();
      }
      continue;
    }
    if (std::isalpha(static_cast<unsigned char>(sql[i])) != 0) {
      std::string word;
      while (i < sql.size() &&
             (std::isalnum(static_cast<unsigned char>(sql[i])) != 0 ||
              sql[i] == '_')) {
        word.push_back(static_cast<char>(
            std::toupper(static_cast<unsigned char>(sql[i]))));
        ++i;
      }
      tokens.push_back(std::move(word));
      if (tokens.size() > 5) {
        return TxnControlKind::kNone;
      }
      continue;
    }
    // Any punctuation (other than trailing whitespace/comments) means this is
    // not a simple transaction-control statement we can intercept here.
    return TxnControlKind::kNone;
  }
  if (tokens.empty()) {
    return TxnControlKind::kNone;
  }
  const std::string& first = tokens[0];
  if (first == "BEGIN" ||
      (first == "START" && tokens.size() >= 2 && tokens[1] == "TRANSACTION")) {
    size_t idx = (first == "START") ? 2 : 1;
    if (first == "BEGIN" && idx < tokens.size() &&
        (tokens[idx] == "WORK" || tokens[idx] == "TRANSACTION")) {
      ++idx;
    }
    if (idx == tokens.size()) {
      return TxnControlKind::kBegin;
    }
    if (idx + 2 == tokens.size() && tokens[idx] == "READ") {
      if (tokens[idx + 1] == "ONLY") {
        return TxnControlKind::kBeginReadOnly;
      }
      if (tokens[idx + 1] == "WRITE") {
        return TxnControlKind::kBegin;
      }
    }
    return TxnControlKind::kNone;
  }
  if (first == "COMMIT" || first == "END") {
    if (tokens.size() == 1 ||
        (tokens.size() == 2 &&
         (tokens[1] == "WORK" || tokens[1] == "TRANSACTION"))) {
      return TxnControlKind::kCommit;
    }
    return TxnControlKind::kNone;
  }
  if (first == "ROLLBACK" || first == "ABORT") {
    if (tokens.size() == 1 ||
        (tokens.size() == 2 &&
         (tokens[1] == "WORK" || tokens[1] == "TRANSACTION"))) {
      return TxnControlKind::kRollback;
    }
    return TxnControlKind::kNone;
  }
  return TxnControlKind::kNone;
}

struct StdioSanitizationResult {
  bool ok = true;
  bool stdout_initially_closed = false;
  bool have_stdout_identity = false;
#ifndef _WIN32
  dev_t stdout_dev = 0;
  ino_t stdout_ino = 0;
#endif
};

// If any of fd 0/1/2 is closed at startup (e.g. `tinylamb db >&-`), the next
// open() (such as Database::Create opening `<db>.db`) would inherit that lowest
// free descriptor and cause std::cout / std::cerr or child processes to write
// directly into the database file. Bind closed standard descriptors to
// /dev/null before opening any files, and snapshot stdout's (dev, ino) so we
// can verify before emitting results that fd 1 still refers to the same target.
StdioSanitizationResult SanitizeStandardFds() {
  StdioSanitizationResult result;
#ifndef _WIN32
  for (const int fd : {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO}) {
    if (::fcntl(fd, F_GETFD) == -1 && errno == EBADF) {
      if (fd == STDOUT_FILENO) {
        result.stdout_initially_closed = true;
      }
      const int flags = (fd == STDIN_FILENO) ? O_RDONLY : O_WRONLY;
      int null_fd = -1;
      do {
        null_fd = ::open("/dev/null", flags);
      } while (null_fd < 0 && errno == EINTR);
      if (null_fd < 0) {
        result.ok = false;
        return result;
      }
      if (null_fd != fd) {
        int dup_rc = -1;
        do {
          dup_rc = ::dup2(null_fd, fd);
        } while (dup_rc < 0 && errno == EINTR);
        ::close(null_fd);
        if (dup_rc < 0) {
          result.ok = false;
          return result;
        }
      }
    }
  }
  if (!result.stdout_initially_closed) {
    struct stat st{};
    if (::fstat(STDOUT_FILENO, &st) == 0) {
      result.have_stdout_identity = true;
      result.stdout_dev = st.st_dev;
      result.stdout_ino = st.st_ino;
    }
  }
#endif
  return result;
}

bool StdoutIdentityMatches(const StdioSanitizationResult& initial) {
#ifndef _WIN32
  if (initial.stdout_initially_closed) {
    return false;
  }
  if (!initial.have_stdout_identity) {
    return true;
  }
  struct stat current{};
  if (::fstat(STDOUT_FILENO, &current) != 0) {
    return false;
  }
  return current.st_dev == initial.stdout_dev &&
         current.st_ino == initial.stdout_ino;
#else
  (void)initial;
  return true;
#endif
}
}  // namespace

int main(int argc, char** argv) {
  const StdioSanitizationResult stdio_state = SanitizeStandardFds();
  if (!stdio_state.ok) {
    std::cerr << "failed to sanitize closed standard file descriptors\n";
    return 1;
  }
  // --force: a torn/unparsable WAL tail is truncated to its intact prefix
  // instead of treating the corruption as fatal (the default).
  bool force = false;
  // T2796: unknown leading-dash tokens used to fall through as the database
  // file name -- `tinylamb --help x.db` opened (and created) a DB literally
  // named "--help" while the typo `--forse` silently skipped forcing.
  // Reject unknown options the way postgres_server_main.cpp does, and give
  // --help a real answer.
  std::vector<std::string> args;
  args.reserve(argc - 1);
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg == "--force") {
      force = true;
    } else if (arg == "--help" || arg == "-h") {
      if (stdio_state.stdout_initially_closed) {
        std::cerr << "failed to write help output to standard output: "
                     "standard output is closed\n";
        return 1;
      }
      std::cout
          << "usage: tinylamb [--force] [-h|--help] "
             "<database-name-prefix> < input.sql\n"
          << "  <database-name-prefix>  path prefix for <prefix>.db and "
             "<prefix>.log (a trailing .db is stripped)\n"
          << "  --force                 truncate a torn WAL tail instead "
             "of failing\n"
          << "  -h, --help              show this help message and exit\n";
      std::cout.flush();
      if (!std::cout.good()) {
        std::cerr << "failed to write help output to standard output\n";
        return 1;
      }
      return 0;
    } else if (!arg.empty() && arg.front() == '-') {
      std::cerr << "unknown option: " << arg << '\n'
                << "usage: tinylamb [--force] <database-name-prefix> < "
                   "input.sql\n";
      return 2;
    } else {
      args.push_back(arg);
    }
  }
  if (args.size() != 1 || args[0].empty()) {
    std::cerr
        << "usage: tinylamb [--force] <database-name-prefix> < input.sql\n";
    return 2;
  }
  if (stdio_state.stdout_initially_closed) {
    std::cerr << "failed to write result output to standard output: standard "
                 "output is closed\n";
    return 1;
  }
  // Install both handlers independently without SA_RESTART so a signal
  // arriving while blocked in read(STDIN_FILENO) wakes up immediately instead
  // of deferring until EOF.
#ifndef _WIN32
  struct sigaction sa{};
  sa.sa_handler = HandleInterrupt;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;
  const bool sigint_ok = ::sigaction(SIGINT, &sa, nullptr) == 0;
  const bool sigterm_ok = ::sigaction(SIGTERM, &sa, nullptr) == 0;
#else
  const bool sigint_ok = std::signal(SIGINT, HandleInterrupt) != SIG_ERR;
  const bool sigterm_ok = std::signal(SIGTERM, HandleInterrupt) != SIG_ERR;
#endif
  if (!sigint_ok || !sigterm_ok) {
    std::cerr << "failed to install signal handler(s): ";
    if (!sigint_ok) {
      std::cerr << "SIGINT";
    }
    if (!sigint_ok && !sigterm_ok) {
      std::cerr << " and ";
    }
    if (!sigterm_ok) {
      std::cerr << "SIGTERM";
    }
    std::cerr << "; a clean abort on that signal is not available\n";
  }
  tinylamb::RecoveryManager::SetTornTailTruncationAllowed(force);

  bool read_interrupted = false;
  tinylamb::StatusOr<std::string> sql_input =
      ReadStandardInput(&read_interrupted);
  if (read_interrupted || g_interrupted.load(std::memory_order_acquire)) {
    std::cerr << "interrupted while reading standard input\n";
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  }
  if (!sql_input.HasValue()) {
    std::cerr << sql_input.GetStatus() << '\n';
    return 1;
  }
  std::string sql_text = std::move(sql_input).MoveValue();
  // Strip a leading UTF-8 BOM (0xEF 0xBB 0xBF) commonly emitted by editors.
  if (sql_text.size() >= 3 && static_cast<unsigned char>(sql_text[0]) == 0xEF &&
      static_cast<unsigned char>(sql_text[1]) == 0xBB &&
      static_cast<unsigned char>(sql_text[2]) == 0xBF) {
    sql_text.erase(0, 3);
  }
  // CLI input is already bounded by kMaxSqlInputBytes (16 MiB); do not inherit
  // the server's per-message statement count limit or protocol-specific
  // wording.
  tinylamb::StatusOr<std::vector<std::string>> split =
      tinylamb::pgwire::SplitSqlStatements(sql_text, /*max_statements=*/0);
  if (!split.HasValue()) {
    std::cerr << split.GetStatus() << '\n';
    return 1;
  }
  const std::vector<std::string> statements = std::move(split).MoveValue();
  if (statements.empty()) {
    std::cerr << "no SQL was provided on standard input\n";
    return 2;
  }
  if (g_interrupted.load(std::memory_order_acquire)) {
    std::cerr << "interrupted before opening database\n";
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  }

  // Normalize a trailing ".db" suffix so passing "fresh.db" opens fresh.db +
  // fresh.log rather than silently creating fresh.db.db + fresh.db.log.
  std::string db_prefix = args[0];
  if (db_prefix.size() > 3 && db_prefix.ends_with(".db") &&
      db_prefix[db_prefix.size() - 4] != '/' &&
      db_prefix[db_prefix.size() - 4] != '\\') {
    db_prefix.resize(db_prefix.size() - 3);
  }

  // Same WAL geometry as the server entry point (T2853): a new database
  // preallocates its first WAL segment no matter which binary created it.
  auto database_or_status =
      tinylamb::Database::Create(db_prefix, 1, /*preallocate_new_wal=*/true);
  if (!database_or_status.HasValue()) {
    std::cerr << "failed to open database " << db_prefix << ": "
              << database_or_status.GetStatus() << '\n';
    return 1;
  }
  if (g_interrupted.load(std::memory_order_acquire)) {
    std::cerr << "interrupted after opening database\n";
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  }
  tinylamb::Database& database = *database_or_status.Value();
  tinylamb::TransactionContext context = database.BeginContext();
  tinylamb::SqlEngine engine(database);
  // One implicit transaction wraps every statement of the script unless
  // explicit BEGIN/COMMIT/ROLLBACK statements delimit transactions; the first
  // failure aborts the active transaction (the process exits with non-zero).
  // D4 (docs/design.md): output is buffered and only printed after the
  // commit's durability barrier, so no row reaches the user before the
  // commits it observed are durable.
  std::vector<std::string> pending_output;
  pending_output.reserve(statements.size());
  bool in_explicit_txn = false;
  bool has_statements_in_txn = false;
  // TransactionContext::Abort() reports rollback failures (undo replay or the
  // kAbort WAL append) as a Status. Check it at every failure exit so a failed
  // rollback is not silently misreported as just the original SQL error.
  const auto abort_with_diagnostic = [](tinylamb::TransactionContext& txn,
                                        const char* phase) -> bool {
    const tinylamb::Status status = txn.Abort();
    if (status != tinylamb::Status::kSuccess) {
      std::cerr << "rollback after " << phase << " failed: " << status << '\n';
      return false;
    }
    return true;
  };
  const auto flush_pending_output = [&]() -> bool {
    if (pending_output.empty()) {
      return true;
    }
    if (!StdoutIdentityMatches(stdio_state)) {
      std::cerr << "failed to write result output to standard output: standard "
                   "output descriptor changed\n";
      return false;
    }
    for (const std::string& chunk : pending_output) {
      std::cout << chunk;
    }
    std::cout.flush();
    pending_output.clear();
    // T2794: write failures that arrive without SIGPIPE (/dev/full, NFS
    // errors, a stdout fd the parent already closed) only set the stream's
    // failbit. A result set that never reached the consumer must not exit 0
    // -- that silently seals a truncated output into a "successful" ETL run.
    if (!std::cout.good()) {
      std::cerr << "failed to write result output to standard output\n";
      return false;
    }
    return true;
  };
  const auto commit_current = [&]() -> bool {
    // TransactionManager::PreCommit reports failures as a Status (it catches
    // internally and never rethrows), so a non-success status is the only
    // commit-failure channel here.
    const tinylamb::Status commit_status = context.PreCommit();
    if (commit_status != tinylamb::Status::kSuccess) {
      // NOTE: a non-success status can also mean the versions were already
      // published and only the durability barrier failed; in that case Abort()
      // is a no-op and re-running the script would double-apply. We still
      // report failure here (the caller must inspect the scripts' effects).
      std::cerr << "transaction commit failed (check whether writes were "
                   "already published): "
                << commit_status << "\n";
      abort_with_diagnostic(context, "commit failure");
      return false;
    }
    return flush_pending_output();
  };
  const auto interrupted = [&context](const char* phase) {
    std::cerr << "interrupted " << phase
              << "; rolling back active "
                 "transaction\n";
    const tinylamb::Status abort_status = context.Abort();
    if (abort_status != tinylamb::Status::kSuccess) {
      std::cerr << "rollback after interrupt failed: " << abort_status << '\n';
    }
    // Shell convention: 128 + the signal that interrupted the run.
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  };
  for (const std::string& statement : statements) {
    if (g_interrupted.load()) {
      return interrupted("before a statement");
    }
    const TxnControlKind txn_ctrl = ClassifyTransactionControl(statement);
    if (txn_ctrl == TxnControlKind::kBegin ||
        txn_ctrl == TxnControlKind::kBeginReadOnly) {
      if (in_explicit_txn) {
        std::cerr << "WARNING: there is already a transaction in progress\n";
        continue;
      }
      if (has_statements_in_txn) {
        if (!commit_current()) {
          return 1;
        }
        context = (txn_ctrl == TxnControlKind::kBeginReadOnly)
                      ? database.BeginReadOnlyContext()
                      : database.BeginContext();
        has_statements_in_txn = false;
      } else if (txn_ctrl == TxnControlKind::kBeginReadOnly) {
        if (!abort_with_diagnostic(context, "BEGIN READ ONLY")) {
          return 1;
        }
        context = database.BeginReadOnlyContext();
      }
      in_explicit_txn = true;
      continue;
    }
    if (txn_ctrl == TxnControlKind::kCommit) {
      if (!in_explicit_txn && !has_statements_in_txn) {
        std::cerr << "WARNING: there is no transaction in progress\n";
        continue;
      }
      if (!commit_current()) {
        return 1;
      }
      context = database.BeginContext();
      in_explicit_txn = false;
      has_statements_in_txn = false;
      continue;
    }
    if (txn_ctrl == TxnControlKind::kRollback) {
      if (!in_explicit_txn && !has_statements_in_txn) {
        std::cerr << "WARNING: there is no transaction in progress\n";
        continue;
      }
      abort_with_diagnostic(context, "ROLLBACK");
      pending_output.clear();
      context = database.BeginContext();
      in_explicit_txn = false;
      has_statements_in_txn = false;
      continue;
    }
    try {
      tinylamb::StatusOr<tinylamb::QueryResult> executed =
          engine.Execute(context, statement);
      // Only the external parser child's transient start-up failures are
      // retryable. LastError() is cleared at the start of Execute and is not
      // necessarily filled by every failure path (e.g. a status-only failure
      // after a write was published), so an empty diagnostic must never be
      // taken as "transient parse fork failure" -- replaying such a statement
      // can double-apply DML.
      if (!executed.HasValue() && engine.LastErrorIsTransientParseFailure() &&
          !engine.LastStatementType().has_value() &&
          !engine.LastError().empty()) {
        executed = engine.Execute(context, statement);
      }
      if (!executed.HasValue()) {
        const std::string& last_error = engine.LastError();
        std::cerr << "SQL error: " << last_error;
        if (last_error.empty()) {
          std::cerr << executed.GetStatus();
        }
        std::cerr << '\n';
        abort_with_diagnostic(context, "SQL error");
        return 1;
      }
      std::string buffer;
      executed.Value().ForEach([&buffer](const tinylamb::Row& row) {
        std::ostringstream line;
        line << row << '\n';
        buffer += line.str();
      });
      // Executors latch drain-time failures on their status channel
      // (Next()==false reads as EOF): an unchecked overflow would print
      // as a successful empty result and exit 0.
      if (const tinylamb::Status drain_status = executed.Value().GetStatus();
          drain_status != tinylamb::Status::kSuccess) {
        std::cerr << "SQL error: " << drain_status << '\n';
        abort_with_diagnostic(context, "drain error");
        return 1;
      }
      pending_output.push_back(std::move(buffer));
      has_statements_in_txn = true;
    } catch (const std::exception& error) {
      std::cerr << "error executing statement: " << error.what() << '\n';
      abort_with_diagnostic(context, "exception");
      return 1;
    }
  }
  // T2799: an interrupt that landed during the last statement still gets a
  // clean Abort() before the durability barrier rather than a surprise
  // commit (the buffered output would print, then the signal-default death
  // would hit during PreCommit).
  if (g_interrupted.load()) {
    return interrupted("before commit");
  }
  if (in_explicit_txn) {
    // Uncommitted explicit BEGIN block at EOF rolls back and exits non-zero
    // rather than silently committing or silently discarding writes with
    // exit 0.
    std::cerr << "unclosed transaction at end of input; rolling back\n";
    abort_with_diagnostic(context, "unclosed transaction");
    pending_output.clear();
    return 1;
  }
  if (has_statements_in_txn) {
    if (!commit_current()) {
      return 1;
    }
  } else {
    if (!abort_with_diagnostic(context, "end of input")) {
      return 1;
    }
  }
  // A SIGINT delivered while PreCommit was blocked on the durability barrier
  // (or while the buffered result was being written) cannot undo the commit
  // -- Abort() is a no-op once versions are published -- but reporting a
  // clean exit would claim the script finished uninterrupted. Keep the
  // committed output (it belongs to the caller) and surface the interrupt
  // through the shell-standard 128+SIGINT status.
  if (g_interrupted.load()) {
    std::cerr << "interrupted during commit/output (transaction was "
                 "committed)\n";
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  }
  return 0;
}
