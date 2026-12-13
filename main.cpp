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
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <exception>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/status_or.hpp"
#include "database/database.hpp"
#include "executor/data_chunk.hpp"
#include "executor/executor_base.hpp"
#include "query/sql_engine.hpp"
#include "recovery/recovery_manager.hpp"
#include "server/postgres_protocol.hpp"
#include "type/row.hpp"

namespace {
// T2799 / CLI-02: install SIGINT/SIGTERM handlers that both set an interrupt
// flag and cancel any in-flight Transaction via its lock-free statement
// deadline so Ctrl-C stops long queries promptly and still runs
// context.Abort(). A SECOND interrupt restores the default disposition and
// re-raises.
std::atomic<bool> g_interrupted{false};
std::atomic<int> g_interrupt_signal{SIGINT};
std::atomic<tinylamb::Transaction*> g_active_txn{nullptr};
std::atomic<uint32_t> g_in_signal_handler{0};

void HandleInterrupt(int signo) {
  g_interrupt_signal.store(signo, std::memory_order_seq_cst);
  if (g_interrupted.exchange(true, std::memory_order_acq_rel)) {
    std::signal(SIGINT, SIG_DFL);   // NOLINT(cert-err33-c)
    std::signal(SIGTERM, SIG_DFL);  // NOLINT(cert-err33-c)
    std::raise(signo);              // NOLINT(cert-err33-c)
    return;
  }
  g_in_signal_handler.fetch_add(1, std::memory_order_acq_rel);
  if (tinylamb::Transaction* txn = g_active_txn.load(std::memory_order_acquire);
      txn != nullptr) {
    txn->SetStatementTimeout(std::chrono::milliseconds(1));
  }
  g_in_signal_handler.fetch_sub(1, std::memory_order_acq_rel);
}

class ActiveTxnGuard {
 public:
  explicit ActiveTxnGuard(tinylamb::Transaction* txn) noexcept {
    g_active_txn.store(txn, std::memory_order_release);
    std::atomic_signal_fence(std::memory_order_seq_cst);
    if (g_interrupted.load(std::memory_order_acquire) && txn != nullptr) {
      txn->SetStatementTimeout(std::chrono::milliseconds(1));
    }
  }
  ActiveTxnGuard(const ActiveTxnGuard&) = delete;
  ActiveTxnGuard& operator=(const ActiveTxnGuard&) = delete;
  ~ActiveTxnGuard() { Disarm(); }

  void Disarm() noexcept {
    if (!armed_) {
      return;
    }
    armed_ = false;
    g_active_txn.store(nullptr, std::memory_order_seq_cst);
    std::atomic_signal_fence(std::memory_order_seq_cst);
    while (g_in_signal_handler.load(std::memory_order_acquire) != 0) {
    }
  }

 private:
  bool armed_{true};
};

constexpr size_t kCliStreamChunkBytes = size_t{256} << 10;            // 256 KiB
constexpr size_t kCliMaxPendingOutputMemoryBytes = size_t{16} << 20;  // 16 MiB

void AppendValueFormatted(std::string& out, const tinylamb::Value& v) {
  switch (v.type) {
    case tinylamb::ValueType::kNull:
      out.append("NULL");
      return;
    case tinylamb::ValueType::kInt64: {
      std::array<char, 32> digits{};
      const auto res =
          v.IsUnsigned()
              ? std::to_chars(digits.data(), digits.data() + digits.size(),
                              static_cast<uint64_t>(v.value.int_value))
              : std::to_chars(digits.data(), digits.data() + digits.size(),
                              v.value.int_value);
      out.append(digits.data(), static_cast<size_t>(res.ptr - digits.data()));
      return;
    }
    default:
      out.append(v.AsString());
      return;
  }
}

void AppendChunkRowsFormatted(std::string& out,
                              const tinylamb::DataChunk& chunk) {
  const size_t nrows = chunk.Size();
  const size_t ncols = chunk.ColumnCount();
  std::array<char, 32> digits{};
  for (size_t r = 0; r < nrows; ++r) {
    out.push_back('[');
    for (size_t c = 0; c < ncols; ++c) {
      if (c > 0) {
        out.append(", ");
      }
      const tinylamb::ColumnVector& col = chunk.ColumnAt(c);
      if (col.IsNull(r)) {
        out.append("NULL");
        continue;
      }
      if (!col.IsHeterogeneous() && col.Type() == tinylamb::ValueType::kInt64) {
        const int64_t val = col.IntegerData()[r];
        const auto res =
            col.IsUnsigned()
                ? std::to_chars(digits.data(), digits.data() + digits.size(),
                                static_cast<uint64_t>(val))
                : std::to_chars(digits.data(), digits.data() + digits.size(),
                                val);
        out.append(digits.data(), static_cast<size_t>(res.ptr - digits.data()));
        continue;
      }
      AppendValueFormatted(out, col.ValueAt(r));
    }
    out.append("]\n");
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

// Buffers pre-commit transaction output in memory up to
// kCliMaxPendingOutputMemoryBytes (16 MiB), then spills transparently to an
// anonymous temporary file so large write transactions stay bounded in RAM
// while still honoring D4 (no rows printed before PreCommit durability).
class PendingOutputBuffer {
 public:
  PendingOutputBuffer() = default;
  PendingOutputBuffer(const PendingOutputBuffer&) = delete;
  PendingOutputBuffer& operator=(const PendingOutputBuffer&) = delete;
  ~PendingOutputBuffer() { Clear(); }

  [[nodiscard]] bool Empty() const noexcept {
    return mem_.empty() && spill_ == nullptr;
  }

  [[nodiscard]] bool Append(std::string_view data) {
    if (data.empty()) {
      return true;
    }
    if (spill_ != nullptr) {
      return WriteAll(spill_, data);
    }
    if (mem_.size() <= kCliMaxPendingOutputMemoryBytes &&
        data.size() <= kCliMaxPendingOutputMemoryBytes - mem_.size()) {
      mem_.append(data);
      return true;
    }
    spill_ = std::tmpfile();
    if (spill_ == nullptr) {
      return false;
    }
    if (!mem_.empty()) {
      if (!WriteAll(spill_, mem_)) {
        Clear();
        return false;
      }
      mem_.clear();
      mem_.shrink_to_fit();
    }
    if (!WriteAll(spill_, data)) {
      Clear();
      return false;
    }
    return true;
  }

  void Clear() noexcept {
    mem_.clear();
    mem_.shrink_to_fit();
    if (spill_ != nullptr) {
      std::fclose(spill_);
      spill_ = nullptr;
    }
  }

  [[nodiscard]] bool FlushToStdout(const StdioSanitizationResult& stdio_state) {
    if (Empty()) {
      return true;
    }
    if (!StdoutIdentityMatches(stdio_state)) {
      std::cerr << "failed to write result output to standard output: standard "
                   "output descriptor changed\n";
      Clear();
      return false;
    }
    if (spill_ == nullptr) {
      std::cout.write(mem_.data(), static_cast<std::streamsize>(mem_.size()));
      std::cout.flush();
      mem_.clear();
      if (!std::cout.good()) {
        std::cerr << "failed to write result output to standard output\n";
        return false;
      }
      return true;
    }
    std::rewind(spill_);
    std::vector<char> chunk(kCliStreamChunkBytes);
    for (;;) {
      const size_t got = std::fread(chunk.data(), 1, chunk.size(), spill_);
      if (got > 0) {
        std::cout.write(chunk.data(), static_cast<std::streamsize>(got));
        if (!std::cout.good()) {
          std::cerr << "failed to write result output to standard output\n";
          Clear();
          return false;
        }
      }
      if (got < chunk.size()) {
        if (std::ferror(spill_) != 0) {
          std::cerr << "failed to read spilled CLI output\n";
          Clear();
          return false;
        }
        break;
      }
    }
    std::cout.flush();
    Clear();
    if (!std::cout.good()) {
      std::cerr << "failed to write result output to standard output\n";
      return false;
    }
    return true;
  }

 private:
  static bool WriteAll(std::FILE* file, std::string_view data) {
    return std::fwrite(data.data(), 1, data.size(), file) == data.size();
  }

  std::string mem_;
  std::FILE* spill_{nullptr};
};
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
  bool options_ended = false;
  // T2796 / CLI-02: reject unknown options, support `--` separator for
  // leading-dash database prefixes, and guard against argc == 0 underflow.
  std::vector<std::string> args;
  if (argc > 1) {
    args.reserve(static_cast<size_t>(argc - 1));
  }
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (!options_ended && arg == "--") {
      options_ended = true;
      continue;
    }
    if (!options_ended && arg == "--force") {
      force = true;
    } else if (!options_ended && (arg == "--help" || arg == "-h")) {
      if (stdio_state.stdout_initially_closed) {
        std::cerr << "failed to write help output to standard output: "
                     "standard output is closed\n";
        return 1;
      }
      std::cout << "usage: tinylamb [--force] [-h|--help] [--] "
                   "<database-name-prefix> < input.sql\n"
                << "  <database-name-prefix>  path prefix for <prefix>.db and "
                   "<prefix>.log (a trailing .db is stripped)\n"
                << "  --force                 truncate a torn WAL tail instead "
                   "of failing\n"
                << "  -h, --help              show this help message and exit\n"
                << "  --                      end of options\n";
      std::cout.flush();
      if (!std::cout.good()) {
        std::cerr << "failed to write help output to standard output\n";
        return 1;
      }
      return 0;
    } else if (!options_ended && !arg.empty() && arg.front() == '-') {
      std::cerr << "unknown option: " << arg << '\n'
                << "usage: tinylamb [--force] [--] <database-name-prefix> < "
                   "input.sql\n";
      return 2;
    } else {
      args.push_back(arg);
    }
  }
  if (args.size() != 1 || args[0].empty()) {
    std::cerr << "usage: tinylamb [--force] [--] <database-name-prefix> < "
                 "input.sql\n";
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
  // CLI-01: release the raw stdin buffer immediately after splitting so large
  // SQL scripts are not held twice in memory while executing.
  sql_text.clear();
  sql_text.shrink_to_fit();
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
  std::optional<tinylamb::TransactionContext> context;
  tinylamb::SqlEngine engine(database);
  // One implicit transaction wraps every statement of the script unless
  // explicit BEGIN/COMMIT/ROLLBACK statements delimit transactions; the first
  // failure aborts the active transaction (the process exits with non-zero).
  // D4 / CLI-01: write-transaction output is buffered (spilling to an
  // anonymous temp file past 16 MiB) and printed only after PreCommit's
  // durability barrier; a terminal read-only SELECT with no uncommitted writes
  // streams directly to stdout in 256 KiB chunks.
  PendingOutputBuffer pending_output;
  bool in_explicit_txn = false;
  bool has_statements_in_txn = false;
  bool txn_has_writes = false;
  // TransactionContext::Abort() reports rollback failures (undo replay or the
  // kAbort WAL append) as a Status. Check it at every failure exit so a failed
  // rollback is not silently misreported as just the original SQL error.
  const auto abort_with_diagnostic =
      [](std::optional<tinylamb::TransactionContext>& txn, const char* phase) {
        if (!txn.has_value()) {
          return;
        }
        const tinylamb::Status status = txn->Abort();
        if (status != tinylamb::Status::kSuccess) {
          std::cerr << "rollback after " << phase << " failed: " << status
                    << '\n';
        }
        txn.reset();
      };
  const auto flush_pending_output = [&]() -> bool {
    return pending_output.FlushToStdout(stdio_state);
  };
  const auto commit_current = [&]() -> bool {
    if (!context.has_value()) {
      return flush_pending_output();
    }
    // TransactionManager::PreCommit reports failures as a Status (it catches
    // internally and never rethrows), so a non-success status is the only
    // commit-failure channel here.
    const tinylamb::Status commit_status = context->PreCommit();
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
    context.reset();
    return flush_pending_output();
  };
  const auto interrupted = [&context, &pending_output,
                            &abort_with_diagnostic](const char* phase) {
    std::cerr << "interrupted " << phase
              << "; rolling back active transaction\n";
    pending_output.Clear();
    abort_with_diagnostic(context, "interrupt");
    // Shell convention: 128 + the signal that interrupted the run.
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  };
  std::string batch_buf;
  batch_buf.reserve(kCliStreamChunkBytes);
  tinylamb::DataChunk chunk;
  for (size_t stmt_idx = 0; stmt_idx < statements.size(); ++stmt_idx) {
    const std::string& statement = statements[stmt_idx];
    if (g_interrupted.load(std::memory_order_acquire)) {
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
        has_statements_in_txn = false;
        txn_has_writes = false;
      } else if (context.has_value()) {
        abort_with_diagnostic(context, "transaction switch");
      }
      context.emplace((txn_ctrl == TxnControlKind::kBeginReadOnly)
                          ? database.BeginReadOnlyContext()
                          : database.BeginContext());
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
      in_explicit_txn = false;
      has_statements_in_txn = false;
      txn_has_writes = false;
      continue;
    }
    if (txn_ctrl == TxnControlKind::kRollback) {
      if (!in_explicit_txn && !has_statements_in_txn) {
        std::cerr << "WARNING: there is no transaction in progress\n";
        continue;
      }
      abort_with_diagnostic(context, "ROLLBACK");
      pending_output.Clear();
      in_explicit_txn = false;
      has_statements_in_txn = false;
      txn_has_writes = false;
      continue;
    }
    if (!context.has_value()) {
      context.emplace(database.BeginContext());
    }
    try {
      const char* interrupt_phase = nullptr;
      int error_exit = 0;
      {
        ActiveTxnGuard active_txn(&context->txn_);
        tinylamb::StatusOr<tinylamb::QueryResult> executed =
            engine.Execute(*context, statement);
        // Only the external parser child's transient start-up failures are
        // retryable. LastError() is cleared at the start of Execute and is not
        // necessarily filled by every failure path (e.g. a status-only failure
        // after a write was published), so an empty diagnostic must never be
        // taken as "transient parse fork failure" -- replaying such a statement
        // can double-apply DML.
        if (!executed.HasValue() &&
            !g_interrupted.load(std::memory_order_acquire) &&
            engine.LastErrorIsTransientParseFailure() &&
            !engine.LastStatementType().has_value() &&
            !engine.LastError().empty()) {
          executed = engine.Execute(*context, statement);
        }
        if (g_interrupted.load(std::memory_order_acquire)) {
          interrupt_phase = "during statement execution";
        } else if (!executed.HasValue()) {
          const std::string& last_error = engine.LastError();
          std::cerr << "SQL error: " << last_error;
          if (last_error.empty()) {
            std::cerr << executed.GetStatus();
          }
          std::cerr << '\n';
          error_exit = 1;
        } else {
          const bool is_select =
              engine.LastStatementType() == tinylamb::StatementType::kSelect;
          if (!is_select) {
            txn_has_writes = true;
          }
          const bool stream_directly = !in_explicit_txn && !txn_has_writes &&
                                       is_select && pending_output.Empty() &&
                                       (stmt_idx + 1 == statements.size());
          if (stream_directly && !StdoutIdentityMatches(stdio_state)) {
            std::cerr << "failed to write result output to standard output: "
                         "standard output descriptor changed\n";
            error_exit = 2;
          } else {
            batch_buf.clear();
            const auto flush_batch = [&]() -> bool {
              if (batch_buf.empty()) {
                return true;
              }
              if (stream_directly) {
                std::cout.write(batch_buf.data(),
                                static_cast<std::streamsize>(batch_buf.size()));
                batch_buf.clear();
                if (!std::cout.good()) {
                  std::cerr
                      << "failed to write result output to standard output\n";
                  return false;
                }
                return true;
              }
              if (!pending_output.Append(batch_buf)) {
                std::cerr << "failed to buffer CLI result output\n";
                return false;
              }
              batch_buf.clear();
              return true;
            };
            tinylamb::QueryResult& result = executed.Value();
            while (result.NextBatch(&chunk) != 0) {
              if (g_interrupted.load(std::memory_order_acquire)) {
                interrupt_phase = "while reading query results";
                break;
              }
              AppendChunkRowsFormatted(batch_buf, chunk);
              if (batch_buf.size() >= kCliStreamChunkBytes) {
                if (!flush_batch()) {
                  error_exit = 3;
                  break;
                }
              }
            }
            if (interrupt_phase == nullptr && error_exit == 0) {
              if (g_interrupted.load(std::memory_order_acquire)) {
                interrupt_phase = "while reading query results";
              } else if (const tinylamb::Status drain_status =
                             result.GetStatus();
                         drain_status != tinylamb::Status::kSuccess) {
                // Executors latch drain-time failures on their status channel
                // (NextBatch()==0 reads as EOF): an unchecked overflow would
                // print as a successful empty result and exit 0.
                std::cerr << "SQL error: " << drain_status << '\n';
                error_exit = 4;
              } else if (!flush_batch()) {
                error_exit = 3;
              } else if (stream_directly) {
                std::cout.flush();
                if (!std::cout.good()) {
                  std::cerr
                      << "failed to write result output to standard output\n";
                  error_exit = 5;
                }
              }
            }
          }
        }
      }
      // ActiveTxnGuard is now disarmed before Abort()/reset() can destroy txn_.
      if (interrupt_phase != nullptr) {
        return interrupted(interrupt_phase);
      }
      if (error_exit != 0) {
        pending_output.Clear();
        const char* phase = "SQL error";
        if (error_exit == 2) {
          phase = "stdout mismatch";
        } else if (error_exit == 3) {
          phase = "output write error";
        } else if (error_exit == 4) {
          phase = "drain error";
        } else if (error_exit == 5) {
          phase = "stdout flush error";
        }
        abort_with_diagnostic(context, phase);
        return 1;
      }
      has_statements_in_txn = true;
    } catch (const std::exception& error) {
      std::cerr << "error executing statement: " << error.what() << '\n';
      pending_output.Clear();
      abort_with_diagnostic(context, "exception");
      return 1;
    } catch (...) {
      std::cerr << "error executing statement: unknown exception\n";
      pending_output.Clear();
      abort_with_diagnostic(context, "unknown exception");
      return 1;
    }
  }
  // T2799: an interrupt that landed during the last statement still gets a
  // clean Abort() before the durability barrier rather than a surprise
  // commit (the buffered output would print, then the signal-default death
  // would hit during PreCommit).
  if (g_interrupted.load(std::memory_order_acquire)) {
    return interrupted("before commit");
  }
  if (in_explicit_txn) {
    // Uncommitted explicit BEGIN block at EOF rolls back and exits non-zero
    // rather than silently committing or silently discarding writes with
    // exit 0.
    std::cerr << "unclosed transaction at end of input; rolling back\n";
    abort_with_diagnostic(context, "unclosed transaction");
    pending_output.Clear();
    return 1;
  }
  if (has_statements_in_txn) {
    if (!commit_current()) {
      return 1;
    }
  } else if (context.has_value()) {
    abort_with_diagnostic(context, "idle transaction cleanup");
  }
  // A SIGINT delivered while PreCommit was blocked on the durability barrier
  // (or while the buffered result was being written) cannot undo the commit
  // -- Abort() is a no-op once versions are published -- but reporting a
  // clean exit would claim the script finished uninterrupted. Keep the
  // committed output (it belongs to the caller) and surface the interrupt
  // through the shell-standard 128+SIGINT status.
  if (g_interrupted.load(std::memory_order_acquire)) {
    std::cerr << "interrupted during commit/output (transaction was "
                 "committed)\n";
    return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
  }
  return 0;
}
