/** Copyright 2023 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef _WIN32
#include <unistd.h>
#endif

#include <array>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstdint>
#include <exception>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/file_io.hpp"
#include "common/status_or.hpp"
#include "common/string_util.hpp"
#include "database/database.hpp"
#include "executor/executor_base.hpp"
#include "expression/data_chunk.hpp"
#include "query/sql_engine.hpp"
#include "recovery/recovery_manager.hpp"
#include "server/cli_util.hpp"
#include "server/postgres_protocol.hpp"
#include "server/sql_scanner.hpp"
#include "type/row.hpp"

namespace tinylamb {
namespace {

// T2799 / CLI-02: install SIGINT/SIGTERM handlers that set an interrupt flag
// and cancel any in-flight Transaction; a second interrupt restores default &
// raises.
std::atomic<bool> g_interrupted{false};
std::atomic<int> g_interrupt_signal{SIGINT};
std::atomic<Transaction*> g_active_txn{nullptr};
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
  if (Transaction* txn = g_active_txn.load(std::memory_order_acquire);
      txn != nullptr) {
    txn->Cancel();
  }
  g_in_signal_handler.fetch_sub(1, std::memory_order_acq_rel);
}

class ActiveTxnGuard {
 public:
  explicit ActiveTxnGuard(Transaction* txn) noexcept {
    g_active_txn.store(txn, std::memory_order_release);
    std::atomic_signal_fence(std::memory_order_seq_cst);
    if (g_interrupted.load(std::memory_order_acquire) && txn != nullptr) {
      txn->Cancel();
    }
  }
  ActiveTxnGuard(const ActiveTxnGuard&) = delete;
  ActiveTxnGuard& operator=(const ActiveTxnGuard&) = delete;
  ActiveTxnGuard(ActiveTxnGuard&&) = delete;
  ActiveTxnGuard& operator=(ActiveTxnGuard&&) = delete;
  ~ActiveTxnGuard() {
    g_active_txn.store(nullptr, std::memory_order_seq_cst);
    std::atomic_signal_fence(std::memory_order_seq_cst);
    while (g_in_signal_handler.load(std::memory_order_acquire) != 0) {
    }
  }
};

constexpr size_t kCliStreamChunkBytes = size_t{256} << 10;            // 256 KiB
constexpr size_t kCliMaxPendingOutputMemoryBytes = size_t{16} << 20;  // 16 MiB
constexpr size_t kMaxSqlInputBytes = size_t{16} << 20;                // 16 MiB

bool Interrupted() noexcept {
  return g_interrupted.load(std::memory_order_acquire);
}
int SignalExitCode() noexcept {
  return 128 + g_interrupt_signal.load(std::memory_order_seq_cst);
}
int FailInterrupted(std::string_view msg) {
  std::cerr << msg << '\n';
  return SignalExitCode();
}

void AppendInt64(std::string& out, int64_t val, bool is_unsigned,
                 std::array<char, 32>& digits) {
  const auto res =
      is_unsigned
          ? std::to_chars(digits.data(), digits.data() + digits.size(),
                          static_cast<uint64_t>(val))
          : std::to_chars(digits.data(), digits.data() + digits.size(), val);
  out.append(digits.data(), static_cast<size_t>(res.ptr - digits.data()));
}

void AppendChunkRowsFormatted(std::string& out, const DataChunk& chunk) {
  std::array<char, 32> digits{};
  for (size_t r = 0; r < chunk.Size(); ++r) {
    out.push_back('[');
    for (size_t c = 0; c < chunk.ColumnCount(); ++c) {
      if (c > 0) {
        out.append(", ");
      }
      const ColumnVector& col = chunk.ColumnAt(c);
      if (col.IsNull(r)) {
        out.append("NULL");
      } else if (!col.IsHeterogeneous() && col.Type() == ValueType::kInt64) {
        AppendInt64(out, col.IntegerData()[r], col.IsUnsigned(), digits);
      } else if (const Value v = col.ValueAt(r); v.type == ValueType::kInt64) {
        AppendInt64(out, v.value.int_value, v.IsUnsigned(), digits);
      } else {
        out.append(v.type == ValueType::kNull ? "NULL" : v.AsString());
      }
    }
    out.append("]\n");
  }
}

StatusOr<std::string> ReadStandardInput(bool* interrupted_out) {
  std::string sql;
  std::array<char, 65536> buffer{};
  for (;;) {
    if (Interrupted()) {
      *interrupted_out = true;
      return sql;
    }
#ifndef _WIN32
    const ssize_t got = ::read(STDIN_FILENO, buffer.data(), buffer.size());
    if (got == 0) {
      break;
    }
    if (got < 0) {
      if (errno == EINTR) {
        continue;
      }
      return StatusError(StatusCode::kIOError, "failed to read standard input");
    }
#else
    std::cin.read(buffer.data(), static_cast<std::streamsize>(buffer.size()));
    const std::streamsize got = std::cin.gcount();
#endif
    if (got > 0) {
      const auto n = static_cast<size_t>(got);
      if (n > kMaxSqlInputBytes || sql.size() > kMaxSqlInputBytes - n) {
        return StatusError(
            StatusCode::kTooBigData,
            "standard input exceeds the " + std::to_string(kMaxSqlInputBytes) +
                "-byte SQL input limit; split the script into smaller inputs");
      }
      sql.append(buffer.data(), n);
    }
#ifdef _WIN32
    if (!std::cin) {
      break;
    }
#endif
  }
#ifdef _WIN32
  if (std::cin.bad()) {
    return StatusError(StatusCode::kIOError, "failed to read standard input");
  }
#endif
  return sql;
}

enum class TxnControlKind { kNone, kBegin, kBeginReadOnly, kCommit, kRollback };

TxnControlKind ClassifyTransactionControl(std::string_view sql) {
  std::vector<std::string_view> tokens;
  for (size_t i = 0; i < sql.size();) {
    static_cast<void>(pgwire::SkipSqlTrivia(sql, &i));
    if (i >= sql.size()) {
      break;
    }
    if (std::isalpha(static_cast<unsigned char>(sql[i])) == 0) {
      return TxnControlKind::kNone;
    }
    const size_t start = i;
    while (i < sql.size() &&
           (std::isalnum(static_cast<unsigned char>(sql[i])) != 0 ||
            sql[i] == '_')) {
      ++i;
    }
    tokens.push_back(sql.substr(start, i - start));
    if (tokens.size() > 5) {
      return TxnControlKind::kNone;
    }
  }
  if (tokens.empty()) {
    return TxnControlKind::kNone;
  }
  auto eq = [](std::string_view a, std::string_view b) {
    return IdentifierEquals(a, b);
  };
  auto is_opt = [&](std::string_view t) {
    return eq(t, "WORK") || eq(t, "TRANSACTION");
  };
  const std::string_view first = tokens[0];
  if (eq(first, "BEGIN") || (eq(first, "START") && tokens.size() >= 2 &&
                             eq(tokens[1], "TRANSACTION"))) {
    size_t idx = eq(first, "START") ? 2 : 1;
    if (eq(first, "BEGIN") && idx < tokens.size() && is_opt(tokens[idx])) {
      ++idx;
    }
    if (idx == tokens.size()) {
      return TxnControlKind::kBegin;
    }
    if (idx + 2 == tokens.size() && eq(tokens[idx], "READ")) {
      if (eq(tokens[idx + 1], "ONLY")) {
        return TxnControlKind::kBeginReadOnly;
      }
      if (eq(tokens[idx + 1], "WRITE")) {
        return TxnControlKind::kBegin;
      }
    }
    return TxnControlKind::kNone;
  }
  if (tokens.size() == 1 || (tokens.size() == 2 && is_opt(tokens[1]))) {
    if (eq(first, "COMMIT") || eq(first, "END")) {
      return TxnControlKind::kCommit;
    }
    if (eq(first, "ROLLBACK") || eq(first, "ABORT")) {
      return TxnControlKind::kRollback;
    }
  }
  return TxnControlKind::kNone;
}

bool CheckStdout(std::string_view data, bool flush) {
  if (!data.empty()) {
    std::cout.write(data.data(), static_cast<std::streamsize>(data.size()));
  }
  if (flush) {
    std::cout.flush();
  }
  if (!std::cout.good()) {
    std::cerr << "failed to write result output to standard output\n";
    return false;
  }
  return true;
}

// Buffers pre-commit output in memory up to kCliMaxPendingOutputMemoryBytes
// (16 MiB), then spills to an unlinked temp file so D4 holds without unbounded
// RAM.
class PendingOutputBuffer {
 public:
  PendingOutputBuffer() = default;
  PendingOutputBuffer(const PendingOutputBuffer&) = delete;
  PendingOutputBuffer& operator=(const PendingOutputBuffer&) = delete;
  PendingOutputBuffer(PendingOutputBuffer&&) = delete;
  PendingOutputBuffer& operator=(PendingOutputBuffer&&) = delete;
  ~PendingOutputBuffer() { Clear(); }

  [[nodiscard]] bool Empty() const noexcept {
    return mem_.empty() && spill_fd_ < 0;
  }

  [[nodiscard]] bool Append(std::string_view data) {
    if (data.empty()) {
      return true;
    }
    if (spill_fd_ < 0) {
      if (mem_.size() <= kCliMaxPendingOutputMemoryBytes &&
          data.size() <= kCliMaxPendingOutputMemoryBytes - mem_.size()) {
        mem_.append(data);
        return true;
      }
      spill_fd_ = platform::OpenUnlinkedTempFile();
      if (spill_fd_ < 0 ||
          (!mem_.empty() &&
           platform::WriteAll(spill_fd_, mem_.data(), mem_.size()) != 0)) {
        return Clear(), false;
      }
      std::string{}.swap(mem_);
    }
    if (platform::WriteAll(spill_fd_, data.data(), data.size()) != 0) {
      return Clear(), false;
    }
    return true;
  }

  void Clear() noexcept {
    std::string{}.swap(mem_);
    if (spill_fd_ >= 0) {
      platform::ReleaseFile(spill_fd_);
      spill_fd_ = -1;
    }
  }

  [[nodiscard]] bool FlushToStdout(
      const cli::StdioSanitizationResult& stdio_state) {
    if (Empty()) {
      return true;
    }
    if (!cli::StdoutIdentityMatches(stdio_state)) {
      std::cerr << "failed to write result output to standard output: standard "
                   "output descriptor changed\n";
      return Clear(), false;
    }
    if (spill_fd_ < 0) {
      const bool ok = CheckStdout(mem_, /*flush=*/true);
      mem_.clear();
      return ok;
    }
    std::vector<char> chunk(kCliStreamChunkBytes);
    for (int64_t offset = 0;;) {
      const ssize_t got =
          platform::Pread(spill_fd_, chunk.data(), chunk.size(), offset);
      if (got > 0) {
        offset += got;
        if (!CheckStdout(
                std::string_view(chunk.data(), static_cast<size_t>(got)),
                false)) {
          return Clear(), false;
        }
      } else if (got == 0) {
        break;
      } else if (errno != EINTR) {
        std::cerr << "failed to read spilled CLI output\n";
        return Clear(), false;
      }
    }
    Clear();
    return CheckStdout({}, /*flush=*/true);
  }

 private:
  std::string mem_;
  int spill_fd_{-1};
};

std::optional<int> ParseCliArgs(int argc, char** argv,
                                const cli::StdioSanitizationResult& stdio_state,
                                bool* force, std::string* db_prefix) {
  constexpr const char* kShortUsage =
      "usage: tinylamb [--force] [--] <database-name-prefix> < input.sql\n";
  bool options_ended = false;
  std::vector<std::string> args;
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (!options_ended && arg == "--") {
      options_ended = true;
    } else if (!options_ended && arg == "--force") {
      *force = true;
    } else if (!options_ended && (arg == "--help" || arg == "-h")) {
      if (stdio_state.stdout_initially_closed) {
        std::cerr << "failed to write help output to standard output: "
                     "standard output is closed\n";
        return 1;
      }
      std::cout << "usage: tinylamb [--force] [-h|--help] [--] "
                   "<database-name-prefix> < input.sql\n"
                   "  <database-name-prefix>  path prefix for <prefix>.db and "
                   "<prefix>.log (a trailing .db is stripped)\n"
                   "  --force                 truncate a torn WAL tail instead "
                   "of failing\n"
                   "  -h, --help              show this help message and exit\n"
                   "  --                      end of options\n";
      std::cout.flush();
      if (!std::cout.good()) {
        std::cerr << "failed to write help output to standard output\n";
        return 1;
      }
      return 0;
    } else if (!options_ended && !arg.empty() && arg.front() == '-') {
      std::cerr << "unknown option: " << arg << '\n' << kShortUsage;
      return 2;
    } else {
      args.emplace_back(arg);
    }
  }
  if (args.size() != 1 || args[0].empty()) {
    std::cerr << kShortUsage;
    return 2;
  }
  if (stdio_state.stdout_initially_closed) {
    std::cerr << "failed to write result output to standard output: standard "
                 "output is closed\n";
    return 1;
  }
  *db_prefix = cli::NormalizeDatabasePrefix(std::move(args[0]));
  return std::nullopt;
}

void InstallSignalHandlers() {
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
    std::cerr << "failed to install signal handler(s): "
              << (!sigint_ok ? "SIGINT" : "")
              << (!sigint_ok && !sigterm_ok ? " and " : "")
              << (!sigterm_ok ? "SIGTERM" : "")
              << "; a clean abort on that signal is not available\n";
  }
}

struct CliSession {
  CliSession(Database& d, const cli::StdioSanitizationResult& s)
      : db(d), stdio_state(s) {
    batch_buf.reserve(kCliStreamChunkBytes);
  }
  Database& db;
  const cli::StdioSanitizationResult& stdio_state;
  SqlEngine engine{db};
  std::optional<TransactionContext> context;
  PendingOutputBuffer pending_output;
  bool in_explicit_txn{false}, has_statements{false}, has_writes{false};
  std::string batch_buf;
  DataChunk chunk;

  void Abort(const char* phase) {
    if (!context.has_value()) {
      return;
    }
    if (const Status st = context->Abort(); st != Status::kSuccess) {
      std::cerr << "rollback after " << phase << " failed: " << st << '\n';
    }
    context.reset();
  }
  int Fail(const char* phase) {
    pending_output.Clear();
    Abort(phase);
    return 1;
  }
  int Interrupt(const char* phase) {
    std::cerr << "interrupted " << phase
              << "; rolling back active transaction\n";
    pending_output.Clear();
    Abort("interrupt");
    return SignalExitCode();
  }
  bool Commit() {
    if (context.has_value()) {
      if (const Status st = context->PreCommit(); st != Status::kSuccess) {
        std::cerr << "transaction commit failed (check whether writes were "
                     "already published): "
                  << st << "\n";
        Abort("commit failure");
        return false;
      }
      context.reset();
    }
    return pending_output.FlushToStdout(stdio_state);
  }
  void ResetTxnFlags() noexcept {
    in_explicit_txn = has_statements = has_writes = false;
  }

  struct ExecResult {
    bool interrupted{false};
    const char* phase{nullptr};
  };

  ExecResult ExecuteInsideTxn(TransactionContext& ctx, const std::string& sql,
                              bool is_last) {
    ActiveTxnGuard active_txn(&ctx.txn_);
    StatusOr<QueryResult> executed = engine.Execute(ctx, sql);
    if (!executed.HasValue() && !Interrupted() &&
        engine.LastErrorIsTransientParseFailure() &&
        !engine.LastStatementType().has_value() &&
        !engine.LastError().empty()) {
      executed = engine.Execute(ctx, sql);
    }
    if (Interrupted()) {
      return {.interrupted = true, .phase = "during statement execution"};
    }
    if (!executed.HasValue()) {
      const std::string& err = engine.LastError();
      std::cerr << "SQL error: "
                << (err.empty() ? ToString(executed.GetStatus()) : err) << '\n';
      return {.interrupted = false, .phase = "SQL error"};
    }
    const bool is_select = engine.LastStatementType() == StatementType::kSelect;
    has_writes |= !is_select;
    const bool stream = !in_explicit_txn && !has_writes && is_select &&
                        pending_output.Empty() && is_last;
    if (stream && !cli::StdoutIdentityMatches(stdio_state)) {
      std::cerr << "failed to write result output to standard output: standard "
                   "output descriptor changed\n";
      return {.interrupted = false, .phase = "stdout mismatch"};
    }
    batch_buf.clear();
    auto flush = [&]() -> bool {
      if (batch_buf.empty()) {
        return true;
      }
      const bool ok = stream ? CheckStdout(batch_buf, false)
                             : pending_output.Append(batch_buf);
      if (!ok && !stream) {
        std::cerr << "failed to buffer CLI result output\n";
      }
      batch_buf.clear();
      return ok;
    };
    QueryResult& result = executed.Value();
    while (result.NextBatch(&chunk) != 0) {
      if (Interrupted()) {
        return {.interrupted = true, .phase = "while reading query results"};
      }
      AppendChunkRowsFormatted(batch_buf, chunk);
      if (batch_buf.size() >= kCliStreamChunkBytes && !flush()) {
        return {.interrupted = false, .phase = "output write error"};
      }
    }
    if (Interrupted()) {
      return {.interrupted = true, .phase = "while reading query results"};
    }
    if (const Status st = result.GetStatus(); st != Status::kSuccess) {
      std::cerr << "SQL error: " << st << '\n';
      return {.interrupted = false, .phase = "drain error"};
    }
    if (!flush()) {
      return {.interrupted = false, .phase = "output write error"};
    }
    if (stream && !CheckStdout({}, true)) {
      return {.interrupted = false, .phase = "stdout flush error"};
    }
    return {};
  }

  std::optional<int> RunStatement(const std::string& sql, bool is_last) {
    TransactionContext& ctx =
        context.has_value() ? *context : context.emplace(db.BeginContext());
    try {
      const ExecResult res = ExecuteInsideTxn(ctx, sql, is_last);
      if (res.phase != nullptr) {
        return res.interrupted ? Interrupt(res.phase) : Fail(res.phase);
      }
      has_statements = true;
      return std::nullopt;
    } catch (const std::exception& error) {
      std::cerr << "error executing statement: " << error.what() << '\n';
      return Fail("exception");
    } catch (...) {
      std::cerr << "error executing statement: unknown exception\n";
      return Fail("unknown exception");
    }
  }

  int RunStatements(const std::vector<std::string>& statements) {
    for (size_t idx = 0; idx < statements.size(); ++idx) {
      if (Interrupted()) {
        return Interrupt("before a statement");
      }
      const TxnControlKind ctrl = ClassifyTransactionControl(statements[idx]);
      if (ctrl == TxnControlKind::kBegin ||
          ctrl == TxnControlKind::kBeginReadOnly) {
        if (in_explicit_txn) {
          std::cerr << "WARNING: there is already a transaction in progress\n";
          continue;
        }
        if (has_statements) {
          if (!Commit()) {
            return 1;
          }
          ResetTxnFlags();
        } else {
          Abort("transaction switch");
        }
        context.emplace((ctrl == TxnControlKind::kBeginReadOnly)
                            ? db.BeginReadOnlyContext()
                            : db.BeginContext());
        in_explicit_txn = true;
      } else if (ctrl == TxnControlKind::kCommit ||
                 ctrl == TxnControlKind::kRollback) {
        if (!in_explicit_txn && !has_statements) {
          std::cerr << "WARNING: there is no transaction in progress\n";
          continue;
        }
        if (ctrl == TxnControlKind::kCommit) {
          if (!Commit()) {
            return 1;
          }
        } else {
          Abort("ROLLBACK");
          pending_output.Clear();
        }
        ResetTxnFlags();
      } else if (const auto rc = RunStatement(statements[idx],
                                              idx + 1 == statements.size());
                 rc.has_value()) {
        return *rc;
      }
    }
    if (Interrupted()) {
      return Interrupt("before commit");
    }
    if (in_explicit_txn) {
      std::cerr << "unclosed transaction at end of input; rolling back\n";
      Abort("unclosed transaction");
      pending_output.Clear();
      return 1;
    }
    if (has_statements) {
      if (!Commit()) {
        return 1;
      }
    } else {
      Abort("idle transaction cleanup");
    }
    if (Interrupted()) {
      return FailInterrupted(
          "interrupted during commit/output (transaction was committed)");
    }
    return 0;
  }
};

int RunCli(int argc, char** argv) {
  const cli::StdioSanitizationResult stdio_state = cli::SanitizeStandardFds();
  if (!stdio_state.ok) {
    std::cerr << "failed to sanitize closed standard file descriptors\n";
    return 1;
  }
  bool force = false;
  std::string db_prefix;
  if (const auto rc = ParseCliArgs(argc, argv, stdio_state, &force, &db_prefix);
      rc.has_value()) {
    return *rc;
  }
  InstallSignalHandlers();
  RecoveryManager::SetTornTailTruncationAllowed(force);

  bool read_interrupted = false;
  StatusOr<std::string> sql_input = ReadStandardInput(&read_interrupted);
  if (read_interrupted || Interrupted()) {
    return FailInterrupted("interrupted while reading standard input");
  }
  if (!sql_input.HasValue()) {
    std::cerr << sql_input.GetStatus() << '\n';
    return 1;
  }
  std::string sql_text = std::move(sql_input).MoveValue();
  if (sql_text.starts_with("\xEF\xBB\xBF")) {
    sql_text.erase(0, 3);
  }
  StatusOr<std::vector<std::string>> split =
      pgwire::SplitSqlStatements(sql_text, /*max_statements=*/0);
  if (!split.HasValue()) {
    std::cerr << split.GetStatus() << '\n';
    return 1;
  }
  const std::vector<std::string> statements = std::move(split).MoveValue();
  std::string{}.swap(sql_text);
  if (statements.empty()) {
    std::cerr << "no SQL was provided on standard input\n";
    return 2;
  }
  if (Interrupted()) {
    return FailInterrupted("interrupted before opening database");
  }
  auto db_or = Database::Create(db_prefix, 1, /*preallocate_new_wal=*/true);
  if (!db_or.HasValue()) {
    std::cerr << "failed to open database " << db_prefix << ": "
              << db_or.GetStatus() << '\n';
    return 1;
  }
  if (Interrupted()) {
    return FailInterrupted("interrupted after opening database");
  }
  return CliSession(*db_or.Value(), stdio_state).RunStatements(statements);
}

}  // namespace
}  // namespace tinylamb

int main(int argc, char** argv) { return tinylamb::RunCli(argc, argv); }
