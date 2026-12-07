/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

// End-to-end tests for the `tinylamb` CLI executable (main.cpp): a SQL script
// arrives on standard input, runs as one implicit transaction, and buffered
// rows print only after the durability barrier.

#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

#include <array>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>

#include "common/platform/process.hpp"
#include "gtest/gtest.h"

namespace {

class CliMainTest : public ::testing::Test {
 public:
  void SetUp() override {
    dir_ = std::filesystem::temp_directory_path() /
           ("cli_main_test-" + std::to_string(tinylamb::platform::GetPid())) /
           ::testing::UnitTest::GetInstance()->current_test_info()->name();
    // T2805: a failed SetUp used to surface as a mysterious "CLI errored"
    // three steps later; state the environment failure at its source.
    std::error_code ec;
    std::filesystem::create_directories(dir_, ec);
    ASSERT_FALSE(ec) << "SetUp: create_directories(" << dir_
                     << ") failed: " << ec.message();
  }

  void TearDown() override {
    // T2805: leaked directories poison the next run's paths; report the
    // removal failure (a destructor may not throw, so EXPECT not ASSERT).
    std::error_code ec;
    std::filesystem::remove_all(dir_, ec);
    EXPECT_FALSE(ec) << "TearDown: remove_all(" << dir_
                     << ") failed: " << ec.message();
    // Best-effort removal of the per-pid parent directory once empty.
    std::error_code parent_ec;
    std::filesystem::remove(dir_.parent_path(), parent_ec);
  }

 protected:
  static std::string ShellQuote(const std::string& s) {
#ifdef _WIN32
    std::string out = "\"";
    out.reserve(s.size() + 2);
    for (char c : s) {
      if (c == '"') {
        out += "\"\"";
      } else {
        out.push_back(c);
      }
    }
    out.push_back('"');
    return out;
#else
    std::string out = "'";
    out.reserve((s.size() * 4) + 2);
    for (char c : s) {
      if (c == '\'') {
        out += "'\\''";
      } else {
        out += c;
      }
    }
    out += "'";
    return out;
#endif
  }

  // Runs the sibling `tinylamb` executable with `sql` on stdin. Returns the
  // process exit status and fills stdout/stderr.
  int RunCli(std::string_view sql, std::string* out, std::string* err) {
    return RunCliRaw(sql, ShellQuote((dir_ / "db").string()), dir_ / "stdout",
                     out, err);
  }

  // T2804: variant with the full argument string (flags, arity mistakes)
  // and the stdout redirect target under test control, so argument
  // handling, statement splitting, and write-failure paths get pinned
  // instead of only the happy path.
  int RunCliRaw(std::string_view sql, const std::string& args,
                const std::filesystem::path& stdout_path, std::string* out,
                std::string* err) {
    const std::filesystem::path exe = BinaryPath("tinylamb");
    if (exe.empty()) {
      *err = "cannot locate the test executable to find sibling tinylamb";
      return -1;
    }
    if (!std::filesystem::exists(exe)) {
      *err = "tinylamb executable not found next to the test binary";
      return -1;
    }
    const std::filesystem::path input = dir_ / "input.sql";
    const std::filesystem::path stderr_path = dir_ / "stderr";
    {
      std::ofstream in(input, std::ios::binary);
      EXPECT_TRUE(in.is_open()) << "cannot create " << input;
      in << sql;
      EXPECT_TRUE(in.good()) << "cannot write " << input;
    }
    // Redirect stdin/stdout/stderr through the platform shell so that streams
    // behave identically to an interactive invocation. Quote every path
    // individually so spaces or special characters in build/temp paths never
    // split the command.
#ifdef _WIN32
    const std::string command =
        "cmd.exe /S /C \"" + ShellQuote(exe.string()) + " " + args + " < " +
        ShellQuote(input.string()) + " > " + ShellQuote(stdout_path.string()) +
        " 2> " + ShellQuote(stderr_path.string()) + "\"";
#else
    const std::string command =
        "/bin/sh -c " + ShellQuote(ShellQuote(exe.string()) + " " + args +
                                   " < " + ShellQuote(input.string()) + " > " +
                                   ShellQuote(stdout_path.string()) + " 2> " +
                                   ShellQuote(stderr_path.string()));
#endif
    // NOLINTNEXTLINE(cert-env33-c,concurrency-mt-unsafe): synchronous child.
    const int status = std::system(command.c_str());
    // /dev/full READS back as an endless NUL stream (never EOF), so only
    // capture stdout when it was redirected to a regular file in dir_.
    if (stdout_path.parent_path() == dir_) {
      ReadFile(stdout_path, out);
    } else {
      out->clear();
    }
    ReadFile(stderr_path, err);
#ifndef _WIN32
    if (WIFEXITED(status)) {
      return WEXITSTATUS(status);
    }
    return -1;
#else
    // std::system() on Windows reports the child's exit code directly; there
    // is no wait(2) status word to decode with WIFEXITED/WEXITSTATUS.
    return status;
#endif
  }

#ifndef _WIN32
  int RunCliClosedFd(std::string_view sql, const std::string& args,
                     int closed_fd, std::string* out, std::string* err) {
    const std::filesystem::path exe = BinaryPath("tinylamb");
    if (exe.empty()) {
      *err = "cannot locate the test executable to find sibling tinylamb";
      return -1;
    }
    if (!std::filesystem::exists(exe)) {
      *err = "tinylamb executable not found next to the test binary";
      return -1;
    }
    const std::filesystem::path input = dir_ / "input.sql";
    const std::filesystem::path stdout_path = dir_ / "stdout";
    const std::filesystem::path stderr_path = dir_ / "stderr";
    {
      std::ofstream in(input, std::ios::binary);
      EXPECT_TRUE(in.is_open()) << "cannot create " << input;
      in << sql;
      EXPECT_TRUE(in.good()) << "cannot write " << input;
    }
    std::string redir = " < " + ShellQuote(input.string());
    if (closed_fd == 1) {
      redir += " 1>&- 2> " + ShellQuote(stderr_path.string());
    } else {
      redir += " > " + ShellQuote(stdout_path.string()) + " 2>&-";
    }
    const std::string command =
        "/bin/sh -c " +
        ShellQuote(ShellQuote(exe.string()) + " " + args + redir);
    // NOLINTNEXTLINE(cert-env33-c,concurrency-mt-unsafe): synchronous child.
    const int status = std::system(command.c_str());
    if (closed_fd == 1) {
      out->clear();
      ReadFile(stderr_path, err);
    } else {
      ReadFile(stdout_path, out);
      err->clear();
    }
    if (WIFEXITED(status)) {
      return WEXITSTATUS(status);
    }
    return -1;
  }
#endif

 protected:  // NOLINT(readability-redundant-access-specifiers)
  std::filesystem::path dir_;

 private:
  static std::filesystem::path BinaryPath(std::string_view name) {
    const std::filesystem::path self =
        tinylamb::platform::CurrentExecutablePath();
    if (self.empty()) {
      return {};
    }
#ifdef _WIN32
    return self.parent_path() / (std::string{name} + ".exe");
#else
    return self.parent_path() / name;
#endif
  }

  static void ReadFile(const std::filesystem::path& path, std::string* out) {
    std::ifstream in(path, std::ios::binary);
    // An unreadable artifact must be reported here; otherwise callers see an
    // empty message and blame the CLI instead of the missing output file.
    if (!in.is_open()) {
      ADD_FAILURE() << "cannot open " << path;
      out->clear();
      return;
    }
    out->clear();
    std::array<char, 4096> buffer{};
    while (in.read(buffer.data(), buffer.size()) || in.gcount() != 0) {
      out->append(buffer.data(), static_cast<size_t>(in.gcount()));
    }
    if (in.bad() || !in.eof()) {
      ADD_FAILURE() << "cannot read " << path;
      out->clear();
    }
  }
};

TEST_F(CliMainTest, ScriptExecutesAndPrintsRowsAfterCommit) {
  std::string out;
  std::string err;
  const int code = RunCli(
      "CREATE TABLE t (k INT64, v VARCHAR);"
      "INSERT INTO t VALUES (1, 'one'), (2, 'two');"
      "SELECT k FROM t ORDER BY k;",
      &out, &err);
  EXPECT_EQ(code, 0) << err;
  // Row output uses Row's operator<< format; every buffered statement's
  // output (including command tags) prints only after the commit barrier.
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;
  EXPECT_NE(out.find("[2]"), std::string::npos) << out;
  EXPECT_NE(out.find("Insert Rows"), std::string::npos) << out;
}

TEST_F(CliMainTest, FailedStatementAbortsTheWholeScript) {
  std::string out;
  std::string err;
  // The last statement fails (unknown column); nothing may be printed even
  // though the earlier SELECT produced a row.
  const int code = RunCli(
      "CREATE TABLE t (k INT64);"
      "INSERT INTO t VALUES (1);"
      "SELECT k FROM t;"
      "SELECT missing FROM t;",
      &out, &err);
  EXPECT_EQ(code, 1);
  EXPECT_TRUE(out.empty()) << out;
  EXPECT_FALSE(err.empty());
}

TEST_F(CliMainTest, EmptyStdinFailsWithUsage) {
  std::string out;
  std::string err;
  const int code = RunCli("", &out, &err);
  EXPECT_EQ(code, 2);
  EXPECT_TRUE(out.empty());
  EXPECT_NE(err.find("no SQL"), std::string::npos) << err;
}

// T2804: argument-handling coverage beyond the happy path (T2796/T2799
// behavior pins for the CLI).

TEST_F(CliMainTest, HelpFlagPrintsUsageAndExitsZero) {
  std::string out;
  std::string err;
  const int code =
      RunCliRaw("SELECT 1;", "--help", dir_ / "stdout", &out, &err);
  EXPECT_EQ(code, 0) << err;
  EXPECT_NE(out.find("usage:"), std::string::npos) << out;
  // --help must not touch the database: no positional was given at all.
  EXPECT_FALSE(std::filesystem::exists(dir_ / "db"));
}

TEST_F(CliMainTest, UnknownOptionRejectedAndNoDatabaseCreated) {
  std::string out;
  std::string err;
  const std::string db = (dir_ / "db").string();
  const int code = RunCliRaw("SELECT 1;", "--forse '" + db + "'",
                             dir_ / "stdout", &out, &err);
  EXPECT_EQ(code, 2);
  EXPECT_NE(err.find("unknown option: --forse"), std::string::npos) << err;
  // The old parser handed "--forse" to Database::Create as the file name;
  // a typo must leave no debris behind.
  EXPECT_FALSE(std::filesystem::exists(db));
  EXPECT_FALSE(std::filesystem::exists(db + ".db"));
  EXPECT_FALSE(std::filesystem::exists(dir_ / "--forse.db"));
}

TEST_F(CliMainTest, TwoPositionalArgsRejected) {
  std::string out;
  std::string err;
  const int code =
      RunCliRaw("SELECT 1;", ShellQuote((dir_ / "db").string()) + " extra",
                dir_ / "stdout", &out, &err);
  EXPECT_EQ(code, 2);
  EXPECT_NE(err.find("usage:"), std::string::npos) << err;
}

TEST_F(CliMainTest, ForceFlagAcceptedAndScriptRuns) {
  std::string out;
  std::string err;
  const int code =
      RunCliRaw("CREATE TABLE f (k INT64); INSERT INTO f VALUES (1);",
                "--force " + ShellQuote((dir_ / "db").string()),
                dir_ / "stdout", &out, &err);
  EXPECT_EQ(code, 0) << err;
  // Database::Create appends the canonical suffixes: <arg>.db + WAL.
  EXPECT_TRUE(std::filesystem::exists(dir_ / "db.db")) << err;
}

TEST_F(CliMainTest, QuotedSemicolonsStayOneStatement) {
  // A split that ignored quotes would cut at the ';' inside the literal
  // `'a;b'`, leaving `INSERT INTO q VALUES ('a` and `b');` as two malformed
  // statements that abort the whole script. Exit 0 plus the intact literal
  // proves the splitter walked the quoted ';'.
  std::string out;
  std::string err;
  const int code = RunCliRaw(
      "CREATE TABLE q (v VARCHAR);"
      "INSERT INTO q VALUES ('a;b');"
      "SELECT v FROM q;",
      ShellQuote((dir_ / "db").string()), dir_ / "stdout", &out, &err);
  EXPECT_EQ(code, 0) << err;
  EXPECT_NE(out.find("\"a;b\""), std::string::npos) << out;
}

TEST_F(CliMainTest, OversizedStdinFailsInsteadOfOOM) {
  std::string out;
  std::string err;
  // SplitSqlStatements caps the statement COUNT but not input BYTES; without
  // a bounded read a huge redirect used to exhaust memory before the
  // splitter ever ran. Keep one over-limit subprocess to pin the rejection
  // path without paying for a second 16 MiB file write and CLI launch.
  const std::string too_big =
      "SELECT 1" + std::string((16 * 1024 * 1024) - 7, ' ');
  EXPECT_EQ(RunCli(too_big, &out, &err), 1);
  EXPECT_TRUE(out.empty()) << out;
  EXPECT_NE(err.find("TooBigData"), std::string::npos) << err;
  EXPECT_NE(err.find("input limit"), std::string::npos) << err;
}

TEST_F(CliMainTest, StdoutWriteFailureExitsNonZero) {
#ifndef _WIN32
  if (::access("/dev/full", W_OK) != 0) {
    GTEST_SKIP() << "/dev/full unavailable";
  }
#else
  GTEST_SKIP() << "/dev/full is a POSIX device and unavailable on Windows";
#endif
  std::string out;
  std::string err;
  // Same script the happy-path test runs, stdout aimed at /dev/full: the
  // commit succeeds but every buffered row write fails (T2794).
  const int code = RunCliRaw(
      "CREATE TABLE t (k INT64);"
      "INSERT INTO t VALUES (1), (2), (3);"
      "SELECT k FROM t ORDER BY k;",
      "'" + (dir_ / "db").string() + "'", "/dev/full", &out, &err);
  EXPECT_EQ(code, 1) << "stdout: " << out << " stderr: " << err;
  EXPECT_NE(err.find("failed to write result output"), std::string::npos)
      << err;
}

TEST_F(CliMainTest, ClosedStdoutFailsWithoutCorruptingDatabase) {
#ifdef _WIN32
  GTEST_SKIP() << "POSIX fd redirection (1>&-) is unavailable on Windows";
#else
  std::string out;
  std::string err;
  const std::string db_arg = ShellQuote((dir_ / "db").string());

  const int first_code = RunCliClosedFd(
      "CREATE TABLE t (k INT64);"
      "INSERT INTO t VALUES (1);"
      "SELECT k FROM t;",
      db_arg, 1, &out, &err);

  EXPECT_EQ(first_code, 1) << err;
  EXPECT_NE(err.find("standard output is closed"), std::string::npos) << err;

  const int create_code = RunCli(
      "CREATE TABLE t (k INT64);"
      "INSERT INTO t VALUES (1);"
      "SELECT k FROM t;",
      &out, &err);

  ASSERT_EQ(create_code, 0) << err;
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;

  const int second_code = RunCliClosedFd(
      "INSERT INTO t VALUES (2); SELECT k FROM t;", db_arg, 1, &out, &err);

  EXPECT_EQ(second_code, 1) << err;
  EXPECT_NE(err.find("standard output is closed"), std::string::npos) << err;

  const int verify_code = RunCli("SELECT k FROM t ORDER BY k;", &out, &err);

  EXPECT_EQ(verify_code, 0) << err;
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;
  EXPECT_EQ(out.find("[2]"), std::string::npos) << out;
#endif
}

TEST_F(CliMainTest, ClosedStderrDoesNotCorruptDatabase) {
#ifdef _WIN32
  GTEST_SKIP() << "POSIX fd redirection (2>&-) is unavailable on Windows";
#else
  std::string out;
  std::string err;
  const std::string db_arg = ShellQuote((dir_ / "db").string());

  const int code = RunCliClosedFd(
      "CREATE TABLE t (k INT64);"
      "INSERT INTO t VALUES (1);"
      "SELECT k FROM t;",
      db_arg, 2, &out, &err);

  ASSERT_EQ(code, 0);
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;

  const int verify_code = RunCli("SELECT k FROM t;", &out, &err);

  EXPECT_EQ(verify_code, 0) << err;
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;
#endif
}

TEST_F(CliMainTest, SupportsBeginCommitRollbackAndStripsUtf8Bom) {
  std::string out;
  std::string err;

  const int code = RunCli(
      "\xEF\xBB\xBF"
      "CREATE TABLE t (k INT64);"
      "BEGIN; INSERT INTO t VALUES (1); COMMIT;"
      "BEGIN; INSERT INTO t VALUES (2); ROLLBACK;"
      "SELECT k FROM t ORDER BY k;",
      &out, &err);

  EXPECT_EQ(code, 0) << err;
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;
  EXPECT_EQ(out.find("[2]"), std::string::npos) << out;
}

TEST_F(CliMainTest, UnclosedBeginAtEofRollsBackAndExitsNonZero) {
  std::string out;
  std::string err;
  ASSERT_EQ(
      RunCli("CREATE TABLE t (k INT64); INSERT INTO t VALUES (1);", &out, &err),
      0)
      << err;

  const int code =
      RunCli("BEGIN; INSERT INTO t VALUES (2); SELECT k FROM t;", &out, &err);

  EXPECT_EQ(code, 1) << err;
  EXPECT_TRUE(out.empty()) << out;
  EXPECT_NE(err.find("unclosed transaction"), std::string::npos) << err;

  const int verify_code = RunCli("SELECT k FROM t ORDER BY k;", &out, &err);

  EXPECT_EQ(verify_code, 0) << err;
  EXPECT_NE(out.find("[1]"), std::string::npos) << out;
  EXPECT_EQ(out.find("[2]"), std::string::npos) << out;
}

TEST_F(CliMainTest, UsageMentionsDatabaseNamePrefixAndStripsDotDbSuffix) {
  std::string out;
  std::string err;

  const int help_code =
      RunCliRaw("SELECT 1;", "--help", dir_ / "stdout", &out, &err);

  EXPECT_EQ(help_code, 0) << err;
  EXPECT_NE(out.find("<database-name-prefix>"), std::string::npos) << out;

  const std::filesystem::path with_suffix = dir_ / "fresh.db";
  const int create_code =
      RunCliRaw("CREATE TABLE t (k INT64); INSERT INTO t VALUES (42);",
                ShellQuote(with_suffix.string()), dir_ / "stdout", &out, &err);

  EXPECT_EQ(create_code, 0) << err;
  EXPECT_TRUE(std::filesystem::exists(dir_ / "fresh.db"));
  EXPECT_FALSE(std::filesystem::exists(dir_ / "fresh.db.db"));

  const int read_code =
      RunCliRaw("SELECT k FROM t;", ShellQuote((dir_ / "fresh").string()),
                dir_ / "stdout", &out, &err);

  EXPECT_EQ(read_code, 0) << err;
  EXPECT_NE(out.find("[42]"), std::string::npos) << out;
}

}  // namespace
