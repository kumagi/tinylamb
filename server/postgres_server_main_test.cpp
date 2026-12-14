/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef _WIN32
#include <poll.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <csignal>
#endif

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "database/database.hpp"
#include "gtest/gtest.h"

namespace {

std::filesystem::path SiblingServerBinary() {
  const std::filesystem::path self =
      tinylamb::platform::CurrentExecutablePath();
  if (self.empty()) {
    return {};
  }
  return self.parent_path() / "tinylamb_server";
}

#ifndef _WIN32
int RunServerCommand(const std::filesystem::path& exe,
                     const std::vector<std::string>& args) {
  const pid_t pid = ::fork();
  if (pid < 0) {
    return -1;
  }
  if (pid == 0) {
    std::vector<std::string> argv_storage;
    argv_storage.push_back(exe.string());
    argv_storage.insert(argv_storage.end(), args.begin(), args.end());
    std::vector<char*> argv;
    argv.reserve(argv_storage.size() + 1);
    for (std::string& arg : argv_storage) {
      argv.push_back(arg.data());
    }
    argv.push_back(nullptr);
    ::execv(exe.c_str(), argv.data());
    ::_exit(127);
  }
  int status = 0;
  while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {
  }
  return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

TEST(PostgresServerMainTest, RejectsInvalidFlagsAndHandlesHelp) {
  const std::filesystem::path exe = SiblingServerBinary();
  ASSERT_FALSE(exe.empty());
  ASSERT_TRUE(std::filesystem::exists(exe)) << exe;

  const std::string db =
      "srv_main_cli_" + std::to_string(tinylamb::platform::GetPid());

  EXPECT_EQ(RunServerCommand(exe, {}), 2);
  EXPECT_EQ(RunServerCommand(exe, {"--help"}), 0);
  EXPECT_EQ(RunServerCommand(exe, {"-h"}), 0);
  EXPECT_EQ(RunServerCommand(exe, {db, "--help"}), 0);
  EXPECT_EQ(RunServerCommand(exe, {db, "--unknown-flag"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--port", "70000"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--port", "-1"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--read-workers", "2000"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--max-connections", "0"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--max-connections", "99999"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--idle-timeout", "9999999"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--port"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--port=70000"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--idle-timeout=9999999"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {"--force", "--port", "0"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {"--forse"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--auth-method", "bogus"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--ssl-cert="}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--ssl-key"}), 2);
  EXPECT_EQ(RunServerCommand(exe, {db, "--ssl-cert", "/tmp/missing_cert.pem"}),
            1);
  EXPECT_EQ(RunServerCommand(exe, {"", "--port", "0"}), 2);
  EXPECT_EQ(
      RunServerCommand(exe, {"/nonexistent_tinylamb_dir_xyz/bad_db", "--host",
                             "invalid.host.name.invalid", "--port", "0"}),
      1);

  const std::string bad_host_db =
      "srv_main_badhost_" + std::to_string(tinylamb::platform::GetPid());
  EXPECT_EQ(RunServerCommand(exe, {bad_host_db, "--host", "", "--port", "0"}),
            1);
  EXPECT_FALSE(std::filesystem::exists(bad_host_db + ".db"));
}

TEST(PostgresServerMainTest, EnvValidationStartupAndSigtermShutdown) {
  const std::filesystem::path exe = SiblingServerBinary();
  ASSERT_FALSE(exe.empty());
  ASSERT_TRUE(std::filesystem::exists(exe)) << exe;

  const std::string db =
      "srv_main_sig_" + std::to_string(tinylamb::platform::GetPid());

  // Invalid TINYLAMB_MAX_CONNECTIONS exits with status 2.
  {
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      // NOLINTNEXTLINE(concurrency-mt-unsafe): post-fork child before execv.
      ::setenv("TINYLAMB_MAX_CONNECTIONS", "0", 1);
      std::array<char*, 3> argv = {const_cast<char*>(exe.c_str()),
                                   const_cast<char*>(db.c_str()), nullptr};
      ::execv(exe.c_str(), argv.data());
      ::_exit(127);
    }
    int st = 0;
    while (::waitpid(pid, &st, 0) < 0 && errno == EINTR) {
    }
    ASSERT_TRUE(WIFEXITED(st));
    EXPECT_EQ(WEXITSTATUS(st), 2);
  }

  // Invalid TINYLAMB_AUTH_METHOD exits with status 2.
  {
    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      // NOLINTNEXTLINE(concurrency-mt-unsafe): post-fork child before execv.
      ::setenv("TINYLAMB_AUTH_METHOD", "invalid-mech", 1);
      std::array<char*, 3> argv = {const_cast<char*>(exe.c_str()),
                                   const_cast<char*>(db.c_str()), nullptr};
      ::execv(exe.c_str(), argv.data());
      ::_exit(127);
    }
    int st = 0;
    while (::waitpid(pid, &st, 0) < 0 && errno == EINTR) {
    }
    ASSERT_TRUE(WIFEXITED(st));
    EXPECT_EQ(WEXITSTATUS(st), 2);
  }

  std::array<int, 2> pipefd{-1, -1};
  ASSERT_EQ(::pipe(pipefd.data()), 0);
  const pid_t child = ::fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    ::close(pipefd[0]);
    ::dup2(pipefd[1], STDOUT_FILENO);
    ::close(pipefd[1]);
    // NOLINTNEXTLINE(concurrency-mt-unsafe): post-fork child before execv.
    ::setenv("TINYLAMB_SERVER_PASSWORD", "testpw", 1);
    // NOLINTNEXTLINE(concurrency-mt-unsafe): post-fork child before execv.
    ::setenv("TINYLAMB_MAX_CONNECTIONS", "abc", 1);
    std::vector<std::string> args = {
        exe.string(),
        db,
        "--host",
        "127.0.0.1",
        "--port",
        "0",
        "--read-workers",
        "1",
        "--max-connections",
        "8",
        "--idle-timeout",
        "5",
        "--allow-unauthenticated-remote",
        "--force",
    };
    std::vector<char*> argv;
    argv.reserve(args.size() + 1);
    for (std::string& a : args) {
      argv.push_back(a.data());
    }
    argv.push_back(nullptr);
    ::execv(exe.c_str(), argv.data());
    ::_exit(127);
  }
  ::close(pipefd[1]);

  std::string banner;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline &&
         banner.find("listening on") == std::string::npos) {
    pollfd pfd{.fd = pipefd[0], .events = POLLIN, .revents = 0};
    if (::poll(&pfd, 1, 200) <= 0) {
      continue;
    }
    std::array<char, 256> buf{};
    const ssize_t n = ::read(pipefd[0], buf.data(), buf.size());
    if (n > 0) {
      banner.append(buf.data(), static_cast<size_t>(n));
    } else if (n == 0 || errno != EINTR) {
      break;
    }
  }
  ::close(pipefd[0]);
  EXPECT_NE(banner.find("listening on"), std::string::npos);

  EXPECT_EQ(::kill(child, SIGTERM), 0);
  int status = 0;
  while (::waitpid(child, &status, 0) < 0 && errno == EINTR) {
  }
  EXPECT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 0);

  tinylamb::Database::RemoveCreatedDatabaseFiles();
}
#endif

}  // namespace
