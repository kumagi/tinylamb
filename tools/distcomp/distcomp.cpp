#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <limits>
#include <string>
#include <vector>

#include "common/platform/process.hpp"
#include "protocol.hpp"

namespace {

constexpr uint32_t kDefaultClientTimeoutSec = 600;

uint32_t ParseClientTimeoutSec() {
  const char* env = ::tinylamb::platform::GetEnv("DISTCOMP_CLIENT_TIMEOUT_SEC");
  if ((env == nullptr) || (*env == 0)) {
    env = ::tinylamb::platform::GetEnv("DISTCOMP_JOB_TIMEOUT_SEC");
  }
  if ((env == nullptr) || (*env == 0)) {
    return kDefaultClientTimeoutSec;
  }
  char* end = nullptr;
  errno = 0;
  const unsigned long val = std::strtoul(env, &end, 10);
  if (errno != 0 || end == env || *end != '\0' || val == 0 ||
      val > std::numeric_limits<uint32_t>::max()) {
    return kDefaultClientTimeoutSec;
  }
  return static_cast<uint32_t>(val);
}

[[noreturn]] void ExecLocal(int argc, char** argv) {
  if (std::signal(SIGPIPE, SIG_DFL) == SIG_ERR) {
    std::perror("signal SIGPIPE");
    ::_exit(127);
  }
  std::vector<char*> args;
  args.reserve(static_cast<size_t>(argc));
  for (int i = 1; i < argc; ++i) {
    args.push_back(argv[i]);
  }
  args.push_back(nullptr);
  ::execvp(args[0], args.data());
  std::perror("execvp");
  ::_exit(127);
}

}  // namespace

int main(int argc, char** argv) {
  if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
    std::perror("signal SIGPIPE");
    return 1;
  }
  if (argc < 2) {
    std::cerr << "Usage: distcomp <compiler> [args...]\n";
    return 1;
  }

  const char* sock_env = ::tinylamb::platform::GetEnv("DISTCOMP_SOCK");
  std::string sock_path = ((sock_env != nullptr) && (*sock_env != 0))
                              ? sock_env
                              : "/tmp/distcomp_coord.sock";

  sockaddr_un addr{};
  if (sock_path.size() >= sizeof(addr.sun_path)) {
    std::cerr << "DISTCOMP_SOCK is too long, using local compiler\n";
    ExecLocal(argc, argv);
  }
  addr.sun_family = AF_UNIX;
  std::memcpy(addr.sun_path, sock_path.c_str(), sock_path.size() + 1);

  int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) {
    ExecLocal(argc, argv);
  }

  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    ExecLocal(argc, argv);
  }

  struct ucred cred{};
  socklen_t cred_len = sizeof(cred);
  if (::getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &cred_len) != 0 ||
      cred.uid != ::geteuid()) {
    std::cerr << "distcomp: rejecting untrusted coordinator peer uid="
              << cred.uid << "\n";
    ::close(fd);
    ExecLocal(argc, argv);
  }

  std::array<char, 4096> cwd_buf{};
  if (::getcwd(cwd_buf.data(), cwd_buf.size()) == nullptr) {
    ::close(fd);
    ExecLocal(argc, argv);
  }
  std::string cwd(cwd_buf.data());

  std::string req;
  distcomp::AppendStr(req, cwd);
  distcomp::AppendU32(req, static_cast<uint32_t>(argc - 1));
  for (int i = 1; i < argc; ++i) {
    distcomp::AppendStr(req, argv[i]);
  }

  struct timeval snd_tv{};
  snd_tv.tv_sec = 10;
  snd_tv.tv_usec = 0;
  (void)::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &snd_tv, sizeof(snd_tv));

  if (!distcomp::SendFrame(fd, req, false)) {
    ::close(fd);
    ExecLocal(argc, argv);
  }

  const auto recv_deadline = std::chrono::steady_clock::now() +
                             std::chrono::seconds(ParseClientTimeoutSec());
  std::string resp;
  if (!distcomp::RecvFrame(fd, resp, recv_deadline) || resp.empty()) {
    ::close(fd);
    ExecLocal(argc, argv);
  }

  if (resp[0] == 0) {
    // Keep the fd open while running locally: the coordinator tracks the local
    // slot until the fd closes, so execvp must not set CLOEXEC. When clang++
    // exits, the OS closes the fd.
    ExecLocal(argc, argv);
  }

  ::close(fd);
  const auto* p = reinterpret_cast<const uint8_t*>(resp.data() + 1);
  const auto* end = reinterpret_cast<const uint8_t*>(resp.data() + resp.size());
  int32_t exit_code = 1;
  std::string out_str, err_str;
  if (!distcomp::ReadI32(p, end, exit_code) ||
      !distcomp::ReadStr(p, end, out_str) ||
      !distcomp::ReadStr(p, end, err_str)) {
    // The remote already ran the compile and wrote its .o/.d atomically;
    // re-running locally would double the work and overwrite those files
    // with a different compiler instance than the trace recorded.
    std::cerr << "distcomp: malformed coordinator response; remote compile "
                 "result is unknown, refusing to re-run locally\n";
    return 1;
  }

  if (!out_str.empty()) {
    std::cout.write(out_str.data(),
                    static_cast<std::streamsize>(out_str.size()));
  }
  if (!err_str.empty()) {
    std::cerr.write(err_str.data(),
                    static_cast<std::streamsize>(err_str.size()));
  }
  return exit_code;
}
