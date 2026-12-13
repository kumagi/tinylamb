#include <fcntl.h>
#include <poll.h>
#include <sys/stat.h>
#include <sys/wait.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "job_cache.hpp"
#include "protocol.hpp"

namespace {

std::atomic<uint64_t> g_job_seq{0};
constexpr unsigned kMaxConnections = 256;
constexpr uint32_t kDefaultJobTimeoutSec = 600;
std::atomic<unsigned> g_active_connections{0};
std::atomic<bool> g_stop_requested{false};

void OnShutdownSignal(int /*sig*/) {
  g_stop_requested.store(true, std::memory_order_release);
}

struct ScopedFd {
  int fd = -1;
  explicit ScopedFd(int f = -1) : fd(f) {}
  ~ScopedFd() { Reset(); }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  ScopedFd(ScopedFd&& other) noexcept : fd(other.Release()) {}
  ScopedFd& operator=(ScopedFd&& other) noexcept {
    if (this != &other) {
      Reset(other.Release());
    }
    return *this;
  }
  void Reset(int f = -1) {
    if (fd >= 0) {
      ::close(fd);
    }
    fd = f;
  }
  int Release() {
    int f = fd;
    fd = -1;
    return f;
  }
};

struct ChildProcessGuard {
  pid_t pid = -1;
  explicit ChildProcessGuard(pid_t p = -1) : pid(p) {}
  ~ChildProcessGuard() {
    if (pid > 0) {
      ::kill(-pid, SIGKILL);
      ::kill(pid, SIGKILL);
      int st = 0;
      pid_t w = -1;
      do {
        w = ::waitpid(pid, &st, 0);
      } while (w < 0 && errno == EINTR);
      pid = -1;
    }
  }
  ChildProcessGuard(const ChildProcessGuard&) = delete;
  ChildProcessGuard& operator=(const ChildProcessGuard&) = delete;
  ChildProcessGuard(ChildProcessGuard&&) = delete;
  ChildProcessGuard& operator=(ChildProcessGuard&&) = delete;
  void MarkReaped() noexcept { pid = -1; }
};

struct TempFileGuard {
  std::string path_o;
  std::string path_d;
  void Cleanup() noexcept {
    if (!path_o.empty()) {
      ::unlink(path_o.c_str());
      path_o.clear();
    }
    if (!path_d.empty()) {
      ::unlink(path_d.c_str());
      path_d.clear();
    }
  }
  ~TempFileGuard() { Cleanup(); }
  TempFileGuard(const TempFileGuard&) = delete;
  TempFileGuard& operator=(const TempFileGuard&) = delete;
  TempFileGuard(TempFileGuard&&) = delete;
  TempFileGuard& operator=(TempFileGuard&&) = delete;
  TempFileGuard(std::string o, std::string d)
      : path_o(std::move(o)), path_d(std::move(d)) {}
};

// std::stoi throws on malformed input and silently wraps values outside the
// uint16_t range (--port -1 used to listen on 65535). Fail closed instead.
bool ParsePort(const char* text, uint16_t* port) {
  if (text == nullptr || *text == '\0' || *text == '+' || *text == '-') {
    return false;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long value = std::strtoul(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0' || value == 0 ||
      value > std::numeric_limits<uint16_t>::max()) {
    return false;
  }
  *port = static_cast<uint16_t>(value);
  return true;
}

bool ParsePositiveU32(const char* text, uint32_t* out) {
  if (text == nullptr || *text == '\0' || *text == '+' || *text == '-') {
    return false;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long value = std::strtoul(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0' || value == 0 ||
      value > std::numeric_limits<uint32_t>::max()) {
    return false;
  }
  *out = static_cast<uint32_t>(value);
  return true;
}

// Async-signal-safe stderr helpers for pre-exec child failure diagnostics.
void WriteAllStderr(const char* data, size_t len) noexcept {
  size_t off = 0;
  while (off < len) {
    const ssize_t n = ::write(STDERR_FILENO, data + off, len - off);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return;
    }
    if (n == 0) {
      return;
    }
    off += static_cast<size_t>(n);
  }
}

void WriteStderrCstr(const char* s) noexcept {
  if (s != nullptr) {
    WriteAllStderr(s, std::strlen(s));
  }
}

void WriteStderrErrno(int err) noexcept {
  std::array<char, 32> buf{};
  size_t idx = buf.size();
  unsigned int v = err < 0 ? static_cast<unsigned int>(-err)
                           : static_cast<unsigned int>(err);
  do {
    buf[--idx] = static_cast<char>('0' + (v % 10));
    v /= 10;
  } while (v != 0 && idx > 0);
  if (err < 0 && idx > 0) {
    buf[--idx] = '-';
  }
  WriteAllStderr(buf.data() + idx, buf.size() - idx);
}

bool ReadFileToString(const std::string& path, size_t max_bytes,
                      std::chrono::steady_clock::time_point deadline,
                      std::string& out, bool* oversized, bool* timed_out) {
  *oversized = false;
  *timed_out = false;
  out.clear();
  // O_NONBLOCK prevents blocking indefinitely if a broken/malicious compiler
  // wrapper replaced the output path with a FIFO.
  ScopedFd fd(
      ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK));
  if (fd.fd < 0) {
    return false;
  }
  struct stat st{};
  if (::fstat(fd.fd, &st) != 0 || !S_ISREG(st.st_mode)) {
    return false;
  }
  if (st.st_size > 0 && std::cmp_greater(st.st_size, max_bytes)) {
    *oversized = true;
    return false;
  }
  std::array<char, 65536> buf{};
  for (;;) {
    if (std::chrono::steady_clock::now() >= deadline) {
      out.clear();
      *timed_out = true;
      return false;
    }
    ssize_t n = ::read(fd.fd, buf.data(), buf.size());
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      if (errno == EAGAIN || errno == EWOULDBLOCK) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
          out.clear();
          *timed_out = true;
          return false;
        }
        const auto rem_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(deadline -
                                                                  now)
                .count();
        const int poll_ms = static_cast<int>(
            std::min<int64_t>(std::max<int64_t>(rem_ms, 1), 200));
        struct pollfd pfd{};
        pfd.fd = fd.fd;
        pfd.events = POLLIN;
        (void)::poll(&pfd, 1, poll_ms);
        continue;
      }
      out.clear();
      return false;
    }
    if (n == 0) {
      break;
    }
    const auto count = static_cast<size_t>(n);
    if (count > max_bytes || out.size() > max_bytes - count) {
      out.clear();
      *oversized = true;
      return false;
    }
    out.append(buf.data(), count);
  }
  return true;
}

void SetNonBlocking(int fd) {
  if (fd < 0) {
    return;
  }
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags >= 0) {
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
  }
}

void ReadTwoPipes(ScopedFd out_guard, ScopedFd err_guard,
                  std::chrono::steady_clock::time_point deadline,
                  std::string* out_str, std::string* err_str, bool* timed_out,
                  bool* stopped) {
  // The coordinator controls which compiler runs on this worker; a wrapper
  // that loops emitting diagnostics must not be able to OOM the host. Keep a
  // bounded prefix and drain (but do not retain) the rest of each pipe.
  constexpr size_t kMaxCapturedBytes = size_t{8} << 20;
  out_str->clear();
  err_str->clear();
  *timed_out = false;
  *stopped = false;

  SetNonBlocking(out_guard.fd);
  SetNonBlocking(err_guard.fd);

  std::array<pollfd, 2> fds{};
  fds[0].fd = out_guard.fd;
  fds[0].events = POLLIN;
  fds[0].revents = 0;
  fds[1].fd = err_guard.fd;
  fds[1].events = POLLIN;
  fds[1].revents = 0;

  const std::array<ScopedFd*, 2> guards = {&out_guard, &err_guard};
  const std::array<std::string*, 2> targets = {out_str, err_str};
  std::array<bool, 2> truncated = {false, false};
  int open_count = 2;
  std::array<char, 16384> buf{};

  while (open_count > 0) {
    if (g_stop_requested.load(std::memory_order_acquire)) {
      *stopped = true;
      break;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      *timed_out = true;
      break;
    }
    const auto remaining_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)
            .count();
    const int poll_ms = static_cast<int>(
        std::min<int64_t>(std::max<int64_t>(remaining_ms, 1), 200));

    const int ready = ::poll(fds.data(), fds.size(), poll_ms);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      break;
    }
    if (ready == 0) {
      continue;
    }
    for (int i = 0; i < 2; ++i) {
      if (fds[i].fd < 0) {
        continue;
      }
      if ((fds[i].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) == 0) {
        continue;
      }
      const ssize_t n = ::read(fds[i].fd, buf.data(), buf.size());
      if (n > 0) {
        const auto count = static_cast<size_t>(n);
        if (!truncated[i] && targets[i]->size() + count > kMaxCapturedBytes) {
          const size_t room = kMaxCapturedBytes - targets[i]->size();
          if (room != 0) {
            targets[i]->append(buf.data(), room);
          }
          truncated[i] = true;
        } else if (!truncated[i]) {
          targets[i]->append(buf.data(), count);
        }
      } else if (n < 0 &&
                 (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
        continue;
      } else {
        guards[i]->Reset();
        fds[i].fd = -1;
        --open_count;
      }
    }
  }
  out_guard.Reset();
  err_guard.Reset();
  for (int i = 0; i < 2; ++i) {
    if (truncated[i]) {
      targets[i]->append("\n[distcomp: compiler output truncated at 8 MiB]\n");
    }
  }
}

std::atomic<uint64_t> g_auth_failures{0};

std::optional<distcomp::JobResult> ExecuteCompileJob(
    const std::string& cwd, std::vector<std::string> argv,
    const std::string& shm_root, uint32_t job_timeout_sec) {
  uint64_t seq = g_job_seq.fetch_add(1, std::memory_order_relaxed);
  std::string shm_prefix = shm_root + "/job_" + std::to_string(seq);
  std::string tmp_o = shm_prefix + ".o";
  std::string tmp_d = shm_prefix + ".d";
  TempFileGuard tmp_guard(tmp_o, tmp_d);

  bool has_o = false;
  bool has_d = false;
  bool has_md = false;
  bool has_mt = false;
  std::string orig_o;
  for (size_t i = 1; i < argv.size(); ++i) {
    if (argv[i] == "-o" && i + 1 < argv.size()) {
      orig_o = std::move(argv[i + 1]);
      argv[i + 1] = tmp_o;
      has_o = true;
      ++i;
    } else if (argv[i].starts_with("-o") && argv[i].size() > 2 &&
               !argv[i].starts_with("-opt-") &&
               argv[i].find('=') == std::string::npos &&
               ([](const std::string& path) {
                 auto ends_with = [&](const char* suffix) {
                   const size_t n = std::strlen(suffix);
                   return path.size() >= n &&
                          path.compare(path.size() - n, n, suffix) == 0;
                 };
                 return path.find('/') != std::string::npos ||
                        ends_with(".o") || ends_with(".obj") ||
                        ends_with(".lo") || ends_with(".os") ||
                        ends_with(".pch") || ends_with(".gch");
               })(argv[i].substr(2))) {
      orig_o = argv[i].substr(2);
      argv[i] = "-o" + tmp_o;
      has_o = true;
    } else if (argv[i] == "-MF" && i + 1 < argv.size()) {
      argv[i + 1] = tmp_d;
      has_d = true;
      ++i;
    } else if (argv[i].starts_with("-MF") && argv[i].size() > 3) {
      argv[i] = "-MF" + tmp_d;
      has_d = true;
    } else if (argv[i] == "-MD" || argv[i] == "-MMD") {
      has_md = true;
    } else if ((argv[i] == "-MT" || argv[i] == "-MQ") && i + 1 < argv.size()) {
      has_mt = true;
      ++i;
    } else if ((argv[i].starts_with("-MT") || argv[i].starts_with("-MQ")) &&
               argv[i].size() > 3) {
      has_mt = true;
    }
  }
  if (has_md && !has_d) {
    argv.emplace_back("-MF");
    argv.push_back(tmp_d);
    has_d = true;
  }
  if (has_md && !has_mt && !orig_o.empty()) {
    argv.emplace_back("-MT");
    argv.push_back(std::move(orig_o));
  }

  // Build argv pointer array BEFORE fork() so the child performs no heap
  // allocations in a multithreaded process after fork().
  std::vector<char*> c_args;
  c_args.reserve(argv.size() + 1);
  for (auto& s : argv) {
    c_args.push_back(s.data());
  }
  c_args.push_back(nullptr);

  std::array<int, 2> out_pipe{};
  std::array<int, 2> err_pipe{};
  if (::pipe2(out_pipe.data(), O_CLOEXEC) != 0) {
    return std::nullopt;
  }
  ScopedFd out_read(out_pipe[0]);
  ScopedFd out_write(out_pipe[1]);
  if (::pipe2(err_pipe.data(), O_CLOEXEC) != 0) {
    return std::nullopt;
  }
  ScopedFd err_read(err_pipe[0]);
  ScopedFd err_write(err_pipe[1]);

  pid_t pid = ::fork();
  if (pid < 0) {
    // Each client runs on its own thread and forks its own compiler. A
    // failed fork must never reach waitpid(pid, ...): pid == -1 would make
    // it reap an unrelated thread's child (or block until one exits).
    const int fork_errno = errno;
    out_read.Reset();
    out_write.Reset();
    err_read.Reset();
    err_write.Reset();
    errno = fork_errno;
    std::perror("distcomp_worker: fork");
    std::string error_frame;
    distcomp::AppendI32(error_frame, 1);
    distcomp::AppendStr(error_frame, "");
    distcomp::AppendStr(error_frame, "fork failed");
    distcomp::AppendStr(error_frame, "");
    distcomp::AppendStr(error_frame, "");
    return distcomp::JobResult{.response = std::move(error_frame),
                               .cacheable = false};
  }
  if (pid == 0) {
    // Put the compiler and any subprocesses it spawns into their own
    // process group so a job timeout can kill the entire tree.
    ::setpgid(0, 0);
    // Restore default SIGPIPE so compiler children do not inherit SIG_IGN.
    if (std::signal(SIGPIPE, SIG_DFL) == SIG_ERR) {
      ::_exit(127);
    }
    ::dup2(out_write.fd, STDOUT_FILENO);
    ::dup2(err_write.fd, STDERR_FILENO);
    if (::chdir(cwd.c_str()) != 0) {
      const int err = errno;
      WriteStderrCstr("distcomp_worker: chdir failed: ");
      WriteStderrCstr(cwd.c_str());
      WriteStderrCstr(" (errno=");
      WriteStderrErrno(err);
      WriteStderrCstr(")\n");
      ::_exit(127);
    }
    ::execvp(c_args[0], c_args.data());
    {
      const int err = errno;
      WriteStderrCstr("distcomp_worker: execvp failed: ");
      WriteStderrCstr(c_args[0]);
      WriteStderrCstr(" (errno=");
      WriteStderrErrno(err);
      WriteStderrCstr(")\n");
    }
    ::_exit(127);
  }
  ::setpgid(pid, pid);
  ChildProcessGuard child_guard(pid);

  out_write.Reset();
  err_write.Reset();

  std::string out_str;
  std::string err_str;
  bool timed_out = false;
  bool stopped = false;
  int status = 0;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(job_timeout_sec);
  ReadTwoPipes(std::move(out_read), std::move(err_read), deadline, &out_str,
               &err_str, &timed_out, &stopped);

  // A compiler can close stdout/stderr early and still hang before exiting.
  // Poll waitpid(WNOHANG) up to the same job deadline before falling back to
  // SIGKILL so a silent hang after EOF cannot wedge the worker thread.
  pid_t waited = -1;
  if (!timed_out && !stopped) {
    for (;;) {
      waited = ::waitpid(pid, &status, WNOHANG);
      if (waited == pid) {
        child_guard.MarkReaped();
        break;
      }
      if (waited < 0) {
        if (errno == EINTR) {
          continue;
        }
        child_guard.MarkReaped();
        break;
      }
      if (g_stop_requested.load(std::memory_order_acquire)) {
        stopped = true;
        break;
      }
      const auto now = std::chrono::steady_clock::now();
      if (now >= deadline) {
        timed_out = true;
        break;
      }
      const auto remaining_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now)
              .count();
      const auto sleep_ms =
          std::min<int64_t>(std::max<int64_t>(remaining_ms, 1), 20);
      std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
    }
  }

  if (timed_out || stopped) {
    // Child has not been reaped yet, so pid and process group -pid cannot
    // have been recycled by the OS.
    ::kill(-pid, SIGKILL);
    ::kill(pid, SIGKILL);
    do {
      waited = ::waitpid(pid, &status, 0);
    } while (waited < 0 && errno == EINTR);
    child_guard.MarkReaped();
  }
  int32_t exit_code = 1;
  if (stopped) {
    exit_code = 128 + SIGTERM;
    err_str.append("\n[distcomp: worker shutting down]\n");
  } else if (timed_out) {
    exit_code = 124;
    err_str.append("\n[distcomp: compiler job timed out after " +
                   std::to_string(job_timeout_sec) + "s]\n");
  } else if (waited < 0) {
    std::perror("waitpid");
  } else if (WIFEXITED(status)) {
    exit_code = WEXITSTATUS(status);
  } else if (WIFSIGNALED(status)) {
    const int signal = WTERMSIG(status);
    std::cerr << "compiler killed by signal " << signal << '\n';
    exit_code = 128 + signal;
  }

  std::string o_bytes;
  std::string d_bytes;
  const size_t base_resp_size = sizeof(int32_t) + (sizeof(uint32_t) * 4) +
                                out_str.size() + err_str.size();
  bool response_oversized = base_resp_size > distcomp::kMaxFrameBytes;
  size_t remaining_budget =
      response_oversized ? 0 : (distcomp::kMaxFrameBytes - base_resp_size);
  if (exit_code == 0 && has_o && !response_oversized) {
    bool oversized = false;
    bool read_timed_out = false;
    if (!ReadFileToString(tmp_o, remaining_budget, deadline, o_bytes,
                          &oversized, &read_timed_out)) {
      if (oversized) {
        response_oversized = true;
      } else if (read_timed_out) {
        exit_code = 124;
        err_str.append("\n[distcomp: artifact read timed out after " +
                       std::to_string(job_timeout_sec) + "s]\n");
      } else {
        exit_code = 1;
        err_str.append(
            "\n[distcomp: failed to read object artifact (missing or "
            "non-regular file)]\n");
      }
    } else {
      remaining_budget -= o_bytes.size();
    }
  }
  if (exit_code == 0 && has_d && !response_oversized) {
    bool oversized = false;
    bool read_timed_out = false;
    if (!ReadFileToString(tmp_d, remaining_budget, deadline, d_bytes,
                          &oversized, &read_timed_out)) {
      if (oversized) {
        response_oversized = true;
      } else if (read_timed_out) {
        exit_code = 124;
        err_str.append("\n[distcomp: depfile read timed out after " +
                       std::to_string(job_timeout_sec) + "s]\n");
      } else {
        exit_code = 1;
        err_str.append(
            "\n[distcomp: failed to read depfile artifact (missing or "
            "non-regular file)]\n");
      }
    }
  }
  tmp_guard.Cleanup();

  // Verify serialized response size against the protocol frame limit before
  // building/sending so the receiver never sees an oversized frame header.
  const size_t resp_size = base_resp_size + o_bytes.size() + d_bytes.size();
  std::string resp;
  if (response_oversized || resp_size > distcomp::kMaxFrameBytes) {
    const std::string msg =
        "distcomp_worker: compile response exceeds 256 MiB frame limit\n";
    distcomp::AppendI32(resp, 1);
    distcomp::AppendStr(resp, "");
    distcomp::AppendStr(resp, msg);
    distcomp::AppendStr(resp, "");
    distcomp::AppendStr(resp, "");
  } else {
    resp.reserve(resp_size);
    distcomp::AppendI32(resp, exit_code);
    distcomp::AppendStr(resp, out_str);
    distcomp::AppendStr(resp, err_str);
    distcomp::AppendStr(resp, o_bytes);
    distcomp::AppendStr(resp, d_bytes);
  }
  return distcomp::JobResult{.response = std::move(resp),
                             .cacheable = !stopped};
}

void HandleClient(int client_fd, const std::string& expected_token,
                  const std::string& shm_root, uint32_t job_timeout_sec,
                  distcomp::JobDedupCache& job_cache) {
  distcomp::TuneTcpSocket(client_fd);
  // Bound idle unauthenticated connections so they cannot pin slots forever;
  // cleared once the first frame authenticates.
  struct timeval auth_timeout{};
  auth_timeout.tv_sec = 5;
  auth_timeout.tv_usec = 0;
  ::setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &auth_timeout,
               sizeof(auth_timeout));
  bool authenticated = false;
  std::string req;
  for (;;) {
    const auto auth_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool readable = false;
    while (!g_stop_requested.load(std::memory_order_acquire)) {
      int poll_ms = 200;
      if (!authenticated) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= auth_deadline) {
          break;
        }
        const auto rem_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                auth_deadline - now)
                .count();
        poll_ms = static_cast<int>(
            std::min<int64_t>(std::max<int64_t>(rem_ms, 1), 200));
      }
      struct pollfd pfd{};
      pfd.fd = client_fd;
      pfd.events = POLLIN;
      const int ready = ::poll(&pfd, 1, poll_ms);
      if (ready < 0) {
        if (errno == EINTR) {
          continue;
        }
        break;
      }
      if (ready == 0) {
        continue;
      }
      if ((pfd.revents & (POLLERR | POLLNVAL)) != 0) {
        break;
      }
      if ((pfd.revents & (POLLIN | POLLHUP)) != 0) {
        readable = true;
        break;
      }
    }
    if (!readable || g_stop_requested.load(std::memory_order_acquire)) {
      break;
    }
    const auto frame_deadline =
        authenticated ? std::optional<std::chrono::steady_clock::time_point>{}
                      : std::optional<std::chrono::steady_clock::time_point>{
                            auth_deadline};
    if (!distcomp::RecvFrame(client_fd, req, frame_deadline,
                             &g_stop_requested)) {
      break;
    }
    const auto* p = reinterpret_cast<const uint8_t*>(req.data());
    const auto* end = p + req.size();

    // The frame carries cwd/argv that are passed straight to execvp, so
    // authenticate BEFORE parsing any of it. The coordinator prepends the
    // shared secret as the first field on this TCP hop; every other caller is
    // dropped immediately without spawning a process or sleeping while holding
    // a connection slot.
    std::string token;
    if (!distcomp::ReadStr(p, end, token) ||
        !distcomp::SecretEquals(token, expected_token)) {
      const uint64_t fails =
          g_auth_failures.fetch_add(1, std::memory_order_relaxed) + 1;
      std::cerr << "distcomp_worker: rejecting unauthenticated request on fd "
                << client_fd << " (auth_failures=" << fails << ")\n";
      break;
    }
    if (!authenticated) {
      authenticated = true;
      struct timeval no_timeout{};
      ::setsockopt(client_fd, SOL_SOCKET, SO_RCVTIMEO, &no_timeout,
                   sizeof(no_timeout));
    }
    g_auth_failures.store(0, std::memory_order_relaxed);

    uint32_t proto_ver = 0;
    if (!distcomp::ReadU32(p, end, proto_ver)) {
      std::cerr << "distcomp_worker: rejecting truncated request on fd "
                << client_fd << "\n";
      break;
    }
    if (proto_ver == distcomp::kProtocolAuthPing && p == end) {
      std::string ack;
      distcomp::AppendU32(ack, distcomp::kProtocolAuthPing);
      if (!distcomp::SendFrame(client_fd, ack)) {
        break;
      }
      continue;
    }
    uint64_t job_id = 0;
    if (proto_ver != distcomp::kProtocolMagicVersion ||
        !distcomp::ReadU64(p, end, job_id) || job_id == 0) {
      std::cerr << "distcomp_worker: rejecting request with invalid protocol "
                   "version or job_id on fd "
                << client_fd << "\n";
      break;
    }

    std::string cwd;
    uint32_t argc = 0;
    if (!distcomp::ReadStr(p, end, cwd) || !distcomp::ReadU32(p, end, argc)) {
      break;
    }
    // argc comes from a frame and, even when authenticated, must not be
    // allowed to force an unbounded allocation before the fields are read.
    constexpr uint32_t kMaxArgv = 100000;
    if (argc > kMaxArgv) {
      break;
    }
    std::vector<std::string> argv(argc);
    bool ok = true;
    for (uint32_t i = 0; i < argc; ++i) {
      if (!distcomp::ReadStr(p, end, argv[i])) {
        ok = false;
        break;
      }
    }
    if (!ok || argv.empty() || cwd.empty()) {
      break;
    }

    const std::optional<std::string> resp =
        job_cache.ExecuteOrJoin(job_id, [&] {
          return ExecuteCompileJob(cwd, std::move(argv), shm_root,
                                   job_timeout_sec);
        });
    if (!resp.has_value()) {
      break;
    }
    if (!distcomp::SendFrame(client_fd, *resp)) {
      break;
    }
  }
  ::close(client_fd);
}

}  // namespace

int main(int argc, char** argv) {
  if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
    std::perror("signal SIGPIPE");
    return 1;
  }
  uint16_t port = 19876;
  std::string bind_ip = "0.0.0.0";
  uint32_t job_timeout_sec = kDefaultJobTimeoutSec;
  if (const char* timeout_env =
          ::tinylamb::platform::GetEnv("DISTCOMP_JOB_TIMEOUT_SEC");
      (timeout_env != nullptr) && (*timeout_env != 0)) {
    if (!ParsePositiveU32(timeout_env, &job_timeout_sec)) {
      std::cerr << "Invalid DISTCOMP_JOB_TIMEOUT_SEC: " << timeout_env << "\n";
      return 1;
    }
  }
  const char* token_env = ::tinylamb::platform::GetEnv("DISTCOMP_TOKEN");
  std::string expected_token =
      ((token_env != nullptr) && (*token_env != 0)) ? token_env : "";
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--port") {
      if (i + 1 >= argc) {
        std::cerr << "distcomp_worker: missing value for --port\n";
        return 1;
      }
      const char* value = argv[++i];
      if (!ParsePort(value, &port)) {
        std::cerr << "Invalid port: " << value << "\n";
        return 1;
      }
    } else if (arg == "--bind") {
      if (i + 1 >= argc) {
        std::cerr << "distcomp_worker: missing value for --bind\n";
        return 1;
      }
      bind_ip = argv[++i];
    } else if (arg == "--job-timeout") {
      if (i + 1 >= argc) {
        std::cerr << "distcomp_worker: missing value for --job-timeout\n";
        return 1;
      }
      const char* value = argv[++i];
      if (!ParsePositiveU32(value, &job_timeout_sec)) {
        std::cerr << "Invalid --job-timeout: " << value << "\n";
        return 1;
      }
    } else if (arg == "--token") {
      if (i + 1 >= argc) {
        std::cerr << "distcomp_worker: missing value for --token\n";
        return 1;
      }
      expected_token = argv[++i];
      // Scrub plaintext secret from /proc/<pid>/cmdline.
      std::memset(argv[i], 0, std::strlen(argv[i]));
    } else {
      std::cerr << "distcomp_worker: unknown argument: " << arg << "\n";
      return 1;
    }
  }
  // Fail closed: without a shared secret this socket would let any TCP
  // peer choose an arbitrary argv/cwd for execvp (remote code execution).
  if (expected_token.empty()) {
    std::cerr << "distcomp_worker: a shared secret is required; set "
                 "DISTCOMP_TOKEN (or pass --token, which overrides "
                 "DISTCOMP_TOKEN)\n";
    return 1;
  }
  // Private 0700 per-worker directory in /dev/shm prevents predictable temp
  // paths and symlink attacks by other local users.
  std::string shm_template = "/dev/shm/distcomp_XXXXXX";
  char* shm_dir_c = ::mkdtemp(shm_template.data());
  if (shm_dir_c == nullptr) {
    std::perror("mkdtemp /dev/shm/distcomp_XXXXXX");
    return 1;
  }
  const std::string shm_root(shm_dir_c);
  const tinylamb::ScopeExit shm_guard([&] {
    std::error_code ec;
    std::filesystem::remove_all(shm_root, ec);
  });

  int srv = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (srv < 0) {
    std::perror("socket");
    return 1;
  }
  int one = 1;
  ::setsockopt(srv, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  if (::inet_pton(AF_INET, bind_ip.c_str(), &addr.sin_addr) != 1) {
    std::cerr << "Invalid bind IP: " << bind_ip << "\n";
    ::close(srv);
    return 1;
  }
  if (::bind(srv, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    std::perror("bind");
    ::close(srv);
    return 1;
  }
  if (::listen(srv, static_cast<int>(kMaxConnections)) != 0) {
    std::perror("listen");
    ::close(srv);
    return 1;
  }

  struct sigaction sa{};
  sa.sa_handler = OnShutdownSignal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;  // Wake accept4() on SIGINT/SIGTERM without SA_RESTART.
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  std::cout << "distcomp_worker listening on " << bind_ip << ":" << port << '\n'
            << std::flush;
  distcomp::JobDedupCache job_cache;
  struct ClientThread {
    std::shared_ptr<std::atomic<bool>> done;
    std::thread thread;
  };
  std::vector<ClientThread> client_threads;
  auto reap_finished = [&]() {
    size_t out = 0;
    for (size_t i = 0; i < client_threads.size(); ++i) {
      if (client_threads[i].done->load(std::memory_order_acquire)) {
        if (client_threads[i].thread.joinable()) {
          client_threads[i].thread.join();
        }
      } else {
        if (out != i) {
          client_threads[out] = std::move(client_threads[i]);
        }
        ++out;
      }
    }
    client_threads.resize(out);
  };

  int exit_code = 0;
  while (!g_stop_requested.load(std::memory_order_acquire)) {
    int cfd = ::accept4(srv, nullptr, nullptr, SOCK_CLOEXEC);
    if (cfd < 0) {
      const int err = errno;
      if (err == EINTR) {
        if (g_stop_requested.load(std::memory_order_acquire)) {
          break;
        }
        continue;
      }
      if (err == EAGAIN || err == EWOULDBLOCK || err == ECONNABORTED ||
          err == EPROTO) {
        reap_finished();
        continue;
      }
      if (err == EMFILE || err == ENFILE || err == ENOMEM || err == ENOBUFS) {
        errno = err;
        std::perror("accept (transient, retrying)");
        reap_finished();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        continue;
      }
      errno = err;
      std::perror("accept");
      exit_code = 1;
      break;
    }
    reap_finished();
    // Account for connections before authentication, including idle ones.
    if (g_active_connections.fetch_add(1) >= kMaxConnections) {
      g_active_connections.fetch_sub(1);
      ::close(cfd);
      continue;
    }
    try {
      client_threads.reserve(client_threads.size() + 1);
      auto done = std::make_shared<std::atomic<bool>>(false);
      std::thread worker([cfd, token = expected_token, shm_root,
                          job_timeout_sec, &job_cache, done] {
        try {
          HandleClient(cfd, token, shm_root, job_timeout_sec, job_cache);
        } catch (const std::exception& error) {
          std::cerr << "distcomp worker: " << error.what() << '\n';
          ::close(cfd);
        } catch (...) {
          ::close(cfd);
        }
        g_active_connections.fetch_sub(1);
        done->store(true, std::memory_order_release);
      });
      client_threads.push_back(
          ClientThread{.done = std::move(done), .thread = std::move(worker)});
    } catch (const std::exception& error) {
      g_active_connections.fetch_sub(1);
      ::close(cfd);
      std::cerr << "distcomp worker: cannot start client handler: "
                << error.what() << '\n';
    }
  }
  ::close(srv);
  // Join active compile handlers before ShmDirGuard removes shm_root.
  for (ClientThread& entry : client_threads) {
    if (entry.thread.joinable()) {
      entry.thread.join();
    }
  }
  return exit_code;
}
