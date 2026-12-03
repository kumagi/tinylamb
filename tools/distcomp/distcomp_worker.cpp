#include <fcntl.h>
#include <poll.h>
#include <sys/wait.h>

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
#include <vector>

#include "common/platform/process.hpp"
#include "protocol.hpp"

namespace fs = std::filesystem;

namespace {

std::atomic<uint64_t> g_job_seq{0};
constexpr unsigned kMaxConnections = 256;
std::atomic<unsigned> g_active_connections{0};
std::atomic<bool> g_stop_requested{false};

void OnShutdownSignal(int /*sig*/) {
  g_stop_requested.store(true, std::memory_order_release);
}

struct UniqueFd {
  int fd = -1;
  ~UniqueFd() { Reset(); }
  void Reset() {
    if (fd >= 0) {
      ::close(fd);
      fd = -1;
    }
  }
  int Release() {
    const int out = fd;
    fd = -1;
    return out;
  }
};

struct TempFileGuard {
  std::string path;
  ~TempFileGuard() {
    if (!path.empty()) {
      ::unlink(path.c_str());
    }
  }
};

struct ChildReaper {
  pid_t pid = -1;
  ~ChildReaper() {
    if (pid > 0) {
      int status = 0;
      pid_t waited = -1;
      do {
        waited = ::waitpid(pid, &status, 0);
      } while (waited < 0 && errno == EINTR);
      pid = -1;
    }
  }
  pid_t Release() {
    const pid_t out = pid;
    pid = -1;
    return out;
  }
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

bool ReadFileToString(const std::string& path, std::string& out) {
  int fd = ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
  if (fd < 0) return false;
  char buf[65536];
  out.clear();
  for (;;) {
    ssize_t n = ::read(fd, buf, sizeof(buf));
    if (n < 0) {
      if (errno == EINTR) continue;
      ::close(fd);
      return false;
    }
    if (n == 0) break;
    out.append(buf, static_cast<size_t>(n));
  }
  ::close(fd);
  return true;
}

void ReadTwoPipes(int out_fd, int err_fd, std::string* out_str,
                  std::string* err_str) {
  // The coordinator controls which compiler runs on this worker; a wrapper
  // that loops emitting diagnostics must not be able to OOM the host. Keep a
  // bounded prefix and drain (but do not retain) the rest of each pipe.
  constexpr size_t kMaxCapturedBytes = size_t{8} << 20;
  out_str->clear();
  err_str->clear();

  struct pollfd fds[2];
  fds[0].fd = out_fd;
  fds[0].events = POLLIN;
  fds[0].revents = 0;
  fds[1].fd = err_fd;
  fds[1].events = POLLIN;
  fds[1].revents = 0;

  std::string* targets[2] = {out_str, err_str};
  bool truncated[2] = {false, false};
  int open_count = 2;
  char buf[16384];

  while (open_count > 0) {
    const int ready = ::poll(fds, 2, -1);
    if (ready < 0) {
      if (errno == EINTR) continue;
      break;
    }
    for (int i = 0; i < 2; ++i) {
      if (fds[i].fd < 0) continue;
      if ((fds[i].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) == 0) {
        continue;
      }
      const ssize_t n = ::read(fds[i].fd, buf, sizeof(buf));
      if (n > 0) {
        const size_t count = static_cast<size_t>(n);
        if (!truncated[i] && targets[i]->size() + count > kMaxCapturedBytes) {
          const size_t room = kMaxCapturedBytes - targets[i]->size();
          if (room != 0) {
            targets[i]->append(buf, room);
          }
          truncated[i] = true;
        } else if (!truncated[i]) {
          targets[i]->append(buf, count);
        }
      } else if (n == 0 || (n < 0 && errno != EINTR)) {
        ::close(fds[i].fd);
        fds[i].fd = -1;
        --open_count;
      }
    }
  }
  for (int i = 0; i < 2; ++i) {
    if (fds[i].fd >= 0) {
      ::close(fds[i].fd);
    }
    if (truncated[i]) {
      targets[i]->append("\n[distcomp: compiler output truncated at 8 MiB]\n");
    }
  }
}

std::atomic<uint64_t> g_auth_failures{0};

void HandleClient(int client_fd, const std::string& expected_token,
                  const std::string& shm_root) {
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
  while (distcomp::RecvFrame(client_fd, req)) {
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

    std::string cwd;
    uint32_t argc = 0;
    if (!distcomp::ReadStr(p, end, cwd) || !distcomp::ReadU32(p, end, argc)) {
      break;
    }
    // argc comes from a frame and, even when authenticated, must not be
    // allowed to force an unbounded allocation before the fields are read.
    constexpr uint32_t kMaxArgv = 100000;
    if (argc > kMaxArgv) break;
    std::vector<std::string> argv(argc);
    bool ok = true;
    for (uint32_t i = 0; i < argc; ++i) {
      if (!distcomp::ReadStr(p, end, argv[i])) {
        ok = false;
        break;
      }
    }
    if (!ok || argv.empty()) break;

    uint64_t seq = g_job_seq.fetch_add(1, std::memory_order_relaxed);
    std::string shm_prefix = shm_root + "/job_" + std::to_string(seq);
    TempFileGuard tmp_o_guard{shm_prefix + ".o"};
    TempFileGuard tmp_d_guard{shm_prefix + ".d"};
    const std::string& tmp_o = tmp_o_guard.path;
    const std::string& tmp_d = tmp_d_guard.path;

    bool has_o = false;
    bool has_d = false;
    bool has_md = false;
    bool has_mt = false;
    std::string orig_o;
    std::vector<std::string> mod_argv = argv;
    for (size_t i = 1; i < mod_argv.size(); ++i) {
      if (mod_argv[i] == "-o" && i + 1 < mod_argv.size()) {
        orig_o = mod_argv[i + 1];
        mod_argv[i + 1] = tmp_o;
        has_o = true;
        ++i;
      } else if (mod_argv[i].rfind("-o", 0) == 0 && mod_argv[i].size() > 2 &&
                 mod_argv[i].rfind("-opt-", 0) != 0 &&
                 mod_argv[i].find('=') == std::string::npos &&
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
                 })(mod_argv[i].substr(2))) {
        orig_o = mod_argv[i].substr(2);
        mod_argv[i] = "-o" + tmp_o;
        has_o = true;
      } else if (mod_argv[i] == "-MF" && i + 1 < mod_argv.size()) {
        mod_argv[i + 1] = tmp_d;
        has_d = true;
        ++i;
      } else if (mod_argv[i].rfind("-MF", 0) == 0 && mod_argv[i].size() > 3) {
        mod_argv[i] = "-MF" + tmp_d;
        has_d = true;
      } else if (mod_argv[i] == "-MD" || mod_argv[i] == "-MMD") {
        has_md = true;
      } else if ((mod_argv[i] == "-MT" || mod_argv[i] == "-MQ") &&
                 i + 1 < mod_argv.size()) {
        has_mt = true;
        ++i;
      } else if ((mod_argv[i].rfind("-MT", 0) == 0 ||
                  mod_argv[i].rfind("-MQ", 0) == 0) &&
                 mod_argv[i].size() > 3) {
        has_mt = true;
      }
    }
    if (has_md && !has_d) {
      mod_argv.push_back("-MF");
      mod_argv.push_back(tmp_d);
      has_d = true;
    }
    if (has_md && !has_mt && !orig_o.empty()) {
      mod_argv.push_back("-MT");
      mod_argv.push_back(orig_o);
    }

    if (cwd.empty()) {
      break;
    }

    // Build argv pointer array BEFORE fork() so the child performs no heap
    // allocations in a multithreaded process after fork().
    std::vector<char*> c_args;
    c_args.reserve(mod_argv.size() + 1);
    for (auto& s : mod_argv) c_args.push_back(s.data());
    c_args.push_back(nullptr);

    int out_pipe[2];
    int err_pipe[2];
    if (::pipe2(out_pipe, O_CLOEXEC) != 0) {
      break;
    }
    if (::pipe2(err_pipe, O_CLOEXEC) != 0) {
      // The first pipe was created; close it before leaving the loop.
      ::close(out_pipe[0]);
      ::close(out_pipe[1]);
      break;
    }

    pid_t pid = ::fork();
    if (pid < 0) {
      // Each client runs on its own thread and forks its own compiler. A
      // failed fork must never reach waitpid(pid, ...): pid == -1 would make
      // it reap an unrelated thread's child (or block until one exits).
      const int fork_errno = errno;
      ::close(out_pipe[0]);
      ::close(out_pipe[1]);
      ::close(err_pipe[0]);
      ::close(err_pipe[1]);
      errno = fork_errno;
      std::perror("distcomp_worker: fork");
      std::string error_frame;
      distcomp::AppendI32(error_frame, 1);
      distcomp::AppendStr(error_frame, "");
      distcomp::AppendStr(error_frame, "fork failed");
      distcomp::AppendStr(error_frame, "");
      distcomp::AppendStr(error_frame, "");
      if (!distcomp::SendFrame(client_fd, error_frame)) {
        break;
      }
      continue;
    }
    if (pid == 0) {
      // Restore default SIGPIPE so compiler children do not inherit SIG_IGN.
      std::signal(SIGPIPE, SIG_DFL);
      ::dup2(out_pipe[1], STDOUT_FILENO);
      ::dup2(err_pipe[1], STDERR_FILENO);
      if (::chdir(cwd.c_str()) != 0) {
        ::_exit(127);
      }
      ::execvp(c_args[0], c_args.data());
      ::_exit(127);
    }

    ::close(out_pipe[1]);
    ::close(err_pipe[1]);
    ChildReaper child_reaper{pid};
    UniqueFd out_read_fd{out_pipe[0]};
    UniqueFd err_read_fd{err_pipe[0]};

    std::string out_str;
    std::string err_str;
    ReadTwoPipes(out_read_fd.fd, err_read_fd.fd, &out_str, &err_str);
    out_read_fd.Reset();
    err_read_fd.Reset();

    int status = 0;
    pid_t waited;
    const pid_t child_pid = child_reaper.Release();
    do {
      waited = ::waitpid(child_pid, &status, 0);
    } while (waited < 0 && errno == EINTR);
    int32_t exit_code = 1;
    if (waited < 0) {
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
    if (exit_code == 0 && has_o) {
      if (!ReadFileToString(tmp_o, o_bytes)) {
        exit_code = 1;
      }
    }
    if (exit_code == 0 && has_d) {
      if (!ReadFileToString(tmp_d, d_bytes)) {
        exit_code = 1;
      }
    }

    std::string resp;
    resp.reserve(32 + out_str.size() + err_str.size() + o_bytes.size() +
                 d_bytes.size());
    distcomp::AppendI32(resp, exit_code);
    distcomp::AppendStr(resp, out_str);
    distcomp::AppendStr(resp, err_str);
    distcomp::AppendStr(resp, o_bytes);
    distcomp::AppendStr(resp, d_bytes);

    if (!distcomp::SendFrame(client_fd, resp)) {
      break;
    }
  }
  ::close(client_fd);
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  uint16_t port = 19876;
  std::string bind_ip = "0.0.0.0";
  const char* token_env = ::tinylamb::platform::GetEnv("DISTCOMP_TOKEN");
  std::string expected_token = (token_env && *token_env) ? token_env : "";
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
  struct ShmDirGuard {
    std::string path;
    ~ShmDirGuard() {
      std::error_code ec;
      std::filesystem::remove_all(path, ec);
    }
  } shm_guard{shm_root};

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

  std::cout << "distcomp_worker listening on " << bind_ip << ":" << port
            << std::endl;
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
      if (errno == EINTR) {
        if (g_stop_requested.load(std::memory_order_acquire)) break;
        continue;
      }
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
      std::thread worker([cfd, token = expected_token, shm_root, done] {
        try {
          HandleClient(cfd, token, shm_root);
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
          ClientThread{std::move(done), std::move(worker)});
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
    if (entry.thread.joinable()) entry.thread.join();
  }
  return exit_code;
}
