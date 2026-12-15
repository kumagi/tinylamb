#include <sys/wait.h>

#include <thread>

#include "job_cache.hpp"
#include "protocol.hpp"

namespace dc = distcomp;
namespace {
using dc::ScopedFd;
constexpr unsigned kMaxConnections = 256;
constexpr uint32_t kDefaultJobTimeoutSec = 600;
std::atomic<uint64_t> g_job_seq{0}, g_auth_failures{0};
std::atomic<unsigned> g_active_connections{0};

bool OpenPipe(ScopedFd& r, ScopedFd& w) {
  std::array<int, 2> p{};
  return ::pipe2(p.data(), O_CLOEXEC) == 0 &&
         (r.Reset(p[0]), w.Reset(p[1]), true);
}
bool ReadFileToString(const std::string& path, size_t max_bytes,
                      dc::TimePoint dl, std::string& out, bool* oversized,
                      bool* timed_out) {
  *oversized = *timed_out = false;
  out.clear();
  // O_NONBLOCK prevents blocking if a wrapper replaced the output with a FIFO.
  ScopedFd fd(
      ::open(path.c_str(), O_RDONLY | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK));
  struct stat st{};
  if (fd.fd < 0 || ::fstat(fd.fd, &st) != 0 || !S_ISREG(st.st_mode)) {
    return false;
  }
  if (st.st_size > 0 && std::cmp_greater(st.st_size, max_bytes)) {
    return (*oversized = true), false;
  }
  for (std::array<char, 65536> buf{};;) {
    const int rem_ms = dc::RemainingMs(dl, 200);
    if (rem_ms == 0) {
      *timed_out = true;
      break;
    }
    const ssize_t n = ::read(fd.fd, buf.data(), buf.size());
    if (n > 0) {
      const auto cnt = static_cast<size_t>(n);
      if (cnt > max_bytes - out.size()) {
        *oversized = true;
        break;
      }
      out.append(buf.data(), cnt);
    } else if (n == 0) {
      return true;
    } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
      (void)dc::PollFd(fd.fd, POLLIN, rem_ms);
    } else if (errno != EINTR) {
      break;
    }
  }
  out.clear();
  return false;
}

bool ReadTwoPipes(ScopedFd out_fd, ScopedFd err_fd, dc::TimePoint dl,
                  std::string& out_str, std::string& err_str) {
  constexpr size_t kMaxBytes = size_t{8} << 20;
  dc::SetNonBlocking(out_fd.fd);
  dc::SetNonBlocking(err_fd.fd);
  std::array<ScopedFd, 2> own{std::move(out_fd), std::move(err_fd)};
  std::array<std::string*, 2> dst{&out_str, &err_str};
  std::array<bool, 2> trunc{};
  std::array<pollfd, 2> fds{
      {{.fd = own[0].fd, .events = POLLIN, .revents = 0},
       {.fd = own[1].fd, .events = POLLIN, .revents = 0}}};
  std::array<char, 16384> buf{};
  for (int open = 2; open > 0;) {
    const int ms = dc::RemainingMs(dl, 1000);
    if (ms == 0) {
      return true;
    }
    const int ready = ::poll(fds.data(), 2, ms);
    if (ready < 0 && errno != EINTR) {
      break;
    }
    if (ready <= 0) {
      continue;
    }
    for (int i = 0; i < 2; ++i) {
      if (fds[i].fd < 0 ||
          (fds[i].revents & (POLLIN | POLLHUP | POLLERR | POLLNVAL)) == 0) {
        continue;
      }
      const ssize_t n = ::read(fds[i].fd, buf.data(), buf.size());
      if (n > 0 && !trunc[i]) {
        const auto cnt = static_cast<size_t>(n);
        const size_t room = kMaxBytes - dst[i]->size();
        dst[i]->append(buf.data(), std::min(cnt, room));
        if (cnt > room) {
          trunc[i] = true;
          dst[i]->append("\n[distcomp: compiler output truncated at 8 MiB]\n");
        }
      } else if (n == 0 || (n < 0 && !dc::IsRetryErr())) {
        own[i].Reset();
        fds[i].fd = -1;
        --open;
      }
    }
  }
  return false;
}

std::optional<dc::JobResult> ExecuteCompileJob(const std::string& cwd,
                                               std::vector<std::string> argv,
                                               const std::string& shm_root,
                                               uint32_t timeout_sec) {
  const uint64_t seq = g_job_seq.fetch_add(1, std::memory_order_relaxed);
  const std::string pfx = shm_root + "/job_" + std::to_string(seq);
  const std::string tmp_o = pfx + ".o", tmp_d = pfx + ".d";
  const tinylamb::ScopeExit tmp_guard([&] {
    ::unlink(tmp_o.c_str());
    ::unlink(tmp_d.c_str());
  });
  bool has_o = false, has_d = false, has_md = false, has_mt = false;
  std::string orig_o;
  for (size_t i = 1; i < argv.size(); ++i) {
    bool joined = false;
    if (dc::MatchFlagArg(argv[i], argv.size(), i, "-o", joined)) {
      orig_o = joined ? argv[i].substr(2) : std::move(argv[i]);
      argv[i] = joined ? ("-o" + tmp_o) : tmp_o;
      has_o = true;
    } else if (dc::MatchFlagArg(argv[i], argv.size(), i, "-MF", joined)) {
      argv[i] = joined ? ("-MF" + tmp_d) : tmp_d;
      has_d = true;
    } else if (argv[i] == "-MD" || argv[i] == "-MMD") {
      has_md = true;
    } else if (dc::MatchFlagArg(argv[i], argv.size(), i, "-MT", joined) ||
               dc::MatchFlagArg(argv[i], argv.size(), i, "-MQ", joined)) {
      has_mt = true;
    }
  }
  if (has_md && !has_d) {
    argv.insert(argv.end(), {"-MF", tmp_d});
    has_d = true;
  }
  if (has_md && !has_mt && !orig_o.empty()) {
    argv.insert(argv.end(), {"-MT", std::move(orig_o)});
  }
  // Build c_args before fork() so child allocates nothing post-fork.
  std::vector<char*> c_args;
  c_args.reserve(argv.size() + 1);
  for (auto& s : argv) {
    c_args.push_back(s.data());
  }
  c_args.push_back(nullptr);
  ScopedFd out_read, out_write, err_read, err_write;
  if (!OpenPipe(out_read, out_write) || !OpenPipe(err_read, err_write)) {
    return std::nullopt;
  }
  const pid_t pid = ::fork();
  if (pid < 0) {
    std::perror("distcomp_worker: fork");
    return dc::JobResult{
        .response = dc::EncodeMsg(int32_t{1}, "", "fork failed", "", ""),
        .cacheable = false};
  }
  if (pid == 0) {
    ::setpgid(0, 0);
    if (std::signal(SIGPIPE, SIG_DFL) == SIG_ERR) {
      ::_exit(127);
    }
    ::dup2(out_write.fd, STDOUT_FILENO);
    ::dup2(err_write.fd, STDERR_FILENO);
    auto die = [](const char* msg, const char* arg) {
      std::array<char, 24> eb{};
      const auto [end, ec] = std::to_chars(eb.data(), eb.data() + 20, errno);
      (void)ec;
      using SV = std::string_view;
      for (SV s :
           {SV(msg), SV(arg), SV(" (errno="),
            SV(eb.data(), static_cast<size_t>(end - eb.data())), SV(")\n")}) {
        (void)dc::WriteAll(STDERR_FILENO, s.data(), s.size(), false);
      }
      ::_exit(127);
    };
    if (::chdir(cwd.c_str()) != 0) {
      die("distcomp_worker: chdir failed: ", cwd.c_str());
    }
    ::execvp(c_args[0], c_args.data());
    die("distcomp_worker: execvp failed: ", c_args[0]);
  }
  ::setpgid(pid, pid);
  int status = 0;
  pid_t waited = -1;
  bool reaped = false;
  auto kill_and_reap = [&] {
    if (reaped) {
      return;
    }
    ::kill(-pid, SIGKILL);
    ::kill(pid, SIGKILL);
    while ((waited = ::waitpid(pid, &status, 0)) < 0 && errno == EINTR) {
    }
    reaped = true;
  };
  const tinylamb::ScopeExit kill_child(kill_and_reap);
  out_write.Reset();
  err_write.Reset();
  std::string out_str, err_str;
  const auto deadline = dc::Clock::now() + std::chrono::seconds(timeout_sec);
  bool timed_out = ReadTwoPipes(std::move(out_read), std::move(err_read),
                                deadline, out_str, err_str);
  while (!timed_out) {
    waited = ::waitpid(pid, &status, WNOHANG);
    if (waited == pid || (waited < 0 && errno != EINTR)) {
      reaped = true;
      break;
    }
    const int ms = dc::RemainingMs(deadline, 20);
    if (ms == 0) {
      timed_out = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
  }
  int32_t exit_code = 1;
  if (timed_out) {
    kill_and_reap();
    exit_code = 124;
    err_str += "\n[distcomp: compiler job timed out after " +
               std::to_string(timeout_sec) + "s]\n";
  } else if (waited < 0) {
    std::perror("waitpid");
  } else if (WIFEXITED(status)) {
    exit_code = WEXITSTATUS(status);
  } else if (WIFSIGNALED(status)) {
    std::cerr << "compiler killed by signal " << WTERMSIG(status) << '\n';
    exit_code = 128 + WTERMSIG(status);
  }
  std::string o_bytes, d_bytes;
  const size_t base_sz = 20 + out_str.size() + err_str.size();
  bool oversized = base_sz > dc::kMaxFrameBytes;
  size_t budget = oversized ? 0 : (dc::kMaxFrameBytes - base_sz);
  auto read_art = [&](bool need, const std::string& path, const char* what,
                      std::string& dst) {
    if (!need || exit_code != 0 || oversized) {
      return;
    }
    bool ov = false, to = false;
    if (ReadFileToString(path, budget, deadline, dst, &ov, &to)) {
      budget -= dst.size();
    } else if (ov) {
      oversized = true;
    } else {
      exit_code = to ? 124 : 1;
      err_str += "\n[distcomp: ";
      err_str += to ? (std::string(what) + " read timed out after " +
                       std::to_string(timeout_sec) + "s]\n")
                    : ("failed to read " + std::string(what) +
                       " artifact (missing or non-regular file)]\n");
    }
  };
  read_art(has_o, tmp_o, "object", o_bytes);
  read_art(has_d, tmp_d, "depfile", d_bytes);
  return dc::JobResult{
      .response =
          oversized
              ? dc::EncodeMsg(int32_t{1}, "",
                              "distcomp_worker: compile response exceeds 256 "
                              "MiB frame limit\n",
                              "", "")
              : dc::EncodeMsg(exit_code, out_str, err_str, o_bytes, d_bytes),
      .cacheable = true};
}

void HandleClient(ScopedFd raw_fd, const std::string& expected_token,
                  const std::string& shm_root, uint32_t timeout_sec,
                  dc::JobDedupCache& job_cache) {
  const int fd = raw_fd.fd;
  dc::TuneTcpSocket(fd);
  auto set_rcv = [fd](int s) {
    timeval tv{.tv_sec = s, .tv_usec = 0};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  };
  set_rcv(5);
  bool auth = false;
  for (std::string req;;) {
    const dc::OptDeadline dl =
        auth ? dc::OptDeadline{}
             : dc::OptDeadline{dc::Clock::now() + std::chrono::seconds(5)};
    if (!dc::RecvFrame(fd, req, dl, &dc::g_stop_requested,
                       auth ? dc::kMaxFrameBytes : dc::kMaxPreAuthFrameBytes)) {
      break;
    }
    const auto* p = reinterpret_cast<const uint8_t*>(req.data());
    const auto* end = p + req.size();
    std::string token;
    if (!dc::ReadStr(p, end, token) ||
        !dc::SecretEquals(token, expected_token)) {
      std::cerr << "distcomp_worker: rejecting unauthenticated request on fd "
                << fd << " (auth_failures="
                << (g_auth_failures.fetch_add(1, std::memory_order_relaxed) + 1)
                << ")\n";
      break;
    }
    if (!auth) {
      auth = true;
      set_rcv(0);
    }
    g_auth_failures.store(0, std::memory_order_relaxed);
    uint32_t ver = 0;
    if (!dc::ReadU32(p, end, ver)) {
      std::cerr << "distcomp_worker: rejecting truncated request on fd " << fd
                << "\n";
      break;
    }
    if (ver == dc::kProtocolAuthPing && p == end) {
      if (!dc::SendFrame(fd, dc::EncodeMsg(dc::kProtocolAuthPing))) {
        break;
      }
      continue;
    }
    uint64_t job_id = 0;
    std::string cwd;
    std::vector<std::string> argv;
    if (ver != dc::kProtocolMagicVersion || !dc::ReadU64(p, end, job_id) ||
        job_id == 0) {
      std::cerr << "distcomp_worker: rejecting request with invalid protocol "
                   "version or job_id on fd "
                << fd << "\n";
      break;
    }
    if (!dc::ReadCwdAndArgv(p, end, cwd, argv) || argv.empty() || cwd.empty()) {
      break;
    }
    const auto resp = job_cache.ExecuteOrJoin(job_id, [&] {
      return ExecuteCompileJob(cwd, std::move(argv), shm_root, timeout_sec);
    });
    if (!resp || !dc::SendFrame(fd, *resp)) {
      break;
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  if (!dc::IgnoreSigpipe()) {
    return 1;
  }
  uint16_t port = 19876;
  std::string bind_ip = "0.0.0.0";
  uint32_t timeout_sec = kDefaultJobTimeoutSec;
  auto fail = [](std::string_view m, std::string_view v = {}) {
    return std::cerr << m << v << "\n", 1;
  };
  if (const std::string t = dc::GetEnvOr("DISTCOMP_JOB_TIMEOUT_SEC");
      !t.empty() && !dc::ParseNumArg(t.c_str(), &timeout_sec, 1U)) {
    return fail("Invalid DISTCOMP_JOB_TIMEOUT_SEC: ", t);
  }
  std::string expected_token = dc::GetEnvOr("DISTCOMP_TOKEN");
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    const char* val = nullptr;
    if ((arg == "--bind" || arg == "--token" || arg == "--port" ||
         arg == "--job-timeout") &&
        !dc::NextFlagValue(argc, argv, i, "distcomp_worker", val)) {
      return 1;
    }
    if (arg == "--bind") {
      bind_ip = val;
    } else if (arg == "--token") {
      expected_token = val;
      // Scrub plaintext secret from /proc/<pid>/cmdline.
      std::memset(argv[i], 0, std::strlen(argv[i]));
    } else if (arg == "--port" && !dc::ParseNumArg(val, &port, uint16_t{1})) {
      return fail("Invalid port: ", val);
    } else if (arg == "--job-timeout" &&
               !dc::ParseNumArg(val, &timeout_sec, 1U)) {
      return fail("Invalid --job-timeout: ", val);
    } else if (arg != "--port" && arg != "--job-timeout") {
      return fail("distcomp_worker: unknown argument: ", arg);
    }
  }
  if (expected_token.empty()) {
    return fail(
        "distcomp_worker: a shared secret is required; set "
        "DISTCOMP_TOKEN (or pass --token, which overrides "
        "DISTCOMP_TOKEN)");
  }
  std::string shm_root = "/dev/shm/distcomp_XXXXXX";
  if (::mkdtemp(shm_root.data()) == nullptr) {
    return std::perror("mkdtemp /dev/shm/distcomp_XXXXXX"), 1;
  }
  const tinylamb::ScopeExit shm_guard([&] {
    std::error_code ec;
    std::filesystem::remove_all(shm_root, ec);
  });
  ScopedFd srv =
      dc::ListenTcp(bind_ip, port, static_cast<int>(kMaxConnections));
  if (srv.fd < 0) {
    return 1;
  }
  dc::InstallShutdownSignals();
  std::cout << "distcomp_worker listening on " << bind_ip << ":" << port << '\n'
            << std::flush;
  dc::JobDedupCache job_cache;
  return dc::RunAcceptLoop(
      srv, "distcomp worker: cannot start client handler",
      [&](ScopedFd cfd, const dc::DonePtr& done) -> std::optional<std::thread> {
        if (g_active_connections.fetch_add(1) >= kMaxConnections) {
          return g_active_connections.fetch_sub(1), std::nullopt;
        }
        tinylamb::ScopeExit rollback([] { g_active_connections.fetch_sub(1); });
        std::thread w([fd = std::move(cfd), tok = expected_token, shm_root,
                       timeout_sec, &job_cache, done]() mutable {
          const tinylamb::ScopeExit dec(
              [] { g_active_connections.fetch_sub(1); });
          dc::RunClientHandler("distcomp worker", done, [&] {
            HandleClient(std::move(fd), tok, shm_root, timeout_sec, job_cache);
          });
        });
        rollback.Release();
        return w;
      });
}
