#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>

#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"
#include "protocol.hpp"

namespace fs = std::filesystem;

namespace {

bool IsClientAlive(int ufd);

// std::stoi throws on malformed input and wraps values outside the target
// range. Command-line parsing must fail closed with a diagnostic instead.
bool ParseIntArg(const char* text, int* out) {
  if (text == nullptr || *text == '\0') {
    return false;
  }
  errno = 0;
  char* end = nullptr;
  const long value = std::strtol(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0' || value < INT_MIN ||
      value > INT_MAX) {
    return false;
  }
  *out = static_cast<int>(value);
  return true;
}

std::atomic<bool> g_stop_requested{false};

void WaitClientClose(int fd) {
  char dummy = 0;
  while (!g_stop_requested.load(std::memory_order_acquire)) {
    struct pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    const int ready = ::poll(&pfd, 1, 200);
    if (ready < 0) {
      if (errno == EINTR) {
        continue;
      }
      return;
    }
    if (ready == 0) {
      continue;
    }
    // This socket check cannot block, even if readiness changes after poll.
    // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
    const ssize_t n = ::recv(fd, &dummy, 1, MSG_DONTWAIT);
    if (n > 0 || (n < 0 && (errno == EINTR || errno == EAGAIN ||
                            errno == EWOULDBLOCK))) {
      continue;
    }
    return;
  }
}

// ---------------------------------------------------------------------------
// Job tracing (JSONL) for build timeline visualization (scripts/build_gantt.py)
// ---------------------------------------------------------------------------

std::mutex g_trace_mu;
std::optional<std::ofstream> g_trace;

void OnShutdownSignal(int /*sig*/) {
  g_stop_requested.store(true, std::memory_order_release);
}

int64_t NowUs() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::string JsonEsc(const std::string& s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          constexpr std::string_view hex = "0123456789abcdef";
          const auto byte = static_cast<unsigned char>(c);
          out += "\\u00";
          out += hex[byte >> 4];
          out += hex[byte & 0x0F];
        } else {
          out += c;
        }
    }
  }
  return out;
}

void TraceEvent(const std::string& json) {
  std::scoped_lock lk(g_trace_mu);
  if (g_trace.has_value() && g_trace->is_open()) {
    *g_trace << json << '\n' << std::flush;
  }
}

// Flush and close the trace stream under the same lock TraceEvent uses, so a
// still-running detached worker cannot write to a closed FILE* at shutdown.
void CloseTrace() {
  std::scoped_lock lk(g_trace_mu);
  if (g_trace.has_value() && g_trace->is_open()) {
    g_trace->close();
  }
}

struct RemoteSlot {
  int fd = -1;
  bool busy = false;
};

class Coordinator {
 public:
  Coordinator(std::string remote_ip, uint16_t remote_port, int local_cap,
              int remote_cap, std::string token)
      : remote_ip_(std::move(remote_ip)),
        remote_port_(remote_port),
        token_(std::move(token)),
        local_cap_(local_cap),
        remote_cap_(remote_cap),
        remote_slots_(static_cast<size_t>(remote_cap)),
        local_busy_(static_cast<size_t>(local_cap)) {}

  [[nodiscard]] const std::string& Token() const { return token_; }

  // Generate a non-zero, process-unique 64-bit job_id seeded from OS entropy
  // so coordinator restarts do not collide with a long-lived worker's cache.
  uint64_t NextJobId() {
    uint64_t id = next_job_id_.fetch_add(1, std::memory_order_relaxed);
    if (id == 0) {
      id = next_job_id_.fetch_add(1, std::memory_order_relaxed);
    }
    return id;
  }

  struct SlotAssign {
    bool local = true;
    int idx = 0;  // local slot id when local, remote slot id otherwise
  };

  // Authenticate a freshly warmed TCP connection with kProtocolAuthPing so the
  // worker clears its 5-second pre-auth deadline and keeps the slot alive via
  // TCP keepalive until the first real compile job arrives.
  [[nodiscard]] int ConnectAndAuthWarmup() const {
    int fd = ConnectRemote();
    if (fd < 0) {
      return -1;
    }
    std::string ping;
    distcomp::AppendStr(ping, token_);
    distcomp::AppendU32(ping, distcomp::kProtocolAuthPing);
    std::string ack;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(3);
    if (!distcomp::SendFrame(fd, ping) ||
        !distcomp::RecvFrame(fd, ack, deadline, &g_stop_requested)) {
      ::close(fd);
      return -1;
    }
    const auto* p = reinterpret_cast<const uint8_t*>(ack.data());
    const auto* end = p + ack.size();
    uint32_t magic = 0;
    if (!distcomp::ReadU32(p, end, magic) ||
        magic != distcomp::kProtocolAuthPing || p != end) {
      ::close(fd);
      return -1;
    }
    return fd;
  }

  void WarmupConnections() {
    std::vector<std::thread> threads;
    threads.reserve(static_cast<size_t>(remote_cap_));
    for (int i = 0; i < remote_cap_; ++i) {
      try {
        threads.emplace_back([this, i] {
          int fd = ConnectAndAuthWarmup();
          std::scoped_lock lk(mu_);
          remote_slots_[static_cast<size_t>(i)].fd = fd;
        });
      } catch (const std::system_error&) {
        int fd = ConnectAndAuthWarmup();
        std::scoped_lock lk(mu_);
        remote_slots_[static_cast<size_t>(i)].fd = fd;
      }
    }
    for (auto& t : threads) {
      t.join();
    }
  }

  // Acquire a numbered slot, preferring the machine that is proportionally
  // less busy. Local slots get stable ids so the timeline viewer can render
  // one row per core on each machine. Returns std::nullopt without consuming
  // a slot if client_fd disconnects or shutdown is requested while queued.
  std::optional<SlotAssign> AcquireSlot(int client_fd = -1) {
    std::unique_lock lk(mu_);
    for (;;) {
      if (g_stop_requested.load(std::memory_order_acquire)) {
        cv_any_.notify_all();
        return std::nullopt;
      }
      if (client_fd >= 0 && !IsClientAlive(client_fd)) {
        // Forward any wakeup that may have targeted this now-dead waiter.
        cv_any_.notify_one();
        return std::nullopt;
      }
      // Balance proportionally between local and remote capacity. Widen to
      // 64-bit before multiplying so large --local-jobs/--remote-jobs values
      // cannot overflow signed int (undefined behavior).
      bool prefer_remote = (static_cast<int64_t>(remote_active_) * local_cap_ <=
                            static_cast<int64_t>(local_active_) * remote_cap_);
      if (prefer_remote) {
        int idx = FindFreeRemoteLocked();
        if (idx >= 0) {
          remote_slots_[static_cast<size_t>(idx)].busy = true;
          ++remote_active_;
          return SlotAssign{.local = false, .idx = idx};
        }
      }
      int lidx = FindFreeLocalLocked();
      if (lidx >= 0) {
        local_busy_[static_cast<size_t>(lidx)] = true;
        ++local_active_;
        return SlotAssign{.local = true, .idx = lidx};
      }
      int idx = FindFreeRemoteLocked();
      if (idx >= 0) {
        remote_slots_[static_cast<size_t>(idx)].busy = true;
        ++remote_active_;
        return SlotAssign{.local = false, .idx = idx};
      }
      cv_any_.wait_for(lk, std::chrono::milliseconds(200));
    }
  }

  int AcquireLocalSlot(int client_fd = -1) {
    if (local_cap_ <= 0) {
      return -1;
    }
    std::unique_lock lk(mu_);
    for (;;) {
      if (g_stop_requested.load(std::memory_order_acquire)) {
        cv_local_.notify_all();
        return -1;
      }
      if (client_fd >= 0 && !IsClientAlive(client_fd)) {
        cv_local_.notify_one();
        return -1;
      }
      int lidx = FindFreeLocalLocked();
      if (lidx >= 0) {
        local_busy_[static_cast<size_t>(lidx)] = true;
        ++local_active_;
        return lidx;
      }
      cv_local_.wait_for(lk, std::chrono::milliseconds(200));
    }
  }

  void NotifyStop() {
    std::scoped_lock lk(mu_);
    cv_any_.notify_all();
    cv_local_.notify_all();
  }

  void ReleaseLocal(int idx) {
    if (idx < 0) {
      return;
    }
    std::scoped_lock lk(mu_);
    local_busy_[static_cast<size_t>(idx)] = false;
    --local_active_;
    cv_local_.notify_one();
    cv_any_.notify_one();
  }

  void ReleaseRemote(int idx, int new_fd) {
    std::scoped_lock lk(mu_);
    remote_slots_[static_cast<size_t>(idx)].fd = new_fd;
    remote_slots_[static_cast<size_t>(idx)].busy = false;
    --remote_active_;
    cv_any_.notify_one();
  }

  int GetRemoteFd(int idx) {
    std::scoped_lock lk(mu_);
    return remote_slots_[static_cast<size_t>(idx)].fd;
  }

  [[nodiscard]] int ConnectRemote() const {
    int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (fd < 0) {
      return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(remote_port_);
    if (::inet_pton(AF_INET, remote_ip_.c_str(), &addr.sin_addr) != 1) {
      ::close(fd);
      return -1;
    }
    int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (rc != 0) {
      if (errno != EINPROGRESS) {
        ::close(fd);
        return -1;
      }
      pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      int prc = 0;
      do {
        prc = ::poll(&pfd, 1, 3000);
      } while (prc < 0 && errno == EINTR);
      if (prc <= 0) {
        ::close(fd);
        return -1;
      }
      int so_err = 0;
      socklen_t so_len = sizeof(so_err);
      if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &so_len) != 0 ||
          so_err != 0) {
        ::close(fd);
        return -1;
      }
    }
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
      ::fcntl(fd, F_SETFL, flags & ~O_NONBLOCK);
    }
    distcomp::TuneTcpSocket(fd);
    return fd;
  }

 private:
  [[nodiscard]] int FindFreeRemoteLocked() const {
    for (size_t i = 0; i < remote_slots_.size(); ++i) {
      if (!remote_slots_[i].busy) {
        return static_cast<int>(i);
      }
    }
    return -1;
  }

  [[nodiscard]] int FindFreeLocalLocked() const {
    for (size_t i = 0; i < local_busy_.size(); ++i) {
      if (!local_busy_[i]) {
        return static_cast<int>(i);
      }
    }
    return -1;
  }

  static uint64_t MakeInitialJobId() {
    std::random_device rd;
    uint64_t r =
        (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    const uint64_t t = static_cast<uint64_t>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    const auto pid = static_cast<uint64_t>(::getpid());
    r ^= (t * 0x9E3779B97F4A7C15ULL) ^ (pid << 16);
    return r == 0 ? 1 : r;
  }

  std::string remote_ip_;
  uint16_t remote_port_;
  std::string token_;
  std::atomic<uint64_t> next_job_id_{MakeInitialJobId()};
  int local_cap_;
  int remote_cap_;
  std::mutex mu_;
  std::condition_variable cv_any_;
  std::condition_variable cv_local_;
  int local_active_ = 0;
  int remote_active_ = 0;
  std::vector<RemoteSlot> remote_slots_;
  std::vector<bool> local_busy_;
};

bool IsClientAlive(int ufd) {
  pollfd pfd{};
  pfd.fd = ufd;
  pfd.events = POLLIN | POLLHUP | POLLERR;
  const int rc = ::poll(&pfd, 1, 0);
  if (rc < 0) {
    return false;
  }
  if (rc == 0) {
    return true;
  }
  if ((pfd.revents & (POLLHUP | POLLERR | POLLNVAL)) != 0) {
    return false;
  }
  if ((pfd.revents & POLLIN) != 0) {
    char peek = 0;
    // MSG_DONTWAIT keeps this probe nonblocking inside the slot mutex.
    // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
    const ssize_t n = ::recv(ufd, &peek, 1, MSG_PEEK | MSG_DONTWAIT);
    if (n == 0) {
      return false;
    }
  }
  return true;
}

bool WriteFileAtomic(const std::string& path, const std::string& bytes) {
  // mkstemp gives each output a unique temporary name, so concurrent writers
  // (or a recycled PID with a leftover .tmp file) cannot clobber each other.
  std::string tmpl = path + ".tmp.XXXXXX";
  std::vector<char> name(tmpl.begin(), tmpl.end());
  name.push_back('\0');
  int fd = ::mkstemp(name.data());
  if (fd < 0) {
    return false;
  }
  const std::string tmp(name.data());
  bool ok =
      bytes.empty() || distcomp::WriteAllFd(fd, bytes.data(), bytes.size());
  if (ok && ::fdatasync(fd) != 0) {
    ok = false;
  }
  if (::close(fd) != 0) {
    ok = false;
  }
  if (!ok) {
    ::unlink(tmp.c_str());
    return false;
  }
  if (::rename(tmp.c_str(), path.c_str()) != 0) {
    ::unlink(tmp.c_str());
    return false;
  }
  // Output is already published at `path`; parent directory fsync is
  // best-effort durability and must not report failure (e.g. on NFS/FUSE)
  // after a successful rename.
  const fs::path parent = fs::path(path).parent_path();
  const std::string dir_str = parent.empty() ? "." : parent.string();
  int dir_fd = ::open(dir_str.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dir_fd >= 0) {
    (void)::fsync(dir_fd);
    ::close(dir_fd);
  }
  return true;
}

bool HasSuffix(const std::string& s, const char* suffix) {
  const size_t n = std::strlen(suffix);
  return s.size() >= n && s.compare(s.size() - n, n, suffix) == 0;
}

bool IsJoinedOutputArg(const std::string& a) {
  if (a.size() <= 2 || !a.starts_with("-o") || a.starts_with("-opt-") ||
      a.find('=') != std::string::npos) {
    return false;
  }
  const std::string path = a.substr(2);
  return path.find('/') != std::string::npos || HasSuffix(path, ".o") ||
         HasSuffix(path, ".obj") || HasSuffix(path, ".lo") ||
         HasSuffix(path, ".os") || HasSuffix(path, ".pch") ||
         HasSuffix(path, ".gch");
}

bool IsDistributableCompile(const std::vector<std::string>& argv,
                            std::string& o_path, std::string& d_path) {
  bool has_c = false;
  bool has_md = false;
  for (size_t i = 1; i < argv.size(); ++i) {
    const auto& a = argv[i];
    if (a == "-c") {
      has_c = true;
    } else if (a == "-E" || a == "-S" || a == "-M" || a == "-MM" ||
               a.starts_with("@") || a == "-x" || a == "--coverage" ||
               a == "-fprofile-arcs" || a == "-ftest-coverage" ||
               a == "-fcoverage-mapping" || a == "-fprofile-generate" ||
               a.starts_with("-fprofile-generate=") ||
               a == "-fprofile-instr-generate" ||
               a.starts_with("-fprofile-instr-generate=") ||
               a == "-fcs-profile-generate" ||
               a.starts_with("-fcs-profile-generate=") ||
               a == "-gsplit-dwarf" || a.starts_with("-gsplit-dwarf=") ||
               a == "-save-temps" || a.starts_with("-save-temps=") ||
               a == "-save-stats" || a.starts_with("-save-stats=") ||
               a == "-ftime-trace" || a.starts_with("-ftime-trace=") ||
               a == "-fstack-usage" || a == "-MJ" || a.starts_with("-MJ")) {
      return false;
    } else if (a == "-o" && i + 1 < argv.size()) {
      o_path = argv[++i];
    } else if (IsJoinedOutputArg(a)) {
      o_path = a.substr(2);
    } else if (a == "-MF" && i + 1 < argv.size()) {
      d_path = argv[++i];
    } else if (a.starts_with("-MF") && a.size() > 3) {
      d_path = a.substr(3);
    } else if (a == "-MD" || a == "-MMD") {
      has_md = true;
    }
  }
  if (has_c && !o_path.empty() && has_md && d_path.empty()) {
    fs::path dep = fs::path(o_path);
    dep.replace_extension(".d");
    d_path = dep.string();
  }
  return has_c && !o_path.empty();
}

void HandleLocalClient(Coordinator& coord, int ufd) {
  const int64_t t_recv_us = NowUs();
  std::string req;
  if (!distcomp::RecvFrame(ufd, req, std::nullopt, &g_stop_requested)) {
    ::close(ufd);
    return;
  }
  const auto* p = reinterpret_cast<const uint8_t*>(req.data());
  const auto* end = p + req.size();
  std::string cwd;
  uint32_t argc = 0;
  if (!distcomp::ReadStr(p, end, cwd) || !distcomp::ReadU32(p, end, argc)) {
    ::close(ufd);
    return;
  }
  // The local client supplies argc; cap it before allocating so a corrupt or
  // hostile frame cannot force a GiB-sized allocation.
  constexpr uint32_t kMaxArgv = 100000;
  if (argc > kMaxArgv) {
    ::close(ufd);
    return;
  }
  std::vector<std::string> argv(argc);
  for (uint32_t i = 0; i < argc; ++i) {
    if (!distcomp::ReadStr(p, end, argv[i])) {
      ::close(ufd);
      return;
    }
  }

  std::string src;
  for (const auto& a : argv) {
    if (!a.empty() && a[0] != '-' &&
        (a.ends_with(".cpp") || a.ends_with(".cc") || a.ends_with(".cxx") ||
         a.ends_with(".c") || a.ends_with(".C"))) {
      src = a;
    }
  }

  auto trace = [&](const char* kind, const char* mach, int slot,
                   int64_t t_acq_us, int64_t t_end_us, int exit_code,
                   int64_t o_bytes, const std::string& out, const char* note) {
    std::string j = R"({"ev":"job","kind":")";
    j += kind;
    j += R"(","mach":")";
    j += mach;
    j += R"(","slot":)";
    j += std::to_string(slot);
    j += R"(,"cwd":")" + JsonEsc(cwd) + "\"";
    j += R"(,"out":")" + JsonEsc(out) + "\"";
    j += R"(,"src":")" + JsonEsc(src) + "\"";
    j += ",\"recv_us\":" + std::to_string(t_recv_us);
    j += ",\"acq_us\":" + std::to_string(t_acq_us);
    j += ",\"end_us\":" + std::to_string(t_end_us);
    j += ",\"dur_us\":" + std::to_string(t_end_us - t_recv_us);
    j += ",\"exit\":" + std::to_string(exit_code);
    j += ",\"o_bytes\":" + std::to_string(o_bytes);
    if (note) {
      j += std::string(R"(,"note":")") + JsonEsc(note) + "\"";
    }
    j += "}";
    TraceEvent(j);
  };

  auto wait_client_close = [&] { WaitClientClose(ufd); };

  std::string o_path;
  std::string d_path;
  if (!IsDistributableCompile(argv, o_path, d_path)) {
    std::string resp;
    resp.push_back(0);  // 0 = run locally
    distcomp::SendFrame(ufd, resp);
    wait_client_close();
    trace("plain", "local", -1, t_recv_us, NowUs(), 0, 0, o_path, nullptr);
    ::close(ufd);
    return;
  }

  std::optional<Coordinator::SlotAssign> maybe_slot = coord.AcquireSlot(ufd);
  if (!maybe_slot.has_value()) {
    ::close(ufd);
    return;
  }
  Coordinator::SlotAssign slot = *maybe_slot;
  struct SlotGuard {
    Coordinator* coord = nullptr;
    Coordinator::SlotAssign slot{};
    int remote_fd = -1;
    bool active = true;

    SlotGuard(Coordinator& owner, Coordinator::SlotAssign assigned, int fd)
        : coord(&owner), slot(assigned), remote_fd(fd) {}
    SlotGuard(const SlotGuard&) = delete;
    SlotGuard& operator=(const SlotGuard&) = delete;
    SlotGuard(SlotGuard&&) = delete;
    SlotGuard& operator=(SlotGuard&&) = delete;

    void Release(int new_remote_fd = -1) noexcept {
      if (!active) {
        return;
      }
      active = false;
      if (slot.local) {
        coord->ReleaseLocal(slot.idx);
      } else {
        coord->ReleaseRemote(slot.idx, new_remote_fd);
      }
    }

    ~SlotGuard() {
      if (active) {
        if (slot.local) {
          coord->ReleaseLocal(slot.idx);
        } else {
          coord->ReleaseRemote(slot.idx, remote_fd);
        }
      }
    }
  };
  SlotGuard slot_guard(coord, slot,
                       slot.local ? -1 : coord.GetRemoteFd(slot.idx));
  const int64_t t_acq_us = NowUs();
  if (slot.local) {
    if (!IsClientAlive(ufd)) {
      slot_guard.Release();
      ::close(ufd);
      return;
    }
    std::string resp;
    resp.push_back(0);  // 0 = run locally (slot held until client closes ufd!)
    distcomp::SendFrame(ufd, resp);
    // Wait for client to finish local compile and close the socket.
    wait_client_close();
    const int64_t t_end_us = NowUs();
    slot_guard.Release();
    trace("compile", "local", slot.idx, t_acq_us, t_end_us, 0, 0, o_path,
          nullptr);
    ::close(ufd);
    return;
  }
  if (!IsClientAlive(ufd)) {
    slot_guard.Release(slot_guard.remote_fd);
    ::close(ufd);
    return;
  }

  // Per-output-path generation tracking so a canceled older remote compile
  // cannot overwrite a newer build's .o/.d even if the client disconnect races
  // with completion. Entries are removed once no compile is active for a path.
  struct OutGenEntry {
    uint64_t gen = 0;
    uint32_t active = 0;
    std::shared_ptr<std::mutex> publish_mu = std::make_shared<std::mutex>();
  };
  static std::mutex out_gen_mu;
  static std::unordered_map<std::string, OutGenEntry> out_gen_map;
  fs::path abs_o_key = fs::path(o_path).is_absolute()
                           ? fs::path(o_path)
                           : (fs::path(cwd) / o_path);
  std::error_code canon_ec;
  fs::path canon_o_key = fs::weakly_canonical(abs_o_key, canon_ec);
  const std::string out_key =
      (canon_ec ? abs_o_key.lexically_normal() : canon_o_key).string();
  uint64_t my_out_gen = 0;
  std::shared_ptr<std::mutex> my_publish_mu;
  {
    std::scoped_lock lk(out_gen_mu);
    auto& entry = out_gen_map[out_key];
    my_out_gen = ++entry.gen;
    ++entry.active;
    my_publish_mu = entry.publish_mu;
  }
  const tinylamb::ScopeExit out_gen_guard([&] {
    std::scoped_lock lk(out_gen_mu);
    auto it = out_gen_map.find(out_key);
    if (it != out_gen_map.end() && --it->second.active == 0) {
      out_gen_map.erase(it);
    }
  });

  // Remote execution on EVO-X2.
  // Prepend the shared secret (first field, checked before any payload
  // parsing), wire protocol version, and a stable per-task job_id so that if
  // the connection drops after send and we reconnect + resend forward_req, the
  // worker deduplicates the retry instead of re-executing the compiler.
  const uint64_t job_id = coord.NextJobId();
  std::string forward_req;
  distcomp::AppendStr(forward_req, coord.Token());
  distcomp::AppendU32(forward_req, distcomp::kProtocolMagicVersion);
  distcomp::AppendU64(forward_req, job_id);
  forward_req.append(req);

  int rfd = slot_guard.remote_fd;
  if (rfd < 0) {
    rfd = coord.ConnectRemote();
    slot_guard.remote_fd = rfd;
  }

  std::string remote_resp;
  bool remote_ok = false;
  if (rfd >= 0) {
    if (distcomp::SendFrame(rfd, forward_req) &&
        distcomp::RecvFrame(rfd, remote_resp, std::nullopt,
                            &g_stop_requested)) {
      remote_ok = true;
    } else {
      ::close(rfd);
      rfd = -1;
      slot_guard.remote_fd = -1;
      if (!g_stop_requested.load(std::memory_order_acquire)) {
        rfd = coord.ConnectRemote();
        slot_guard.remote_fd = rfd;
        if (rfd >= 0 && distcomp::SendFrame(rfd, forward_req) &&
            distcomp::RecvFrame(rfd, remote_resp, std::nullopt,
                                &g_stop_requested)) {
          remote_ok = true;
        } else if (rfd >= 0) {
          ::close(rfd);
          rfd = -1;
          slot_guard.remote_fd = -1;
        }
      }
    }
  }

  auto send_remote_error = [&](const char* msg) {
    std::string resp;
    resp.push_back(1);
    distcomp::AppendI32(resp, 1);
    distcomp::AppendStr(resp, "");
    distcomp::AppendStr(resp, msg);
    distcomp::SendFrame(ufd, resp);
    ::close(ufd);
  };

  auto fallback_local = [&](const char* note, int exit_code_trace,
                            int64_t o_bytes_trace, const std::string& out_tr) {
    if (!IsClientAlive(ufd)) {
      ::close(ufd);
      return;
    }
    int lidx = coord.AcquireLocalSlot(ufd);
    if (lidx < 0) {
      if (g_stop_requested.load(std::memory_order_acquire) ||
          !IsClientAlive(ufd)) {
        ::close(ufd);
        return;
      }
      const int64_t t_now = NowUs();
      trace("compile", "remote", slot.idx, t_acq_us, t_now, 1, o_bytes_trace,
            out_tr, note);
      send_remote_error(
          "distcomp: remote compile failed and --local-jobs is 0\n");
      return;
    }
    const int64_t t_local_acq = NowUs();
    std::string resp;
    resp.push_back(0);
    distcomp::SendFrame(ufd, resp);
    wait_client_close();
    const int64_t t_local_end = NowUs();
    coord.ReleaseLocal(lidx);
    trace("compile", "local", lidx, t_local_acq, t_local_end, exit_code_trace,
          o_bytes_trace, out_tr, note);
    ::close(ufd);
  };

  if (!remote_ok) {
    slot_guard.Release(rfd);
    fallback_local("remote-fallback", 0, 0, o_path);
    return;
  }
  slot_guard.Release(rfd);
  const int64_t t_remote_end_us = NowUs();

  const auto* rp = reinterpret_cast<const uint8_t*>(remote_resp.data());
  const auto* rend = rp + remote_resp.size();
  int32_t exit_code = 1;
  std::string out_str, err_str, o_bytes, d_bytes;
  if (!distcomp::ReadI32(rp, rend, exit_code) ||
      !distcomp::ReadStr(rp, rend, out_str) ||
      !distcomp::ReadStr(rp, rend, err_str) ||
      !distcomp::ReadStr(rp, rend, o_bytes) ||
      !distcomp::ReadStr(rp, rend, d_bytes)) {
    fallback_local("bad-response-fallback", 0, 0, o_path);
    return;
  }
  trace("compile", "remote", slot.idx, t_acq_us, t_remote_end_us, exit_code,
        static_cast<int64_t>(o_bytes.size()), o_path, nullptr);

  // Do not commit remote artifacts if the requester already disconnected
  // (canceled build) or a newer compile has superseded this output path,
  // otherwise a stale compile could overwrite a newer build's .o/.d.
  // Serialize the generation check and artifact publication per output path
  // (lock order: publish_mu -> out_gen_mu) so an older compile cannot win a
  // TOCTOU race and overwrite a newer compile's .o/.d after checking.
  bool client_dead = false;
  bool superseded = false;
  bool write_o_failed = false;
  bool write_d_failed = false;
  std::string failed_d_path;
  {
    std::scoped_lock publish_lk(*my_publish_mu);
    {
      std::scoped_lock lk(out_gen_mu);
      const auto git = out_gen_map.find(out_key);
      superseded = (git != out_gen_map.end() && git->second.gen != my_out_gen);
    }
    if (!IsClientAlive(ufd)) {
      client_dead = true;
    } else if (!superseded && exit_code == 0) {
      fs::path abs_o = fs::path(o_path).is_absolute()
                           ? fs::path(o_path)
                           : (fs::path(cwd) / o_path);
      if (!WriteFileAtomic(abs_o.string(), o_bytes)) {
        write_o_failed = true;
      } else if (!d_path.empty()) {
        fs::path abs_d = fs::path(d_path).is_absolute()
                             ? fs::path(d_path)
                             : (fs::path(cwd) / d_path);
        if (!WriteFileAtomic(abs_d.string(), d_bytes)) {
          write_d_failed = true;
          failed_d_path = abs_d.string();
        }
      }
    }
  }
  if (client_dead) {
    ::close(ufd);
    return;
  }
  if (superseded) {
    send_remote_error(
        "distcomp: compile superseded by a newer build for the same output "
        "path\n");
    return;
  }
  if (write_o_failed) {
    fallback_local("write-object-failed", 1,
                   static_cast<int64_t>(o_bytes.size()), o_path);
    return;
  }
  if (write_d_failed) {
    fallback_local("depfile-write-failed", 0, 0, failed_d_path);
    return;
  }

  std::string resp;
  resp.push_back(1);  // 1 = remote completed
  distcomp::AppendI32(resp, exit_code);
  distcomp::AppendStr(resp, out_str);
  distcomp::AppendStr(resp, err_str);
  distcomp::SendFrame(ufd, resp);
  ::close(ufd);
}

}  // namespace

int main(int argc, char** argv) {
  if (std::signal(SIGPIPE, SIG_IGN) == SIG_ERR) {
    std::perror("signal SIGPIPE");
    return 1;
  }
  std::string sock_path = "/tmp/distcomp_coord.sock";
  std::string remote_ip = "100.64.206.43";
  uint16_t remote_port = 19876;
  int local_cap = 32;
  int remote_cap = 24;
  std::string trace_path;
  const char* token_env = ::tinylamb::platform::GetEnv("DISTCOMP_TOKEN");
  std::string token =
      ((token_env != nullptr) && (*token_env != 0)) ? token_env : "";

  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (a == "--sock" && i + 1 < argc) {
      sock_path = argv[++i];
    } else if (a == "--remote-ip" && i + 1 < argc) {
      remote_ip = argv[++i];
    } else if (a == "--remote-port" && i + 1 < argc) {
      int parsed = 0;
      if (!ParseIntArg(argv[++i], &parsed) || parsed < 0 || parsed > 65535) {
        (void)std::fprintf(stderr, "distcomp_coord: invalid --remote-port\n");
        return 2;
      }
      remote_port = static_cast<uint16_t>(parsed);
    } else if (a == "--local-jobs" && i + 1 < argc) {
      constexpr int kMaxJobs = 4096;
      if (!ParseIntArg(argv[++i], &local_cap) || local_cap < 0 ||
          local_cap > kMaxJobs) {
        (void)std::fprintf(
            stderr, "distcomp_coord: invalid --local-jobs (0..%d)\n", kMaxJobs);
        return 2;
      }
    } else if (a == "--remote-jobs" && i + 1 < argc) {
      constexpr int kMaxJobs = 4096;
      if (!ParseIntArg(argv[++i], &remote_cap) || remote_cap < 0 ||
          remote_cap > kMaxJobs) {
        (void)std::fprintf(stderr,
                           "distcomp_coord: invalid --remote-jobs (0..%d)\n",
                           kMaxJobs);
        return 2;
      }
    } else if (a == "--trace" && i + 1 < argc) {
      trace_path = argv[++i];
    } else {
      (void)std::fprintf(
          stderr, "distcomp_coord: unknown option or missing value: %s\n",
          a.c_str());
      return 2;
    }
  }

  if (local_cap == 0 && remote_cap == 0) {
    (void)std::fprintf(
        stderr,
        "distcomp_coord: --local-jobs and --remote-jobs cannot both "
        "be 0 (AcquireSlot would wait forever)\n");
    return 2;
  }

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  if (sock_path.size() >= sizeof(addr.sun_path)) {
    (void)std::fprintf(stderr, "distcomp_coord: --sock path too long\n");
    return 1;
  }
  std::memcpy(addr.sun_path, sock_path.c_str(), sock_path.size() + 1);

  if (!trace_path.empty()) {
    if (!g_trace.emplace(trace_path).is_open()) {
      std::perror("fopen --trace");
      return 1;
    }
    TraceEvent(R"({"ev":"hdr","epoch_us":)" + std::to_string(NowUs()) +
               ",\"local_cap\":" + std::to_string(local_cap) +
               ",\"remote_cap\":" + std::to_string(remote_cap) +
               R"(,"remote_ip":")" + JsonEsc(remote_ip) +
               R"(","remote_port":)" + std::to_string(remote_port) + "}");
  }

  if (remote_cap > 0 && token.empty()) {
    std::cerr << "distcomp_coord: DISTCOMP_TOKEN is required when "
                 "--remote-jobs > 0 (refusing silent local-only fallback)\n";
    CloseTrace();
    return 1;
  }
  Coordinator coord(remote_ip, remote_port, local_cap, remote_cap, token);
  coord.WarmupConnections();

  // Never unlink a caller-selected socket path: it may belong to a live
  // coordinator or be a regular file. Let bind report EADDRINUSE instead.
  int srv = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
  if (srv < 0) {
    std::perror("socket");
    CloseTrace();
    return 1;
  }
  if (::bind(srv, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    std::perror("bind");
    ::close(srv);
    CloseTrace();
    return 1;
  }
  (void)::chmod(sock_path.c_str(), 0600);
  if (::listen(srv, 256) != 0) {
    std::perror("listen");
    ::close(srv);
    CloseTrace();
    return 1;
  }

  const tinylamb::ScopeExit sock_guard([&] { ::unlink(sock_path.c_str()); });

  struct sigaction sa{};
  sa.sa_handler = OnShutdownSignal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;  // Wake accept4() on SIGINT/SIGTERM without SA_RESTART.
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  std::cout << "distcomp_coord ready on " << sock_path
            << " (local=" << local_cap << ", remote=" << remote_cap << "@"
            << remote_ip << ":" << remote_port << ")" << '\n'
            << std::flush;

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
    struct ucred cred{};
    socklen_t cred_len = sizeof(cred);
    if (::getsockopt(cfd, SOL_SOCKET, SO_PEERCRED, &cred, &cred_len) != 0 ||
        cred.uid != ::geteuid()) {
      std::cerr << "distcomp_coord: rejecting unauthorized UNIX peer uid="
                << cred.uid << "\n";
      ::close(cfd);
      continue;
    }
    reap_finished();
    try {
      client_threads.reserve(client_threads.size() + 1);
      auto done = std::make_shared<std::atomic<bool>>(false);
      std::thread worker([&coord, cfd, done] {
        try {
          HandleLocalClient(coord, cfd);
        } catch (const std::exception& error) {
          std::cerr << "distcomp_coord: client error: " << error.what() << "\n";
          ::close(cfd);
        } catch (...) {
          ::close(cfd);
        }
        done->store(true, std::memory_order_release);
      });
      client_threads.push_back(
          ClientThread{.done = std::move(done), .thread = std::move(worker)});
    } catch (const std::exception& error) {
      std::cerr << "distcomp_coord: failed to spawn client thread: "
                << error.what() << "\n";
      ::close(cfd);
    }
  }
  ::close(srv);
  coord.NotifyStop();
  // HandleLocalClient keeps a reference to coord and may still emit trace
  // events. Join every accepted request before either object leaves scope.
  for (ClientThread& entry : client_threads) {
    if (entry.thread.joinable()) {
      entry.thread.join();
    }
  }
  CloseTrace();
  return exit_code;
}
