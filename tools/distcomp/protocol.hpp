#pragma once

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/container_util.hpp"
#include "common/platform/process.hpp"
#include "common/scope_exit.hpp"

namespace distcomp {

inline constexpr uint32_t kProtocolMagicVersion = 0x44430002U;
inline constexpr uint32_t kProtocolAuthPing = 0x44435049U;
inline constexpr uint32_t kMaxFrameBytes = 256U * 1024 * 1024;
inline constexpr uint32_t kMaxPreAuthFrameBytes = 1024U * 1024;
inline constexpr uint32_t kMaxArgv = 100000;

using Clock = std::chrono::steady_clock;
using TimePoint = Clock::time_point;
using Ms = std::chrono::milliseconds;
using OptDeadline = std::optional<TimePoint>;
using DonePtr = std::shared_ptr<std::atomic<bool>>;
inline std::atomic<bool> g_stop_requested{false};
inline bool Stopped() noexcept {
  return g_stop_requested.load(std::memory_order_acquire);
}

struct ScopedFd {
  int fd = -1;
  explicit ScopedFd(int f = -1) noexcept : fd(f) {}
  ~ScopedFd() { Reset(); }
  ScopedFd(const ScopedFd&) = delete;
  ScopedFd& operator=(const ScopedFd&) = delete;
  ScopedFd(ScopedFd&& o) noexcept : fd(o.Release()) {}
  ScopedFd& operator=(ScopedFd&& o) noexcept {
    if (this != &o) {
      Reset(o.Release());
    }
    return *this;
  }
  void Reset(int f = -1) noexcept {
    if (fd >= 0) {
      ::close(fd);
    }
    fd = f;
  }
  [[nodiscard]] int Release() noexcept { return std::exchange(fd, -1); }
};

inline bool IgnoreSigpipe() {
  return std::signal(SIGPIPE, SIG_IGN) != SIG_ERR ||
         (std::perror("signal SIGPIPE"), false);
}
inline void InstallShutdownSignals() {
  struct sigaction sa{};  // sa_flags=0 wakes accept4() without SA_RESTART.
  sa.sa_handler = [](int) {
    g_stop_requested.store(true, std::memory_order_release);
  };
  sigemptyset(&sa.sa_mask);
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);
}
inline std::string GetEnvOr(const char* name, std::string_view fallback = {}) {
  const char* v = ::tinylamb::platform::GetEnv(name);
  return (v != nullptr && *v != '\0') ? std::string(v) : std::string(fallback);
}
inline void SetNonBlocking(int fd, bool nb = true) {
  if (const int f = fd >= 0 ? ::fcntl(fd, F_GETFL, 0) : -1; f >= 0) {
    ::fcntl(fd, F_SETFL, nb ? (f | O_NONBLOCK) : (f & ~O_NONBLOCK));
  }
}
inline bool IsRetryErr(int e = errno) noexcept {
  return e == EINTR || e == EAGAIN || e == EWOULDBLOCK;
}
inline int RemainingMs(TimePoint dl, int cap = 0x7fffffff) noexcept {
  return static_cast<int>(std::clamp<int64_t>(
      std::chrono::duration_cast<Ms>(dl - Clock::now()).count(), 0, cap));
}
inline int64_t NowUs() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}
inline int PollFd(int fd, short ev, int ms, short* rev = nullptr) {
  pollfd pfd{.fd = fd, .events = ev, .revents = 0};
  int r = 0;
  while ((r = ::poll(&pfd, 1, ms)) < 0 && errno == EINTR) {
  }
  if (rev != nullptr) {
    *rev = pfd.revents;
  }
  return r;
}

inline bool WriteAll(int fd, const void* data, size_t len,
                     bool is_sock = true) {
  const auto* p = static_cast<const uint8_t*>(data);
  for (size_t off = 0; off < len;) {
    const ssize_t n = is_sock ? ::send(fd, p + off, len - off, MSG_NOSIGNAL)
                              : ::write(fd, p + off, len - off);
    if (n > 0) {
      off += static_cast<size_t>(n);
    } else if (n == 0 || errno != EINTR) {
      return false;
    }
  }
  return true;
}
inline bool ReadExact(int fd, void* data, size_t len, OptDeadline dl = {},
                      const std::atomic<bool>* stop = nullptr) {
  auto* p = static_cast<uint8_t*>(data);
  while (len > 0 &&
         (stop == nullptr || !stop->load(std::memory_order_acquire))) {
    if (dl || stop != nullptr) {
      short rev = 0;
      const int ms =
          dl ? RemainingMs(*dl, stop != nullptr ? 200 : 0x7fffffff) : 200;
      const int r = ms > 0 ? PollFd(fd, POLLIN, ms, &rev) : -1;
      if (r == 0 && (!dl || Clock::now() < *dl)) {
        continue;
      }
      if (r <= 0 || (rev & (POLLERR | POLLNVAL)) != 0) {
        return false;
      }
    }
    if (const ssize_t n = ::read(fd, p, len); n > 0) {
      p += n;
      len -= static_cast<size_t>(n);
    } else if (n == 0 || errno != EINTR) {
      return false;
    }
  }
  return len == 0;
}

inline void AppendU32(std::string& b, uint32_t v) {
  const uint32_t n = htonl(v);
  b.append(reinterpret_cast<const char*>(&n), 4);
}
inline void AppendU64(std::string& b, uint64_t v) {
  AppendU32(b, static_cast<uint32_t>(v >> 32));
  AppendU32(b, static_cast<uint32_t>(v));
}
inline void AppendStr(std::string& b, std::string_view s) {
  if (s.size() > 0xFFFFFFFFULL) {
    std::abort();
  }
  AppendU32(b, static_cast<uint32_t>(s.size()));
  b.append(s);
}
inline bool ReadU32(const uint8_t*& p, const uint8_t* end, uint32_t& out) {
  if (end - p < 4) {
    return false;
  }
  uint32_t n = 0;
  std::memcpy(&n, p, 4);
  p += 4;
  out = ntohl(n);
  return true;
}
inline bool ReadI32(const uint8_t*& p, const uint8_t* end, int32_t& out) {
  uint32_t u = 0;
  return ReadU32(p, end, u) && ((out = static_cast<int32_t>(u)), true);
}
inline bool ReadU64(const uint8_t*& p, const uint8_t* end, uint64_t& out) {
  uint32_t hi = 0, lo = 0;
  return ReadU32(p, end, hi) && ReadU32(p, end, lo) &&
         ((out = (uint64_t{hi} << 32) | lo), true);
}
inline bool ReadStr(const uint8_t*& p, const uint8_t* end, std::string& out) {
  uint32_t len = 0;
  if (!ReadU32(p, end, len) || end - p < static_cast<std::ptrdiff_t>(len)) {
    return false;
  }
  out.assign(reinterpret_cast<const char*>(p), len);
  p += len;
  return true;
}
template <typename... Ts>
inline std::string EncodeMsg(const Ts&... xs) {
  std::string b;
  auto put = [&](const auto& v) {
    using T = std::decay_t<decltype(v)>;
    if constexpr (std::is_same_v<T, uint32_t> || std::is_same_v<T, int32_t>) {
      AppendU32(b, static_cast<uint32_t>(v));
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      AppendU64(b, v);
    } else {
      AppendStr(b, v);
    }
  };
  (put(xs), ...);
  return b;
}
template <typename... Ts>
inline bool DecodeMsg(std::string_view msg, Ts&... xs) {
  const auto* p = reinterpret_cast<const uint8_t*>(msg.data());
  const auto* end = p + msg.size();
  auto get = [&](auto& v) {
    using T = std::decay_t<decltype(v)>;
    if constexpr (std::is_same_v<T, uint32_t>) {
      return ReadU32(p, end, v);
    } else if constexpr (std::is_same_v<T, int32_t>) {
      return ReadI32(p, end, v);
    } else if constexpr (std::is_same_v<T, uint64_t>) {
      return ReadU64(p, end, v);
    } else {
      return ReadStr(p, end, v);
    }
  };
  return (get(xs) && ...);
}
inline bool ReadCwdAndArgv(const uint8_t*& p, const uint8_t* end,
                           std::string& cwd, std::vector<std::string>& argv) {
  uint32_t argc = 0;
  if (!ReadStr(p, end, cwd) || !ReadU32(p, end, argc) || argc > kMaxArgv) {
    return false;
  }
  argv.resize(argc);
  return std::all_of(argv.begin(), argv.end(),
                     [&](std::string& a) { return ReadStr(p, end, a); });
}

// Constant-time byte compare for DISTCOMP_TOKEN (length is public on wire).
inline bool SecretEquals(std::string_view a, std::string_view b) {
  if (a.size() != b.size()) {
    return false;
  }
  unsigned diff = 0;
  for (size_t i = 0; i < a.size(); ++i) {
    diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
  }
  return diff == 0;
}
inline bool SendFrame(int fd, std::string_view p, bool is_sock = true) {
  const uint32_t len = htonl(static_cast<uint32_t>(p.size()));
  return p.size() <= kMaxFrameBytes && WriteAll(fd, &len, 4, is_sock) &&
         (p.empty() || WriteAll(fd, p.data(), p.size(), is_sock));
}
inline bool RecvFrame(int fd, std::string& payload, OptDeadline dl = {},
                      const std::atomic<bool>* stop = nullptr,
                      uint32_t max_frame_bytes = kMaxFrameBytes) {
  uint32_t net_len = 0;
  if (!ReadExact(fd, &net_len, 4, dl, stop) ||
      ntohl(net_len) > max_frame_bytes) {
    return false;
  }
  // Read incrementally so an unauthenticated peer cannot pin 256 MiB up front.
  payload.clear();
  std::array<char, size_t{64} * 1024> chunk{};
  for (uint32_t rem = ntohl(net_len); rem > 0;) {
    const size_t want = std::min<size_t>(rem, chunk.size());
    if (!ReadExact(fd, chunk.data(), want, dl, stop)) {
      return false;
    }
    payload.append(chunk.data(), want);
    rem -= static_cast<uint32_t>(want);
  }
  return true;
}
inline bool SendCoordExec(int fd, int32_t ec, std::string_view out,
                          std::string_view err) {
  return SendFrame(fd, "\1" + EncodeMsg(ec, out, err));
}

inline void TuneTcpSocket(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
#if defined(TCP_KEEPIDLE) && defined(TCP_KEEPINTVL) && defined(TCP_KEEPCNT)
  int ki = 30, kv = 10, kc = 3;
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &ki, sizeof(ki));
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &kv, sizeof(kv));
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &kc, sizeof(kc));
#endif
}
inline bool CheckPeerUid(int fd, const char* label) {
  struct ucred cred{};
  socklen_t len = sizeof(cred);
  return (::getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &len) == 0 &&
          cred.uid == ::geteuid()) ||
         (std::cerr << label << " uid=" << cred.uid << "\n", false);
}
inline ScopedFd BindAndListen(int domain, const sockaddr* addr, socklen_t len,
                              int backlog, const char* chmod_path = nullptr) {
  ScopedFd srv(::socket(domain, SOCK_STREAM | SOCK_CLOEXEC, 0));
  if (int one = 1; srv.fd >= 0 && domain == AF_INET) {
    ::setsockopt(srv.fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  }
  const char* op = srv.fd < 0                       ? "socket"
                   : ::bind(srv.fd, addr, len) != 0 ? "bind"
                                                    : nullptr;
  if (op == nullptr && chmod_path != nullptr) {
    (void)::chmod(chmod_path, 0600);
  }
  if (op == nullptr && ::listen(srv.fd, backlog) != 0) {
    op = "listen";
  }
  return op == nullptr ? std::move(srv) : (std::perror(op), ScopedFd{});
}
inline ScopedFd OpenUnix(std::string_view path, int backlog = -1,
                         const char* prog = nullptr) {
  sockaddr_un addr{};
  if (path.size() >= sizeof(addr.sun_path)) {
    if (prog != nullptr) {
      std::cerr << prog << ": --sock path too long\n";
    }
    return ScopedFd{};
  }
  addr.sun_family = AF_UNIX;
  std::memcpy(addr.sun_path, path.data(), path.size());
  const auto* sa = reinterpret_cast<const sockaddr*>(&addr);
  if (backlog >= 0) {
    return BindAndListen(AF_UNIX, sa, sizeof(addr), backlog, addr.sun_path);
  }
  // Keep CLOEXEC unset: local fallback execs with this fd open to hold slot.
  ScopedFd fd(::socket(AF_UNIX, SOCK_STREAM, 0));
  return (fd.fd >= 0 && ::connect(fd.fd, sa, sizeof(addr)) == 0) ? std::move(fd)
                                                                 : ScopedFd{};
}
inline std::optional<sockaddr_in> MakeIpv4(const std::string& ip, uint16_t p) {
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(p);
  return ::inet_pton(AF_INET, ip.c_str(), &a.sin_addr) == 1 ? std::optional(a)
                                                            : std::nullopt;
}
inline ScopedFd ConnectTcp(const std::string& ip, uint16_t port,
                           int ms = 3000) {
  const auto addr = MakeIpv4(ip, port);
  ScopedFd fd(
      addr ? ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0)
           : -1);
  if (!addr || fd.fd < 0) {
    return ScopedFd{};
  }
  if (::connect(fd.fd, reinterpret_cast<const sockaddr*>(&*addr),
                sizeof(*addr)) != 0) {
    int err = 0;
    socklen_t len = sizeof(err);
    if (errno != EINPROGRESS || PollFd(fd.fd, POLLOUT, ms) <= 0 ||
        ::getsockopt(fd.fd, SOL_SOCKET, SO_ERROR, &err, &len) != 0 ||
        err != 0) {
      return ScopedFd{};
    }
  }
  SetNonBlocking(fd.fd, false);
  TuneTcpSocket(fd.fd);
  return fd;
}
inline ScopedFd ListenTcp(const std::string& ip, uint16_t port, int backlog) {
  const auto addr = MakeIpv4(ip, port);
  return addr
             ? BindAndListen(AF_INET, reinterpret_cast<const sockaddr*>(&*addr),
                             sizeof(*addr), backlog)
             : (std::cerr << "Invalid bind IP: " << ip << "\n", ScopedFd{});
}
inline bool AuthWarmupPing(int fd, std::string_view token,
                           const std::atomic<bool>* stop) {
  std::string ack;
  uint32_t magic = 0;
  return SendFrame(fd, EncodeMsg(token, kProtocolAuthPing)) &&
         RecvFrame(fd, ack, Clock::now() + std::chrono::seconds(3), stop) &&
         ack.size() == 4 && DecodeMsg(ack, magic) && magic == kProtocolAuthPing;
}
inline bool IsSocketAlive(int fd) {
  short rev = 0;
  const int rc = PollFd(fd, POLLIN | POLLHUP | POLLERR, 0, &rev);
  char peek = 0;
  return rc == 0 ||
         (rc > 0 && (rev & (POLLHUP | POLLERR | POLLNVAL)) == 0 &&
          ((rev & POLLIN) == 0 ||
           // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
           ::recv(fd, &peek, 1, MSG_PEEK | MSG_DONTWAIT) != 0));
}
inline void WaitSocketClose(int fd) {
  for (char d = 0; !Stopped();) {
    if (const int rc = PollFd(fd, POLLIN, 200); rc != 0) {
      // NOLINTNEXTLINE(clang-analyzer-unix.BlockInCriticalSection)
      const ssize_t n = rc > 0 ? ::recv(fd, &d, 1, MSG_DONTWAIT) : 0;
      if (rc < 0 || n == 0 || (n < 0 && !IsRetryErr())) {
        return;
      }
    }
  }
}

template <typename T>
inline bool ParseNumArg(const char* text, T* out, T min_val = 0,
                        T max_val = std::numeric_limits<T>::max()) {
  if (text == nullptr || *text == '\0') {
    return false;
  }
  T v{};
  const char* end = text + std::strlen(text);
  const auto [ptr, ec] = std::from_chars(text, end, v);
  return ec == std::errc{} && ptr == end && v >= min_val && v <= max_val &&
         ((*out = v), true);
}
inline bool NextFlagValue(int argc, char** argv, int& i, const char* prog,
                          const char*& val) {
  if (i + 1 < argc) {
    return (val = argv[++i]), true;
  }
  return std::cerr << prog << ": missing value for " << argv[i] << "\n", false;
}
inline bool HasTok(std::string_view set, std::string_view k) {
  if (k.empty() || k.find('|') != std::string_view::npos) {
    return false;
  }
  for (size_t p = 1; (p = set.find(k, p)) != std::string_view::npos; ++p) {
    if (set[p - 1] == '|' && set[p + k.size()] == '|') {
      return true;
    }
  }
  return false;
}
inline bool MatchFlagArg(std::string_view arg, size_t argc, size_t& i,
                         std::string_view flag, bool& joined) {
  if (arg == flag && i + 1 < argc) {
    return (joined = false), ++i, true;
  }
  if (arg.size() <= flag.size() || !arg.starts_with(flag)) {
    return false;
  }
  if (flag == "-o") {
    const std::string_view p = arg.substr(2);
    const size_t dot = p.rfind('.');
    if (arg.starts_with("-opt-") || arg.find('=') != std::string_view::npos ||
        (p.find('/') == std::string_view::npos &&
         (dot == std::string_view::npos ||
          !HasTok("|.o|.obj|.lo|.os|.pch|.gch|", p.substr(dot))))) {
      return false;
    }
  }
  return (joined = true), true;
}

struct JEsc {
  std::string_view s;
  friend std::ostream& operator<<(std::ostream& os, JEsc j) {
    constexpr std::string_view kEsc = "\"\\\n\r\t", kRep = "\"\\nrt",
                               kHex = "0123456789abcdef";
    for (char ch : j.s) {
      const auto u = static_cast<unsigned char>(ch);
      if (const size_t k = kEsc.find(ch); k != std::string_view::npos) {
        os << '\\' << kRep[k];
      } else if (u < 0x20) {
        os << "\\u00" << kHex[u >> 4] << kHex[u & 0x0F];
      } else {
        os << ch;
      }
    }
    return os;
  }
};

class TraceLogger {
 public:
  bool Open(const std::string& path, int lcap, int rcap, const std::string& rip,
            uint16_t rport) {
    if (path.empty()) {
      return true;
    }
    if (stream_.open(path); !stream_.is_open()) {
      return std::perror("fopen --trace"), false;
    }
    stream_ << R"({"ev":"hdr","epoch_us":)" << NowUs() << R"(,"local_cap":)"
            << lcap << R"(,"remote_cap":)" << rcap << R"(,"remote_ip":")"
            << JEsc{rip} << R"(","remote_port":)" << rport << "}\n"
            << std::flush;
    return true;
  }
  void Close() {
    std::scoped_lock lk(mu_);
    if (stream_.is_open()) {
      stream_.close();
    }
  }
  void WriteJob(const char* kind, const char* mach, int slot,
                std::string_view cwd, std::string_view out,
                std::string_view src, int64_t tr, int64_t ta, int64_t te,
                int ec, int64_t ob, const char* note) {
    std::scoped_lock lk(mu_);
    if (!stream_.is_open()) {
      return;
    }
    stream_ << R"({"ev":"job","kind":")" << kind << R"(","mach":")" << mach
            << R"(","slot":)" << slot << R"(,"cwd":")" << JEsc{cwd}
            << R"(","out":")" << JEsc{out} << R"(","src":")" << JEsc{src}
            << R"(","recv_us":)" << tr << R"(,"acq_us":)" << ta
            << R"(,"end_us":)" << te << R"(,"dur_us":)" << (te - tr)
            << R"(,"exit":)" << ec << R"(,"o_bytes":)" << ob;
    if (note != nullptr) {
      stream_ << R"(,"note":")" << JEsc{note} << '"';
    }
    stream_ << "}\n" << std::flush;
  }

 private:
  std::mutex mu_;
  std::ofstream stream_;
};

inline bool WriteFileAtomic(const std::string& path, std::string_view bytes) {
  std::string tmpl = path + ".tmp.XXXXXX";
  ScopedFd fd(::mkstemp(tmpl.data()));
  if (fd.fd < 0) {
    return false;
  }
  tinylamb::ScopeExit unlink_tmp([&] { ::unlink(tmpl.c_str()); });
  if (!(bytes.empty() || WriteAll(fd.fd, bytes.data(), bytes.size(), false)) ||
      ::fdatasync(fd.fd) != 0 || ::close(fd.Release()) != 0 ||
      ::rename(tmpl.c_str(), path.c_str()) != 0) {
    return false;
  }
  unlink_tmp.Release();
  const auto p = std::filesystem::path(path).parent_path();
  if (ScopedFd d(::open(p.empty() ? "." : p.c_str(),
                        O_RDONLY | O_DIRECTORY | O_CLOEXEC));
      d.fd >= 0) {
    (void)::fsync(d.fd);
  }
  return true;
}

template <typename Fn>
inline void RunClientHandler(const char* tag, const DonePtr& done, Fn&& fn) {
  try {
    fn();
  } catch (const std::exception& e) {
    std::cerr << tag << ": " << e.what() << "\n";
  } catch (...) {
    std::cerr << tag << ": unknown exception\n";
  }
  done->store(true, std::memory_order_release);
}
template <typename SpawnFn>
inline int RunAcceptLoop(ScopedFd& srv, const char* tag, SpawnFn&& spawn) {
  using ThreadT = typename std::invoke_result_t<SpawnFn, ScopedFd,
                                                const DonePtr&>::value_type;
  struct Slot {
    DonePtr done;
    ThreadT thread;
  };
  std::vector<Slot> threads;
  auto drain = [&](bool all) {
    size_t out = 0;
    for (size_t i = 0; i < threads.size(); ++i) {
      if (all || threads[i].done->load(std::memory_order_acquire)) {
        if (threads[i].thread.joinable()) {
          threads[i].thread.join();
        }
      } else if (out++ != i) {
        threads[out - 1] = std::move(threads[i]);
      }
    }
    threads.resize(out);
  };
  int exit_code = 0;
  while (!Stopped()) {
    ScopedFd cfd(::accept4(srv.fd, nullptr, nullptr, SOCK_CLOEXEC));
    const int err = cfd.fd < 0 ? errno : 0;
    drain(false);
    if (cfd.fd < 0) {
      if (IsRetryErr(err) || err == ECONNABORTED || err == EPROTO) {
        continue;
      }
      errno = err;
      if (err == EMFILE || err == ENFILE || err == ENOMEM || err == ENOBUFS) {
        std::perror("accept (transient, retrying)");
        (void)::poll(nullptr, 0, 50);
        continue;
      }
      std::perror("accept");
      exit_code = 1;
      break;
    }
    try {
      tinylamb::ReserveGeometric(threads, 1);
      auto done = std::make_shared<std::atomic<bool>>(false);
      if (auto t = spawn(std::move(cfd), done)) {
        threads.push_back(
            Slot{.done = std::move(done), .thread = std::move(*t)});
      }
    } catch (const std::exception& e) {
      std::cerr << tag << ": " << e.what() << "\n";
    }
  }
  srv.Reset();
  drain(true);
  return exit_code;
}

}  // namespace distcomp
