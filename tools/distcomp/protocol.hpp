#pragma once

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace distcomp {

struct ScopedFd {
  int fd = -1;
  explicit ScopedFd(int f = -1) noexcept : fd(f) {}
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
  void Reset(int f = -1) noexcept {
    if (fd >= 0) {
      ::close(fd);
    }
    fd = f;
  }
  [[nodiscard]] int Release() noexcept { return std::exchange(fd, -1); }
};

inline bool WriteAll(int fd, const void* data, size_t len) {
  const auto* p = static_cast<const uint8_t*>(data);
  size_t off = 0;
  while (off < len) {
    ssize_t n = ::send(fd, p + off, len - off, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (n == 0) {
      return false;
    }
    off += static_cast<size_t>(n);
  }
  return true;
}

inline bool WriteAllFd(int fd, const void* data, size_t len) {
  const auto* p = static_cast<const uint8_t*>(data);
  size_t off = 0;
  while (off < len) {
    ssize_t n = ::write(fd, p + off, len - off);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (n == 0) {
      return false;
    }
    off += static_cast<size_t>(n);
  }
  return true;
}

inline bool ReadExact(int fd, void* data, size_t len,
                      std::optional<std::chrono::steady_clock::time_point>
                          deadline = std::nullopt,
                      const std::atomic<bool>* stop_requested = nullptr) {
  auto* p = static_cast<uint8_t*>(data);
  size_t off = 0;
  while (off < len) {
    if (stop_requested != nullptr &&
        stop_requested->load(std::memory_order_acquire)) {
      return false;
    }
    if (deadline.has_value() || stop_requested != nullptr) {
      int wait_ms = 200;
      if (deadline.has_value()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= *deadline) {
          return false;
        }
        const auto rem_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(*deadline -
                                                                  now)
                .count();
        const int64_t clamped =
            std::clamp<int64_t>(rem_ms, 1, std::numeric_limits<int>::max());
        wait_ms = stop_requested != nullptr
                      ? static_cast<int>(std::min<int64_t>(clamped, 200))
                      : static_cast<int>(clamped);
      }
      struct pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLIN;
      const int ready = ::poll(&pfd, 1, wait_ms);
      if (ready < 0) {
        if (errno == EINTR) {
          continue;
        }
        return false;
      }
      if (ready == 0) {
        if (deadline.has_value() &&
            std::chrono::steady_clock::now() >= *deadline) {
          return false;
        }
        continue;
      }
      if ((pfd.revents & (POLLERR | POLLNVAL)) != 0) {
        return false;
      }
    }
    ssize_t n = ::read(fd, p + off, len - off);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return false;
    }
    if (n == 0) {
      return false;
    }
    off += static_cast<size_t>(n);
  }
  return true;
}

inline constexpr uint32_t kProtocolMagicVersion =
    0x44430002U;  // "DC" + v2 (adds 64-bit job_id for worker deduplication)
inline constexpr uint32_t kProtocolAuthPing =
    0x44435049U;  // "DCPI" — authenticated warmup/keepalive ping

inline void AppendU32(std::string& buf, uint32_t v) {
  uint32_t net = htonl(v);
  buf.append(reinterpret_cast<const char*>(&net), sizeof(net));
}

inline void AppendU64(std::string& buf, uint64_t v) {
  AppendU32(buf, static_cast<uint32_t>(v >> 32));
  AppendU32(buf, static_cast<uint32_t>(v & 0xFFFFFFFFULL));
}

inline void AppendI32(std::string& buf, int32_t v) {
  AppendU32(buf, static_cast<uint32_t>(v));
}

inline void AppendStr(std::string& buf, const std::string& s) {
  // The length prefix is uint32_t; a larger payload would silently wrap and
  // desync the receiver. Fail loudly instead (dev-tool protocol, no recovery).
  if (s.size() > 0xFFFFFFFFULL) {
    std::abort();
  }
  AppendU32(buf, static_cast<uint32_t>(s.size()));
  buf.append(s);
}

inline bool ReadU32(const uint8_t*& p, const uint8_t* end, uint32_t& out) {
  // Signed compare: an inverted range (p > end) must fail, not wrap.
  if (end - p < 4) {
    return false;
  }
  uint32_t net = 0;
  std::memcpy(&net, p, 4);
  p += 4;
  out = ntohl(net);
  return true;
}

inline bool ReadU64(const uint8_t*& p, const uint8_t* end, uint64_t& out) {
  uint32_t hi = 0;
  uint32_t lo = 0;
  if (!ReadU32(p, end, hi) || !ReadU32(p, end, lo)) {
    return false;
  }
  out = (static_cast<uint64_t>(hi) << 32) | static_cast<uint64_t>(lo);
  return true;
}

inline bool ReadI32(const uint8_t*& p, const uint8_t* end, int32_t& out) {
  uint32_t u = 0;
  if (!ReadU32(p, end, u)) {
    return false;
  }
  out = static_cast<int32_t>(u);
  return true;
}

inline bool ReadStr(const uint8_t*& p, const uint8_t* end, std::string& out) {
  uint32_t len = 0;
  if (!ReadU32(p, end, len)) {
    return false;
  }
  if (end - p < static_cast<std::ptrdiff_t>(len)) {
    return false;
  }
  out.assign(reinterpret_cast<const char*>(p), len);
  p += len;
  return true;
}

// Constant-time equality for the shared DISTCOMP_TOKEN secret carried as the
// first field of coordinator -> worker frames (the only network-facing hop).
// The length is not secret (it is on the wire in the frame header), so an
// early return on mismatch is fine; the byte compare itself must not leak a
// prefix-match timing signal.
inline bool SecretEquals(const std::string& a, const std::string& b) {
  if (a.size() != b.size()) {
    return false;
  }
  unsigned diff = 0;
  for (size_t i = 0; i < a.size(); ++i) {
    diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
  }
  return diff == 0;
}

inline constexpr uint32_t kMaxFrameBytes = 256U * 1024 * 1024;  // 256 MiB
// Pre-auth connections must never announce huge payloads before proving
// identity; legitimate initial auth pings or reconnect compile requests fit
// within 1 MiB.
inline constexpr uint32_t kMaxPreAuthFrameBytes = 1024U * 1024;  // 1 MiB

inline bool SendFrame(int fd, const std::string& payload,
                      bool is_socket = true) {
  if (payload.size() > kMaxFrameBytes) {
    return false;
  }
  uint32_t len = htonl(static_cast<uint32_t>(payload.size()));
  if (is_socket) {
    return WriteAll(fd, &len, sizeof(len)) &&
           (payload.empty() || WriteAll(fd, payload.data(), payload.size()));
  }
  return WriteAllFd(fd, &len, sizeof(len)) &&
         (payload.empty() || WriteAllFd(fd, payload.data(), payload.size()));
}

inline bool RecvFrame(int fd, std::string& payload,
                      std::optional<std::chrono::steady_clock::time_point>
                          deadline = std::nullopt,
                      const std::atomic<bool>* stop_requested = nullptr,
                      uint32_t max_frame_bytes = kMaxFrameBytes) {
  uint32_t net_len = 0;
  if (!ReadExact(fd, &net_len, sizeof(net_len), deadline, stop_requested)) {
    return false;
  }
  uint32_t len = ntohl(net_len);
  if (len > max_frame_bytes) {
    return false;
  }
  // Read the payload incrementally: resizing to the announced length up
  // front would let an unauthenticated peer (the token is the first field
  // inside the frame, checked only after RecvFrame returns) pin a full
  // 256 MiB allocation per connection by sending just the length header.
  // Appending received chunks keeps memory proportional to bytes actually
  // on the wire.
  payload.clear();
  std::array<char, size_t{64} * 1024> chunk{};
  uint32_t remaining = len;
  while (remaining > 0) {
    const size_t want = std::min<size_t>(remaining, chunk.size());
    if (!ReadExact(fd, chunk.data(), want, deadline, stop_requested)) {
      return false;
    }
    payload.append(chunk.data(), want);
    remaining -= static_cast<uint32_t>(want);
  }
  return true;
}

inline void TuneTcpSocket(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
  ::setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
#ifdef TCP_KEEPIDLE
  int idle = 30;
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle, sizeof(idle));
#endif
#ifdef TCP_KEEPINTVL
  int intvl = 10;
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof(intvl));
#endif
#ifdef TCP_KEEPCNT
  int cnt = 3;
  ::setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof(cnt));
#endif
  // Rely on TCP keepalive (30s idle + 3x10s probes) rather than SO_RCVTIMEO /
  // SO_SNDTIMEO so idle persistent worker connections and slow TUs (>300s) are
  // not torn down spuriously while dead peers still fail within ~60s.
}

template <typename T>
inline bool ParseSignedArg(const char* text, T min_val, T max_val, T* out) {
  if (text == nullptr || *text == '\0') {
    return false;
  }
  errno = 0;
  char* end = nullptr;
  const long long value = std::strtoll(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0' ||
      value < static_cast<long long>(min_val) ||
      value > static_cast<long long>(max_val)) {
    return false;
  }
  *out = static_cast<T>(value);
  return true;
}

template <typename T>
inline bool ParseUnsignedArg(const char* text, T min_val, T max_val, T* out) {
  if (text == nullptr || *text == '\0' || *text == '+' || *text == '-') {
    return false;
  }
  errno = 0;
  char* end = nullptr;
  const unsigned long long value = std::strtoull(text, &end, 10);
  if (errno != 0 || end == text || *end != '\0' ||
      value < static_cast<unsigned long long>(min_val) ||
      value > static_cast<unsigned long long>(max_val)) {
    return false;
  }
  *out = static_cast<T>(value);
  return true;
}

inline bool IsJoinedOutputArg(std::string_view arg) {
  if (arg.size() <= 2 || !arg.starts_with("-o") || arg.starts_with("-opt-") ||
      arg.find('=') != std::string_view::npos) {
    return false;
  }
  const std::string_view path = arg.substr(2);
  if (path.find('/') != std::string_view::npos) {
    return true;
  }
  constexpr std::array<std::string_view, 6> kObjSuffixes = {
      ".o", ".obj", ".lo", ".os", ".pch", ".gch"};
  return std::any_of(kObjSuffixes.begin(), kObjSuffixes.end(),
                     [path](std::string_view s) { return path.ends_with(s); });
}

template <typename ClientThreadList>
inline void ReapClientThreads(ClientThreadList& client_threads) {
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
}

template <typename ClientThreadList>
inline void JoinClientThreads(ClientThreadList& client_threads) {
  for (auto& entry : client_threads) {
    if (entry.thread.joinable()) {
      entry.thread.join();
    }
  }
}

template <typename ReapFn>
inline bool HandleAcceptError(int err, bool stop_requested,
                              ReapFn&& reap_finished, int* exit_code) {
  if (err == EINTR) {
    return !stop_requested;
  }
  if (err == EAGAIN || err == EWOULDBLOCK || err == ECONNABORTED ||
      err == EPROTO) {
    reap_finished();
    return true;
  }
  if (err == EMFILE || err == ENFILE || err == ENOMEM || err == ENOBUFS) {
    errno = err;
    std::perror("accept (transient, retrying)");
    reap_finished();
    (void)::poll(nullptr, 0, 50);
    return true;
  }
  errno = err;
  std::perror("accept");
  *exit_code = 1;
  return false;
}

}  // namespace distcomp
