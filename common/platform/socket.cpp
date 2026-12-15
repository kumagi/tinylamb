/**
 * Copyright 2026 KUMAZAKI Hiroki
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "common/platform/socket.hpp"

#include <cerrno>

#ifdef TINYLAMB_OS_WINDOWS
#include <algorithm>
#include <array>
#include <climits>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "common/log_message.hpp"
#else
#include <fcntl.h>
#include <sys/time.h>
#include <unistd.h>
#endif

namespace tinylamb::platform {

#ifdef TINYLAMB_OS_WINDOWS

namespace {

void EnsureWinsockInitialized() {
  // WSAStartup returns 0 on success and a Winsock error code on failure. Do
  // not discard that code: without it every later Winsock call just fails
  // with WSANOTINITIALISED, which TranslateWsaError flattens into a generic
  // EIO with no hint about the real startup failure.
  static const int wsa_error = []() {
    WSADATA wsa_data{};
    return ::WSAStartup(MAKEWORD(2, 2), &wsa_data);
  }();
  if (wsa_error != 0) {
    LOG(WARN) << "WSAStartup failed with Winsock error " << wsa_error;
  }
}

int TranslateWsaError(int wsa_err) {
  if (wsa_err == 0) {
    return 0;
  }
  static constexpr std::array<std::pair<int, int>, 15> kMap{
      {{WSAEWOULDBLOCK, EAGAIN},
       {WSAEINTR, EINTR},
       {WSAECONNRESET, ECONNRESET},
       {WSAECONNABORTED, ECONNABORTED},
       {WSAENOTCONN, ENOTCONN},
       {WSAESHUTDOWN, EPIPE},
       {WSAETIMEDOUT, ETIMEDOUT},
       {WSAEINVAL, EINVAL},
       {WSAEMFILE, EMFILE},
       {WSAENOBUFS, ENOBUFS},
       {WSAEADDRINUSE, EADDRINUSE},
       {WSAEADDRNOTAVAIL, EADDRNOTAVAIL},
       {WSAECONNREFUSED, ECONNREFUSED},
       {WSAEBADF, EBADF},
       {WSAENOTSOCK, EBADF}}};
  for (const auto& [wsa, posix] : kMap) {
    if (wsa == wsa_err) {
      return posix;
    }
  }
  return EIO;
}

void SetErrnoFromWsa() { errno = TranslateWsaError(::WSAGetLastError()); }

int WsaFail() {
  SetErrnoFromWsa();
  return -1;
}

int CapWinLen(size_t size) {
  return static_cast<int>(std::min<size_t>(size, INT_MAX));
}

std::mutex& SocketFlagsMutex() {
  static std::mutex mu;
  return mu;
}

// Keyed by the lossless SocketFd (signed, pointer-sized on Win64), never by a
// truncated `int` to avoid low-32-bit handle collisions.
std::unordered_map<SocketFd, FdFlags>& SocketFlagsMap() {
  static std::unordered_map<SocketFd, FdFlags> map;
  return map;
}

SocketFd AbortWinSocket(SOCKET s) {
  SetErrnoFromWsa();
  const int saved = errno;
  {
    std::scoped_lock lock(SocketFlagsMutex());
    ::closesocket(s);
    SocketFlagsMap().erase(static_cast<SocketFd>(s));
  }
  errno = saved;
  return -1;
}

SocketFd ApplyWinSocketFlags(SOCKET s, FdFlags flags) {
  if (s == INVALID_SOCKET) {
    return WsaFail();
  }
  const HANDLE handle = reinterpret_cast<HANDLE>(s);
  if (!::SetHandleInformation(handle, HANDLE_FLAG_INHERIT,
                              flags.close_on_exec ? 0 : HANDLE_FLAG_INHERIT)) {
    return AbortWinSocket(s);
  }
  u_long nonbio = flags.nonblocking ? 1UL : 0UL;
  if (::ioctlsocket(s, FIONBIO, &nonbio) != 0) {
    return AbortWinSocket(s);
  }
  // Keep every bit of the native SOCKET handle (UINT_PTR / 64-bit on Win64).
  const SocketFd fd = static_cast<SocketFd>(s);
  {
    std::scoped_lock lock(SocketFlagsMutex());
    SocketFlagsMap()[fd] = flags;
  }
  return fd;
}

struct ScopedWinSocket {
  SocketFd fd{kInvalidSocketFd};
  explicit ScopedWinSocket(SocketFd s) : fd(s) {}
  ScopedWinSocket(const ScopedWinSocket&) = delete;
  ScopedWinSocket& operator=(const ScopedWinSocket&) = delete;
  ScopedWinSocket(ScopedWinSocket&&) = delete;
  ScopedWinSocket& operator=(ScopedWinSocket&&) = delete;
  ~ScopedWinSocket() {
    if (IsValidSocketFd(fd)) {
      const int saved = errno;
      CloseSocket(fd);
      errno = saved;
    }
  }
  SocketFd Release() { return std::exchange(fd, kInvalidSocketFd); }
};

const bool kAutoInitWinsock = []() {
  EnsureWinsockInitialized();
  return true;
}();

}  // namespace

void EnsureSocketSubsystemInitialized() { EnsureWinsockInitialized(); }

SocketFd OpenSocket(int domain, int type, int protocol, FdFlags flags) {
  EnsureWinsockInitialized();
  return ApplyWinSocketFlags(::socket(domain, type, protocol), flags);
}

SocketFd AcceptSocket(SocketFd listener, FdFlags flags) {
  EnsureWinsockInitialized();
  return ApplyWinSocketFlags(
      ::accept(static_cast<SOCKET>(listener), nullptr, nullptr), flags);
}

int OpenPipe(std::array<SocketFd, 2>& fds, FdFlags flags) {
  EnsureWinsockInitialized();
  ScopedWinSocket listener(OpenSocket(
      AF_INET, SOCK_STREAM, 0, {.nonblocking = false, .close_on_exec = true}));
  if (!IsValidSocketFd(listener.fd)) {
    return -1;
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  socklen_t addr_len = sizeof(addr);
  auto* sa = reinterpret_cast<sockaddr*>(&addr);
  const auto lsock = static_cast<SOCKET>(listener.fd);
  if (::bind(lsock, sa, sizeof(addr)) != 0 || ::listen(lsock, 1) != 0 ||
      ::getsockname(lsock, sa, &addr_len) != 0) {
    return WsaFail();
  }
  ScopedWinSocket write_end(
      OpenSocket(AF_INET, SOCK_STREAM, 0,
                 {.nonblocking = false, .close_on_exec = flags.close_on_exec}));
  if (!IsValidSocketFd(write_end.fd)) {
    return -1;
  }
  // Give loopback connect() a deadline so firewalled loopback cannot hang.
  constexpr int kConnectTimeoutMs = 5000;
  if (SetSocketTimeout(write_end.fd, SO_SNDTIMEO, kConnectTimeoutMs) < 0) {
    return -1;
  }
  if (::connect(static_cast<SOCKET>(write_end.fd), sa, sizeof(addr)) != 0) {
    return WsaFail();
  }
  (void)SetSocketTimeout(write_end.fd, SO_SNDTIMEO, 0);
  ScopedWinSocket read_end(AcceptSocket(listener.fd, flags));
  if (!IsValidSocketFd(read_end.fd)) {
    return -1;
  }
  (void)CloseSocket(listener.Release());
  // ApplyWinSocketFlags closes write_end itself on failure, so release first.
  const SocketFd raw_write = write_end.Release();
  if (!IsValidSocketFd(
          ApplyWinSocketFlags(static_cast<SOCKET>(raw_write), flags))) {
    return -1;
  }
  write_end.fd = raw_write;
  if (SetSocketOptInt(read_end.fd, IPPROTO_TCP, TCP_NODELAY, 1) < 0 ||
      SetSocketOptInt(write_end.fd, IPPROTO_TCP, TCP_NODELAY, 1) < 0) {
    return -1;
  }
  fds = {read_end.Release(), write_end.Release()};
  return 0;
}

int CloseSocket(SocketFd fd) {
  if (!IsValidSocketFd(fd)) {
    errno = EBADF;
    return -1;
  }
  // Hold SocketFlagsMutex() across closesocket + erase to prevent handle-reuse
  // races against concurrent OpenSocket/AcceptSocket calls.
  std::scoped_lock lock(SocketFlagsMutex());
  if (::closesocket(static_cast<SOCKET>(fd)) != 0) {
    return WsaFail();
  }
  SocketFlagsMap().erase(fd);
  return 0;
}

ssize_t RecvSocket(SocketFd fd, void* data, size_t size, int flags) {
  const int got = ::recv(static_cast<SOCKET>(fd), static_cast<char*>(data),
                         CapWinLen(size), flags);
  return got == SOCKET_ERROR ? WsaFail() : got;
}

ssize_t SendNoSignal(SocketFd fd, const void* data, size_t size,
                     int extra_flags) {
  const int sent =
      ::send(static_cast<SOCKET>(fd), static_cast<const char*>(data),
             CapWinLen(size), kSendNoSignal | extra_flags);
  return sent == SOCKET_ERROR ? WsaFail() : sent;
}

int ShutdownSocket(SocketFd fd, int how) {
  return ::shutdown(static_cast<SOCKET>(fd), how) != 0 ? WsaFail() : 0;
}

int PollSockets(pollfd* fds, size_t nfds, int timeout_ms) {
  EnsureWinsockInitialized();
  const int rc = ::WSAPoll(fds, static_cast<ULONG>(nfds), timeout_ms);
  return rc == SOCKET_ERROR ? WsaFail() : rc;
}

int SetSocketOptInt(SocketFd fd, int level, int optname, int value) {
  return ::setsockopt(static_cast<SOCKET>(fd), level, optname,
                      reinterpret_cast<const char*>(&value), sizeof(value)) != 0
             ? WsaFail()
             : 0;
}

int SetSocketTimeout(SocketFd fd, int optname, int timeout_ms) {
  if (timeout_ms < 0) {
    errno = EINVAL;
    return -1;
  }
  // Winsock treats DWORD 0 as "no timeout" (infinite wait), not "no wait".
  const DWORD val = static_cast<DWORD>(timeout_ms);
  return ::setsockopt(static_cast<SOCKET>(fd), SOL_SOCKET, optname,
                      reinterpret_cast<const char*>(&val), sizeof(val)) != 0
             ? WsaFail()
             : 0;
}

bool IsCloseOnExec(SocketFd fd) {
  DWORD flags = 0;
  const HANDLE handle = reinterpret_cast<HANDLE>(static_cast<uintptr_t>(fd));
  if (::GetHandleInformation(handle, &flags) != 0) {
    return (flags & HANDLE_FLAG_INHERIT) == 0;
  }
  std::scoped_lock lock(SocketFlagsMutex());
  const auto it = SocketFlagsMap().find(fd);
  return it != SocketFlagsMap().end() && it->second.close_on_exec;
}

bool IsNonBlocking(SocketFd fd) {
  std::scoped_lock lock(SocketFlagsMutex());
  const auto it = SocketFlagsMap().find(fd);
  return it != SocketFlagsMap().end() && it->second.nonblocking;
}

#else  // TINYLAMB_OS_POSIX

namespace {

bool HasFcntlBit(SocketFd fd, int cmd, int bit) {
  const int flags = ::fcntl(fd, cmd);
  return flags != -1 && (flags & bit) != 0;
}

#ifdef __linux__
int FlagBits(FdFlags flags, int nonblock_bit, int cloexec_bit) {
  return (flags.nonblocking ? nonblock_bit : 0) |
         (flags.close_on_exec ? cloexec_bit : 0);
}
#else
bool SetFcntlBit(int fd, int get_cmd, int set_cmd, int bit) {
  const int cur = ::fcntl(fd, get_cmd);
  return cur >= 0 && ::fcntl(fd, set_cmd, cur | bit) == 0;
}

// Applies `flags` to an already-created descriptor. On failure closes `fd`
// (preserving errno) and returns -1.
int ApplyFlags(int fd, FdFlags flags) {
  if (fd < 0) {
    return -1;
  }
  const bool ok =
      (!flags.close_on_exec || SetFcntlBit(fd, F_GETFD, F_SETFD, FD_CLOEXEC)) &&
      (!flags.nonblocking || SetFcntlBit(fd, F_GETFL, F_SETFL, O_NONBLOCK));
  if (!ok) {
    const int saved = errno;
    ::close(fd);
    errno = saved;
    return -1;
  }
  return fd;
}
#endif

int FinishSocket(int fd) {
#ifdef SO_NOSIGPIPE
  if (fd >= 0) {
    const int enabled = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
  }
#endif
  return fd;
}

}  // namespace

void EnsureSocketSubsystemInitialized() {}

SocketFd OpenSocket(int domain, int type, int protocol, FdFlags flags) {
#ifdef __linux__
  return FinishSocket(::socket(
      domain, type | FlagBits(flags, SOCK_NONBLOCK, SOCK_CLOEXEC), protocol));
#else
  return FinishSocket(ApplyFlags(::socket(domain, type, protocol), flags));
#endif
}

SocketFd AcceptSocket(SocketFd listener, FdFlags flags) {
#ifdef __linux__
  return FinishSocket(::accept4(listener, nullptr, nullptr,
                                FlagBits(flags, SOCK_NONBLOCK, SOCK_CLOEXEC)));
#else
  // BSD accept(2) inherits O_NONBLOCK from the listener; normalize either way.
  const int fd = ApplyFlags(::accept(listener, nullptr, nullptr), flags);
  if (fd >= 0 && !flags.nonblocking) {
    if (const int status = ::fcntl(fd, F_GETFL); status >= 0) {
      (void)::fcntl(fd, F_SETFL, status & ~O_NONBLOCK);
    }
  }
  return FinishSocket(fd);
#endif
}

int OpenPipe(std::array<SocketFd, 2>& fds, FdFlags flags) {
#ifdef __linux__
  return ::pipe2(fds.data(), FlagBits(flags, O_NONBLOCK, O_CLOEXEC));
#else
  if (::pipe(fds.data()) != 0) {
    return -1;
  }
  for (int i = 0; i < 2; ++i) {
    if (ApplyFlags(fds[i], flags) < 0) {
      const int saved = errno;
      ::close(fds[1 - i]);
      errno = saved;
      return -1;
    }
  }
  return 0;
#endif
}

int CloseSocket(SocketFd fd) { return ::close(fd); }

ssize_t RecvSocket(SocketFd fd, void* data, size_t size, int flags) {
  return ::recv(fd, data, size, flags);
}

int ShutdownSocket(SocketFd fd, int how) { return ::shutdown(fd, how); }

int PollSockets(pollfd* fds, size_t nfds, int timeout_ms) {
  return ::poll(fds, static_cast<nfds_t>(nfds), timeout_ms);
}

int SetSocketOptInt(SocketFd fd, int level, int optname, int value) {
  return ::setsockopt(fd, level, optname, &value, sizeof(value));
}

int SetSocketTimeout(SocketFd fd, int optname, int timeout_ms) {
  if (timeout_ms < 0) {
    errno = EINVAL;
    return -1;
  }
  // timeval{0, 0} means "no timeout" (infinite wait), matching Winsock's DWORD
  // 0.
  timeval tv{};
  tv.tv_sec = timeout_ms / 1000;
  tv.tv_usec = static_cast<decltype(tv.tv_usec)>(timeout_ms % 1000) * 1000;
  return ::setsockopt(fd, SOL_SOCKET, optname, &tv, sizeof(tv));
}

bool IsCloseOnExec(SocketFd fd) { return HasFcntlBit(fd, F_GETFD, FD_CLOEXEC); }

bool IsNonBlocking(SocketFd fd) { return HasFcntlBit(fd, F_GETFL, O_NONBLOCK); }

ssize_t SendNoSignal(SocketFd fd, const void* data, size_t size,
                     int extra_flags) {
  return ::send(fd, data, size, kSendNoSignal | extra_flags);
}

ssize_t SendMsgNoSignal(SocketFd fd, const msghdr* message, int extra_flags) {
  return ::sendmsg(fd, message, kSendNoSignal | extra_flags);
}

int InitSpawnAttributes(posix_spawnattr_t* attributes) {
  const int rc = ::posix_spawnattr_init(attributes);
  if (rc != 0) {
    return rc;
  }
#ifdef POSIX_SPAWN_CLOEXEC_DEFAULT
  const int set = ::posix_spawnattr_setflags(
      attributes, static_cast<short>(POSIX_SPAWN_CLOEXEC_DEFAULT));
  if (set != 0) {
    (void)::posix_spawnattr_destroy(attributes);
    return set;
  }
#endif
  return 0;
}

#endif  // TINYLAMB_OS_WINDOWS

}  // namespace tinylamb::platform
