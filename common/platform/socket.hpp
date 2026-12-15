/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_SOCKET_HPP
#define TINYLAMB_COMMON_PLATFORM_SOCKET_HPP

#include "common/platform/os.hpp"

#ifdef TINYLAMB_OS_WINDOWS
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <sys/types.h>
#include <winsock2.h>
#include <ws2tcpip.h>

#ifdef GetMessage
#undef GetMessage
#endif
#ifdef ERROR
#undef ERROR
#endif

#ifndef SHUT_RD
#define SHUT_RD SD_RECEIVE
#endif
#ifndef SHUT_WR
#define SHUT_WR SD_SEND
#endif
#ifndef SHUT_RDWR
#define SHUT_RDWR SD_BOTH
#endif
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif
#ifndef MSG_DONTWAIT
#define MSG_DONTWAIT 0
#endif
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/types.h>
#endif

#include <array>
#include <cstddef>
#include <cstdint>

namespace tinylamb::platform {

// Winsock SOCKET is 64-bit on Win64; store lossless signed SocketFd.
#ifdef TINYLAMB_OS_WINDOWS
using SocketFd = std::intptr_t;
#else
using SocketFd = int;
#endif

inline constexpr SocketFd kInvalidSocketFd = -1;

[[nodiscard]] constexpr bool IsValidSocketFd(SocketFd fd) noexcept {
#ifdef TINYLAMB_OS_WINDOWS
  return fd != kInvalidSocketFd;
#else
  return fd >= 0;
#endif
}

struct FdFlags {
  bool nonblocking{false};
  bool close_on_exec{true};
};

void EnsureSocketSubsystemInitialized();
SocketFd OpenSocket(int domain, int type, int protocol, FdFlags flags);
SocketFd AcceptSocket(SocketFd listener, FdFlags flags);
int OpenPipe(std::array<SocketFd, 2>& fds, FdFlags flags);
int CloseSocket(SocketFd fd);
ssize_t RecvSocket(SocketFd fd, void* data, size_t size, int flags = 0);
int ShutdownSocket(SocketFd fd, int how);
int PollSockets(pollfd* fds, size_t nfds, int timeout_ms);
int SetSocketOptInt(SocketFd fd, int level, int optname, int value);
int SetSocketTimeout(SocketFd fd, int optname, int timeout_ms);
bool IsCloseOnExec(SocketFd fd);
bool IsNonBlocking(SocketFd fd);

inline constexpr int kSendNoSignal = MSG_NOSIGNAL;
ssize_t SendNoSignal(SocketFd fd, const void* data, size_t size,
                     int extra_flags = 0);

#ifdef TINYLAMB_OS_POSIX
ssize_t SendMsgNoSignal(SocketFd fd, const msghdr* message,
                        int extra_flags = 0);
int InitSpawnAttributes(posix_spawnattr_t* attributes);
#endif

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_SOCKET_HPP
