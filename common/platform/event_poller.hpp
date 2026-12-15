/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */

#ifndef TINYLAMB_COMMON_PLATFORM_EVENT_POLLER_HPP
#define TINYLAMB_COMMON_PLATFORM_EVENT_POLLER_HPP

#include <atomic>
#include <cstdint>
#ifdef _WIN32
#include <winsock2.h>

#include <condition_variable>
#endif
#include <mutex>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/platform/socket.hpp"

namespace tinylamb::platform {

// Readiness bits shared by interest sets and reported events.
enum PollEvent : uint32_t {
  kPollReadable = 1U << 0,    // EPOLLIN / EVFILT_READ
  kPollWritable = 1U << 1,    // EPOLLOUT / EVFILT_WRITE
  kPollPeerClosed = 1U << 2,  // EPOLLRDHUP / EVFILT_READ + EV_EOF
  // Reported only, never requested:
  kPollHangup = 1U << 3,  // EPOLLHUP / EVFILT_WRITE + EV_EOF
  kPollError = 1U << 4,   // EPOLLERR / EV_EOF with a pending socket error
};

struct PollResult {
  SocketFd fd{-1};
  uint32_t events{0};
  // kqueue reports the pending socket error in EV_ERROR's event.data. 0 means
  // unavailable/unknown (epoll and WSAPoll do not report a per-event errno).
  int error{0};
};

// Level-triggered readiness poller (epoll / kqueue / WSAPoll).
// Close() must not race with Wait(); wake and join the Wait-er first.
class EventPoller {
 public:
  EventPoller() = default;
  ~EventPoller();
  EventPoller(const EventPoller&) = delete;
  EventPoller& operator=(const EventPoller&) = delete;
  EventPoller(EventPoller&&) = delete;
  EventPoller& operator=(EventPoller&&) = delete;

  bool Open();
  [[nodiscard]] bool IsOpen() const { return poll_fd_ >= 0; }
  void Close();
  bool Add(SocketFd fd, uint32_t interest);
  bool Modify(SocketFd fd, uint32_t interest);
  bool Remove(SocketFd fd);
  int Wait(std::span<PollResult> out, int timeout_ms);

 private:
  int poll_fd_{-1};
#ifdef _WIN32
  std::condition_variable interest_changed_;
#endif
#ifndef __linux__
  std::mutex mu_;
  std::unordered_map<SocketFd, uint32_t> interest_;
#ifdef _WIN32
  bool poll_cache_dirty_{true};
  size_t poll_scan_cursor_{0};
  std::vector<WSAPOLLFD> poll_cache_fds_;
  std::vector<uint32_t> poll_cache_interests_;
#endif
#endif
};

// Cross-thread EventPoller wake-up; join Wake() sources before Close().
class Waker {
 public:
  Waker() = default;
  ~Waker();
  Waker(const Waker&) = delete;
  Waker& operator=(const Waker&) = delete;
  Waker(Waker&&) = delete;
  Waker& operator=(Waker&&) = delete;

  bool Open();
  [[nodiscard]] bool IsOpen() const { return read_fd_ >= 0; }
  void Close();
  [[nodiscard]] SocketFd ReadFd() const { return read_fd_; }
  void Wake() const;
  void Drain() const;

 private:
  SocketFd read_fd_{-1};
  // Atomic only to avoid a TSAN race with Close(); join Wake()ers first.
  std::atomic<SocketFd> write_fd_{-1};
};

}  // namespace tinylamb::platform

#endif  // TINYLAMB_COMMON_PLATFORM_EVENT_POLLER_HPP
