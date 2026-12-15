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

#include "common/platform/event_poller.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <utility>

#include "common/platform/os.hpp"
#include "common/platform/socket.hpp"

#ifdef TINYLAMB_OS_LINUX
#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#elif defined(TINYLAMB_OS_MACOS)
#include <fcntl.h>
#include <sys/event.h>
#include <sys/time.h>
#include <unistd.h>
#elif defined(TINYLAMB_OS_WINDOWS)
#include <chrono>
#include <vector>
#endif

namespace tinylamb::platform {
namespace {

// Upper bound on kernel events fetched per Wait; callers loop anyway.
constexpr size_t kMaxBatch = 128;

}  // namespace

EventPoller::~EventPoller() { Close(); }

void EventPoller::Close() {
#ifdef TINYLAMB_OS_WINDOWS
  {
    std::scoped_lock lock(mu_);
    poll_fd_ = -1;
    interest_.clear();
    poll_cache_dirty_ = true;
  }
  interest_changed_.notify_all();
#else
  // Precondition: the Wait-er has stopped (closing epoll/kqueue does not
  // reliably unblock a concurrent Wait).
  if (poll_fd_ >= 0) {
    ::close(std::exchange(poll_fd_, -1));
  }
#ifndef __linux__
  std::scoped_lock lock(mu_);
  interest_.clear();
#endif
#endif
}

#ifdef __linux__

namespace {

uint32_t MapPollBits(uint32_t in, bool to_epoll) {
  static constexpr std::array<std::pair<uint32_t, uint32_t>, 5> kBits{
      {{kPollReadable, EPOLLIN},
       {kPollWritable, EPOLLOUT},
       {kPollPeerClosed, EPOLLRDHUP},
       {kPollHangup, EPOLLHUP},
       {kPollError, EPOLLERR}}};
  // Only the first 3 bits are requestable in epoll_ctl; HUP/ERR are
  // output-only.
  const size_t limit = to_epoll ? 3U : kBits.size();
  uint32_t out = 0;
  for (size_t i = 0; i < limit; ++i) {
    const auto [poll_bit, epoll_bit] = kBits[i];
    if ((in & (to_epoll ? poll_bit : epoll_bit)) != 0U) {
      out |= to_epoll ? epoll_bit : poll_bit;
    }
  }
  return out;
}

bool EpollCtl(int poll_fd, int op, SocketFd fd, uint32_t interest) {
  epoll_event event{};
  event.events = MapPollBits(interest, /*to_epoll=*/true);
  event.data.fd = fd;
  return ::epoll_ctl(poll_fd, op, fd, &event) == 0;
}

}  // namespace

bool EventPoller::Open() {
  if (poll_fd_ >= 0) {
    return true;
  }
  do {
    poll_fd_ = ::epoll_create1(EPOLL_CLOEXEC);
  } while (poll_fd_ < 0 && errno == EINTR);
  return poll_fd_ >= 0;
}

// NOLINTNEXTLINE(readability-make-member-function-const)
bool EventPoller::Add(SocketFd fd, uint32_t interest) {
  return EpollCtl(poll_fd_, EPOLL_CTL_ADD, fd, interest);
}

// NOLINTNEXTLINE(readability-make-member-function-const)
bool EventPoller::Modify(SocketFd fd, uint32_t interest) {
  return EpollCtl(poll_fd_, EPOLL_CTL_MOD, fd, interest);
}

// NOLINTNEXTLINE(readability-make-member-function-const)
bool EventPoller::Remove(SocketFd fd) {
  return EpollCtl(poll_fd_, EPOLL_CTL_DEL, fd, 0);
}

// NOLINTNEXTLINE(readability-make-member-function-const)
int EventPoller::Wait(std::span<PollResult> out, int timeout_ms) {
  if (out.empty()) {
    errno = EINVAL;
    return -1;
  }
  std::array<epoll_event, kMaxBatch> events{};
  const int capacity = static_cast<int>(std::min(out.size(), events.size()));
  const int count = ::epoll_wait(poll_fd_, events.data(), capacity, timeout_ms);
  if (count < 0) {
    return -1;
  }
  for (int i = 0; i < count; ++i) {
    const auto& event = events[static_cast<size_t>(i)];
    out[static_cast<size_t>(i)] = {
        .fd = event.data.fd,
        .events = MapPollBits(event.events, /*to_epoll=*/false)};
  }
  return count;
}

#elif defined(TINYLAMB_OS_WINDOWS)

namespace {

uint32_t TranslateWinRevents(SocketFd fd, SHORT rev, uint32_t req) {
  uint32_t bits = ((rev & (POLLERR | POLLNVAL)) != 0 ? kPollError : 0U) |
                  ((rev & POLLOUT) != 0 ? kPollWritable : 0U) |
                  ((rev & (POLLIN | POLLPRI)) != 0 ? kPollReadable : 0U);
  if ((rev & POLLHUP) != 0) {
    bits |= (req & (kPollReadable | kPollPeerClosed)) != 0U
                ? (kPollReadable | kPollPeerClosed)
                : kPollHangup;
  }
  if ((rev & POLLIN) != 0 && (req & kPollPeerClosed) != 0U) {
    char peek = 0;
    const int peeked = ::recv(static_cast<SOCKET>(fd), &peek, 1, MSG_PEEK);
    if (peeked == 0) {
      bits |= kPollPeerClosed;
    } else if (peeked == SOCKET_ERROR &&
               ::WSAGetLastError() != WSAEWOULDBLOCK) {
      bits |= kPollError;
    }
  }
  // Never drop non-zero revents: returning 0 would disguise readiness as
  // timeout.
  return bits == 0U ? kPollError : bits;
}

template <typename Map>
bool UpdateWinInterest(int poll_fd, Map& map, bool& dirty,
                       std::condition_variable& cv, SocketFd fd,
                       uint32_t interest, bool erase) {
  if (poll_fd < 0) {
    errno = EBADF;
    return false;
  }
  const auto found = map.find(fd);
  if (found == map.end()) {
    errno = ENOENT;
    return false;
  }
  if (erase) {
    map.erase(found);
  } else {
    found->second = interest;
  }
  dirty = true;
  cv.notify_all();
  return true;
}

}  // namespace

bool EventPoller::Open() {
  std::scoped_lock lock(mu_);
  poll_fd_ = poll_fd_ < 0 ? 1 : poll_fd_;
  return true;
}

bool EventPoller::Add(SocketFd fd, uint32_t interest) {
  std::scoped_lock lock(mu_);
  if (poll_fd_ < 0 || !IsValidSocketFd(fd)) {
    errno = EBADF;
    return false;
  }
  interest_[fd] = interest;
  poll_cache_dirty_ = true;
  interest_changed_.notify_all();
  return true;
}

bool EventPoller::Modify(SocketFd fd, uint32_t interest) {
  std::scoped_lock lock(mu_);
  return UpdateWinInterest(poll_fd_, interest_, poll_cache_dirty_,
                           interest_changed_, fd, interest, /*erase=*/false);
}

bool EventPoller::Remove(SocketFd fd) {
  std::scoped_lock lock(mu_);
  return UpdateWinInterest(poll_fd_, interest_, poll_cache_dirty_,
                           interest_changed_, fd, 0, /*erase=*/true);
}

int EventPoller::Wait(std::span<PollResult> out, int timeout_ms) {
  if (out.empty()) {
    errno = EINVAL;
    return -1;
  }
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(std::max(0, timeout_ms));
  const bool infinite_wait = timeout_ms < 0;
  for (;;) {
    {
      std::unique_lock lock(mu_);
      const auto ready = [&] { return poll_fd_ < 0 || !interest_.empty(); };
      if (infinite_wait) {
        interest_changed_.wait(lock, ready);
      } else if (!interest_changed_.wait_until(lock, deadline, ready)) {
        return 0;
      }
      if (poll_fd_ < 0) {
        errno = EBADF;
        return -1;
      }
      if (poll_cache_dirty_) {
        poll_cache_fds_.clear();
        poll_cache_interests_.clear();
        poll_cache_fds_.reserve(interest_.size());
        poll_cache_interests_.reserve(interest_.size());
        for (const auto& [fd, interest] : interest_) {
          const auto ev = static_cast<SHORT>(
              ((interest & (kPollReadable | kPollPeerClosed)) != 0U ? POLLRDNORM
                                                                    : 0) |
              ((interest & kPollWritable) != 0U ? POLLWRNORM : 0));
          poll_cache_fds_.push_back(WSAPOLLFD{
              .fd = static_cast<SOCKET>(fd), .events = ev, .revents = 0});
          poll_cache_interests_.push_back(interest);
        }
        poll_cache_dirty_ = false;
      }
    }
    if (timeout_ms >= 0) {
      // Round down so retries after wake-ups cannot push past the deadline.
      timeout_ms = static_cast<int>(
          std::max<int64_t>(0, std::chrono::floor<std::chrono::milliseconds>(
                                   deadline - std::chrono::steady_clock::now())
                                   .count()));
    }
    for (auto& fd : poll_cache_fds_) {
      fd.revents = 0;
    }
    // Refresh WSAPoll snapshot every <=250 ms on infinite waits.
    const int count =
        PollSockets(poll_cache_fds_.data(), poll_cache_fds_.size(),
                    infinite_wait ? 250 : timeout_ms);
    if (count < 0 || (count == 0 && !infinite_wait)) {
      return count;
    }
    if (count == 0) {
      continue;
    }

    const size_t total = poll_cache_fds_.size();
    const size_t start = total == 0 ? 0 : (poll_scan_cursor_ % total);
    const size_t capacity = std::min(out.size(), kMaxBatch);
    int written = 0;
    size_t visited = 0;
    for (; visited < total && static_cast<size_t>(written) < capacity;
         ++visited) {
      const size_t i = (start + visited) % total;
      const SHORT rev = poll_cache_fds_[i].revents;
      if (rev == 0) {
        continue;
      }
      const SocketFd fd = static_cast<SocketFd>(poll_cache_fds_[i].fd);
      out[static_cast<size_t>(written++)] = {
          .fd = fd,
          .events = TranslateWinRevents(fd, rev, poll_cache_interests_[i])};
    }
    if (total > 0) {
      poll_scan_cursor_ = (start + visited) % total;
    }
    return written;
  }
}

#else  // kqueue

namespace {

bool ChangeFilter(int kq, int fd, int16_t filter, bool enable) {
  struct kevent change{};
  EV_SET(&change, static_cast<uintptr_t>(fd), filter,
         enable ? (EV_ADD | EV_ENABLE) : EV_DELETE, 0, 0, nullptr);
  if (::kevent(kq, &change, 1, nullptr, 0, nullptr) == 0) {
    return true;
  }
  return !enable && (errno == ENOENT || errno == EBADF);
}

bool WantsRead(uint32_t interest) {
  return (interest & (kPollReadable | kPollPeerClosed)) != 0U;
}
bool WantsWrite(uint32_t interest) { return (interest & kPollWritable) != 0U; }

bool ApplyInterest(int kq, int fd, uint32_t before, uint32_t after,
                   bool fresh) {
  const bool want_r = WantsRead(after);
  const bool change_r = fresh || want_r != WantsRead(before);
  if (change_r && !ChangeFilter(kq, fd, EVFILT_READ, want_r)) {
    return false;
  }
  const bool want_w = WantsWrite(after);
  if ((fresh || want_w != WantsWrite(before)) &&
      !ChangeFilter(kq, fd, EVFILT_WRITE, want_w)) {
    if (change_r) {
      const int saved_errno = errno;
      (void)ChangeFilter(kq, fd, EVFILT_READ, !want_r);
      errno = saved_errno;
    }
    return false;
  }
  return true;
}

template <typename Map>
bool UpdateKqInterest(int kq, Map& map, SocketFd fd, uint32_t interest,
                      bool erase) {
  const auto found = map.find(fd);
  if (found == map.end()) {
    errno = ENOENT;
    return false;
  }
  if (!ApplyInterest(kq, fd, found->second, interest, /*fresh=*/false)) {
    return false;
  }
  if (erase) {
    map.erase(found);
  } else {
    found->second = interest;
  }
  return true;
}

}  // namespace

bool EventPoller::Open() {
  if (poll_fd_ >= 0) {
    return true;
  }
  poll_fd_ = ::kqueue();
  if (poll_fd_ < 0) {
    return false;
  }
  const int flags = ::fcntl(poll_fd_, F_GETFD);
  if (flags < 0 || ::fcntl(poll_fd_, F_SETFD, flags | FD_CLOEXEC) < 0) {
    const int saved_errno = errno;
    ::close(poll_fd_);
    poll_fd_ = -1;
    errno = saved_errno;
    return false;
  }
  return true;
}

bool EventPoller::Add(SocketFd fd, uint32_t interest) {
  std::scoped_lock lock(mu_);
  if (!ApplyInterest(poll_fd_, fd, 0, interest, /*fresh=*/true)) {
    return false;
  }
  interest_[fd] = interest;
  return true;
}

bool EventPoller::Modify(SocketFd fd, uint32_t interest) {
  std::scoped_lock lock(mu_);
  return UpdateKqInterest(poll_fd_, interest_, fd, interest, /*erase=*/false);
}

bool EventPoller::Remove(SocketFd fd) {
  std::scoped_lock lock(mu_);
  return UpdateKqInterest(poll_fd_, interest_, fd, 0, /*erase=*/true);
}

int EventPoller::Wait(std::span<PollResult> out, int timeout_ms) {
  if (out.empty()) {
    errno = EINVAL;
    return -1;
  }
  std::array<struct kevent, kMaxBatch> events{};
  const int capacity = static_cast<int>(std::min(out.size(), events.size()));
  timespec timeout{};
  timespec* timeout_ptr = nullptr;
  if (timeout_ms >= 0) {
    timeout.tv_sec = timeout_ms / 1000;
    timeout.tv_nsec = static_cast<long>(timeout_ms % 1000) * 1'000'000L;
    timeout_ptr = &timeout;
  }
  const int count =
      ::kevent(poll_fd_, nullptr, 0, events.data(), capacity, timeout_ptr);
  if (count < 0) {
    return -1;
  }
  int written = 0;
  for (int i = 0; i < count; ++i) {
    const struct kevent& event = events[static_cast<size_t>(i)];
    const int fd = static_cast<int>(event.ident);
    uint32_t bits = 0;
    int error = 0;
    if ((event.flags & EV_ERROR) != 0) {
      bits |= kPollError;
      error = static_cast<int>(event.data);
    }
    if (event.filter == EVFILT_READ || event.filter == EVFILT_WRITE) {
      const bool is_read = event.filter == EVFILT_READ;
      bits |= is_read ? kPollReadable : kPollWritable;
      if ((event.flags & EV_EOF) != 0) {
        bits |= is_read ? kPollPeerClosed : kPollHangup;
        if (event.fflags != 0) {
          bits |= kPollError;
        }
      }
    }
    const auto end = out.begin() + written;
    const auto it = std::find_if(
        out.begin(), end, [fd](const PollResult& r) { return r.fd == fd; });
    if (it != end) {
      it->events |= bits;
      if (error != 0 && it->error == 0) {
        it->error = error;
      }
    } else {
      out[static_cast<size_t>(written++)] = {
          .fd = fd, .events = bits, .error = error};
    }
  }
  return written;
}

#endif

Waker::~Waker() { Close(); }

bool Waker::Open() {
  if (IsValidSocketFd(read_fd_)) {
    return true;
  }
#ifdef __linux__
  read_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  write_fd_ = read_fd_;
  return read_fd_ >= 0;
#else
  std::array<SocketFd, 2> fds{-1, -1};
  if (OpenPipe(fds, {.nonblocking = true, .close_on_exec = true}) != 0) {
    return false;
  }
  read_fd_ = fds[0];
  write_fd_ = fds[1];
  return true;
#endif
}

void Waker::Close() {
  // Callers must join all Wake() sources before Close().
  const SocketFd write_fd = write_fd_.exchange(-1, std::memory_order_relaxed);
  const SocketFd read_fd = std::exchange(read_fd_, -1);
  if (IsValidSocketFd(read_fd)) {
    (void)CloseSocket(read_fd);
  }
  if (write_fd != read_fd && IsValidSocketFd(write_fd)) {
    (void)CloseSocket(write_fd);
  }
}

void Waker::Wake() const {
  const SocketFd fd = write_fd_.load(std::memory_order_relaxed);
  if (!IsValidSocketFd(fd)) {
    return;
  }
#ifdef __linux__
  const uint64_t one = 1;
#else
  const char one = 1;
#endif
  ssize_t written = 0;
  do {
#ifdef TINYLAMB_OS_WINDOWS
    written = SendNoSignal(fd, &one, sizeof(one));
#else
    written = ::write(fd, &one, sizeof(one));
#endif
  } while (written < 0 && errno == EINTR);
}

void Waker::Drain() const {
  if (!IsValidSocketFd(read_fd_)) {
    return;
  }
#ifdef __linux__
  uint64_t ignored = 0;
  ssize_t got = 0;
  do {
    got = ::read(read_fd_, &ignored, sizeof(ignored));
  } while (got < 0 && errno == EINTR);
#else
  std::array<char, 256> buffer{};
  for (;;) {
#ifdef TINYLAMB_OS_WINDOWS
    const ssize_t got = RecvSocket(read_fd_, buffer.data(), buffer.size());
#else
    const ssize_t got = ::read(read_fd_, buffer.data(), buffer.size());
#endif
    if (got > 0 || (got < 0 && errno == EINTR)) {
      continue;
    }
    break;
  }
#endif
}

}  // namespace tinylamb::platform
